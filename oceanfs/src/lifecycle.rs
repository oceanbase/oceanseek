//! Linux control-plane locks. Bindings disappear even on SIGKILL.
//! Kernel mount records and a worker binding cover disconnected and lazy mounts.
use crate::{
    catalog::{self, Workspace},
    volume::Volume,
};
use anyhow::{Context, Result, ensure};
use mysql_async::{Conn, TxOpts, prelude::Queryable};
use nix::errno::Errno;
use std::os::{
    linux::net::SocketAddrExt,
    unix::net::{SocketAddr, UnixListener},
};
use std::{fs::File, io::Write, path::Path, sync::OnceLock};

pub struct Guard {
    volume: Volume,
    _socket: UnixListener,
}

/// One connection, armed after INIT and before any FUSE worker can run.
/// A disconnected mount stays visible until its owner explicitly unmounts it.
#[derive(Default)]
pub(crate) struct MountConnection {
    abort: OnceLock<File>,
    failed: OnceLock<Errno>,
    abort_error: OnceLock<std::io::Error>,
}

impl MountConnection {
    pub fn arm(&self, path: &Path, volume: Volume) -> Result<()> {
        let file = crate::mountinfo::abort_handle(path, volume)?;
        ensure!(self.abort.set(file).is_ok(), "connection already armed");
        Ok(())
    }

    pub fn failure(&self) -> Option<Errno> {
        self.failed.get().copied()
    }

    pub fn abort_error(&self) -> Option<&std::io::Error> {
        self.abort_error.get()
    }

    pub fn disconnect(&self, cause: Errno) {
        if self.failed.set(cause).is_ok() {
            // Pin the original fusectl inode. Never reopen by path or device
            // number on error, and never join the thread making this call.
            let abort = self
                .abort
                .get()
                .ok_or_else(|| std::io::Error::other("unarmed connection"));
            if let Err(error) = abort.and_then(|mut file| file.write_all(b"1")) {
                let _ = self.abort_error.set(error);
            }
        }
    }
}

impl Guard {
    pub fn lock(volume: Volume) -> Result<Self> {
        let key = format!("{}{}", crate::mountinfo::PREFIX, volume.database());
        let address = SocketAddr::from_abstract_name(key.as_bytes())?;
        let socket = UnixListener::bind_addr(&address)
            .with_context(|| format!("volume busy: {}", volume.database()))?;
        Ok(Self {
            volume,
            _socket: socket,
        })
    }

    /// A stale name lookup must never attach to a retired volume or follow a rebind.
    pub async fn resolve(db: &mut Conn, name: &Workspace) -> Result<Self> {
        let volume = catalog::resolve(db, name)
            .await?
            .with_context(|| format!("unknown workspace: {}", name.as_str()))?;
        let guard = Self::lock(volume)?;
        ensure!(
            catalog::resolve(db, name).await? == Some(volume),
            "workspace binding changed"
        );
        Ok(guard)
    }

    pub fn volume(&self) -> Volume {
        self.volume
    }

    pub(crate) fn ensure_unmounted(&self) -> Result<()> {
        ensure!(
            !crate::mountinfo::active()?.contains_key(&self.volume),
            "workspace is mounted"
        );
        Ok(())
    }

    // A lazy unmount can hide a live worker from mountinfo. Keep a second
    // binding through the last request without blocking ordinary unmount.
    pub async fn claim_worker(&self) -> Result<UnixListener> {
        let key = format!("oceanfs-worker-{}", self.volume.database());
        let address = SocketAddr::from_abstract_name(key.as_bytes())?;
        // umount can return just before the last FUSE thread exits. Keep the
        // volume guard and acquire the binding itself, never just probe it.
        for ms in [1, 2, 4, 8, 16, 32] {
            match UnixListener::bind_addr(&address) {
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                }
                result => return Ok(result?),
            }
        }
        UnixListener::bind_addr(&address).context("volume still has a live worker")
    }

    /// Only retire a published binding by name, or an unpublished ID by explicit
    /// recovery. The name can be reused as soon as this transaction commits.
    pub async fn retire(&self, db: &mut Conn, expected: Option<&Workspace>) -> Result<()> {
        self.ensure_unmounted()?;
        let _worker = self.claim_worker().await?;
        let id = self.volume.0.as_slice();
        let mut tx = db.start_transaction(TxOpts::default()).await?;
        let binding: Option<Option<Vec<u8>>> = tx
            .exec_first(
                "SELECT workspace FROM oceanfs_catalog.volumes WHERE volume_id=? FOR UPDATE",
                (id,),
            )
            .await?;
        let binding = binding.context("volume is not registered")?;
        ensure!(
            binding.as_deref() == expected.map(|w| w.as_str().as_bytes()),
            "workspace binding changed or volume is published"
        );
        let pin: Option<[u8; 16]> = tx
            .exec_first(
                "SELECT volume_id FROM oceanfs_catalog.volumes
             WHERE source_id=? LIMIT 1 FOR UPDATE",
                (id,),
            )
            .await?;
        if let Some(child) = pin {
            anyhow::bail!(
                "volume is still referenced by fork {}",
                Volume(child).database()
            );
        }
        // A delayed publish cannot resurrect a retired volume. Keep its ID
        // until DROP has succeeded, even when the DDL response is lost.
        tx.exec_drop(
            "UPDATE oceanfs_catalog.volumes SET workspace=NULL,
             retired_at=COALESCE(retired_at,CURRENT_TIMESTAMP(6)) WHERE volume_id=?",
            (id,),
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Hold the same guard through DDL. Recovery rechecks the unpublished ID
    /// even if another process already retired it.
    pub async fn reclaim(&self, db: &mut Conn, expected: Option<&Workspace>) -> Result<()> {
        self.retire(db, expected).await?;
        if let Some(view) = crate::layer::lookup(db, self.volume).await? {
            return crate::layer::reclaim(db, self.volume, view).await;
        }
        let id = self.volume.0.as_slice();
        db.query_drop(format!(
            "DROP DATABASE IF EXISTS {}",
            self.volume.database()
        ))
        .await?;
        db.exec_drop(
            "DELETE FROM oceanfs_catalog.volumes
             WHERE volume_id=? AND workspace IS NULL AND retired_at IS NOT NULL",
            (id,),
        )
        .await?;
        ensure!(db.affected_rows() == 1, "volume registration changed");
        Ok(())
    }
}

/// Unpublished registrations are diagnostic candidates, never a deletion queue.
pub async fn candidates(db: &mut Conn) -> Result<Vec<(Volume, bool)>> {
    let sql = "SELECT volume_id,retired_at IS NOT NULL FROM oceanfs_catalog.volumes
             WHERE workspace IS NULL ORDER BY created_at,volume_id";
    match db
        .query_map(sql, |(id, retired)| (Volume(id), retired))
        .await
    {
        Err(mysql_async::Error::Server(e)) if matches!(e.code, 1049 | 1146) => Ok(Vec::new()),
        result => Ok(result?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_abort_never_reopens_the_session_or_overwrites_the_cause() -> Result<()> {
        let connection = MountConnection {
            abort: OnceLock::from(File::open("/dev/null")?), // read-only
            ..Default::default()
        };
        connection.disconnect(Errno::ETIMEDOUT);
        connection.disconnect(Errno::EIO);
        assert_eq!(connection.failure(), Some(Errno::ETIMEDOUT));
        assert!(connection.abort_error().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn worker_handoff_requires_exclusive_ownership() -> Result<()> {
        let guard = Guard::lock(Volume(rand::random()))?;
        let old = guard.claim_worker().await?;
        let (next, ()) = tokio::join!(
            biased;
            guard.claim_worker(),
            async {
                tokio::task::yield_now().await;
                drop(old);
            }
        );
        let live = next?;
        let error = guard.claim_worker().await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::AddrInUse
        );
        drop(live);
        guard.claim_worker().await?;
        Ok(())
    }
}
