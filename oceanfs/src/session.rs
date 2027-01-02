//! One mounted volume. Synchronous callers run on bounded worker threads.
//! The session owns connections, transaction boundaries, open references and
//! the metadata generation. Neither workspace names nor FUSE replies enter here.

mod baseline;
mod metadata;
pub(crate) use metadata::Probe;
mod scheduler;
pub use baseline::Baseline;
pub use scheduler::{Capacity, WorkspaceRuntime};
#[cfg(test)]
mod shadow;

use crate::{
    fs::{Failure, Result},
    layer::{
        self, View,
        mount::{Mounted, Writer},
    },
    lifecycle::{Guard, MountConnection},
    namespace::{Change, Directory, Entry, Name, Siblings},
    object::{Contents, Edit, Metadata},
    volume::Volume,
};
use futures_util::FutureExt;
use mysql_async::{Conn, Pool, Transaction, TxOpts};
use nix::errno::Errno;
use std::{
    collections::HashMap,
    os::unix::net::UnixListener,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    runtime::Handle,
    sync::{OwnedSemaphorePermit, RwLock},
    time::{Instant, timeout_at},
};

#[derive(Default)]
struct References {
    count: u64,
    detached: bool,
}

/// Bound to one physical volume for the lifetime of a Linux mount.
pub struct VolumeSession {
    epoch: AtomicU64,
    refs: Mutex<HashMap<u64, References>>,
    metadata: Option<Box<Mutex<metadata::Window>>>,
    read_only: bool,
    native_append: bool,
    volume: Volume,
    layers: RwLock<Mounted>,
    baseline: Weak<baseline::Pin>,
    lane: Option<Arc<scheduler::Lane>>,
    _worker: UnixListener,
    pool: Pool,
    runtime: Handle,
    io_timeout: Duration,
    commit_policy: CommitPolicy,
}

pub(crate) enum CommitPolicy {
    Terminate(fn(Errno) -> !),
    Disconnect(Arc<MountConnection>),
}

// Armed only across COMMIT. Cancellation or a deadline can drop the
// future without returning a database error. Fence the session before
// the enclosing write guard can admit the next reader or writer.
struct PendingCommit<'a> {
    policy: &'a CommitPolicy,
    deadline: Instant,
    error: Option<Errno>,
}

impl CommitPolicy {
    async fn commit(&self, tx: Transaction<'_>, deadline: Instant) -> Result<()> {
        let mut pending = PendingCommit {
            policy: self,
            deadline,
            error: Some(Errno::ECANCELED),
        };
        let result = tx.commit().await.map_err(Failure::from);
        pending.error = result.as_ref().err().map(|e| e.0);
        result
    }
}

impl Drop for PendingCommit<'_> {
    fn drop(&mut self) {
        let Some(mut cause) = self.error else { return };
        if cause == Errno::ECANCELED && Instant::now() >= self.deadline {
            cause = Errno::ETIMEDOUT;
        }
        match self.policy {
            CommitPolicy::Terminate(stop) => stop(cause),
            CommitPolicy::Disconnect(connection) => connection.disconnect(cause),
        }
    }
}

impl VolumeSession {
    /// A failed COMMIT can leave the kernel with stale dentries and file
    /// lengths. The mount owner must disconnect this session before replying.
    pub async fn new(
        volume: Volume,
        pool: Pool,
        read_only: bool,
        io_timeout: Duration,
        commit_failed: fn(Errno) -> !,
    ) -> anyhow::Result<Self> {
        let guard = Guard::lock(volume)?;
        guard.ensure_unmounted()?;
        Self::open(&guard, pool, read_only, io_timeout, commit_failed).await
    }

    /// The mount adapter already checked mountinfo and holds the control
    /// guard through the FUSE startup handshake. Keep the worker exclusion
    /// in the session itself so in-process users obey the same lifetime.
    pub async fn open(
        guard: &Guard,
        pool: Pool,
        read_only: bool,
        io_timeout: Duration,
        commit_failed: fn(Errno) -> !,
    ) -> anyhow::Result<Self> {
        Self::open_with(
            guard,
            pool,
            read_only,
            io_timeout,
            CommitPolicy::Terminate(commit_failed),
        )
        .await
    }

    pub(crate) async fn open_with(
        guard: &Guard,
        pool: Pool,
        read_only: bool,
        io_timeout: Duration,
        commit_policy: CommitPolicy,
    ) -> anyhow::Result<Self> {
        let volume = guard.volume();
        let worker = guard.claim_worker().await?;
        let mut db = pool.get_conn().await?;
        let view = layer::prepare_mount(&mut db, volume).await?;
        anyhow::ensure!(
            !view.legacy || read_only,
            "legacy volume is read-only; use mount --read-only and reimport to enable writes"
        );
        let native_append = if read_only {
            false
        } else {
            use mysql_async::prelude::Queryable;
            let version: String = db
                .query_first("SELECT VERSION()")
                .await?
                .unwrap_or_default();
            !version.contains("MariaDB")
        };
        drop(db);
        Ok(Self {
            read_only,
            native_append,
            refs: Mutex::default(),
            metadata: matches!(commit_policy, CommitPolicy::Disconnect(_)).then(Box::default),
            epoch: AtomicU64::new(0),
            volume,
            layers: RwLock::new(Mounted::new(view)),
            baseline: Weak::new(),
            lane: None,
            _worker: worker,
            pool,
            runtime: Handle::current(),
            io_timeout,
            commit_policy,
        })
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    pub(crate) fn connection(&self) -> Option<&MountConnection> {
        match &self.commit_policy {
            CommitPolicy::Terminate(_) => None,
            CommitPolicy::Disconnect(connection) => Some(connection),
        }
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.connection().is_some_and(|c| c.failure().is_some()) {
            return Err(Failure(Errno::ENOTCONN));
        }
        Ok(())
    }

    pub(crate) fn volume(&self) -> Volume {
        self.volume
    }

    pub(crate) fn read_only(&self) -> bool {
        self.read_only
    }

    // FUSE owns the reply and waits on its callback thread. Move owned
    // content requests onto the shared runtime, including private reads.
    // Standalone mounts retain the original inline path.
    pub(crate) fn fetch_small(self: &Arc<Self>, ids: Vec<u64>) -> Result<Contents> {
        if self.lane.is_none() {
            return self.read_small(ids);
        }
        let session = self.clone();
        let request = self.begin()?;
        self.submit(async move { session.ordered(&ids, request).await?.small(ids).await })
    }

    pub(crate) fn fetch(self: &Arc<Self>, id: u64, offset: u64, size: u32) -> Result<bytes::Bytes> {
        let Some(lane) = &self.lane else {
            return self.read(id, offset, size);
        };
        let request = self.begin()?;
        if let Some(data) = self.try_range(id, offset, size) {
            lane.check_size(size as usize)?;
            request.check_deadline()?;
            return Ok(data);
        }
        let session = self.clone();
        self.submit(async move {
            session
                .ordered(&[id], request)
                .await?
                .range(id, offset, size)
                .await
        })
    }

    fn submit<T: Send + 'static>(
        &self,
        job: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        self.runtime
            .block_on(self.runtime.spawn(job))
            .map_err(|_| Failure(Errno::EIO))?
    }

    pub(crate) fn read_small(&self, ids: Vec<u64>) -> Result<Contents> {
        self.runtime.block_on(self.batch(ids))
    }

    async fn batch(&self, ids: Vec<u64>) -> Result<Contents> {
        self.read_plan(&ids).await?.small(ids).await
    }

    pub(crate) fn read(&self, id: u64, offset: u64, size: u32) -> Result<bytes::Bytes> {
        self.runtime.block_on(self.range(id, offset, size))
    }

    async fn range(&self, id: u64, offset: u64, size: u32) -> Result<bytes::Bytes> {
        self.read_plan(&[id]).await?.range(id, offset, size).await
    }

    // A fair read acquisition is a local fence for earlier writes. Writes
    // already commit synchronously, so a fence needs no connection or SQL.
    pub(crate) fn sync(&self) -> Result<()> {
        self.runtime.block_on(self.fence())
    }

    async fn fence(&self) -> Result<()> {
        let _ordered = timeout_at(Instant::now() + self.io_timeout, self.layers.read())
            .await
            .map_err(|_| Failure(Errno::ETIMEDOUT))?;
        self.check()
    }

    // Both lookup references (including O_PATH) and open handles pin the
    // object. FORGET and RELEASE can arrive in either order on worker threads.
    pub(crate) fn pin(&self, ids: impl IntoIterator<Item = u64>) {
        if !self.read_only {
            let mut refs = self.refs.lock().unwrap();
            for id in ids {
                refs.entry(id).or_default().count += 1;
            }
        }
    }

    pub(crate) fn detached(&self, id: u64) -> bool {
        !self.read_only
            && self
                .refs
                .lock()
                .unwrap()
                .get(&id)
                .is_some_and(|r| r.detached)
    }

    pub(crate) fn unpin(&self, id: u64, count: u64) -> Result<()> {
        if self.read_only {
            return Ok(());
        }
        let mut refs = self.refs.lock().unwrap();
        let state = refs.get_mut(&id).ok_or(Failure(Errno::EBADF))?;
        state.count = state.count.checked_sub(count).ok_or(Failure(Errno::EIO))?;
        if state.count != 0 {
            return Ok(());
        }
        let detached = state.detached;
        refs.remove(&id);
        drop(refs);
        if detached {
            self.runtime
                .block_on(self.transaction(None, async |tx, writer| {
                    writer.view.namespace().release_detached(tx, id).await?;
                    Ok(((), [id]))
                }))?;
        }
        Ok(())
    }

    pub(crate) fn edit(&self, id: u64, edit: Edit<'_>) -> Result<Metadata> {
        self.runtime.block_on(self.modify(id, edit))
    }

    async fn modify(&self, id: u64, edit: Edit<'_>) -> Result<Metadata> {
        let bytes = match &edit {
            Edit::Write { data, .. } => data.len(),
            Edit::Set { .. } => 0,
        };
        self.transaction(Some(bytes), async |tx, writer| {
            let meta = writer
                .view
                .object(id)
                .edit(tx, edit, self.native_append)
                .await?;
            Ok((meta, [id]))
        })
        .await
    }

    pub(crate) fn insert(&self, key: Name<'_>, mode: u16, link: Option<&[u8]>) -> Result<Metadata> {
        self.runtime.block_on(self.transaction(
            Some(link.map_or(0, <[u8]>::len)),
            async |tx, writer| {
                let id = writer.allocate(tx).await?;
                let meta = writer
                    .view
                    .namespace()
                    .insert(tx, id, key, mode, link)
                    .await?;
                Ok((meta, [id, key.0]))
            },
        ))
    }

    /// Also handles replacement. Hold the reference lock through commit so a
    /// concurrent RELEASE cannot miss the transition to an unlinked object.
    pub(crate) fn change_name(&self, key: Name<'_>, change: Change<'_>) -> Result<()> {
        let mut refs = self.refs.lock().unwrap();
        let removed = self
            .runtime
            .block_on(self.transaction(Some(0), async |tx, writer| {
                writer
                    .view
                    .namespace()
                    .change(tx, key, change, |id| refs.contains_key(&id))
                    .await
            }))?;
        if let Some(state) = removed.and_then(|id| refs.get_mut(&id)) {
            state.detached = true;
        }
        Ok(())
    }

    fn begin(&self) -> Result<Request> {
        self.check()?;
        Ok(Request {
            deadline: Instant::now() + self.io_timeout,
            _permits: self.lane.as_ref().map(|lane| lane.enter()).transpose()?,
        })
    }

    async fn transaction<T, const N: usize>(
        &self,
        payload: Option<usize>,
        run: impl AsyncFnOnce(&mut Transaction<'_>, &mut Writer) -> Result<(T, [u64; N])>,
    ) -> Result<T> {
        if self.read_only {
            return Err(Failure(Errno::EROFS));
        }
        // Publish the view, lease and affected IDs together after COMMIT.
        // Final RELEASE must still be able to retire an orphan when logical
        // admission is full. It competes normally for the physical turn.
        let request = if payload.is_some() {
            self.begin()?
        } else {
            Request {
                deadline: Instant::now() + self.io_timeout,
                _permits: None,
            }
        };
        let mut current = request.wait(self.layers.write()).await?;
        self.check()?;
        let result = request
            .run(self, payload.unwrap_or(0), async |db| {
                let mut writer = current.stage();
                if self.connection().is_some() {
                    writer.prepare_change(db).await?;
                }
                let mut tx = db.start_transaction(TxOpts::default()).await?;
                let edit = async {
                    writer.lock(&mut tx, self.volume).await?;
                    run(&mut tx, &mut writer).await
                }
                .await;
                match edit {
                    Ok((value, touched)) => {
                        self.commit_policy.commit(tx, request.deadline).await?;
                        if let Some(cache) = &self.metadata {
                            cache.lock().unwrap().invalidate(&touched);
                        }
                        current.publish(writer, touched);
                        Ok(value)
                    }
                    Err(error) => {
                        tx.rollback().await?;
                        Err(error)
                    }
                }
            })
            .await;
        // Discard speculative reads even after a failed statement.
        self.epoch.fetch_add(1, Ordering::AcqRel);
        result
    }
}

struct Request {
    deadline: Instant,
    _permits: Option<[OwnedSemaphorePermit; 2]>,
}

impl Request {
    fn check_deadline(&self) -> Result<()> {
        if Instant::now() >= self.deadline {
            return Err(Failure(Errno::ETIMEDOUT));
        }
        Ok(())
    }

    // One deadline covers session ordering, scheduling, pool checkout and SQL.
    async fn wait<T>(&self, future: impl Future<Output = T>) -> Result<T> {
        self.check_deadline()?;
        timeout_at(self.deadline, future)
            .await
            .map_err(|_| Failure(Errno::ETIMEDOUT))
    }

    async fn run<T, E: Into<Failure>>(
        &self,
        session: &VolumeSession,
        bytes: usize,
        run: impl AsyncFnOnce(&mut Conn) -> std::result::Result<T, E>,
    ) -> Result<T> {
        let _turn = self
            .wait(scheduler::turn(session.lane.as_deref(), bytes))
            .await??;
        let mut db = self.wait(session.pool.get_conn()).await??;
        let result = self.wait(run(&mut db)).await;
        if result.is_err() || session.check().is_err() {
            // Discard a partial response or suspect connection, never the pool.
            let _ = db.disconnect().now_or_never();
        }
        result?.map_err(Into::into)
    }
}
