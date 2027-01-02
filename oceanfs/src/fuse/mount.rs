//! One kernel connection per mount, even when sessions share an executor.
use super::OceanFs;
use crate::{
    VolumeSession,
    lifecycle::MountConnection,
    mountinfo::{PREFIX, mounts},
    volume::Volume,
};
use anyhow::{Context, Result, ensure};
use fuser::{BackgroundSession, Config, MountOption, Session};
use nix::errno::Errno;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

/// FUSE callback threads per mount. SQL concurrency is budgeted separately.
pub const WORKERS: usize = 4;

/// Hold the original directory lock until fuser drops its path-based
/// unmount handle. An external unmount can expose that directory first.
pub struct MountPoint {
    _dir: fs::File,
    path: PathBuf,
    volume: Volume,
}

impl MountPoint {
    /// The caller supplies the canonical path.
    pub fn lock(path: &Path, volume: Volume) -> Result<Self> {
        let dir = fs::File::open(path)?;
        dir.try_lock().context("mountpoint is busy")?;
        for (mounted, id) in mounts()? {
            ensure!(mounted != path, "mountpoint is already in use");
            ensure!(id != Some(volume), "workspace is already mounted");
        }
        ensure!(
            fs::read_dir(path)?.next().is_none(),
            "mountpoint must be empty"
        );

        Ok(Self {
            _dir: dir,
            path: path.into(),
            volume,
        })
    }

    pub fn spawn(&self, storage: VolumeSession) -> Result<BackgroundSession> {
        let volume = self.volume;
        ensure!(storage.volume() == volume, "mount volume changed");
        let source = format!("{PREFIX}{}", volume.database());
        let mut config = Config::default();
        config.n_threads = Some(WORKERS);
        config.mount_options = vec![
            MountOption::FSName(source),
            MountOption::Subtype("oceanfs".into()),
            if storage.read_only() {
                MountOption::RO
            } else {
                MountOption::RW
            },
            MountOption::NoAtime,
            MountOption::DefaultPermissions,
            MountOption::NoDev,
            MountOption::NoSuid,
        ];

        let fs = OceanFs::new(storage);
        let storage = fs.session.clone();
        let session = Session::new(fs, &self.path, &config)?;
        if let Some(connection) = storage.connection() {
            connection.arm(&self.path, volume)?;
        }
        Ok(session.spawn()?)
    }
}

/// The host owns teardown. After a failed COMMIT, close application handles,
/// explicitly unmount the disconnected root and verify the workspace before
/// serving it again. Joining a FUSE worker is a blocking operation.
pub struct MountedWorkspace {
    // Field order matters on drop. Retire the path-based handle first.
    pub(crate) session: BackgroundSession,
    pub(crate) _point: MountPoint,
    pub(crate) connection: Arc<MountConnection>,
}

impl MountedWorkspace {
    /// Wait for the FUSE workers after an external unmount or abort.
    pub fn join(self) -> std::io::Result<()> {
        self.session.join()
    }

    /// Unmount and wait for this mount's FUSE workers.
    pub fn umount_and_join(self) -> std::io::Result<()> {
        self.session.umount_and_join()
    }

    /// The first COMMIT failure permanently seals this session.
    pub fn failure(&self) -> Option<Errno> {
        self.connection.failure()
    }

    /// If the kernel rejected the abort, the session remains sealed.
    pub fn abort_error(&self) -> Option<&std::io::Error> {
        self.connection.abort_error()
    }
}
