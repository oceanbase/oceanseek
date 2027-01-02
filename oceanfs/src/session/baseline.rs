//! A batch borrows a published, clean workspace. Its catalog row already
//! keeps the store and shared layer alive. Hold the local lifecycle guard
//! instead of inventing another durable reference or a long SQL transaction.
mod flights;
use super::*;
use crate::{
    catalog::Workspace,
    fuse::{MountPoint, MountedWorkspace},
    layer::mount::Origin,
};
use anyhow::{Context, ensure};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use tokio::sync::RwLockReadGuard;

/// Owns admission to a batch in one Linux mount and network namespace.
/// Dropping the owner closes admission. Only reads already admitted can
/// keep the original binding alive. Idle sessions hold weak references.
pub struct Baseline {
    pool: Pool,
    pub(super) scheduler: Option<Arc<scheduler::Scheduler>>,
    pin: Arc<Pin>,
}

pub(super) struct Pin {
    guard: Guard,
    view: View,
    accepting: AtomicBool,
    flights: flights::Flights,
    #[cfg(test)]
    checkouts: AtomicU64,
}

impl Pin {
    fn new(guard: Guard, view: View) -> Self {
        Self {
            guard,
            view,
            accepting: AtomicBool::new(true),
            flights: flights::Flights::default(),
            #[cfg(test)]
            checkouts: AtomicU64::new(0),
        }
    }
}

impl Baseline {
    /// Start a batch by forking its first child from a known stable ID.
    /// The ordinary fork's locking read also verifies the baseline. A
    /// private head must be frozen separately before starting a batch.
    pub async fn start(
        pool: Pool,
        source: Volume,
        first: &Workspace,
    ) -> anyhow::Result<(Self, Volume)> {
        let guard = Guard::lock(source)?;
        guard.ensure_unmounted()?;
        // Exclude a lazy unmount or a worker still finishing its last write.
        // Holding the control guard prevents any new worker from taking over.
        let _drained = guard.claim_worker().await?;
        let mut tx = pool.start_transaction(TxOpts::default()).await?;
        let view = layer::lock_binding(&mut tx, source)
            .await?
            .context("expected a published layered workspace")?;
        ensure!(view.private().is_none(), "baseline has a private head");
        let child = layer::fork_locked(tx, source, view, first).await?;
        let pin = Arc::new(Pin::new(guard, view));
        Ok((
            Self {
                pool,
                pin,
                scheduler: None,
            },
            child,
        ))
    }

    /// Set the completed immutable-content budget for this batch in bytes.
    /// Disabled by default. Reconfiguration discards retained entries. The
    /// budget is separate from in-flight requests and mount-local windows.
    pub fn set_read_cache(&self, bytes: usize) {
        self.pin.flights.set_cache(bytes);
    }

    /// Subsequent forks use the same source ID, even if a caller discards
    /// the original name. Independent CLI forks may also take the row lock.
    pub async fn fork(&self, target: &Workspace) -> anyhow::Result<Volume> {
        let mut db = self.pool.get_conn().await?;
        layer::fork(&mut db, self.pin.guard.volume(), target).await
    }

    /// Use the same database pool as the protected binding. The read plan
    /// still checks each session's own starting view and local changes.
    pub async fn session(
        &self,
        volume: Volume,
        read_only: bool,
        io_timeout: Duration,
        commit_failed: fn(Errno) -> !,
    ) -> anyhow::Result<VolumeSession> {
        let session = VolumeSession::new(
            volume,
            self.pool.clone(),
            read_only,
            io_timeout,
            commit_failed,
        )
        .await?;
        Ok(self.attach(session))
    }

    fn attach(&self, mut session: VolumeSession) -> VolumeSession {
        session.baseline = Arc::downgrade(&self.pin);
        if let Some(scheduler) = &self.scheduler {
            session.runtime = scheduler.executor.clone();
            session.lane = Some(Arc::new(scheduler::Lane::new(scheduler, session.volume)));
        }
        session
    }

    /// Mount a layered workspace in this process. Requires writable fusectl.
    /// Each workspace gets its own abort handle before accepting requests.
    pub async fn mount_writable(
        &self,
        volume: Volume,
        path: &Path,
        io_timeout: Duration,
    ) -> anyhow::Result<MountedWorkspace> {
        let guard = Guard::lock(volume)?;
        let path = path.to_owned();
        let point =
            tokio::task::spawn_blocking(move || MountPoint::lock(&path.canonicalize()?, volume))
                .await??;
        let connection = Arc::new(MountConnection::default());
        let storage = tokio::time::timeout(
            io_timeout,
            VolumeSession::open_with(
                &guard,
                self.pool.clone(),
                false,
                io_timeout,
                CommitPolicy::Disconnect(connection.clone()),
            ),
        )
        .await
        .context("volume initialization timed out")??;
        let storage = self.attach(storage);
        tokio::task::spawn_blocking(move || {
            let session = point.spawn(storage)?;
            drop(guard);
            Ok(MountedWorkspace {
                session,
                _point: point,
                connection,
            })
        })
        .await?
    }
}

impl Drop for Baseline {
    fn drop(&mut self) {
        self.pin.accepting.store(false, Ordering::Release);
    }
}

// Keep the session read lock and any baseline reference from before pool
// checkout through the last use of the query, including timeout cleanup.
pub(super) struct Read<'a> {
    request: Request,
    session: &'a VolumeSession,
    current: RwLockReadGuard<'a, Mounted>,
    pin: Option<Arc<Pin>>,
}

impl VolumeSession {
    #[cfg(test)]
    pub(super) fn plan(&self, ids: &[u64]) -> Read<'_> {
        self.runtime.block_on(self.read_plan(ids)).unwrap()
    }

    pub(super) async fn read_plan(&self, ids: &[u64]) -> Result<Read<'_>> {
        self.ordered(ids, self.begin()?).await
    }

    fn shared_pin(&self, mount: &Mounted, ids: &[u64]) -> Option<Arc<Pin>> {
        if ids.is_empty() {
            return None;
        }
        self.baseline.upgrade().filter(|pin| {
            pin.accepting.load(Ordering::Acquire)
                && ids
                    .iter()
                    .all(|&id| mount.origin(id) == Origin::Candidate(pin.view))
        })
    }

    // A hot FUSE range can reply on its callback thread. Never wait here
    // or overtake a queued writer. A miss enters the usual ordered path,
    // which checks the then-current view again before joining a flight.
    pub(super) fn try_range(&self, id: u64, offset: u64, size: u32) -> Option<bytes::Bytes> {
        let mount = self.layers.try_read().ok()?;
        self.check().ok()?;
        self.shared_pin(&mount, &[id])?
            .flights
            .try_range(id, offset, size)
    }

    pub(super) async fn ordered(&self, ids: &[u64], request: Request) -> Result<Read<'_>> {
        let current = request.wait(self.layers.read()).await?;
        self.check()?;
        // Only resolved content IDs are eligible. Metadata and mixed batches
        // stay on the complete view without a probe or a second statement.
        let pin = self.shared_pin(&current, ids);
        Ok(Read {
            session: self,
            request,
            current,
            pin,
        })
    }
}

impl Read<'_> {
    pub(super) fn check_deadline(&self) -> Result<()> {
        self.request.check_deadline()
    }

    #[cfg(test)]
    pub(super) fn run<T, E: Into<Failure>>(
        self,
        run: impl AsyncFnOnce(&mut Conn, View) -> std::result::Result<T, E>,
    ) -> Result<T> {
        self.session.runtime.block_on(self.direct(0, run))
    }

    pub(super) async fn direct<T, E: Into<Failure>>(
        self,
        bytes: usize,
        run: impl AsyncFnOnce(&mut Conn, View) -> std::result::Result<T, E>,
    ) -> Result<T> {
        let view = self
            .pin
            .as_ref()
            .map_or_else(|| self.current.view(), |pin| pin.view);
        self.request
            .run(self.session, bytes, async move |db| {
                #[cfg(test)]
                if let Some(pin) = &self.pin {
                    pin.checkouts.fetch_add(1, Ordering::Relaxed);
                }
                run(db, view).await
            })
            .await
    }
}

#[cfg(test)]
mod tests;
