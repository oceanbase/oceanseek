//! Admit logical operations before local ordering. Only the physical plans
//! left after coalescing compete for a turn, bytes and a database connection.
use super::*;
use crate::{
    catalog::Workspace,
    object::{SMALL_BATCH, SMALL_FILE},
};
use anyhow::ensure;
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

/// Bounds for one execution domain or one active workspace in it.
#[derive(Clone, Copy, Debug)]
pub struct Capacity {
    /// Includes queued requests and subscribers waiting on someone else's I/O.
    pub requests: usize,
    /// Maximum independent physical plans, including pool checkout.
    pub connections: usize,
    /// Maximum requested file payload in flight, excluding kernel pages.
    pub bytes: usize,
}

/// One access domain. Reuses the embedding application's Tokio workers and
/// pool. No workspace registration, background loop or per-volume timer.
pub struct WorkspaceRuntime {
    pool: Pool,
    scheduler: Arc<Scheduler>,
}

impl WorkspaceRuntime {
    /// Call inside the Tokio runtime that should drive shared work. Keep
    /// that runtime running until the attached sessions have shut down.
    pub fn new(pool: Pool, total: Capacity, workspace: Capacity) -> anyhow::Result<Self> {
        ensure!(
            workspace.requests > 0
                && workspace.requests <= total.requests
                && total.requests <= Semaphore::MAX_PERMITS,
            "invalid request limits"
        );
        ensure!(
            workspace.connections > 0 && workspace.connections <= total.connections,
            "invalid connection limits"
        );
        ensure!(
            workspace.bytes >= SMALL_BATCH * SMALL_FILE as usize && workspace.bytes <= total.bytes,
            "invalid payload limits"
        );
        Ok(Self {
            pool,
            scheduler: Arc::new(Scheduler {
                requests: Arc::new(Semaphore::new(total.requests)),
                executor: Handle::try_current()?,
                total,
                workspace,
                state: Mutex::default(),
            }),
        })
    }

    /// Batches share capacity but retain independent pins and flight tables.
    pub async fn start(
        &self,
        source: Volume,
        first: &Workspace,
    ) -> anyhow::Result<(Baseline, Volume)> {
        let (mut batch, child) = Baseline::start(self.pool.clone(), source, first).await?;
        batch.scheduler = Some(self.scheduler.clone());
        Ok((batch, child))
    }
}

pub(super) struct Scheduler {
    pub(super) executor: Handle,
    requests: Arc<Semaphore>,
    total: Capacity,
    workspace: Capacity,
    state: Mutex<State>,
}

pub(super) struct Lane {
    scheduler: Arc<Scheduler>,
    volume: Volume,
    requests: Arc<Semaphore>,
}

impl Lane {
    pub(super) fn new(scheduler: &Arc<Scheduler>, volume: Volume) -> Self {
        Self {
            scheduler: scheduler.clone(),
            volume,
            requests: Arc::new(Semaphore::new(scheduler.workspace.requests)),
        }
    }

    pub(super) fn check_size(&self, bytes: usize) -> Result<()> {
        if bytes > self.scheduler.workspace.bytes {
            return Err(Failure(Errno::EFBIG));
        }
        Ok(())
    }

    // Bound the queue *before* waiting on the session lock. Neither permit
    // reserves a connection. No buffer is copied on rejection.
    pub(super) fn enter(&self) -> Result<[OwnedSemaphorePermit; 2]> {
        fn take(s: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit> {
            s.clone()
                .try_acquire_owned()
                .map_err(|_| Failure(Errno::EAGAIN))
        }
        Ok([take(&self.requests)?, take(&self.scheduler.requests)?])
    }
}

#[derive(Default)]
struct Usage {
    running: usize,
    bytes: usize,
}

impl Usage {
    fn fits(&self, cap: Capacity, bytes: usize) -> bool {
        self.running < cap.connections && bytes <= cap.bytes - self.bytes
    }
    fn reserve(&mut self, bytes: usize) {
        self.running += 1;
        self.bytes += bytes;
    }
    fn release(&mut self, bytes: usize) {
        self.running -= 1;
        self.bytes -= bytes;
    }
}

#[derive(Default)]
struct Queue {
    usage: Usage,
    pending: VecDeque<Waiter>,
}

struct Waiter {
    id: u64,
    bytes: usize,
    wake: oneshot::Sender<()>,
}

#[derive(Default)]
struct State {
    next: u64,
    usage: Usage,
    queues: HashMap<Volume, Queue>,
    ready: VecDeque<Volume>,
    #[cfg(test)]
    peak: Usage,
}

impl Scheduler {
    // Each ready workspace appears once. Skip a locally saturated workspace.
    // If the next eligible head needs more global bytes, let existing reads
    // drain instead of starving it with a stream of smaller requests.
    fn dispatch(&self, state: &mut State) {
        let mut left = state.ready.len();
        while left > 0 && state.usage.running < self.total.connections {
            let volume = state.ready.pop_front().unwrap();
            let queue = state.queues.get_mut(&volume).unwrap();
            let bytes = queue.pending[0].bytes;
            if !queue.usage.fits(self.workspace, bytes) {
                state.ready.push_back(volume);
                left -= 1;
                continue;
            }
            if !state.usage.fits(self.total, bytes) {
                state.ready.push_front(volume);
                break;
            }
            let next = queue.pending.pop_front().unwrap();
            if !queue.pending.is_empty() {
                state.ready.push_back(volume);
            }
            state.usage.reserve(bytes);
            queue.usage.reserve(bytes);
            #[cfg(test)]
            {
                state.peak.running = state.peak.running.max(state.usage.running);
                state.peak.bytes = state.peak.bytes.max(state.usage.bytes);
            }
            // The ticket already exists. If cancellation raced with this
            // grant, dropping that ticket gives back the reservation.
            let _ = next.wake.send(());
            left = state.ready.len();
        }
    }
}

pub(super) struct Ticket<'a> {
    lane: &'a Lane,
    id: u64,
    bytes: usize,
}

pub(super) async fn turn(lane: Option<&Lane>, bytes: usize) -> Result<Option<Ticket<'_>>> {
    let Some(lane) = lane else { return Ok(None) };
    let scheduler = &lane.scheduler;
    lane.check_size(bytes)?;
    let (wake, granted) = oneshot::channel();
    let ticket = {
        let mut state = scheduler.state.lock().unwrap();
        state.next = state.next.wrapping_add(1);
        let id = state.next;
        let queue = state.queues.entry(lane.volume).or_default();
        queue.pending.push_back(Waiter { id, bytes, wake });
        if queue.pending.len() == 1 {
            state.ready.push_back(lane.volume);
        }
        scheduler.dispatch(&mut state);
        Ticket { lane, id, bytes }
    };
    granted.await.map_err(|_| Failure(Errno::EIO))?;
    Ok(Some(ticket))
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let scheduler = &self.lane.scheduler;
        let volume = self.lane.volume;
        let mut state = scheduler.state.lock().unwrap();
        let queue = state.queues.get_mut(&volume).unwrap();
        if let Some(index) = queue.pending.iter().position(|w| w.id == self.id) {
            queue.pending.remove(index);
            if queue.pending.is_empty() {
                state.ready.retain(|v| *v != volume);
            }
        } else {
            queue.usage.release(self.bytes);
            state.usage.release(self.bytes);
        }
        let queue = &state.queues[&volume];
        if queue.pending.is_empty() && queue.usage.running == 0 {
            state.queues.remove(&volume);
        }
        scheduler.dispatch(&mut state);
    }
}

#[cfg(test)]
mod tests;
