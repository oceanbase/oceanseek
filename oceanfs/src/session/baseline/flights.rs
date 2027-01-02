//! Only a Pin can admit work. Its identity already includes the store, exact
//! baseline and pool. Never index by a workspace name or a bare global inode.
mod cache;
use super::*;
use crate::object::{SMALL_BATCH, SMALL_FILE};
use bytes::Bytes;
use cache::Cache;
use tokio::sync::watch;

// Bound both the registry scan and bytes requested from OceanSeek. Overflow
// uses the original single statement before subscribing to any of its parts.
const MAX_BATCHES: usize = 64;
const MAX_BYTES: usize = 8 << 20;
const MAX_WAITERS: usize = 1024;

// Only a batch of complete files or a prefix checked against the stored
// length can satisfy a different range. Other results retain their bounds.
#[derive(Debug)]
struct Fetched {
    rows: Contents,
    whole: bool,
}

type Reply = Option<Result<Arc<Fetched>>>;
type Reader = Arc<watch::Receiver<Reply>>;

#[derive(Default)]
pub(super) struct Flights(Mutex<Registry>);

#[derive(Default)]
struct Registry {
    active: Vec<Batch>,
    cache: Option<Box<Cache>>,
}

impl Flights {
    pub(super) fn try_range(&self, id: u64, offset: u64, size: u32) -> Option<Bytes> {
        self.0
            .try_lock()
            .ok()?
            .cache
            .as_ref()?
            .range(id, offset, size)
    }

    pub(super) fn set_cache(&self, bytes: usize) {
        let cache = (bytes != 0).then(|| Box::new(Cache::new(bytes)));
        let old = std::mem::replace(&mut self.0.lock().unwrap().cache, cache);
        drop(old);
    }
}

struct Batch {
    query: Query,
    readers: Weak<watch::Receiver<Reply>>,
    sealed: bool,
}

#[derive(Clone, PartialEq)]
enum Query {
    Small(Vec<u64>),
    Range(u64, u64, u32),
}

impl Query {
    fn bytes(&self) -> usize {
        match self {
            Self::Small(ids) => ids.len() * SMALL_FILE as usize,
            Self::Range(_, _, size) => *size as usize,
        }
    }

    async fn execute(self, db: &mut Conn, view: View, cache: bool) -> Result<Fetched> {
        match self {
            Self::Small(ids) => Ok(Fetched {
                rows: view.read_small(db, ids).await?,
                whole: true,
            }),
            Self::Range(id, 0, size) if cache && size != 0 => {
                let (length, data) = view
                    .object(id)
                    .read_prefix(db, size)
                    .await?
                    .ok_or(Failure(Errno::ENOENT))?;
                if data.len() as u64 != length.min(u64::from(size)) {
                    return Err(Failure(Errno::EIO));
                }
                Ok(Fetched {
                    rows: vec![(id, data.into())],
                    whole: length <= u64::from(size),
                })
            }
            Self::Range(id, offset, size) => {
                let data = view
                    .object(id)
                    .read(db, offset, size)
                    .await?
                    .ok_or(Failure(Errno::ENOENT))?;
                Ok(Fetched {
                    rows: vec![(id, data.into())],
                    whole: false,
                })
            }
        }
    }
}

impl Pin {
    // The caller owns every returned subscription before any checkout starts.
    // At most one new query is needed, even for partially overlapping groups.
    fn subscribe(
        self: &Arc<Self>,
        wanted: &mut Query,
        hits: &mut Contents,
    ) -> Option<(Vec<Reader>, Option<Dispatch>)> {
        // Lookup and joining a flight share a lock with publication and
        // retirement. A just-finished query cannot slip between the two.
        let mut registry = self.flights.0.lock().unwrap();
        if let Some(cache) = &registry.cache
            && cache.take_hits(wanted, hits)
        {
            return Some((Vec::new(), None));
        }
        let active = &mut registry.active;
        let mut missing = wanted.clone();
        let waiters: usize = active.iter().map(|b| b.readers.strong_count()).sum();
        let available = MAX_WAITERS.saturating_sub(waiters);
        if available == 0 {
            return None;
        }
        let mut readers = Vec::new();
        let mut bytes = 0;
        for batch in active.iter() {
            bytes += batch.query.bytes();
            let Some(reader) = batch.readers.upgrade() else {
                continue;
            };
            // Identical scan groups and exact ranges take the same fast path.
            if batch.query == missing {
                readers.push(reader);
                return (readers.len() <= available).then_some((readers, None));
            }
            if let (Query::Small(ids), Query::Small(keys)) = (&mut missing, &batch.query) {
                let before = ids.len();
                ids.retain(|id| !keys.contains(id));
                if ids.len() != before {
                    readers.push(reader);
                }
                if ids.is_empty() {
                    return (readers.len() <= available).then_some((readers, None));
                }
            }
        }
        if readers.len() >= available || bytes + missing.bytes() > MAX_BYTES {
            return None;
        }
        if let Query::Small(ids) = &missing {
            for batch in active.iter_mut() {
                if !batch.sealed
                    && let Query::Small(keys) = &mut batch.query
                    && keys.len() + ids.len() <= SMALL_BATCH
                    && let Some(reader) = batch.readers.upgrade()
                {
                    keys.extend(ids);
                    if !readers.iter().any(|r| Arc::ptr_eq(r, &reader)) {
                        readers.push(reader);
                    }
                    return Some((readers, None));
                }
            }
        }
        if active.len() >= MAX_BATCHES {
            return None;
        }
        let (send, receive) = watch::channel(None);
        let reader = Arc::new(receive);
        let weak = Arc::downgrade(&reader);
        readers.push(reader);
        active.push(Batch {
            query: missing,
            readers: weak.clone(),
            sealed: false,
        });
        Some((
            readers,
            Some(Dispatch {
                slot: Slot {
                    pin: self.clone(),
                    weak,
                    completed: None,
                },
                send,
            }),
        ))
    }
}

// The registry holds only weak subscriptions. Once the last one drops,
// no late reader can revive a cancelled query while it is being discarded.
struct Slot {
    pin: Arc<Pin>,
    weak: Weak<watch::Receiver<Reply>>,
    completed: Option<Arc<Fetched>>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut registry = self.pin.flights.0.lock().unwrap();
        let pos = registry
            .active
            .iter()
            .position(|b| b.readers.ptr_eq(&self.weak))
            .unwrap();
        let batch = registry.active.remove(pos);
        if let Some(result) = &self.completed
            && self.weak.strong_count() != 0
            && self.pin.accepting.load(Ordering::Acquire)
            && let Some(cache) = &mut registry.cache
        {
            cache.publish(&batch.query, &result.rows, result.whole);
        }
    }
}

struct Dispatch {
    slot: Slot,
    send: watch::Sender<Reply>,
}

impl Dispatch {
    fn seal(&self) -> (Query, bool) {
        let mut registry = self.slot.pin.flights.0.lock().unwrap();
        let batch = registry
            .active
            .iter_mut()
            .find(|b| b.readers.ptr_eq(&self.slot.weak))
            .unwrap();
        batch.sealed = true;
        (batch.query.clone(), registry.cache.is_some())
    }

    async fn run(mut self, pool: Pool, lane: Option<Arc<scheduler::Lane>>, bytes: usize) {
        let result = self
            .fetch(pool, lane.as_deref(), bytes, Query::execute)
            .await
            .map(Arc::new);
        self.slot.completed = result.as_ref().ok().cloned();
        drop(self.slot);
        let _ = self.send.send(Some(result));
    }

    async fn fetch(
        &self,
        pool: Pool,
        lane: Option<&scheduler::Lane>,
        bytes: usize,
        read: impl AsyncFnOnce(Query, &mut Conn, View, bool) -> Result<Fetched>,
    ) -> Result<Fetched> {
        let _turn = tokio::select! {
            biased;
            _ = self.send.closed() => return Err(Failure(Errno::ECANCELED)),
            turn = scheduler::turn(lane,bytes) => turn?,
        };
        let mut db = tokio::select! {
            biased;
            _ = self.send.closed() => return Err(Failure(Errno::ECANCELED)),
            db = pool.get_conn() => db?,
        };
        // Leave the group open while queued for a connection. Never sleep to
        // manufacture overlap. No registry lock spans I/O or result delivery.
        #[cfg(test)]
        self.slot.pin.checkouts.fetch_add(1, Ordering::Relaxed);
        let (query, cache) = self.seal();
        tokio::select! {
            biased;
            _ = self.send.closed() => {
                let _ = db.disconnect().now_or_never();
                Err(Failure(Errno::ECANCELED))
            }
            rows = read(query, &mut db, self.slot.pin.view, cache) => rows,
        }
    }
}

async fn collect(readers: Vec<Reader>, mut wanted: Query, mut rows: Contents) -> Result<Contents> {
    // The retained hits and in-flight rows have disjoint keys. A failed
    // remainder fails the whole read, never a partial success or retry.
    for reader in readers {
        let mut rx = reader.as_ref().clone();
        rx.changed().await.map_err(|_| Failure(Errno::EIO))?;
        let result = rx.borrow().clone().ok_or(Failure(Errno::EIO))??;
        for (id, data) in &result.rows {
            if let Query::Small(ids) = &mut wanted {
                let Some(i) = ids.iter().position(|key| key == id) else {
                    continue;
                };
                ids.swap_remove(i);
            }
            rows.push((*id, data.clone()));
        }
    }
    Ok(rows)
}

impl Read<'_> {
    async fn shared(&self, mut query: Query) -> Option<Result<Contents>> {
        let pin = self.pin.as_ref()?;
        if let Some(lane) = &self.session.lane
            && let Err(error) = lane.check_size(query.bytes())
        {
            return Some(Err(error));
        }
        let mut hits = Vec::with_capacity(match &query {
            Query::Small(ids) => ids.len(),
            Query::Range(..) => 1,
        });
        let (readers, start) = pin.subscribe(&mut query, &mut hits)?;
        if let Some(start) = start {
            // Queued small groups can still grow until checkout. Reserve
            // their full window once, regardless of the subscriber count.
            let bytes = match query {
                Query::Small(_) => SMALL_BATCH * SMALL_FILE as usize,
                Query::Range(..) => query.bytes(),
            };
            let session = self.session;
            session
                .runtime
                .spawn(start.run(session.pool.clone(), session.lane.clone(), bytes));
        }
        Some(
            self.request
                .wait(collect(readers, query, hits))
                .await
                .and_then(|rows| rows),
        )
    }

    pub(in crate::session) async fn small(self, ids: Vec<u64>) -> Result<Contents> {
        if self.pin.is_some()
            && ids.len() <= SMALL_BATCH
            && let Some(rows) = self.shared(Query::Small(ids.clone())).await
        {
            return rows;
        }
        self.direct(ids.len() * SMALL_FILE as usize, async |db, view| {
            view.read_small(db, ids).await
        })
        .await
    }

    pub(in crate::session) async fn range(self, id: u64, offset: u64, size: u32) -> Result<Bytes> {
        if let Some(rows) = self.shared(Query::Range(id, offset, size)).await {
            return rows?
                .pop()
                .map(|(_, data)| data)
                .ok_or(Failure(Errno::ENOENT));
        }
        self.direct(size as usize, async |db, view| {
            view.object(id).read(db, offset, size).await
        })
        .await?
        .map(Bytes::from)
        .ok_or(Failure(Errno::ENOENT))
    }
}

#[cfg(test)]
impl Pin {
    pub(super) fn subscribers(&self) -> usize {
        self.flights
            .0
            .lock()
            .unwrap()
            .active
            .iter()
            .map(|b| b.readers.strong_count())
            .sum()
    }
}

#[cfg(test)]
mod tests;
