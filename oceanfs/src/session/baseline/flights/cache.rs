//! Completed bytes belong to one protected Pin. The caller has already
//! checked the session's origin for every ID, including all batch members.
use super::{Bytes, Contents, Query, SMALL_FILE};
use std::collections::{HashMap, VecDeque};

// Charge tiny values too, so an empty-file workload cannot grow the index
// without bound. Large streaming reads should not evict the entire scan.
const MIN_CHARGE: usize = 256;
const MAX_VALUE: usize = 128 << 10;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Key {
    Whole(u64),
    Range(u64, u64, u32),
}

pub(super) struct Cache {
    limit: usize,
    used: usize,
    data: HashMap<Key, Bytes>,
    order: VecDeque<Key>,
}

impl Cache {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            used: 0,
            data: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    // Return only the requested IDs. Leave the remainder for one ordinary
    // P2 subscription, including partial overlap with an existing flight.
    pub(super) fn take_hits(&self, query: &mut Query, hits: &mut Contents) -> bool {
        match query {
            Query::Small(ids) => {
                ids.retain(|id| {
                    if let Some(data) = self.data.get(&Key::Whole(*id))
                        && data.len() <= SMALL_FILE as usize
                    {
                        hits.push((*id, data.clone()));
                        return false;
                    }
                    true
                });
                ids.is_empty()
            }
            Query::Range(id, offset, size) => {
                let Some(data) = self.range(*id, *offset, *size) else {
                    return false;
                };
                hits.push((*id, data));
                true
            }
        }
    }

    pub(super) fn range(&self, id: u64, offset: u64, size: u32) -> Option<Bytes> {
        if let Some(whole) = self.data.get(&Key::Whole(id)) {
            let start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(whole.len());
            let len = (whole.len() - start).min(size as usize);
            return Some(whole.slice(start..start + len));
        }
        self.data.get(&Key::Range(id, offset, size)).cloned()
    }

    pub(super) fn publish(&mut self, query: &Query, rows: &[(u64, Bytes)], whole: bool) {
        for (id, bytes) in rows {
            let key = match query {
                Query::Small(_) => Key::Whole(*id),
                Query::Range(_, 0, _) if whole => Key::Whole(*id),
                Query::Range(..) if bytes.is_empty() => continue,
                Query::Range(_, offset, size) => Key::Range(*id, *offset, *size),
            };
            let charge = bytes.len().max(MIN_CHARGE);
            if charge > self.limit.min(MAX_VALUE) || self.data.contains_key(&key) {
                continue;
            }
            // FIFO keeps hits read-only. No timer, recency list or per-agent copy.
            while self.used > self.limit - charge {
                let oldest = self.order.pop_front().unwrap();
                self.used -= self.data.remove(&oldest).unwrap().len().max(MIN_CHARGE);
            }
            self.order.push_back(key);
            self.data.insert(key, bytes.clone());
            self.used += charge;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(cache: &Cache, mut query: Query) -> Option<Bytes> {
        let mut hits = vec![];
        cache
            .take_hits(&mut query, &mut hits)
            .then(|| hits.pop().unwrap().1)
    }

    #[test]
    fn exact_prefix_cannot_prove_eof_and_partial_ranges_never_become_files() {
        let mut cache = Cache::new(4096);
        let head = Query::Range(1, 0, 4);
        let tail = Query::Range(1, 4, 8);
        let full = Query::Range(1, 0, 8);
        let batch = Query::Small(vec![1]);
        let bytes = Bytes::from_static(b"abcdef");
        cache.publish(&head, &[(1, bytes.slice(..4))], false);
        cache.publish(&tail, &[(1, bytes.slice(4..))], false);
        assert_eq!(read(&cache, head).unwrap(), b"abcd"[..]);
        assert_eq!(read(&cache, tail).unwrap(), b"ef"[..]);
        assert!(read(&cache, full.clone()).is_none());
        assert!(read(&cache, batch.clone()).is_none());
        cache.publish(&full, &[(1, bytes.clone())], true);
        assert_eq!(read(&cache, batch).unwrap().as_ptr(), bytes.as_ptr());
        assert_eq!(read(&cache, Query::Range(1, 2, 3)).unwrap(), b"cde"[..]);
        assert!(
            read(&cache, Query::Range(1, u64::MAX, 4))
                .unwrap()
                .is_empty()
        );
        assert!(read(&cache, Query::Range(1, 1, 0)).unwrap().is_empty());
    }

    #[test]
    fn retained_bytes_and_tiny_entries_are_bounded() {
        let mut cache = Cache::new(2 * MIN_CHARGE);
        for id in 0..1024 {
            let query = Query::Small(vec![id]);
            let rows = vec![(id, Bytes::new())];
            cache.publish(&query, &rows, true);
            cache.publish(&query, &rows, true);
            assert!(cache.used <= cache.limit && cache.order.len() <= 2);
            assert_eq!(cache.data.len(), cache.order.len());
        }
        assert!(read(&cache, Query::Small(vec![1021])).is_none());
        assert!(read(&cache, Query::Small(vec![1022])).unwrap().is_empty());
        let query = Query::Range(1, 0, 1024);
        cache.publish(&query, &[(1, Bytes::new())], false);
        cache.publish(&query, &[(1, Bytes::from(vec![0; 1024]))], false);
        assert!(read(&cache, query).is_none());
        assert_eq!(cache.data.len(), 2);
    }
}
