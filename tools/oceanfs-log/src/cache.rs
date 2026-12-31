// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! A byte-bounded cache that evicts the least recently used quarter at once.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

struct Inner<K> {
    map: HashMap<K, (Arc<Vec<u8>>, u64)>,
    bytes: usize,
    tick: u64,
}

pub struct Cache<K> {
    inner: Mutex<Inner<K>>,
    capacity: usize,
}

impl<K: Copy + Eq + Hash> Cache<K> {
    pub fn new(capacity: usize) -> Cache<K> {
        Cache { inner: Mutex::new(Inner { map: HashMap::new(), bytes: 0, tick: 0 }), capacity }
    }

    pub fn get(&self, key: K) -> Option<Arc<Vec<u8>>> {
        let mut inner = self.inner.lock().unwrap();
        inner.tick += 1;
        let tick = inner.tick;
        inner.map.get_mut(&key).map(|(value, used)| {
            *used = tick;
            value.clone()
        })
    }

    pub fn put(&self, key: K, value: Arc<Vec<u8>>) {
        if value.len() > self.capacity {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        inner.tick += 1;
        let tick = inner.tick;
        inner.bytes += value.len();
        if let Some((old, _)) = inner.map.insert(key, (value, tick)) {
            inner.bytes -= old.len();
        }
        if inner.bytes > self.capacity {
            let mut order: Vec<(u64, K)> = inner.map.iter().map(|(k, (_, used))| (*used, *k)).collect();
            order.sort_unstable_by_key(|(used, _)| *used);
            for (_, key) in order {
                if inner.bytes <= self.capacity / 4 * 3 {
                    break;
                }
                if let Some((old, _)) = inner.map.remove(&key) {
                    inner.bytes -= old.len();
                }
            }
        }
    }

    pub fn remove(&self, key: K) {
        let mut inner = self.inner.lock().unwrap();
        if let Some((old, _)) = inner.map.remove(&key) {
            inner.bytes -= old.len();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_the_least_recently_used_entries() {
        let cache = Cache::new(100);
        for key in 0..10 {
            cache.put(key, Arc::new(vec![0; 10]));
        }
        cache.get(0);
        cache.put(10, Arc::new(vec![0; 10]));
        assert!(cache.get(0).is_some());
        assert!(cache.get(10).is_some());
        assert!(cache.get(1).is_none());
    }
}
