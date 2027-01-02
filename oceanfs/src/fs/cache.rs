use crate::db::{self, ChunkHash};
use libc::EIO;
use mysql::prelude::*;
use mysql::{Params, Pool, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use super::{
    SHARED_MAX_CHUNK_BYTES, SHARED_MAX_DENTRIES, SHARED_MAX_EXCLUSIVE_CHUNKS,
    SHARED_MAX_INLINE_BYTES, SHARED_MAX_INODES, LOCAL_MAX_DENTRIES, LOCAL_MAX_DIRS,
    LOCAL_MAX_DIR_ENTRIES, LOCAL_MAX_INLINE_BYTES, LOCAL_MAX_INODES,
};

#[derive(Clone, Debug)]
pub struct InodeMeta {
    pub ino: u64,
    pub parent_ino: u64,
    pub file_type: i8,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime: i64,
    pub mtime: i64,
    pub ctime: i64,
    pub nlink: u32,
    pub blob_id: u64,
}

#[derive(Clone, Debug)]
pub struct CachedInode {
    pub meta: InodeMeta,
    pub inline_data: Option<Arc<Vec<u8>>>,
}

pub(super) fn decode_row_inline_data(
    file_type: i8,
    blob_id: u64,
    raw: Option<Vec<u8>>,
) -> Result<Option<Arc<Vec<u8>>>, i32> {
    let Some(bytes) = raw else {
        return Ok(None);
    };
    if file_type == 2 && blob_id == 0 {
        let decoded = db::decompress_payload(&bytes).map_err(|_| EIO)?;
        Ok(Some(Arc::new(decoded)))
    } else {
        Ok(Some(Arc::new(bytes)))
    }
}

pub(super) fn parse_inode_row(
    r: &mut mysql::Row,
    ino: u64,
    parent_col: usize,
) -> Result<CachedInode, i32> {
    let parent_ino: u64 = r.take(parent_col).ok_or(EIO)?;
    let file_type: i8 = r.take(parent_col + 1).ok_or(EIO)?;
    let mode: u32 = r.take(parent_col + 2).ok_or(EIO)?;
    let uid: u32 = r.take(parent_col + 3).ok_or(EIO)?;
    let gid: u32 = r.take(parent_col + 4).ok_or(EIO)?;
    let size: u64 = r.take(parent_col + 5).ok_or(EIO)?;
    let atime: i64 = r.take(parent_col + 6).ok_or(EIO)?;
    let mtime: i64 = r.take(parent_col + 7).ok_or(EIO)?;
    let ctime: i64 = r.take(parent_col + 8).ok_or(EIO)?;
    let nlink: u32 = r.take(parent_col + 9).ok_or(EIO)?;
    let blob_id: u64 = r.take(parent_col + 10).ok_or(EIO)?;
    let raw_inline: Option<Vec<u8>> = r.take(parent_col + 11).unwrap_or(None);
    let inline_data = decode_row_inline_data(file_type, blob_id, raw_inline)?;
    Ok(CachedInode {
        meta: InodeMeta {
            ino,
            parent_ino,
            file_type,
            mode,
            uid,
            gid,
            size,
            atime,
            mtime,
            ctime,
            nlink,
            blob_id,
        },
        inline_data,
    })
}

pub(super) struct ChunkLruNode {
    pub(super) key: ChunkHash,
    pub(super) val: Arc<Vec<u8>>,
    pub(super) prev: Option<usize>,
    pub(super) next: Option<usize>,
}

/// O(1) byte-bounded LRU cache for immutable decompressed CAS chunks.
pub(super) struct ChunkLruCache {
    pub(super) index: HashMap<ChunkHash, usize>,
    pub(super) nodes: Vec<Option<ChunkLruNode>>,
    pub(super) free: Vec<usize>,
    pub(super) head: Option<usize>, // Most recently used
    pub(super) tail: Option<usize>, // Least recently used
    pub(super) total_bytes: usize,
}

impl ChunkLruCache {
    pub(super) fn new() -> Self {
        Self {
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            total_bytes: 0,
        }
    }

    #[inline]
    fn node_ref(&self, idx: usize) -> &ChunkLruNode {
        self.nodes[idx].as_ref().expect("chunk LRU slot occupied")
    }

    #[inline]
    fn node_mut(&mut self, idx: usize) -> &mut ChunkLruNode {
        self.nodes[idx].as_mut().expect("chunk LRU slot occupied")
    }

    #[inline]
    fn take_node(&mut self, idx: usize) -> ChunkLruNode {
        self.nodes[idx].take().expect("chunk LRU slot occupied")
    }

    pub(super) fn detach(&mut self, idx: usize) {
        let (prev, next) = {
            let n = self.node_ref(idx);
            (n.prev, n.next)
        };
        if let Some(p) = prev {
            self.node_mut(p).next = next;
        } else {
            self.head = next;
        }
        if let Some(nx) = next {
            self.node_mut(nx).prev = prev;
        } else {
            self.tail = prev;
        }
        let n = self.node_mut(idx);
        n.prev = None;
        n.next = None;
    }

    pub(super) fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        {
            let n = self.node_mut(idx);
            n.prev = None;
            n.next = old_head;
        }
        if let Some(h) = old_head {
            self.node_mut(h).prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    pub(super) fn pop_tail(&mut self) -> Option<ChunkLruNode> {
        let idx = self.tail?;
        self.detach(idx);
        let node = self.take_node(idx);
        self.free.push(idx);
        self.index.remove(&node.key);
        self.total_bytes = self.total_bytes.saturating_sub(node.val.len());
        Some(node)
    }

    pub(super) fn get(&mut self, key: &ChunkHash) -> Option<Arc<Vec<u8>>> {
        let &idx = self.index.get(key)?;
        if self.head != Some(idx) {
            self.detach(idx);
            self.push_front(idx);
        }
        Some(self.node_ref(idx).val.clone())
    }

    pub(super) fn put(&mut self, key: ChunkHash, val: Arc<Vec<u8>>, max_bytes: usize) {
        let add_bytes = val.len();
        if add_bytes > max_bytes {
            return;
        }
        if let Some(&idx) = self.index.get(&key) {
            let old_len = self.node_ref(idx).val.len();
            self.node_mut(idx).val = val;
            self.total_bytes = self.total_bytes.saturating_sub(old_len) + add_bytes;
            if self.head != Some(idx) {
                self.detach(idx);
                self.push_front(idx);
            }
            while self.total_bytes > max_bytes {
                if self.pop_tail().is_none() {
                    break;
                }
            }
            return;
        }
        while self.total_bytes + add_bytes > max_bytes {
            if self.pop_tail().is_none() {
                break;
            }
        }
        let node = ChunkLruNode {
            key,
            val,
            prev: None,
            next: None,
        };
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Some(node);
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(node));
            slot
        };
        self.index.insert(key, idx);
        self.push_front(idx);
        self.total_bytes += add_bytes;
    }

    pub(super) fn remove(&mut self, key: &ChunkHash) -> Option<Arc<Vec<u8>>> {
        let idx = self.index.remove(key)?;
        self.detach(idx);
        let node = self.take_node(idx);
        self.free.push(idx);
        self.total_bytes = self.total_bytes.saturating_sub(node.val.len());
        Some(node.val)
    }
}

pub(super) struct SharedCacheInner {
    // Versioned write-through & import-seeded log:
    // dentry_tracked_since[bid] / inode_tracked_since[bid] = S means EVERY mutation on branch `bid`
    // with seq > S is recorded in ver_dentries / ver_inodes respectively.
    // S == 0 means complete history since branch creation/import; tracked separately so an inline
    // byte budget overflow during a large import does not invalidate dentry tracking.
    pub(super) dentry_tracked_since: HashMap<u64, u64>,
    pub(super) inode_tracked_since: HashMap<u64, u64>,
    pub(super) ver_dentries: HashMap<(u64, u64, Vec<u8>), Vec<(u64, u64, i8)>>,
    pub(super) ver_inodes: HashMap<(u64, u64), Vec<(u64, CachedInode)>>,
    pub(super) ver_inline_bytes: usize,
    // Read-through snapshot cache for branches/seqs not covered by tracked_since
    pub(super) dentries: HashMap<(u64, u64, u64, Vec<u8>), Option<(u64, i8)>>,
    pub(super) inodes: HashMap<(u64, u64, u64), Option<CachedInode>>,
    pub(super) inline_bytes: usize,
    // Exact set of content hashes known to exist in blob_chunks (for 0-byte CAS dedup)
    pub(super) known_chunks: HashSet<ChunkHash>,
}

pub struct SharedReadCache {
    pub(super) inner: RwLock<SharedCacheInner>,
    // Immutable decompressed chunks keyed by globally unique 128-bit content hash (LRU)
    pub(super) chunks: Mutex<ChunkLruCache>,
    // Chunks provably created exclusively by a single `(branch_id, ino, seq)` with zero other
    // references anywhere in the DB. Revoked immediately if any other write/import touches the hash.
    pub(super) exclusive_chunks: Mutex<HashMap<ChunkHash, (u64, u64, u64)>>,
    // Secondary index `(branch_id, ino) -> HashSet<ChunkHash>` for O(1) unlink/rename/O_TRUNC GC lookup.
    pub(super) exclusive_by_inode: Mutex<HashMap<(u64, u64), HashSet<ChunkHash>>>,
    // Cached `COALESCE(MAX(parent_snap_seq), 0)` per `branch_id` to skip `SELECT branches` on every fsync.
    pub(super) max_child_snap: Mutex<HashMap<u64, u64>>,
    pub(super) cas_gc_lock: RwLock<()>,
}

impl SharedReadCache {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(SharedCacheInner {
                dentry_tracked_since: HashMap::new(),
                inode_tracked_since: HashMap::new(),
                ver_dentries: HashMap::new(),
                ver_inodes: HashMap::new(),
                ver_inline_bytes: 0,
                dentries: HashMap::new(),
                inodes: HashMap::new(),
                inline_bytes: 0,
                known_chunks: HashSet::new(),
            }),
            chunks: Mutex::new(ChunkLruCache::new()),
            exclusive_chunks: Mutex::new(HashMap::new()),
            exclusive_by_inode: Mutex::new(HashMap::new()),
            max_child_snap: Mutex::new(HashMap::new()),
            cas_gc_lock: RwLock::new(()),
        }
    }

    pub fn get_max_child_snap(&self, branch_id: u64) -> Option<u64> {
        self.max_child_snap
            .lock()
            .ok()
            .and_then(|m| m.get(&branch_id).copied())
    }

    pub fn set_max_child_snap(&self, branch_id: u64, snap_seq: u64) {
        if let Ok(mut m) = self.max_child_snap.lock() {
            m.insert(branch_id, snap_seq);
        }
    }

    pub fn record_child_fork(&self, parent_id: u64, snap_seq: u64) {
        if parent_id == 0 {
            return;
        }
        if let Ok(mut m) = self.max_child_snap.lock() {
            let entry = m.entry(parent_id).or_insert(0);
            if snap_seq > *entry {
                *entry = snap_seq;
            }
        }
    }

    pub fn invalidate_max_child_snap(&self, parent_id: u64) {
        if parent_id == 0 {
            return;
        }
        if let Ok(mut m) = self.max_child_snap.lock() {
            m.remove(&parent_id);
        }
    }

    pub fn read_gc_guard(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.cas_gc_lock
            .read()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn write_gc_guard(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        self.cas_gc_lock
            .write()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn remove_from_exclusive_by_inode(&self, removed: &[(u64, u64, ChunkHash)]) {
        if removed.is_empty() {
            return;
        }
        if let Ok(mut by_ino) = self.exclusive_by_inode.lock() {
            for &(b, ino, h) in removed {
                if let Some(set) = by_ino.get_mut(&(b, ino)) {
                    set.remove(&h);
                    if set.is_empty() {
                        by_ino.remove(&(b, ino));
                    }
                }
            }
        }
    }

    pub fn seed_known_chunks(&self, hashes: Vec<ChunkHash>) {
        if hashes.is_empty() {
            return;
        }
        let mut removed = Vec::new();
        if let Ok(mut ex) = self.exclusive_chunks.lock() {
            if !ex.is_empty() {
                for &h in &hashes {
                    if let Some((b, ino, _)) = ex.remove(&h) {
                        removed.push((b, ino, h));
                    }
                }
            }
        }
        self.remove_from_exclusive_by_inode(&removed);
        if let Ok(mut g) = self.inner.write() {
            g.known_chunks.extend(hashes);
        }
    }

    pub fn is_chunk_known(&self, hash: &ChunkHash) -> bool {
        let known = self
            .inner
            .read()
            .map(|g| g.known_chunks.contains(hash))
            .unwrap_or(false);
        if known {
            // Another writer/importer is reusing this CAS hash via dedup: revoke exclusivity.
            let removed = self
                .exclusive_chunks
                .lock()
                .ok()
                .and_then(|mut ex| ex.remove(hash).map(|(b, ino, _)| (b, ino, *hash)));
            if let Some(entry) = removed {
                self.remove_from_exclusive_by_inode(&[entry]);
            }
        }
        known
    }

    /// Atomically marks `all_hashes` as known in `known_chunks` and registers any hash in
    /// `exclusive_candidates` that was *newly* added to `known_chunks` as exclusively owned by
    /// `(branch_id, ino, seq)`. Any hash already in `known_chunks` has exclusivity revoked.
    /// Must be called while holding `read_gc_guard()`.
    pub fn mark_chunks_known_and_register_exclusive(
        &self,
        branch_id: u64,
        ino: u64,
        seq: u64,
        all_hashes: &[ChunkHash],
        exclusive_candidates: &HashSet<ChunkHash>,
    ) {
        if all_hashes.is_empty() {
            return;
        }
        let mut newly_exclusive: Vec<ChunkHash> = Vec::new();
        let mut revoke: Vec<ChunkHash> = Vec::new();
        if let Ok(mut g) = self.inner.write() {
            for &h in all_hashes {
                let newly_inserted = g.known_chunks.insert(h);
                if newly_inserted && exclusive_candidates.contains(&h) {
                    newly_exclusive.push(h);
                } else {
                    revoke.push(h);
                }
            }
        }
        let mut removed = Vec::new();
        let mut added_for_ino = Vec::new();
        if let Ok(mut ex) = self.exclusive_chunks.lock() {
            for h in revoke {
                if let Some((b, i, _)) = ex.remove(&h) {
                    removed.push((b, i, h));
                }
            }
            for h in newly_exclusive {
                if ex.len() < SHARED_MAX_EXCLUSIVE_CHUNKS {
                    ex.insert(h, (branch_id, ino, seq));
                    added_for_ino.push(h);
                }
            }
        }
        if !removed.is_empty() || !added_for_ino.is_empty() {
            if let Ok(mut by_ino) = self.exclusive_by_inode.lock() {
                for (b, i, h) in removed {
                    if let Some(set) = by_ino.get_mut(&(b, i)) {
                        set.remove(&h);
                        if set.is_empty() {
                            by_ino.remove(&(b, i));
                        }
                    }
                }
                if !added_for_ino.is_empty() {
                    by_ino
                        .entry((branch_id, ino))
                        .or_default()
                        .extend(added_for_ino);
                }
            }
        }
    }

    pub fn has_any_exclusive_candidate(
        &self,
        candidates: &[ChunkHash],
        branch_id: u64,
        ino: u64,
        cur_seq: u64,
    ) -> bool {
        if candidates.is_empty() {
            return false;
        }
        let Ok(ex) = self.exclusive_chunks.lock() else {
            return false;
        };
        if ex.is_empty() {
            return false;
        }
        candidates.iter().any(|h| {
            ex.get(h)
                .map_or(false, |&(b, i, s)| b == branch_id && i == ino && s < cur_seq)
        })
    }

    pub fn has_prunable_exclusive_chunks(
        &self,
        candidates: &[ChunkHash],
        branch_id: u64,
        ino: u64,
        max_child_snap_seq: u64,
        cur_seq: u64,
    ) -> bool {
        if candidates.is_empty() || max_child_snap_seq.saturating_add(1) >= cur_seq {
            return false;
        }
        let Ok(ex) = self.exclusive_chunks.lock() else {
            return false;
        };
        if ex.is_empty() {
            return false;
        }
        candidates.iter().any(|h| {
            ex.get(h).map_or(false, |&(b, i, s)| {
                b == branch_id && i == ino && s > max_child_snap_seq && s < cur_seq
            })
        })
    }

    /// Re-verifies and claims exclusively owned unpinned chunks under `write_gc_guard()`,
    /// evicting them from `exclusive_chunks`, `known_chunks`, and the chunk LRU before DB deletion.
    pub fn claim_exclusive_chunks(
        &self,
        candidates: &[ChunkHash],
        branch_id: u64,
        ino: u64,
        max_child_snap_seq: u64,
        cur_seq: u64,
    ) -> Vec<ChunkHash> {
        let mut claimed = Vec::new();
        if candidates.is_empty() {
            return claimed;
        }
        let mut removed = Vec::new();
        if let Ok(mut ex) = self.exclusive_chunks.lock() {
            for &h in candidates {
                if let Some(&(b, i, s)) = ex.get(&h) {
                    if b == branch_id && i == ino {
                        if s <= max_child_snap_seq {
                            // Now pinned by a child branch; never prune.
                            ex.remove(&h);
                            removed.push((b, i, h));
                        } else if s < cur_seq {
                            ex.remove(&h);
                            removed.push((b, i, h));
                            claimed.push(h);
                        }
                    }
                }
            }
        }
        self.remove_from_exclusive_by_inode(&removed);
        if !claimed.is_empty() {
            if let Ok(mut g) = self.inner.write() {
                for h in &claimed {
                    g.known_chunks.remove(h);
                }
            }
            if let Ok(mut c) = self.chunks.lock() {
                for h in &claimed {
                    c.remove(h);
                }
            }
        }
        claimed
    }

    pub fn peek_exclusive_hashes_for_inode(&self, branch_id: u64, ino: u64) -> Vec<ChunkHash> {
        let Ok(by_ino) = self.exclusive_by_inode.lock() else {
            return Vec::new();
        };
        by_ino
            .get(&(branch_id, ino))
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn has_exclusive_for_inode(&self, branch_id: u64, ino: u64) -> bool {
        self.exclusive_by_inode
            .lock()
            .ok()
            .map_or(false, |m| m.get(&(branch_id, ino)).is_some_and(|v| !v.is_empty()))
    }

    /// Re-verifies and claims all exclusively owned unpinned chunks for `(branch_id, ino)`
    /// (used on `unlink` and `rename` overwrite when `open_handles == 0`).
    /// Must be called while holding `write_gc_guard()`.
    pub fn claim_exclusive_chunks_for_inode(
        &self,
        branch_id: u64,
        ino: u64,
        max_child_snap_seq: u64,
    ) -> Vec<ChunkHash> {
        let candidates = match self.exclusive_by_inode.lock() {
            Ok(mut by_ino) => by_ino.remove(&(branch_id, ino)).unwrap_or_default(),
            Err(_) => return Vec::new(),
        };
        if candidates.is_empty() {
            return Vec::new();
        }
        let mut claimed = Vec::new();
        if let Ok(mut ex) = self.exclusive_chunks.lock() {
            for h in candidates {
                if let Some(&(b, i, s)) = ex.get(&h) {
                    if b == branch_id && i == ino {
                        ex.remove(&h);
                        if s > max_child_snap_seq {
                            claimed.push(h);
                        }
                    }
                }
            }
        }
        if !claimed.is_empty() {
            claimed.sort_unstable();
            claimed.dedup();
            if let Ok(mut g) = self.inner.write() {
                for h in &claimed {
                    g.known_chunks.remove(h);
                }
            }
            if let Ok(mut c) = self.chunks.lock() {
                for h in &claimed {
                    c.remove(h);
                }
            }
        }
        claimed
    }

    pub fn evict_deleted_chunks(&self, deleted: &[ChunkHash]) {
        if deleted.is_empty() {
            return;
        }
        let mut removed = Vec::new();
        if let Ok(mut ex) = self.exclusive_chunks.lock() {
            if !ex.is_empty() {
                for &h in deleted {
                    if let Some((b, ino, _)) = ex.remove(&h) {
                        removed.push((b, ino, h));
                    }
                }
            }
        }
        self.remove_from_exclusive_by_inode(&removed);
        if let Ok(mut g) = self.inner.write() {
            for h in deleted {
                g.known_chunks.remove(h);
            }
        }
        if let Ok(mut c) = self.chunks.lock() {
            for h in deleted {
                c.remove(h);
            }
        }
    }

    pub fn register_existing_branch(&self, bid: u64, head_seq: u64) {
        if let Ok(mut g) = self.inner.write() {
            g.dentry_tracked_since.insert(bid, head_seq);
            g.inode_tracked_since.insert(bid, head_seq);
        }
    }

    pub fn register_new_branch(&self, bid: u64) {
        if let Ok(mut g) = self.inner.write() {
            g.dentry_tracked_since.insert(bid, 0);
            g.inode_tracked_since.insert(bid, 0);
        }
    }

    pub fn is_branch_tracked(&self, bid: u64) -> bool {
        self.inner
            .read()
            .map(|g| {
                g.dentry_tracked_since.contains_key(&bid)
                    || g.inode_tracked_since.contains_key(&bid)
            })
            .unwrap_or(false)
    }

    pub fn mark_and_put_chunks(&self, chunks: Vec<(ChunkHash, Arc<Vec<u8>>)>) {
        if chunks.is_empty() {
            return;
        }
        let mut removed = Vec::new();
        if let Ok(mut ex) = self.exclusive_chunks.lock() {
            if !ex.is_empty() {
                for &(chunk_hash, _) in &chunks {
                    if let Some((b, ino, _)) = ex.remove(&chunk_hash) {
                        removed.push((b, ino, chunk_hash));
                    }
                }
            }
        }
        self.remove_from_exclusive_by_inode(&removed);
        if let Ok(mut g) = self.inner.write() {
            for (chunk_hash, _) in &chunks {
                g.known_chunks.insert(*chunk_hash);
            }
        }
        if let Ok(mut c) = self.chunks.lock() {
            for (chunk_hash, data) in chunks {
                c.put(chunk_hash, data, SHARED_MAX_CHUNK_BYTES);
            }
        }
    }

    /// Seeds imported `seq = 1` dentries. Returns `true` if dentry tracking remains active
    /// (`tracked_since == 0`), or `false` if capacity was reached and tracking was disabled.
    pub fn seed_import_dentries_batch(
        &self,
        bid: u64,
        entries: &[(u64, Vec<u8>, u64, i8)],
    ) -> bool {
        if entries.is_empty() {
            return true;
        }
        let Ok(mut g) = self.inner.write() else {
            return false;
        };
        if g.dentry_tracked_since
            .get(&bid)
            .copied()
            .unwrap_or(u64::MAX)
            >= 1
        {
            return false;
        }
        for (parent_ino, name, ino, ft) in entries {
            if g.ver_dentries.len() >= SHARED_MAX_DENTRIES {
                if let Some(ts) = g.dentry_tracked_since.get_mut(&bid) {
                    *ts = (*ts).max(1);
                }
                // Reclaim now-unreachable seq=1 entries for this branch so they do not
                // occupy capacity and trigger eviction of other branches.
                g.ver_dentries.retain(|k, _| k.0 != bid);
                return false;
            }
            g.ver_dentries
                .entry((bid, *parent_ino, name.clone()))
                .or_default()
                .push((1, *ino, *ft));
        }
        true
    }

    /// Seeds imported `seq = 1` inodes. Returns `true` if inode tracking remains active
    /// (`tracked_since == 0`), or `false` if capacity was reached and tracking was disabled.
    pub fn seed_import_inodes_batch(&self, bid: u64, entries: Vec<(u64, CachedInode)>) -> bool {
        if entries.is_empty() {
            return true;
        }
        let Ok(mut g) = self.inner.write() else {
            return false;
        };
        if g.inode_tracked_since
            .get(&bid)
            .copied()
            .unwrap_or(u64::MAX)
            >= 1
        {
            return false;
        }
        for (ino, cached) in entries {
            let add_bytes = cached.inline_data.as_ref().map_or(0, |d| d.len());
            if g.ver_inodes.len() >= SHARED_MAX_INODES
                || g.ver_inline_bytes + add_bytes > SHARED_MAX_INLINE_BYTES
            {
                if let Some(ts) = g.inode_tracked_since.get_mut(&bid) {
                    *ts = (*ts).max(1);
                }
                // Reclaim now-unreachable seq=1 entries for this branch so ver_inline_bytes
                // does not stay pinned at the limit and wipe other branches on the next write.
                let mut removed_bytes = 0usize;
                g.ver_inodes.retain(|k, list| {
                    if k.0 == bid {
                        for (_, c) in list.iter() {
                            removed_bytes += c.inline_data.as_ref().map_or(0, |d| d.len());
                        }
                        false
                    } else {
                        true
                    }
                });
                g.ver_inline_bytes = g.ver_inline_bytes.saturating_sub(removed_bytes);
                return false;
            }
            g.ver_inline_bytes += add_bytes;
            g.ver_inodes
                .entry((bid, ino))
                .or_default()
                .push((1, cached));
        }
        true
    }

    pub fn put_chunks_batch(&self, chunks: Vec<(ChunkHash, Arc<Vec<u8>>)>) {
        if chunks.is_empty() {
            return;
        }
        if let Ok(mut c) = self.chunks.lock() {
            for (chunk_hash, data) in chunks {
                c.put(chunk_hash, data, SHARED_MAX_CHUNK_BYTES);
            }
        }
    }

    pub fn record_dentry(
        &self,
        bid: u64,
        parent_ino: u64,
        name: Vec<u8>,
        seq: u64,
        ino: u64,
        ft: i8,
    ) {
        if let Ok(mut g) = self.inner.write() {
            if g.dentry_tracked_since
                .get(&bid)
                .copied()
                .unwrap_or(u64::MAX)
                == u64::MAX
            {
                return;
            }
            let key = (bid, parent_ino, name);
            if !g.ver_dentries.contains_key(&key) && g.ver_dentries.len() >= SHARED_MAX_DENTRIES {
                g.ver_dentries.clear();
                for ts in g.dentry_tracked_since.values_mut() {
                    *ts = u64::MAX;
                }
                return;
            }
            let list = g.ver_dentries.entry(key).or_default();
            if list.last().map_or(true, |last| last.0 <= seq) {
                list.push((seq, ino, ft));
            } else {
                let pos = list.partition_point(|e| e.0 <= seq);
                list.insert(pos, (seq, ino, ft));
            }
        }
    }

    pub fn record_inode(&self, bid: u64, ino: u64, seq: u64, cached: CachedInode) {
        self.record_inode_pruned(bid, ino, seq, seq, cached);
    }

    pub fn record_inode_pruned(
        &self,
        bid: u64,
        ino: u64,
        seq: u64,
        max_child_snap_seq: u64,
        cached: CachedInode,
    ) {
        if let Ok(mut g) = self.inner.write() {
            if g.inode_tracked_since
                .get(&bid)
                .copied()
                .unwrap_or(u64::MAX)
                == u64::MAX
            {
                return;
            }
            let key = (bid, ino);
            // Prune superseded unpinned versions (max_child_snap_seq < s < seq) first so
            // repeated overwrites of the same file do not grow ver_inodes or ver_inline_bytes.
            if max_child_snap_seq.saturating_add(1) < seq {
                if let Some(list) = g.ver_inodes.get_mut(&key) {
                    let mut pruned_bytes = 0usize;
                    list.retain(|(s, old_cached)| {
                        if *s > max_child_snap_seq && *s < seq {
                            pruned_bytes += old_cached
                                .inline_data
                                .as_ref()
                                .map_or(0, |d| d.len());
                            false
                        } else {
                            true
                        }
                    });
                    g.ver_inline_bytes = g.ver_inline_bytes.saturating_sub(pruned_bytes);
                }
            }
            let add_bytes = cached.inline_data.as_ref().map_or(0, |d| d.len());
            if add_bytes > SHARED_MAX_INLINE_BYTES {
                if let Some(ts) = g.inode_tracked_since.get_mut(&bid) {
                    *ts = u64::MAX;
                }
                return;
            }
            if (!g.ver_inodes.contains_key(&key) && g.ver_inodes.len() >= SHARED_MAX_INODES)
                || g.ver_inline_bytes + add_bytes > SHARED_MAX_INLINE_BYTES
            {
                g.ver_inodes.clear();
                g.ver_inline_bytes = 0;
                for ts in g.inode_tracked_since.values_mut() {
                    *ts = u64::MAX;
                }
                return;
            }
            g.ver_inline_bytes += add_bytes;
            let list = g.ver_inodes.entry(key).or_default();
            if list.last().map_or(true, |last| last.0 <= seq) {
                list.push((seq, cached));
            } else {
                let pos = list.partition_point(|e| e.0 <= seq);
                list.insert(pos, (seq, cached));
            }
        }
    }

    pub fn get_dentry(
        &self,
        bid: u64,
        max_seq: u64,
        parent_ino: u64,
        name: &[u8],
    ) -> Option<Option<(u64, i8)>> {
        let g = self.inner.read().ok()?;
        if let Some(&ts) = g.dentry_tracked_since.get(&bid) {
            if ts < max_seq {
                if let Some(list) = g.ver_dentries.get(&(bid, parent_ino, name.to_vec())) {
                    if let Some(&(s, ino, ft)) = list.iter().rev().find(|e| e.0 <= max_seq) {
                        if ts == 0 || s > ts {
                            return Some(Some((ino, ft)));
                        }
                    }
                }
                if ts == 0 {
                    return Some(None);
                }
            }
        }
        g.dentries
            .get(&(bid, max_seq, parent_ino, name.to_vec()))
            .copied()
    }

    pub fn put_dentry(
        &self,
        bid: u64,
        max_seq: u64,
        parent_ino: u64,
        name: Vec<u8>,
        val: Option<(u64, i8)>,
    ) {
        if let Ok(mut g) = self.inner.write() {
            if g.dentries.len() >= SHARED_MAX_DENTRIES {
                g.dentries.clear();
            }
            g.dentries.insert((bid, max_seq, parent_ino, name), val);
        }
    }

    pub fn get_inode(&self, bid: u64, max_seq: u64, ino: u64) -> Option<Option<CachedInode>> {
        let g = self.inner.read().ok()?;
        if let Some(&ts) = g.inode_tracked_since.get(&bid) {
            if ts < max_seq {
                if let Some(list) = g.ver_inodes.get(&(bid, ino)) {
                    if let Some((s, cached)) = list.iter().rev().find(|e| e.0 <= max_seq) {
                        if ts == 0 || *s > ts {
                            return Some(Some(cached.clone()));
                        }
                    }
                }
                if ts == 0 {
                    return Some(None);
                }
            }
        }
        g.inodes.get(&(bid, max_seq, ino)).cloned()
    }

    pub fn put_inode(&self, bid: u64, max_seq: u64, ino: u64, val: Option<CachedInode>) {
        if let Ok(mut g) = self.inner.write() {
            let add_bytes = val
                .as_ref()
                .and_then(|c| c.inline_data.as_ref())
                .map_or(0, |d| d.len());
            if add_bytes > SHARED_MAX_INLINE_BYTES {
                return;
            }
            if g.inodes.len() >= SHARED_MAX_INODES
                || g.inline_bytes + add_bytes > SHARED_MAX_INLINE_BYTES
            {
                g.inodes.clear();
                g.inline_bytes = 0;
            }
            if let Some(old) = g.inodes.insert((bid, max_seq, ino), val) {
                let old_bytes = old
                    .as_ref()
                    .and_then(|c| c.inline_data.as_ref())
                    .map_or(0, |d| d.len());
                g.inline_bytes = g.inline_bytes.saturating_sub(old_bytes);
            }
            g.inline_bytes += add_bytes;
        }
    }

    pub fn get_chunk(&self, chunk_hash: &ChunkHash) -> Option<Arc<Vec<u8>>> {
        let mut c = self.chunks.lock().ok()?;
        c.get(chunk_hash)
    }

    pub fn put_chunk(&self, chunk_hash: ChunkHash, data: Arc<Vec<u8>>) {
        if let Ok(mut c) = self.chunks.lock() {
            c.put(chunk_hash, data, SHARED_MAX_CHUNK_BYTES);
        }
    }

    pub fn evict_branch(&self, branch_id: u64) {
        if let Ok(mut ex) = self.exclusive_chunks.lock() {
            if !ex.is_empty() {
                ex.retain(|_, v| v.0 != branch_id);
            }
        }
        if let Ok(mut by_ino) = self.exclusive_by_inode.lock() {
            if !by_ino.is_empty() {
                by_ino.retain(|k, _| k.0 != branch_id);
            }
        }
        if let Ok(mut g) = self.inner.write() {
            g.dentry_tracked_since.remove(&branch_id);
            g.inode_tracked_since.remove(&branch_id);
            g.ver_dentries.retain(|k, _| k.0 != branch_id);
            let mut removed_ver_bytes = 0usize;
            g.ver_inodes.retain(|k, list| {
                if k.0 == branch_id {
                    for (_, c) in list.iter() {
                        removed_ver_bytes += c.inline_data.as_ref().map_or(0, |d| d.len());
                    }
                    false
                } else {
                    true
                }
            });
            g.ver_inline_bytes = g.ver_inline_bytes.saturating_sub(removed_ver_bytes);

            g.dentries.retain(|k, _| k.0 != branch_id);
            let mut removed_bytes = 0usize;
            g.inodes.retain(|k, v| {
                if k.0 == branch_id {
                    removed_bytes += v
                        .as_ref()
                        .and_then(|c| c.inline_data.as_ref())
                        .map_or(0, |d| d.len());
                    false
                } else {
                    true
                }
            });
            g.inline_bytes = g.inline_bytes.saturating_sub(removed_bytes);
        }
    }
}

/// Asynchronously prewarm root inode (`ino=1`) and top-level dentries/inodes (`parent_ino=1`)
/// for active branches after daemon restart so the first fork/mount read avoids cold SQL RTTs.
pub fn prewarm_active_branches_bg(
    pool: Pool,
    shared_cache: Arc<SharedReadCache>,
    branches: Vec<(u64, u64)>,
) {
    const MAX_PREWARM_BRANCHES: usize = 32;
    const MAX_PREWARM_ENTRIES: usize = 512;

    std::thread::spawn(move || {
        let Ok(mut conn) = pool.get_conn() else {
            return;
        };
        for (bid, head_seq) in branches.into_iter().take(MAX_PREWARM_BRANCHES) {
            if !shared_cache.is_branch_tracked(bid) {
                continue;
            }
            let rows: Vec<(Vec<u8>, u64, u64, i8)> = match conn.exec(
                "SELECT name, seq, ino, file_type FROM dentries WHERE branch_id = ? AND parent_ino = 1 AND seq <= ? ORDER BY name ASC, seq DESC LIMIT ?",
                Params::Positional(vec![
                    Value::UInt(bid),
                    Value::UInt(head_seq),
                    Value::UInt(MAX_PREWARM_ENTRIES as u64),
                ]),
            ) {
                Ok(r) => r,
                Err(_) => continue,
            };

            let mut best_dentries: HashMap<Vec<u8>, (u64, u64, i8)> = HashMap::new();
            for (name, seq, ino, ft) in rows {
                match best_dentries.get_mut(&name) {
                    Some(cur) if seq > cur.0 => *cur = (seq, ino, ft),
                    None => {
                        best_dentries.insert(name, (seq, ino, ft));
                    }
                    _ => {}
                }
            }

            let mut inos: Vec<u64> = Vec::with_capacity(best_dentries.len() + 1);
            inos.push(1);
            for (name, (_, ino, ft)) in best_dentries {
                if !shared_cache.is_branch_tracked(bid) {
                    break;
                }
                shared_cache.put_dentry(bid, head_seq, 1, name, Some((ino, ft)));
                if ino != 0 {
                    inos.push(ino);
                }
            }
            if !shared_cache.is_branch_tracked(bid) {
                continue;
            }

            inos.sort_unstable();
            inos.dedup();
            for chunk in inos.chunks(128) {
                if !shared_cache.is_branch_tracked(bid) {
                    break;
                }
                let mut sql = String::from(
                    "SELECT ino, seq, parent_ino, file_type, mode, uid, gid, size, atime, mtime, ctime, nlink, blob_id, inline_data FROM inodes WHERE branch_id = ? AND seq <= ? AND ino IN (",
                );
                let mut vals: Vec<Value> = Vec::with_capacity(chunk.len() + 2);
                vals.push(Value::UInt(bid));
                vals.push(Value::UInt(head_seq));
                for (i, &ino) in chunk.iter().enumerate() {
                    if i > 0 {
                        sql.push(',');
                    }
                    sql.push('?');
                    vals.push(Value::UInt(ino));
                }
                sql.push(')');
                let Ok(irows): Result<Vec<mysql::Row>, _> =
                    conn.exec(&sql, Params::Positional(vals))
                else {
                    continue;
                };
                let mut best_inodes: HashMap<u64, (u64, CachedInode)> = HashMap::new();
                for mut r in irows {
                    let Some(ino) = r.take::<u64, _>(0) else {
                        continue;
                    };
                    let Some(seq) = r.take::<u64, _>(1) else {
                        continue;
                    };
                    if let Some((cur_seq, _)) = best_inodes.get(&ino) {
                        if seq <= *cur_seq {
                            continue;
                        }
                    }
                    let Ok(cached) = parse_inode_row(&mut r, ino, 2) else {
                        continue;
                    };
                    best_inodes.insert(ino, (seq, cached));
                }
                for (ino, (_, cached)) in best_inodes {
                    if !shared_cache.is_branch_tracked(bid) {
                        break;
                    }
                    shared_cache.put_inode(bid, head_seq, ino, Some(cached));
                }
            }
        }
    });
}

pub(super) struct LocalCacheInner {
    pub(super) dentries: HashMap<(u64, Vec<u8>), Option<(u64, i8)>>,
    pub(super) inodes: HashMap<u64, CachedInode>,
    pub(super) inline_bytes: usize,
    pub(super) dirs: HashMap<u64, Arc<Vec<(Vec<u8>, u64, i8)>>>,
    pub(super) dir_entries_total: usize,
}

pub struct LocalReadCache {
    pub(super) inner: RwLock<LocalCacheInner>,
}

impl LocalReadCache {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(LocalCacheInner {
                dentries: HashMap::new(),
                inodes: HashMap::new(),
                inline_bytes: 0,
                dirs: HashMap::new(),
                dir_entries_total: 0,
            }),
        }
    }

    pub fn get_dir_entries(&self, dir_ino: u64) -> Option<Arc<Vec<(Vec<u8>, u64, i8)>>> {
        let g = self.inner.read().ok()?;
        g.dirs.get(&dir_ino).cloned()
    }

    pub fn put_dir_entries(&self, dir_ino: u64, entries: Arc<Vec<(Vec<u8>, u64, i8)>>) {
        let add_len = entries.len();
        if add_len > LOCAL_MAX_DIR_ENTRIES {
            return;
        }
        if let Ok(mut g) = self.inner.write() {
            if (!g.dirs.contains_key(&dir_ino) && g.dirs.len() >= LOCAL_MAX_DIRS)
                || g.dir_entries_total + add_len > LOCAL_MAX_DIR_ENTRIES
            {
                g.dirs.clear();
                g.dir_entries_total = 0;
            }
            if let Some(old) = g.dirs.insert(dir_ino, entries) {
                g.dir_entries_total = g.dir_entries_total.saturating_sub(old.len());
            }
            g.dir_entries_total += add_len;
        }
    }

    pub fn invalidate_dir(&self, dir_ino: u64) {
        if let Ok(mut g) = self.inner.write() {
            if let Some(old) = g.dirs.remove(&dir_ino) {
                g.dir_entries_total = g.dir_entries_total.saturating_sub(old.len());
            }
        }
    }

    pub fn get_dentry(&self, parent_ino: u64, name: &[u8]) -> Option<Option<(u64, i8)>> {
        let g = self.inner.read().ok()?;
        g.dentries.get(&(parent_ino, name.to_vec())).copied()
    }

    pub fn put_dentry(&self, parent_ino: u64, name: Vec<u8>, val: Option<(u64, i8)>) {
        if let Ok(mut g) = self.inner.write() {
            if g.dentries.len() >= LOCAL_MAX_DENTRIES {
                g.dentries.clear();
            }
            g.dentries.insert((parent_ino, name), val);
        }
    }

    pub fn invalidate_dentry(&self, parent_ino: u64, name: &[u8]) {
        if let Ok(mut g) = self.inner.write() {
            g.dentries.remove(&(parent_ino, name.to_vec()));
        }
    }

    pub fn get_inode(&self, ino: u64) -> Option<CachedInode> {
        let g = self.inner.read().ok()?;
        g.inodes.get(&ino).cloned()
    }

    pub fn put_inode(&self, ino: u64, val: CachedInode) {
        if let Ok(mut g) = self.inner.write() {
            let add_bytes = val.inline_data.as_ref().map_or(0, |d| d.len());
            if g.inodes.len() >= LOCAL_MAX_INODES
                || g.inline_bytes + add_bytes > LOCAL_MAX_INLINE_BYTES
            {
                g.inodes.clear();
                g.inline_bytes = 0;
            }
            if let Some(old) = g.inodes.insert(ino, val) {
                let old_bytes = old.inline_data.as_ref().map_or(0, |d| d.len());
                g.inline_bytes = g.inline_bytes.saturating_sub(old_bytes);
            }
            g.inline_bytes += add_bytes;
        }
    }

    pub fn invalidate_inode(&self, ino: u64) {
        if let Ok(mut g) = self.inner.write() {
            if let Some(old) = g.inodes.remove(&ino) {
                let old_bytes = old.inline_data.as_ref().map_or(0, |d| d.len());
                g.inline_bytes = g.inline_bytes.saturating_sub(old_bytes);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn hash_from_u8(v: u8) -> ChunkHash {
        let mut h = [0u8; 16];
        h[0] = v;
        h
    }

    #[test]
    fn chunk_lru_evicts_least_recently_used() {
        let mut lru = ChunkLruCache::new();
        let h1 = hash_from_u8(1);
        let h2 = hash_from_u8(2);
        let h3 = hash_from_u8(3);
        let h4 = hash_from_u8(4);

        lru.put(h1, Arc::new(vec![1u8; 10]), 25);
        lru.put(h2, Arc::new(vec![2u8; 10]), 25);
        // Touch h1 so h2 becomes LRU
        assert_eq!(lru.get(&h1).unwrap().as_slice(), &[1u8; 10]);
        // Insert h3 (10 bytes): total 30 > 25 -> evicts h2, keeps h1 and h3
        lru.put(h3, Arc::new(vec![3u8; 10]), 25);
        assert!(lru.get(&h2).is_none());
        assert!(lru.get(&h1).is_some());
        assert!(lru.get(&h3).is_some());
        assert_eq!(lru.total_bytes, 20);

        // Update h3 with larger payload (20 bytes): total 30 > 25 -> evicts h1
        lru.put(h3, Arc::new(vec![9u8; 20]), 25);
        assert!(lru.get(&h1).is_none());
        assert_eq!(lru.get(&h3).unwrap().len(), 20);
        assert_eq!(lru.total_bytes, 20);

        // Oversized chunk (> max_bytes) is ignored without evicting existing entries
        lru.put(h4, Arc::new(vec![4u8; 30]), 25);
        assert!(lru.get(&h4).is_none());
        assert!(lru.get(&h3).is_some());

        // Remove h3
        assert!(lru.remove(&h3).is_some());
        assert_eq!(lru.total_bytes, 0);
        assert!(lru.get(&h3).is_none());
    }

    #[test]
    fn local_dir_cache_put_get_invalidate() {
        let cache = LocalReadCache::new();
        let entries = Arc::new(vec![
            (b"CaseFile.txt".to_vec(), 10, 2),
            (b"casefile.txt".to_vec(), 11, 2),
        ]);
        assert!(cache.get_dir_entries(1).is_none());
        cache.put_dir_entries(1, entries.clone());
        let got = cache.get_dir_entries(1).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].0, b"CaseFile.txt");
        assert_eq!(got[1].0, b"casefile.txt");

        cache.invalidate_dir(1);
        assert!(cache.get_dir_entries(1).is_none());
    }

    fn make_cached_inode(ino: u64, payload: Vec<u8>) -> CachedInode {
        CachedInode {
            meta: InodeMeta {
                ino,
                parent_ino: 1,
                file_type: 2,
                mode: 0o644,
                uid: 0,
                gid: 0,
                size: payload.len() as u64,
                atime: 0,
                mtime: 0,
                ctime: 0,
                nlink: 1,
                blob_id: 0,
            },
            inline_data: Some(Arc::new(payload)),
        }
    }

    #[test]
    fn shared_cache_prunes_unpinned_versions_and_preserves_fork_snapshots() {
        let cache = SharedReadCache::new();
        cache.register_new_branch(1);

        // Initial version at seq=1
        cache.seed_import_inodes_batch(1, vec![(5, make_cached_inode(5, vec![1u8; 4096]))]);
        assert_eq!(cache.inner.read().unwrap().ver_inline_bytes, 4096);

        // Repeated unpinned overwrites before any fork (max_child_snap_seq = 0)
        for seq in 2..=10 {
            cache.record_inode_pruned(1, 5, seq, 0, make_cached_inode(5, vec![seq as u8; 4096]));
        }
        {
            let g = cache.inner.read().unwrap();
            let list = g.ver_inodes.get(&(1, 5)).unwrap();
            assert_eq!(list.len(), 1);
            assert_eq!(list[0].0, 10);
            assert_eq!(g.ver_inline_bytes, 4096);
        }
        assert_eq!(
            cache.get_inode(1, u64::MAX, 5).unwrap().unwrap().inline_data.unwrap()[0],
            10
        );

        // Fork child A at parent_snap_seq = 10, then overwrite at seq = 11, 12, 13
        for seq in 11..=13 {
            cache.record_inode_pruned(1, 5, seq, 10, make_cached_inode(5, vec![seq as u8; 4096]));
        }
        {
            let g = cache.inner.read().unwrap();
            let list = g.ver_inodes.get(&(1, 5)).unwrap();
            assert_eq!(list.len(), 2);
            assert_eq!(list[0].0, 10);
            assert_eq!(list[1].0, 13);
            assert_eq!(g.ver_inline_bytes, 8192);
        }
        // Child A sees seq=10 snapshot; parent sees seq=13 latest
        assert_eq!(
            cache.get_inode(1, 10, 5).unwrap().unwrap().inline_data.unwrap()[0],
            10
        );
        assert_eq!(
            cache.get_inode(1, u64::MAX, 5).unwrap().unwrap().inline_data.unwrap()[0],
            13
        );

        // Fork child B at parent_snap_seq = 13, then overwrite at seq = 14, 15
        for seq in 14..=15 {
            cache.record_inode_pruned(1, 5, seq, 13, make_cached_inode(5, vec![seq as u8; 4096]));
        }
        {
            let g = cache.inner.read().unwrap();
            let list = g.ver_inodes.get(&(1, 5)).unwrap();
            assert_eq!(list.len(), 3);
            assert_eq!(list[0].0, 10);
            assert_eq!(list[1].0, 13);
            assert_eq!(list[2].0, 15);
            assert_eq!(g.ver_inline_bytes, 12288);
        }
        assert_eq!(
            cache.get_inode(1, 10, 5).unwrap().unwrap().inline_data.unwrap()[0],
            10
        );
        assert_eq!(
            cache.get_inode(1, 13, 5).unwrap().unwrap().inline_data.unwrap()[0],
            13
        );
        assert_eq!(
            cache.get_inode(1, u64::MAX, 5).unwrap().unwrap().inline_data.unwrap()[0],
            15
        );
    }

    #[test]
    fn shared_cache_import_inline_overflow_reclaims_bytes_and_preserves_dentries() {
        let cache = SharedReadCache::new();
        cache.register_new_branch(1);
        cache.seed_import_dentries_batch(1, &[(1, b"hello.txt".to_vec(), 2, 2)]);

        // Seed 64 KiB inline files until SHARED_MAX_INLINE_BYTES (64 MiB) overflows
        let chunk_payload = vec![7u8; 64 * 1024];
        for batch in 0..1030u64 {
            cache.seed_import_inodes_batch(
                1,
                vec![(batch + 2, make_cached_inode(batch + 2, chunk_payload.clone()))],
            );
        }
        {
            let g = cache.inner.read().unwrap();
            assert_eq!(g.inode_tracked_since.get(&1), Some(&1));
            assert_eq!(g.dentry_tracked_since.get(&1), Some(&0));
            assert_eq!(g.ver_inline_bytes, 0);
            assert!(g.ver_inodes.is_empty());
        }
        // Dentries remain 100% tracked and readable at 0 RTT
        assert_eq!(
            cache.get_dentry(1, 1, 1, b"hello.txt"),
            Some(Some((2, 2)))
        );
        // Inode lookup for seq=1 returns None (cache miss -> DB fallback), NOT Some(None)
        assert!(cache.get_inode(1, 1, 2).is_none());
        // Post-import write at seq=2 is tracked and readable
        cache.record_inode_pruned(1, 2, 2, 0, make_cached_inode(2, vec![42u8; 16]));
        assert_eq!(
            cache.get_inode(1, u64::MAX, 2).unwrap().unwrap().inline_data.unwrap()[0],
            42
        );
    }

    #[test]
    fn exclusive_chunk_pruning_respects_forks_and_cas_dedup() {
        let cache = SharedReadCache::new();
        let h1 = hash_from_u8(1);
        let h2 = hash_from_u8(2);
        let h3 = hash_from_u8(3);
        let h4 = hash_from_u8(4);

        // Register h1 exclusively for (branch=1, ino=5, seq=2)
        let mut ex = HashSet::new();
        ex.insert(h1);
        cache.mark_chunks_known_and_register_exclusive(1, 5, 2, &[h1], &ex);
        cache.put_chunk(h1, Arc::new(vec![1u8; 64]));

        // Unpinned overwrite at seq=3 (max_child_snap_seq=0): h1 IS prunable and claimed
        assert!(cache.has_prunable_exclusive_chunks(&[h1], 1, 5, 0, 3));
        let claimed = cache.claim_exclusive_chunks(&[h1], 1, 5, 0, 3);
        assert_eq!(claimed, vec![h1]);
        assert!(!cache.is_chunk_known(&h1));
        assert!(cache.get_chunk(&h1).is_none());

        // Register h2 at seq=3, then fork child at parent_snap_seq=3
        let mut ex2 = HashSet::new();
        ex2.insert(h2);
        cache.mark_chunks_known_and_register_exclusive(1, 5, 3, &[h2], &ex2);
        // Overwrite at seq=4 with max_child_snap_seq=3: h2 is pinned -> MUST NOT prune
        assert!(!cache.has_prunable_exclusive_chunks(&[h2], 1, 5, 3, 4));
        assert!(cache.claim_exclusive_chunks(&[h2], 1, 5, 3, 4).is_empty());
        assert!(cache.is_chunk_known(&h2));

        // Register h3 at seq=4 (after fork at 3), then another file deduplicates h3 via is_chunk_known
        let mut ex3 = HashSet::new();
        ex3.insert(h3);
        cache.mark_chunks_known_and_register_exclusive(1, 5, 4, &[h3], &ex3);
        assert!(cache.is_chunk_known(&h3)); // Revokes exclusivity!
        assert!(!cache.has_prunable_exclusive_chunks(&[h3], 1, 5, 3, 5));
        assert!(cache.claim_exclusive_chunks(&[h3], 1, 5, 3, 5).is_empty());

        // Register h4 at seq=5 (after fork at 3), no other reader/writer touches h4:
        // Overwrite at seq=6 with max_child_snap_seq=3 -> h4 IS prunable while h2 stays pinned!
        let mut ex4 = HashSet::new();
        ex4.insert(h4);
        cache.mark_chunks_known_and_register_exclusive(1, 5, 5, &[h4], &ex4);
        assert!(cache.has_prunable_exclusive_chunks(&[h4], 1, 5, 3, 6));
        assert_eq!(cache.claim_exclusive_chunks(&[h4], 1, 5, 3, 6), vec![h4]);
    }

    #[test]
    fn exclusive_by_inode_stays_bounded_across_repeated_overwrites() {
        let cache = SharedReadCache::new();
        for seq in 2u64..102 {
            let mut h = [0u8; 16];
            h[0..8].copy_from_slice(&seq.to_le_bytes());
            let mut ex = HashSet::new();
            ex.insert(h);
            cache.mark_chunks_known_and_register_exclusive(1, 7, seq, &[h], &ex);
            if seq > 2 {
                let mut prev = [0u8; 16];
                prev[0..8].copy_from_slice(&(seq - 1).to_le_bytes());
                let claimed = cache.claim_exclusive_chunks(&[prev], 1, 7, 0, seq);
                assert_eq!(claimed, vec![prev]);
            }
        }
        assert_eq!(cache.peek_exclusive_hashes_for_inode(1, 7).len(), 1);
    }
}
