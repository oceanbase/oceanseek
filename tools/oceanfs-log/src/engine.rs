// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! Commits changes of all workspaces to one log.
//!
//! A single committer thread turns everything that changed since the last commit, plus any
//! waiting fork, import or drop, into one record. The record is the only commit point.
//!
//! Lock order: `State`, then a workspace's `Live`, then `Queue`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};

use crate::cache::Cache;
use crate::record::{self, Image, Images, Writer};
use crate::store::{Pack, Store, StoreError};
use crate::tree::*;

/// Target size of a content pack. It fits into one row, and OceanSeek takes in few large rows
/// faster than many small ones.
pub const PACK: usize = 1900 * 1024;
/// Packs up to this total size travel in the same statement as their log record.
const INLINE: usize = 3 * 1024 * 1024;
/// How long the committer gathers changes when nobody waits for them.
const GATHER: Duration = Duration::from_millis(10);
/// Uncommitted bytes per workspace at which writers wait for the committer.
pub const DIRTY_LIMIT: usize = 64 * 1024 * 1024;
/// How long a command or `fsync` waits while OceanSeek is unreachable.
pub const PATIENCE: Duration = Duration::from_secs(60);
/// How long a commit is repeated before the changes are given up.
const COMMIT_LIMIT: Duration = Duration::from_secs(3600);
const LOG_LIMIT: usize = 4 * 1024 * 1024;

#[derive(Default)]
pub struct Dirty {
    pub inodes: HashSet<u64>,
    pub names: HashSet<(u64, Name)>,
    pub chunks: HashSet<(u64, u32)>,
    pub cuts: HashMap<u64, u32>,
    pub bytes: usize,
}

/// The current state of a workspace, including changes that are not committed yet.
pub struct Live {
    pub tree: Tree,
    pub dirty: Dirty,
    queued: bool,
    /// Deleted files that the kernel still refers to.
    pub orphans: HashMap<u64, Arc<Inode>>,
    /// Kernel references per inode.
    pub lookups: HashMap<u64, u64>,
}

pub struct Branch {
    pub id: u32,
    pub name: String,
    pub parent: String,
    pub origin: u32,
    pub live: Mutex<Live>,
    pub mounted: Mutex<Option<String>>,
}

impl Branch {
    fn new(id: u32, image: Image) -> Arc<Branch> {
        Arc::new(Branch {
            id,
            name: image.name,
            parent: image.parent,
            origin: image.origin,
            live: Mutex::new(Live {
                tree: image.tree,
                dirty: Dirty::default(),
                queued: false,
                orphans: HashMap::new(),
                lookups: HashMap::new(),
            }),
            mounted: Mutex::new(None),
        })
    }
}

#[derive(Default)]
struct State {
    branches: BTreeMap<String, Arc<Branch>>,
    /// Names of imports and forks that are not committed yet.
    reserved: HashSet<String>,
    next_id: u32,
}

enum Action {
    Flush,
    Create { name: String, tree: Tree, packs: Vec<Pack> },
    Fork { source: Arc<Branch>, name: String },
    Drop { branch: Arc<Branch> },
    Checkpoint,
}

struct Request {
    action: Action,
    reply: Sender<Result<(), String>>,
}

#[derive(Default)]
struct Queue {
    requests: Vec<Request>,
    dirty: Vec<Arc<Branch>>,
    stop: bool,
}

pub struct Engine {
    pub store: Arc<dyn Store>,
    packs: Cache<u64>,
    chunks: Cache<(u64, u32)>,
    fetching: Mutex<HashSet<u64>>,
    fetched: Condvar,
    state: Mutex<State>,
    queue: Mutex<Queue>,
    wake: Condvar,
    next_pack: Arc<PackIds>,
    nonce: u64,
    /// Set when a change can never be committed, usually because another process owns the
    /// database. From then on all changes fail.
    failure: Mutex<Option<String>>,
    pub failed: AtomicBool,
    garbage: AtomicBool,
}

/// Pack identifiers grow with time, so no two processes ever produce the same one.
pub struct PackIds {
    counter: AtomicU64,
    /// Held shared while packs exist that no tree refers to yet.
    unpublished: RwLock<()>,
}

impl PackIds {
    pub fn new() -> Arc<PackIds> {
        let start = (now() as u64 / 1_000_000) << 21;
        Arc::new(PackIds { counter: AtomicU64::new(start), unpublished: RwLock::new(()) })
    }

    pub fn next(&self) -> u64 {
        self.counter.fetch_add(1, Ordering::Relaxed)
    }

    /// Keep garbage collection away until the packs allocated from now on are referenced.
    pub fn hold(&self) -> RwLockReadGuard<'_, ()> {
        self.unpublished.read().unwrap()
    }
}

/// Collects chunks into packs.
pub struct Packer {
    ids: Arc<PackIds>,
    current: Option<Pack>,
}

impl Packer {
    pub fn new(ids: Arc<PackIds>) -> Packer {
        Packer { ids, current: None }
    }

    /// Add a chunk. Returns its location and the previous pack if that is now full.
    pub fn add(&mut self, data: &[u8]) -> (Loc, Option<Pack>) {
        let len = data.len();
        let packed = lz4_flex::compress_prepend_size(data);
        let raw = packed.len() >= len;
        let stored = if raw { data } else { &packed };
        let full = match &self.current {
            Some((_, buf)) if buf.len() + stored.len() > PACK => self.current.take(),
            _ => None,
        };
        let (id, buf) = self.current.get_or_insert_with(|| (self.ids.next(), Vec::new()));
        let loc = Loc { pack: *id, off: buf.len() as u32, clen: stored.len() as u32, raw, len: len as u32 };
        buf.extend_from_slice(stored);
        (loc, full)
    }

    pub fn finish(self) -> Option<Pack> {
        self.current
    }
}

/// A chunk that a batch moves from memory to a pack.
struct Moved {
    ino: u64,
    index: u32,
    data: Arc<Vec<u8>>,
    loc: Loc,
}

struct Snapshot {
    branch: Arc<Branch>,
    tree: Tree,
    moved: Vec<Moved>,
}

/// Compressed content to keep in memory: an eighth of the machine unless configured.
fn cache_size() -> usize {
    const MB: usize = 1024 * 1024;
    if let Some(size) = std::env::var("OCEANFS_CACHE_MB").ok().and_then(|v| v.parse::<usize>().ok()) {
        return size * MB;
    }
    let (pages, size) = unsafe { (libc::sysconf(libc::_SC_PHYS_PAGES), libc::sysconf(libc::_SC_PAGESIZE)) };
    (pages.max(0) as usize * size.max(0) as usize / 8).clamp(256 * MB, 4096 * MB)
}

impl Engine {
    /// Load all workspaces and start the committer and the garbage collector.
    pub fn open(store: Arc<dyn Store>, ids: Arc<PackIds>) -> Result<Arc<Engine>, String> {
        // The server may just be starting.
        let start = Instant::now();
        let log = loop {
            match store.load() {
                Err(StoreError::Unavailable(_)) if start.elapsed() < Duration::from_secs(30) => {
                    std::thread::sleep(Duration::from_millis(100))
                }
                other => break other.map_err(|e| e.to_string())?,
            }
        };
        let mut images = Images::new();
        let (mut seq, mut bytes) = (0, 0);
        for (id, data) in log {
            record::apply(&mut images, &data).map_err(|e| format!("log record {id}: {e}"))?;
            seq = id;
            bytes += data.len();
        }
        // Identifiers of dropped workspaces may be reused: the log is always applied in order.
        let next_id = images.keys().last().map_or(1, |id| id + 1);
        let branches = images.into_iter().map(|(id, i)| (i.name.clone(), Branch::new(id, i))).collect();
        let mut nonce = [0u8; 8];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut nonce))
            .map_err(|e| e.to_string())?;
        let engine = Arc::new(Engine {
            store,
            packs: Cache::new(cache_size()),
            chunks: Cache::new(64 * 1024 * 1024),
            fetching: Mutex::default(),
            fetched: Condvar::new(),
            state: Mutex::new(State { branches, reserved: HashSet::new(), next_id }),
            queue: Mutex::default(),
            wake: Condvar::new(),
            next_pack: ids,
            nonce: u64::from_le_bytes(nonce),
            failure: Mutex::new(None),
            failed: AtomicBool::new(false),
            // An earlier process may have died during an import.
            garbage: AtomicBool::new(seq > 0),
        });
        let committer = engine.clone();
        std::thread::Builder::new()
            .name("commit".into())
            .spawn(move || committer.commit_loop(seq, bytes))
            .map_err(|e| e.to_string())?;
        Ok(engine)
    }

    pub fn stop(&self) {
        self.queue.lock().unwrap().stop = true;
        self.wake.notify_all();
    }

    pub fn branches(&self) -> Vec<Arc<Branch>> {
        let mut all: Vec<_> = self.state.lock().unwrap().branches.values().cloned().collect();
        all.sort_by_key(|b| b.id);
        all
    }

    pub fn branch(&self, name: &str) -> Result<Arc<Branch>, String> {
        let state = self.state.lock().unwrap();
        state.branches.get(name).cloned().ok_or_else(|| format!("workspace '{name}' does not exist"))
    }

    /// Queue a workspace for the committer. The caller holds the lock on `live`.
    pub fn changed(&self, branch: &Arc<Branch>, live: &mut Live) {
        if !live.queued {
            live.queued = true;
            self.queue.lock().unwrap().dirty.push(branch.clone());
            self.wake.notify_one();
        }
    }

    fn request(&self, action: Action) -> Result<(), String> {
        let (reply, answer) = channel();
        self.queue.lock().unwrap().requests.push(Request { action, reply });
        self.wake.notify_one();
        answer
            .recv_timeout(PATIENCE)
            .map_err(|_| "OceanSeek is not reachable; the change is still pending".to_string())?
    }

    /// Wait until every change made so far is committed.
    pub fn flush(&self) -> Result<(), String> {
        self.request(Action::Flush)
    }

    pub fn checkpoint(&self) -> Result<(), String> {
        self.request(Action::Checkpoint)
    }

    fn reserve(&self, name: &str) -> Result<(), String> {
        if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) {
            return Err("workspace names have 1 to 255 bytes and no control characters".into());
        }
        let mut state = self.state.lock().unwrap();
        if state.branches.contains_key(name) || !state.reserved.insert(name.into()) {
            return Err(format!("workspace '{name}' already exists"));
        }
        Ok(())
    }

    /// Run `f` while `name` is reserved.
    fn reserving(&self, name: &str, f: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
        self.reserve(name)?;
        let result = f();
        self.state.lock().unwrap().reserved.remove(name);
        result
    }

    /// Create a workspace from a tree. `build` returns it with the packs not stored yet.
    pub fn create(&self, name: &str, build: impl FnOnce() -> Result<(Tree, Vec<Pack>), String>) -> Result<(), String> {
        self.reserving(name, || {
            let (tree, packs) = build()?;
            self.request(Action::Create { name: name.into(), tree, packs })
        })
    }

    pub fn fork(&self, source: &str, name: &str) -> Result<(), String> {
        let source = self.branch(source)?;
        self.reserving(name, || self.request(Action::Fork { source, name: name.into() }))
    }

    pub fn drop_branch(&self, name: &str) -> Result<(), String> {
        let branch = self.branch(name)?;
        // Holding the mount lock keeps the workspace from being mounted while it goes away.
        let mounted = branch.mounted.lock().unwrap();
        if let Some(path) = &*mounted {
            return Err(format!("workspace '{name}' is mounted at {path}; unmount it first"));
        }
        self.request(Action::Drop { branch: branch.clone() })?;
        self.garbage.store(true, Ordering::Relaxed);
        Ok(())
    }

    // Committing.

    fn commit_loop(&self, mut seq: u64, mut log_bytes: usize) {
        let mut base = log_bytes;
        loop {
            let (requests, dirty) = {
                let mut queue = self.queue.lock().unwrap();
                while queue.requests.is_empty() && queue.dirty.is_empty() {
                    if queue.stop {
                        return;
                    }
                    queue = self.wake.wait(queue).unwrap();
                }
                let deadline = Instant::now() + GATHER;
                while queue.requests.is_empty() && !queue.stop {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    queue = self.wake.wait_timeout(queue, left).unwrap().0;
                }
                (std::mem::take(&mut queue.requests), std::mem::take(&mut queue.dirty))
            };
            let full =
                log_bytes > LOG_LIMIT.max(base * 4) || requests.iter().any(|r| matches!(r.action, Action::Checkpoint));
            let written = self.commit(seq + 1, requests, dirty, full);
            if written > 0 {
                seq += 1;
                log_bytes = if full { written } else { log_bytes + written };
                if full {
                    base = written;
                }
            }
        }
    }

    /// Commit one batch. Returns the size of the log record, or zero if none was needed.
    fn commit(&self, seq: u64, requests: Vec<Request>, dirty: Vec<Arc<Branch>>, full: bool) -> usize {
        if self.failed.load(Ordering::Relaxed) {
            for request in requests {
                let _ = request.reply.send(Err(self.failure()));
            }
            return 0;
        }
        let (requests, late): (Vec<_>, Vec<_>) = requests.into_iter().partition(|r| match &r.action {
            Action::Fork { source: branch, .. } | Action::Drop { branch } => {
                self.branch(&branch.name).is_ok_and(|b| Arc::ptr_eq(&b, branch))
            }
            _ => true,
        });
        for request in late {
            let _ = request.reply.send(Err("the workspace was dropped meanwhile".into()));
        }
        // Every workspace that is dirty or forked contributes one snapshot, taken after the
        // requests arrived. A fork therefore contains all writes acknowledged before it.
        let mut sources: BTreeMap<u32, Arc<Branch>> = dirty.into_iter().map(|b| (b.id, b)).collect();
        for request in &requests {
            if let Action::Fork { source, .. } = &request.action {
                sources.insert(source.id, source.clone());
            }
        }
        if full {
            sources = self.branches().into_iter().map(|b| (b.id, b)).collect();
        }
        let mut out = Writer::default();
        let mut packer = Packer::new(self.next_pack.clone());
        let mut packs = Vec::new();
        let mut snapshots = BTreeMap::new();
        for (id, branch) in sources {
            let snapshot = self.snapshot(branch, &mut out, &mut packer, &mut packs, full);
            snapshots.insert(id, snapshot);
        }
        packs.extend(packer.finish());
        if full {
            let images = snapshots.iter().map(|(id, s)| {
                let b = &s.branch;
                let image =
                    Image { name: b.name.clone(), parent: b.parent.clone(), origin: b.origin, tree: s.tree.clone() };
                (*id, image)
            });
            out.checkpoint(&images.collect());
        }

        let mut created = Vec::new();
        let mut dropped = Vec::new();
        let mut replies = Vec::with_capacity(requests.len());
        let mut next_id = self.state.lock().unwrap().next_id;
        for request in requests {
            replies.push(request.reply);
            let (name, parent, origin, tree) = match request.action {
                Action::Create { name, tree, packs: rest } => {
                    out.branch(next_id, 0, next_id, &name, "");
                    out.whole_tree(&tree);
                    packs.extend(rest);
                    (name, String::new(), next_id, tree)
                }
                Action::Fork { source, name } => {
                    out.branch(next_id, source.id, source.origin, &name, &source.name);
                    let tree = snapshots[&source.id].tree.clone();
                    (name, source.name.clone(), source.origin, tree)
                }
                Action::Drop { branch } => {
                    dropped.push(branch);
                    continue;
                }
                Action::Flush | Action::Checkpoint => continue,
            };
            created.push(Branch::new(next_id, Image { name, parent, origin, tree }));
            next_id += 1;
        }
        for branch in &dropped {
            out.drop(branch.id);
        }

        let mut written = 0;
        let mut result = Ok(());
        if !out.is_empty() {
            let record = out.finish(self.nonce);
            result = self.persist(seq, &record, &packs, full);
            written = record.len();
        }
        if result.is_ok() {
            for (id, data) in packs {
                self.packs.put(id, Arc::new(data));
            }
            for snapshot in snapshots.into_values() {
                Self::settle(snapshot);
            }
            let mut state = self.state.lock().unwrap();
            state.next_id = next_id;
            for branch in dropped {
                state.branches.remove(&branch.name);
            }
            for branch in created {
                state.branches.insert(branch.name.clone(), branch);
            }
        }
        for reply in replies {
            let _ = reply.send(result.clone());
        }
        if result.is_ok() {
            written
        } else {
            0
        }
    }

    /// Why changes fail. Only meaningful once `failed` is set.
    pub fn failure(&self) -> String {
        self.failure.lock().unwrap().clone().unwrap_or_default()
    }

    /// Take the changes of a workspace, pack new content and record the operations.
    fn snapshot(
        &self,
        branch: Arc<Branch>,
        out: &mut Writer,
        packer: &mut Packer,
        packs: &mut Vec<Pack>,
        full: bool,
    ) -> Snapshot {
        let (mut tree, dirty) = {
            let mut live = branch.live.lock().unwrap();
            live.queued = false;
            (live.tree.clone(), std::mem::take(&mut live.dirty))
        };
        let mut chunks: Vec<_> = dirty.chunks.into_iter().collect();
        chunks.sort_unstable();
        let mut moved = Vec::new();
        for (ino, index) in &chunks {
            let chunk = tree.get(*ino).and_then(|i| i.chunks()).and_then(|c| c.get(*index));
            if let Some(Chunk::Mem(data)) = chunk {
                let data = data.clone();
                let (loc, done) = packer.add(&data);
                packs.extend(done);
                moved.push(Moved { ino: *ino, index: *index, data, loc });
            }
        }
        for m in &moved {
            if let Some(chunks) = tree.get_mut(m.ino).and_then(|i| i.chunks_mut()) {
                chunks.set(m.index, Chunk::Stored(m.loc));
            }
        }
        let clean = dirty.inodes.is_empty() && dirty.names.is_empty() && chunks.is_empty() && dirty.cuts.is_empty();
        if !full && !clean {
            out.select(branch.id);
            for ino in &dirty.inodes {
                match tree.get(*ino) {
                    Some(inode) => out.inode(*ino, inode),
                    None => out.delete(*ino),
                }
            }
            for (ino, count) in dirty.cuts.iter().filter(|(ino, _)| tree.get(**ino).is_some()) {
                out.cut(*ino, *count);
            }
            for (ino, index) in &chunks {
                if let Some(chunks) = tree.get(*ino).and_then(|i| i.chunks()) {
                    out.chunk(*ino, *index, chunks.get(*index));
                }
            }
            for (dir, name) in &dirty.names {
                if let Some(entries) = tree.get(*dir).and_then(|i| i.entries()) {
                    match entries.get(name) {
                        Some(child) => out.link(*dir, name, *child),
                        None => out.unlink(*dir, name),
                    }
                }
            }
        }
        Snapshot { branch, tree, moved }
    }

    /// Point the live tree at packed content, except where it changed again meanwhile.
    fn settle(snapshot: Snapshot) {
        if snapshot.moved.is_empty() {
            return;
        }
        let mut live = snapshot.branch.live.lock().unwrap();
        for m in snapshot.moved {
            let current = live.tree.get(m.ino).and_then(|i| i.chunks()).and_then(|c| c.get(m.index));
            if matches!(current, Some(Chunk::Mem(data)) if Arc::ptr_eq(data, &m.data)) {
                if let Some(chunks) = live.tree.get_mut(m.ino).and_then(|i| i.chunks_mut()) {
                    chunks.set(m.index, Chunk::Stored(m.loc));
                }
            }
        }
    }

    /// Repeat `f` with growing pauses until the server answers. `f` learns whether an earlier
    /// attempt may have succeeded. A server that is starting may reject requests for a while, for
    /// example because it does not know the database yet, so rejections are repeated as well.
    fn retry<T>(&self, limit: Duration, mut f: impl FnMut(bool) -> Result<T, StoreError>) -> Result<T, StoreError> {
        let mut pause = Duration::from_millis(5);
        let mut repeated = false;
        let start = Instant::now();
        loop {
            match f(repeated) {
                Err(StoreError::Unavailable(e) | StoreError::Rejected(e)) if start.elapsed() < limit => {
                    eprintln!("oceanfs: {e}; trying again");
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(Duration::from_secs(1));
                    repeated = true;
                }
                other => return other,
            }
        }
    }

    fn persist(&self, seq: u64, record: &[u8], packs: &[Pack], truncate: bool) -> Result<(), String> {
        let inline = packs.iter().map(|p| p.1.len()).sum::<usize>() <= INLINE;
        let result = (|| {
            if !inline {
                std::thread::scope(|scope| {
                    let size = packs.len().div_ceil(4);
                    let tasks: Vec<_> = packs
                        .chunks(size)
                        .map(|part| scope.spawn(|| part.iter().try_for_each(|p| self.put_pack(p, COMMIT_LIMIT))))
                        .collect();
                    tasks.into_iter().try_for_each(|t| t.join().expect("upload thread does not panic"))
                })?;
            }
            let with = if inline { packs } else { &[] };
            self.retry(COMMIT_LIMIT, |repeated| match self.store.append(seq, record, with, truncate) {
                Err(StoreError::Conflict) if repeated => match self.store.read_record(seq)? {
                    Some(found) if found == record => Ok(()),
                    _ => Err(StoreError::Conflict),
                },
                other => other,
            })
        })();
        if let Err(e) = &result {
            // The changes of this batch cannot be saved any more. Stop accepting new ones.
            eprintln!("oceanfs: commit {seq} failed: {e}");
            *self.failure.lock().unwrap() = Some(e.to_string());
            self.failed.store(true, Ordering::Relaxed);
        }
        result.map_err(|e| e.to_string())
    }

    /// Store one pack. Identifiers are unique, so a conflict means an earlier try succeeded.
    pub fn put_pack(&self, pack: &Pack, limit: Duration) -> Result<(), StoreError> {
        self.retry(limit, |repeated| match self.store.put_packs(std::slice::from_ref(pack)) {
            Err(StoreError::Conflict) if repeated => Ok(()),
            other => other,
        })
    }

    // Reading.

    pub fn remember(&self, id: u64, data: Vec<u8>) {
        self.packs.put(id, Arc::new(data));
    }

    fn pack(&self, id: u64) -> Result<Option<Arc<Vec<u8>>>, String> {
        let mut fetching = self.fetching.lock().unwrap();
        loop {
            if let Some(data) = self.packs.get(id) {
                return Ok(Some(data));
            }
            if fetching.insert(id) {
                break;
            }
            fetching = self.fetched.wait(fetching).unwrap();
        }
        drop(fetching);
        let deadline = Instant::now() + PATIENCE;
        let result = loop {
            match self.store.get_pack(id) {
                Err(StoreError::Unavailable(_) | StoreError::Rejected(_)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(100))
                }
                other => break other,
            }
        };
        let result = result.map(|data| data.map(Arc::new)).map_err(|e| e.to_string());
        if let Ok(Some(data)) = &result {
            self.packs.put(id, data.clone());
        }
        self.fetching.lock().unwrap().remove(&id);
        self.fetched.notify_all();
        result
    }

    /// Return the content of a chunk, or `None` if garbage collection removed its pack.
    pub fn content(&self, loc: Loc) -> Result<Option<Arc<Vec<u8>>>, String> {
        if let Some(data) = self.chunks.get((loc.pack, loc.off)) {
            return Ok(Some(data));
        }
        let Some(pack) = self.pack(loc.pack)? else { return Ok(None) };
        let stored = pack.get(loc.off as usize..loc.off as usize + loc.clen as usize).ok_or("damaged content pack")?;
        let data = match loc.raw {
            true => stored.to_vec(),
            false => lz4_flex::decompress_size_prepended(stored).map_err(|e| e.to_string())?,
        };
        let data = Arc::new(data);
        self.chunks.put((loc.pack, loc.off), data.clone());
        Ok(Some(data))
    }

    // Garbage collection.

    pub fn mark_garbage(&self) {
        self.garbage.store(true, Ordering::Relaxed);
    }

    pub fn has_garbage(&self) -> bool {
        self.garbage.load(Ordering::Relaxed)
    }

    /// Delete packs that no workspace refers to. Returns how many were deleted.
    pub fn collect(&self) -> Result<usize, String> {
        let (horizon, trees, orphans) = {
            // An import in progress owns packs that no tree mentions yet.
            let Ok(_guard) = self.next_pack.unpublished.try_write() else { return Ok(0) };
            // After this flush every pack below the horizon is referenced or garbage.
            let horizon = self.next_pack.next();
            self.flush()?;
            self.garbage.store(false, Ordering::Relaxed);
            let mut trees = Vec::new();
            let mut orphans = Vec::new();
            for branch in self.branches() {
                let live = branch.live.lock().unwrap();
                trees.push(live.tree.clone());
                orphans.extend(live.orphans.values().cloned());
            }
            (horizon, trees, orphans)
        };
        // The log may still refer to content that a live tree has already replaced.
        self.flush()?;
        let mut seen = HashSet::new();
        let mut used = HashSet::new();
        let inodes = trees.iter().flat_map(|t| t.inodes.values()).chain(&orphans);
        for inode in inodes.filter(|i| i.chunks().is_some()) {
            if seen.insert(Arc::as_ptr(inode)) {
                for (_, chunk) in inode.chunks().into_iter().flat_map(|c| c.iter()) {
                    if let Chunk::Stored(loc) = chunk {
                        used.insert(loc.pack);
                    }
                }
            }
        }
        let ids = self.store.pack_ids().map_err(|e| e.to_string())?;
        let dead: Vec<u64> = ids.into_iter().filter(|id| *id < horizon && !used.contains(id)).collect();
        self.store.delete_packs(&dead).map_err(|e| e.to_string())?;
        dead.iter().for_each(|id| self.packs.remove(*id));
        Ok(dead.len())
    }
}
