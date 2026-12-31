//! A mounted branch: its live image and the committer that persists it.
//!
//! Operations change the image and are acknowledged at once. A committer thread
//! repeatedly takes an O(1) snapshot and writes everything that changed in a single
//! transaction, so OceanSeek always holds a state the file system really had.
//! `flush` waits until everything acknowledged so far is durable; fsync, fork and
//! unmount are built on it.

use crate::db::{Cache, Db, Error, Info, Res};
use crate::tree::{pack, Chunk, Kind, Name, Node, ObjRef, Rows, Tree, CHUNK, ROOT};
use libc::{EEXIST, EINVAL, EIO, EISDIR, ENOENT, ENOTDIR, ENOTEMPTY, EPERM};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub type Errno = i32;
type Op<T> = Result<T, Errno>;

/// Contents of small writes are packed together up to this size.
pub const OBJECT: usize = 1 << 20;
/// Writers wait for the committer once this much data is not yet durable.
const MAX_DIRTY: usize = 128 << 20;
const MAX_FILE: u64 = (u32::MAX as u64) * CHUNK as u64;

pub fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as i64)
}

#[derive(Default)]
struct Dirty {
    nodes: HashSet<u64>,
    dents: HashSet<(u64, Name)>,
    chunks: HashSet<(u64, u32)>,
    bytes: usize,
}

struct State {
    tree: Tree,
    dirty: Dirty,
    /// Bumped by every change; `durable` is the last one known to be committed.
    change: u64,
    durable: u64,
    /// What the database holds, as of journal row `seq`.
    committed: Tree,
    seq: u64,
    opens: HashMap<u64, u32>,
    /// Unlinked but still open.
    orphans: HashSet<u64>,
    failed: Option<Error>,
    stop: bool,
}

pub struct Branch {
    pub id: u64,
    db: Arc<Db>,
    cache: Arc<Cache>,
    st: Mutex<State>,
    work: Condvar,
    done: Condvar,
    /// Held shared while forking and exclusively while reclaiming storage.
    maintenance: RwLock<()>,
}

/// Owned by the committer thread.
struct Committer {
    next_obj: u64,
    /// Journal size since the last checkpoint, to decide when to write a new one.
    rows: usize,
    bytes: usize,
}

impl Branch {
    pub fn start(db: Arc<Db>, cache: Arc<Cache>, info: &Info, tree: Tree) -> (Arc<Branch>, std::thread::JoinHandle<()>) {
        let b = Arc::new(Branch {
            id: info.id,
            db,
            cache,
            st: Mutex::new(State {
                committed: tree.clone(),
                tree,
                dirty: Dirty::default(),
                change: 0,
                durable: 0,
                seq: info.seq,
                opens: HashMap::new(),
                orphans: HashSet::new(),
                failed: None,
                stop: false,
            }),
            work: Condvar::new(),
            done: Condvar::new(),
            maintenance: RwLock::new(()),
        });
        let mut c = Committer { next_obj: info.max_obj + 1, rows: 0, bytes: 0 };
        let b2 = b.clone();
        let thread = std::thread::spawn(move || b2.commit_loop(&mut c));
        (b, thread)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap()
    }

    /// Lock for a change; refuses once data could not be persisted.
    fn lock_mut(&self) -> Op<MutexGuard<'_, State>> {
        let mut st = self.lock();
        while st.dirty.bytes > MAX_DIRTY && st.failed.is_none() {
            st = self.done.wait(st).unwrap();
        }
        if st.failed.is_some() {
            return Err(EIO);
        }
        Ok(st)
    }

    fn changed(&self, st: &mut State) {
        st.change += 1;
        self.work.notify_one();
    }

    pub fn flush(&self) -> Res<()> {
        let mut st = self.lock();
        let target = st.change;
        while st.durable < target {
            if let Some(e) = &st.failed {
                return Err(e.clone());
            }
            st = self.done.wait(st).unwrap();
        }
        Ok(())
    }

    /// Create a child from everything acknowledged so far.
    pub fn fork(&self, name: &[u8]) -> Res<(Info, Tree)> {
        self.flush()?;
        let _shared = self.maintenance.read().unwrap();
        let (seq, tree) = {
            let st = self.lock();
            (st.seq, st.committed.clone())
        };
        Ok((Info::child(self.db.fork_mounted(self.id, seq, name)?, self.id, seq), tree))
    }

    /// Persist everything and end the committer. Returns the final image.
    pub fn stop(&self) -> Res<(u64, Tree)> {
        let r = self.flush();
        let mut st = self.lock();
        st.stop = true;
        self.work.notify_one();
        r.map(|_| (st.seq, st.committed.clone()))
    }

    // ---- committer -------------------------------------------------------

    fn commit_loop(&self, c: &mut Committer) {
        loop {
            let (change, mut snap, dirty, seq) = {
                let mut st = self.lock();
                while st.change == st.durable && !st.stop {
                    st = self.work.wait(st).unwrap();
                }
                if st.change == st.durable {
                    return;
                }
                let mut snap = st.tree.clone();
                for ino in &st.orphans {
                    snap.nodes.remove(ino);
                }
                (st.change, snap, std::mem::take(&mut st.dirty), st.seq)
            };
            let r = self.commit(c, &mut snap, &dirty, seq);
            let mut st = self.lock();
            match r {
                Ok((seq, moved)) => {
                    for (ino, idx, mem, obj) in moved {
                        let State { tree, .. } = &mut *st;
                        // Skip chunks that were rewritten while we were committing.
                        let same = tree.node(ino).and_then(|n| n.chunks.get(&idx));
                        if matches!(same, Some(Chunk::Mem(m)) if Arc::ptr_eq(m, &mem)) {
                            if let Some(n) = tree.node_mut(ino) {
                                n.chunks.insert(idx, Chunk::Obj(obj));
                            }
                        }
                    }
                    st.seq = seq;
                    st.committed = snap;
                    st.durable = change;
                }
                Err(e) => {
                    eprintln!("branch {}: changes could not be saved: {e}", self.id);
                    st.failed = Some(e);
                    self.done.notify_all();
                    return;
                }
            }
            drop(st);
            self.done.notify_all();
            // A checkpoint costs as much as the tree is large, so large trees write fewer.
            let nodes = self.lock().committed.nodes.len();
            if c.rows > (nodes / 64).max(1024) || c.bytes > (nodes * 32).max(8 << 20) {
                if let Err(e) = self.compact(c) {
                    // The journal stays valid, only longer. Try again after more changes.
                    eprintln!("branch {}: compaction failed: {e}", self.id);
                    c.rows = 0;
                    c.bytes = 0;
                }
            }
        }
    }

    #[allow(clippy::type_complexity)]
    fn commit(
        &self,
        c: &mut Committer,
        snap: &mut Tree,
        dirty: &Dirty,
        seq: u64,
    ) -> Res<(u64, Vec<(u64, u32, Arc<Vec<u8>>, ObjRef)>)> {
        // Contents first, packed into objects.
        let mut keys: Vec<_> = dirty.chunks.iter().copied().collect();
        keys.sort_unstable();
        let mut moved = Vec::new();
        let mut packs: Vec<(u64, Vec<u8>)> = Vec::new();
        for (ino, idx) in &keys {
            let Some(Chunk::Mem(mem)) = snap.node(*ino).and_then(|n| n.chunks.get(idx)).cloned() else { continue };
            if packs.last().is_none_or(|(_, p)| p.len() + mem.len() > OBJECT) {
                packs.push((c.next_obj, Vec::new()));
                c.next_obj += 1;
            }
            let (id, p) = packs.last_mut().unwrap();
            let r = ObjRef { branch: self.id, id: *id, off: p.len() as u32, len: mem.len() as u32 };
            p.extend_from_slice(&mem);
            snap.node_mut(*ino).unwrap().chunks.insert(*idx, Chunk::Obj(r));
            moved.push((*ino, *idx, mem, r));
        }

        // Then the metadata, always describing the snapshot rather than the operation.
        let mut rows = Rows::default();
        for ino in &dirty.nodes {
            if let Some(n) = snap.node(*ino) {
                rows.enc().put_node(*ino, n);
            }
        }
        for (dir, name) in &dirty.dents {
            let Some(d) = snap.node(*dir) else { continue };
            match d.children.get(name) {
                Some(child) => rows.enc().put_dent(*dir, name, *child),
                None => rows.enc().del_dent(*dir, name),
            }
        }
        for (ino, idx) in &keys {
            if let Some(n) = snap.node(*ino) {
                rows.enc().chunk(*ino, *idx, n.chunks.get(idx));
            }
        }
        for ino in &dirty.nodes {
            if snap.node(*ino).is_none() {
                rows.enc().del_node(*ino);
            }
        }
        let rows = rows.finish();

        let mut stored: Vec<(u64, Vec<u8>)> = packs.iter().map(|(id, p)| (*id, pack(p))).collect();
        for (id, p) in packs {
            self.cache.put((self.id, id), Arc::new(p));
        }
        // A few objects travel in the journal's transaction. More are written in parallel
        // beforehand: until the journal refers to them they are invisible.
        if stored.len() > 2 {
            put_all(&self.db, self.id, seq + 1, &stored)?;
            stored.clear();
        }
        self.db.commit(self.id, seq, &stored, &rows)?;
        c.rows += rows.len();
        c.bytes += rows.iter().map(Vec::len).sum::<usize>();
        Ok((seq + rows.len() as u64, moved))
    }

    fn compact(&self, c: &mut Committer) -> Res<()> {
        // Only this thread advances `seq`, so the snapshot stays current throughout.
        let (tree, open, seq) = {
            let st = self.lock();
            (st.committed.clone(), st.tree.clone(), st.seq)
        };
        let mut live = HashSet::new();
        for t in [&tree, &open] {
            for n in t.nodes.values() {
                live.extend(n.chunks.values().filter_map(|c| match c {
                    Chunk::Obj(r) if r.branch == self.id => Some(r.id),
                    _ => None,
                }));
            }
        }
        let rows: Vec<Vec<u8>> = tree.encode_all().iter().map(|r| pack(r)).collect();
        let _exclusive = self.maintenance.write().unwrap();
        let seq = self.db.compact(self.id, seq, &rows, &live)?;
        self.lock().seq = seq;
        c.rows = 0;
        c.bytes = 0;
        Ok(())
    }

    // ---- reading ---------------------------------------------------------

    pub fn node(&self, ino: u64) -> Op<Arc<Node>> {
        self.lock().tree.node(ino).cloned().ok_or(ENOENT)
    }

    pub fn lookup(&self, dir: u64, name: &[u8]) -> Op<(u64, Arc<Node>)> {
        let st = self.lock();
        let ino = *st.dir(dir)?.children.get(name).ok_or(ENOENT)?;
        Ok((ino, st.tree.node(ino).cloned().ok_or(EIO)?))
    }

    pub fn entries(&self, dir: u64) -> Op<Vec<(Name, u64, Arc<Node>)>> {
        let st = self.lock();
        let d = st.dir(dir)?;
        let mut v = Vec::with_capacity(d.children.len());
        for (name, ino) in &d.children {
            v.push((name.clone(), *ino, st.tree.node(*ino).cloned().ok_or(EIO)?));
        }
        Ok(v)
    }

    pub fn count(&self) -> u64 {
        self.lock().tree.nodes.len() as u64
    }

    pub fn read(&self, ino: u64, off: u64, len: usize) -> Op<Vec<u8>> {
        'again: for _ in 0..5 {
            let n = self.node(ino)?;
            if off >= n.size {
                return Ok(Vec::new());
            }
            let end = n.size.min(off + len as u64);
            let mut out = vec![0; (end - off) as usize];
            let (first, last) = ((off / CHUNK as u64) as u32, ((end - 1) / CHUNK as u64) as u32);
            for (idx, chunk) in n.chunks.range(first..=last) {
                let base = *idx as u64 * CHUNK as u64;
                let Some(data) = self.chunk(chunk)? else { continue 'again };
                let data = data.bytes();
                let from = off.max(base);
                let to = end.min(base + data.len() as u64);
                if from < to {
                    out[(from - off) as usize..(to - off) as usize]
                        .copy_from_slice(&data[(from - base) as usize..(to - base) as usize]);
                }
            }
            return Ok(out);
        }
        Err(EIO)
    }

    fn chunk(&self, c: &Chunk) -> Op<Option<Data>> {
        match c {
            Chunk::Mem(m) => Ok(Some(Data(m.clone(), 0, m.len()))),
            Chunk::Obj(r) => match self.cache.get(r) {
                Ok(o) => match o {
                    Some(o) if o.len() >= (r.off + r.len) as usize => {
                        Ok(Some(Data(o, r.off as usize, r.len as usize)))
                    }
                    Some(_) => Err(EIO),
                    None => Ok(None),
                },
                Err(e) => {
                    eprintln!("branch {}: read failed: {e}", self.id);
                    Err(EIO)
                }
            },
        }
    }

    // ---- changing --------------------------------------------------------

    pub fn open(&self, ino: u64) {
        *self.lock().opens.entry(ino).or_default() += 1;
    }

    pub fn release(&self, ino: u64) {
        let mut st = self.lock();
        if let Some(n) = st.opens.get_mut(&ino) {
            *n -= 1;
            if *n == 0 {
                st.opens.remove(&ino);
                if st.orphans.remove(&ino) {
                    st.tree.nodes.remove(&ino);
                }
            }
        }
    }

    pub fn write(&self, ino: u64, off: u64, data: &[u8]) -> Op<()> {
        let end = off.checked_add(data.len() as u64).filter(|e| *e <= MAX_FILE).ok_or(libc::EFBIG)?;
        let pieces = || {
            let mut pos = off;
            std::iter::from_fn(move || {
                (pos < end).then(|| {
                    let (idx, at) = ((pos / CHUNK as u64) as u32, (pos % CHUNK as u64) as usize);
                    let n = (CHUNK - at).min((end - pos) as usize);
                    let start = (pos - off) as usize;
                    pos += n as u64;
                    (idx, at, start, n)
                })
            })
        };
        // Committed chunks that are only partly overwritten must be read first, without
        // holding the lock. The kernel serialises writers of one file.
        let mut base: HashMap<u32, (ObjRef, Data)> = HashMap::new();
        for _ in 0..5 {
            let mut missing = Vec::new();
            {
                let mut st = self.lock_mut()?;
                let n = st.tree.node(ino).ok_or(ENOENT)?;
                for (idx, at, _, len) in pieces() {
                    if let Some(Chunk::Obj(r)) = n.chunks.get(&idx) {
                        let covered = at == 0 && len >= r.len as usize;
                        if !covered && base.get(&idx).is_none_or(|(b, _)| b != r) {
                            missing.push((idx, *r));
                        }
                    }
                }
                if missing.is_empty() {
                    let st = &mut *st;
                    let n = st.tree.node_mut(ino).unwrap();
                    for (idx, at, start, len) in pieces() {
                        let mut buf = match n.chunks.remove(&idx) {
                            Some(Chunk::Mem(m)) => m,
                            Some(Chunk::Obj(r)) if at > 0 || len < r.len as usize => {
                                Arc::new(base[&idx].1.bytes().to_vec())
                            }
                            _ => Arc::default(),
                        };
                        // Copies only if the committer is reading this very buffer.
                        let v = Arc::make_mut(&mut buf);
                        if v.len() < at + len {
                            v.resize(at + len, 0);
                        }
                        v[at..at + len].copy_from_slice(&data[start..start + len]);
                        n.chunks.insert(idx, Chunk::Mem(buf));
                        if st.dirty.chunks.insert((ino, idx)) {
                            st.dirty.bytes += CHUNK;
                        }
                    }
                    n.size = n.size.max(end);
                    n.mtime = now();
                    n.ctime = n.mtime;
                    st.dirty.nodes.insert(ino);
                    self.changed(st);
                    return Ok(());
                }
            }
            for (idx, r) in missing {
                if let Some(d) = self.chunk(&Chunk::Obj(r))? {
                    base.insert(idx, (r, d));
                }
            }
        }
        Err(EIO)
    }

    /// Apply attribute changes, including truncation, and return the new node.
    pub fn setattr(&self, ino: u64, size: Option<u64>, f: impl FnOnce(&mut Node)) -> Op<Arc<Node>> {
        if size.is_some_and(|s| s > MAX_FILE) {
            return Err(libc::EFBIG);
        }
        // Shrinking into the middle of a chunk only shortens the reference to it.
        let mut st = self.lock_mut()?;
        let st = &mut *st;
        let n = st.tree.node_mut(ino).ok_or(ENOENT)?;
        n.ctime = now();
        if let Some(size) = size {
            match n.kind {
                Kind::File => {}
                Kind::Dir => return Err(EISDIR),
                _ => return Err(EINVAL),
            }
            if size < n.size {
                let (edge, keep) = ((size / CHUNK as u64) as u32, (size % CHUNK as u64) as usize);
                let cut: Vec<u32> = n.chunks.range(edge..).map(|(i, _)| *i).collect();
                for idx in cut {
                    let c = n.chunks.remove(&idx).unwrap();
                    if idx == edge && keep > 0 {
                        n.chunks.insert(
                            idx,
                            match c {
                                Chunk::Obj(r) => Chunk::Obj(ObjRef { len: r.len.min(keep as u32), ..r }),
                                Chunk::Mem(mut m) => {
                                    Arc::make_mut(&mut m).truncate(keep);
                                    Chunk::Mem(m)
                                }
                            },
                        );
                    }
                    st.dirty.chunks.insert((ino, idx));
                }
            }
            n.size = size;
            n.mtime = n.ctime;
        }
        f(n);
        let n = st.tree.node(ino).cloned().unwrap();
        st.dirty.nodes.insert(ino);
        self.changed(st);
        Ok(n)
    }

    pub fn create(&self, dir: u64, name: &[u8], mut node: Node) -> Op<(u64, Arc<Node>)> {
        let mut st = self.lock_mut()?;
        let st = &mut *st;
        let d = st.dir(dir)?;
        if d.children.contains_key(name) {
            return Err(EEXIST);
        }
        if d.mode & libc::S_ISGID as u16 != 0 {
            node.gid = d.gid;
            if node.kind == Kind::Dir {
                node.mode |= libc::S_ISGID as u16;
            }
        }
        node.parent = dir;
        let ino = st.tree.max_ino + 1;
        let is_dir = node.kind == Kind::Dir;
        st.tree.insert(ino, node);
        st.link(dir, name, ino, is_dir);
        st.dirty.nodes.insert(ino);
        self.changed(st);
        Ok((ino, st.tree.node(ino).cloned().unwrap()))
    }

    pub fn link(&self, ino: u64, dir: u64, name: &[u8]) -> Op<Arc<Node>> {
        let mut st = self.lock_mut()?;
        let st = &mut *st;
        if st.dir(dir)?.children.contains_key(name) {
            return Err(EEXIST);
        }
        let n = st.tree.node_mut(ino).filter(|n| n.nlink > 0).ok_or(ENOENT)?;
        if n.kind == Kind::Dir {
            return Err(EPERM);
        }
        n.nlink += 1;
        n.ctime = now();
        st.dirty.nodes.insert(ino);
        st.link(dir, name, ino, false);
        self.changed(st);
        Ok(st.tree.node(ino).cloned().unwrap())
    }

    pub fn remove(&self, dir: u64, name: &[u8], want_dir: bool) -> Op<()> {
        let mut st = self.lock_mut()?;
        let st = &mut *st;
        let ino = *st.dir(dir)?.children.get(name).ok_or(ENOENT)?;
        let n = st.tree.node(ino).ok_or(EIO)?;
        match (n.kind == Kind::Dir, want_dir) {
            (true, false) => return Err(EISDIR),
            (false, true) => return Err(ENOTDIR),
            (true, true) if !n.children.is_empty() => return Err(ENOTEMPTY),
            _ => {}
        }
        st.unlink(dir, name, want_dir);
        st.forget_link(ino);
        self.changed(st);
        Ok(())
    }

    pub fn rename(&self, from: u64, name: &[u8], to: u64, newname: &[u8], noreplace: bool, exchange: bool) -> Op<()> {
        let mut st = self.lock_mut()?;
        let st = &mut *st;
        let ino = *st.dir(from)?.children.get(name).ok_or(ENOENT)?;
        let old = st.dir(to)?.children.get(newname).copied();
        let is_dir = st.tree.node(ino).ok_or(EIO)?.kind == Kind::Dir;
        if noreplace && old.is_some() {
            return Err(EEXIST);
        }
        if exchange && old.is_none() {
            return Err(ENOENT);
        }
        if old == Some(ino) {
            return Ok(()); // two links to the same file
        }
        // The kernel already refuses to move a directory below itself; check again, as
        // that would detach a cycle from the tree.
        if is_dir && st.inside(to, ino) {
            return Err(EINVAL);
        }
        if let Some(old) = old {
            let o = st.tree.node(old).ok_or(EIO)?;
            let old_dir = o.kind == Kind::Dir;
            if exchange {
                if old_dir && st.inside(from, old) {
                    return Err(EINVAL);
                }
                st.unlink(from, name, is_dir);
                st.unlink(to, newname, old_dir);
                st.link(from, name, old, old_dir);
                st.link(to, newname, ino, is_dir);
                st.touch(old);
                st.touch(ino);
                self.changed(st);
                return Ok(());
            }
            match (is_dir, old_dir) {
                (true, false) => return Err(ENOTDIR),
                (false, true) => return Err(EISDIR),
                (true, true) if !o.children.is_empty() => return Err(ENOTEMPTY),
                _ => {}
            }
            st.unlink(to, newname, old_dir);
            st.forget_link(old);
        }
        st.unlink(from, name, is_dir);
        st.link(to, newname, ino, is_dir);
        st.touch(ino);
        self.changed(st);
        Ok(())
    }
}

/// Part of a shared buffer.
struct Data(Arc<Vec<u8>>, usize, usize);

impl Data {
    fn bytes(&self) -> &[u8] {
        &self.0[self.1..self.1 + self.2]
    }
}

impl State {
    fn dir(&self, ino: u64) -> Op<&Arc<Node>> {
        let n = self.tree.node(ino).ok_or(ENOENT)?;
        // A removed directory can still be somebody's working directory.
        match n.kind == Kind::Dir {
            true if n.nlink == 0 => Err(ENOENT),
            true => Ok(n),
            false => Err(ENOTDIR),
        }
    }

    fn touch(&mut self, ino: u64) {
        if let Some(n) = self.tree.node_mut(ino) {
            n.ctime = now();
        }
        self.dirty.nodes.insert(ino);
    }

    /// Whether directory `dir` is `top` or lies below it.
    fn inside(&self, mut dir: u64, top: u64) -> bool {
        while dir != top {
            match self.tree.node(dir) {
                Some(n) if dir != ROOT => dir = n.parent,
                _ => return false,
            }
        }
        true
    }

    fn link(&mut self, dir: u64, name: &[u8], ino: u64, is_dir: bool) {
        let name: Name = Arc::from(name);
        let t = now();
        if let Some(d) = self.tree.node_mut(dir) {
            d.children.insert(name.clone(), ino);
            d.mtime = t;
            d.ctime = t;
            d.nlink += is_dir as u32;
        }
        if is_dir {
            if let Some(n) = self.tree.node_mut(ino) {
                n.parent = dir;
            }
        }
        self.dirty.nodes.insert(dir);
        self.dirty.dents.insert((dir, name));
    }

    fn unlink(&mut self, dir: u64, name: &[u8], is_dir: bool) {
        let t = now();
        if let Some(d) = self.tree.node_mut(dir) {
            d.children.remove(name);
            d.mtime = t;
            d.ctime = t;
            d.nlink -= is_dir as u32;
        }
        self.dirty.nodes.insert(dir);
        self.dirty.dents.insert((dir, Arc::from(name)));
    }

    /// Account for a removed name, deleting the node once nothing uses it.
    fn forget_link(&mut self, ino: u64) {
        let Some(n) = self.tree.node_mut(ino) else { return };
        n.nlink = if n.kind == Kind::Dir { 0 } else { n.nlink - 1 };
        n.ctime = now();
        if n.nlink == 0 {
            if self.opens.contains_key(&ino) {
                self.orphans.insert(ino);
            } else {
                self.tree.nodes.remove(&ino);
            }
        }
        self.dirty.nodes.insert(ino);
    }
}

/// Write objects on several connections at once.
pub fn put_all(db: &Arc<Db>, branch: u64, seq: u64, objects: &[(u64, Vec<u8>)]) -> Res<()> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        let workers: Vec<_> = (0..objects.len().min(6))
            .map(|_| {
                s.spawn(|| loop {
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some((id, data)) = objects.get(i) else { return Ok(()) };
                    db.put_object(branch, *id, seq, data)?;
                })
            })
            .collect();
        workers.into_iter().try_for_each(|w| w.join().unwrap())
    })
}
