// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! File operations on one workspace. Every change is acknowledged once it is in the live tree
//! and is committed in the background; `Engine::flush` waits for the commit.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, MutexGuard};
use std::time::{Duration, Instant};

use libc::{EEXIST, EFBIG, EINVAL, EIO, EISDIR, ENAMETOOLONG, ENOENT, ENOTDIR, ENOTEMPTY, EPERM};

use crate::engine::{Branch, Engine, Live, DIRTY_LIMIT};
use crate::tree::*;

pub type Errno = i32;
pub type Result<T> = std::result::Result<T, Errno>;
/// An inode number with a snapshot of the inode.
pub type Node = (u64, Arc<Inode>);

pub const RENAME_NOREPLACE: u32 = 1;
pub const RENAME_EXCHANGE: u32 = 2;
const MAX_SIZE: u64 = (u32::MAX as u64) * CHUNK as u64;

/// Attribute changes. `None` leaves a value as it is.
#[derive(Default, Debug, Clone)]
pub struct Change {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub mtime: Option<i64>,
}

#[derive(Clone)]
pub struct Volume {
    pub engine: Arc<Engine>,
    pub branch: Arc<Branch>,
}

impl Live {
    pub fn get(&self, ino: u64) -> Result<&Arc<Inode>> {
        self.tree.get(ino).or_else(|| self.orphans.get(&ino)).ok_or(ENOENT)
    }

    /// Get an inode for changing it and mark its attributes dirty.
    fn edit(&mut self, ino: u64) -> Result<&mut Inode> {
        if self.tree.inodes.contains_key(&ino) {
            self.dirty.inodes.insert(ino);
            return self.tree.get_mut(ino).ok_or(ENOENT);
        }
        self.orphans.get_mut(&ino).map(Arc::make_mut).ok_or(ENOENT)
    }

    fn child(&self, dir: u64, name: &[u8]) -> Result<Option<u64>> {
        Ok(self.get(dir)?.entries().ok_or(ENOTDIR)?.get(name).copied())
    }

    fn set_entry(&mut self, dir: u64, name: &[u8], child: Option<u64>) -> Result<()> {
        let time = now();
        let inode = self.edit(dir)?;
        inode.mtime = time;
        inode.ctime = time;
        let entries = inode.entries_mut().ok_or(ENOTDIR)?;
        let name: Name = Arc::from(name);
        match child {
            Some(ino) => entries.insert(name.clone(), ino),
            None => entries.remove(&name),
        };
        self.dirty.names.insert((dir, name));
        Ok(())
    }

    /// Drop one link of an inode that has just lost a directory entry.
    fn release_link(&mut self, ino: u64) -> Result<()> {
        let inode = self.edit(ino)?;
        inode.ctime = now();
        inode.nlink = if inode.is_dir() { 0 } else { inode.nlink.saturating_sub(1) };
        if inode.nlink == 0 {
            if let Some(inode) = self.tree.inodes.remove(&ino) {
                if self.lookups.contains_key(&ino) {
                    self.orphans.insert(ino, inode);
                }
            }
        }
        Ok(())
    }

    fn remember(&mut self, ino: u64) {
        *self.lookups.entry(ino).or_insert(0) += 1;
    }

    fn cut(&mut self, ino: u64, count: u32) {
        let cut = self.dirty.cuts.entry(ino).or_insert(count);
        *cut = (*cut).min(count);
    }
}

fn check_name(name: &[u8]) -> Result<()> {
    match name {
        b"" | b"." | b".." => Err(EINVAL),
        _ if name.len() > 255 => Err(ENAMETOOLONG),
        _ if name.contains(&b'/') || name.contains(&0) => Err(EINVAL),
        _ => Ok(()),
    }
}

impl Volume {
    fn live(&self) -> MutexGuard<'_, Live> {
        self.branch.live.lock().unwrap()
    }

    /// Lock for a change. Fails once the engine cannot commit any more.
    fn change<T>(&self, f: impl FnOnce(&mut Live) -> Result<T>) -> Result<T> {
        if self.engine.failed.load(Ordering::Relaxed) {
            return Err(EIO);
        }
        let mut live = self.live();
        let result = f(&mut live);
        self.engine.changed(&self.branch, &mut live);
        result
    }

    pub fn flush(&self) -> Result<()> {
        self.engine.flush().map_err(|_| EIO)
    }

    /// Look up a name and count a kernel reference to the result.
    pub fn lookup(&self, dir: u64, name: &[u8]) -> Result<Node> {
        let mut live = self.live();
        let ino = live.child(dir, name)?.ok_or(ENOENT)?;
        let node = (ino, live.get(ino)?.clone());
        live.remember(ino);
        Ok(node)
    }

    pub fn forget(&self, ino: u64, count: u64) {
        let mut live = self.live();
        if let Some(left) = live.lookups.get_mut(&ino) {
            *left = left.saturating_sub(count);
            if *left == 0 {
                live.lookups.remove(&ino);
                live.orphans.remove(&ino);
            }
        }
    }

    /// Forget all kernel references, after an unmount.
    pub fn forget_all(&self) {
        let mut live = self.live();
        live.lookups.clear();
        live.orphans.clear();
    }

    pub fn get(&self, ino: u64) -> Result<Arc<Inode>> {
        self.live().get(ino).cloned()
    }

    /// A stable listing of a directory. Entries are resolved in one step.
    pub fn list(&self, dir: u64) -> Result<Vec<(Name, u64, Arc<Inode>)>> {
        let live = self.live();
        let entries = live.get(dir)?.entries().ok_or(ENOTDIR)?;
        Ok(entries.iter().filter_map(|(n, i)| Some((n.clone(), *i, live.tree.get(*i)?.clone()))).collect())
    }

    /// Count kernel references for entries returned by `list`, if they still exist.
    pub fn reference(&self, dir: u64, name: &[u8], ino: u64) -> Option<Arc<Inode>> {
        let mut live = self.live();
        if live.child(dir, name) != Ok(Some(ino)) {
            return None;
        }
        let inode = live.get(ino).ok()?.clone();
        live.remember(ino);
        Some(inode)
    }

    /// Create an inode of any type. `target` is the content of a symbolic link.
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        &self,
        dir: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
        target: &[u8],
    ) -> Result<Node> {
        check_name(name)?;
        self.change(|live| {
            if live.child(dir, name)?.is_some() {
                return Err(EEXIST);
            }
            let parent = live.get(dir)?;
            if parent.nlink == 0 {
                return Err(ENOENT);
            }
            // A set-group-ID directory passes its group on.
            let inherit = parent.mode & 0o2000 != 0;
            let mut inode = Inode::new(mode, uid, if inherit { parent.gid } else { gid });
            let is_dir = inode.is_dir();
            if inherit && is_dir {
                inode.mode |= 0o2000;
            }
            inode.rdev = rdev;
            if let Body::Link(content) = &mut inode.body {
                *content = Arc::from(target);
                inode.size = target.len() as u64;
            }
            let ino = live.tree.next;
            live.tree.insert(ino, inode);
            live.dirty.inodes.insert(ino);
            live.set_entry(dir, name, Some(ino))?;
            if is_dir {
                live.edit(dir)?.nlink += 1;
            }
            live.remember(ino);
            Ok((ino, live.get(ino)?.clone()))
        })
    }

    pub fn link(&self, ino: u64, dir: u64, name: &[u8]) -> Result<Node> {
        check_name(name)?;
        self.change(|live| {
            if live.child(dir, name)?.is_some() {
                return Err(EEXIST);
            }
            let inode = live.tree.get(ino).ok_or(ENOENT)?;
            if inode.is_dir() {
                return Err(EPERM);
            }
            live.set_entry(dir, name, Some(ino))?;
            let inode = live.edit(ino)?;
            inode.nlink += 1;
            inode.ctime = now();
            live.remember(ino);
            Ok((ino, live.get(ino)?.clone()))
        })
    }

    /// Remove a directory (`dir_wanted`) or anything else.
    pub fn remove(&self, dir: u64, name: &[u8], dir_wanted: bool) -> Result<()> {
        self.change(|live| {
            let ino = live.child(dir, name)?.ok_or(ENOENT)?;
            let entries = live.get(ino)?.entries().map(|e| e.is_empty());
            match (entries, dir_wanted) {
                (None, true) => return Err(ENOTDIR),
                (Some(_), false) => return Err(EISDIR),
                (Some(false), true) => return Err(ENOTEMPTY),
                _ => {}
            }
            live.set_entry(dir, name, None)?;
            if dir_wanted {
                live.edit(dir)?.nlink -= 1;
            }
            live.release_link(ino)
        })?;
        self.engine.mark_garbage();
        Ok(())
    }

    pub fn rename(&self, dir: u64, name: &[u8], to_dir: u64, to_name: &[u8], flags: u32) -> Result<()> {
        check_name(to_name)?;
        if flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE) != 0 || flags == RENAME_NOREPLACE | RENAME_EXCHANGE {
            return Err(EINVAL);
        }
        self.change(|live| {
            let ino = live.child(dir, name)?.ok_or(ENOENT)?;
            let is_dir = live.get(ino)?.is_dir();
            let target = live.child(to_dir, to_name)?;
            let mut target_is_dir = false;
            if let Some(target) = target {
                if flags & RENAME_NOREPLACE != 0 {
                    return Err(EEXIST);
                }
                if target == ino {
                    return Ok(());
                }
                let entries = live.get(target)?.entries().map(|e| e.is_empty());
                target_is_dir = entries.is_some();
                if flags & RENAME_EXCHANGE == 0 {
                    match (is_dir, entries) {
                        (true, None) => return Err(ENOTDIR),
                        (false, Some(_)) => return Err(EISDIR),
                        (true, Some(false)) => return Err(ENOTEMPTY),
                        _ => {}
                    }
                }
            } else if flags & RENAME_EXCHANGE != 0 {
                return Err(ENOENT);
            }
            let exchange = flags & RENAME_EXCHANGE != 0;
            live.set_entry(dir, name, if exchange { target } else { None })?;
            live.set_entry(to_dir, to_name, Some(ino))?;
            live.edit(ino)?.ctime = now();
            if is_dir {
                live.edit(dir)?.nlink -= 1;
                live.edit(to_dir)?.nlink += 1;
            }
            if let Some(target) = target {
                if target_is_dir {
                    live.edit(to_dir)?.nlink -= 1;
                }
                if exchange {
                    if target_is_dir {
                        live.edit(dir)?.nlink += 1;
                    }
                    live.edit(target)?.ctime = now();
                } else {
                    live.release_link(target)?;
                }
            }
            Ok(())
        })
    }

    pub fn set_attributes(&self, ino: u64, change: &Change) -> Result<Arc<Inode>> {
        if change.size.is_some_and(|s| s > MAX_SIZE) {
            return Err(EFBIG);
        }
        self.change(|live| {
            let time = now();
            if let Some(size) = change.size {
                let inode = live.get(ino)?;
                if inode.chunks().is_none() {
                    return Err(if inode.is_dir() { EISDIR } else { EINVAL });
                }
                let shrink = size < inode.size;
                if shrink {
                    Self::shrink(live, ino, size)?;
                }
                let inode = live.edit(ino)?;
                inode.size = size;
                inode.mtime = time;
            }
            let inode = live.edit(ino)?;
            if let Some(mode) = change.mode {
                inode.mode = inode.mode & S_IFMT | mode & !S_IFMT;
            }
            inode.uid = change.uid.unwrap_or(inode.uid);
            inode.gid = change.gid.unwrap_or(inode.gid);
            inode.mtime = change.mtime.unwrap_or(inode.mtime);
            inode.ctime = time;
            Ok(live.get(ino)?.clone())
        })
    }

    /// Remove content from `size` on, so that a later extension reads zeros.
    fn shrink(live: &mut Live, ino: u64, size: u64) -> Result<()> {
        let count = chunk_count(size);
        let tail = (size % CHUNK as u64) as usize;
        let chunks = live.edit(ino)?.chunks_mut().ok_or(EINVAL)?;
        chunks.cut(count);
        let last = count.wrapping_sub(1);
        if tail > 0 {
            match chunks.get_mut(last) {
                Some(Chunk::Mem(data)) => Arc::make_mut(data).truncate(tail),
                Some(Chunk::Stored(loc)) => loc.len = loc.len.min(tail as u32),
                None => {}
            }
        }
        live.cut(ino, count);
        if tail > 0 {
            live.dirty.chunks.insert((ino, last));
        }
        Ok(())
    }

    /// Append up to `size` bytes from `offset` to `out`.
    pub fn read(&self, ino: u64, offset: u64, size: usize, out: &mut Vec<u8>) -> Result<()> {
        let start = out.len();
        // Garbage collection can remove a pack between looking up and reading a chunk. The
        // tree then already refers to newer content.
        'again: for _ in 0..4 {
            out.truncate(start);
            let (end, chunks) = {
                let live = self.live();
                let inode = live.get(ino)?;
                let chunks = inode.chunks().ok_or(EISDIR)?;
                let end = inode.size.min(offset.saturating_add(size as u64));
                if offset >= end {
                    return Ok(());
                }
                let range = (offset / CHUNK as u64) as u32..chunk_count(end);
                (end, range.map(|i| (i, chunks.get(i).cloned())).collect::<Vec<_>>())
            };
            for (index, chunk) in chunks {
                let base = u64::from(index) * CHUNK as u64;
                let from = offset.saturating_sub(base) as usize;
                let to = (end - base).min(CHUNK as u64) as usize;
                let (data, len) = match chunk {
                    None => (None, 0),
                    Some(Chunk::Mem(data)) => {
                        let len = data.len();
                        (Some(data), len)
                    }
                    Some(Chunk::Stored(loc)) => match self.engine.content(loc) {
                        Ok(Some(data)) => (Some(data), loc.len as usize),
                        Ok(None) => continue 'again,
                        Err(e) => {
                            eprintln!("oceanfs: cannot read inode {ino}: {e}");
                            return Err(EIO);
                        }
                    },
                };
                // Stored content may end before the requested range begins.
                let have = len.min(to).max(from);
                if let Some(data) = data.filter(|_| have > from) {
                    out.extend_from_slice(data.get(from..have).ok_or(EIO)?);
                }
                out.resize(out.len() + to - have, 0);
            }
            return Ok(());
        }
        Err(EIO)
    }

    /// Slow down a writer that is ahead of the committer. During an outage, a write waits for up
    /// to ten minutes, as it would on a network file system.
    fn wait_for_space(&self) -> Result<()> {
        let start = Instant::now();
        while let Err(e) = self.flush() {
            if self.engine.failed.load(Ordering::Relaxed) || start.elapsed() > Duration::from_secs(600) {
                return Err(e);
            }
        }
        Ok(())
    }

    pub fn write(&self, ino: u64, offset: u64, data: &[u8]) -> Result<()> {
        self.splice(ino, offset, data.len() as u64, Some(data), true)
    }

    /// Replace a range with `data`, or with zeros. With `extend`, the file grows as needed.
    fn splice(&self, ino: u64, offset: u64, len: u64, data: Option<&[u8]>, extend: bool) -> Result<()> {
        let end = offset.checked_add(len).filter(|e| *e <= MAX_SIZE).ok_or(EFBIG)?;
        if len == 0 {
            return Ok(());
        }
        // Content of partly overwritten chunks, fetched without holding the lock.
        let mut fetched: HashMap<(u64, u32), Arc<Vec<u8>>> = HashMap::new();
        for _ in 0..16 {
            let missing = self.change(|live| {
                let inode = live.get(ino)?;
                let chunks = inode.chunks().ok_or(EISDIR)?;
                let end = if extend { end } else { end.min(inode.size) };
                if offset >= end {
                    return Ok(Vec::new());
                }
                let range = (offset / CHUNK as u64) as u32..chunk_count(end);
                let bounds = |index: u32| {
                    let base = u64::from(index) * CHUNK as u64;
                    let from = offset.saturating_sub(base) as usize;
                    (base, from, (end - base).min(CHUNK as u64) as usize)
                };
                let edges = [range.start, range.end - 1];
                let missing: Vec<Loc> = edges
                    .into_iter()
                    .filter_map(|index| match chunks.get(index) {
                        Some(Chunk::Stored(loc)) => {
                            let (_, from, to) = bounds(index);
                            let partial = from > 0 || to < loc.len as usize;
                            (partial && !fetched.contains_key(&(loc.pack, loc.off))).then_some(*loc)
                        }
                        _ => None,
                    })
                    .collect();
                if !missing.is_empty() {
                    return Ok(missing);
                }
                let tracked = live.tree.inodes.contains_key(&ino);
                let inode = live.edit(ino)?;
                inode.size = inode.size.max(end);
                inode.mtime = now();
                inode.ctime = inode.mtime;
                let chunks = inode.chunks_mut().ok_or(EISDIR)?;
                for index in range.clone() {
                    let (base, from, to) = bounds(index);
                    let source =
                        data.map(|d| &d[(base + from as u64 - offset) as usize..(base + to as u64 - offset) as usize]);
                    if source.is_none() && from == 0 && to == CHUNK {
                        chunks.remove(index);
                        continue;
                    }
                    if let Some(Chunk::Mem(buf)) = chunks.get_mut(index) {
                        let buf = Arc::make_mut(buf);
                        if buf.len() < to {
                            buf.resize(to, 0);
                        }
                        match source {
                            Some(source) => buf[from..to].copy_from_slice(source),
                            None => buf[from..to].fill(0),
                        }
                        continue;
                    }
                    let mut buf = match chunks.get(index) {
                        Some(Chunk::Stored(loc)) => {
                            let keep = loc.len as usize;
                            match fetched.get(&(loc.pack, loc.off)) {
                                Some(old) => old.get(..keep).ok_or(EIO)?.to_vec(),
                                None => Vec::with_capacity(to),
                            }
                        }
                        _ => Vec::with_capacity(to),
                    };
                    if buf.len() < to {
                        buf.resize(to, 0);
                    }
                    match source {
                        Some(source) => buf[from..to].copy_from_slice(source),
                        None => buf[from..to].fill(0),
                    }
                    chunks.set(index, Chunk::Mem(Arc::new(buf)));
                }
                if tracked {
                    live.dirty.chunks.extend(range.map(|index| (ino, index)));
                    live.dirty.bytes += (end - offset) as usize;
                }
                Ok(Vec::new())
            })?;
            if missing.is_empty() {
                self.engine.mark_garbage();
                let full = self.live().dirty.bytes > DIRTY_LIMIT;
                return if full { self.wait_for_space() } else { Ok(()) };
            }
            for loc in missing {
                if let Some(data) = self.engine.content(loc).map_err(|_| EIO)? {
                    fetched.insert((loc.pack, loc.off), data);
                }
            }
        }
        Err(EIO)
    }

    /// Reserve or clear a range. Reservation only extends the file, as space is allocated on
    /// commit.
    pub fn allocate(&self, ino: u64, offset: u64, len: u64, mode: u32) -> Result<()> {
        const KEEP_SIZE: u32 = 1;
        const PUNCH_HOLE: u32 = 2;
        const ZERO_RANGE: u32 = 16;
        let end = offset.checked_add(len).filter(|e| *e <= MAX_SIZE).ok_or(EFBIG)?;
        let extend = match mode {
            0 | ZERO_RANGE => true,
            KEEP_SIZE => return Ok(()),
            m if m == PUNCH_HOLE | KEEP_SIZE || m == ZERO_RANGE | KEEP_SIZE => false,
            _ => return Err(libc::EOPNOTSUPP),
        };
        if mode != 0 {
            self.splice(ino, offset, len, None, false)?;
        }
        if extend && self.get(ino)?.size < end {
            self.set_attributes(ino, &Change { size: Some(end), ..Change::default() })?;
        }
        Ok(())
    }
}
