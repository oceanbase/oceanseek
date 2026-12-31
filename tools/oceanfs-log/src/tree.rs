// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! In-memory state of one workspace, built from persistent maps.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use imbl::OrdMap;

pub const CHUNK: usize = 64 * 1024;
pub const ROOT: u64 = 1;

pub const S_IFMT: u32 = 0o170000;
pub const S_IFDIR: u32 = 0o040000;
pub const S_IFREG: u32 = 0o100000;
pub const S_IFLNK: u32 = 0o120000;

pub type Name = Arc<[u8]>;

/// Location of a chunk inside an immutable pack.
///
/// `len` is the number of valid bytes and may be shorter than the stored chunk after a
/// truncation. Everything between `len` and the end of the chunk reads as zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loc {
    pub pack: u64,
    pub off: u32,
    pub clen: u32,
    pub raw: bool,
    pub len: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Chunk {
    /// Written but not yet committed.
    Mem(Arc<Vec<u8>>),
    Stored(Loc),
}

/// Sparse chunk index. Most files have a single chunk and need no map.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Chunks {
    #[default]
    Empty,
    One(Chunk),
    Many(OrdMap<u32, Chunk>),
}

impl Chunks {
    pub fn get(&self, index: u32) -> Option<&Chunk> {
        match self {
            Chunks::One(c) if index == 0 => Some(c),
            Chunks::Many(m) => m.get(&index),
            _ => None,
        }
    }

    pub fn get_mut(&mut self, index: u32) -> Option<&mut Chunk> {
        match self {
            Chunks::One(c) if index == 0 => Some(c),
            Chunks::Many(m) => m.get_mut(&index),
            _ => None,
        }
    }

    pub fn set(&mut self, index: u32, chunk: Chunk) {
        match self {
            Chunks::Empty | Chunks::One(_) if index == 0 => *self = Chunks::One(chunk),
            Chunks::Many(m) => {
                m.insert(index, chunk);
            }
            _ => {
                let mut map = OrdMap::new();
                if let Chunks::One(first) = std::mem::take(self) {
                    map.insert(0, first);
                }
                map.insert(index, chunk);
                *self = Chunks::Many(map);
            }
        }
    }

    pub fn remove(&mut self, index: u32) {
        match self {
            Chunks::One(_) if index == 0 => *self = Chunks::Empty,
            Chunks::Many(m) => {
                m.remove(&index);
            }
            _ => {}
        }
    }

    /// Remove every chunk with an index of at least `count`.
    pub fn cut(&mut self, count: u32) {
        match self {
            Chunks::One(_) if count == 0 => *self = Chunks::Empty,
            Chunks::Many(m) => {
                let (keep, _, _) = m.split_lookup(&count);
                *self = if keep.is_empty() { Chunks::Empty } else { Chunks::Many(keep) };
            }
            _ => {}
        }
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = (u32, &Chunk)> + '_> {
        match self {
            Chunks::Empty => Box::new(std::iter::empty()),
            Chunks::One(c) => Box::new(std::iter::once((0, c))),
            Chunks::Many(m) => Box::new(m.iter().map(|(i, c)| (*i, c))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    File(Chunks),
    Dir(OrdMap<Name, u64>),
    Link(Name),
    /// FIFOs, sockets and device nodes.
    Special,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Inode {
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub rdev: u32,
    pub size: u64,
    pub mtime: i64,
    pub ctime: i64,
    pub body: Body,
}

impl Inode {
    pub fn new(mode: u32, uid: u32, gid: u32) -> Inode {
        let now = now();
        let (body, nlink) = match mode & S_IFMT {
            S_IFDIR => (Body::Dir(OrdMap::new()), 2),
            S_IFREG => (Body::File(Chunks::Empty), 1),
            S_IFLNK => (Body::Link(Arc::from(&b""[..])), 1),
            _ => (Body::Special, 1),
        };
        Inode { mode, uid, gid, nlink, rdev: 0, size: 0, mtime: now, ctime: now, body }
    }

    pub fn is_dir(&self) -> bool {
        matches!(self.body, Body::Dir(_))
    }

    pub fn entries(&self) -> Option<&OrdMap<Name, u64>> {
        match &self.body {
            Body::Dir(entries) => Some(entries),
            _ => None,
        }
    }

    pub fn entries_mut(&mut self) -> Option<&mut OrdMap<Name, u64>> {
        match &mut self.body {
            Body::Dir(entries) => Some(entries),
            _ => None,
        }
    }

    pub fn chunks(&self) -> Option<&Chunks> {
        match &self.body {
            Body::File(chunks) => Some(chunks),
            _ => None,
        }
    }

    pub fn chunks_mut(&mut self) -> Option<&mut Chunks> {
        match &mut self.body {
            Body::File(chunks) => Some(chunks),
            _ => None,
        }
    }

    /// Equality of everything that an attribute record carries.
    pub fn same_attributes(&self, other: &Inode) -> bool {
        self.mode == other.mode
            && self.uid == other.uid
            && self.gid == other.gid
            && self.nlink == other.nlink
            && self.rdev == other.rdev
            && self.size == other.size
            && self.mtime == other.mtime
            && self.ctime == other.ctime
            && match (&self.body, &other.body) {
                (Body::Link(a), Body::Link(b)) => a == b,
                _ => true,
            }
    }
}

/// A complete workspace. Cloning it copies two words and two reference counts.
#[derive(Clone, Debug)]
pub struct Tree {
    pub inodes: OrdMap<u64, Arc<Inode>>,
    pub next: u64,
}

impl Tree {
    pub fn empty() -> Tree {
        Tree { inodes: OrdMap::new(), next: ROOT + 1 }
    }

    pub fn get(&self, ino: u64) -> Option<&Arc<Inode>> {
        self.inodes.get(&ino)
    }

    pub fn get_mut(&mut self, ino: u64) -> Option<&mut Inode> {
        self.inodes.get_mut(&ino).map(Arc::make_mut)
    }

    pub fn insert(&mut self, ino: u64, inode: Inode) {
        self.next = self.next.max(ino + 1);
        self.inodes.insert(ino, Arc::new(inode));
    }
}

pub fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as i64)
}

/// Number of chunks that a file of `size` bytes spans.
pub fn chunk_count(size: u64) -> u32 {
    size.div_ceil(CHUNK as u64) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mem(byte: u8) -> Chunk {
        Chunk::Mem(Arc::new(vec![byte]))
    }

    #[test]
    fn chunk_index_grows_and_shrinks() {
        let mut c = Chunks::default();
        c.set(0, mem(1));
        assert!(matches!(c, Chunks::One(_)));
        c.set(5, mem(2));
        c.set(9, mem(3));
        assert_eq!(c.iter().map(|(i, _)| i).collect::<Vec<_>>(), [0, 5, 9]);
        c.cut(9);
        assert_eq!(c.iter().map(|(i, _)| i).collect::<Vec<_>>(), [0, 5]);
        c.cut(0);
        assert_eq!(c.iter().count(), 0);
        c.set(3, mem(4));
        assert_eq!(c.get(3), Some(&mem(4)));
        assert_eq!(c.get(0), None);
    }
}
