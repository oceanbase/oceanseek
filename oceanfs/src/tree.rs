//! The in-memory image of a branch and the journal encoding that persists it.
//!
//! All maps are persistent (structurally shared), so cloning a `Tree` is O(1).
//! That is what lets a fork reuse its parent's image without reading it again.

use imbl::{HashMap, OrdMap};
use std::sync::Arc;

pub const ROOT: u64 = 1;
/// Unit of copy-on-write for file contents.
pub const CHUNK: usize = 128 << 10;
/// Raw size at which a journal batch is split into another row.
const ROW: usize = 2 << 20;

pub type Name = Arc<[u8]>;

/// A slice of an immutable object. `branch` is the branch that wrote the object,
/// which may be an ancestor of the branch that refers to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjRef {
    pub branch: u64,
    pub id: u64,
    pub off: u32,
    pub len: u32,
}

/// File contents beyond a chunk's length, or without a chunk, read as zeros.
#[derive(Clone, Debug)]
pub enum Chunk {
    Obj(ObjRef),
    /// Written but not committed yet.
    Mem(Arc<Vec<u8>>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    File,
    Dir,
    Symlink,
    Fifo,
    Socket,
    Char,
    Block,
}

impl Kind {
    fn from_u64(v: u64) -> Option<Kind> {
        use Kind::*;
        [File, Dir, Symlink, Fifo, Socket, Char, Block].get(v as usize).copied()
    }
}

#[derive(Clone, Debug)]
pub struct Node {
    pub kind: Kind,
    pub mode: u16,
    pub uid: u32,
    pub gid: u32,
    pub rdev: u32,
    pub nlink: u32,
    pub size: u64,
    pub atime: i64,
    pub mtime: i64,
    pub ctime: i64,
    /// Containing directory; maintained for directories only.
    pub parent: u64,
    pub target: Name,
    pub children: OrdMap<Name, u64>,
    pub chunks: OrdMap<u32, Chunk>,
}

impl Node {
    pub fn new(kind: Kind, mode: u16, uid: u32, gid: u32, now: i64) -> Node {
        Node {
            kind,
            mode: mode & 0o7777,
            uid,
            gid,
            rdev: 0,
            nlink: if kind == Kind::Dir { 2 } else { 1 },
            size: 0,
            atime: now,
            mtime: now,
            ctime: now,
            parent: ROOT,
            target: Arc::from(&[][..]),
            children: OrdMap::new(),
            chunks: OrdMap::new(),
        }
    }
}

#[derive(Clone, Default)]
pub struct Tree {
    pub nodes: HashMap<u64, Arc<Node>>,
    /// Largest inode number ever seen in this image.
    pub max_ino: u64,
}

impl Tree {
    pub fn node(&self, ino: u64) -> Option<&Arc<Node>> {
        self.nodes.get(&ino)
    }

    pub fn node_mut(&mut self, ino: u64) -> Option<&mut Node> {
        self.nodes.get_mut(&ino).map(Arc::make_mut)
    }

    pub fn insert(&mut self, ino: u64, node: Node) {
        self.max_ino = self.max_ino.max(ino);
        self.nodes.insert(ino, Arc::new(node));
    }

    /// Encode the whole image as journal rows; replaying them yields this tree.
    pub fn encode_all(&self) -> Vec<Vec<u8>> {
        let mut out = Rows::default();
        for (ino, n) in &self.nodes {
            out.enc().put_node(*ino, n);
        }
        for (ino, n) in &self.nodes {
            for (name, child) in &n.children {
                out.enc().put_dent(*ino, name, *child);
            }
            for (idx, c) in &n.chunks {
                out.enc().chunk(*ino, *idx, Some(c));
            }
        }
        out.finish()
    }

    /// Replay one journal row.
    pub fn apply(&mut self, row: &[u8]) -> Result<(), String> {
        let mut d = Dec(row);
        while !d.0.is_empty() {
            let op = d.u()?;
            let ino = d.u()?;
            match op {
                NODE => {
                    let kind = Kind::from_u64(d.u()?).ok_or("bad node kind")?;
                    let mut n = Node::new(kind, d.u()? as u16, d.u()? as u32, d.u()? as u32, 0);
                    n.rdev = d.u()? as u32;
                    n.nlink = d.u()? as u32;
                    n.size = d.u()?;
                    n.atime = d.i()?;
                    n.mtime = d.i()?;
                    n.ctime = d.i()?;
                    n.parent = d.u()?;
                    n.target = Arc::from(d.bytes()?);
                    if let Some(old) = self.nodes.get(&ino) {
                        n.children = old.children.clone();
                        n.chunks = old.chunks.clone();
                    }
                    self.insert(ino, n);
                }
                NODE_DEL => {
                    self.nodes.remove(&ino);
                }
                DENT | DENT_DEL => {
                    let name = d.bytes()?;
                    let child = if op == DENT { Some(d.u()?) } else { None };
                    let dir = self.node_mut(ino).ok_or("entry in a missing directory")?;
                    match child {
                        Some(c) => dir.children.insert(Arc::from(name), c),
                        None => dir.children.remove(name),
                    };
                }
                CHUNK_PUT | CHUNK_DEL => {
                    let idx = d.u()? as u32;
                    let new = if op == CHUNK_PUT {
                        let (branch, id) = (d.u()?, d.u()?);
                        Some(ObjRef { branch, id, off: d.u()? as u32, len: d.u()? as u32 })
                    } else {
                        None
                    };
                    let file = self.node_mut(ino).ok_or("chunk of a missing file")?;
                    match new {
                        Some(r) => file.chunks.insert(idx, Chunk::Obj(r)),
                        None => file.chunks.remove(&idx),
                    };
                }
                _ => return Err(format!("unknown journal operation {op}")),
            }
        }
        Ok(())
    }
}

const NODE: u64 = 1;
const NODE_DEL: u64 = 2;
const DENT: u64 = 3;
const DENT_DEL: u64 = 4;
const CHUNK_PUT: u64 = 5;
const CHUNK_DEL: u64 = 6;

/// Splits encoded operations into rows at operation boundaries.
#[derive(Default)]
pub struct Rows {
    done: Vec<Vec<u8>>,
    cur: Enc,
}

impl Rows {
    pub fn enc(&mut self) -> &mut Enc {
        if self.cur.0.len() >= ROW {
            self.done.push(std::mem::take(&mut self.cur.0));
        }
        &mut self.cur
    }

    pub fn finish(mut self) -> Vec<Vec<u8>> {
        if !self.cur.0.is_empty() {
            self.done.push(self.cur.0);
        }
        self.done
    }
}

#[derive(Default)]
pub struct Enc(Vec<u8>);

impl Enc {
    fn u(&mut self, mut v: u64) -> &mut Self {
        while v >= 0x80 {
            self.0.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
        self
    }

    fn i(&mut self, v: i64) -> &mut Self {
        self.u(((v << 1) ^ (v >> 63)) as u64)
    }

    fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.u(b.len() as u64).0.extend_from_slice(b);
        self
    }

    pub fn put_node(&mut self, ino: u64, n: &Node) {
        self.u(NODE).u(ino).u(n.kind as u64).u(n.mode as u64).u(n.uid as u64).u(n.gid as u64);
        self.u(n.rdev as u64).u(n.nlink as u64).u(n.size);
        self.i(n.atime).i(n.mtime).i(n.ctime).u(n.parent).bytes(&n.target);
    }

    pub fn del_node(&mut self, ino: u64) {
        self.u(NODE_DEL).u(ino);
    }

    pub fn put_dent(&mut self, parent: u64, name: &[u8], ino: u64) {
        self.u(DENT).u(parent).bytes(name).u(ino);
    }

    pub fn del_dent(&mut self, parent: u64, name: &[u8]) {
        self.u(DENT_DEL).u(parent).bytes(name);
    }

    pub fn chunk(&mut self, ino: u64, idx: u32, c: Option<&Chunk>) {
        match c {
            Some(Chunk::Obj(r)) => {
                self.u(CHUNK_PUT).u(ino).u(idx as u64).u(r.branch).u(r.id).u(r.off as u64).u(r.len as u64);
            }
            // Uncommitted data must have been turned into an object by the caller.
            Some(Chunk::Mem(_)) => unreachable!("journalling an uncommitted chunk"),
            None => {
                self.u(CHUNK_DEL).u(ino).u(idx as u64);
            }
        }
    }
}

struct Dec<'a>(&'a [u8]);

impl<'a> Dec<'a> {
    fn u(&mut self) -> Result<u64, String> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let (&b, rest) = self.0.split_first().ok_or("truncated journal row")?;
            self.0 = rest;
            v |= ((b & 0x7f) as u64) << shift;
            if b < 0x80 {
                return Ok(v);
            }
        }
        Err("oversized integer in journal row".into())
    }

    fn i(&mut self) -> Result<i64, String> {
        self.u().map(|v| (v >> 1) as i64 ^ -((v & 1) as i64))
    }

    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let n = self.u()? as usize;
        if n > self.0.len() {
            return Err("truncated journal row".into());
        }
        let (b, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(b)
    }
}

/// Stored blobs start with a tag: 0 for raw bytes, 1 for LZ4 with a size prefix.
pub fn pack(raw: &[u8]) -> Vec<u8> {
    if raw.len() >= 128 {
        let lz = lz4_flex::block::compress_prepend_size(raw);
        if lz.len() < raw.len() - raw.len() / 16 {
            return [&[1], &lz[..]].concat();
        }
    }
    [&[0], raw].concat()
}

pub fn unpack(stored: &[u8]) -> Result<Vec<u8>, String> {
    match stored.split_first() {
        Some((0, raw)) => Ok(raw.to_vec()),
        Some((1, lz)) => lz4_flex::block::decompress_size_prepended(lz).map_err(|e| e.to_string()),
        _ => Err("unknown blob encoding".into()),
    }
}
