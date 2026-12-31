// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! Log records: a sequence of idempotent operations, applied in log order.

use std::collections::BTreeMap;
use std::sync::Arc;

use imbl::ordmap::DiffItem;

use crate::tree::*;

const VERSION: u8 = 1;
const RAW: u8 = 0;
const LZ4: u8 = 1;
const HEADER: usize = 10;

const RESET: u8 = 1;
const BRANCH: u8 = 2;
const DROP: u8 = 3;
const SELECT: u8 = 4;
const INODE: u8 = 5;
const DELETE: u8 = 6;
const LINK: u8 = 7;
const UNLINK: u8 = 8;
const CHUNK_SET: u8 = 9;
const CHUNK_DEL: u8 = 10;
const CUT: u8 = 11;

/// One workspace as recorded in the log.
#[derive(Clone, Debug)]
pub struct Image {
    pub name: String,
    pub parent: String,
    /// The import this workspace descends from. Workspaces of one origin share most state.
    pub origin: u32,
    pub tree: Tree,
}

pub type Images = BTreeMap<u32, Image>;

#[derive(Default)]
pub struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn num(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.buf.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
    }

    fn signed(&mut self, v: i64) {
        self.num(((v << 1) ^ (v >> 63)) as u64);
    }

    fn bytes(&mut self, v: &[u8]) {
        self.num(v.len() as u64);
        self.buf.extend_from_slice(v);
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Discard all state recorded before this point.
    pub fn reset(&mut self) {
        self.buf.push(RESET);
    }

    /// Create workspace `id` as a copy of `base`, or empty if `base` is zero, and select it.
    pub fn branch(&mut self, id: u32, base: u32, origin: u32, name: &str, parent: &str) {
        self.buf.push(BRANCH);
        self.num(id.into());
        self.num(base.into());
        self.num(origin.into());
        self.bytes(name.as_bytes());
        self.bytes(parent.as_bytes());
    }

    pub fn drop(&mut self, id: u32) {
        self.buf.push(DROP);
        self.num(id.into());
    }

    /// Following operations change workspace `id`.
    pub fn select(&mut self, id: u32) {
        self.buf.push(SELECT);
        self.num(id.into());
    }

    pub fn inode(&mut self, ino: u64, inode: &Inode) {
        self.buf.push(INODE);
        self.num(ino);
        self.num(inode.mode.into());
        self.num(inode.uid.into());
        self.num(inode.gid.into());
        self.num(inode.nlink.into());
        self.num(inode.rdev.into());
        self.num(inode.size);
        self.signed(inode.mtime);
        self.signed(inode.ctime.wrapping_sub(inode.mtime));
        if let Body::Link(target) = &inode.body {
            self.bytes(target);
        }
    }

    pub fn delete(&mut self, ino: u64) {
        self.buf.push(DELETE);
        self.num(ino);
    }

    pub fn link(&mut self, dir: u64, name: &[u8], ino: u64) {
        self.buf.push(LINK);
        self.num(dir);
        self.bytes(name);
        self.num(ino);
    }

    pub fn unlink(&mut self, dir: u64, name: &[u8]) {
        self.buf.push(UNLINK);
        self.num(dir);
        self.bytes(name);
    }

    pub fn cut(&mut self, ino: u64, count: u32) {
        self.buf.push(CUT);
        self.num(ino);
        self.num(count.into());
    }

    pub fn chunk(&mut self, ino: u64, index: u32, chunk: Option<&Chunk>) {
        match chunk {
            None => {
                self.buf.push(CHUNK_DEL);
                self.num(ino);
                self.num(index.into());
            }
            Some(Chunk::Stored(loc)) => {
                self.buf.push(CHUNK_SET);
                self.num(ino);
                self.num(index.into());
                self.num(loc.pack);
                self.num(loc.off.into());
                self.num(u64::from(loc.clen) << 1 | u64::from(loc.raw));
                self.num(loc.len.into());
            }
            Some(Chunk::Mem(_)) => unreachable!("content is packed before it is recorded"),
        }
    }

    fn whole_inode(&mut self, ino: u64, inode: &Inode) {
        self.inode(ino, inode);
        match &inode.body {
            Body::Dir(entries) => {
                for (name, child) in entries {
                    self.link(ino, name, *child);
                }
            }
            Body::File(chunks) => {
                for (index, chunk) in chunks.iter() {
                    self.chunk(ino, index, Some(chunk));
                }
            }
            _ => {}
        }
    }

    pub fn whole_tree(&mut self, tree: &Tree) {
        for (ino, inode) in &tree.inodes {
            self.whole_inode(*ino, inode);
        }
    }

    /// Record the operations that turn `old` into `new`. Shared subtrees are skipped.
    pub fn difference(&mut self, old: &Tree, new: &Tree) {
        for item in old.inodes.diff(&new.inodes) {
            match item {
                DiffItem::Add(ino, inode) => self.whole_inode(*ino, inode),
                DiffItem::Remove(ino, _) => self.delete(*ino),
                DiffItem::Update { old: (ino, a), new: (_, b) } => {
                    if Arc::ptr_eq(a, b) {
                        continue;
                    }
                    // Related workspaces number their new files independently.
                    if a.mode & S_IFMT != b.mode & S_IFMT {
                        self.delete(*ino);
                        self.whole_inode(*ino, b);
                        continue;
                    }
                    if !a.same_attributes(b) {
                        self.inode(*ino, b);
                    }
                    match (&a.body, &b.body) {
                        (Body::Dir(a), Body::Dir(b)) => {
                            for item in a.diff(b) {
                                match item {
                                    DiffItem::Add(name, child) => self.link(*ino, name, *child),
                                    DiffItem::Update { new: (name, child), .. } => self.link(*ino, name, *child),
                                    DiffItem::Remove(name, _) => self.unlink(*ino, name),
                                }
                            }
                        }
                        (Body::File(a), Body::File(b)) if a != b => {
                            self.cut(*ino, 0);
                            for (index, chunk) in b.iter() {
                                self.chunk(*ino, index, Some(chunk));
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    /// Rewrite the whole state, expressing related workspaces as differences.
    pub fn checkpoint(&mut self, images: &Images) {
        self.reset();
        let mut latest: BTreeMap<u32, u32> = BTreeMap::new();
        for (id, image) in images {
            let base = latest.insert(image.origin, *id).unwrap_or(0);
            self.branch(*id, base, image.origin, &image.name, &image.parent);
            match images.get(&base) {
                Some(base) => self.difference(&base.tree, &image.tree),
                None => self.whole_tree(&image.tree),
            }
        }
    }

    /// Serialize. `nonce` identifies the writing process, so it can recognise its own record.
    pub fn finish(self, nonce: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER + self.buf.len() / 2);
        out.push(VERSION);
        out.push(RAW);
        out.extend_from_slice(&nonce.to_le_bytes());
        if self.buf.len() > 256 {
            let packed = lz4_flex::compress_prepend_size(&self.buf);
            if packed.len() < self.buf.len() {
                out[1] = LZ4;
                out.extend_from_slice(&packed);
                return out;
            }
        }
        out.extend_from_slice(&self.buf);
        out
    }
}

struct Reader<'a> {
    buf: &'a [u8],
}

type Decode<T> = Result<T, String>;

impl<'a> Reader<'a> {
    fn num(&mut self) -> Decode<u64> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let (&byte, rest) = self.buf.split_first().ok_or("truncated log record")?;
            self.buf = rest;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
        }
        Err("invalid number in log record".into())
    }

    fn small(&mut self) -> Decode<u32> {
        u32::try_from(self.num()?).map_err(|_| "number out of range in log record".into())
    }

    fn signed(&mut self) -> Decode<i64> {
        let v = self.num()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    fn bytes(&mut self) -> Decode<&'a [u8]> {
        let len = self.num()? as usize;
        if len > self.buf.len() {
            return Err("truncated log record".into());
        }
        let (head, rest) = self.buf.split_at(len);
        self.buf = rest;
        Ok(head)
    }

    fn text(&mut self) -> Decode<String> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| "invalid name in log record".into())
    }
}

/// Apply one log record to the state.
pub fn apply(images: &mut Images, record: &[u8]) -> Decode<()> {
    if record.len() < HEADER || record[0] != VERSION {
        return Err("this database was written by an incompatible OceanFS version".into());
    }
    let unpacked;
    let body = match record[1] {
        RAW => &record[HEADER..],
        LZ4 => {
            unpacked = lz4_flex::decompress_size_prepended(&record[HEADER..]).map_err(|e| e.to_string())?;
            &unpacked[..]
        }
        _ => return Err("unknown log record encoding".into()),
    };
    let mut r = Reader { buf: body };
    let mut current = 0;
    while let Some((&op, rest)) = r.buf.split_first() {
        r.buf = rest;
        match op {
            RESET => images.clear(),
            BRANCH => {
                current = r.small()?;
                let base = r.small()?;
                let origin = r.small()?;
                let (name, parent) = (r.text()?, r.text()?);
                let tree = match base {
                    0 => Tree::empty(),
                    _ => images.get(&base).ok_or("log record copies an unknown workspace")?.tree.clone(),
                };
                images.insert(current, Image { name, parent, origin, tree });
            }
            DROP => {
                images.remove(&r.small()?);
            }
            SELECT => current = r.small()?,
            _ => {
                let tree = &mut images.get_mut(&current).ok_or("log record changes an unknown workspace")?.tree;
                apply_to_tree(tree, op, &mut r)?;
            }
        }
    }
    Ok(())
}

fn apply_to_tree(tree: &mut Tree, op: u8, r: &mut Reader) -> Decode<()> {
    let ino = r.num()?;
    if op == INODE {
        let mut inode = Inode::new(r.small()?, r.small()?, r.small()?);
        inode.nlink = r.small()?;
        inode.rdev = r.small()?;
        inode.size = r.num()?;
        inode.mtime = r.signed()?;
        inode.ctime = r.signed()?.wrapping_add(inode.mtime);
        if let Body::Link(target) = &mut inode.body {
            *target = Arc::from(r.bytes()?);
        } else if let Some(old) = tree.get(ino) {
            inode.body = old.body.clone();
        }
        tree.insert(ino, inode);
        return Ok(());
    }
    if op == DELETE {
        tree.inodes.remove(&ino);
        return Ok(());
    }
    let inode = tree.get_mut(ino).ok_or("log record changes an unknown file")?;
    match op {
        LINK | UNLINK => {
            let entries = inode.entries_mut().ok_or("log record adds an entry to a file")?;
            let name: Name = Arc::from(r.bytes()?);
            if op == LINK {
                entries.insert(name, r.num()?);
            } else {
                entries.remove(&name);
            }
        }
        CHUNK_SET | CHUNK_DEL | CUT => {
            let index = r.small()?;
            let chunks = inode.chunks_mut().ok_or("log record adds content to a directory")?;
            match op {
                CUT => chunks.cut(index),
                CHUNK_DEL => chunks.remove(index),
                _ => {
                    let (pack, off, clen, len) = (r.num()?, r.small()?, r.num()?, r.small()?);
                    let clen32 = u32::try_from(clen >> 1).map_err(|_| "chunk too large in log record")?;
                    chunks.set(index, Chunk::Stored(Loc { pack, off, clen: clen32, raw: clen & 1 == 1, len }));
                }
            }
        }
        _ => return Err(format!("unknown operation {op} in log record")),
    }
    Ok(())
}

pub fn nonce_of(record: &[u8]) -> Option<u64> {
    record.get(2..HEADER).map(|b| u64::from_le_bytes(b.try_into().expect("eight bytes")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loc(pack: u64) -> Chunk {
        Chunk::Stored(Loc { pack, off: 7, clen: 90, raw: pack % 2 == 0, len: 100 })
    }

    fn sample() -> Tree {
        let mut tree = Tree::empty();
        let mut root = Inode::new(S_IFDIR | 0o755, 1, 2);
        for i in 2..400u64 {
            root.entries_mut().unwrap().insert(Arc::from(format!("f{i}").as_bytes()), i);
            let mut file = Inode::new(S_IFREG | 0o644, 1, 2);
            file.size = i * 1000;
            file.mtime = -(i as i64);
            for c in 0..(i % 4) as u32 {
                file.chunks_mut().unwrap().set(c * 2, loc(i));
            }
            tree.insert(i, file);
        }
        let mut link = Inode::new(S_IFLNK | 0o777, 1, 2);
        link.body = Body::Link(Arc::from(&b"f2"[..]));
        tree.insert(500, link);
        tree.insert(ROOT, root);
        tree
    }

    fn image(tree: Tree, name: &str) -> Image {
        Image { name: name.into(), parent: String::new(), origin: 1, tree }
    }

    #[test]
    fn checkpoint_restores_related_workspaces_and_shares_state() {
        let main = sample();
        let mut fork = main.clone();
        fork.inodes.remove(&3);
        fork.get_mut(ROOT).unwrap().entries_mut().unwrap().remove(&b"f3"[..]);
        fork.get_mut(ROOT).unwrap().entries_mut().unwrap().insert(Arc::from(&b"new"[..]), 501);
        fork.insert(501, Inode::new(S_IFREG | 0o600, 5, 5));
        fork.get_mut(7).unwrap().chunks_mut().unwrap().set(9, loc(77));
        fork.get_mut(8).unwrap().size = 1;
        let images: Images = [(1, image(main, "main")), (2, image(fork, "trial"))].into();

        let mut alone = Writer::default();
        alone.whole_tree(&images[&1].tree);
        let single = alone.buf.len();
        let mut writer = Writer::default();
        writer.checkpoint(&images);
        assert!(writer.buf.len() < single + 400, "the fork is stored as a difference");

        let mut restored = Images::new();
        restored.insert(9, image(sample(), "stale"));
        apply(&mut restored, &writer.finish(1)).unwrap();
        assert_eq!(restored.len(), 2);
        for id in [1, 2] {
            assert_eq!(restored[&id].name, images[&id].name);
            assert_eq!(restored[&id].tree.inodes, images[&id].tree.inodes);
        }
    }

    #[test]
    fn damaged_records_are_errors_and_never_panic() {
        let images: Images = [(1, image(sample(), "main"))].into();
        let mut writer = Writer::default();
        writer.checkpoint(&images);
        let mut good = vec![VERSION, RAW];
        good.extend_from_slice(&[0; 8]);
        good.extend_from_slice(&writer.buf);
        for i in 0..good.len().min(3000) {
            let _ = apply(&mut Images::new(), &good[..i]);
            let mut bad = good.clone();
            bad[i] ^= 0xff;
            let _ = apply(&mut Images::new(), &bad);
        }
        assert!(apply(&mut Images::new(), b"").is_err());
    }
}
