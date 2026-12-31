// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! The FUSE kernel protocol: one request buffer in, one reply buffer out.
//!
//! The mount is the only writer of its workspace, so the kernel may cache names, attributes
//! and pages indefinitely. `OPEN`, `FLUSH` and `ACCESS` are declined once with `ENOSYS`; the
//! kernel then stops sending them, which saves a round trip for every file that is read.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use libc::{EINVAL, ENOENT, ENOSYS, EOPNOTSUPP};

use crate::tree::*;
use crate::volume::{Change, Errno, Volume};

/// Largest write. The request buffer also holds the headers.
pub const MAX_WRITE: usize = 1024 * 1024;
pub const BUFFER: usize = MAX_WRITE + 64 * 1024;
/// A name that exists only on a mount without a workspace.
pub const REHEARSAL: &str = ".oceanfs";
const FOREVER: u64 = 365 * 86400;
const IN_HEADER: usize = 40;
const OUT_HEADER: usize = 16;

pub mod op {
    pub const LOOKUP: u32 = 1;
    pub const FORGET: u32 = 2;
    pub const GETATTR: u32 = 3;
    pub const SETATTR: u32 = 4;
    pub const READLINK: u32 = 5;
    pub const SYMLINK: u32 = 6;
    pub const MKNOD: u32 = 8;
    pub const MKDIR: u32 = 9;
    pub const UNLINK: u32 = 10;
    pub const RMDIR: u32 = 11;
    pub const RENAME: u32 = 12;
    pub const LINK: u32 = 13;
    pub const READ: u32 = 15;
    pub const WRITE: u32 = 16;
    pub const STATFS: u32 = 17;
    pub const RELEASE: u32 = 18;
    pub const FSYNC: u32 = 20;
    pub const INIT: u32 = 26;
    pub const OPENDIR: u32 = 27;
    pub const READDIR: u32 = 28;
    pub const RELEASEDIR: u32 = 29;
    pub const FSYNCDIR: u32 = 30;
    pub const CREATE: u32 = 35;
    pub const INTERRUPT: u32 = 36;
    pub const DESTROY: u32 = 38;
    pub const BATCH_FORGET: u32 = 42;
    pub const FALLOCATE: u32 = 43;
    pub const READDIRPLUS: u32 = 44;
    pub const RENAME2: u32 = 45;
    pub const SYNCFS: u32 = 50;
    pub const TMPFILE: u32 = 51;
}

const ASYNC_READ: u32 = 1;
const BIG_WRITES: u32 = 1 << 5;
const DO_READDIRPLUS: u32 = 1 << 13;
const READDIRPLUS_AUTO: u32 = 1 << 14;
const ASYNC_DIO: u32 = 1 << 15;
const NO_OPEN_SUPPORT: u32 = 1 << 17;
const PARALLEL_DIROPS: u32 = 1 << 18;
const MAX_PAGES: u32 = 1 << 22;
const CACHE_SYMLINKS: u32 = 1 << 23;

type Listing = Arc<Vec<(Name, u64, Arc<Inode>)>>;

/// One mounted file system. It exists before a workspace is attached, so that a mount can be
/// prepared ahead of time.
#[derive(Default)]
pub struct Session {
    pub volume: OnceLock<Volume>,
    directories: Mutex<HashMap<u64, Option<Listing>>>,
    next_handle: AtomicU64,
}

/// Reads fixed-width fields and names from a request body.
struct Args<'a>(&'a [u8]);

impl<'a> Args<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Errno> {
        if n > self.0.len() {
            return Err(EINVAL);
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn u32(&mut self) -> Result<u32, Errno> {
        Ok(u32::from_ne_bytes(self.take(4)?.try_into().map_err(|_| EINVAL)?))
    }

    fn u64(&mut self) -> Result<u64, Errno> {
        Ok(u64::from_ne_bytes(self.take(8)?.try_into().map_err(|_| EINVAL)?))
    }

    fn name(&mut self) -> Result<&'a [u8], Errno> {
        let end = self.0.iter().position(|b| *b == 0).ok_or(EINVAL)?;
        let name = &self.0[..end];
        self.0 = &self.0[end + 1..];
        Ok(name)
    }
}

fn put32(out: &mut Vec<u8>, values: &[u32]) {
    values.iter().for_each(|v| out.extend_from_slice(&v.to_ne_bytes()));
}

fn put64(out: &mut Vec<u8>, values: &[u64]) {
    values.iter().for_each(|v| out.extend_from_slice(&v.to_ne_bytes()));
}

fn put_attributes(out: &mut Vec<u8>, ino: u64, inode: &Inode) {
    let split = |t: i64| (t.div_euclid(1_000_000_000) as u64, t.rem_euclid(1_000_000_000) as u32);
    let ((mtime, mtime_ns), (ctime, ctime_ns)) = (split(inode.mtime), split(inode.ctime));
    let size = if inode.is_dir() { 4096 } else { inode.size };
    put64(out, &[ino, size, size.div_ceil(512), mtime, mtime, ctime]);
    put32(out, &[mtime_ns, mtime_ns, ctime_ns]);
    put32(out, &[inode.mode, inode.nlink, inode.uid, inode.gid, inode.rdev, 4096, 0]);
}

fn put_entry(out: &mut Vec<u8>, ino: u64, inode: &Inode) {
    put64(out, &[ino, 0, FOREVER, FOREVER]);
    put32(out, &[0, 0]);
    put_attributes(out, ino, inode);
}

fn put_attr_reply(out: &mut Vec<u8>, ino: u64, inode: &Inode) {
    put64(out, &[FOREVER]);
    put32(out, &[0, 0]);
    put_attributes(out, ino, inode);
}

impl Session {
    /// Handle one request. Returns whether `out` holds a reply to send.
    pub fn handle(&self, request: &[u8], out: &mut Vec<u8>) -> bool {
        let mut args = Args(request);
        let header = (|| {
            let (_, opcode, unique, node) = (args.u32()?, args.u32()?, args.u64()?, args.u64()?);
            let (uid, gid) = (args.u32()?, args.u32()?);
            args.take(8)?;
            Ok::<_, Errno>((opcode, unique, node, uid, gid))
        })();
        let Ok((opcode, unique, node, uid, gid)) = header else { return false };
        out.clear();
        out.resize(OUT_HEADER, 0);
        let result = match opcode {
            op::FORGET | op::BATCH_FORGET | op::INTERRUPT => {
                let _ = self.forget(opcode, node, &mut args);
                return false;
            }
            op::INIT => Self::init(&mut args, out),
            op::DESTROY => Ok(()),
            _ => match self.volume.get() {
                Some(volume) => self.dispatch(volume, opcode, node, (uid, gid), &mut args, out),
                None => Self::rehearse(opcode, node, &mut args, out),
            },
        };
        let error = match result {
            Ok(()) => 0,
            Err(e) => {
                out.truncate(OUT_HEADER);
                -e
            }
        };
        let len = out.len() as u32;
        out[0..4].copy_from_slice(&len.to_ne_bytes());
        out[4..8].copy_from_slice(&error.to_ne_bytes());
        out[8..16].copy_from_slice(&unique.to_ne_bytes());
        true
    }

    /// Answer before a workspace is attached. Nothing but `mount::rehearse` asks.
    fn rehearse(opcode: u32, node: u64, args: &mut Args, out: &mut Vec<u8>) -> Result<(), Errno> {
        const FILE: u64 = u64::MAX - 1;
        match opcode {
            op::LOOKUP if args.name()? == REHEARSAL.as_bytes() => {
                // Without a lifetime, the kernel keeps neither the name nor the attributes.
                put64(out, &[FILE, 0, 0, 0]);
                put32(out, &[0, 0]);
                put_attributes(out, FILE, &Inode::new(S_IFREG | 0o444, 0, 0));
            }
            op::GETATTR => {
                let mode = if node == ROOT { S_IFDIR | 0o555 } else { S_IFREG | 0o444 };
                put64(out, &[0]);
                put32(out, &[0, 0]);
                put_attributes(out, node, &Inode::new(mode, 0, 0));
            }
            op::RELEASE => {}
            _ => return Err(ENOSYS),
        }
        Ok(())
    }

    fn init(args: &mut Args, out: &mut Vec<u8>) -> Result<(), Errno> {
        let (major, minor, readahead, offered) = (args.u32()?, args.u32()?, args.u32()?, args.u32()?);
        if major != 7 {
            // The kernel repeats INIT with the version named here.
            put32(out, &[7, 31]);
            out.resize(OUT_HEADER + 64, 0);
            return Ok(());
        }
        if minor < 23 {
            return Err(libc::EPROTO);
        }
        let wanted = ASYNC_READ
            | BIG_WRITES
            | DO_READDIRPLUS
            | READDIRPLUS_AUTO
            | ASYNC_DIO
            | NO_OPEN_SUPPORT
            | PARALLEL_DIROPS
            | MAX_PAGES
            | CACHE_SYMLINKS;
        let flags = wanted & offered;
        let max_write = if flags & MAX_PAGES != 0 { MAX_WRITE as u32 } else { 128 * 1024 };
        put32(out, &[7, minor.min(31), readahead.max(128 * 1024), flags]);
        // max_background and congestion_threshold share one word.
        out.extend_from_slice(&64u16.to_ne_bytes());
        out.extend_from_slice(&48u16.to_ne_bytes());
        put32(out, &[max_write, 1]);
        out.extend_from_slice(&((MAX_WRITE / 4096) as u16).to_ne_bytes());
        out.resize(OUT_HEADER + 64, 0);
        Ok(())
    }

    fn forget(&self, opcode: u32, node: u64, args: &mut Args) -> Result<(), Errno> {
        let Some(volume) = self.volume.get() else { return Ok(()) };
        match opcode {
            op::FORGET => volume.forget(node, args.u64()?),
            op::BATCH_FORGET => {
                let count = args.u32()?;
                args.u32()?;
                for _ in 0..count {
                    let (node, count) = (args.u64()?, args.u64()?);
                    volume.forget(node, count);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn dispatch(
        &self,
        volume: &Volume,
        opcode: u32,
        node: u64,
        (uid, gid): (u32, u32),
        args: &mut Args,
        out: &mut Vec<u8>,
    ) -> Result<(), Errno> {
        match opcode {
            op::LOOKUP => match volume.lookup(node, args.name()?) {
                Ok((ino, inode)) => put_entry(out, ino, &inode),
                // Node zero lets the kernel remember that the name does not exist.
                Err(ENOENT) => {
                    put64(out, &[0, 0, FOREVER, 0]);
                    out.resize(OUT_HEADER + 128, 0);
                }
                Err(e) => return Err(e),
            },
            op::GETATTR => put_attr_reply(out, node, &*volume.get(node)?),
            op::SETATTR => {
                let change = Self::parse_change(args)?;
                put_attr_reply(out, node, &*volume.set_attributes(node, &change)?);
            }
            op::READLINK => match &volume.get(node)?.body {
                Body::Link(target) => out.extend_from_slice(target),
                _ => return Err(EINVAL),
            },
            op::SYMLINK => {
                let (name, target) = (args.name()?, args.name()?);
                let (ino, inode) = volume.create(node, name, S_IFLNK | 0o777, uid, gid, 0, target)?;
                put_entry(out, ino, &inode);
            }
            op::MKNOD => {
                let (mode, rdev) = (args.u32()?, args.u32()?);
                args.take(8)?;
                let (ino, inode) = volume.create(node, args.name()?, mode, uid, gid, rdev, b"")?;
                put_entry(out, ino, &inode);
            }
            op::MKDIR => {
                let mode = args.u32()?;
                args.take(4)?;
                let (ino, inode) = volume.create(node, args.name()?, S_IFDIR | mode & 0o7777, uid, gid, 0, b"")?;
                put_entry(out, ino, &inode);
            }
            op::CREATE => {
                args.take(4)?;
                let mode = args.u32()?;
                args.take(8)?;
                let (ino, inode) = volume.create(node, args.name()?, S_IFREG | mode & 0o7777, uid, gid, 0, b"")?;
                put_entry(out, ino, &inode);
                put64(out, &[0, 0]);
            }
            op::UNLINK => volume.remove(node, args.name()?, false)?,
            op::RMDIR => volume.remove(node, args.name()?, true)?,
            op::RENAME | op::RENAME2 => {
                let target = args.u64()?;
                let flags = if opcode == op::RENAME2 { args.u64()? as u32 } else { 0 };
                let (from, to) = (args.name()?, args.name()?);
                volume.rename(node, from, target, to, flags)?;
            }
            op::LINK => {
                let (ino, inode) = volume.link(args.u64()?, node, args.name()?)?;
                put_entry(out, ino, &inode);
            }
            op::READ => {
                args.u64()?;
                let (offset, size) = (args.u64()?, args.u32()?);
                volume.read(node, offset, size as usize, out)?;
            }
            op::WRITE => {
                args.u64()?;
                let (offset, size) = (args.u64()?, args.u32()?);
                args.take(20)?;
                volume.write(node, offset, args.take(size as usize)?)?;
                put32(out, &[size, 0]);
            }
            op::FSYNC | op::FSYNCDIR | op::SYNCFS => volume.flush()?,
            op::FALLOCATE => {
                args.u64()?;
                let (offset, len, mode) = (args.u64()?, args.u64()?, args.u32()?);
                volume.allocate(node, offset, len, mode)?;
            }
            op::STATFS => {
                // Capacity is a property of the database. Report ample space.
                let blocks = 1 << 30;
                put64(out, &[blocks, blocks, blocks, 1 << 32, 1 << 32]);
                put32(out, &[4096, 255, 4096, 0, 0, 0, 0, 0, 0, 0]);
            }
            op::OPENDIR => {
                let handle = self.next_handle.fetch_add(1, Ordering::Relaxed) + 1;
                self.directories.lock().unwrap().insert(handle, None);
                put64(out, &[handle, 0]);
            }
            op::READDIR | op::READDIRPLUS => {
                let (handle, offset, size) = (args.u64()?, args.u64()?, args.u32()?);
                self.read_directory(volume, node, handle, offset, size as usize, opcode == op::READDIRPLUS, out)?;
            }
            op::RELEASEDIR => {
                self.directories.lock().unwrap().remove(&args.u64()?);
            }
            op::RELEASE => {}
            op::TMPFILE => return Err(EOPNOTSUPP),
            _ => return Err(ENOSYS),
        }
        Ok(())
    }

    fn parse_change(args: &mut Args) -> Result<Change, Errno> {
        const MODE: u32 = 1;
        const UID: u32 = 2;
        const GID: u32 = 4;
        const SIZE: u32 = 8;
        const MTIME: u32 = 32;
        const MTIME_NOW: u32 = 256;
        let valid = args.u32()?;
        args.take(12)?;
        let size = args.u64()?;
        args.take(16)?;
        let mtime = args.u64()? as i64;
        args.take(12)?;
        let mtime_ns = args.u32()?;
        args.take(4)?;
        let mode = args.u32()?;
        args.take(4)?;
        let (uid, gid) = (args.u32()?, args.u32()?);
        let given = |flag: u32| valid & flag != 0;
        Ok(Change {
            mode: given(MODE).then_some(mode),
            uid: given(UID).then_some(uid),
            gid: given(GID).then_some(gid),
            size: given(SIZE).then_some(size),
            mtime: if given(MTIME_NOW) {
                Some(now())
            } else {
                given(MTIME).then(|| mtime.saturating_mul(1_000_000_000).saturating_add(mtime_ns.into()))
            },
        })
    }

    /// Entries come from a listing taken when reading starts, so changes made while a
    /// directory is read neither skip nor repeat unrelated names.
    #[allow(clippy::too_many_arguments)]
    fn read_directory(
        &self,
        volume: &Volume,
        node: u64,
        handle: u64,
        offset: u64,
        size: usize,
        plus: bool,
        out: &mut Vec<u8>,
    ) -> Result<(), Errno> {
        let known = match offset {
            0 => None,
            _ => self.directories.lock().unwrap().get(&handle).cloned().flatten(),
        };
        let listing = match known {
            Some(listing) => listing,
            None => {
                let listing = Arc::new(volume.list(node)?);
                self.directories.lock().unwrap().insert(handle, Some(listing.clone()));
                listing
            }
        };
        let end = OUT_HEADER + size;
        let mut position = offset;
        loop {
            let (name, ino, mode): (&[u8], u64, u32) = match position {
                0 => (b".", node, S_IFDIR),
                1 => (b"..", node, S_IFDIR),
                n => match listing.get(n as usize - 2) {
                    Some((name, ino, inode)) => (name, *ino, inode.mode),
                    None => return Ok(()),
                },
            };
            let record = (24 + name.len()).next_multiple_of(8);
            if out.len() + record + if plus { 128 } else { 0 } > end {
                return Ok(());
            }
            position += 1;
            if plus {
                if position <= 2 {
                    out.resize(out.len() + 128, 0);
                } else {
                    match volume.reference(node, name, ino) {
                        Some(inode) => put_entry(out, ino, &inode),
                        None => continue,
                    }
                }
            }
            put64(out, &[ino, position]);
            put32(out, &[name.len() as u32, (mode & S_IFMT) >> 12]);
            out.extend_from_slice(name);
            out.resize(out.len().next_multiple_of(8), 0);
        }
    }
}

/// Build a request, as the kernel would. Used by tests and tools that have no kernel mount.
pub fn request(opcode: u32, unique: u64, node: u64, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(IN_HEADER + body.len());
    put32(&mut out, &[(IN_HEADER + body.len()) as u32, opcode]);
    put64(&mut out, &[unique, node]);
    put32(&mut out, &[501, 20, 1, 0]);
    out.extend_from_slice(body);
    out
}
