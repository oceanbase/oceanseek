//! Translates FUSE requests into operations on a branch.

use crate::branch::{now, Branch};
use crate::tree::{Kind, Name, Node, ROOT};
use fuser::*;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The daemon is the only writer of a mounted branch and every change passes through
/// this kernel, so what the kernel caches never goes stale.
const TTL: Duration = Duration::from_secs(86400);
const GEN: Generation = Generation(0);

type Listing = Arc<Vec<(Name, u64, Arc<Node>)>>;

pub struct Fs {
    pub branch: Arc<Branch>,
    /// Set once the kernel has ended the session, whoever unmounted it.
    pub ended: Arc<AtomicBool>,
    pub dirs: Mutex<HashMap<u64, Listing>>,
    pub next_fh: AtomicU64,
}

fn time(ns: i64) -> SystemTime {
    match ns >= 0 {
        true => UNIX_EPOCH + Duration::from_nanos(ns as u64),
        false => UNIX_EPOCH - Duration::from_nanos(ns.unsigned_abs()),
    }
}

fn nanos(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i64,
        Err(e) => -(e.duration().as_nanos() as i64),
    }
}

fn file_type(k: Kind) -> FileType {
    match k {
        Kind::File => FileType::RegularFile,
        Kind::Dir => FileType::Directory,
        Kind::Symlink => FileType::Symlink,
        Kind::Fifo => FileType::NamedPipe,
        Kind::Socket => FileType::Socket,
        Kind::Char => FileType::CharDevice,
        Kind::Block => FileType::BlockDevice,
    }
}

fn attr(ino: u64, n: &Node) -> FileAttr {
    FileAttr {
        ino: INodeNo(ino),
        size: n.size,
        blocks: n.size.div_ceil(512),
        atime: time(n.atime),
        mtime: time(n.mtime),
        ctime: time(n.ctime),
        crtime: time(n.ctime),
        kind: file_type(n.kind),
        perm: n.mode,
        nlink: n.nlink,
        uid: n.uid,
        gid: n.gid,
        rdev: n.rdev,
        blksize: 128 << 10,
        flags: 0,
    }
}

fn err(e: i32) -> Errno {
    Errno::from_i32(e)
}

fn new_node(kind: Kind, mode: Mode, o: Owner) -> Node {
    Node::new(kind, mode.bits(), o.uid, o.gid, now())
}

impl Fs {
    fn entry(&self, r: Result<(u64, Arc<Node>), i32>, reply: ReplyEntry) {
        match r {
            Ok((ino, n)) => reply.entry(&TTL, &attr(ino, &n), GEN),
            Err(e) => reply.error(err(e)),
        }
    }

    fn empty(&self, r: Result<(), i32>, reply: ReplyEmpty) {
        match r {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(err(e)),
        }
    }

    fn sync(&self, reply: ReplyEmpty) {
        self.empty(self.branch.flush().map_err(|_| libc::EIO), reply)
    }

    /// Entries as of the moment the directory was opened or rewound.
    fn listing(&self, ino: u64, fh: u64, offset: u64) -> Result<Listing, i32> {
        if offset > 0 {
            if let Some(l) = self.dirs.lock().unwrap().get(&fh) {
                return Ok(l.clone());
            }
        }
        let dir = self.branch.node(ino)?;
        let parent = if ino == ROOT { ROOT } else { dir.parent };
        let up = self.branch.node(parent).unwrap_or_else(|_| dir.clone());
        let mut v: Vec<(Name, u64, Arc<Node>)> =
            vec![(Arc::from(&b"."[..]), ino, dir), (Arc::from(&b".."[..]), parent, up)];
        v.extend(self.branch.entries(ino)?);
        let l = Arc::new(v);
        self.dirs.lock().unwrap().insert(fh, l.clone());
        Ok(l)
    }
}

impl Filesystem for Fs {
    fn init(&mut self, _req: &Request, c: &mut KernelConfig) -> std::io::Result<()> {
        // Best effort: each of these only saves round trips.
        for cap in [
            InitFlags::FUSE_ASYNC_READ,
            InitFlags::FUSE_BIG_WRITES,
            InitFlags::FUSE_PARALLEL_DIROPS,
            InitFlags::FUSE_DO_READDIRPLUS,
            InitFlags::FUSE_READDIRPLUS_AUTO,
        ] {
            let _ = c.add_capabilities(cap);
        }
        for want in [1 << 20, 128 << 10] {
            if c.set_max_write(want).is_ok() {
                break;
            }
        }
        if let Err(max) = c.set_max_readahead(1 << 20) {
            let _ = c.set_max_readahead(max);
        }
        Ok(())
    }

    fn destroy(&self) {
        self.ended.store(true, Relaxed);
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        self.entry(self.branch.lookup(parent.0, name.as_bytes()), reply)
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        match self.branch.node(ino.0) {
            Ok(n) => reply.attr(&TTL, &attr(ino.0, &n)),
            Err(e) => reply.error(err(e)),
        }
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        c: SetAttr,
        _fh: Option<FileHandle>,
        kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let when = |t: TimeOrNow| match t {
            TimeOrNow::SpecificTime(t) => nanos(t),
            TimeOrNow::Now => now(),
        };
        let r = self.branch.setattr(ino.0, c.size, |n| {
            if let Some(m) = c.mode {
                n.mode = m.bits() & 0o7777;
            }
            if kill_suid_gid {
                n.mode &= !0o4000;
                if n.mode & 0o010 != 0 {
                    n.mode &= !0o2000;
                }
            }
            n.uid = c.uid.unwrap_or(n.uid);
            n.gid = c.gid.unwrap_or(n.gid);
            n.atime = c.atime.map_or(n.atime, when);
            n.mtime = c.mtime.map_or(n.mtime, when);
        });
        match r {
            Ok(n) => reply.attr(&TTL, &attr(ino.0, &n)),
            Err(e) => reply.error(err(e)),
        }
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        match self.branch.node(ino.0) {
            Ok(n) if n.kind == Kind::Symlink => reply.data(&n.target),
            Ok(_) => reply.error(err(libc::EINVAL)),
            Err(e) => reply.error(err(e)),
        }
    }

    fn mknod(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        kind: FileType,
        mode: Mode,
        _umask: Mode,
        rdev: u32,
        owner: Owner,
        _ctx: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        let kind = match kind {
            FileType::NamedPipe => Kind::Fifo,
            FileType::CharDevice => Kind::Char,
            FileType::BlockDevice => Kind::Block,
            FileType::Socket => Kind::Socket,
            _ => Kind::File,
        };
        let mut n = new_node(kind, mode, owner);
        n.rdev = rdev;
        self.entry(self.branch.create(parent.0, name.as_bytes(), n), reply)
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        owner: Owner,
        _ctx: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        self.entry(self.branch.create(parent.0, name.as_bytes(), new_node(Kind::Dir, mode, owner)), reply)
    }

    fn symlink(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        target: &Path,
        owner: Owner,
        _ctx: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        let mut n = new_node(Kind::Symlink, Mode::from_bits_truncate(0o777), owner);
        n.target = Arc::from(target.as_os_str().as_bytes());
        n.size = n.target.len() as u64;
        self.entry(self.branch.create(parent.0, name.as_bytes(), n), reply)
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        self.empty(self.branch.remove(parent.0, name.as_bytes(), false), reply)
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        self.empty(self.branch.remove(parent.0, name.as_bytes(), true), reply)
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        _owner: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        let (nr, ex) = (RenameFlags::RENAME_NOREPLACE, RenameFlags::RENAME_EXCHANGE);
        if !(nr | ex).contains(flags) {
            return reply.error(err(libc::EINVAL));
        }
        let (nr, ex) = (flags.contains(nr), flags.contains(ex));
        self.empty(self.branch.rename(parent.0, name.as_bytes(), newparent.0, newname.as_bytes(), nr, ex), reply)
    }

    fn link(&self, _req: &Request, ino: INodeNo, newparent: INodeNo, newname: &OsStr, reply: ReplyEntry) {
        self.entry(self.branch.link(ino.0, newparent.0, newname.as_bytes()).map(|n| (ino.0, n)), reply)
    }

    fn open(&self, _req: &Request, ino: INodeNo, _flags: OpenFlags, _kill: bool, reply: ReplyOpen) {
        self.branch.open(ino.0);
        reply.opened(FileHandle(0), FopenFlags::FOPEN_KEEP_CACHE);
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        _flags: OpenFlags,
        _kill: bool,
        owner: Owner,
        _ctx: &[SecurityContext<'_>],
        reply: ReplyCreate,
    ) {
        match self.branch.create(parent.0, name.as_bytes(), new_node(Kind::File, mode, owner)) {
            Ok((ino, n)) => {
                self.branch.open(ino);
                reply.created(&TTL, &attr(ino, &n), GEN, FileHandle(0), FopenFlags::FOPEN_KEEP_CACHE)
            }
            Err(e) => reply.error(err(e)),
        }
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock: Option<LockOwner>,
        reply: ReplyData,
    ) {
        match self.branch.read(ino.0, offset, size as usize) {
            Ok(d) => reply.data(&d),
            Err(e) => reply.error(err(e)),
        }
    }

    fn write(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        data: &[u8],
        _wf: WriteFlags,
        _flags: OpenFlags,
        _lock: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        match self.branch.write(ino.0, offset, data) {
            Ok(()) => reply.written(data.len() as u32),
            Err(e) => reply.error(err(e)),
        }
    }

    fn release(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        _flags: OpenFlags,
        _lock: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        self.branch.release(ino.0);
        reply.ok();
    }

    fn fsync(&self, _req: &Request, _ino: INodeNo, _fh: FileHandle, _data: bool, reply: ReplyEmpty) {
        self.sync(reply)
    }

    fn fsyncdir(&self, _req: &Request, _ino: INodeNo, _fh: FileHandle, _data: bool, reply: ReplyEmpty) {
        self.sync(reply)
    }

    fn syncfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyEmpty) {
        self.sync(reply)
    }

    fn opendir(&self, _req: &Request, _ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        reply.opened(FileHandle(self.next_fh.fetch_add(1, Relaxed)), FopenFlags::empty());
    }

    fn readdir(&self, _req: &Request, ino: INodeNo, fh: FileHandle, offset: u64, mut reply: ReplyDirectory) {
        let l = match self.listing(ino.0, fh.0, offset) {
            Ok(l) => l,
            Err(e) => return reply.error(err(e)),
        };
        for (i, (name, ino, n)) in l.iter().enumerate().skip(offset as usize) {
            if reply.add(INodeNo(*ino), i as u64 + 1, file_type(n.kind), OsStr::from_bytes(name)) {
                break;
            }
        }
        reply.ok()
    }

    fn readdirplus(&self, _req: &Request, ino: INodeNo, fh: FileHandle, offset: u64, mut reply: ReplyDirectoryPlus) {
        let l = match self.listing(ino.0, fh.0, offset) {
            Ok(l) => l,
            Err(e) => return reply.error(err(e)),
        };
        for (i, (name, ino, _)) in l.iter().enumerate().skip(offset as usize) {
            // The listing may be older than the attributes: send the current ones, or none
            // if the entry has been removed since.
            let Ok(n) = self.branch.node(*ino) else { continue };
            if reply.add(i as u64 + 1, OsStr::from_bytes(name), &TTL, &attr(*ino, &n), GEN) {
                break;
            }
        }
        reply.ok()
    }

    fn releasedir(&self, _req: &Request, _ino: INodeNo, fh: FileHandle, _flags: OpenFlags, reply: ReplyEmpty) {
        self.dirs.lock().unwrap().remove(&fh.0);
        reply.ok();
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let (blocks, files) = (1 << 30, 1 << 32);
        reply.statfs(blocks, blocks, blocks, files, files - self.branch.count(), 4096, 255, 4096);
    }

    fn fallocate(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        length: u64,
        mode: FallocateFlags,
        reply: ReplyEmpty,
    ) {
        if !mode.is_empty() {
            return reply.error(err(libc::EOPNOTSUPP));
        }
        let end = offset.saturating_add(length);
        let r = self.branch.node(ino.0).and_then(|n| match n.size < end {
            true => self.branch.setattr(ino.0, Some(end), |_| {}).map(|_| ()),
            false => Ok(()),
        });
        self.empty(r, reply)
    }
}
