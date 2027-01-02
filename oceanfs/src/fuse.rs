//! Linux adapter. Changes commit synchronously and invalidate speculative
//! reads before replying. Isolated writers must be able to revoke old handles.
mod mount;
mod scan;
use crate::{VolumeSession, fs, session::Probe};
use crate::{
    namespace::{Change, DIRECTORY, Directory, REGULAR, SYMLINK, Siblings},
    object::{Attributes, Edit, Metadata, Mtime, SMALL_FILE},
};
use fuser::{
    BsdFileFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, InitFlags, KernelConfig, LockOwner, OpenAccMode, OpenFlags, RenameFlags, ReplyAttr,
    ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen,
    ReplyWrite, Request, TimeOrNow, WriteFlags,
};
pub use mount::{MountPoint, MountedWorkspace, WORKERS};
use nix::unistd::{getegid, geteuid};
use std::{
    collections::HashMap,
    ffi::OsStr,
    io,
    os::unix::ffi::OsStrExt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
impl From<fs::Failure> for Errno {
    fn from(error: fs::Failure) -> Self {
        Self::from_i32(error.0 as i32)
    }
}

const TTL: Duration = Duration::from_secs(60);
const GENERATION: Generation = Generation(0);

fn directory_flags(offered: InitFlags) -> InitFlags {
    let plus = InitFlags::FUSE_DO_READDIRPLUS;
    if offered.contains(plus) {
        offered & (plus | InitFlags::FUSE_READDIRPLUS_AUTO)
    } else {
        InitFlags::empty()
    }
}

fn time(ns: i64) -> SystemTime {
    let delta = Duration::from_nanos(ns.unsigned_abs());
    if ns < 0 {
        UNIX_EPOCH - delta
    } else {
        UNIX_EPOCH + delta
    }
}

struct MountAttrs {
    ttl: Duration,
    uid: u32,
    gid: u32,
}

impl MountAttrs {
    fn attr(&self, id: u64, meta: &Attributes) -> FileAttr {
        let kind = match meta.mode & 0o170000 {
            0o040000 => FileType::Directory,
            0o120000 => FileType::Symlink,
            _ => FileType::RegularFile,
        };
        FileAttr {
            ino: INodeNo(id),
            size: meta.size,
            blocks: meta.size.div_ceil(512),
            atime: time(meta.mtime_ns),
            mtime: time(meta.mtime_ns),
            ctime: time(meta.ctime_ns),
            crtime: UNIX_EPOCH,
            kind,
            perm: meta.mode & 0o7777,
            // A link count of one disables find's leaf optimization for directories.
            nlink: 1,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }
}

struct OpenDir {
    epoch: u64,
    cursor: Directory,
    dots: Option<[Metadata; 2]>,
}

/// Parallel walkers open a directory, probe hidden names, then enumerate it.
/// Only the newest handle needs to advertise its unread cursor to LOOKUP.
#[derive(Default)]
struct Directories {
    handles: HashMap<u64, Arc<Mutex<OpenDir>>>,
    pending: HashMap<u64, u64>,
}

impl Directories {
    fn pending(&self, ino: u64) -> Option<Arc<Mutex<OpenDir>>> {
        self.handles.get(self.pending.get(&ino)?).cloned()
    }

    fn unpublish(&mut self, ino: u64, fh: u64) {
        if self.pending.get(&ino) == Some(&fh) {
            self.pending.remove(&ino);
        }
    }
}

enum Page {
    Plain(ReplyDirectory),
    Plus(ReplyDirectoryPlus),
}

impl Page {
    fn add(
        &mut self,
        name: &[u8],
        offset: u64,
        id: u64,
        kind: FileType,
        attr: Option<&Attributes>,
        owner: &MountAttrs,
    ) -> Result<bool, Errno> {
        let name = OsStr::from_bytes(name);
        Ok(match self {
            Self::Plain(reply) => reply.add(INodeNo(id), offset, kind, name),
            Self::Plus(reply) => {
                let attr = owner.attr(id, attr.ok_or(Errno::EIO)?);
                reply.add(INodeNo(id), offset, name, &owner.ttl, &attr, GENERATION)
            }
        })
    }

    fn finish(self, result: Result<(), Errno>) {
        match (self, result) {
            (Self::Plain(reply), Ok(())) => reply.ok(),
            (Self::Plus(reply), Ok(())) => reply.ok(),
            (Self::Plain(reply), Err(e)) => reply.error(e),
            (Self::Plus(reply), Err(e)) => reply.error(e),
        }
    }
}

/// One small window per mount for Git-style ordered lstat walks.
/// Transfer each hit to the kernel dentry cache, then forget it here.
#[derive(Default)]
struct LookupWindow {
    epoch: u64,
    parent: u64,
    previous: Vec<u8>,
    siblings: Siblings,
}

pub struct OceanFs {
    session: Arc<VolumeSession>,
    kernel_open: bool,
    owner: MountAttrs,
    lookups: Mutex<LookupWindow>,
    scan: scan::Scan,
    next_handle: AtomicU64,
    dirs: Mutex<Directories>,
}

impl OceanFs {
    pub fn new(session: VolumeSession) -> Self {
        // FUSE abort stops kernel requests, but an old descriptor could
        // otherwise still read resident pages or return cached attributes.
        let ttl = if session.connection().is_some() {
            Duration::ZERO
        } else {
            TTL
        };
        Self {
            session: Arc::new(session),
            kernel_open: false,
            owner: MountAttrs {
                ttl,
                uid: geteuid().as_raw(),
                gid: getegid().as_raw(),
            },
            lookups: Mutex::default(),
            scan: scan::Scan::default(),
            next_handle: AtomicU64::new(1),
            dirs: Mutex::default(),
        }
    }

    fn file_flags(&self) -> FopenFlags {
        if self.session.connection().is_some() {
            FopenFlags::FOPEN_DIRECT_IO
        } else {
            FopenFlags::FOPEN_KEEP_CACHE
        }
    }

    fn lookup_preview(
        &self,
        epoch: u64,
        parent: u64,
        name: &[u8],
    ) -> Result<Option<Metadata>, Errno> {
        let Some(handle) = self.dirs.lock().unwrap().pending(parent) else {
            return Ok(None);
        };
        // A concurrent reader already owns this cursor. Use a normal probe
        // instead of waiting for its SQL or disturbing its resume position.
        let Ok(mut dir) = handle.try_lock() else {
            return Ok(None);
        };
        if dir.epoch != epoch {
            return Ok(None);
        }
        if dir.cursor.is_fresh() {
            self.session.preview(&mut dir.cursor)?;
        }
        let Some(rows) = dir.cursor.covering_prefix(name) else {
            return Ok(None);
        };
        let row = rows
            .iter()
            .find(|row| row.name == name)
            .ok_or(Errno::ENOENT)?;
        Ok(Some(Metadata {
            id: row.file_id,
            attr: row.attributes.ok_or(Errno::EIO)?,
        }))
    }

    fn resolve(&self, parent: u64, name: &[u8]) -> Result<Metadata, Errno> {
        self.session.check()?;
        let epoch = self.session.epoch();
        if self.scan.missing(epoch, parent, name) {
            return Err(Errno::ENOENT);
        }
        let hidden = name.starts_with(b".");
        if hidden && let Some(node) = self.lookup_preview(epoch, parent, name)? {
            return Ok(node);
        }
        // Index-driven walks can probe a hidden attributes file between
        // stat and read. The ordered range then includes the pending files.
        let prefetch = {
            let mut window = self.lookups.lock().unwrap();
            if window.epoch == epoch && window.parent == parent {
                if let Some(hit) = window.siblings.remove(name) {
                    return Ok(hit);
                }
                window.previous.as_slice() < name || (hidden && !window.previous.starts_with(b"."))
            } else {
                false
            }
        };
        let mut siblings = match self.session.probe(parent, name, prefetch)? {
            Probe::Hit(node) => return Ok(node),
            Probe::Rows(rows) => rows,
        };
        // An increasing pair of random stats is not a content scan.
        if hidden && prefetch {
            self.scan.siblings(epoch, &siblings);
        }
        let node = siblings.remove(name);
        if node.is_none() {
            if let Some((next, _)) = siblings.first_key_value() {
                self.scan.gap(epoch, parent, name, next);
            }
            if !prefetch || siblings.is_empty() {
                return Err(Errno::ENOENT);
            }
        }
        // Shared writers already retain the batch under the session lock.
        if self.session.connection().is_some() {
            siblings.clear();
        }
        *self.lookups.lock().unwrap() = LookupWindow {
            epoch,
            parent,
            previous: name.to_vec(),
            siblings,
        };
        node.ok_or(Errno::ENOENT)
    }

    fn new_entry(
        &self,
        parent: INodeNo,
        name: &OsStr,
        mode: u16,
        target: Option<&[u8]>,
        reply: ReplyEntry,
    ) {
        match self
            .session
            .insert((parent.0, name.as_bytes()), mode, target)
        {
            Ok(node) => {
                self.session.pin([node.id]);
                reply.entry(
                    &self.owner.ttl,
                    &self.owner.attr(node.id, &node.attr),
                    GENERATION,
                );
            }
            Err(e) => reply.error(e.into()),
        }
    }

    fn reply_attr(&self, node: fs::Result<Metadata>, reply: ReplyAttr) {
        match node {
            Ok(node) => {
                let mut attr = self.owner.attr(node.id, &node.attr);
                if self.session.detached(node.id) {
                    attr.nlink = 0;
                }
                reply.attr(&self.owner.ttl, &attr);
            }
            Err(error) => reply.error(error.into()),
        }
    }

    fn reply_data(result: fs::Result<bytes::Bytes>, reply: ReplyData) {
        match result {
            Ok(bytes) => reply.data(&bytes),
            Err(e) => reply.error(e.into()),
        }
    }

    fn directory(&self, ino: INodeNo, fh: FileHandle, offset: u64, mut page: Page) {
        let result = self.fill(ino, fh, offset, &mut page);
        page.finish(result);
    }

    fn fill(
        &self,
        ino: INodeNo,
        fh: FileHandle,
        mut offset: u64,
        page: &mut Page,
    ) -> Result<(), Errno> {
        // Never hold the handle table lock across I/O.
        let handle = {
            let mut dirs = self.dirs.lock().unwrap();
            dirs.unpublish(ino.0, fh.0);
            dirs.handles.get(&fh.0).cloned().ok_or(Errno::EBADF)?
        };
        let mut dir = handle.lock().map_err(|_| Errno::EIO)?;
        self.session.check()?;
        let epoch = self.session.epoch();
        if dir.epoch != epoch {
            dir.cursor.invalidate(offset.saturating_sub(2));
            dir.dots = None;
            dir.epoch = epoch;
        }
        if offset < 2 {
            if dir.dots.is_none() {
                dir.dots = Some(self.session.dots(ino.0)?);
            }
            for dot in dir.dots.iter().flatten().skip(offset as usize) {
                let name: &[u8] = if offset == 0 { b"." } else { b".." };
                if page.add(
                    name,
                    offset + 1,
                    dot.id,
                    FileType::Directory,
                    Some(&dot.attr),
                    &self.owner,
                )? {
                    return Ok(());
                }
                offset += 1;
            }
        }
        let plus = matches!(page, Page::Plus(_));
        let parent = dir.dots.map(|dots| dots[0]);
        let cursor = &mut dir.cursor;
        let rows = match cursor.cached(offset - 2, plus) {
            Some(rows) => rows,
            None => self.session.page(cursor, offset - 2, plus)?,
        };
        let start = offset;
        for row in rows {
            let kind = match row.kind {
                REGULAR => FileType::RegularFile,
                DIRECTORY => FileType::Directory,
                SYMLINK => FileType::Symlink,
                _ => return Err(Errno::EIO),
            };
            if page.add(
                &row.name,
                offset + 1,
                row.file_id,
                kind,
                row.attributes.as_ref(),
                &self.owner,
            )? {
                break;
            }
            offset += 1;
        }
        if offset > start {
            let sent = &rows[..(offset - start) as usize];
            // Only positive PLUS entries that fit count, excluding dot entries.
            if plus {
                self.session.pin(sent.iter().map(|row| row.file_id));
            }
            self.scan.observe(epoch, ino.0, parent, start - 2, sent);
        }
        Ok(())
    }
}

fn finish(reply: ReplyEmpty, result: fs::Result<()>) {
    match result {
        Ok(()) => reply.ok(),
        Err(error) => reply.error(error.into()),
    }
}

impl Filesystem for OceanFs {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> io::Result<()> {
        self.kernel_open = self.session.read_only()
            && config
                .capabilities()
                .contains(InitFlags::FUSE_NO_OPEN_SUPPORT);
        let mut flags = directory_flags(config.capabilities());
        if self.session.connection().is_none() {
            flags |= config.capabilities() & InitFlags::FUSE_CACHE_SYMLINKS;
        }
        config
            .add_capabilities(flags)
            .map_err(|flags| io::Error::other(format!("unsupported FUSE flags: {flags:?}")))
    }

    fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        match self.resolve(parent.0, name.as_bytes()) {
            Ok(node) => {
                self.session.pin([node.id]);
                reply.entry(
                    &self.owner.ttl,
                    &self.owner.attr(node.id, &node.attr),
                    GENERATION,
                );
            }
            // Linux accepts nodeid zero as a negative dentry with a TTL. Only
            // cache genuine misses, never a connection or storage failure.
            Err(Errno::ENOENT) => {
                let missing = Attributes {
                    mode: 0,
                    size: 0,
                    mtime_ns: 0,
                    ctime_ns: 0,
                };
                reply.entry(&self.owner.ttl, &self.owner.attr(0, &missing), GENERATION);
            }
            Err(e) => reply.error(e),
        }
    }

    fn forget(&self, _: &Request, ino: INodeNo, nlookup: u64) {
        // FORGET has no reply. A failed cleanup leaves a durable marker.
        let _ = self.session.unpin(ino.0, nlookup);
    }

    fn getattr(&self, _: &Request, ino: INodeNo, _: Option<FileHandle>, reply: ReplyAttr) {
        self.reply_attr(self.session.stat(ino.0), reply);
    }

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        if let Err(error) = self.session.check() {
            return reply.error(error.into());
        }
        if self.session.read_only() && flags.acc_mode() != OpenAccMode::O_RDONLY {
            return reply.error(Errno::EROFS);
        }
        // On a read-only mount no file handle state is needed. Linux treats
        // ENOSYS as success and skips subsequent OPEN and RELEASE requests.
        // Writable mounts must still pin files across unlink and replacement.
        if self.kernel_open {
            return reply.error(Errno::ENOSYS);
        }
        self.session.pin([ino.0]);
        // With explicit OPEN, skip FLUSH on read-only descriptors.
        let mut cache = self.file_flags();
        if flags.acc_mode() == OpenAccMode::O_RDONLY {
            cache |= FopenFlags::FOPEN_NOFLUSH;
        }
        reply.opened(FileHandle(ino.0), cache);
    }

    fn create(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _: u32,
        _: i32,
        reply: ReplyCreate,
    ) {
        match self.session.insert(
            (parent.0, name.as_bytes()),
            0o100000 | mode as u16 & 0o7777,
            None,
        ) {
            Ok(node) => {
                // CREATE returns both an entry and an open handle.
                self.session.pin([node.id, node.id]);
                reply.created(
                    &self.owner.ttl,
                    &self.owner.attr(node.id, &node.attr),
                    GENERATION,
                    FileHandle(node.id),
                    self.file_flags(),
                );
            }
            Err(e) => reply.error(e.into()),
        }
    }

    fn mkdir(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _: u32,
        reply: ReplyEntry,
    ) {
        self.new_entry(parent, name, 0o040000 | mode as u16 & 0o7777, None, reply);
    }

    fn mknod(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _: u32,
        _: u32,
        reply: ReplyEntry,
    ) {
        if mode & 0o170000 != 0o100000 {
            return reply.error(Errno::ENOTSUP);
        }
        self.new_entry(parent, name, mode as u16, None, reply);
    }

    fn symlink(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        target: &std::path::Path,
        reply: ReplyEntry,
    ) {
        self.new_entry(
            parent,
            name,
            0o120777,
            Some(target.as_os_str().as_bytes()),
            reply,
        );
    }

    fn unlink(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        finish(
            reply,
            self.session.change_name(
                (parent.0, name.as_bytes()),
                Change::Remove { directory: false },
            ),
        );
    }

    fn rmdir(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        finish(
            reply,
            self.session.change_name(
                (parent.0, name.as_bytes()),
                Change::Remove { directory: true },
            ),
        );
    }

    fn rename(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        if !(flags - RenameFlags::RENAME_NOREPLACE).is_empty() {
            return reply.error(Errno::ENOTSUP);
        }
        let change = Change::Move {
            target: (newparent.0, newname.as_bytes()),
            exclusive: flags.contains(RenameFlags::RENAME_NOREPLACE),
        };
        finish(
            reply,
            self.session
                .change_name((parent.0, name.as_bytes()), change),
        );
    }

    fn setattr(
        &self,
        _: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        _: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _: Option<SystemTime>,
        _: Option<FileHandle>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        if uid.is_some_and(|v| v != self.owner.uid) || gid.is_some_and(|v| v != self.owner.gid) {
            return reply.error(Errno::EPERM);
        }
        let mtime = mtime.map(|value| match value {
            TimeOrNow::Now => Mtime::Now,
            TimeOrNow::SpecificTime(t) => Mtime::SpecificTime(t),
        });
        self.reply_attr(
            self.session.edit(ino.0, Edit::Set { size, mode, mtime }),
            reply,
        );
    }

    fn write(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        offset: u64,
        data: &[u8],
        _: WriteFlags,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        // In write-through mode Linux resolves O_APPEND under the inode lock.
        // Honor the kernel offset so the page cache and the LOB agree.
        if data.is_empty() {
            return reply.written(0);
        }
        match self.session.edit(ino.0, Edit::Write { offset, data }) {
            Ok(_) => reply.written(data.len() as u32),
            Err(e) => reply.error(e.into()),
        }
    }

    // No userspace dirty buffers. Successful WRITE replies already imply COMMIT.
    fn flush(&self, _: &Request, _: INodeNo, _: FileHandle, _: LockOwner, reply: ReplyEmpty) {
        // Without OPEN there is no per-file FOPEN_NOFLUSH flag. Let Linux
        // suppress future FLUSH requests for this read-only connection.
        if self.kernel_open {
            reply.error(Errno::ENOSYS);
        } else {
            finish(reply, self.session.check());
        }
    }
    fn fsync(&self, _: &Request, _: INodeNo, _: FileHandle, _: bool, reply: ReplyEmpty) {
        finish(reply, self.session.sync());
    }
    fn fsyncdir(&self, _: &Request, _: INodeNo, _: FileHandle, _: bool, reply: ReplyEmpty) {
        finish(reply, self.session.sync());
    }

    fn release(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        _: OpenFlags,
        _: Option<LockOwner>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        finish(reply, self.session.unpin(ino.0, 1));
    }

    fn read(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        offset: u64,
        size: u32,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyData,
    ) {
        if let Err(error) = self.session.check() {
            return reply.error(error.into());
        }
        if offset == 0
            && size >= SMALL_FILE
            && let Some(result) = self.scan.read(self.session.epoch(), ino.0, |ids| {
                self.session.fetch_small(ids)
            })
        {
            return Self::reply_data(result, reply);
        }
        Self::reply_data(self.session.fetch(ino.0, offset, size), reply);
    }

    fn readlink(&self, _: &Request, ino: INodeNo, reply: ReplyData) {
        Self::reply_data(self.session.fetch(ino.0, 0, 4096), reply);
    }

    fn opendir(&self, _: &Request, ino: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        if let Err(error) = self.session.check() {
            return reply.error(error.into());
        }
        let id = self.next_handle.fetch_add(1, Ordering::Relaxed);
        self.session.pin([ino.0]);
        let epoch = self.session.epoch();
        let dir = OpenDir {
            epoch,
            cursor: Directory::new(ino.0),
            dots: self.scan.take_dots(epoch, ino.0),
        };
        {
            let mut dirs = self.dirs.lock().unwrap();
            dirs.handles.insert(id, Arc::new(Mutex::new(dir)));
            dirs.pending.insert(ino.0, id);
        }
        let flags = if self.session.connection().is_some() {
            FopenFlags::empty()
        } else {
            FopenFlags::FOPEN_CACHE_DIR | FopenFlags::FOPEN_KEEP_CACHE
        };
        reply.opened(FileHandle(id), flags);
    }

    fn readdir(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectory,
    ) {
        self.directory(ino, fh, offset, Page::Plain(reply));
    }

    fn readdirplus(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectoryPlus,
    ) {
        self.directory(ino, fh, offset, Page::Plus(reply));
    }

    fn releasedir(
        &self,
        _: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _: OpenFlags,
        reply: ReplyEmpty,
    ) {
        {
            let mut dirs = self.dirs.lock().unwrap();
            dirs.unpublish(ino.0, fh.0);
            dirs.handles.remove(&fh.0);
        }
        finish(reply, self.session.unpin(ino.0, 1));
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_requires_plus_and_writeback_is_never_requested() {
        let plus = InitFlags::FUSE_DO_READDIRPLUS;
        let auto = InitFlags::FUSE_READDIRPLUS_AUTO;
        assert!(directory_flags(auto).is_empty());
        assert_eq!(directory_flags(plus), plus);
        assert_eq!(directory_flags(InitFlags::all()), plus | auto);
    }
}
