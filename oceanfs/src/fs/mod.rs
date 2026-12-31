//! POSIX FUSE filesystem implementation backed by a `BranchStore`.
//!
//! Every mutating operation is written through synchronously to the branch
//! database before the FUSE reply is sent, so unmounting or crashing never
//! loses acknowledged data.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    consts::FOPEN_DIRECT_IO, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate,
    ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request,
    TimeOrNow,
};

use crate::db::{BranchStore, DirEntry, InodeAttr, ROOT_INO};
use crate::error::{OceanError, Result};

const TTL: Duration = Duration::from_secs(1);
const BLOCK_SIZE: u32 = 4096;

/// FUSE filesystem view over a single OceanFS branch.
pub struct OceanFs {
    store: BranchStore,
    branch: String,
}

impl OceanFs {
    /// Create a new filesystem facade for `branch` backed by `store`.
    pub fn new(store: BranchStore, branch: String) -> Self {
        Self { store, branch }
    }

    fn do_lookup(&self, parent: u64, name: &OsStr) -> Result<InodeAttr> {
        let bytes = name.as_bytes();
        if bytes == b"." {
            return self.store.get_inode(parent);
        }
        if bytes == b".." {
            let parent_ino = parent_of(&self.store, &self.branch, parent);
            return self.store.get_inode(parent_ino);
        }
        self.store.lookup(parent, bytes)
    }

    fn do_setattr(
        &self,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
    ) -> Result<InodeAttr> {
        let mode = match mode {
            Some(new_mode) => {
                if new_mode & (libc::S_IFMT as u32) != 0 {
                    Some(new_mode)
                } else {
                    let current = self.store.get_inode(ino)?;
                    Some((current.mode & (libc::S_IFMT as u32)) | (new_mode & 0o7777))
                }
            }
            None => None,
        };
        let atime_ns = atime.map(time_or_now_to_ns);
        let mtime_ns = mtime.map(time_or_now_to_ns);
        self.store
            .setattr(ino, mode, uid, gid, size, atime_ns, mtime_ns)
    }

    fn do_mknod(
        &self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
    ) -> Result<InodeAttr> {
        let type_bits = mode & (libc::S_IFMT as u32);
        let perm = (mode & 0o7777) & !umask;
        let bytes = name.as_bytes();
        if type_bits == libc::S_IFLNK as u32 {
            return Err(OceanError::InvalidArg(
                "mknod cannot create symbolic links".to_string(),
            ));
        }
        if type_bits == libc::S_IFDIR as u32 {
            return self.store.mkdir(
                parent,
                bytes,
                (libc::S_IFDIR as u32) | perm,
                req.uid(),
                req.gid(),
            );
        }
        if type_bits == 0 || type_bits == libc::S_IFREG as u32 {
            return self.store.create_file(
                parent,
                bytes,
                (libc::S_IFREG as u32) | perm,
                req.uid(),
                req.gid(),
            );
        }
        // Special files (FIFO/char/block/socket): preserve the mode type bits
        // so readdir/getattr report the right kind.
        self.store
            .create_file(parent, bytes, type_bits | perm, req.uid(), req.gid())
    }

    fn do_mkdir(
        &self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
    ) -> Result<InodeAttr> {
        let perm = (mode & 0o7777) & !umask;
        let attr = self.store.mkdir(
            parent,
            name.as_bytes(),
            (libc::S_IFDIR as u32) | perm,
            req.uid(),
            req.gid(),
        )?;
        cache_set_parent(&self.branch, attr.ino, parent);
        Ok(attr)
    }

    fn do_create(
        &self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
    ) -> Result<InodeAttr> {
        let perm = (mode & 0o7777) & !umask;
        self.store.create_file(
            parent,
            name.as_bytes(),
            (libc::S_IFREG as u32) | perm,
            req.uid(),
            req.gid(),
        )
    }

    fn do_rmdir(&self, parent: u64, name: &OsStr) -> Result<()> {
        let attr = self.store.lookup(parent, name.as_bytes()).ok();
        self.store.rmdir(parent, name.as_bytes())?;
        if let Some(attr) = attr {
            cache_remove(&self.branch, attr.ino);
        }
        Ok(())
    }

    fn do_rename(
        &self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
    ) -> Result<()> {
        let old = self.store.lookup(parent, name.as_bytes()).ok();
        let replaced = self.store.lookup(newparent, newname.as_bytes()).ok();
        self.store.rename(
            parent,
            name.as_bytes(),
            newparent,
            newname.as_bytes(),
            flags,
        )?;
        if let Some(old_attr) = old {
            if file_type_from_attr(&old_attr) == FileType::Directory {
                if let Some(replaced_attr) = replaced {
                    if replaced_attr.ino != old_attr.ino
                        && file_type_from_attr(&replaced_attr) == FileType::Directory
                    {
                        cache_remove(&self.branch, replaced_attr.ino);
                    }
                }
                cache_set_parent(&self.branch, old_attr.ino, newparent);
            }
        }
        Ok(())
    }

    fn do_link(&self, ino: u64, newparent: u64, newname: &OsStr) -> Result<InodeAttr> {
        let attr = self.store.get_inode(ino)?;
        if file_type_from_attr(&attr) == FileType::Directory {
            return Err(OceanError::InvalidArg(
                "hard links to directories are not allowed".to_string(),
            ));
        }
        self.store.link(ino, newparent, newname.as_bytes())
    }

    fn do_open(&self, ino: u64, flags: i32) -> Result<()> {
        let attr = self.store.get_inode(ino)?;
        if file_type_from_attr(&attr) == FileType::Directory {
            return Err(OceanError::IsDir(format!("inode {} is a directory", ino)));
        }
        if flags & libc::O_TRUNC != 0 {
            // Defensive: kernel normally sends a separate setattr(size=0)
            // before open() because atomic O_TRUNC is not negotiated.
            self.store
                .setattr(ino, None, None, None, Some(0), None, None)?;
        }
        Ok(())
    }

    fn do_opendir(&self, ino: u64) -> Result<()> {
        let attr = self.store.get_inode(ino)?;
        if file_type_from_attr(&attr) != FileType::Directory {
            return Err(OceanError::NotDir(format!(
                "inode {} is not a directory",
                ino
            )));
        }
        Ok(())
    }

    fn do_readdir(&self, ino: u64, offset: i64) -> Result<Vec<(u64, FileType, Vec<u8>)>> {
        let mut children = self.store.readdir(ino)?;
        children.retain(|entry| entry.name != b"." && entry.name != b"..");
        children.sort_by(|a, b| a.name.cmp(&b.name));

        let parent_ino = if ino == ROOT_INO {
            ROOT_INO
        } else {
            parent_of(&self.store, &self.branch, ino)
        };

        let mut entries: Vec<(u64, FileType, Vec<u8>)> =
            Vec::with_capacity(children.len().saturating_add(2));
        entries.push((ino, FileType::Directory, b".".to_vec()));
        entries.push((parent_ino, FileType::Directory, b"..".to_vec()));
        for child in children {
            let kind = if child.mode & (libc::S_IFMT as u32) != 0 {
                file_type_from_mode(child.mode)
            } else {
                self.store
                    .get_inode(child.ino)
                    .map(|attr| file_type_from_attr(&attr))
                    .unwrap_or(FileType::RegularFile)
            };
            if kind == FileType::Directory {
                cache_set_parent(&self.branch, child.ino, ino);
            }
            entries.push((child.ino, kind, child.name));
        }

        let start = if offset < 0 { 0usize } else { offset as usize };
        if start >= entries.len() {
            return Ok(Vec::new());
        }
        Ok(entries.into_iter().skip(start).collect())
    }
}

impl Filesystem for OceanFs {
    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        match self.do_lookup(parent, name) {
            Ok(attr) => reply.entry(&TTL, &to_file_attr(&attr), 0),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        match self.store.get_inode(ino) {
            Ok(attr) => reply.attr(&TTL, &to_file_attr(&attr)),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn setattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        match self.do_setattr(ino, mode, uid, gid, size, atime, mtime) {
            Ok(attr) => reply.attr(&TTL, &to_file_attr(&attr)),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        match self.store.get_inode(ino) {
            Ok(attr) => match attr.symlink_target {
                Some(target) => reply.data(&target),
                None => reply.error(libc::EINVAL),
            },
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn mknod(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _rdev: u32,
        reply: ReplyEntry,
    ) {
        match self.do_mknod(req, parent, name, mode, umask) {
            Ok(attr) => reply.entry(&TTL, &to_file_attr(&attr), 0),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        match self.do_mkdir(req, parent, name, mode, umask) {
            Ok(attr) => reply.entry(&TTL, &to_file_attr(&attr), 0),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match self.store.unlink(parent, name.as_bytes()) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match self.do_rmdir(parent, name) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        match self.store.symlink(
            parent,
            link_name.as_bytes(),
            target.as_os_str().as_bytes(),
            req.uid(),
            req.gid(),
        ) {
            Ok(attr) => reply.entry(&TTL, &to_file_attr(&attr), 0),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        match self.do_rename(parent, name, newparent, newname, flags) {
            Ok(()) => reply.ok(),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn link(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        newparent: u64,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        match self.do_link(ino, newparent, newname) {
            Ok(attr) => reply.entry(&TTL, &to_file_attr(&attr), 0),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        match self.do_open(ino, flags) {
            Ok(()) => reply.opened(0, FOPEN_DIRECT_IO),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        match self.store.read_range(ino, offset as u64, size) {
            Ok(data) => reply.data(&data),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        match self.store.write_at(ino, offset as u64, data) {
            Ok(written) => reply.written(written.min(u32::MAX as usize) as u32),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn flush(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        _fh: u64,
        _lock_owner: u64,
        reply: ReplyEmpty,
    ) {
        // All writes are already durable in the branch database.
        reply.ok();
    }

    fn fsync(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        _fh: u64,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        // All writes are already durable in the branch database.
        reply.ok();
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        _fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        reply.ok();
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        match self.do_opendir(ino) {
            Ok(()) => reply.opened(0, 0),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        let entries = match self.do_readdir(ino, offset) {
            Ok(entries) => entries,
            Err(err) => {
                reply.error(err.to_errno());
                return;
            }
        };
        let start = if offset < 0 { 0usize } else { offset as usize };
        for (index, (entry_ino, kind, name)) in entries.into_iter().enumerate() {
            let next_offset = (start + index + 1) as i64;
            if reply.add(entry_ino, next_offset, kind, OsStr::from_bytes(&name)) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        _fh: u64,
        _flags: i32,
        reply: ReplyEmpty,
    ) {
        reply.ok();
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match self.store.statfs_counts() {
            Ok((total_files, total_bytes)) => {
                let block_size = BLOCK_SIZE as u64;
                // OceanFS branches have no fixed quota: report the storage and
                // inodes currently occupied by the branch, with no free space.
                let blocks = total_bytes.div_ceil(block_size).max(1);
                let files = total_files.max(1);
                reply.statfs(
                    blocks, 0, 0, files, 0, BLOCK_SIZE, 255, BLOCK_SIZE,
                );
            }
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn access(&mut self, _req: &Request<'_>, ino: u64, _mask: i32, reply: ReplyEmpty) {
        match self.store.get_inode(ino) {
            Ok(_) => reply.ok(),
            Err(err) => reply.error(err.to_errno()),
        }
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        match self.do_create(req, parent, name, mode, umask) {
            Ok(attr) => reply.created(&TTL, &to_file_attr(&attr), 0, 0, FOPEN_DIRECT_IO),
            Err(err) => reply.error(err.to_errno()),
        }
    }
}

/// Serve `store` as a FUSE mount at `mountpoint`.
///
/// The ready pipe (when provided) receives `OK\n` immediately after the mount
/// is live, or `ERR:<message>\n` if mounting failed. The descriptor is always
/// closed before this function returns or blocks in `session.run()`.
pub fn serve_mount(
    store: BranchStore,
    branch: String,
    mountpoint: &Path,
    ready_fd: Option<i32>,
) -> Result<()> {
    clear_parent_cache();
    let fs = OceanFs::new(store, branch.clone());
    let options = [
        MountOption::FSName(format!("oceanfs:{}", branch)),
        MountOption::Subtype("oceanfs".to_string()),
        MountOption::DefaultPermissions,
    ];
    let mut session = match fuser::Session::new(fs, mountpoint, &options) {
        Ok(session) => session,
        Err(err) => {
            if let Some(fd) = ready_fd {
                write_ready_fd(fd, &format!("ERR:{}\n", err));
            }
            return Err(OceanError::Io(err));
        }
    };
    if let Some(fd) = ready_fd {
        write_ready_fd(fd, "OK\n");
    }
    session.run().map_err(OceanError::Io)?;
    Ok(())
}

/// Write `message` to `fd` (retrying short writes) and then close `fd`.
pub fn write_ready_fd(fd: i32, message: &str) {
    let bytes = message.as_bytes();
    let mut written = 0usize;
    while written < bytes.len() {
        let n = unsafe {
            libc::write(
                fd,
                bytes[written..].as_ptr() as *const libc::c_void,
                bytes.len() - written,
            )
        };
        if n > 0 {
            written += n as usize;
        } else if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break;
        } else {
            break;
        }
    }
    unsafe {
        libc::close(fd);
    }
}

// ---------------------------------------------------------------------------
// Attribute conversion helpers
// ---------------------------------------------------------------------------

fn file_type_from_mode(mode: u32) -> FileType {
    let kind = mode & (libc::S_IFMT as u32);
    if kind == libc::S_IFDIR as u32 {
        FileType::Directory
    } else if kind == libc::S_IFLNK as u32 {
        FileType::Symlink
    } else if kind == libc::S_IFIFO as u32 {
        FileType::NamedPipe
    } else if kind == libc::S_IFCHR as u32 {
        FileType::CharDevice
    } else if kind == libc::S_IFBLK as u32 {
        FileType::BlockDevice
    } else if kind == libc::S_IFSOCK as u32 {
        FileType::Socket
    } else {
        FileType::RegularFile
    }
}

fn file_type_from_attr(attr: &InodeAttr) -> FileType {
    if attr.mode & (libc::S_IFMT as u32) != 0 {
        file_type_from_mode(attr.mode)
    } else if attr.symlink_target.is_some() {
        FileType::Symlink
    } else {
        FileType::RegularFile
    }
}

fn to_file_attr(attr: &InodeAttr) -> FileAttr {
    let kind = file_type_from_attr(attr);
    let perm = (attr.mode & 0o7777) as u16;
    let blocks = attr.size.div_ceil(512);
    let ctime = ns_to_system_time(attr.ctime_ns);
    FileAttr {
        ino: attr.ino,
        size: attr.size,
        blocks,
        atime: ns_to_system_time(attr.atime_ns),
        mtime: ns_to_system_time(attr.mtime_ns),
        ctime,
        crtime: ctime,
        kind,
        perm,
        nlink: attr.nlink,
        uid: attr.uid,
        gid: attr.gid,
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

fn ns_to_system_time(ns: i64) -> SystemTime {
    if ns >= 0 {
        UNIX_EPOCH + Duration::from_nanos(ns as u64)
    } else {
        UNIX_EPOCH - Duration::from_nanos(ns.unsigned_abs())
    }
}

fn system_time_to_ns(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos().min(i64::MAX as u128) as i64,
        Err(err) => -(err.duration().as_nanos().min(i64::MAX as u128) as i64),
    }
}

fn time_or_now_to_ns(time: TimeOrNow) -> i64 {
    match time {
        TimeOrNow::SpecificTime(system_time) => system_time_to_ns(system_time),
        TimeOrNow::Now => now_ns(),
    }
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Parent inode cache (for readdir ".." and lookup "..")
// ---------------------------------------------------------------------------

fn parent_cache() -> &'static Mutex<HashMap<String, HashMap<u64, u64>>> {
    static CACHE: OnceLock<Mutex<HashMap<String, HashMap<u64, u64>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn clear_parent_cache() {
    let mut guard = parent_cache().lock().unwrap_or_else(|e| e.into_inner());
    guard.clear();
}

fn cache_get_parent(branch: &str, ino: u64) -> Option<u64> {
    let guard = parent_cache().lock().unwrap_or_else(|e| e.into_inner());
    guard.get(branch).and_then(|map| map.get(&ino)).copied()
}

fn cache_set_parent(branch: &str, ino: u64, parent: u64) {
    let mut guard = parent_cache().lock().unwrap_or_else(|e| e.into_inner());
    guard
        .entry(branch.to_string())
        .or_default()
        .insert(ino, parent);
}

fn cache_remove(branch: &str, ino: u64) {
    let mut guard = parent_cache().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(map) = guard.get_mut(branch) {
        map.remove(&ino);
    }
}

fn cache_merge(branch: &str, entries: &HashMap<u64, u64>) {
    let mut guard = parent_cache().lock().unwrap_or_else(|e| e.into_inner());
    guard
        .entry(branch.to_string())
        .or_default()
        .extend(entries.iter().map(|(k, v)| (*k, *v)));
}

fn entry_is_dir(store: &BranchStore, entry: &DirEntry) -> bool {
    if entry.mode & (libc::S_IFMT as u32) != 0 {
        file_type_from_mode(entry.mode) == FileType::Directory
    } else {
        store
            .get_inode(entry.ino)
            .map(|attr| file_type_from_attr(&attr) == FileType::Directory)
            .unwrap_or(false)
    }
}

fn parent_of(store: &BranchStore, branch: &str, ino: u64) -> u64 {
    if ino == ROOT_INO {
        return ROOT_INO;
    }
    if let Some(parent) = cache_get_parent(branch, ino) {
        return parent;
    }

    let mut discovered: HashMap<u64, u64> = HashMap::new();
    let mut visited: HashSet<u64> = HashSet::new();
    let mut queue: VecDeque<u64> = VecDeque::new();
    visited.insert(ROOT_INO);
    queue.push_back(ROOT_INO);

    let mut found: Option<u64> = None;
    while let Some(dir) = queue.pop_front() {
        let entries = match store.readdir(dir) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries {
            if entry.name == b"." || entry.name == b".." {
                continue;
            }
            if !entry_is_dir(store, &entry) {
                continue;
            }
            if entry.ino == ino {
                found = Some(dir);
                discovered.insert(entry.ino, dir);
            } else if !discovered.contains_key(&entry.ino)
                && cache_get_parent(branch, entry.ino).is_none()
            {
                discovered.insert(entry.ino, dir);
            }
            if visited.insert(entry.ino) {
                queue.push_back(entry.ino);
            }
        }
        if found.is_some() {
            break;
        }
    }

    if !discovered.is_empty() {
        cache_merge(branch, &discovered);
    }
    found
        .or_else(|| discovered.get(&ino).copied())
        .unwrap_or(ROOT_INO)
}
