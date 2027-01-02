use crate::db::{now_secs, ChunkHash, ZERO_CHUNK_HASH};
use crate::import::{CHUNK_SIZE, INLINE_THRESHOLD};
use fuser::{
    AccessFlags, Errno, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo,
    InitFlags, KernelConfig, LockOwner, Mode, OpenFlags, Owner, RenameFlags, ReplyAttr,
    ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen,
    ReplyStatfs, ReplyWrite, Request, SecurityContext, SetAttr, TimeOrNow, WriteFlags,
};
use libc::{EEXIST, EINVAL, EIO, EISDIR, ENOENT, ENOTDIR, ENOTEMPTY};
use mysql::PooledConn;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use super::cache::InodeMeta;
use super::core::OceanFs;
use super::persist::{persist_dirty_file, truncate_dirty_file};
use super::runtime::DirtyFile;
use super::{READDIRPLUS_BATCH_WINDOW, TTL};

pub(super) fn time_or_now_to_secs(t: TimeOrNow) -> i64 {
    match t {
        TimeOrNow::SpecificTime(st) => st
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
        TimeOrNow::Now => now_secs(),
    }
}

#[inline]
pub(super) fn fuse_err(e: i32) -> Errno {
    Errno::from_i32(e)
}

const GEN0: Generation = Generation(0);

impl Filesystem for OceanFs {
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
        for cap in [
            InitFlags::FUSE_ASYNC_READ,
            InitFlags::FUSE_BIG_WRITES,
            InitFlags::FUSE_PARALLEL_DIROPS,
            InitFlags::FUSE_DO_READDIRPLUS,
            InitFlags::FUSE_READDIRPLUS_AUTO,
            InitFlags::FUSE_MAX_PAGES,
        ] {
            let _ = config.add_capabilities(cap);
        }
        let _ = config.set_max_readahead(1024 * 1024);
        let _ = config.set_max_write(1024 * 1024);
        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let parent = parent.0;
        let name_bytes = name.as_bytes();
        let mut conn: Option<PooledConn> = None;

        // Fast path: dentry hit in local_cache or shared_cache -> 0 RTT if inode is also cached
        if let Some(dentry_opt) = self.try_cached_dentry(parent, name_bytes) {
            let Some((ino, _ft)) = dentry_opt else {
                reply.error(fuse_err(ENOENT));
                return;
            };
            match self.fetch_inode(&mut conn, ino) {
                Ok(Some(meta)) => reply.entry(&TTL, &self.meta_to_attr(&meta), GEN0),
                Ok(None) => reply.error(fuse_err(ENOENT)),
                Err(e) => reply.error(fuse_err(e)),
            }
            return;
        }

        // Cold path: if single-branch lineage (fresh fork or root), fetch dentry + inode + inline_data in 1 SQL RTT
        let hseq_before = self.rt.head_seq.load(Ordering::Acquire);
        let lin = self.query_lineage();
        if lin.len() == 1 {
            let (bid, max_seq) = lin[0];
            let quiescent_root = self.rt.lineage.len() == 1 && hseq_before == 1;
            let query_seq = Self::effective_cache_seq(max_seq, quiescent_root).unwrap_or(u64::MAX);
            // On the first cold subdirectory miss (depth >= 2) for a single-branch mount,
            // preload bounded branch delta (<= 1024 rows) in 2 queries instead of O(depth) RTTs.
            // Keep root (parent == 1) lookups on the 1-RTT joined fast path so M1 stays minimal.
            if parent != 1
                && !self.rt.cold_preloaded.load(Ordering::Acquire)
                && !self.rt.cold_preloaded.swap(true, Ordering::AcqRel)
            {
                self.try_cold_preload_single_branch(&mut conn, bid, query_seq, hseq_before);
                if let Some(dentry_opt) = self.try_cached_dentry(parent, name_bytes) {
                    let Some((ino, _ft)) = dentry_opt else {
                        reply.error(fuse_err(ENOENT));
                        return;
                    };
                    match self.fetch_inode(&mut conn, ino) {
                        Ok(Some(meta)) => reply.entry(&TTL, &self.meta_to_attr(&meta), GEN0),
                        Ok(None) => reply.error(fuse_err(ENOENT)),
                        Err(e) => reply.error(fuse_err(e)),
                    }
                    return;
                }
            }
            match self.lookup_single_branch_joined(
                &mut conn,
                parent,
                name_bytes,
                bid,
                max_seq,
                quiescent_root,
                hseq_before,
            ) {
                Ok(Some(meta)) => reply.entry(&TTL, &self.meta_to_attr(&meta), GEN0),
                Ok(None) => reply.error(fuse_err(ENOENT)),
                Err(e) => reply.error(fuse_err(e)),
            }
            return;
        }

        // Multi-branch lineage cold path: single-query lineage dentry + single-query lineage inode+inline
        let (ino, _ft) = match self.lookup_dentry(&mut conn, parent, name_bytes) {
            Ok(Some(v)) => v,
            Ok(None) => {
                reply.error(fuse_err(ENOENT));
                return;
            }
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        };
        match self.fetch_inode(&mut conn, ino) {
            Ok(Some(meta)) => reply.entry(&TTL, &self.meta_to_attr(&meta), GEN0),
            Ok(None) => reply.error(fuse_err(ENOENT)),
            Err(e) => reply.error(fuse_err(e)),
        }
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let ino = ino.0;
        let mut conn: Option<PooledConn> = None;
        match self.fetch_inode(&mut conn, ino) {
            Ok(Some(meta)) => reply.attr(&TTL, &self.meta_to_attr(&meta)),
            Ok(None) => reply.error(fuse_err(ENOENT)),
            Err(e) => reply.error(fuse_err(e)),
        }
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        changes: SetAttr,
        _fh: Option<FileHandle>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let ino = ino.0;
        let mode = changes.mode.map(|m| m.bits() as u32);
        let uid = changes.uid;
        let gid = changes.gid;
        let size = changes.size;
        let atime = changes.atime;
        let mtime = changes.mtime;
        let mut opt_conn: Option<PooledConn> = None;
        let now = now_secs();

        // Check if currently in dirty buffer (single lock acquisition, no TOCTOU unwrap)
        {
            let mut guard = match self.rt.dirty.lock() {
                Ok(g) => g,
                Err(_) => {
                    reply.error(fuse_err(EIO));
                    return;
                }
            };
            if let Some(df) = guard.get_mut(&ino) {
                if size.is_some() && df.meta.file_type == 1 {
                    reply.error(fuse_err(EISDIR));
                    return;
                }
                if let Some(m) = mode {
                    df.meta.mode = m & 0o7777;
                }
                if let Some(u) = uid {
                    df.meta.uid = u;
                }
                if let Some(g) = gid {
                    df.meta.gid = g;
                }
                if let Some(a) = atime {
                    df.meta.atime = time_or_now_to_secs(a);
                }
                if let Some(m) = mtime {
                    df.meta.mtime = time_or_now_to_secs(m);
                }
                if let Some(new_size) = size {
                    let c = match self.ensure_conn(&mut opt_conn) {
                        Ok(c) => c,
                        Err(e) => {
                            reply.error(fuse_err(e));
                            return;
                        }
                    };
                    if let Err(e) = truncate_dirty_file(c, &self.rt.shared_cache, df, new_size) {
                        reply.error(fuse_err(e));
                        return;
                    }
                    df.meta.mtime = mtime.map(time_or_now_to_secs).unwrap_or(now);
                }
                df.meta.ctime = now;
                df.dirty = true;
                self.rt.local_cache.invalidate_inode(ino);
                // Buffer O_TRUNC (size=0) and open-file updates in DirtyFile; persist only
                // non-zero size/metadata updates when there are no open handles.
                let should_persist = df.open_handles == 0 && size != Some(0);
                if should_persist {
                    let c = match self.ensure_conn(&mut opt_conn) {
                        Ok(c) => c,
                        Err(e) => {
                            reply.error(fuse_err(e));
                            return;
                        }
                    };
                    let seq = self.rt.alloc_seq();
                    if persist_dirty_file(c, self.rt.branch_id, seq, df, &self.rt.shared_cache)
                        .is_err()
                    {
                        reply.error(fuse_err(EIO));
                        return;
                    }
                }
                let attr = self.meta_to_attr(&df.meta);
                if should_persist {
                    guard.remove(&ino);
                }
                reply.attr(&TTL, &attr);
                return;
            }
        }

        // Not in dirty buffer
        if let Some(new_size) = size {
            if new_size == 0 {
                // Buffer O_TRUNC / truncate(0) in DirtyFile to coalesce with subsequent writes
                let mut meta = match self.fetch_inode(&mut opt_conn, ino) {
                    Ok(Some(m)) => m,
                    Ok(None) => {
                        reply.error(fuse_err(ENOENT));
                        return;
                    }
                    Err(e) => {
                        reply.error(fuse_err(e));
                        return;
                    }
                };
                if meta.file_type == 1 {
                    reply.error(fuse_err(EISDIR));
                    return;
                }
                if let Some(m) = mode {
                    meta.mode = m & 0o7777;
                }
                if let Some(u) = uid {
                    meta.uid = u;
                }
                if let Some(g) = gid {
                    meta.gid = g;
                }
                if let Some(a) = atime {
                    meta.atime = time_or_now_to_secs(a);
                }
                meta.mtime = mtime.map(time_or_now_to_secs).unwrap_or(now);
                meta.ctime = now;
                meta.size = 0;
                meta.blob_id = 0;
                let attr = self.meta_to_attr(&meta);
                self.rt.local_cache.invalidate_inode(ino);
                if let Ok(mut guard) = self.rt.dirty.lock() {
                    let pending_replaced_hashes = self
                        .rt
                        .shared_cache
                        .peek_exclusive_hashes_for_inode(self.rt.branch_id, ino);
                    guard.insert(
                        ino,
                        DirtyFile {
                            meta,
                            base_manifest: Vec::new(),
                            dirty_chunks: HashMap::new(),
                            pending_replaced_hashes,
                            dirty: true,
                            open_handles: if _fh.is_some() { 1 } else { 0 },
                        },
                    );
                }
                reply.attr(&TTL, &attr);
                return;
            }

            let mut df = match self.load_dirty_file_meta(&mut opt_conn, ino) {
                Ok(v) => v,
                Err(e) => {
                    reply.error(fuse_err(e));
                    return;
                }
            };
            if df.meta.file_type == 1 {
                reply.error(fuse_err(EISDIR));
                return;
            }
            df.open_handles = 0;
            if let Some(m) = mode {
                df.meta.mode = m & 0o7777;
            }
            if let Some(u) = uid {
                df.meta.uid = u;
            }
            if let Some(g) = gid {
                df.meta.gid = g;
            }
            if let Some(a) = atime {
                df.meta.atime = time_or_now_to_secs(a);
            }
            df.meta.mtime = mtime.map(time_or_now_to_secs).unwrap_or(now);
            let c = match self.ensure_conn(&mut opt_conn) {
                Ok(c) => c,
                Err(e) => {
                    reply.error(fuse_err(e));
                    return;
                }
            };
            if let Err(e) = truncate_dirty_file(c, &self.rt.shared_cache, &mut df, new_size) {
                reply.error(fuse_err(e));
                return;
            }
            let seq = self.rt.alloc_seq();
            if persist_dirty_file(
                c,
                self.rt.branch_id,
                seq,
                &mut df,
                &self.rt.shared_cache,
            )
            .is_err()
            {
                reply.error(fuse_err(EIO));
                return;
            }
            self.rt.local_cache.invalidate_inode(ino);
            reply.attr(&TTL, &self.meta_to_attr(&df.meta));
            return;
        }

        // Metadata-only update: preserve existing inline_data (or chunk manifest) and blob_id
        let cached = match self.fetch_inode_cached(&mut opt_conn, ino) {
            Ok(Some(c)) => c,
            Ok(None) => {
                reply.error(fuse_err(ENOENT));
                return;
            }
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        };
        let mut meta = cached.meta;
        let inline_data = cached.inline_data;
        if let Some(m) = mode {
            meta.mode = m & 0o7777;
        }
        if let Some(u) = uid {
            meta.uid = u;
        }
        if let Some(g) = gid {
            meta.gid = g;
        }
        if let Some(a) = atime {
            meta.atime = time_or_now_to_secs(a);
        }
        if let Some(m) = mtime {
            meta.mtime = time_or_now_to_secs(m);
        }
        meta.ctime = now;
        let seq = self.rt.alloc_seq();
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_inode(seq, meta.clone(), inline_data);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        self.rt.local_cache.invalidate_inode(ino);
        let _ = self.rt.maybe_flush_pending();
        reply.attr(&TTL, &self.meta_to_attr(&meta));
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        let ino = ino.0;
        let mut conn: Option<PooledConn> = None;
        match self.fetch_inode_cached(&mut conn, ino) {
            Ok(Some(c)) if c.meta.file_type == 3 => {
                reply.data(c.inline_data.as_deref().map_or(&[][..], |v| v.as_slice()));
            }
            Ok(Some(_)) => reply.error(fuse_err(EINVAL)),
            Ok(None) => reply.error(fuse_err(ENOENT)),
            Err(e) => reply.error(fuse_err(e)),
        }
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        _owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        let parent = parent.0;
        let mode = mode.bits() as u32;
        let mut opt_conn: Option<PooledConn> = None;
        match self.lookup_dentry(&mut opt_conn, parent, name.as_bytes()) {
            Ok(Some(_)) => {
                reply.error(fuse_err(EEXIST));
                return;
            }
            Ok(None) => {}
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        }
        let ino = self.rt.alloc_ino();
        let seq = self.rt.alloc_seq();
        let now = now_secs();
        let meta = InodeMeta {
            ino,
            parent_ino: parent,
            file_type: 1,
            mode: mode & 0o7777,
            uid: self.uid,
            gid: self.gid,
            size: 4096,
            atime: now,
            mtime: now,
            ctime: now,
            nlink: 2,
            blob_id: 0,
        };
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_inode(seq, meta.clone(), None);
            pm.created_dirs.insert(ino);
            pm.record_dentry(parent, name.as_bytes().to_vec(), seq, ino, 1);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        let _ = self.adjust_dir_nlink_pending(&mut opt_conn, parent, seq, 1, now);
        self.rt.local_cache.invalidate_dentry(parent, name.as_bytes());
        self.rt.local_cache.invalidate_dir(parent);
        self.rt.local_cache.invalidate_inode(ino);
        let _ = self.rt.maybe_flush_pending();
        reply.entry(&TTL, &self.meta_to_attr(&meta), GEN0);
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let parent = parent.0;
        let mut opt_conn: Option<PooledConn> = None;
        let (ino, ft) = match self.lookup_dentry(&mut opt_conn, parent, name.as_bytes()) {
            Ok(Some(v)) => v,
            Ok(None) => {
                reply.error(fuse_err(ENOENT));
                return;
            }
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        };
        if ft == 1 {
            reply.error(fuse_err(EISDIR));
            return;
        }
        let mut can_gc_ino = true;
        if let Ok(mut guard) = self.rt.dirty.lock() {
            if let Some(df) = guard.get(&ino) {
                if df.open_handles == 0 {
                    guard.remove(&ino);
                } else {
                    can_gc_ino = false;
                }
            }
        }
        let seq = self.rt.alloc_seq();
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_dentry(parent, name.as_bytes().to_vec(), seq, 0, 0);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        self.rt.local_cache.invalidate_dentry(parent, name.as_bytes());
        self.rt.local_cache.invalidate_dir(parent);
        self.rt.local_cache.invalidate_inode(ino);
        if can_gc_ino {
            self.try_gc_unlinked_inode(&mut opt_conn, ino);
        }
        let _ = self.rt.maybe_flush_pending();
        reply.ok();
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let parent = parent.0;
        let mut opt_conn: Option<PooledConn> = None;
        let (ino, ft) = match self.lookup_dentry(&mut opt_conn, parent, name.as_bytes()) {
            Ok(Some(v)) => v,
            Ok(None) => {
                reply.error(fuse_err(ENOENT));
                return;
            }
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        };
        if ft != 1 {
            reply.error(fuse_err(ENOTDIR));
            return;
        }
        let Ok(children) = self.list_dir_entries(&mut opt_conn, ino) else {
            reply.error(fuse_err(EIO));
            return;
        };
        if !children.is_empty() {
            reply.error(fuse_err(ENOTEMPTY));
            return;
        }
        let seq = self.rt.alloc_seq();
        let now = now_secs();
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_dentry(parent, name.as_bytes().to_vec(), seq, 0, 0);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        let _ = self.adjust_dir_nlink_pending(&mut opt_conn, parent, seq, -1, now);
        self.rt.local_cache.invalidate_dentry(parent, name.as_bytes());
        self.rt.local_cache.invalidate_dir(parent);
        self.rt.local_cache.invalidate_dir(ino);
        self.rt.local_cache.invalidate_inode(ino);
        let _ = self.rt.maybe_flush_pending();
        reply.ok();
    }

    fn symlink(
        &self,
        _req: &Request,
        parent: INodeNo,
        link_name: &OsStr,
        target: &Path,
        _owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        let parent = parent.0;
        let mut opt_conn: Option<PooledConn> = None;
        match self.lookup_dentry(&mut opt_conn, parent, link_name.as_bytes()) {
            Ok(Some(_)) => {
                reply.error(fuse_err(EEXIST));
                return;
            }
            Ok(None) => {}
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        }
        let ino = self.rt.alloc_ino();
        let seq = self.rt.alloc_seq();
        let now = now_secs();
        let target_bytes = target.as_os_str().as_bytes();
        let meta = InodeMeta {
            ino,
            parent_ino: parent,
            file_type: 3,
            mode: 0o777,
            uid: self.uid,
            gid: self.gid,
            size: target_bytes.len() as u64,
            atime: now,
            mtime: now,
            ctime: now,
            nlink: 1,
            blob_id: 0,
        };
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_inode(seq, meta.clone(), Some(Arc::new(target_bytes.to_vec())));
            pm.record_dentry(parent, link_name.as_bytes().to_vec(), seq, ino, 3);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        self.rt
            .local_cache
            .invalidate_dentry(parent, link_name.as_bytes());
        self.rt.local_cache.invalidate_dir(parent);
        self.rt.local_cache.invalidate_inode(ino);
        let _ = self.rt.maybe_flush_pending();
        reply.entry(&TTL, &self.meta_to_attr(&meta), GEN0);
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
        let parent = parent.0;
        let newparent = newparent.0;
        if !(flags - RenameFlags::RENAME_NOREPLACE).is_empty() {
            reply.error(fuse_err(EINVAL));
            return;
        }
        let noreplace = flags.contains(RenameFlags::RENAME_NOREPLACE);

        let mut opt_conn: Option<PooledConn> = None;
        let (src_ino, src_ft) = match self.lookup_dentry(&mut opt_conn, parent, name.as_bytes()) {
            Ok(Some(v)) => v,
            Ok(None) => {
                reply.error(fuse_err(ENOENT));
                return;
            }
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        };

        let mut can_gc_dst = false;
        let mut replaced_dst_ino: Option<u64> = None;
        match self.lookup_dentry(&mut opt_conn, newparent, newname.as_bytes()) {
            Ok(Some((dst_ino, dst_ft))) => {
                if noreplace {
                    reply.error(fuse_err(EEXIST));
                    return;
                }
                if dst_ino == src_ino && parent == newparent && name == newname {
                    reply.ok();
                    return;
                }
                if src_ft == 1 && dst_ft != 1 {
                    reply.error(fuse_err(ENOTDIR));
                    return;
                }
                if src_ft != 1 && dst_ft == 1 {
                    reply.error(fuse_err(EISDIR));
                    return;
                }
                if dst_ft == 1 {
                    let Ok(children) = self.list_dir_entries(&mut opt_conn, dst_ino) else {
                        reply.error(fuse_err(EIO));
                        return;
                    };
                    if !children.is_empty() {
                        reply.error(fuse_err(ENOTEMPTY));
                        return;
                    }
                }
                can_gc_dst = dst_ft != 1;
                if let Ok(mut guard) = self.rt.dirty.lock() {
                    if let Some(df) = guard.get(&dst_ino) {
                        if df.open_handles == 0 {
                            guard.remove(&dst_ino);
                        } else {
                            can_gc_dst = false;
                        }
                    }
                }
                replaced_dst_ino = Some(dst_ino);
            }
            Ok(None) => {}
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        }

        let seq = self.rt.alloc_seq();
        let now = now_secs();
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_dentry(parent, name.as_bytes().to_vec(), seq, 0, 0);
            pm.record_dentry(newparent, newname.as_bytes().to_vec(), seq, src_ino, src_ft);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        if src_ft == 1 {
            if parent != newparent {
                if let Ok(Some(mut meta)) = self.fetch_inode(&mut opt_conn, src_ino) {
                    meta.parent_ino = newparent;
                    meta.ctime = now;
                    if let Ok(mut pm) = self.rt.pending_meta.lock() {
                        pm.record_inode(seq, meta, None);
                    }
                }
                if parent != src_ino {
                    let _ = self.adjust_dir_nlink_pending(&mut opt_conn, parent, seq, -1, now);
                }
                if replaced_dst_ino.is_none() && newparent != src_ino {
                    let _ = self.adjust_dir_nlink_pending(&mut opt_conn, newparent, seq, 1, now);
                }
            } else if replaced_dst_ino.is_some() && parent != src_ino {
                let _ = self.adjust_dir_nlink_pending(&mut opt_conn, parent, seq, -1, now);
            }
        }
        self.rt.local_cache.invalidate_dentry(parent, name.as_bytes());
        self.rt
            .local_cache
            .invalidate_dentry(newparent, newname.as_bytes());
        self.rt.local_cache.invalidate_dir(parent);
        if newparent != parent {
            self.rt.local_cache.invalidate_dir(newparent);
        }
        self.rt.local_cache.invalidate_inode(src_ino);
        if let Some(d_ino) = replaced_dst_ino {
            self.rt.local_cache.invalidate_dir(d_ino);
            self.rt.local_cache.invalidate_inode(d_ino);
            if can_gc_dst {
                self.try_gc_unlinked_inode(&mut opt_conn, d_ino);
            }
        }
        let _ = self.rt.maybe_flush_pending();
        reply.ok();
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        _owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyCreate,
    ) {
        let parent = parent.0;
        let mode = mode.bits() as u32;
        let mut opt_conn: Option<PooledConn> = None;
        match self.lookup_dentry(&mut opt_conn, parent, name.as_bytes()) {
            Ok(Some(_)) => {
                reply.error(fuse_err(EEXIST));
                return;
            }
            Ok(None) => {}
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        }
        let ino = self.rt.alloc_ino();
        let fh = self.alloc_fh();
        let seq = self.rt.alloc_seq();
        let now = now_secs();
        let meta = InodeMeta {
            ino,
            parent_ino: parent,
            file_type: 2,
            mode: mode & 0o7777,
            uid: self.uid,
            gid: self.gid,
            size: 0,
            atime: now,
            mtime: now,
            ctime: now,
            nlink: 1,
            blob_id: 0,
        };
        // Defer both dentry insert (to PendingMeta) and empty inode row insert
        // (to DirtyFile flush/release) so create + write + close is 0 sync SQL RTTs.
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_dentry(parent, name.as_bytes().to_vec(), seq, ino, 2);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        self.rt.local_cache.invalidate_dentry(parent, name.as_bytes());
        self.rt.local_cache.invalidate_dir(parent);
        self.rt.local_cache.invalidate_inode(ino);
        if let Ok(mut guard) = self.rt.dirty.lock() {
            guard.insert(
                ino,
                DirtyFile {
                    meta: meta.clone(),
                    base_manifest: Vec::new(),
                    dirty_chunks: HashMap::new(),
                    pending_replaced_hashes: Vec::new(),
                    dirty: true,
                    open_handles: 1,
                },
            );
        }
        let _ = self.rt.maybe_flush_pending();
        reply.created(
            &TTL,
            &self.meta_to_attr(&meta),
            GEN0,
            FileHandle(fh),
            FopenFlags::FOPEN_KEEP_CACHE,
        );
    }

    fn mknod(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _kind: FileType,
        mode: Mode,
        _umask: Mode,
        _rdev: u32,
        _owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        let parent = parent.0;
        let mode = mode.bits() as u32;
        let mut opt_conn: Option<PooledConn> = None;
        match self.lookup_dentry(&mut opt_conn, parent, name.as_bytes()) {
            Ok(Some(_)) => {
                reply.error(fuse_err(EEXIST));
                return;
            }
            Ok(None) => {}
            Err(e) => {
                reply.error(fuse_err(e));
                return;
            }
        }
        let ino = self.rt.alloc_ino();
        let seq = self.rt.alloc_seq();
        let now = now_secs();
        let meta = InodeMeta {
            ino,
            parent_ino: parent,
            file_type: 2,
            mode: mode & 0o7777,
            uid: self.uid,
            gid: self.gid,
            size: 0,
            atime: now,
            mtime: now,
            ctime: now,
            nlink: 1,
            blob_id: 0,
        };
        if let Ok(mut pm) = self.rt.pending_meta.lock() {
            pm.record_inode(seq, meta.clone(), Some(Arc::new(Vec::new())));
            pm.record_dentry(parent, name.as_bytes().to_vec(), seq, ino, 2);
        } else {
            reply.error(fuse_err(EIO));
            return;
        }
        self.rt.local_cache.invalidate_dentry(parent, name.as_bytes());
        self.rt.local_cache.invalidate_dir(parent);
        self.rt.local_cache.invalidate_inode(ino);
        let _ = self.rt.maybe_flush_pending();
        reply.entry(&TTL, &self.meta_to_attr(&meta), GEN0);
    }

    fn open(
        &self,
        _req: &Request,
        ino: INodeNo,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let ino = ino.0;
        if let Ok(mut guard) = self.rt.dirty.lock() {
            if let Some(df) = guard.get_mut(&ino) {
                df.open_handles += 1;
            }
        }
        reply.opened(FileHandle(self.alloc_fh()), FopenFlags::FOPEN_KEEP_CACHE);
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let ino = ino.0;
        let off = offset as usize;
        let dirty_plan: Option<(Vec<u8>, Vec<(usize, ChunkHash)>, usize)> =
            if let Ok(guard) = self.rt.dirty.lock() {
                if let Some(df) = guard.get(&ino) {
                    let fsize = df.meta.size as usize;
                    if off >= fsize || size == 0 {
                        reply.data(&[]);
                        return;
                    }
                    let read_len = (fsize - off).min(size as usize);
                    let mut out = vec![0u8; read_len];
                    let req_start = off;
                    let req_end = off + read_len;
                    let start_cidx = req_start / CHUNK_SIZE;
                    let end_cidx = (req_end - 1) / CHUNK_SIZE;
                    let mut missing: Vec<(usize, ChunkHash)> = Vec::new();
                    for cidx in start_cidx..=end_cidx {
                        if let Some(cdata) = df.dirty_chunks.get(&(cidx as u32)) {
                            let c_start = cidx * CHUNK_SIZE;
                            let c_end = c_start + cdata.len();
                            let ov_start = req_start.max(c_start);
                            let ov_end = req_end.min(c_end);
                            if ov_start < ov_end {
                                out[(ov_start - req_start)..(ov_end - req_start)].copy_from_slice(
                                    &cdata[(ov_start - c_start)..(ov_end - c_start)],
                                );
                            }
                        } else if let Some(&h) = df.base_manifest.get(cidx) {
                            if h != ZERO_CHUNK_HASH {
                                missing.push((cidx, h));
                            }
                        }
                    }
                    Some((out, missing, req_start))
                } else {
                    None
                }
            } else {
                None
            };

        if let Some((mut out, missing, req_start)) = dirty_plan {
            if !missing.is_empty() {
                let mut conn: Option<PooledConn> = None;
                let hashes: Vec<ChunkHash> = missing.iter().map(|&(_, h)| h).collect();
                let Ok(chunk_map) = self.fetch_chunks_cached(&mut conn, &hashes) else {
                    reply.error(fuse_err(EIO));
                    return;
                };
                let req_end = req_start + out.len();
                for (cidx, h) in missing {
                    if let Some(cdata) = chunk_map.get(&h) {
                        let c_start = cidx * CHUNK_SIZE;
                        let c_end = c_start + cdata.len();
                        let ov_start = req_start.max(c_start);
                        let ov_end = req_end.min(c_end);
                        if ov_start < ov_end {
                            out[(ov_start - req_start)..(ov_end - req_start)]
                                .copy_from_slice(&cdata[(ov_start - c_start)..(ov_end - c_start)]);
                        }
                    }
                }
            }
            reply.data(&out);
            return;
        }
        let mut conn: Option<PooledConn> = None;
        match self.read_file_range(&mut conn, ino, offset, size) {
            Ok(data) => reply.data(&data),
            Err(e) => reply.error(fuse_err(e)),
        }
    }

    fn write(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let ino = ino.0;
        if data.is_empty() {
            reply.written(0);
            return;
        }
        let off = offset as usize;
        let end = off + data.len();
        let now = now_secs();

        let need_load = self
            .rt
            .dirty
            .lock()
            .map(|g| !g.contains_key(&ino))
            .unwrap_or(true);

        if need_load {
            let mut conn: Option<PooledConn> = None;
            let Ok(loaded) = self.load_dirty_file_meta(&mut conn, ino) else {
                reply.error(fuse_err(EIO));
                return;
            };
            let mut guard = match self.rt.dirty.lock() {
                Ok(g) => g,
                Err(_) => {
                    reply.error(fuse_err(EIO));
                    return;
                }
            };
            guard.entry(ino).or_insert(loaded);
        }

        let start_cidx = off / CHUNK_SIZE;
        let end_cidx = (end - 1) / CHUNK_SIZE;

        // Identify only partial-chunk overwrites whose base chunk isn't in dirty_chunks yet
        let to_fetch: Vec<(u32, ChunkHash, usize)> = {
            let guard = match self.rt.dirty.lock() {
                Ok(g) => g,
                Err(_) => {
                    reply.error(fuse_err(EIO));
                    return;
                }
            };
            let Some(df) = guard.get(&ino) else {
                reply.error(fuse_err(EIO));
                return;
            };
            let mut needed = Vec::new();
            for cidx in start_cidx..=end_cidx {
                let cidx_u32 = cidx as u32;
                if df.dirty_chunks.contains_key(&cidx_u32) {
                    continue;
                }
                let Some(&h) = df.base_manifest.get(cidx) else {
                    continue;
                };
                if h == ZERO_CHUNK_HASH {
                    continue;
                }
                let c_start = cidx * CHUNK_SIZE;
                let existing_len = if (df.meta.size as usize) <= c_start {
                    0
                } else {
                    ((df.meta.size as usize) - c_start).min(CHUNK_SIZE)
                };
                let w_start = off.max(c_start) - c_start;
                let w_end = end.min(c_start + CHUNK_SIZE) - c_start;
                if w_start == 0 && w_end >= existing_len {
                    // Full overwrite of this chunk's existing bytes; skip DB fetch!
                    continue;
                }
                needed.push((cidx_u32, h, existing_len));
            }
            needed
        };

        let fetched_chunks = if !to_fetch.is_empty() {
            let mut conn: Option<PooledConn> = None;
            let hashes: Vec<ChunkHash> = to_fetch.iter().map(|&(_, h, _)| h).collect();
            match self.fetch_chunks_cached(&mut conn, &hashes) {
                Ok(m) => Some(m),
                Err(e) => {
                    reply.error(fuse_err(e));
                    return;
                }
            }
        } else {
            None
        };

        self.rt.local_cache.invalidate_inode(ino);
        let mut guard = match self.rt.dirty.lock() {
            Ok(g) => g,
            Err(_) => {
                reply.error(fuse_err(EIO));
                return;
            }
        };
        let Some(df) = guard.get_mut(&ino) else {
            reply.error(fuse_err(EIO));
            return;
        };

        if let Some(chunk_map) = fetched_chunks {
            for (cidx_u32, h, existing_len) in to_fetch {
                df.dirty_chunks.entry(cidx_u32).or_insert_with(|| {
                    let mut buf = chunk_map
                        .get(&h)
                        .map(|a| (**a).clone())
                        .unwrap_or_default();
                    if buf.len() > existing_len {
                        buf.truncate(existing_len);
                    }
                    buf
                });
            }
        }

        for cidx in start_cidx..=end_cidx {
            let c_start = cidx * CHUNK_SIZE;
            let c_end = c_start + CHUNK_SIZE;
            let ov_start = off.max(c_start);
            let ov_end = end.min(c_end);
            let w_start = ov_start - c_start;
            let w_end = ov_end - c_start;
            let buf = df.dirty_chunks.entry(cidx as u32).or_default();
            if buf.len() < w_end {
                buf.resize(w_end, 0);
            }
            buf[w_start..w_end].copy_from_slice(&data[(ov_start - off)..(ov_end - off)]);
        }

        if (end as u64) > df.meta.size {
            df.meta.size = end as u64;
        }
        df.meta.mtime = now;
        df.dirty = true;
        reply.written(data.len() as u32);
    }

    fn flush(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        // Durability is enforced on fsync/fork/unmount/stop-daemon barriers and
        // release() buffer thresholds; replying ok here avoids a sync DB tx on every close().
        reply.ok();
    }

    fn fsync(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let has_pending_meta = self
            .rt
            .pending_meta
            .lock()
            .map(|pm| !pm.is_empty())
            .unwrap_or(false);
        let res = if has_pending_meta {
            self.rt.flush_all().map(|_| ()).map_err(|_| EIO)
        } else {
            self.flush_ino(ino.0, false)
        };
        match res {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuse_err(e)),
        }
    }

    fn release(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let ino = ino.0;
        let mut should_flush_all = false;
        let mut should_flush_one = false;
        if let Ok(mut guard) = self.rt.dirty.lock() {
            let mut closed_clean = false;
            let mut closed_dirty_large = false;
            let mut closed_dirty = false;
            if let Some(df) = guard.get_mut(&ino) {
                if df.open_handles > 0 {
                    df.open_handles -= 1;
                }
                if df.open_handles == 0 {
                    if !df.dirty {
                        closed_clean = true;
                    } else {
                        closed_dirty = true;
                        closed_dirty_large = df.meta.size as usize > INLINE_THRESHOLD;
                    }
                }
            }
            if closed_clean {
                guard.remove(&ino);
            } else if closed_dirty {
                // Flush eagerly only if dirty buffer grows large; otherwise defer
                // to fsync/fork/unmount/stop-daemon barriers to avoid sync SQL RTTs.
                let count = guard.len();
                let approx_bytes: usize = guard
                    .values()
                    .map(|d| d.dirty_chunks.values().map(|c| c.len()).sum::<usize>())
                    .sum();
                if count >= 512 || approx_bytes >= 16 * 1024 * 1024 {
                    should_flush_all = true;
                } else if closed_dirty_large {
                    // Large chunked files still flush on close to bound chunk memory.
                    should_flush_one = true;
                }
            }
        }
        let res = if should_flush_all {
            self.rt.flush_all().map(|_| ()).map_err(|_| EIO)
        } else if should_flush_one {
            self.flush_ino(ino, true)
        } else {
            Ok(())
        };
        match res {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuse_err(e)),
        }
    }

    fn opendir(&self, _req: &Request, _ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        reply.opened(FileHandle(self.alloc_fh()), FopenFlags::empty());
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let ino = ino.0;
        let start = offset as usize;
        let mut conn: Option<PooledConn> = None;
        let Ok(children) = self.list_dir_entries(&mut conn, ino) else {
            reply.error(fuse_err(EIO));
            return;
        };
        let total_len = children.len() + 2;
        if start >= total_len {
            reply.ok();
            return;
        }

        let parent_ino = if start < 2 {
            self.fetch_inode(&mut conn, ino)
                .ok()
                .flatten()
                .map(|m| if m.parent_ino == 0 { 1 } else { m.parent_ino })
                .unwrap_or(1)
        } else {
            1
        };

        for idx in start..total_len {
            let (e_ino, e_kind, e_name): (u64, FileType, &[u8]) = match idx {
                0 => (ino, FileType::Directory, b"."),
                1 => (parent_ino, FileType::Directory, b".."),
                _ => {
                    let (ref c_name, c_ino, c_ft) = children[idx - 2];
                    let kind = match c_ft {
                        1 => FileType::Directory,
                        3 => FileType::Symlink,
                        _ => FileType::RegularFile,
                    };
                    (c_ino, kind, c_name.as_slice())
                }
            };
            let os_name = OsStr::from_bytes(e_name);
            if reply.add(INodeNo(e_ino), (idx + 1) as u64, e_kind, os_name) {
                break;
            }
        }
        reply.ok();
    }

    fn readdirplus(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let ino = ino.0;
        let start = offset as usize;
        let mut conn: Option<PooledConn> = None;
        let Ok(children) = self.list_dir_entries(&mut conn, ino) else {
            reply.error(fuse_err(EIO));
            return;
        };
        let total_len = children.len() + 2;
        if start >= total_len {
            reply.ok();
            return;
        }

        let parent_ino = if start < 2 {
            self.fetch_inode(&mut conn, ino)
                .ok()
                .flatten()
                .map(|m| if m.parent_ino == 0 { 1 } else { m.parent_ino })
                .unwrap_or(1)
        } else {
            1
        };

        let mut pos = start;
        let mut needed_inos: Vec<u64> = Vec::with_capacity(READDIRPLUS_BATCH_WINDOW);
        while pos < total_len {
            let chunk_end = (pos + READDIRPLUS_BATCH_WINDOW).min(total_len);
            needed_inos.clear();
            for idx in pos..chunk_end {
                let e_ino = match idx {
                    0 => ino,
                    1 => parent_ino,
                    _ => children[idx - 2].1,
                };
                needed_inos.push(e_ino);
            }
            let Ok(metas) = self.fetch_inodes_batch(&mut conn, &needed_inos) else {
                reply.error(fuse_err(EIO));
                return;
            };
            let mut full = false;
            for idx in pos..chunk_end {
                let (e_ino, e_name): (u64, &[u8]) = match idx {
                    0 => (ino, b"."),
                    1 => (parent_ino, b".."),
                    _ => {
                        let (ref c_name, c_ino, _) = children[idx - 2];
                        (c_ino, c_name.as_slice())
                    }
                };
                let Some(meta) = metas.get(&e_ino) else {
                    continue;
                };
                let attr = self.meta_to_attr(meta);
                let os_name = OsStr::from_bytes(e_name);
                if reply.add((idx + 1) as u64, os_name, &TTL, &attr, GEN0) {
                    full = true;
                    break;
                }
            }
            if full {
                break;
            }
            pos = chunk_end;
        }
        reply.ok();
    }

    fn releasedir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        reply.ok();
    }

    fn fsyncdir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let has_pending_meta = self
            .rt
            .pending_meta
            .lock()
            .map(|pm| !pm.is_empty())
            .unwrap_or(false);
        let res = if has_pending_meta {
            self.rt.flush_all().map(|_| ()).map_err(|_| EIO)
        } else {
            Ok(())
        };
        match res {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(fuse_err(e)),
        }
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        reply.statfs(1_000_000_000, 500_000_000, 500_000_000, 1_000_000, 999_000, 4096, 255, 4096);
    }

    fn access(&self, _req: &Request, _ino: INodeNo, _mask: AccessFlags, reply: ReplyEmpty) {
        reply.ok();
    }
}
