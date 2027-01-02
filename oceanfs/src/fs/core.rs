use crate::db::{ChunkHash, ZERO_CHUNK_HASH};
use crate::import::{decode_manifest, CHUNK_SIZE};
use fuser::{FileAttr, FileType, INodeNo};
use libc::{EIO, ENOENT};
use mysql::prelude::*;
use mysql::{params, Params, PooledConn, Value};
use std::collections::HashMap;
use std::fmt::Write as FmtWrite;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use super::cache::{parse_inode_row, CachedInode, InodeMeta};
use super::persist::{
    fetch_chunks_by_hashes, get_or_load_max_child_snap, persist_dirty_file,
    populate_inline_dirty_chunks, prune_exclusive_chunks_db,
};
use super::runtime::{BranchRuntime, DirtyFile};
use super::PREFETCH_CHUNKS;

pub struct OceanFs {
    pub(super) rt: BranchRuntime,
    pub(super) next_fh: AtomicU64,
    pub(super) uid: u32,
    pub(super) gid: u32,
}

impl OceanFs {
    pub fn new(rt: BranchRuntime) -> Self {
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        Self {
            rt,
            next_fh: AtomicU64::new(1),
            uid,
            gid,
        }
    }

    pub(super) fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    pub(super) fn conn(&self) -> Result<PooledConn, i32> {
        self.rt.pool.get_conn().map_err(|_| EIO)
    }

    pub(super) fn meta_to_attr(&self, m: &InodeMeta) -> FileAttr {
        let kind = match m.file_type {
            1 => FileType::Directory,
            3 => FileType::Symlink,
            _ => FileType::RegularFile,
        };
        let to_sys = |s: i64| {
            if s >= 0 {
                UNIX_EPOCH + Duration::from_secs(s as u64)
            } else {
                UNIX_EPOCH
            }
        };
        let blocks = (m.size + 511) / 512;
        FileAttr {
            ino: INodeNo(m.ino),
            size: m.size,
            blocks,
            atime: to_sys(m.atime),
            mtime: to_sys(m.mtime),
            ctime: to_sys(m.ctime),
            crtime: to_sys(m.ctime),
            kind,
            perm: (m.mode & 0o7777) as u16,
            nlink: m.nlink,
            uid: m.uid,
            gid: m.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    pub(super) fn ensure_conn<'a>(&self, conn: &'a mut Option<PooledConn>) -> Result<&'a mut PooledConn, i32> {
        if conn.is_none() {
            let fresh = self.conn()?;
            return Ok(conn.insert(fresh));
        }
        Ok(conn.as_mut().expect("connection initialized"))
    }

    pub(super) fn query_lineage(&self) -> &[(u64, u64)] {
        if !self.rt.has_local_writes.load(Ordering::Acquire) && self.rt.lineage.len() > 1 {
            &self.rt.lineage[1..]
        } else {
            &self.rt.lineage[..]
        }
    }

    pub(super) fn is_quiescent_root(&self) -> bool {
        self.rt.lineage.len() == 1 && self.rt.head_seq.load(Ordering::Acquire) == 1
    }

    #[inline]
    pub(super) fn effective_cache_seq(max_seq: u64, quiescent_root: bool) -> Option<u64> {
        if max_seq != u64::MAX {
            Some(max_seq)
        } else if quiescent_root {
            Some(1)
        } else {
            None
        }
    }

    pub(super) fn try_cached_dentry(&self, parent_ino: u64, name: &[u8]) -> Option<Option<(u64, i8)>> {
        if let Ok(pm) = self.rt.pending_meta.lock() {
            if let Some(&(_, ino, ft)) = pm.dentries.get(&(parent_ino, name.to_vec())) {
                return Some(if ino == 0 { None } else { Some((ino, ft)) });
            }
            if pm.created_dirs.contains(&parent_ino) {
                return Some(None);
            }
        }
        if let Some(hit) = self.rt.local_cache.get_dentry(parent_ino, name) {
            return Some(hit);
        }
        let lin = self.query_lineage();
        let quiescent_root = self.is_quiescent_root();
        for &(bid, max_seq) in lin {
            let eff_seq = Self::effective_cache_seq(max_seq, quiescent_root)?;
            let val = self
                .rt
                .shared_cache
                .get_dentry(bid, eff_seq, parent_ino, name)?;
            if let Some((ino, ft)) = val {
                let resolved = if ino == 0 { None } else { Some((ino, ft)) };
                self.rt.local_cache.put_dentry(parent_ino, name.to_vec(), resolved);
                return Some(resolved);
            }
        }
        self.rt.local_cache.put_dentry(parent_ino, name.to_vec(), None);
        Some(None)
    }

    pub(super) fn lookup_dentry(
        &self,
        conn: &mut Option<PooledConn>,
        parent_ino: u64,
        name: &[u8],
    ) -> Result<Option<(u64, i8)>, i32> {
        if let Some(hit) = self.try_cached_dentry(parent_ino, name) {
            return Ok(hit);
        }
        let hseq_before = self.rt.head_seq.load(Ordering::Acquire);
        let lin = self.query_lineage();
        let quiescent_root = self.rt.lineage.len() == 1 && hseq_before == 1;

        // Skip any leading ancestors that already have a cached negative hit in shared_cache
        let mut start_idx = 0usize;
        while start_idx < lin.len() {
            let (bid, max_seq) = lin[start_idx];
            let Some(eff_seq) = Self::effective_cache_seq(max_seq, quiescent_root) else {
                break;
            };
            match self.rt.shared_cache.get_dentry(bid, eff_seq, parent_ino, name) {
                Some(Some((ino, ft))) => {
                    let resolved = if ino == 0 { None } else { Some((ino, ft)) };
                    if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                        self.rt.local_cache.put_dentry(parent_ino, name.to_vec(), resolved);
                    }
                    return Ok(resolved);
                }
                Some(None) => {
                    start_idx += 1;
                }
                None => break,
            }
        }
        if start_idx == lin.len() {
            if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                self.rt.local_cache.put_dentry(parent_ino, name.to_vec(), None);
            }
            return Ok(None);
        }

        let sub = &lin[start_idx..];
        let c = self.ensure_conn(conn)?;
        let resolved = if sub.len() == 1 {
            let (bid, max_seq) = sub[0];
            let query_seq = Self::effective_cache_seq(max_seq, quiescent_root).unwrap_or(u64::MAX);
            let row: Option<(u64, i8)> = c
                .exec_first(
                    "SELECT ino, file_type FROM dentries WHERE branch_id = :b AND parent_ino = :p AND name = :n AND seq <= :s ORDER BY seq DESC LIMIT 1",
                    params! {
                        "b" => bid,
                        "p" => parent_ino,
                        "n" => name,
                        "s" => query_seq,
                    },
                )
                .map_err(|_| EIO)?;
            if max_seq != u64::MAX || quiescent_root {
                self.rt
                    .shared_cache
                    .put_dentry(bid, query_seq, parent_ino, name.to_vec(), row);
            }
            match row {
                Some((ino, ft)) if ino != 0 => Some((ino, ft)),
                _ => None,
            }
        } else {
            let mut sql = String::with_capacity(sub.len() * 140);
            let mut vals: Vec<Value> = Vec::with_capacity(sub.len() * 4);
            for (i, &(bid, max_seq)) in sub.iter().enumerate() {
                if i > 0 {
                    sql.push_str(" UNION ALL ");
                }
                sql.push_str(&format!(
                    "(SELECT {} AS d, ino, file_type FROM dentries WHERE branch_id = ? AND parent_ino = ? AND name = ? AND seq <= ? ORDER BY seq DESC LIMIT 1)",
                    i
                ));
                vals.push(Value::UInt(bid));
                vals.push(Value::UInt(parent_ino));
                vals.push(Value::Bytes(name.to_vec()));
                vals.push(Value::UInt(max_seq));
            }
            let rows: Vec<(u64, u64, i8)> = c
                .exec(&sql, Params::Positional(vals))
                .map_err(|_| EIO)?;
            let mut by_depth: Vec<Option<(u64, i8)>> = vec![None; sub.len()];
            for (d, ino, ft) in rows {
                if (d as usize) < by_depth.len() {
                    by_depth[d as usize] = Some((ino, ft));
                }
            }
            for (i, &(bid, max_seq)) in sub.iter().enumerate() {
                if max_seq != u64::MAX {
                    self.rt
                        .shared_cache
                        .put_dentry(bid, max_seq, parent_ino, name.to_vec(), by_depth[i]);
                }
            }
            let mut winner = None;
            for entry in by_depth {
                if let Some((ino, ft)) = entry {
                    if ino != 0 {
                        winner = Some((ino, ft));
                    }
                    break;
                }
            }
            winner
        };

        if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
            self.rt
                .local_cache
                .put_dentry(parent_ino, name.to_vec(), resolved);
        }
        Ok(resolved)
    }

    pub(super) fn fetch_inode(&self, conn: &mut Option<PooledConn>, ino: u64) -> Result<Option<InodeMeta>, i32> {
        if let Ok(guard) = self.rt.dirty.lock() {
            if let Some(df) = guard.get(&ino) {
                return Ok(Some(df.meta.clone()));
            }
        }
        if let Ok(pm) = self.rt.pending_meta.lock() {
            if let Some((_, meta, _)) = pm.inodes.get(&ino) {
                return Ok(Some(meta.clone()));
            }
        }
        Ok(self.fetch_inode_cached(conn, ino)?.map(|c| c.meta))
    }

    pub(super) fn fetch_inode_cached(
        &self,
        conn: &mut Option<PooledConn>,
        ino: u64,
    ) -> Result<Option<CachedInode>, i32> {
        if let Ok(pm) = self.rt.pending_meta.lock() {
            if let Some((_, meta, inline_data)) = pm.inodes.get(&ino) {
                return Ok(Some(CachedInode {
                    meta: meta.clone(),
                    inline_data: inline_data.clone(),
                }));
            }
        }
        if let Some(hit) = self.rt.local_cache.get_inode(ino) {
            return Ok(Some(hit));
        }

        let hseq_before = self.rt.head_seq.load(Ordering::Acquire);
        let lin = self.query_lineage();
        let quiescent_root = self.rt.lineage.len() == 1 && hseq_before == 1;

        let mut start_idx = 0usize;
        while start_idx < lin.len() {
            let (bid, max_seq) = lin[start_idx];
            let Some(eff_seq) = Self::effective_cache_seq(max_seq, quiescent_root) else {
                break;
            };
            match self.rt.shared_cache.get_inode(bid, eff_seq, ino) {
                Some(Some(cached)) => {
                    if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                        self.rt.local_cache.put_inode(ino, cached.clone());
                    }
                    return Ok(Some(cached));
                }
                Some(None) => {
                    start_idx += 1;
                }
                None => break,
            }
        }
        if start_idx == lin.len() {
            return Ok(None);
        }

        let sub = &lin[start_idx..];
        let c = self.ensure_conn(conn)?;
        let result = if sub.len() == 1 {
            let (bid, max_seq) = sub[0];
            let query_seq = Self::effective_cache_seq(max_seq, quiescent_root).unwrap_or(u64::MAX);
            let row: Option<mysql::Row> = c
                .exec_first(
                    "SELECT ino, parent_ino, file_type, mode, uid, gid, size, atime, mtime, ctime, nlink, blob_id, inline_data FROM inodes WHERE branch_id = :b AND ino = :ino AND seq <= :s ORDER BY seq DESC LIMIT 1",
                    params! {
                        "b" => bid,
                        "ino" => ino,
                        "s" => query_seq,
                    },
                )
                .map_err(|_| EIO)?;
            let cached = if let Some(mut r) = row {
                let row_ino: u64 = r.take(0).ok_or(EIO)?;
                Some(parse_inode_row(&mut r, row_ino, 1)?)
            } else {
                None
            };
            if max_seq != u64::MAX || quiescent_root {
                self.rt
                    .shared_cache
                    .put_inode(bid, query_seq, ino, cached.clone());
            }
            cached
        } else {
            let mut sql = String::with_capacity(sub.len() * 210);
            let mut vals: Vec<Value> = Vec::with_capacity(sub.len() * 3);
            for (i, &(bid, max_seq)) in sub.iter().enumerate() {
                if i > 0 {
                    sql.push_str(" UNION ALL ");
                }
                sql.push_str(&format!(
                    "(SELECT {} AS d, ino, parent_ino, file_type, mode, uid, gid, size, atime, mtime, ctime, nlink, blob_id, inline_data FROM inodes WHERE branch_id = ? AND ino = ? AND seq <= ? ORDER BY seq DESC LIMIT 1)",
                    i
                ));
                vals.push(Value::UInt(bid));
                vals.push(Value::UInt(ino));
                vals.push(Value::UInt(max_seq));
            }
            let rows: Vec<mysql::Row> = c
                .exec(&sql, Params::Positional(vals))
                .map_err(|_| EIO)?;
            let mut by_depth: Vec<Option<CachedInode>> = vec![None; sub.len()];
            for mut r in rows {
                let d: u64 = r.take(0).ok_or(EIO)?;
                if (d as usize) >= by_depth.len() {
                    continue;
                }
                let row_ino: u64 = r.take(1).ok_or(EIO)?;
                by_depth[d as usize] = Some(parse_inode_row(&mut r, row_ino, 2)?);
            }
            for (i, &(bid, max_seq)) in sub.iter().enumerate() {
                if max_seq != u64::MAX {
                    self.rt
                        .shared_cache
                        .put_inode(bid, max_seq, ino, by_depth[i].clone());
                }
            }
            by_depth.into_iter().flatten().next()
        };

        if let Some(ref cached) = result {
            if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                self.rt.local_cache.put_inode(ino, cached.clone());
            }
        }
        Ok(result)
    }

    pub(super) fn fetch_inodes_batch(
        &self,
        conn: &mut Option<PooledConn>,
        inos: &[u64],
    ) -> Result<HashMap<u64, InodeMeta>, i32> {
        let mut out: HashMap<u64, InodeMeta> = HashMap::with_capacity(inos.len());
        let mut missing: Vec<u64> = Vec::new();
        {
            let dirty_guard = self.rt.dirty.lock().ok();
            let pm_guard = self.rt.pending_meta.lock().ok();
            for &ino in inos {
                if out.contains_key(&ino) {
                    continue;
                }
                if let Some(ref g) = dirty_guard {
                    if let Some(df) = g.get(&ino) {
                        out.insert(ino, df.meta.clone());
                        continue;
                    }
                }
                if let Some(ref pm) = pm_guard {
                    if let Some((_, meta, _)) = pm.inodes.get(&ino) {
                        out.insert(ino, meta.clone());
                        continue;
                    }
                }
                if let Some(hit) = self.rt.local_cache.get_inode(ino) {
                    out.insert(ino, hit.meta);
                    continue;
                }
                missing.push(ino);
            }
        }
        if missing.is_empty() {
            return Ok(out);
        }

        let hseq_before = self.rt.head_seq.load(Ordering::Acquire);
        let lin = self.query_lineage();
        let quiescent_root = self.rt.lineage.len() == 1 && hseq_before == 1;

        let mut remaining: Vec<u64> = Vec::new();
        for ino in missing {
            let mut resolved = false;
            let mut all_known_none = true;
            for &(bid, max_seq) in lin {
                let Some(eff_seq) = Self::effective_cache_seq(max_seq, quiescent_root) else {
                    all_known_none = false;
                    break;
                };
                match self.rt.shared_cache.get_inode(bid, eff_seq, ino) {
                    Some(Some(cached)) => {
                        if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                            self.rt.local_cache.put_inode(ino, cached.clone());
                        }
                        out.insert(ino, cached.meta);
                        resolved = true;
                        break;
                    }
                    Some(None) => continue,
                    None => {
                        all_known_none = false;
                        break;
                    }
                }
            }
            if !resolved && !all_known_none {
                remaining.push(ino);
            }
        }

        if remaining.is_empty() {
            return Ok(out);
        }

        remaining.sort_unstable();
        remaining.dedup();
        for &(bid, max_seq) in lin {
            if remaining.is_empty() {
                break;
            }
            let query_seq = Self::effective_cache_seq(max_seq, quiescent_root).unwrap_or(u64::MAX);
            let mut to_query: Vec<u64> = Vec::with_capacity(remaining.len());
            let mut skipped_none: Vec<u64> = Vec::new();
            for &ino in &remaining {
                if max_seq != u64::MAX || quiescent_root {
                    match self.rt.shared_cache.get_inode(bid, query_seq, ino) {
                        Some(Some(cached)) => {
                            if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                                self.rt.local_cache.put_inode(ino, cached.clone());
                            }
                            out.insert(ino, cached.meta);
                            continue;
                        }
                        Some(None) => {
                            skipped_none.push(ino);
                            continue;
                        }
                        None => {}
                    }
                }
                to_query.push(ino);
            }
            if to_query.is_empty() {
                remaining = skipped_none;
                continue;
            }
            let c = self.ensure_conn(conn)?;
            let mut found_here: HashMap<u64, (u64, CachedInode)> = HashMap::new();
            for chunk in to_query.chunks(128) {
                let mut sql = String::with_capacity(192 + chunk.len() * 12);
                let _ = write!(
                    sql,
                    "SELECT ino, seq, parent_ino, file_type, mode, uid, gid, size, atime, mtime, ctime, nlink, blob_id, inline_data FROM inodes WHERE branch_id = {} AND seq <= {} AND ino IN (",
                    bid, query_seq
                );
                for (i, &ino) in chunk.iter().enumerate() {
                    if i > 0 {
                        sql.push(',');
                    }
                    let _ = write!(sql, "{}", ino);
                }
                sql.push(')');
                let rows: Vec<mysql::Row> = c.query(&sql).map_err(|_| EIO)?;
                for mut r in rows {
                    let ino: u64 = r.take(0).ok_or(EIO)?;
                    let seq: u64 = r.take(1).ok_or(EIO)?;
                    if let Some((cur_seq, _)) = found_here.get(&ino) {
                        if seq <= *cur_seq {
                            continue;
                        }
                    }
                    found_here.insert(ino, (seq, parse_inode_row(&mut r, ino, 2)?));
                }
            }
            let mut still_missing = skipped_none;
            for ino in to_query {
                if let Some((_, cached)) = found_here.remove(&ino) {
                    if max_seq != u64::MAX || quiescent_root {
                        self.rt
                            .shared_cache
                            .put_inode(bid, query_seq, ino, Some(cached.clone()));
                    }
                    if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                        self.rt.local_cache.put_inode(ino, cached.clone());
                    }
                    out.insert(ino, cached.meta);
                } else {
                    if max_seq != u64::MAX || quiescent_root {
                        self.rt.shared_cache.put_inode(bid, query_seq, ino, None);
                    }
                    still_missing.push(ino);
                }
            }
            remaining = still_missing;
        }
        Ok(out)
    }

    pub(super) fn try_cold_preload_single_branch(
        &self,
        conn: &mut Option<PooledConn>,
        bid: u64,
        query_seq: u64,
        hseq_before: u64,
    ) {
        const MAX_PRELOAD_ROWS: usize = 1024;
        const MAX_PRELOAD_INLINE_BYTES: usize = 2 * 1024 * 1024;

        let Ok(c) = self.ensure_conn(conn) else {
            return;
        };
        let Ok(d_rows): Result<Vec<(u64, Vec<u8>, u64, u64, i8)>, _> = c.exec(
            "SELECT parent_ino, name, seq, ino, file_type FROM dentries WHERE branch_id = ? AND seq <= ? ORDER BY seq ASC LIMIT 1025",
            Params::Positional(vec![Value::UInt(bid), Value::UInt(query_seq)]),
        ) else {
            return;
        };
        if d_rows.is_empty() || d_rows.len() > MAX_PRELOAD_ROWS {
            return;
        }
        let Ok(i_rows): Result<Vec<mysql::Row>, _> = c.exec(
            "SELECT ino, seq, parent_ino, file_type, mode, uid, gid, size, atime, mtime, ctime, nlink, blob_id, inline_data FROM inodes WHERE branch_id = ? AND seq <= ? ORDER BY seq ASC LIMIT 1025",
            Params::Positional(vec![Value::UInt(bid), Value::UInt(query_seq)]),
        ) else {
            return;
        };
        if i_rows.len() > MAX_PRELOAD_ROWS {
            return;
        }

        // Reduce dentries in seq ASC order (latest wins; ino == 0 tombstone -> None)
        let mut best_dentries: HashMap<(u64, Vec<u8>), Option<(u64, i8)>> =
            HashMap::with_capacity(d_rows.len());
        for (parent_ino, name, _seq, ino, ft) in d_rows {
            let val = if ino == 0 { None } else { Some((ino, ft)) };
            best_dentries.insert((parent_ino, name), val);
        }

        // Reduce inodes in seq ASC order (latest wins)
        let mut best_inodes: HashMap<u64, CachedInode> = HashMap::with_capacity(i_rows.len());
        let mut total_inline = 0usize;
        for mut r in i_rows {
            let (Some(ino), Some(_seq)) = (r.take::<u64, _>(0), r.take::<u64, _>(1)) else {
                return;
            };
            let Ok(cached) = parse_inode_row(&mut r, ino, 2) else {
                return;
            };
            total_inline += cached.inline_data.as_ref().map_or(0, |d| d.len());
            if total_inline > MAX_PRELOAD_INLINE_BYTES {
                return;
            }
            best_inodes.insert(ino, cached);
        }

        if self.rt.head_seq.load(Ordering::Acquire) != hseq_before {
            return;
        }
        for ((p, n), v) in best_dentries {
            self.rt.local_cache.put_dentry(p, n, v);
        }
        for (ino, cached) in best_inodes {
            self.rt.local_cache.put_inode(ino, cached);
        }
    }

    pub(super) fn lookup_single_branch_joined(
        &self,
        conn: &mut Option<PooledConn>,
        parent_ino: u64,
        name: &[u8],
        bid: u64,
        max_seq: u64,
        quiescent_root: bool,
        hseq_before: u64,
    ) -> Result<Option<InodeMeta>, i32> {
        let query_seq = Self::effective_cache_seq(max_seq, quiescent_root).unwrap_or(u64::MAX);
        let c = self.ensure_conn(conn)?;
        let row: Option<mysql::Row> = c
            .exec_first(
                "SELECT d.ino, d.file_type, i.parent_ino, i.file_type, i.mode, i.uid, i.gid, i.size, i.atime, i.mtime, i.ctime, i.nlink, i.blob_id, i.inline_data \
                 FROM (SELECT ino, file_type FROM dentries WHERE branch_id = ? AND parent_ino = ? AND name = ? AND seq <= ? ORDER BY seq DESC LIMIT 1) d \
                 LEFT JOIN inodes i ON i.branch_id = ? AND i.ino = d.ino AND i.seq = (SELECT MAX(seq) FROM inodes WHERE branch_id = ? AND ino = d.ino AND seq <= ?)",
                Params::Positional(vec![
                    Value::UInt(bid),
                    Value::UInt(parent_ino),
                    Value::Bytes(name.to_vec()),
                    Value::UInt(query_seq),
                    Value::UInt(bid),
                    Value::UInt(bid),
                    Value::UInt(query_seq),
                ]),
            )
            .map_err(|_| EIO)?;

        let Some(mut r) = row else {
            if max_seq != u64::MAX || quiescent_root {
                self.rt
                    .shared_cache
                    .put_dentry(bid, query_seq, parent_ino, name.to_vec(), None);
            }
            if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                self.rt.local_cache.put_dentry(parent_ino, name.to_vec(), None);
            }
            return Ok(None);
        };

        let d_ino: u64 = r.take(0).ok_or(EIO)?;
        let d_ft: i8 = r.take(1).ok_or(EIO)?;
        if max_seq != u64::MAX || quiescent_root {
            self.rt.shared_cache.put_dentry(
                bid,
                query_seq,
                parent_ino,
                name.to_vec(),
                Some((d_ino, d_ft)),
            );
        }
        if d_ino == 0 {
            if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
                self.rt.local_cache.put_dentry(parent_ino, name.to_vec(), None);
            }
            return Ok(None);
        }
        if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
            self.rt
                .local_cache
                .put_dentry(parent_ino, name.to_vec(), Some((d_ino, d_ft)));
        }

        // Check dirty buffer first for mutable branch
        if let Ok(guard) = self.rt.dirty.lock() {
            if let Some(df) = guard.get(&d_ino) {
                return Ok(Some(df.meta.clone()));
            }
        }

        if matches!(r.as_ref(2), None | Some(Value::NULL)) {
            return Ok(None);
        }
        let cached = parse_inode_row(&mut r, d_ino, 2)?;
        let meta = cached.meta.clone();
        if max_seq != u64::MAX || quiescent_root {
            self.rt
                .shared_cache
                .put_inode(bid, query_seq, d_ino, Some(cached.clone()));
        }
        if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
            self.rt.local_cache.put_inode(d_ino, cached);
        }
        Ok(Some(meta))
    }

    pub(super) fn fetch_chunks_cached(
        &self,
        conn: &mut Option<PooledConn>,
        chunk_hashes: &[ChunkHash],
    ) -> Result<HashMap<ChunkHash, Arc<Vec<u8>>>, i32> {
        let mut out: HashMap<ChunkHash, Arc<Vec<u8>>> = HashMap::new();
        let mut missing: Vec<ChunkHash> = Vec::new();
        for &h in chunk_hashes {
            if h == ZERO_CHUNK_HASH || out.contains_key(&h) {
                continue;
            }
            if let Some(hit) = self.rt.shared_cache.get_chunk(&h) {
                out.insert(h, hit);
            } else {
                missing.push(h);
            }
        }
        if !missing.is_empty() {
            let c = self.ensure_conn(conn)?;
            let fetched = fetch_chunks_by_hashes(c, &missing)?;
            for (h, data) in fetched {
                let arc = Arc::new(data);
                self.rt.shared_cache.put_chunk(h, arc.clone());
                out.insert(h, arc);
            }
        }
        Ok(out)
    }

    pub(super) fn load_dirty_file_meta(
        &self,
        conn: &mut Option<PooledConn>,
        ino: u64,
    ) -> Result<DirtyFile, i32> {
        let Some(cached) = self.fetch_inode_cached(conn, ino)? else {
            return Err(ENOENT);
        };
        let meta = cached.meta;
        if meta.blob_id == 0 {
            let mut dirty_chunks = HashMap::new();
            if meta.size > 0 {
                let mut data = cached
                    .inline_data
                    .map(|a| (*a).clone())
                    .unwrap_or_default();
                data.resize(meta.size as usize, 0);
                populate_inline_dirty_chunks(&mut dirty_chunks, &data);
            }
            Ok(DirtyFile {
                meta,
                base_manifest: Vec::new(),
                dirty_chunks,
                pending_replaced_hashes: Vec::new(),
                dirty: false,
                open_handles: 1,
            })
        } else {
            let manifest =
                decode_manifest(cached.inline_data.as_deref().map_or(&[][..], |v| v.as_slice()));
            Ok(DirtyFile {
                meta,
                base_manifest: manifest,
                dirty_chunks: HashMap::new(),
                pending_replaced_hashes: Vec::new(),
                dirty: false,
                open_handles: 1,
            })
        }
    }

    pub(super) fn read_file_range(
        &self,
        conn: &mut Option<PooledConn>,
        ino: u64,
        offset: u64,
        size: u32,
    ) -> Result<Vec<u8>, i32> {
        let Some(cached) = self.fetch_inode_cached(conn, ino)? else {
            return Err(ENOENT);
        };
        let meta = &cached.meta;
        if offset >= meta.size || size == 0 {
            return Ok(Vec::new());
        }
        let read_len = ((meta.size - offset).min(size as u64)) as usize;
        if meta.blob_id == 0 {
            let mut out = vec![0u8; read_len];
            if let Some(ref data) = cached.inline_data {
                let off = offset as usize;
                if off < data.len() {
                    let avail = (data.len() - off).min(read_len);
                    out[..avail].copy_from_slice(&data[off..off + avail]);
                }
            }
            return Ok(out);
        }

        let manifest =
            decode_manifest(cached.inline_data.as_deref().map_or(&[][..], |v| v.as_slice()));
        let start_chunk = (offset as usize) / CHUNK_SIZE;
        let end_chunk = ((offset as usize) + read_len - 1) / CHUNK_SIZE;

        // Check if any requested chunk misses shared_cache; if so, prefetch up to PREFETCH_CHUNKS
        // contiguous chunks in 1 SQL RTT.
        let mut any_miss = false;
        for cidx in start_chunk..=end_chunk {
            if let Some(&h) = manifest.get(cidx) {
                if h != ZERO_CHUNK_HASH && self.rt.shared_cache.get_chunk(&h).is_none() {
                    any_miss = true;
                    break;
                }
            }
        }

        let fetch_end = if any_miss {
            (end_chunk + 1)
                .max((start_chunk + PREFETCH_CHUNKS).min(manifest.len()))
                .min(manifest.len())
        } else {
            (end_chunk + 1).min(manifest.len())
        };

        let mut needed_hashes: Vec<ChunkHash> =
            Vec::with_capacity(fetch_end.saturating_sub(start_chunk));
        for cidx in start_chunk..fetch_end {
            if let Some(&h) = manifest.get(cidx) {
                if h != ZERO_CHUNK_HASH {
                    needed_hashes.push(h);
                }
            }
        }
        let chunk_map = self.fetch_chunks_cached(conn, &needed_hashes)?;
        let mut out = vec![0u8; read_len];
        let req_start = offset as usize;
        let req_end = req_start + read_len;
        for cidx in start_chunk..=end_chunk {
            let h = manifest.get(cidx).copied().unwrap_or(ZERO_CHUNK_HASH);
            if h == ZERO_CHUNK_HASH {
                continue;
            }
            let Some(cdata) = chunk_map.get(&h) else {
                continue;
            };
            let c_start = cidx * CHUNK_SIZE;
            let c_end = c_start + cdata.len();
            let ov_start = req_start.max(c_start);
            let ov_end = req_end.min(c_end);
            if ov_start < ov_end {
                out[(ov_start - req_start)..(ov_end - req_start)]
                    .copy_from_slice(&cdata[(ov_start - c_start)..(ov_end - c_start)]);
            }
        }
        Ok(out)
    }

    pub(super) fn list_dir_entries(
        &self,
        conn: &mut Option<PooledConn>,
        dir_ino: u64,
    ) -> Result<Arc<Vec<(Vec<u8>, u64, i8)>>, i32> {
        let pending_overlay: Option<(bool, Vec<(Vec<u8>, u64, i8)>)> =
            if let Ok(pm) = self.rt.pending_meta.lock() {
                let is_created = pm.created_dirs.contains(&dir_ino);
                if pm.dirty_dirs.contains(&dir_ino) || is_created {
                    let mut ov = Vec::new();
                    for ((p, name), &(_, ino, ft)) in &pm.dentries {
                        if *p == dir_ino {
                            ov.push((name.clone(), ino, ft));
                        }
                    }
                    Some((is_created, ov))
                } else {
                    None
                }
            } else {
                None
            };

        if let Some((true, ov)) = pending_overlay {
            let mut out: Vec<(Vec<u8>, u64, i8)> =
                ov.into_iter().filter(|(_, ino, _)| *ino != 0).collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            return Ok(Arc::new(out));
        }

        if pending_overlay.is_none() {
            if let Some(cached) = self.rt.local_cache.get_dir_entries(dir_ino) {
                return Ok(cached);
            }
        }
        let hseq_before = self.rt.head_seq.load(Ordering::Acquire);
        let lin = self.query_lineage();
        let c = self.ensure_conn(conn)?;
        let out = if lin.len() == 1 {
            let (bid, max_seq) = lin[0];
            let rows: Vec<(Vec<u8>, u64, i8)> = c
                .exec(
                    "SELECT name, ino, file_type FROM dentries WHERE branch_id = :b AND parent_ino = :p AND seq <= :s ORDER BY name ASC, seq DESC",
                    params! {
                        "b" => bid,
                        "p" => dir_ino,
                        "s" => max_seq,
                    },
                )
                .map_err(|_| EIO)?;
            let mut out: Vec<(Vec<u8>, u64, i8)> = Vec::new();
            let mut last_name: Option<Vec<u8>> = None;
            for (name, ino, ft) in rows {
                if last_name.as_deref() == Some(name.as_slice()) {
                    continue;
                }
                last_name = Some(name.clone());
                if ino != 0 {
                    out.push((name, ino, ft));
                }
            }
            out
        } else {
            let mut sql = String::from("SELECT branch_id, name, seq, ino, file_type FROM dentries WHERE ");
            let mut vals: Vec<Value> = Vec::with_capacity(lin.len() * 3);
            let mut depth_map: HashMap<u64, usize> = HashMap::with_capacity(lin.len());
            for (i, &(bid, max_seq)) in lin.iter().enumerate() {
                if i > 0 {
                    sql.push_str(" OR ");
                }
                sql.push_str("(branch_id = ? AND parent_ino = ? AND seq <= ?)");
                vals.push(Value::UInt(bid));
                vals.push(Value::UInt(dir_ino));
                vals.push(Value::UInt(max_seq));
                depth_map.insert(bid, i);
            }

            let rows: Vec<(u64, Vec<u8>, u64, u64, i8)> = c
                .exec(&sql, Params::Positional(vals))
                .map_err(|_| EIO)?;
            // For each name, keep (smallest depth, largest seq)
            let mut best: HashMap<Vec<u8>, (usize, u64, u64, i8)> = HashMap::new();
            for (bid, name, seq, ino, ft) in rows {
                let Some(&depth) = depth_map.get(&bid) else {
                    continue;
                };
                match best.get_mut(&name) {
                    Some(cur) => {
                        if depth < cur.0 || (depth == cur.0 && seq > cur.1) {
                            *cur = (depth, seq, ino, ft);
                        }
                    }
                    None => {
                        best.insert(name, (depth, seq, ino, ft));
                    }
                }
            }
            let mut out: Vec<(Vec<u8>, u64, i8)> = best
                .into_iter()
                .filter(|(_, (_, _, ino, _))| *ino != 0)
                .map(|(n, (_, _, ino, ft))| (n, ino, ft))
                .collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        };

        if let Some((_, ov)) = pending_overlay {
            let mut map: HashMap<Vec<u8>, (u64, i8)> =
                out.into_iter().map(|(n, ino, ft)| (n, (ino, ft))).collect();
            for (name, ino, ft) in ov {
                if ino == 0 {
                    map.remove(&name);
                } else {
                    map.insert(name, (ino, ft));
                }
            }
            let mut merged: Vec<(Vec<u8>, u64, i8)> =
                map.into_iter().map(|(n, (ino, ft))| (n, ino, ft)).collect();
            merged.sort_by(|a, b| a.0.cmp(&b.0));
            return Ok(Arc::new(merged));
        }

        let arc = Arc::new(out);
        if self.rt.head_seq.load(Ordering::Acquire) == hseq_before {
            self.rt.local_cache.put_dir_entries(dir_ino, arc.clone());
        }
        Ok(arc)
    }

    pub(super) fn adjust_dir_nlink_pending(
        &self,
        conn: &mut Option<PooledConn>,
        dir_ino: u64,
        seq: u64,
        delta: i32,
        now: i64,
    ) -> Result<(), i32> {
        if delta == 0 {
            return Ok(());
        }
        if let Some(mut meta) = self.fetch_inode(conn, dir_ino)? {
            if meta.file_type == 1 {
                if delta > 0 {
                    meta.nlink = meta.nlink.saturating_add(delta as u32);
                } else {
                    meta.nlink = meta.nlink.saturating_sub((-delta) as u32).max(2);
                }
                meta.mtime = now;
                meta.ctime = now;
                if let Ok(mut pm) = self.rt.pending_meta.lock() {
                    pm.record_inode(seq, meta, None);
                }
                self.rt.local_cache.invalidate_inode(dir_ino);
            }
        }
        Ok(())
    }

    pub(super) fn try_gc_unlinked_inode(&self, conn: &mut Option<PooledConn>, ino: u64) {
        if !self
            .rt
            .shared_cache
            .has_exclusive_for_inode(self.rt.branch_id, ino)
        {
            return;
        }
        let Ok(c) = self.ensure_conn(conn) else {
            return;
        };
        let _write_gc = self.rt.shared_cache.write_gc_guard();
        let max_child_snap_seq =
            get_or_load_max_child_snap(c, self.rt.branch_id, &self.rt.shared_cache).unwrap_or(0);
        let claimed = self.rt.shared_cache.claim_exclusive_chunks_for_inode(
            self.rt.branch_id,
            ino,
            max_child_snap_seq,
        );
        if !claimed.is_empty() {
            let _ = prune_exclusive_chunks_db(c, self.rt.branch_id, &claimed);
        }
    }

    pub(super) fn flush_ino(&self, ino: u64, remove_if_unused: bool) -> Result<(), i32> {
        let mut guard = self.rt.dirty.lock().map_err(|_| EIO)?;
        let Some(df) = guard.get_mut(&ino) else {
            return Ok(());
        };
        if df.dirty {
            let mut conn = self.conn()?;
            let seq = self.rt.alloc_seq();
            persist_dirty_file(
                &mut conn,
                self.rt.branch_id,
                seq,
                df,
                &self.rt.shared_cache,
            )
            .map_err(|_| EIO)?;
            self.rt.local_cache.invalidate_inode(ino);
        }
        if remove_if_unused && df.open_handles == 0 {
            guard.remove(&ino);
        }
        Ok(())
    }
}
