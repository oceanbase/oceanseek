use crate::db::{self, now_secs, ChunkHash, Lineage};
use crate::import::INLINE_THRESHOLD;
use anyhow::Result;
use mysql::prelude::*;
use mysql::{Pool, PooledConn};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as FmtWrite;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::cache::{CachedInode, InodeMeta, LocalReadCache, SharedReadCache};
use super::persist::{
    assemble_inline_bytes, persist_dirty_file, persist_dirty_file_with_meta,
    populate_inline_dirty_chunks,
};

#[derive(Clone, Debug)]
pub struct DirtyFile {
    pub meta: InodeMeta,
    pub base_manifest: Vec<ChunkHash>,
    pub dirty_chunks: HashMap<u32, Vec<u8>>,
    pub pending_replaced_hashes: Vec<ChunkHash>,
    pub dirty: bool,
    pub open_handles: usize,
}

pub type DirtyMap = Arc<Mutex<HashMap<u64, DirtyFile>>>;

/// Write-behind metadata overlay for un-flushed dentries and metadata-only inodes.
/// Flushed atomically in `BranchRuntime::flush_all()` via a single SQL transaction.
#[derive(Default)]
pub struct PendingMeta {
    /// Latest `(seq, ino, file_type)` for `(parent_ino, name)`. `ino == 0` is a tombstone.
    pub dentries: HashMap<(u64, Vec<u8>), (u64, u64, i8)>,
    /// Ordered log of `(parent_ino, name, seq, ino, file_type)` preserving every update
    /// (e.g. delete + recreate of the same name before flush).
    pub dentry_log: Vec<(u64, Vec<u8>, u64, u64, i8)>,
    /// Latest `(seq, meta, uncompressed_inline_data)` per `ino`.
    pub inodes: HashMap<u64, (u64, InodeMeta, Option<Arc<Vec<u8>>>)>,
    /// Directories whose child set has pending changes in `dentries`.
    pub dirty_dirs: HashSet<u64>,
    /// Directories created in `pending_meta` that have never been persisted to DB yet.
    pub created_dirs: HashSet<u64>,
}

pub struct PendingMetaBatch {
    pub dentries: HashMap<(u64, Vec<u8>), (u64, u64, i8)>,
    pub dentry_log: Vec<(u64, Vec<u8>, u64, u64, i8)>,
    pub inodes: HashMap<u64, (u64, InodeMeta, Option<Arc<Vec<u8>>>)>,
    pub dirty_dirs: HashSet<u64>,
    pub created_dirs: HashSet<u64>,
}

impl PendingMeta {
    pub fn record_dentry(&mut self, parent_ino: u64, name: Vec<u8>, seq: u64, ino: u64, ft: i8) {
        self.dentries.insert((parent_ino, name.clone()), (seq, ino, ft));
        self.dentry_log.push((parent_ino, name, seq, ino, ft));
        self.dirty_dirs.insert(parent_ino);
    }

    pub fn record_inode(
        &mut self,
        seq: u64,
        meta: InodeMeta,
        inline_data: Option<Arc<Vec<u8>>>,
    ) {
        self.inodes.insert(meta.ino, (seq, meta, inline_data));
    }

    pub fn is_empty(&self) -> bool {
        self.dentry_log.is_empty() && self.inodes.is_empty()
    }

    pub fn should_auto_flush(&self) -> bool {
        self.dentry_log.len() >= 1024 || self.inodes.len() >= 1024
    }

    pub fn take_batch(&mut self) -> PendingMetaBatch {
        PendingMetaBatch {
            dentries: std::mem::take(&mut self.dentries),
            dentry_log: std::mem::take(&mut self.dentry_log),
            inodes: std::mem::take(&mut self.inodes),
            dirty_dirs: std::mem::take(&mut self.dirty_dirs),
            created_dirs: std::mem::take(&mut self.created_dirs),
        }
    }

    pub fn restore_batch(&mut self, batch: PendingMetaBatch) {
        // Re-insert older drained entries only where no newer write superseded them.
        for (k, v) in batch.dentries {
            self.dentries.entry(k).or_insert(v);
        }
        let mut combined = batch.dentry_log;
        combined.append(&mut self.dentry_log);
        self.dentry_log = combined;
        for (ino, v) in batch.inodes {
            match self.inodes.get(&ino) {
                Some((cur_seq, _, _)) if *cur_seq >= v.0 => {}
                _ => {
                    self.inodes.insert(ino, v);
                }
            }
        }
        self.dirty_dirs.extend(batch.dirty_dirs);
        self.created_dirs.extend(batch.created_dirs);
    }
}

type PreparedInode<'a> = (u64, u64, &'a InodeMeta, Option<Vec<u8>>, Option<Arc<Vec<u8>>>);

fn prepare_pending_inodes<'a>(
    batch: &'a PendingMetaBatch,
    flushed_dirty_seqs: &HashMap<u64, u64>,
) -> Vec<PreparedInode<'a>> {
    let mut inodes_to_insert: Vec<PreparedInode<'a>> = Vec::with_capacity(batch.inodes.len());
    for (&ino, (seq, meta, inline_data)) in &batch.inodes {
        if let Some(&fseq) = flushed_dirty_seqs.get(&ino) {
            if *seq <= fseq {
                continue;
            }
        }
        let encoded = if meta.file_type == 2 && meta.blob_id == 0 {
            inline_data.as_deref().map(|v| {
                if v.is_empty() {
                    Vec::new()
                } else {
                    db::compress_payload(v)
                }
            })
        } else {
            inline_data.as_deref().cloned()
        };
        inodes_to_insert.push((ino, *seq, meta, encoded, inline_data.clone()));
    }
    inodes_to_insert.sort_unstable_by_key(|(_, seq, _, _, _)| *seq);
    inodes_to_insert
}

fn to_cached_inodes(inodes: Vec<PreparedInode<'_>>) -> Vec<(u64, u64, CachedInode)> {
    inodes
        .into_iter()
        .map(|(ino, seq, meta, _, inline_data)| {
            (
                ino,
                seq,
                CachedInode {
                    meta: meta.clone(),
                    inline_data,
                },
            )
        })
        .collect()
}

fn append_inodes_sql(sql: &mut String, branch_id: u64, chunk: &[PreparedInode<'_>]) {
    sql.push_str(db::INODES_INSERT_PREFIX);
    for (i, (ino, seq, meta, encoded, _)) in chunk.iter().enumerate() {
        if i > 0 {
            sql.push(',');
        }
        let _ = write!(
            sql,
            "({},{},{},{},{},{},{},{},{},{},{},{},{},{},",
            branch_id,
            *ino,
            *seq,
            meta.parent_ino,
            meta.file_type,
            meta.mode,
            meta.uid,
            meta.gid,
            meta.size,
            meta.atime,
            meta.mtime,
            meta.ctime,
            meta.nlink,
            meta.blob_id,
        );
        match encoded {
            Some(bytes) => db::append_hex_bytes(sql, bytes),
            None => sql.push_str("NULL"),
        }
        sql.push(')');
    }
}

fn append_dentries_sql(sql: &mut String, branch_id: u64, chunk: &[(u64, Vec<u8>, u64, u64, i8)]) {
    sql.push_str(db::DENTRIES_INSERT_PREFIX);
    for (i, (parent_ino, name, seq, ino, ft)) in chunk.iter().enumerate() {
        if i > 0 {
            sql.push(',');
        }
        let _ = write!(sql, "({},{},", branch_id, *parent_ino);
        db::append_hex_bytes(sql, name);
        let _ = write!(sql, ",{},{},{})", *seq, *ino, *ft);
    }
}

fn exec_pending_meta_stmts(
    conn: &mut PooledConn,
    branch_id: u64,
    inodes_to_insert: &[PreparedInode<'_>],
    dentry_log: &[(u64, Vec<u8>, u64, u64, i8)],
    hseq: u64,
    nino: u64,
) -> Result<()> {
    for chunk in inodes_to_insert.chunks(256) {
        let mut sql = String::with_capacity(192 + chunk.len() * 128);
        append_inodes_sql(&mut sql, branch_id, chunk);
        conn.query_drop(&sql)?;
    }
    for chunk in dentry_log.chunks(512) {
        let mut sql = String::with_capacity(128 + chunk.len() * 64);
        append_dentries_sql(&mut sql, branch_id, chunk);
        conn.query_drop(&sql)?;
    }
    db::update_branch_head(conn, branch_id, hseq, nino)?;
    Ok(())
}

pub(super) fn write_pending_meta_in_tx(
    conn: &mut PooledConn,
    branch_id: u64,
    batch: &PendingMetaBatch,
    flushed_dirty_seqs: &HashMap<u64, u64>,
    hseq: u64,
    nino: u64,
) -> Result<Vec<(u64, u64, CachedInode)>> {
    let inodes_to_insert = prepare_pending_inodes(batch, flushed_dirty_seqs);
    exec_pending_meta_stmts(
        conn,
        branch_id,
        &inodes_to_insert,
        &batch.dentry_log,
        hseq,
        nino,
    )?;
    Ok(to_cached_inodes(inodes_to_insert))
}

pub(super) fn flush_pending_meta_tx(
    conn: &mut PooledConn,
    branch_id: u64,
    batch: &PendingMetaBatch,
    flushed_dirty_seqs: &HashMap<u64, u64>,
    hseq: u64,
    nino: u64,
) -> Result<Vec<(u64, u64, CachedInode)>> {
    let inodes_to_insert = prepare_pending_inodes(batch, flushed_dirty_seqs);
    let total_inline_bytes: usize = inodes_to_insert
        .iter()
        .map(|(_, _, _, enc, _)| enc.as_deref().map_or(0, |v| v.len()))
        .sum();
    let use_single_rtt = inodes_to_insert.len() <= 256
        && batch.dentry_log.len() <= 512
        && total_inline_bytes <= 256 * 1024;

    if use_single_rtt {
        let dentry_name_bytes: usize = batch.dentry_log.iter().map(|(_, n, _, _, _)| n.len()).sum();
        let mut sql = String::with_capacity(
            256 + inodes_to_insert.len() * 96
                + total_inline_bytes * 2
                + batch.dentry_log.len() * 48
                + dentry_name_bytes * 2,
        );
        sql.push_str("START TRANSACTION");
        if !inodes_to_insert.is_empty() {
            sql.push(';');
            append_inodes_sql(&mut sql, branch_id, &inodes_to_insert);
        }
        if !batch.dentry_log.is_empty() {
            sql.push(';');
            append_dentries_sql(&mut sql, branch_id, &batch.dentry_log);
        }
        let _ = write!(
            sql,
            ";UPDATE branches SET head_seq = {}, next_ino = {} WHERE branch_id = {};COMMIT",
            hseq, nino, branch_id
        );
        db::exec_multi_tx(conn, &sql)?;
        return Ok(to_cached_inodes(inodes_to_insert));
    }

    conn.query_drop("START TRANSACTION")?;
    match exec_pending_meta_stmts(
        conn,
        branch_id,
        &inodes_to_insert,
        &batch.dentry_log,
        hseq,
        nino,
    ) {
        Ok(()) => {
            conn.query_drop("COMMIT")?;
            Ok(to_cached_inodes(inodes_to_insert))
        }
        Err(e) => {
            let _ = conn.query_drop("ROLLBACK");
            Err(e)
        }
    }
}

#[derive(Clone)]
pub struct BranchRuntime {
    pub pool: Pool,
    pub branch_id: u64,
    pub lineage: Lineage,
    pub head_seq: Arc<AtomicU64>,
    pub persisted_head_seq: Arc<AtomicU64>,
    pub next_ino: Arc<AtomicU64>,
    pub persisted_next_ino: Arc<AtomicU64>,
    pub has_local_writes: Arc<AtomicBool>,
    pub dirty: DirtyMap,
    pub pending_meta: Arc<Mutex<PendingMeta>>,
    pub shared_cache: Arc<SharedReadCache>,
    pub local_cache: Arc<LocalReadCache>,
    pub cold_preloaded: Arc<AtomicBool>,
}

impl BranchRuntime {
    pub fn alloc_seq(&self) -> u64 {
        self.has_local_writes.store(true, Ordering::SeqCst);
        self.head_seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn alloc_ino(&self) -> u64 {
        self.next_ino.fetch_add(1, Ordering::SeqCst)
    }

    fn take_pending_batch(
        &self,
        inline_dirty_rows: &mut Vec<(u64, InodeMeta, Option<Arc<Vec<u8>>>)>,
    ) -> Result<Option<PendingMetaBatch>> {
        let mut pm = self
            .pending_meta
            .lock()
            .map_err(|_| anyhow::anyhow!("pending_meta lock poisoned"))?;
        if pm.is_empty() && inline_dirty_rows.is_empty() {
            return Ok(None);
        }
        let mut batch = pm.take_batch();
        for (seq, meta, inline_data) in inline_dirty_rows.drain(..) {
            let ino = meta.ino;
            match batch.inodes.get(&ino) {
                Some((cur_seq, _, _)) if *cur_seq >= seq => {}
                _ => {
                    batch.inodes.insert(ino, (seq, meta, inline_data));
                }
            }
        }
        Ok(Some(batch))
    }

    fn record_flushed_meta(
        &self,
        flushed_inodes: Vec<(u64, u64, CachedInode)>,
        dentry_log: &[(u64, Vec<u8>, u64, u64, i8)],
        hseq: u64,
        nino: u64,
    ) {
        for (ino, seq, cached) in flushed_inodes {
            self.shared_cache
                .record_inode(self.branch_id, ino, seq, cached);
        }
        for (parent_ino, name, seq, ino, ft) in dentry_log {
            self.shared_cache.record_dentry(
                self.branch_id,
                *parent_ino,
                name.clone(),
                *seq,
                *ino,
                *ft,
            );
        }
        self.persisted_head_seq.store(hseq, Ordering::SeqCst);
        self.persisted_next_ino.store(nino, Ordering::SeqCst);
    }

    pub fn flush_all(&self) -> Result<(u64, u64)> {
        let mut conn: Option<PooledConn> = None;
        let mut flushed_dirty_seqs: HashMap<u64, u64> = HashMap::new();
        let mut inline_dirty_rows: Vec<(u64, InodeMeta, Option<Arc<Vec<u8>>>)> = Vec::new();
        let mut folded_batch: Option<PendingMetaBatch> = None;
        let mut folded_meta_committed = false;
        let now = now_secs();
        {
            let mut guard = self
                .dirty
                .lock()
                .map_err(|_| anyhow::anyhow!("dirty lock poisoned"))?;
            let mut non_inline_inos: Vec<u64> = Vec::new();
            for (&ino, df) in guard.iter_mut() {
                if df.dirty {
                    let file_size = df.meta.size as usize;
                    if file_size <= INLINE_THRESHOLD
                        && df.base_manifest.is_empty()
                        && df.pending_replaced_hashes.is_empty()
                    {
                        let inline_buf = assemble_inline_bytes(None, &self.shared_cache, df)?;
                        df.meta.blob_id = 0;
                        df.meta.ctime = now;
                        let seq = self.alloc_seq();
                        let arc = Arc::new(inline_buf);
                        inline_dirty_rows.push((seq, df.meta.clone(), Some(arc.clone())));
                        populate_inline_dirty_chunks(&mut df.dirty_chunks, arc.as_slice());
                        df.dirty = false;
                        self.local_cache.invalidate_inode(ino);
                    } else {
                        non_inline_inos.push(ino);
                    }
                }
            }
            let total_non_inline = non_inline_inos.len();
            for (idx, ino) in non_inline_inos.into_iter().enumerate() {
                let Some(df) = guard.get_mut(&ino) else {
                    continue;
                };
                let c = match conn.as_mut() {
                    Some(c) => c,
                    None => conn.insert(self.pool.get_conn()?),
                };
                let seq = self.alloc_seq();
                if idx + 1 == total_non_inline {
                    // Coalesce pending_meta + inline dirty rows into the last chunked file's tx
                    // to avoid a 2nd sequential Raft commit on fsync/fork/unmount.
                    if let Some(batch) = self.take_pending_batch(&mut inline_dirty_rows)? {
                        flushed_dirty_seqs.insert(ino, seq);
                        let hseq = self.head_seq.load(Ordering::SeqCst);
                        let nino = self.next_ino.load(Ordering::SeqCst);
                        match persist_dirty_file_with_meta(
                            c,
                            self.branch_id,
                            seq,
                            df,
                            &self.shared_cache,
                            Some((&batch, &flushed_dirty_seqs, hseq, nino)),
                        ) {
                            Ok(Some(flushed_inodes)) => {
                                self.local_cache.invalidate_inode(ino);
                                self.record_flushed_meta(
                                    flushed_inodes,
                                    &batch.dentry_log,
                                    hseq,
                                    nino,
                                );
                                folded_meta_committed = true;
                            }
                            Ok(None) => {
                                self.local_cache.invalidate_inode(ino);
                                folded_batch = Some(batch);
                            }
                            Err(e) => {
                                if let Ok(mut pm) = self.pending_meta.lock() {
                                    pm.restore_batch(batch);
                                }
                                return Err(e);
                            }
                        }
                    } else {
                        persist_dirty_file(c, self.branch_id, seq, df, &self.shared_cache)?;
                        flushed_dirty_seqs.insert(ino, seq);
                        self.local_cache.invalidate_inode(ino);
                    }
                } else {
                    persist_dirty_file(c, self.branch_id, seq, df, &self.shared_cache)?;
                    flushed_dirty_seqs.insert(ino, seq);
                    self.local_cache.invalidate_inode(ino);
                }
            }
            guard.retain(|_, df| df.dirty || df.open_handles > 0);
        }

        let batch = if folded_meta_committed {
            None
        } else if let Some(b) = folded_batch {
            Some(b)
        } else {
            self.take_pending_batch(&mut inline_dirty_rows)?
        };

        let hseq = self.head_seq.load(Ordering::SeqCst);
        let nino = self.next_ino.load(Ordering::SeqCst);

        if let Some(batch) = batch {
            let c = match conn.as_mut() {
                Some(c) => c,
                None => conn.insert(self.pool.get_conn()?),
            };
            match flush_pending_meta_tx(c, self.branch_id, &batch, &flushed_dirty_seqs, hseq, nino) {
                Ok(flushed_inodes) => {
                    self.record_flushed_meta(flushed_inodes, &batch.dentry_log, hseq, nino);
                }
                Err(e) => {
                    if let Ok(mut pm) = self.pending_meta.lock() {
                        pm.restore_batch(batch);
                    }
                    return Err(e);
                }
            }
        } else if hseq != self.persisted_head_seq.load(Ordering::SeqCst)
            || nino != self.persisted_next_ino.load(Ordering::SeqCst)
        {
            let c = match conn.as_mut() {
                Some(c) => c,
                None => conn.insert(self.pool.get_conn()?),
            };
            db::update_branch_head(c, self.branch_id, hseq, nino)?;
            self.persisted_head_seq.store(hseq, Ordering::SeqCst);
            self.persisted_next_ino.store(nino, Ordering::SeqCst);
        }
        Ok((hseq, nino))
    }

    pub fn maybe_flush_pending(&self) -> Result<()> {
        let should = self
            .pending_meta
            .lock()
            .map(|pm| pm.should_auto_flush())
            .unwrap_or(false);
        if should {
            self.flush_all()?;
        }
        Ok(())
    }
}
