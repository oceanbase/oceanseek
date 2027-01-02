use crate::db::{self, BranchRecord, ChunkHash, ZERO_CHUNK_HASH};
use crate::fs::{CachedInode, InodeMeta, SharedReadCache};
use anyhow::{bail, Context, Result};
use mysql::prelude::*;
use mysql::{Params, Pool, PooledConn, Value};
use std::collections::{HashSet, VecDeque};
use std::fmt::Write as FmtWrite;
use std::fs::{self, File};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use walkdir::WalkDir;

pub const INLINE_THRESHOLD: usize = 64 * 1024; // 64 KiB
pub const CHUNK_SIZE: usize = 16 * 1024; // 16 KiB CoW granularity

const PREP_WORKERS: usize = 4;
const META_DB_WORKERS: usize = 4;
const META_OVERFLOW_BACKLOG: usize = 6; // Keep small imports on 1 conn / 1 Raft commit; scale up to META_DB_WORKERS on backlog
const CHUNK_DB_WORKERS: usize = 4;
const PREP_QUEUE_CAP: usize = 32; // Bounds concurrent open File fds (<= 32 + PREP_WORKERS + 1) to prevent EMFILE
const META_QUEUE_CAP: usize = 128;
const CHUNKS_PER_PREP_JOB: u32 = 128; // 128 x 16 KiB = 2 MiB per prep slice
const CHUNK_BATCH_MAX_CHUNKS: usize = 128;
const CHUNK_BATCH_MAX_BYTES: usize = 2 * 1024 * 1024 + 32 * 1024; // ~2 MiB (128 raw 16 KiB chunks; 4 workers x 2 MiB -> < 38 MiB TxShare trigger)
const SMALL_FILE_BATCH_MAX_FILES: usize = 256;
const SMALL_FILE_BATCH_MAX_BYTES: usize = 512 * 1024; // 512 KiB
const INODE_META_BATCH_SIZE: usize = 512;
const DENTRY_BATCH_SIZE: usize = 1000;
const TEXT_INODE_INLINE_LIMIT: usize = 256 * 1024;
const META_TX_COMMIT_BYTES: usize = 3 * 1024 * 1024; // Flush metadata tx every ~3 MiB (4 meta x 3 MiB + 4 chunk x 2 MiB << 38 MiB TxShare)
const META_TX_COMMIT_ROWS: usize = 5000;
const BRANCH_CHUNKS_TX_ROWS: usize = 10_000;

pub fn encode_manifest(chunks: &[ChunkHash]) -> Vec<u8> {
    let mut out = Vec::with_capacity(chunks.len() * 16);
    for h in chunks {
        out.extend_from_slice(h);
    }
    out
}

pub fn decode_manifest(bytes: &[u8]) -> Vec<ChunkHash> {
    bytes
        .chunks_exact(16)
        .map(|chunk| {
            let mut arr = [0u8; 16];
            arr.copy_from_slice(chunk);
            arr
        })
        .collect()
}

struct InodeRow {
    ino: u64,
    parent_ino: u64,
    file_type: i8,
    mode: u32,
    uid: u32,
    gid: u32,
    size: u64,
    atime: i64,
    mtime: i64,
    ctime: i64,
    nlink: u32,
    blob_id: u64,
    inline_data: Option<Vec<u8>>,
}

impl InodeRow {
    fn to_meta(&self) -> InodeMeta {
        InodeMeta {
            ino: self.ino,
            parent_ino: self.parent_ino,
            file_type: self.file_type,
            mode: self.mode,
            uid: self.uid,
            gid: self.gid,
            size: self.size,
            atime: self.atime,
            mtime: self.mtime,
            ctime: self.ctime,
            nlink: self.nlink,
            blob_id: self.blob_id,
        }
    }
}

struct PendingSmallFile {
    row: InodeRow,
    path: PathBuf,
}

/// `(parent_ino, name, ino, file_type)` — matches `SharedReadCache::seed_import_dentries_batch`
/// directly so we avoid cloning filenames or allocating a second dentry vector.
type DentryTuple = (u64, Vec<u8>, u64, i8);

struct LargeFileState {
    row: Mutex<Option<InodeRow>>,
    manifest: Mutex<Vec<ChunkHash>>,
    remaining_jobs: AtomicUsize,
}

struct ChunkRangeJob {
    file: Arc<File>,
    file_size: u64,
    start_chunk: u32,
    end_chunk: u32,
    file_state: Arc<LargeFileState>,
}

enum PrepItem {
    ChunkRange(ChunkRangeJob),
    SmallFileBatch(Vec<PendingSmallFile>),
}

struct ChunkBatchJob {
    branch_id: u64,
    bytes: usize,
    chunks: Vec<(ChunkHash, Vec<u8>)>,
    cache_chunks: Vec<(ChunkHash, Arc<Vec<u8>>)>,
}

enum MetaJob {
    RawSql {
        sql: String,
        rows: usize,
        bytes: usize,
    },
    InodesPrepared {
        branch_id: u64,
        rows: Vec<InodeRow>,
    },
}

struct QueueState<T> {
    items: VecDeque<T>,
    closed: bool,
    aborted: bool,
    overflow_activated: bool,
}

struct WorkQueue<T> {
    state: Mutex<QueueState<T>>,
    not_empty: Condvar,
    not_empty_overflow: Condvar,
    not_full: Condvar,
    soft_cap: usize,
    overflow_threshold: usize,
}

impl<T> WorkQueue<T> {
    fn new(soft_cap: usize) -> Self {
        Self::with_overflow(soft_cap, 0)
    }

    fn with_overflow(soft_cap: usize, overflow_threshold: usize) -> Self {
        Self {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                closed: false,
                aborted: false,
                overflow_activated: false,
            }),
            not_empty: Condvar::new(),
            not_empty_overflow: Condvar::new(),
            not_full: Condvar::new(),
            soft_cap,
            overflow_threshold,
        }
    }

    fn push(&self, item: T, bounded: bool) -> bool {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if bounded && self.soft_cap > 0 {
            while !st.aborted && st.items.len() >= self.soft_cap {
                st = self
                    .not_full
                    .wait(st)
                    .unwrap_or_else(|e| e.into_inner());
            }
        }
        if st.aborted {
            return false;
        }
        st.items.push_back(item);
        let len = st.items.len();
        self.not_empty.notify_one();
        if self.overflow_threshold > 0 && len >= self.overflow_threshold {
            self.not_empty_overflow.notify_one();
        }
        true
    }

    fn pop(&self) -> Option<T> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.aborted {
                return None;
            }
            if let Some(item) = st.items.pop_front() {
                if self.soft_cap > 0 {
                    self.not_full.notify_one();
                }
                return Some(item);
            }
            if st.closed {
                return None;
            }
            st = self
                .not_empty
                .wait(st)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Waits until the queue has at least `min_backlog` items queued before popping
    /// and marking `overflow_activated = true`. Returns `None` if aborted or closed
    /// without reaching `min_backlog`.
    fn pop_overflow(&self, min_backlog: usize) -> Option<T> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.aborted {
                return None;
            }
            if st.items.len() >= min_backlog {
                if let Some(item) = st.items.pop_front() {
                    st.overflow_activated = true;
                    if self.soft_cap > 0 {
                        self.not_full.notify_one();
                    }
                    return Some(item);
                }
            }
            if st.closed {
                return None;
            }
            st = self
                .not_empty_overflow
                .wait(st)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    fn was_overflow_activated(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .overflow_activated
    }

    fn close(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.closed = true;
        self.not_empty.notify_all();
        self.not_empty_overflow.notify_all();
    }

    fn abort(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.aborted = true;
        self.not_empty.notify_all();
        self.not_empty_overflow.notify_all();
        self.not_full.notify_all();
    }

    fn is_aborted(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).aborted
    }
}

struct WorkerTx {
    conn: Option<PooledConn>,
    in_tx: bool,
    tx_bytes: usize,
    tx_rows: usize,
}

impl WorkerTx {
    fn new(conn: PooledConn) -> Self {
        Self {
            conn: Some(conn),
            in_tx: false,
            tx_bytes: 0,
            tx_rows: 0,
        }
    }

    fn conn_mut(&mut self) -> &mut PooledConn {
        self.conn.as_mut().expect("WorkerTx connection active")
    }

    fn begin(&mut self) -> Result<()> {
        if !self.in_tx {
            self.conn_mut()
                .query_drop("START TRANSACTION")
                .context("START TRANSACTION failed")?;
            self.in_tx = true;
        }
        Ok(())
    }

    fn record_and_maybe_commit(&mut self, bytes: usize, rows: usize) -> Result<()> {
        if !self.in_tx {
            return Ok(());
        }
        self.tx_bytes += bytes;
        self.tx_rows += rows;
        if self.tx_bytes >= META_TX_COMMIT_BYTES || self.tx_rows >= META_TX_COMMIT_ROWS {
            self.commit()?;
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        if self.in_tx {
            self.conn_mut().query_drop("COMMIT").context("COMMIT failed")?;
            self.in_tx = false;
            self.tx_bytes = 0;
            self.tx_rows = 0;
        }
        Ok(())
    }

    fn into_conn(mut self) -> Option<PooledConn> {
        debug_assert!(!self.in_tx);
        self.conn.take()
    }
}

impl Drop for WorkerTx {
    fn drop(&mut self) {
        if self.in_tx {
            if let Some(ref mut c) = self.conn {
                let _ = c.query_drop("ROLLBACK");
            }
            self.in_tx = false;
        }
    }
}

pub fn run_import(
    pool: &Pool,
    next_branch_id: &AtomicU64,
    shared_cache: &SharedReadCache,
    src_dir: &Path,
    branch_name: &str,
) -> Result<BranchRecord> {
    db::validate_branch_name(branch_name)?;
    if !src_dir.is_dir() {
        bail!("source path {:?} is not a directory", src_dir);
    }
    // Canonicalize the root path only, so a symlink to a directory is walked as root ino=1
    // while WalkDir::follow_links(false) still preserves all symlinks inside the tree.
    let root_dir = fs::canonicalize(src_dir)
        .with_context(|| format!("failed to canonicalize source dir {:?}", src_dir))?;

    let branch_id = next_branch_id.fetch_add(1, Ordering::SeqCst);
    shared_cache.register_new_branch(branch_id);
    let created_at = db::now_secs();
    let branch_chunk_hashes: Mutex<HashSet<ChunkHash>> = Mutex::new(HashSet::new());

    let gc_guard = shared_cache.read_gc_guard();
    let res = import_rows(
        pool,
        shared_cache,
        &branch_chunk_hashes,
        branch_id,
        branch_name,
        created_at,
        &root_dir,
    );
    match res {
        Ok(rec) => {
            drop(gc_guard);
            Ok(rec)
        }
        Err(e) => {
            drop(gc_guard);
            let _write_guard = shared_cache.write_gc_guard();
            shared_cache.evict_branch(branch_id);
            let extra_candidates: Vec<ChunkHash> = branch_chunk_hashes
                .into_inner()
                .unwrap_or_else(|e| e.into_inner())
                .into_iter()
                .collect();
            if let Ok(mut conn) = pool.get_conn() {
                if let Ok(deleted) =
                    db::cleanup_failed_import(&mut conn, branch_id, &extra_candidates)
                {
                    shared_cache.evict_deleted_chunks(&deleted);
                }
            }
            Err(e)
        }
    }
}

fn execute_meta_job(tx: &mut WorkerTx, job: MetaJob) -> Result<()> {
    match job {
        MetaJob::RawSql { sql, rows, bytes } => {
            tx.conn_mut().query_drop(&sql).with_context(|| {
                format!("metadata insert failed (rows={}, bytes={})", rows, bytes)
            })?;
            tx.record_and_maybe_commit(bytes, rows)?;
        }
        MetaJob::InodesPrepared { branch_id, rows } => {
            insert_inodes_prepared_fixed(tx, branch_id, rows)?;
        }
    }
    Ok(())
}

/// Seeds `SharedReadCache` with imported dentries while dentry tracking is active (`tracked_since == 0`).
/// Once `SharedReadCache` hits dentry capacity, `dentry_cache_full` is latched to `true` so
/// subsequent batches skip lock acquisitions.
fn seed_dentries_if_room(
    shared_cache: &SharedReadCache,
    dentry_cache_full: &AtomicBool,
    branch_id: u64,
    entries: &[DentryTuple],
) {
    if entries.is_empty() || dentry_cache_full.load(Ordering::Relaxed) {
        return;
    }
    if !shared_cache.seed_import_dentries_batch(branch_id, entries) {
        dentry_cache_full.store(true, Ordering::Relaxed);
    }
}

/// Seeds `SharedReadCache` with imported inodes while inode tracking is active (`tracked_since == 0`).
/// Kept separate from `dentry_cache_full` so hitting `SHARED_MAX_INLINE_BYTES` still allows
/// dentries to remain seeded when `SharedReadCache` tracks dentries and inodes independently.
fn seed_inodes_if_room(
    shared_cache: &SharedReadCache,
    inode_cache_full: &AtomicBool,
    branch_id: u64,
    entries: Vec<(u64, CachedInode)>,
) {
    if entries.is_empty() || inode_cache_full.load(Ordering::Relaxed) {
        return;
    }
    if !shared_cache.seed_import_inodes_batch(branch_id, entries) {
        inode_cache_full.store(true, Ordering::Relaxed);
    }
}

fn import_rows(
    pool: &Pool,
    shared_cache: &SharedReadCache,
    branch_chunk_hashes: &Mutex<HashSet<ChunkHash>>,
    branch_id: u64,
    branch_name: &str,
    created_at: i64,
    src_dir: &Path,
) -> Result<BranchRecord> {
    let cur_uid = unsafe { libc::geteuid() };
    let cur_gid = unsafe { libc::getegid() };

    let prep_queue: WorkQueue<PrepItem> = WorkQueue::new(PREP_QUEUE_CAP);
    let chunk_queue: WorkQueue<ChunkBatchJob> = WorkQueue::new(CHUNK_DB_WORKERS * 2);
    let meta_queue: WorkQueue<MetaJob> =
        WorkQueue::with_overflow(META_QUEUE_CAP, META_OVERFLOW_BACKLOG);

    // 1 walker + PREP_WORKERS prep threads can produce into meta_queue
    let active_meta_producers = AtomicUsize::new(1 + PREP_WORKERS);
    // PREP_WORKERS prep threads produce into chunk_queue
    let active_chunk_producers = AtomicUsize::new(PREP_WORKERS);

    let has_large_files = AtomicBool::new(false);
    let branch_inserted_inline = AtomicBool::new(false);
    let dentry_cache_full = AtomicBool::new(false);
    let inode_cache_full = AtomicBool::new(false);
    let final_next_ino = AtomicU64::new(1);
    let first_err: Mutex<Option<anyhow::Error>> = Mutex::new(None);
    let meta_conn_holder: Mutex<Option<PooledConn>> = Mutex::new(None);

    let finish_meta_producer = || {
        if active_meta_producers.fetch_sub(1, Ordering::AcqRel) == 1 {
            meta_queue.close();
        }
    };
    let finish_chunk_producer = || {
        if active_chunk_producers.fetch_sub(1, Ordering::AcqRel) == 1 {
            chunk_queue.close();
        }
    };

    let record_err = |e: anyhow::Error| {
        let mut g = first_err.lock().unwrap_or_else(|e| e.into_inner());
        if g.is_none() {
            *g = Some(e);
        }
        prep_queue.abort();
        chunk_queue.abort();
        meta_queue.abort();
    };

    let walk_res: Result<()> = std::thread::scope(|s| {
        // Stage 2a (Primary): Dedicated Metadata DB worker.
        // For small imports (no overflow workers activated, no large files), coalesces all
        // dentries + inodes + small files + `branches` into 1 single Raft commit!
        s.spawn(|| {
            let run = || -> Result<()> {
                let mut wtx: Option<WorkerTx> = None;
                while let Some(job) = meta_queue.pop() {
                    let tx = match wtx.as_mut() {
                        Some(tx) => tx,
                        None => wtx.insert(WorkerTx::new(pool.get_conn()?)),
                    };
                    tx.begin()?;
                    execute_meta_job(tx, job)?;
                }
                if let Some(mut tx) = wtx {
                    if !meta_queue.is_aborted()
                        && first_err.lock().unwrap_or_else(|e| e.into_inner()).is_none()
                    {
                        if !has_large_files.load(Ordering::Acquire)
                            && !meta_queue.was_overflow_activated()
                        {
                            let rec = BranchRecord {
                                branch_id,
                                name: branch_name.to_string(),
                                parent_id: 0,
                                parent_snap_seq: 0,
                                head_seq: 1,
                                next_ino: final_next_ino.load(Ordering::Acquire),
                                active: true,
                                created_at,
                            };
                            db::insert_branch(tx.conn_mut(), &rec)?;
                            tx.commit()?;
                            branch_inserted_inline.store(true, Ordering::Release);
                        } else {
                            tx.commit()?;
                            let mut holder =
                                meta_conn_holder.lock().unwrap_or_else(|e| e.into_inner());
                            if holder.is_none() {
                                *holder = tx.into_conn();
                            }
                        }
                    }
                    // On abort/error, drop `tx` without committing so WorkerTx::drop rolls back cleanly.
                }
                Ok(())
            };

            if let Err(e) = run() {
                record_err(e);
            }
        });

        // Stage 2a (Overflow): Lazily-activated Metadata DB workers for large / mixed imports.
        // Only grab a DB connection when `meta_queue` builds up >= META_OVERFLOW_BACKLOG jobs,
        // keeping small-project imports at 1 connection and 1 Raft commit while scaling up to
        // META_DB_WORKERS parallel connections for 2k–100k file imports.
        for _ in 1..META_DB_WORKERS {
            s.spawn(|| {
                let run = || -> Result<()> {
                    let first_job = match meta_queue.pop_overflow(META_OVERFLOW_BACKLOG) {
                        Some(job) => job,
                        None => return Ok(()),
                    };
                    let mut tx = WorkerTx::new(pool.get_conn()?);
                    tx.begin()?;
                    execute_meta_job(&mut tx, first_job)?;
                    while let Some(job) = meta_queue.pop() {
                        tx.begin()?;
                        execute_meta_job(&mut tx, job)?;
                    }
                    if !meta_queue.is_aborted()
                        && first_err.lock().unwrap_or_else(|e| e.into_inner()).is_none()
                    {
                        tx.commit()?;
                        let mut holder =
                            meta_conn_holder.lock().unwrap_or_else(|e| e.into_inner());
                        if holder.is_none() {
                            *holder = tx.into_conn();
                        }
                    }
                    // On abort/error, drop `tx` without committing so WorkerTx::drop rolls back cleanly.
                    Ok(())
                };

                if let Err(e) = run() {
                    record_err(e);
                }
            });
        }

        // Stage 2b: Dedicated autocommit CAS Chunk DB sender workers (lazily grab conn only when chunks arrive)
        for _ in 0..CHUNK_DB_WORKERS {
            s.spawn(|| {
                let run = || -> Result<()> {
                    let mut conn: Option<PooledConn> = None;
                    while let Some(job) = chunk_queue.pop() {
                        let c = match conn.as_mut() {
                            Some(c) => c,
                            None => conn.insert(pool.get_conn()?),
                        };
                        let mut remaining = job.chunks.len();
                        let mut iter = job.chunks.into_iter();
                        while remaining > 0 {
                            let take = (1usize << remaining.ilog2()).min(CHUNK_BATCH_MAX_CHUNKS);
                            let sql = db::chunk_insert_template(take);
                            let mut params: Vec<Value> = Vec::with_capacity(take * 2);
                            for (h, data) in iter.by_ref().take(take) {
                                params.push(Value::Bytes(h.to_vec()));
                                params.push(Value::Bytes(data));
                            }
                            c.exec_drop(sql, Params::Positional(params))
                                .with_context(|| {
                                    format!(
                                        "chunk insert failed (branch={}, chunks={}, bytes={})",
                                        job.branch_id, take, job.bytes
                                    )
                                })?;
                            remaining -= take;
                        }
                        shared_cache.mark_and_put_chunks(job.cache_chunks);
                    }
                    Ok(())
                };

                if let Err(e) = run() {
                    record_err(e);
                }
            });
        }

        // Stage 1b: Dedicated CPU/IO prep workers (disk read + XXH3-128 hash + CAS dedup + fast LZ4 + SQL/param build)
        for _ in 0..PREP_WORKERS {
            s.spawn(|| {
                let run = || -> Result<()> {
                    let mut chunk_acc = ChunkBatchAccumulator::new(branch_id, CHUNK_BATCH_MAX_BYTES);
                    let mut inode_acc = LargeInodeAccumulator::new(branch_id);
                    while let Some(item) = prep_queue.pop() {
                        match item {
                            PrepItem::ChunkRange(job) => {
                                prepare_chunk_range(
                                    &chunk_queue,
                                    &meta_queue,
                                    shared_cache,
                                    &inode_cache_full,
                                    branch_chunk_hashes,
                                    &mut chunk_acc,
                                    &mut inode_acc,
                                    job,
                                )?;
                            }
                            PrepItem::SmallFileBatch(batch) => {
                                prepare_small_file_batch(
                                    &meta_queue,
                                    shared_cache,
                                    &inode_cache_full,
                                    branch_id,
                                    batch,
                                )?;
                            }
                        }
                    }
                    chunk_acc.flush(&chunk_queue);
                    inode_acc.flush(&meta_queue, shared_cache, &inode_cache_full);
                    Ok(())
                };

                if let Err(e) = run() {
                    record_err(e);
                }
                finish_chunk_producer();
                finish_meta_producer();
            });
        }

        // Stage 1a: Stream directory walk
        let walk_result = (|| -> Result<()> {
            let mut next_ino: u64 = 1;
            let mut dir_inodes: Vec<InodeRow> = Vec::new();
            let mut dir_stack: Vec<(u64, usize)> = Vec::new();

            let mut pending_small: Vec<PendingSmallFile> =
                Vec::with_capacity(SMALL_FILE_BATCH_MAX_FILES);
            let mut pending_small_bytes: usize = 0;

            let mut pending_inodes: Vec<InodeRow> = Vec::with_capacity(INODE_META_BATCH_SIZE);
            let mut pending_inode_bytes: usize = 0;
            let mut pending_dentries: Vec<DentryTuple> = Vec::with_capacity(DENTRY_BATCH_SIZE);
            let mut cache_inodes: Vec<(u64, CachedInode)> =
                Vec::with_capacity(INODE_META_BATCH_SIZE);

            for entry_res in WalkDir::new(src_dir).follow_links(false) {
                if prep_queue.is_aborted() || chunk_queue.is_aborted() || meta_queue.is_aborted() {
                    break;
                }
                let entry =
                    entry_res.with_context(|| format!("failed walking {:?}", src_dir))?;
                let meta = entry
                    .metadata()
                    .with_context(|| format!("failed lstat on {:?}", entry.path()))?;

                let ft = meta.file_type();
                if !(ft.is_dir() || ft.is_file() || ft.is_symlink()) {
                    continue;
                }

                let depth = entry.depth();
                let ino = next_ino;
                next_ino += 1;

                let (parent_ino, parent_dir_idx) = if depth == 0 {
                    (0u64, None)
                } else {
                    let &(p_ino, p_idx) = dir_stack
                        .get(depth - 1)
                        .with_context(|| format!("parent missing for {:?}", entry.path()))?;
                    let fname = entry.file_name().as_bytes().to_vec();
                    let ft_code: i8 = if ft.is_dir() {
                        1
                    } else if ft.is_symlink() {
                        3
                    } else {
                        2
                    };
                    pending_dentries.push((p_ino, fname, ino, ft_code));
                    if pending_dentries.len() >= DENTRY_BATCH_SIZE {
                        seed_dentries_if_room(
                            shared_cache,
                            &dentry_cache_full,
                            branch_id,
                            &pending_dentries,
                        );
                        let batch = std::mem::replace(
                            &mut pending_dentries,
                            Vec::with_capacity(DENTRY_BATCH_SIZE),
                        );
                        let job = build_dentry_sql_job(branch_id, &batch);
                        if !meta_queue.push(job, true) {
                            break;
                        }
                    }
                    (p_ino, Some(p_idx))
                };

                let mode = meta.mode() & 0o7777;
                let atime = meta.atime();
                let mtime = meta.mtime();
                let ctime = meta.ctime();

                if ft.is_dir() {
                    if let Some(p_idx) = parent_dir_idx {
                        dir_inodes[p_idx].nlink += 1;
                    }
                    let dir_idx = dir_inodes.len();
                    dir_inodes.push(InodeRow {
                        ino,
                        parent_ino,
                        file_type: 1,
                        mode: if mode == 0 { 0o755 } else { mode },
                        uid: cur_uid,
                        gid: cur_gid,
                        size: 4096,
                        atime,
                        mtime,
                        ctime,
                        nlink: 2,
                        blob_id: 0,
                        inline_data: None,
                    });
                    dir_stack.truncate(depth);
                    dir_stack.push((ino, dir_idx));
                } else if ft.is_symlink() {
                    let target = fs::read_link(entry.path())
                        .with_context(|| format!("failed read_link on {:?}", entry.path()))?;
                    let target_bytes = target.as_os_str().as_bytes().to_vec();
                    let sz = target_bytes.len() as u64;
                    let cached_target = if !inode_cache_full.load(Ordering::Relaxed) {
                        Some(Arc::new(target_bytes.clone()))
                    } else {
                        None
                    };
                    let row = InodeRow {
                        ino,
                        parent_ino,
                        file_type: 3,
                        mode: 0o777,
                        uid: cur_uid,
                        gid: cur_gid,
                        size: sz,
                        atime,
                        mtime,
                        ctime,
                        nlink: 1,
                        blob_id: 0,
                        inline_data: Some(target_bytes),
                    };
                    if let Some(ct) = cached_target {
                        cache_inodes.push((
                            ino,
                            CachedInode {
                                meta: row.to_meta(),
                                inline_data: Some(ct),
                            },
                        ));
                        if cache_inodes.len() >= INODE_META_BATCH_SIZE {
                            let cbatch = std::mem::replace(
                                &mut cache_inodes,
                                Vec::with_capacity(INODE_META_BATCH_SIZE),
                            );
                            seed_inodes_if_room(
                                shared_cache,
                                &inode_cache_full,
                                branch_id,
                                cbatch,
                            );
                        }
                    }
                    pending_inode_bytes += sz as usize;
                    pending_inodes.push(row);
                    if pending_inodes.len() >= INODE_META_BATCH_SIZE
                        || pending_inode_bytes >= TEXT_INODE_INLINE_LIMIT
                    {
                        let batch = std::mem::replace(
                            &mut pending_inodes,
                            Vec::with_capacity(INODE_META_BATCH_SIZE),
                        );
                        pending_inode_bytes = 0;
                        let job = build_inodes_text_job(branch_id, &batch);
                        if !meta_queue.push(job, true) {
                            break;
                        }
                    }
                } else {
                    let sz = meta.len();
                    if sz == 0 {
                        let row = InodeRow {
                            ino,
                            parent_ino,
                            file_type: 2,
                            mode,
                            uid: cur_uid,
                            gid: cur_gid,
                            size: 0,
                            atime,
                            mtime,
                            ctime,
                            nlink: 1,
                            blob_id: 0,
                            inline_data: Some(Vec::new()),
                        };
                        if !inode_cache_full.load(Ordering::Relaxed) {
                            cache_inodes.push((
                                ino,
                                CachedInode {
                                    meta: row.to_meta(),
                                    inline_data: Some(Arc::new(Vec::new())),
                                },
                            ));
                            if cache_inodes.len() >= INODE_META_BATCH_SIZE {
                                let cbatch = std::mem::replace(
                                    &mut cache_inodes,
                                    Vec::with_capacity(INODE_META_BATCH_SIZE),
                                );
                                seed_inodes_if_room(
                                    shared_cache,
                                    &inode_cache_full,
                                    branch_id,
                                    cbatch,
                                );
                            }
                        }
                        pending_inodes.push(row);
                        if pending_inodes.len() >= INODE_META_BATCH_SIZE {
                            let batch = std::mem::replace(
                                &mut pending_inodes,
                                Vec::with_capacity(INODE_META_BATCH_SIZE),
                            );
                            pending_inode_bytes = 0;
                            let job = build_inodes_text_job(branch_id, &batch);
                            if !meta_queue.push(job, true) {
                                break;
                            }
                        }
                    } else if sz as usize <= INLINE_THRESHOLD {
                        let sz_usize = sz as usize;
                        if !pending_small.is_empty()
                            && (pending_small.len() >= SMALL_FILE_BATCH_MAX_FILES
                                || pending_small_bytes + sz_usize > SMALL_FILE_BATCH_MAX_BYTES)
                        {
                            let batch = std::mem::replace(
                                &mut pending_small,
                                Vec::with_capacity(SMALL_FILE_BATCH_MAX_FILES),
                            );
                            pending_small_bytes = 0;
                            if !prep_queue.push(PrepItem::SmallFileBatch(batch), true) {
                                break;
                            }
                        }
                        pending_small_bytes += sz_usize;
                        pending_small.push(PendingSmallFile {
                            row: InodeRow {
                                ino,
                                parent_ino,
                                file_type: 2,
                                mode,
                                uid: cur_uid,
                                gid: cur_gid,
                                size: sz,
                                atime,
                                mtime,
                                ctime,
                                nlink: 1,
                                blob_id: 0,
                                inline_data: None,
                            },
                            path: entry.into_path(),
                        });
                    } else {
                        has_large_files.store(true, Ordering::Release);
                        let total_chunks =
                            ((sz + CHUNK_SIZE as u64 - 1) / CHUNK_SIZE as u64) as u32;
                        let total_jobs =
                            ((total_chunks + CHUNKS_PER_PREP_JOB - 1) / CHUNKS_PER_PREP_JOB) as usize;
                        let row = InodeRow {
                            ino,
                            parent_ino,
                            file_type: 2,
                            mode,
                            uid: cur_uid,
                            gid: cur_gid,
                            size: sz,
                            atime,
                            mtime,
                            ctime,
                            nlink: 1,
                            blob_id: 1,
                            inline_data: None,
                        };
                        let file_state = Arc::new(LargeFileState {
                            row: Mutex::new(Some(row)),
                            manifest: Mutex::new(vec![ZERO_CHUNK_HASH; total_chunks as usize]),
                            remaining_jobs: AtomicUsize::new(total_jobs),
                        });

                        let file = Arc::new(
                            File::open(entry.path()).with_context(|| {
                                format!("failed opening large file {:?}", entry.path())
                            })?,
                        );
                        let mut start_chunk = 0u32;
                        while start_chunk < total_chunks {
                            let end_chunk = (start_chunk + CHUNKS_PER_PREP_JOB).min(total_chunks);
                            let job = ChunkRangeJob {
                                file: Arc::clone(&file),
                                file_size: sz,
                                start_chunk,
                                end_chunk,
                                file_state: Arc::clone(&file_state),
                            };
                            if !prep_queue.push(PrepItem::ChunkRange(job), true) {
                                break;
                            }
                            start_chunk = end_chunk;
                        }
                    }
                }
            }

            final_next_ino.store(next_ino, Ordering::Release);

            if !prep_queue.is_aborted() && !chunk_queue.is_aborted() && !meta_queue.is_aborted() {
                if !pending_small.is_empty() {
                    let _ = prep_queue.push(PrepItem::SmallFileBatch(pending_small), true);
                }
                if !pending_dentries.is_empty() {
                    seed_dentries_if_room(
                        shared_cache,
                        &dentry_cache_full,
                        branch_id,
                        &pending_dentries,
                    );
                    let job = build_dentry_sql_job(branch_id, &pending_dentries);
                    let _ = meta_queue.push(job, true);
                }
                for d in dir_inodes {
                    if !inode_cache_full.load(Ordering::Relaxed) {
                        cache_inodes.push((
                            d.ino,
                            CachedInode {
                                meta: d.to_meta(),
                                inline_data: None,
                            },
                        ));
                        if cache_inodes.len() >= INODE_META_BATCH_SIZE {
                            let cbatch = std::mem::replace(
                                &mut cache_inodes,
                                Vec::with_capacity(INODE_META_BATCH_SIZE),
                            );
                            seed_inodes_if_room(
                                shared_cache,
                                &inode_cache_full,
                                branch_id,
                                cbatch,
                            );
                        }
                    }
                    pending_inodes.push(d);
                    if pending_inodes.len() >= INODE_META_BATCH_SIZE {
                        let batch = std::mem::replace(
                            &mut pending_inodes,
                            Vec::with_capacity(INODE_META_BATCH_SIZE),
                        );
                        let job = build_inodes_text_job(branch_id, &batch);
                        if !meta_queue.push(job, true) {
                            break;
                        }
                    }
                }
                if !cache_inodes.is_empty() {
                    seed_inodes_if_room(
                        shared_cache,
                        &inode_cache_full,
                        branch_id,
                        cache_inodes,
                    );
                }
                if !pending_inodes.is_empty() {
                    let job = build_inodes_text_job(branch_id, &pending_inodes);
                    let _ = meta_queue.push(job, true);
                }
            }
            Ok(())
        })();

        if walk_result.is_err() {
            prep_queue.abort();
            chunk_queue.abort();
            meta_queue.abort();
        } else {
            prep_queue.close();
        }
        finish_meta_producer();
        walk_result
    });

    walk_res?;
    if let Some(e) = first_err.into_inner().unwrap_or_else(|e| e.into_inner()) {
        return Err(e);
    }

    let rec = BranchRecord {
        branch_id,
        name: branch_name.to_string(),
        parent_id: 0,
        parent_snap_seq: 0,
        head_seq: 1,
        next_ino: final_next_ino.load(Ordering::Acquire),
        active: true,
        created_at,
    };

    if !branch_inserted_inline.load(Ordering::Acquire) {
        let hashes: Vec<ChunkHash> = branch_chunk_hashes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect();
        // Reuse the already-warm metadata connection (avoids pool.get_conn() COM_PING RTT!)
        let mut conn = match meta_conn_holder
            .into_inner()
            .unwrap_or_else(|e| e.into_inner())
        {
            Some(c) => c,
            None => pool.get_conn()?,
        };
        if hashes.is_empty() {
            db::insert_branch(&mut conn, &rec)?;
        } else {
            // Keep each branch_chunks transaction bounded under OceanSeek's TxShare throttle,
            // coalescing the final batch + branch visibility into 1 Raft commit.
            let mut offset = 0usize;
            while hashes.len() - offset > BRANCH_CHUNKS_TX_ROWS {
                let end = offset + BRANCH_CHUNKS_TX_ROWS;
                conn.query_drop("START TRANSACTION")?;
                if let Err(e) = db::insert_branch_chunks(&mut conn, branch_id, &hashes[offset..end])
                {
                    let _ = conn.query_drop("ROLLBACK");
                    return Err(e);
                }
                conn.query_drop("COMMIT")?;
                offset = end;
            }
            conn.query_drop("START TRANSACTION")?;
            let commit_res = (|| -> Result<()> {
                db::insert_branch_chunks(&mut conn, branch_id, &hashes[offset..])?;
                db::insert_branch(&mut conn, &rec)?;
                Ok(())
            })();
            match commit_res {
                Ok(()) => conn.query_drop("COMMIT")?,
                Err(e) => {
                    let _ = conn.query_drop("ROLLBACK");
                    return Err(e);
                }
            }
        }
    }

    Ok(rec)
}

fn build_dentry_sql_job(branch_id: u64, batch: &[DentryTuple]) -> MetaJob {
    let row_count = batch.len();
    let name_bytes: usize = batch.iter().map(|(_, name, _, _)| name.len()).sum();
    let mut sql = String::with_capacity(128 + row_count * 48 + name_bytes * 2);
    sql.push_str(db::DENTRIES_INSERT_PREFIX);
    for (idx, (parent_ino, name, ino, file_type)) in batch.iter().enumerate() {
        if idx > 0 {
            sql.push(',');
        }
        let _ = write!(sql, "({},{},", branch_id, parent_ino);
        db::append_hex_bytes(&mut sql, name);
        let _ = write!(sql, ",1,{},{})", ino, file_type);
    }
    let bytes = sql.len();
    MetaJob::RawSql {
        sql,
        rows: row_count,
        bytes,
    }
}

fn build_inodes_text_job(branch_id: u64, batch: &[InodeRow]) -> MetaJob {
    let row_count = batch.len();
    let inline_bytes: usize = batch
        .iter()
        .map(|r| r.inline_data.as_ref().map_or(0, |d| d.len()))
        .sum();
    let mut sql = String::with_capacity(192 + row_count * 96 + inline_bytes * 2);
    sql.push_str(db::INODES_INSERT_PREFIX);
    for (idx, r) in batch.iter().enumerate() {
        if idx > 0 {
            sql.push(',');
        }
        let _ = write!(
            sql,
            "({},{},1,{},{},{},{},{},{},{},{},{},{},{},",
            branch_id,
            r.ino,
            r.parent_ino,
            r.file_type,
            r.mode,
            r.uid,
            r.gid,
            r.size,
            r.atime,
            r.mtime,
            r.ctime,
            r.nlink,
            r.blob_id
        );
        match &r.inline_data {
            Some(b) => db::append_hex_bytes(&mut sql, b),
            None => sql.push_str("NULL"),
        }
        sql.push(')');
    }
    let bytes = inline_bytes + row_count * 128;
    MetaJob::RawSql {
        sql,
        rows: row_count,
        bytes,
    }
}

fn prepare_small_file_batch(
    meta_queue: &WorkQueue<MetaJob>,
    shared_cache: &SharedReadCache,
    cache_full: &AtomicBool,
    branch_id: u64,
    pending: Vec<PendingSmallFile>,
) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let seed_cache = !cache_full.load(Ordering::Relaxed);
    let mut rows: Vec<InodeRow> = Vec::with_capacity(pending.len());
    let mut cache_entries: Vec<(u64, CachedInode)> = if seed_cache {
        Vec::with_capacity(pending.len())
    } else {
        Vec::new()
    };
    let mut total_inline_bytes: usize = 0;

    for mut sf in pending {
        let data = fs::read(&sf.path)
            .with_context(|| format!("failed reading small file {:?}", sf.path))?;
        sf.row.size = data.len() as u64;
        let stored = if data.is_empty() {
            Vec::new()
        } else {
            db::compress_payload(&data)
        };
        if seed_cache {
            cache_entries.push((
                sf.row.ino,
                CachedInode {
                    meta: sf.row.to_meta(),
                    inline_data: Some(Arc::new(data)),
                },
            ));
        }
        total_inline_bytes += stored.len();
        sf.row.inline_data = Some(stored);
        rows.push(sf.row);
    }
    if seed_cache {
        seed_inodes_if_room(shared_cache, cache_full, branch_id, cache_entries);
    }

    if total_inline_bytes <= TEXT_INODE_INLINE_LIMIT {
        let job = build_inodes_text_job(branch_id, &rows);
        let _ = meta_queue.push(job, true);
    } else if rows.len() <= 32 {
        let _ = meta_queue.push(MetaJob::InodesPrepared { branch_id, rows }, true);
    } else {
        // Many small incompressible files: split into <= TEXT_INODE_INLINE_LIMIT text batches
        // to stay at 2-3 RTTs instead of dozens of small prepared-statement RTTs.
        let mut start = 0usize;
        let mut slice_bytes = 0usize;
        for idx in 0..rows.len() {
            let rbytes = rows[idx].inline_data.as_ref().map_or(0, |d| d.len());
            if idx > start && slice_bytes + rbytes > TEXT_INODE_INLINE_LIMIT {
                let job = build_inodes_text_job(branch_id, &rows[start..idx]);
                if !meta_queue.push(job, true) {
                    return Ok(());
                }
                start = idx;
                slice_bytes = 0;
            }
            slice_bytes += rbytes;
        }
        if start < rows.len() {
            let job = build_inodes_text_job(branch_id, &rows[start..]);
            let _ = meta_queue.push(job, true);
        }
    }
    Ok(())
}

/// Inserts owned `InodeRow`s with zero-copy `Value::Bytes` moves using fixed-size
/// prepared statement templates (32, 16, 4, 1) to avoid `COM_STMT_PREPARE` thrashing.
fn insert_inodes_prepared_fixed(
    wtx: &mut WorkerTx,
    branch_id: u64,
    rows: Vec<InodeRow>,
) -> Result<()> {
    let mut iter = rows.into_iter();
    let mut remaining = iter.len();

    while remaining > 0 {
        wtx.begin()?;
        let take = if remaining >= 32 {
            32
        } else if remaining >= 16 {
            16
        } else if remaining >= 4 {
            4
        } else {
            1
        };
        let sql = db::import_inode_insert_template(take);
        let mut params: Vec<Value> = Vec::with_capacity(take * 14);
        let mut batch_bytes = 0usize;
        for r in iter.by_ref().take(take) {
            params.push(Value::UInt(branch_id));
            params.push(Value::UInt(r.ino));
            params.push(Value::UInt(r.parent_ino));
            params.push(Value::Int(r.file_type as i64));
            params.push(Value::UInt(r.mode as u64));
            params.push(Value::UInt(r.uid as u64));
            params.push(Value::UInt(r.gid as u64));
            params.push(Value::UInt(r.size));
            params.push(Value::Int(r.atime));
            params.push(Value::Int(r.mtime));
            params.push(Value::Int(r.ctime));
            params.push(Value::UInt(r.nlink as u64));
            params.push(Value::UInt(r.blob_id));
            match r.inline_data {
                Some(b) => {
                    batch_bytes += b.len();
                    params.push(Value::Bytes(b));
                }
                None => params.push(Value::NULL),
            }
        }
        wtx.conn_mut().exec_drop(sql, Params::Positional(params))?;
        wtx.record_and_maybe_commit(batch_bytes + take * 128, take)?;
        remaining -= take;
    }
    Ok(())
}

fn read_at_exact_or_eof(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    let mut read_total = 0usize;
    while read_total < buf.len() {
        match file.read_at(&mut buf[read_total..], offset + read_total as u64) {
            Ok(0) => break,
            Ok(n) => read_total += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(read_total)
}

struct ChunkBatchAccumulator {
    branch_id: u64,
    max_bytes: usize,
    chunks: Vec<(ChunkHash, Vec<u8>)>,
    cache_chunks: Vec<(ChunkHash, Arc<Vec<u8>>)>,
    bytes: usize,
}

impl ChunkBatchAccumulator {
    fn new(branch_id: u64, max_bytes: usize) -> Self {
        Self {
            branch_id,
            max_bytes,
            chunks: Vec::with_capacity(CHUNK_BATCH_MAX_CHUNKS),
            cache_chunks: Vec::with_capacity(CHUNK_BATCH_MAX_CHUNKS),
            bytes: 0,
        }
    }

    fn push(
        &mut self,
        chunk_queue: &WorkQueue<ChunkBatchJob>,
        hash: ChunkHash,
        buf: Vec<u8>,
        stored: Vec<u8>,
    ) -> bool {
        let stored_len = stored.len();
        if !self.chunks.is_empty()
            && (self.chunks.len() >= CHUNK_BATCH_MAX_CHUNKS
                || self.bytes + stored_len > self.max_bytes)
        {
            if !self.flush(chunk_queue) {
                return false;
            }
        }
        self.bytes += stored_len;
        self.cache_chunks.push((hash, Arc::new(buf)));
        self.chunks.push((hash, stored));
        true
    }

    fn flush(&mut self, chunk_queue: &WorkQueue<ChunkBatchJob>) -> bool {
        if self.chunks.is_empty() {
            return true;
        }
        let chunks = std::mem::replace(
            &mut self.chunks,
            Vec::with_capacity(CHUNK_BATCH_MAX_CHUNKS),
        );
        let cache_chunks = std::mem::replace(
            &mut self.cache_chunks,
            Vec::with_capacity(CHUNK_BATCH_MAX_CHUNKS),
        );
        let db_job = ChunkBatchJob {
            branch_id: self.branch_id,
            bytes: self.bytes,
            chunks,
            cache_chunks,
        };
        self.bytes = 0;
        chunk_queue.push(db_job, true)
    }
}

struct LargeInodeAccumulator {
    branch_id: u64,
    rows: Vec<InodeRow>,
    cache_entries: Vec<(u64, CachedInode)>,
    inline_bytes: usize,
}

impl LargeInodeAccumulator {
    fn new(branch_id: u64) -> Self {
        Self {
            branch_id,
            rows: Vec::with_capacity(INODE_META_BATCH_SIZE),
            cache_entries: Vec::with_capacity(INODE_META_BATCH_SIZE),
            inline_bytes: 0,
        }
    }

    fn push(
        &mut self,
        meta_queue: &WorkQueue<MetaJob>,
        shared_cache: &SharedReadCache,
        cache_full: &AtomicBool,
        row: InodeRow,
        cached: Option<CachedInode>,
    ) -> bool {
        let mlen = row.inline_data.as_ref().map_or(0, |d| d.len());
        if mlen > TEXT_INODE_INLINE_LIMIT {
            if let Some(c) = cached {
                seed_inodes_if_room(shared_cache, cache_full, self.branch_id, vec![(row.ino, c)]);
            }
            return meta_queue.push(
                MetaJob::InodesPrepared {
                    branch_id: self.branch_id,
                    rows: vec![row],
                },
                true,
            );
        }
        if !self.rows.is_empty()
            && (self.rows.len() >= INODE_META_BATCH_SIZE
                || self.inline_bytes + mlen > TEXT_INODE_INLINE_LIMIT)
        {
            if !self.flush(meta_queue, shared_cache, cache_full) {
                return false;
            }
        }
        self.inline_bytes += mlen;
        if let Some(c) = cached {
            self.cache_entries.push((row.ino, c));
        }
        self.rows.push(row);
        true
    }

    fn flush(
        &mut self,
        meta_queue: &WorkQueue<MetaJob>,
        shared_cache: &SharedReadCache,
        cache_full: &AtomicBool,
    ) -> bool {
        if self.rows.is_empty() {
            return true;
        }
        if !self.cache_entries.is_empty() {
            let cache_entries = std::mem::replace(
                &mut self.cache_entries,
                Vec::with_capacity(INODE_META_BATCH_SIZE),
            );
            seed_inodes_if_room(shared_cache, cache_full, self.branch_id, cache_entries);
        }
        let job = build_inodes_text_job(self.branch_id, &self.rows);
        self.rows.clear();
        self.inline_bytes = 0;
        meta_queue.push(job, true)
    }
}

fn prepare_chunk_range(
    chunk_queue: &WorkQueue<ChunkBatchJob>,
    meta_queue: &WorkQueue<MetaJob>,
    shared_cache: &SharedReadCache,
    cache_full: &AtomicBool,
    branch_chunk_hashes: &Mutex<HashSet<ChunkHash>>,
    chunk_acc: &mut ChunkBatchAccumulator,
    inode_acc: &mut LargeInodeAccumulator,
    job: ChunkRangeJob,
) -> Result<()> {
    let ChunkRangeJob {
        file,
        file_size,
        start_chunk,
        end_chunk,
        file_state,
    } = job;

    let chunk_count = (end_chunk - start_chunk) as usize;
    let mut range_hashes: Vec<(u32, ChunkHash)> = Vec::with_capacity(chunk_count);
    let mut raw_non_zero: Vec<(ChunkHash, Vec<u8>)> = Vec::with_capacity(chunk_count);

    for cidx in start_chunk..end_chunk {
        let offset = (cidx as u64) * (CHUNK_SIZE as u64);
        if offset >= file_size {
            break;
        }
        let expected = ((file_size - offset) as usize).min(CHUNK_SIZE);
        let mut buf = vec![0u8; expected];
        let read_total = read_at_exact_or_eof(&file, &mut buf, offset)
            .context("failed read_at on large file")?;
        if read_total == 0 {
            break;
        }
        buf.truncate(read_total);
        let hash = db::hash_chunk(&buf);
        range_hashes.push((cidx, hash));
        if hash != ZERO_CHUNK_HASH {
            raw_non_zero.push((hash, buf));
        }
    }
    // Release Arc<File> immediately after reading, before compression or DB backpressure.
    drop(file);

    // Lock branch_chunk_hashes ONCE per range to register branch refs and deduplicate
    // intra-import chunks, then drop the mutex BEFORE querying shared_cache to avoid
    // nested lock contention with ChunkDbWorkers.
    let mut new_in_import: Vec<(ChunkHash, Vec<u8>)> = Vec::with_capacity(raw_non_zero.len());
    if !raw_non_zero.is_empty() {
        let mut bh = branch_chunk_hashes.lock().unwrap_or_else(|e| e.into_inner());
        for (hash, buf) in raw_non_zero {
            if bh.insert(hash) {
                new_in_import.push((hash, buf));
            }
        }
    }

    for (hash, buf) in new_in_import {
        if !shared_cache.is_chunk_known(&hash) {
            let stored = db::compress_payload(&buf);
            if !chunk_acc.push(chunk_queue, hash, buf, stored) {
                return Ok(());
            }
        }
    }

    {
        let mut m = file_state.manifest.lock().unwrap_or_else(|e| e.into_inner());
        for &(cidx, hash) in &range_hashes {
            if (cidx as usize) < m.len() {
                m[cidx as usize] = hash;
            }
        }
    }

    // If this was the last chunk-range job for this large file, emit its inode + CAS manifest
    // into the worker-local accumulator (batched across files for 10x+ fewer SQL RTTs).
    if file_state.remaining_jobs.fetch_sub(1, Ordering::AcqRel) == 1 {
        let manifest_hashes = std::mem::take(
            &mut *file_state.manifest.lock().unwrap_or_else(|e| e.into_inner()),
        );
        let manifest = encode_manifest(&manifest_hashes);
        if let Some(mut row) = file_state.row.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let cached = if !cache_full.load(Ordering::Relaxed) {
                Some(CachedInode {
                    meta: row.to_meta(),
                    inline_data: Some(Arc::new(manifest.clone())),
                })
            } else {
                None
            };
            row.inline_data = Some(manifest);
            let _ = inode_acc.push(meta_queue, shared_cache, cache_full, row, cached);
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_queue_stays_single_worker_below_overflow_threshold() {
        let q: WorkQueue<usize> = WorkQueue::with_overflow(32, 6);
        let overflow_count = AtomicUsize::new(0);
        let primary_count = AtomicUsize::new(0);

        std::thread::scope(|s| {
            // Overflow worker should never activate when queue depth stays < 6.
            s.spawn(|| {
                if let Some(_) = q.pop_overflow(6) {
                    overflow_count.fetch_add(1, Ordering::Relaxed);
                    while q.pop().is_some() {
                        overflow_count.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });

            // Push 4 items (< 6) and close before draining on primary.
            for i in 0..4 {
                assert!(q.push(i, true));
            }
            q.close();

            while q.pop().is_some() {
                primary_count.fetch_add(1, Ordering::Relaxed);
            }
        });

        assert_eq!(primary_count.load(Ordering::Relaxed), 4);
        assert_eq!(overflow_count.load(Ordering::Relaxed), 0);
        assert!(!q.was_overflow_activated());
    }

    #[test]
    fn work_queue_activates_overflow_workers_on_backlog() {
        let q: WorkQueue<usize> = WorkQueue::with_overflow(256, 6);
        let total = 200usize;
        let seen = Mutex::new(Vec::with_capacity(total));
        let overflow_handled = AtomicUsize::new(0);

        // Pre-fill backlog (< soft_cap) so overflow workers are guaranteed to see >= 6 items.
        for i in 0..total {
            assert!(q.push(i, true));
        }
        q.close();

        std::thread::scope(|s| {
            for _ in 1..META_DB_WORKERS {
                s.spawn(|| {
                    if let Some(first) = q.pop_overflow(6) {
                        seen.lock().unwrap().push(first);
                        overflow_handled.fetch_add(1, Ordering::Relaxed);
                        while let Some(v) = q.pop() {
                            seen.lock().unwrap().push(v);
                            overflow_handled.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
            while let Some(v) = q.pop() {
                seen.lock().unwrap().push(v);
            }
        });

        let mut got = seen.into_inner().unwrap();
        got.sort_unstable();
        assert_eq!(got, (0..total).collect::<Vec<_>>());
        assert!(q.was_overflow_activated());
        assert!(overflow_handled.load(Ordering::Relaxed) > 0);
    }

    #[test]
    fn work_queue_abort_wakes_primary_and_overflow() {
        let q: WorkQueue<usize> = WorkQueue::with_overflow(16, 6);
        std::thread::scope(|s| {
            s.spawn(|| {
                assert!(q.pop().is_none());
            });
            s.spawn(|| {
                assert!(q.pop_overflow(6).is_none());
            });
            std::thread::sleep(std::time::Duration::from_millis(10));
            q.abort();
        });
        assert!(q.is_aborted());
        assert!(!q.was_overflow_activated());
    }

    #[test]
    fn seed_if_room_latches_cache_full_on_overflow() {
        let cache = SharedReadCache::new();
        let bid = 42u64;
        cache.register_new_branch(bid);
        let cache_full = AtomicBool::new(false);

        // Under capacity: seeds normally and keeps cache_full == false.
        let dentries = vec![(1u64, b"hello.txt".to_vec(), 2u64, 2i8)];
        seed_dentries_if_room(&cache, &cache_full, bid, &dentries);
        assert!(!cache_full.load(Ordering::Relaxed));
        assert_eq!(cache.get_dentry(bid, 1, 1, b"hello.txt"), Some(Some((2, 2))));

        // Exceed SHARED_MAX_INLINE_BYTES (64 MiB) with a single oversized inline entry
        // to trigger tracked_since >= 1 and latch cache_full = true.
        let huge = vec![0u8; 65 * 1024 * 1024];
        let meta = InodeMeta {
            ino: 3,
            parent_ino: 1,
            file_type: 2,
            mode: 0o644,
            uid: 0,
            gid: 0,
            size: huge.len() as u64,
            atime: 0,
            mtime: 0,
            ctime: 0,
            nlink: 1,
            blob_id: 0,
        };
        seed_inodes_if_room(
            &cache,
            &cache_full,
            bid,
            vec![(
                3,
                CachedInode {
                    meta,
                    inline_data: Some(Arc::new(huge)),
                },
            )],
        );
        assert!(cache_full.load(Ordering::Relaxed));
    }

    #[test]
    fn manifest_round_trip() {
        let h1: ChunkHash = [1u8; 16];
        let h2: ChunkHash = [0xabu8; 16];
        let encoded = encode_manifest(&[h1, h2]);
        assert_eq!(encoded.len(), 32);
        assert_eq!(decode_manifest(&encoded), vec![h1, h2]);
    }
}
