use crate::config::Config;
use anyhow::{bail, Result};
use mysql::prelude::*;
use mysql::{params, Pool, PooledConn};
use std::collections::HashSet;
use std::fmt::Write as FmtWrite;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub const INODES_INSERT_PREFIX: &str = "INSERT INTO inodes (branch_id, ino, seq, parent_ino, file_type, mode, uid, gid, size, atime, mtime, ctime, nlink, blob_id, inline_data) VALUES ";
pub const DENTRIES_INSERT_PREFIX: &str =
    "INSERT INTO dentries (branch_id, parent_ino, name, seq, ino, file_type) VALUES ";

pub type ChunkHash = [u8; 16];
pub const ZERO_CHUNK_HASH: ChunkHash = [0u8; 16];

pub const CODEC_RAW: u8 = 0;
pub const CODEC_LZ4: u8 = 1;
pub const COMPRESS_MIN_BYTES: usize = 512;

/// Fast 128-bit XXH3 content hash for CAS chunk deduplication.
/// Reserves `[0u8; 16]` exclusively as the sparse/empty chunk sentinel.
#[inline]
pub fn hash_chunk(raw: &[u8]) -> ChunkHash {
    if raw.is_empty() {
        return ZERO_CHUNK_HASH;
    }
    let mut h = twox_hash::XxHash3_128::oneshot(raw).to_le_bytes();
    if h == ZERO_CHUNK_HASH {
        h[15] = 1;
    }
    h
}

pub fn append_hex_bytes(sql: &mut String, bytes: &[u8]) {
    if bytes.is_empty() {
        sql.push_str("''");
        return;
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    sql.push_str("0x");
    sql.reserve(bytes.len() * 2);
    for &b in bytes {
        sql.push(HEX[(b >> 4) as usize] as char);
        sql.push(HEX[(b & 0x0f) as usize] as char);
    }
}

/// Adaptive LZ4 payload compression with 1-byte codec header (`0=raw`, `1=lz4`).
/// Uses a fast 2-point stack-buffered entropy probe on large chunks (>= 16 KiB) to skip
/// full-chunk LZ4 work on incompressible binary data, and single-allocation compression
/// directly into the framed output buffer when compressible.
pub fn compress_payload(raw: &[u8]) -> Vec<u8> {
    if raw.len() > COMPRESS_MIN_BYTES {
        // Fast 2-point compressibility probe for large chunks (>= 16 KiB):
        // if neither a 2 KiB head slice nor a 2 KiB middle slice shrinks by >= 5%,
        // skip full-chunk LZ4 (~98.5% CPU savings on random/already-compressed binaries).
        if raw.len() >= 16 * 1024 {
            const SAMPLE: usize = 2048;
            const MAX_ACCEPT: usize = SAMPLE * 95 / 100;
            let mut probe_buf = [0u8; 2560];
            let mid = raw.len() / 2;
            let head_ok = lz4_flex::block::compress_into(&raw[..SAMPLE], &mut probe_buf)
                .map_or(false, |n| n < MAX_ACCEPT);
            let mid_ok = if head_ok {
                true
            } else {
                lz4_flex::block::compress_into(&raw[mid..mid + SAMPLE], &mut probe_buf)
                    .map_or(false, |n| n < MAX_ACCEPT)
            };
            if !head_ok && !mid_ok {
                let mut out = Vec::with_capacity(raw.len() + 1);
                out.push(CODEC_RAW);
                out.extend_from_slice(raw);
                return out;
            }
        }

        // Single-allocation framed LZ4: [CODEC_LZ4, uncompressed_len_le_u32, lz4_block...]
        let max_comp = lz4_flex::block::get_maximum_output_size(raw.len());
        let mut out = vec![0u8; 5 + max_comp];
        out[0] = CODEC_LZ4;
        out[1..5].copy_from_slice(&(raw.len() as u32).to_le_bytes());
        if let Ok(comp_len) = lz4_flex::block::compress_into(raw, &mut out[5..]) {
            if comp_len + 5 < raw.len() * 9 / 10 {
                out.truncate(5 + comp_len);
                return out;
            }
        }
    }
    let mut out = Vec::with_capacity(raw.len() + 1);
    out.push(CODEC_RAW);
    out.extend_from_slice(raw);
    out
}

/// Shared power-of-2 CAS chunk insert templates used by `import`.
fn build_values_template(prefix: &str, tuple: &str, n: usize) -> String {
    let mut s = String::with_capacity(prefix.len() + n * (tuple.len() + 1));
    s.push_str(prefix);
    for i in 0..n {
        if i > 0 {
            s.push(',');
        }
        s.push_str(tuple);
    }
    s
}

/// Fixed power-of-two batch INSERT template for `blob_chunks` (`n` in `{1,2,4,8,16,32,64,128}`).
pub fn chunk_insert_template(n: usize) -> &'static str {
    static TEMPLATES: OnceLock<[String; 8]> = OnceLock::new();
    let table = TEMPLATES.get_or_init(|| {
        std::array::from_fn(|k| {
            build_values_template(
                "INSERT IGNORE INTO blob_chunks (chunk_hash, data) VALUES ",
                "(?,?)",
                1usize << k,
            )
        })
    });
    assert!(
        n.is_power_of_two() && n <= 128,
        "unsupported chunk template size: {}",
        n
    );
    table[n.trailing_zeros() as usize].as_str()
}

/// Fixed batch INSERT template for `inodes` with `seq = 1` (`n` in `{1,4,16,32}`).
pub fn import_inode_insert_template(n: usize) -> &'static str {
    static TEMPLATES: OnceLock<[String; 4]> = OnceLock::new();
    const SIZES: [usize; 4] = [1, 4, 16, 32];
    let table = TEMPLATES.get_or_init(|| {
        std::array::from_fn(|i| {
            build_values_template(
                INODES_INSERT_PREFIX,
                "(?,?,1,?,?,?,?,?,?,?,?,?,?,?,?)",
                SIZES[i],
            )
        })
    });
    let idx = match n {
        1 => 0,
        4 => 1,
        16 => 2,
        32 => 3,
        _ => unreachable!("unsupported inode template size: {}", n),
    };
    table[idx].as_str()
}

/// Decompresses a payload encoded with `compress_payload`. Empty input returns empty vec.
pub fn decompress_payload(stored: &[u8]) -> Result<Vec<u8>> {
    if stored.is_empty() {
        return Ok(Vec::new());
    }
    match stored[0] {
        CODEC_RAW => Ok(stored[1..].to_vec()),
        CODEC_LZ4 => lz4_flex::decompress_size_prepended(&stored[1..])
            .map_err(|e| anyhow::anyhow!("lz4 decompress failed: {}", e)),
        other => bail!("unknown payload codec byte: {}", other),
    }
}

#[derive(Clone, Debug)]
pub struct BranchRecord {
    pub branch_id: u64,
    pub name: String,
    pub parent_id: u64,
    pub parent_snap_seq: u64,
    pub head_seq: u64,
    pub next_ino: u64,
    pub active: bool,
    pub created_at: i64,
}

/// (branch_id, max_visible_seq) ordered from leaf branch up to root ancestor.
pub type Lineage = Vec<(u64, u64)>;

pub fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub fn validate_branch_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 128 {
        bail!("branch name must be 1..=128 characters");
    }
    if name == "." || name == ".." || name.starts_with('-') {
        bail!("invalid branch name: {}", name);
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
    {
        bail!("branch name contains invalid characters: {}", name);
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct TableDdl {
    name: &'static str,
    primary: &'static str,
    fallback: Option<&'static str>,
}

const TABLE_DDLS: &[TableDdl] = &[
    TableDdl {
        name: "branches",
        primary: r#"
            CREATE TABLE IF NOT EXISTS branches (
                branch_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
                name VARCHAR(128) NOT NULL,
                parent_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
                parent_snap_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
                head_seq BIGINT UNSIGNED NOT NULL DEFAULT 1,
                next_ino BIGINT UNSIGNED NOT NULL DEFAULT 2,
                active TINYINT NOT NULL DEFAULT 1,
                created_at BIGINT NOT NULL,
                KEY idx_active_name (active, name)
            )
            "#,
        fallback: None,
    },
    TableDdl {
        name: "dentries",
        primary: r#"
            CREATE TABLE IF NOT EXISTS dentries (
                branch_id BIGINT UNSIGNED NOT NULL,
                parent_ino BIGINT UNSIGNED NOT NULL,
                name VARBINARY(255) NOT NULL,
                seq BIGINT UNSIGNED NOT NULL,
                ino BIGINT UNSIGNED NOT NULL,
                file_type TINYINT NOT NULL DEFAULT 0,
                PRIMARY KEY (branch_id, parent_ino, name, seq)
            )
            "#,
        fallback: None,
    },
    TableDdl {
        name: "inodes",
        primary: r#"
            CREATE TABLE IF NOT EXISTS inodes (
                branch_id BIGINT UNSIGNED NOT NULL,
                ino BIGINT UNSIGNED NOT NULL,
                seq BIGINT UNSIGNED NOT NULL,
                parent_ino BIGINT UNSIGNED NOT NULL DEFAULT 1,
                file_type TINYINT NOT NULL,
                mode INT UNSIGNED NOT NULL,
                uid INT UNSIGNED NOT NULL,
                gid INT UNSIGNED NOT NULL,
                size BIGINT UNSIGNED NOT NULL DEFAULT 0,
                atime BIGINT NOT NULL,
                mtime BIGINT NOT NULL,
                ctime BIGINT NOT NULL,
                nlink INT UNSIGNED NOT NULL DEFAULT 1,
                blob_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
                inline_data MEDIUMBLOB NULL,
                PRIMARY KEY (branch_id, ino, seq)
            ) LOB_INROW_THRESHOLD = 8192
        "#,
        fallback: Some(
            r#"
            CREATE TABLE IF NOT EXISTS inodes (
                branch_id BIGINT UNSIGNED NOT NULL,
                ino BIGINT UNSIGNED NOT NULL,
                seq BIGINT UNSIGNED NOT NULL,
                parent_ino BIGINT UNSIGNED NOT NULL DEFAULT 1,
                file_type TINYINT NOT NULL,
                mode INT UNSIGNED NOT NULL,
                uid INT UNSIGNED NOT NULL,
                gid INT UNSIGNED NOT NULL,
                size BIGINT UNSIGNED NOT NULL DEFAULT 0,
                atime BIGINT NOT NULL,
                mtime BIGINT NOT NULL,
                ctime BIGINT NOT NULL,
                nlink INT UNSIGNED NOT NULL DEFAULT 1,
                blob_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
                inline_data MEDIUMBLOB NULL,
                PRIMARY KEY (branch_id, ino, seq)
            )
        "#,
        ),
    },
    TableDdl {
        // Content-Addressed Storage (CAS) keyed by 128-bit XXH3 hash.
        // LOB_INTABLE_THRESHOLD = 266240 keeps chunks + 1-byte codec header in the fast in-table LOB tier.
        name: "blob_chunks",
        primary: r#"
            CREATE TABLE IF NOT EXISTS blob_chunks (
                chunk_hash BINARY(16) NOT NULL PRIMARY KEY,
                data LONGBLOB NOT NULL
            ) LOB_INROW_THRESHOLD = 4096 LOB_INTABLE_THRESHOLD = 266240
        "#,
        fallback: Some(
            r#"
            CREATE TABLE IF NOT EXISTS blob_chunks (
                chunk_hash BINARY(16) NOT NULL PRIMARY KEY,
                data LONGBLOB NOT NULL
            )
        "#,
        ),
    },
    TableDdl {
        // Exact per-branch CAS chunk reference tracking for 0-residual GC on drop.
        name: "branch_chunks",
        primary: r#"
            CREATE TABLE IF NOT EXISTS branch_chunks (
                branch_id BIGINT UNSIGNED NOT NULL,
                chunk_hash BINARY(16) NOT NULL,
                PRIMARY KEY (branch_id, chunk_hash),
                KEY idx_chunk_hash (chunk_hash)
            )
            "#,
        fallback: None,
    },
];

fn missing_table_ddls(existing: &HashSet<String>) -> Vec<&'static TableDdl> {
    TABLE_DDLS
        .iter()
        .filter(|spec| !existing.contains(spec.name))
        .collect()
}

fn run_table_ddl(pool: &Pool, spec: &TableDdl) -> Result<()> {
    let mut conn = pool.get_conn()?;
    if let Err(primary_err) = conn.query_drop(spec.primary) {
        if let Some(fallback) = spec.fallback {
            conn.query_drop(fallback)?;
        } else {
            return Err(primary_err.into());
        }
    }
    Ok(())
}

fn create_missing_tables(pool: &Pool, existing: &HashSet<String>) -> Result<()> {
    let missing = missing_table_ddls(existing);
    if missing.is_empty() {
        return Ok(());
    }
    if missing.len() == 1 {
        return run_table_ddl(pool, missing[0]);
    }

    // Run missing table DDLs concurrently on separate pooled connections so cold-start
    // schema creation pays ~1x DDL latency instead of 5x sequential DDL latency.
    std::thread::scope(|s| -> Result<()> {
        let handles: Vec<_> = missing
            .into_iter()
            .map(|spec| s.spawn(move || run_table_ddl(pool, spec)))
            .collect();
        let mut first_err: Option<anyhow::Error> = None;
        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(anyhow::anyhow!("DDL worker thread panicked"));
                    }
                }
            }
        }
        if let Some(e) = first_err {
            return Err(e);
        }
        Ok(())
    })
}

pub fn ensure_schema(cfg: &Config) -> Result<Pool> {
    // Fast path: if DB already exists (including restricted single-DB users without
    // CREATE DATABASE privilege), connect directly, check SHOW TABLES, and create only
    // missing tables in parallel.
    if let Ok(pool) = cfg.make_pool(Some(&cfg.db_name), 8, 20) {
        if let Ok(mut conn) = pool.get_conn() {
            if let Ok(tables) = conn.query::<String, _>("SHOW TABLES") {
                let existing: HashSet<String> =
                    tables.into_iter().map(|t| t.to_ascii_lowercase()).collect();
                // Return conn to pool before parallel DDL so one worker reuses it immediately.
                drop(conn);
                create_missing_tables(&pool, &existing)?;
                return Ok(pool);
            }
        }
    }

    let root_pool = cfg.make_pool(None, 1, 2)?;
    {
        let mut conn = root_pool.get_conn()?;
        conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{}`", cfg.db_name))?;
    }
    drop(root_pool);

    let pool = cfg.make_pool(Some(&cfg.db_name), 8, 20)?;
    // Skip redundant SHOW TABLES after creating the database: all DDLs are idempotent
    // (CREATE TABLE IF NOT EXISTS) and execute concurrently across 5 pooled connections.
    create_missing_tables(&pool, &HashSet::new())?;

    Ok(pool)
}

pub fn load_max_branch_id(conn: &mut PooledConn) -> Result<u64> {
    let max_branch: u64 = conn
        .query_first("SELECT COALESCE(MAX(branch_id), 0) FROM branches")?
        .unwrap_or(0);
    Ok(max_branch)
}

/// Recover branch head_seq and next_ino from committed rows after a crash/restart.
pub fn recover_branch_counters(conn: &mut PooledConn, rec: &mut BranchRecord) -> Result<()> {
    let (max_i_seq, max_i_ino): (u64, u64) = conn
        .exec_first(
            "SELECT COALESCE(MAX(seq), 0), COALESCE(MAX(ino), 0) FROM inodes WHERE branch_id = :id",
            params! { "id" => rec.branch_id },
        )?
        .unwrap_or((0, 0));
    let max_d_seq: u64 = conn
        .exec_first(
            "SELECT COALESCE(MAX(seq), 0) FROM dentries WHERE branch_id = :id",
            params! { "id" => rec.branch_id },
        )?
        .unwrap_or(0);

    let recovered_head_seq = rec.head_seq.max(max_i_seq).max(max_d_seq);
    let recovered_next_ino = rec.next_ino.max(max_i_ino.saturating_add(1));
    if recovered_head_seq > rec.head_seq || recovered_next_ino > rec.next_ino {
        rec.head_seq = recovered_head_seq;
        rec.next_ino = recovered_next_ino;
        let _ = update_branch_head(conn, rec.branch_id, rec.head_seq, rec.next_ino);
    }
    Ok(())
}

pub fn load_known_chunk_hashes(conn: &mut PooledConn) -> Result<Vec<ChunkHash>> {
    let rows: Vec<Vec<u8>> = conn.query("SELECT chunk_hash FROM blob_chunks")?;
    let mut out = Vec::with_capacity(rows.len());
    for raw in rows {
        if raw.len() == 16 {
            let mut h = [0u8; 16];
            h.copy_from_slice(&raw);
            out.push(h);
        }
    }
    Ok(out)
}

pub fn exec_multi_tx<C: Queryable>(conn: &mut C, sql: &str) -> Result<()> {
    let res = (|| -> Result<()> {
        let mut qres = conn.query_iter(sql)?;
        while let Some(set) = qres.iter() {
            for row in set {
                row?;
            }
        }
        Ok(())
    })();
    if let Err(e) = res {
        let _ = conn.query_drop("ROLLBACK");
        return Err(e);
    }
    Ok(())
}

pub fn insert_branch_chunks<C: Queryable>(
    conn: &mut C,
    branch_id: u64,
    hashes: &[ChunkHash],
) -> Result<()> {
    if hashes.is_empty() {
        return Ok(());
    }
    for batch in hashes.chunks(256) {
        let mut sql = String::with_capacity(64 + batch.len() * 52);
        sql.push_str("INSERT IGNORE INTO branch_chunks (branch_id, chunk_hash) VALUES ");
        for (idx, h) in batch.iter().enumerate() {
            if idx > 0 {
                sql.push(',');
            }
            let _ = write!(sql, "({},", branch_id);
            append_hex_bytes(&mut sql, h);
            sql.push(')');
        }
        conn.query_drop(&sql)?;
    }
    Ok(())
}

pub fn gc_orphan_chunks<C: Queryable>(
    conn: &mut C,
    candidates: &[ChunkHash],
) -> Result<Vec<ChunkHash>> {
    let mut deleted = Vec::new();
    if candidates.is_empty() {
        return Ok(deleted);
    }
    for batch in candidates.chunks(256) {
        let mut sel = String::with_capacity(64 + batch.len() * 35);
        sel.push_str("SELECT DISTINCT chunk_hash FROM branch_chunks WHERE chunk_hash IN (");
        for (i, h) in batch.iter().enumerate() {
            if i > 0 {
                sel.push(',');
            }
            append_hex_bytes(&mut sel, h);
        }
        sel.push(')');
        let alive_rows: Vec<Vec<u8>> = conn.query(&sel)?;
        let mut alive: HashSet<ChunkHash> = HashSet::with_capacity(alive_rows.len());
        for raw in alive_rows {
            if let Ok(h) = raw.try_into() {
                alive.insert(h);
            }
        }
        let orphans: Vec<ChunkHash> = batch
            .iter()
            .copied()
            .filter(|h| !alive.contains(h))
            .collect();
        if !orphans.is_empty() {
            let mut del = String::with_capacity(48 + orphans.len() * 35);
            del.push_str("DELETE FROM blob_chunks WHERE chunk_hash IN (");
            for (i, h) in orphans.iter().enumerate() {
                if i > 0 {
                    del.push(',');
                }
                append_hex_bytes(&mut del, h);
            }
            del.push(')');
            conn.query_drop(&del)?;
            deleted.extend(orphans);
        }
    }
    Ok(deleted)
}

pub fn cleanup_failed_import(
    conn: &mut PooledConn,
    branch_id: u64,
    extra_candidates: &[ChunkHash],
) -> Result<Vec<ChunkHash>> {
    let raw_hashes: Vec<Vec<u8>> = conn.exec(
        "SELECT chunk_hash FROM branch_chunks WHERE branch_id = :id",
        params! { "id" => branch_id },
    )?;
    let mut candidate_set: HashSet<ChunkHash> = raw_hashes
        .into_iter()
        .filter_map(|raw| raw.try_into().ok())
        .collect();
    candidate_set.extend(extra_candidates.iter().copied());
    let candidates: Vec<ChunkHash> = candidate_set.into_iter().collect();
    let _ = conn.exec_drop("DELETE FROM branches WHERE branch_id = :id", params! { "id" => branch_id });
    let _ = conn.exec_drop("DELETE FROM dentries WHERE branch_id = :id", params! { "id" => branch_id });
    let _ = conn.exec_drop("DELETE FROM inodes WHERE branch_id = :id", params! { "id" => branch_id });
    let _ = conn.exec_drop("DELETE FROM branch_chunks WHERE branch_id = :id", params! { "id" => branch_id });
    gc_orphan_chunks(conn, &candidates)
}

fn branch_from_row(r: (u64, String, u64, u64, u64, u64, i8, i64)) -> BranchRecord {
    BranchRecord {
        branch_id: r.0,
        name: r.1,
        parent_id: r.2,
        parent_snap_seq: r.3,
        head_seq: r.4,
        next_ino: r.5,
        active: r.6 != 0,
        created_at: r.7,
    }
}

pub fn get_branch_by_id<C: Queryable>(conn: &mut C, branch_id: u64) -> Result<Option<BranchRecord>> {
    let row: Option<(u64, String, u64, u64, u64, u64, i8, i64)> = conn.exec_first(
        "SELECT branch_id, name, parent_id, parent_snap_seq, head_seq, next_ino, active, created_at FROM branches WHERE branch_id = :id",
        params! { "id" => branch_id },
    )?;
    Ok(row.map(branch_from_row))
}

pub fn list_active_branches<C: Queryable>(conn: &mut C) -> Result<Vec<BranchRecord>> {
    let rows: Vec<(u64, String, u64, u64, u64, u64, i8, i64)> = conn.query(
        "SELECT branch_id, name, parent_id, parent_snap_seq, head_seq, next_ino, active, created_at FROM branches WHERE active = 1 ORDER BY created_at ASC, branch_id ASC",
    )?;
    Ok(rows.into_iter().map(branch_from_row).collect())
}

pub fn list_all_branches(conn: &mut PooledConn) -> Result<Vec<BranchRecord>> {
    let rows: Vec<(u64, String, u64, u64, u64, u64, i8, i64)> = conn.query(
        "SELECT branch_id, name, parent_id, parent_snap_seq, head_seq, next_ino, active, created_at FROM branches ORDER BY created_at ASC, branch_id ASC",
    )?;
    Ok(rows.into_iter().map(branch_from_row).collect())
}

pub fn insert_branch<C: Queryable>(conn: &mut C, rec: &BranchRecord) -> Result<()> {
    // validate_branch_name restricts `name` to [A-Za-z0-9_.-], so COM_QUERY literal is safe
    // and avoids cold COM_STMT_PREPARE round-trips.
    validate_branch_name(&rec.name)?;
    let sql = format!(
        "INSERT INTO branches (branch_id, name, parent_id, parent_snap_seq, head_seq, next_ino, active, created_at) VALUES ({},'{}',{},{},{},{},1,{})",
        rec.branch_id,
        rec.name,
        rec.parent_id,
        rec.parent_snap_seq,
        rec.head_seq,
        rec.next_ino,
        rec.created_at,
    );
    conn.query_drop(sql)?;
    Ok(())
}

pub fn update_branch_head(
    conn: &mut PooledConn,
    branch_id: u64,
    head_seq: u64,
    next_ino: u64,
) -> Result<()> {
    let sql = format!(
        "UPDATE branches SET head_seq = {}, next_ino = {} WHERE branch_id = {}",
        head_seq, next_ino, branch_id
    );
    conn.query_drop(sql)?;
    Ok(())
}

/// Drop branch logically; physically purge its rows and any inactive childless ancestors.
/// Returns `(deleted_chunks, invalidated_parent_ids)` so the daemon cache can evict deleted
/// chunks and invalidate `max_child_snap` on every surviving parent whose child was purged.
pub fn drop_branch_and_gc<C: Queryable>(
    conn: &mut C,
    branch_id: u64,
) -> Result<(Vec<ChunkHash>, Vec<u64>)> {
    conn.query_drop("START TRANSACTION")?;
    let res = (|| -> Result<(Vec<ChunkHash>, Vec<u64>)> {
        conn.exec_drop(
            "UPDATE branches SET active = 0 WHERE branch_id = :id",
            params! { "id" => branch_id },
        )?;

        let mut deleted_chunks: Vec<ChunkHash> = Vec::new();
        let mut invalidated_parents: Vec<u64> = Vec::new();
        let mut cur = branch_id;
        while cur != 0 {
            let Some(rec) = get_branch_by_id(conn, cur)? else {
                break;
            };
            if rec.active {
                break;
            }
            let (child_cnt, max_child_snap): (u64, u64) = conn
                .exec_first(
                    "SELECT COUNT(*), COALESCE(MAX(parent_snap_seq), 0) FROM branches WHERE parent_id = :id",
                    params! { "id" => cur },
                )?
                .unwrap_or((0, 0));
            if child_cnt > 0 {
                // Immediately purge unreachable post-fork rows while keeping seq <= max_child_snap
                // and shared branch_chunks intact until all descendants drop.
                conn.exec_drop(
                    "DELETE FROM dentries WHERE branch_id = :id AND seq > :mseq",
                    params! { "id" => cur, "mseq" => max_child_snap },
                )?;
                conn.exec_drop(
                    "DELETE FROM inodes WHERE branch_id = :id AND seq > :mseq",
                    params! { "id" => cur, "mseq" => max_child_snap },
                )?;
                break;
            }
            // Safe to physically purge all data owned by this branch and GC unreferenced CAS chunks!
            let raw_hashes: Vec<Vec<u8>> = conn.exec(
                "SELECT chunk_hash FROM branch_chunks WHERE branch_id = :id",
                params! { "id" => cur },
            )?;
            let candidates: Vec<ChunkHash> = raw_hashes
                .into_iter()
                .filter_map(|raw| raw.try_into().ok())
                .collect();

            let purge_sql = format!(
                "DELETE FROM dentries WHERE branch_id = {0};\
                 DELETE FROM inodes WHERE branch_id = {0};\
                 DELETE FROM branch_chunks WHERE branch_id = {0};\
                 DELETE FROM branches WHERE branch_id = {0}",
                cur
            );
            {
                let mut qres = conn.query_iter(&purge_sql)?;
                while let Some(set) = qres.iter() {
                    for row in set {
                        row?;
                    }
                }
            }
            let freed = gc_orphan_chunks(conn, &candidates)?;
            deleted_chunks.extend(freed);
            if rec.parent_id != 0 {
                invalidated_parents.push(rec.parent_id);
            }
            cur = rec.parent_id;
        }
        Ok((deleted_chunks, invalidated_parents))
    })();
    match res {
        Ok(out) => {
            conn.query_drop("COMMIT")?;
            Ok(out)
        }
        Err(e) => {
            let _ = conn.query_drop("ROLLBACK");
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_table_ddls_filters_existing_tables() {
        let empty = HashSet::new();
        let all_missing: Vec<&str> = missing_table_ddls(&empty)
            .into_iter()
            .map(|d| d.name)
            .collect();
        assert_eq!(
            all_missing,
            vec!["branches", "dentries", "inodes", "blob_chunks", "branch_chunks"]
        );

        let partial: HashSet<String> = ["branches", "inodes", "branch_chunks"]
            .into_iter()
            .map(String::from)
            .collect();
        let partial_missing: Vec<&str> = missing_table_ddls(&partial)
            .into_iter()
            .map(|d| d.name)
            .collect();
        assert_eq!(partial_missing, vec!["dentries", "blob_chunks"]);

        let full: HashSet<String> = [
            "branches",
            "dentries",
            "inodes",
            "blob_chunks",
            "branch_chunks",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        assert!(missing_table_ddls(&full).is_empty());
    }

    #[test]
    fn lob_option_fallbacks_strip_oceanbase_clauses() {
        for spec in TABLE_DDLS {
            match spec.name {
                "inodes" => {
                    assert!(spec.primary.contains("LOB_INROW_THRESHOLD = 8192"));
                    let fb = spec.fallback.expect("inodes must have fallback DDL");
                    assert!(!fb.contains("LOB_INROW_THRESHOLD"));
                }
                "blob_chunks" => {
                    assert!(spec
                        .primary
                        .contains("LOB_INROW_THRESHOLD = 4096 LOB_INTABLE_THRESHOLD = 266240"));
                    let fb = spec.fallback.expect("blob_chunks must have fallback DDL");
                    assert!(!fb.contains("LOB_INROW_THRESHOLD"));
                    assert!(!fb.contains("LOB_INTABLE_THRESHOLD"));
                }
                _ => assert!(spec.fallback.is_none()),
            }
        }
    }
}
