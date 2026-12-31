//! Single-database copy-on-write storage engine.
//!
//! Every branch lives inside ONE configured database (`cfg.database`) using
//! five append-only tables (`ofs_branches`, `ofs_inodes`, `ofs_dentries`,
//! `ofs_chunk_map`, `ofs_chunks`). No `CREATE DATABASE` privilege is required
//! when the database already exists; a restricted user that only has
//! privileges on that single database can import, fork, mount and drop
//! branches.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use mysql::prelude::*;
use mysql::{Pool, PooledConn, Value};
use walkdir::WalkDir;

use crate::config::{OceanConfig, CHUNK_SIZE};
use crate::db::meta::{validate_branch_name, BranchRecord, ForkResult};
use crate::db::store::{DirEntry, ImportStats, InodeAttr, ROOT_INO};
use crate::db::{
    decode_opt, decode_row, is_duplicate_key_error, is_missing_table_error, make_opts,
    mysql_error_code, now_ms, now_ns, quote_ident,
};
use crate::error::{OceanError, Result};

const S_IFMT: u32 = libc::S_IFMT as u32;
const S_IFDIR: u32 = libc::S_IFDIR as u32;
const S_IFREG: u32 = libc::S_IFREG as u32;
const S_IFLNK: u32 = libc::S_IFLNK as u32;
const MAX_NAME_LEN: usize = 255;
const MAX_SYMLINK_LEN: usize = 4096;

const METADATA_BATCH_ROWS: usize = 128;
const CHUNK_BATCH_MAX_ROWS: usize = 256;
const CHUNK_BATCH_MAX_BYTES: usize = 3 * 1024 * 1024;
const MAX_PACKET_BYTES: usize = 4 * 1024 * 1024;
const PER_ROW_WIRE_OVERHEAD: usize = 64;

const RENAME_NOREPLACE: u32 = 1;
const RENAME_EXCHANGE: u32 = 2;

const LOW32_MASK: u64 = 0xFFFF_FFFF;

const INODE_COLS: &str = "`ino`, `deleted`, `mode`, `nlink`, `uid`, `gid`, `size`, \
                         `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`";

type InodeRow = (
    u64,
    i8,
    u32,
    u32,
    u32,
    u32,
    u64,
    i64,
    i64,
    i64,
    Option<Vec<u8>>,
);

fn inode_attr_from_row(row: InodeRow) -> (InodeAttr, bool) {
    (
        InodeAttr {
            ino: row.0,
            mode: row.2,
            nlink: row.3,
            uid: row.4,
            gid: row.5,
            size: row.6,
            atime_ns: row.7,
            mtime_ns: row.8,
            ctime_ns: row.9,
            symlink_target: row.10,
        },
        row.1 != 0,
    )
}

/// Result of resolving one key inside one immutable ancestry layer.
#[derive(Debug, Clone)]
enum LayerEntry<T> {
    Missing,
    Deleted,
    Present(T),
}

// ---------------------------------------------------------------------------
// Database / schema bootstrap
// ---------------------------------------------------------------------------

fn validate_database_name(database: &str) -> Result<()> {
    if database.is_empty() || database.len() > 64 {
        return Err(OceanError::InvalidArg(format!(
            "invalid database name '{}'",
            database
        )));
    }
    if database.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7f) {
        return Err(OceanError::InvalidArg(format!(
            "invalid database name '{}'",
            database
        )));
    }
    Ok(())
}

/// Make sure `cfg.database` exists: `USE` it first and only fall back to
/// `CREATE DATABASE IF NOT EXISTS` when the server reports 1049.
fn ensure_database(cfg: &OceanConfig) -> Result<()> {
    validate_database_name(&cfg.database)?;
    let mut conn = mysql::Conn::new(make_opts(cfg, None))?;
    let db_ident = quote_ident(&cfg.database);
    match conn.query_drop(format!("USE {}", db_ident)) {
        Ok(()) => Ok(()),
        Err(err) if mysql_error_code(&err) == Some(1049) => {
            conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS {}", db_ident))?;
            Ok(())
        }
        Err(err) => Err(err.into()),
    }
}

/// Build a pool bound to `cfg.database`, lazily creating the database only if
/// the initial connection reports 1049.
fn connect_pool(cfg: &OceanConfig) -> Result<Pool> {
    validate_database_name(&cfg.database)?;
    match Pool::new(make_opts(cfg, Some(&cfg.database))) {
        Ok(pool) => match pool.get_conn() {
            Ok(_) => Ok(pool),
            Err(err) if mysql_error_code(&err) == Some(1049) => {
                ensure_database(cfg)?;
                Ok(Pool::new(make_opts(cfg, Some(&cfg.database)))?)
            }
            Err(err) => Err(err.into()),
        },
        Err(err) if mysql_error_code(&err) == Some(1049) => {
            ensure_database(cfg)?;
            Ok(Pool::new(make_opts(cfg, Some(&cfg.database)))?)
        }
        Err(err) => Err(err.into()),
    }
}

fn create_chunks_table(conn: &mut PooledConn, db_name: &str, cfg: &OceanConfig) -> Result<()> {
    let db = quote_ident(db_name);
    let base = format!(
        "CREATE TABLE IF NOT EXISTS {}.`ofs_chunks` (
            `chunk_id` BIGINT UNSIGNED NOT NULL,
            `owner_branch_id` BIGINT UNSIGNED NOT NULL,
            `data` LONGBLOB NOT NULL,
            PRIMARY KEY (`chunk_id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        db
    );
    let inrow = cfg.lob_inrow_threshold;
    let intable = cfg.lob_intable_threshold;
    let mut attempts: Vec<String> = Vec::with_capacity(3);
    if intable >= inrow {
        attempts.push(format!(
            "{} LOB_INROW_THRESHOLD = {} LOB_INTABLE_THRESHOLD = {}",
            base, inrow, intable
        ));
    }
    attempts.push(format!("{} LOB_INROW_THRESHOLD = {}", base, inrow));
    attempts.push(base);

    let total = attempts.len();
    let mut last_err: Option<mysql::Error> = None;
    for (index, sql) in attempts.into_iter().enumerate() {
        match conn.query_drop(sql.as_str()) {
            Ok(()) => {
                if index > 0 {
                    tracing::debug!(
                        db = %db_name,
                        attempt = index + 1,
                        "tiered LOB table options unavailable; using simpler ofs_chunks schema"
                    );
                }
                return Ok(());
            }
            Err(err) => {
                tracing::debug!(
                    db = %db_name,
                    attempt = index + 1,
                    error = %err,
                    "ofs_chunks schema attempt failed"
                );
                last_err = Some(err);
            }
        }
    }
    tracing::debug!(attempts = total, "all ofs_chunks schema attempts failed");
    match last_err {
        Some(err) => Err(err.into()),
        None => Err(OceanError::Db(
            "failed to create ofs_chunks table".to_string(),
        )),
    }
}

/// Create all single-database CoW tables inside `cfg.database` if absent.
pub(crate) fn ensure_schema(conn: &mut PooledConn, cfg: &OceanConfig) -> Result<()> {
    let db = quote_ident(&cfg.database);
    let branches_sql = format!(
        "CREATE TABLE IF NOT EXISTS {}.`ofs_branches` (
            `branch_id` BIGINT UNSIGNED NOT NULL,
            `name` VARCHAR(255) NOT NULL,
            `parent_branch_id` BIGINT UNSIGNED NULL,
            `fork_seq` BIGINT UNSIGNED NOT NULL DEFAULT 0,
            `head_seq` BIGINT UNSIGNED NOT NULL DEFAULT 0,
            `next_local_ino` BIGINT UNSIGNED NOT NULL DEFAULT 2,
            `dropped` TINYINT NOT NULL DEFAULT 0,
            `created_at_ms` BIGINT NOT NULL,
            PRIMARY KEY (`branch_id`),
            UNIQUE KEY `uk_ofs_branches_name` (`name`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        db
    );
    conn.query_drop(branches_sql.as_str())?;

    let inodes_sql = format!(
        "CREATE TABLE IF NOT EXISTS {}.`ofs_inodes` (
            `branch_id` BIGINT UNSIGNED NOT NULL,
            `ino` BIGINT UNSIGNED NOT NULL,
            `seq` BIGINT UNSIGNED NOT NULL,
            `deleted` TINYINT NOT NULL DEFAULT 0,
            `mode` INT UNSIGNED NOT NULL,
            `nlink` INT UNSIGNED NOT NULL,
            `uid` INT UNSIGNED NOT NULL,
            `gid` INT UNSIGNED NOT NULL,
            `size` BIGINT UNSIGNED NOT NULL,
            `atime_ns` BIGINT NOT NULL,
            `mtime_ns` BIGINT NOT NULL,
            `ctime_ns` BIGINT NOT NULL,
            `symlink_target` VARBINARY(4096) NULL,
            PRIMARY KEY (`branch_id`, `ino`, `seq`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        db
    );
    conn.query_drop(inodes_sql.as_str())?;

    let dentries_sql = format!(
        "CREATE TABLE IF NOT EXISTS {}.`ofs_dentries` (
            `branch_id` BIGINT UNSIGNED NOT NULL,
            `parent` BIGINT UNSIGNED NOT NULL,
            `name` VARBINARY(255) NOT NULL,
            `seq` BIGINT UNSIGNED NOT NULL,
            `child_ino` BIGINT UNSIGNED NOT NULL,
            PRIMARY KEY (`branch_id`, `parent`, `name`, `seq`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        db
    );
    conn.query_drop(dentries_sql.as_str())?;

    let chunk_map_sql = format!(
        "CREATE TABLE IF NOT EXISTS {}.`ofs_chunk_map` (
            `branch_id` BIGINT UNSIGNED NOT NULL,
            `ino` BIGINT UNSIGNED NOT NULL,
            `chunk_idx` INT UNSIGNED NOT NULL,
            `seq` BIGINT UNSIGNED NOT NULL,
            `chunk_id` BIGINT UNSIGNED NOT NULL,
            PRIMARY KEY (`branch_id`, `ino`, `chunk_idx`, `seq`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        db
    );
    conn.query_drop(chunk_map_sql.as_str())?;

    create_chunks_table(conn, &cfg.database, cfg)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Branch metadata client (single-DB CoW)
// ---------------------------------------------------------------------------

/// Metadata/branch operations for the single-database CoW engine.
pub struct CowClient {
    cfg: OceanConfig,
    pool: Pool,
    ensured: AtomicBool,
}

impl CowClient {
    pub fn connect(cfg: &OceanConfig) -> Result<Self> {
        let pool = connect_pool(cfg)?;
        Ok(Self {
            cfg: cfg.clone(),
            pool,
            ensured: AtomicBool::new(false),
        })
    }

    pub fn ensure_meta_schema(&self) -> Result<()> {
        if self.ensured.load(Ordering::Relaxed) {
            return Ok(());
        }
        let mut conn = self.pool.get_conn()?;
        let probe = "SELECT `branch_id` FROM `ofs_branches` LIMIT 0";
        match conn.exec_first_opt::<u64, _, _>(probe, ()) {
            Ok(_) => {
                self.ensured.store(true, Ordering::Relaxed);
                Ok(())
            }
            Err(err) if is_missing_table_error(&err) => {
                ensure_schema(&mut conn, &self.cfg)?;
                self.ensured.store(true, Ordering::Relaxed);
                Ok(())
            }
            Err(err) => Err(err.into()),
        }
    }

    fn ensure_once(&self) -> Result<()> {
        if self.ensured.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.ensure_meta_schema()
    }

    fn branch_record(
        &self,
        name: String,
        parent_branch: Option<String>,
        created_at_ms: i64,
    ) -> BranchRecord {
        BranchRecord {
            name,
            db_name: self.cfg.database.clone(),
            parent_branch,
            created_at_ms,
        }
    }

    pub fn list_branches(&self) -> Result<Vec<BranchRecord>> {
        self.ensure_once()?;
        let mut conn = self.pool.get_conn()?;
        let sql = "SELECT b.`name`, b.`created_at_ms`, p.`name` FROM `ofs_branches` b \
                   LEFT JOIN `ofs_branches` p ON p.`branch_id` = b.`parent_branch_id` AND p.`dropped` = 0 \
                   WHERE b.`dropped` = 0 ORDER BY b.`created_at_ms`, b.`name`";
        let mut branches = Vec::new();
        for row in conn.query_iter(sql)? {
            let row = row?;
            let (name, created_at_ms, parent_branch): (String, i64, Option<String>) =
                decode_row(row, "ofs_branches list")?;
            branches.push(self.branch_record(name, parent_branch, created_at_ms));
        }
        Ok(branches)
    }

    pub fn get_branch(&self, name: &str) -> Result<BranchRecord> {
        self.ensure_once()?;
        let mut conn = self.pool.get_conn()?;
        let sql = "SELECT b.`name`, b.`created_at_ms`, p.`name` FROM `ofs_branches` b \
                   LEFT JOIN `ofs_branches` p ON p.`branch_id` = b.`parent_branch_id` AND p.`dropped` = 0 \
                   WHERE b.`name` = ? AND b.`dropped` = 0";
        let row = conn.exec_first_opt::<(String, i64, Option<String>), _, _>(sql, (name,))?;
        match decode_opt(row, "ofs_branches get")? {
            Some((found_name, created_at_ms, parent_branch)) => {
                Ok(self.branch_record(found_name, parent_branch, created_at_ms))
            }
            None => Err(OceanError::NotFound(format!("branch '{}'", name))),
        }
    }

    pub fn create_branch_for_import(&self, name: &str) -> Result<BranchRecord> {
        self.ensure_once()?;
        validate_branch_name(name)?;
        let created_at_ms = now_ms();
        let mut conn = self.pool.get_conn()?;
        for attempt in 0..16 {
            let mut tx = conn.start_transaction(mysql::TxOpts::default())?;
            let existing = tx.exec_first_opt::<u64, _, _>(
                "SELECT `branch_id` FROM `ofs_branches` WHERE `name` = ? AND `dropped` = 0",
                (name,),
            )?;
            if decode_opt(existing, "ofs_branches name")?.is_some() {
                return Err(OceanError::AlreadyExists(format!("branch '{}'", name)));
            }
            let next = tx.exec_first_opt::<u64, _, _>(
                "SELECT CAST(COALESCE(MAX(`branch_id`), 0) + 1 AS UNSIGNED) FROM `ofs_branches`",
                (),
            )?;
            let branch_id = decode_opt(next, "ofs_branches max id")?.unwrap_or(1);
            let insert = tx.exec_drop(
                "INSERT INTO `ofs_branches` (`branch_id`, `name`, `parent_branch_id`, \
                 `fork_seq`, `head_seq`, `next_local_ino`, `dropped`, `created_at_ms`) \
                 VALUES (?, ?, NULL, 0, 0, 2, 0, ?)",
                (branch_id, name, created_at_ms),
            );
            match insert {
                Ok(()) => {
                    tx.commit()?;
                    return Ok(self.branch_record(name.to_string(), None, created_at_ms));
                }
                Err(err) if is_duplicate_key_error(&err) => {
                    drop(tx);
                    if attempt == 15 {
                        return Err(err.into());
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }
        Err(OceanError::Db(
            "branch creation retries exhausted".to_string(),
        ))
    }

    pub fn register_branch(&self, rec: &BranchRecord) -> Result<()> {
        self.ensure_once()?;
        validate_branch_name(&rec.name)?;
        let created_at_ms = if rec.created_at_ms != 0 {
            rec.created_at_ms
        } else {
            now_ms()
        };
        let mut conn = self.pool.get_conn()?;
        for attempt in 0..16 {
            let mut tx = conn.start_transaction(mysql::TxOpts::default())?;
            let existing = tx.exec_first_opt::<u64, _, _>(
                "SELECT `branch_id` FROM `ofs_branches` WHERE `name` = ? AND `dropped` = 0",
                (rec.name.as_str(),),
            )?;
            if decode_opt(existing, "ofs_branches name")?.is_some() {
                return Err(OceanError::AlreadyExists(format!("branch '{}'", rec.name)));
            }
            // Lock the parent row so a child's fork_seq is serialized with
            // in-flight mutations of the parent (which prune superseded rows
            // that are not pinned by any child).
            let (parent_id, fork_seq): (Option<u64>, u64) = if let Some(parent_name) =
                &rec.parent_branch
            {
                let row = tx.exec_first_opt::<(u64, u64), _, _>(
                    "SELECT `branch_id`, `head_seq` FROM `ofs_branches` \
                         WHERE `name` = ? AND `dropped` = 0 FOR UPDATE",
                    (parent_name.as_str(),),
                )?;
                let (pid, phead) = decode_opt(row, "ofs_branches parent")?.ok_or_else(|| {
                    OceanError::NotFound(format!("parent branch '{}'", parent_name))
                })?;
                (Some(pid), phead)
            } else {
                (None, 0)
            };
            let next = tx.exec_first_opt::<u64, _, _>(
                "SELECT CAST(COALESCE(MAX(`branch_id`), 0) + 1 AS UNSIGNED) FROM `ofs_branches`",
                (),
            )?;
            let branch_id = decode_opt(next, "ofs_branches max id")?.unwrap_or(1);
            let insert = tx.exec_drop(
                "INSERT INTO `ofs_branches` (`branch_id`, `name`, `parent_branch_id`, \
                 `fork_seq`, `head_seq`, `next_local_ino`, `dropped`, `created_at_ms`) \
                 VALUES (?, ?, ?, ?, ?, 1, 0, ?)",
                (
                    branch_id,
                    rec.name.as_str(),
                    parent_id,
                    fork_seq,
                    fork_seq,
                    created_at_ms,
                ),
            );
            match insert {
                Ok(()) => {
                    tx.commit()?;
                    return Ok(());
                }
                Err(err) if is_duplicate_key_error(&err) => {
                    drop(tx);
                    if attempt == 15 {
                        return Err(err.into());
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }
        Err(OceanError::Db(
            "branch registration retries exhausted".to_string(),
        ))
    }

    pub fn fork_branch(&self, src_name: &str, dst_name: &str) -> Result<ForkResult> {
        self.ensure_once()?;
        validate_branch_name(src_name)?;
        validate_branch_name(dst_name)?;
        if src_name == dst_name {
            return Err(OceanError::InvalidArg(
                "source and destination branches must differ".to_string(),
            ));
        }
        let started = Instant::now();
        let created_at_ms = now_ms();
        let mut conn = self.pool.get_conn()?;
        let mut last_err: Option<mysql::Error> = None;
        for attempt in 0..16 {
            let mut tx = conn.start_transaction(mysql::TxOpts::default())?;
            let src_row = tx.exec_first_opt::<(u64, u64), _, _>(
                "SELECT `branch_id`, `head_seq` FROM `ofs_branches` \
                 WHERE `name` = ? AND `dropped` = 0 FOR UPDATE",
                (src_name,),
            )?;
            let (src_id, src_head) = match decode_opt(src_row, "ofs_branches fork src")? {
                Some(values) => values,
                None => return Err(OceanError::NotFound(format!("branch '{}'", src_name))),
            };
            let dst_row = tx.exec_first_opt::<u64, _, _>(
                "SELECT `branch_id` FROM `ofs_branches` WHERE `name` = ? AND `dropped` = 0",
                (dst_name,),
            )?;
            if decode_opt(dst_row, "ofs_branches fork dst")?.is_some() {
                return Err(OceanError::AlreadyExists(format!("branch '{}'", dst_name)));
            }
            let next = tx.exec_first_opt::<u64, _, _>(
                "SELECT CAST(COALESCE(MAX(`branch_id`), 0) + 1 AS UNSIGNED) FROM `ofs_branches`",
                (),
            )?;
            let new_id = decode_opt(next, "ofs_branches max id")?.unwrap_or(1);
            let insert = tx.exec_drop(
                "INSERT INTO `ofs_branches` (`branch_id`, `name`, `parent_branch_id`, \
                 `fork_seq`, `head_seq`, `next_local_ino`, `dropped`, `created_at_ms`) \
                 VALUES (?, ?, ?, ?, ?, 1, 0, ?)",
                (new_id, dst_name, src_id, src_head, src_head, created_at_ms),
            );
            match insert {
                Ok(()) => {
                    tx.commit()?;
                    let elapsed_ms = started.elapsed().as_millis();
                    return Ok(ForkResult {
                        branch: self.branch_record(
                            dst_name.to_string(),
                            Some(src_name.to_string()),
                            created_at_ms,
                        ),
                        mode: "single_db_cow".to_string(),
                        elapsed_ms,
                    });
                }
                Err(err) if is_duplicate_key_error(&err) => {
                    drop(tx);
                    last_err = Some(err);
                    if attempt == 15 {
                        break;
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }
        Err(last_err
            .map(OceanError::from)
            .unwrap_or_else(|| OceanError::Db("fork retries exhausted".to_string())))
    }

    pub fn drop_branch(&self, name: &str) -> Result<()> {
        self.ensure_once()?;
        let mut conn = self.pool.get_conn()?;
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;
        let row = tx.exec_first_opt::<(u64, Option<u64>), _, _>(
            "SELECT `branch_id`, `parent_branch_id` FROM `ofs_branches` \
             WHERE `name` = ? AND `dropped` = 0 FOR UPDATE",
            (name,),
        )?;
        let (branch_id, mut parent_id) = match decode_opt(row, "ofs_branches drop")? {
            Some(values) => values,
            None => return Err(OceanError::NotFound(format!("branch '{}'", name))),
        };
        let child_row = tx.exec_first_opt::<u64, _, _>(
            "SELECT COUNT(*) FROM `ofs_branches` WHERE `parent_branch_id` = ?",
            (branch_id,),
        )?;
        let child_count = decode_opt(child_row, "ofs_branches children")?.unwrap_or(0);
        if child_count == 0 {
            let mut current = branch_id;
            loop {
                delete_branch_rows_tx(&mut tx, current)?;
                let Some(parent) = parent_id else { break };
                let parent_row = tx.exec_first_opt::<(Option<u64>, i8), _, _>(
                    "SELECT `parent_branch_id`, `dropped` FROM `ofs_branches` \
                     WHERE `branch_id` = ? FOR UPDATE",
                    (parent,),
                )?;
                let Some((grandparent, dropped)) = decode_opt(parent_row, "ofs_branches parent")?
                else {
                    break;
                };
                if dropped == 0 {
                    break;
                }
                let remaining_row = tx.exec_first_opt::<u64, _, _>(
                    "SELECT COUNT(*) FROM `ofs_branches` WHERE `parent_branch_id` = ?",
                    (parent,),
                )?;
                if decode_opt(remaining_row, "ofs_branches parent children")?.unwrap_or(0) != 0 {
                    break;
                }
                current = parent;
                parent_id = grandparent;
            }
        } else {
            let dropped_name = format!("__dropped_{}_{}", branch_id, now_ms());
            tx.exec_drop(
                "UPDATE `ofs_branches` SET `dropped` = 1, `name` = ? WHERE `branch_id` = ?",
                (dropped_name, branch_id),
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

fn delete_branch_rows_tx<Q: Queryable>(conn: &mut Q, branch_id: u64) -> Result<()> {
    conn.exec_drop(
        "DELETE FROM `ofs_chunks` WHERE `owner_branch_id` = ?",
        (branch_id,),
    )?;
    conn.exec_drop(
        "DELETE FROM `ofs_chunk_map` WHERE `branch_id` = ?",
        (branch_id,),
    )?;
    conn.exec_drop(
        "DELETE FROM `ofs_dentries` WHERE `branch_id` = ?",
        (branch_id,),
    )?;
    conn.exec_drop(
        "DELETE FROM `ofs_inodes` WHERE `branch_id` = ?",
        (branch_id,),
    )?;
    conn.exec_drop(
        "DELETE FROM `ofs_branches` WHERE `branch_id` = ?",
        (branch_id,),
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Low-level row helpers
// ---------------------------------------------------------------------------

fn latest_inode_row<Q: Queryable>(
    conn: &mut Q,
    branch_id: u64,
    ino: u64,
    cap: u64,
) -> Result<Option<(InodeAttr, bool)>> {
    let sql = format!(
        "SELECT {} FROM `ofs_inodes` WHERE `branch_id` = ? AND `ino` = ? AND `seq` <= ? \
         ORDER BY `seq` DESC LIMIT 1",
        INODE_COLS
    );
    let row = conn.exec_first_opt::<InodeRow, _, _>(sql.as_str(), (branch_id, ino, cap))?;
    Ok(decode_opt(row, "ofs_inodes")?.map(inode_attr_from_row))
}

fn latest_dentry_row<Q: Queryable>(
    conn: &mut Q,
    branch_id: u64,
    parent: u64,
    name: &[u8],
    cap: u64,
) -> Result<Option<u64>> {
    let row = conn.exec_first_opt::<u64, _, _>(
        "SELECT `child_ino` FROM `ofs_dentries` \
         WHERE `branch_id` = ? AND `parent` = ? AND `name` = ? AND `seq` <= ? \
         ORDER BY `seq` DESC LIMIT 1",
        (branch_id, parent, name, cap),
    )?;
    decode_opt(row, "ofs_dentries")
}

fn latest_dentry_map_for_layer<Q: Queryable>(
    conn: &mut Q,
    branch_id: u64,
    parent: u64,
    cap: u64,
) -> Result<BTreeMap<Vec<u8>, u64>> {
    let sql = "SELECT d.`name`, d.`child_ino` FROM `ofs_dentries` d \
               INNER JOIN ( \
                   SELECT `name`, MAX(`seq`) AS `max_seq` FROM `ofs_dentries` \
                   WHERE `branch_id` = ? AND `parent` = ? AND `seq` <= ? \
                   GROUP BY `name` \
               ) latest ON latest.`name` = d.`name` AND latest.`max_seq` = d.`seq` \
               WHERE d.`branch_id` = ? AND d.`parent` = ? \
               ORDER BY d.`name`";
    let mut out = BTreeMap::new();
    for row in conn.exec_iter(sql, (branch_id, parent, cap, branch_id, parent))? {
        let row = row?;
        let (name, child_ino): (Vec<u8>, u64) = decode_row(row, "ofs_dentries readdir")?;
        out.insert(name, child_ino);
    }
    Ok(out)
}

fn latest_inodes_for_layer_batch<Q: Queryable>(
    conn: &mut Q,
    branch_id: u64,
    cap: u64,
    inos: &[u64],
) -> Result<HashMap<u64, Option<InodeAttr>>> {
    let mut out = HashMap::new();
    for chunk in inos.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let sql = format!(
            "SELECT i.`ino`, i.`deleted`, i.`mode`, i.`nlink`, i.`uid`, i.`gid`, i.`size`, \
             i.`atime_ns`, i.`mtime_ns`, i.`ctime_ns`, i.`symlink_target` \
             FROM `ofs_inodes` i INNER JOIN ( \
                 SELECT `ino`, MAX(`seq`) AS `max_seq` FROM `ofs_inodes` \
                 WHERE `branch_id` = ? AND `seq` <= ? AND `ino` IN ({}) \
                 GROUP BY `ino` \
             ) m ON i.`ino` = m.`ino` AND i.`seq` = m.`max_seq` \
             WHERE i.`branch_id` = ?",
            placeholders
        );
        let mut params: Vec<Value> = Vec::with_capacity(chunk.len() + 3);
        params.push(Value::from(branch_id));
        params.push(Value::from(cap));
        for &ino in chunk {
            params.push(Value::from(ino));
        }
        params.push(Value::from(branch_id));
        for row in conn.exec_iter(sql.as_str(), params)? {
            let row = row?;
            let raw: InodeRow = decode_row(row, "ofs_inodes batch")?;
            let (attr, deleted) = inode_attr_from_row(raw);
            out.insert(attr.ino, if deleted { None } else { Some(attr) });
        }
    }
    Ok(out)
}

fn chunk_map_layer_range<Q: Queryable>(
    conn: &mut Q,
    branch_id: u64,
    ino: u64,
    first: u32,
    last: u32,
    cap: u64,
) -> Result<HashMap<u32, u64>> {
    let sql = "SELECT m.`chunk_idx`, m.`chunk_id` FROM `ofs_chunk_map` m \
               INNER JOIN ( \
                   SELECT `chunk_idx`, MAX(`seq`) AS `max_seq` FROM `ofs_chunk_map` \
                   WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` >= ? AND `chunk_idx` <= ? \
                     AND `seq` <= ? \
                   GROUP BY `chunk_idx` \
               ) l ON m.`chunk_idx` = l.`chunk_idx` AND m.`seq` = l.`max_seq` \
               WHERE m.`branch_id` = ? AND m.`ino` = ?";
    let mut out = HashMap::new();
    for row in conn.exec_iter(sql, (branch_id, ino, first, last, cap, branch_id, ino))? {
        let row = row?;
        let (idx, chunk_id): (u32, u64) = decode_row(row, "ofs_chunk_map range")?;
        out.insert(idx, chunk_id);
    }
    Ok(out)
}

fn fetch_chunk_data<Q: Queryable>(conn: &mut Q, chunk_id: u64) -> Result<Option<Vec<u8>>> {
    let row = conn.exec_first_opt::<Vec<u8>, _, _>(
        "SELECT `data` FROM `ofs_chunks` WHERE `chunk_id` = ?",
        (chunk_id,),
    )?;
    decode_opt(row, "ofs_chunks data")
}

fn fetch_chunks_data<Q: Queryable>(
    conn: &mut Q,
    chunk_ids: &[u64],
) -> Result<HashMap<u64, Vec<u8>>> {
    let mut out = HashMap::new();
    for chunk in chunk_ids.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let sql = format!(
            "SELECT `chunk_id`, `data` FROM `ofs_chunks` WHERE `chunk_id` IN ({})",
            placeholders
        );
        let params: Vec<Value> = chunk.iter().map(|&id| Value::from(id)).collect();
        for row in conn.exec_iter(sql.as_str(), params)? {
            let row = row?;
            let (chunk_id, data): (u64, Vec<u8>) = decode_row(row, "ofs_chunks batch")?;
            out.insert(chunk_id, data);
        }
    }
    Ok(out)
}

fn make_ino(branch_id: u64, local_ino: u64) -> Result<u64> {
    if branch_id > LOW32_MASK || local_ino > LOW32_MASK {
        return Err(OceanError::Db(
            "inode namespace exhausted for branch".to_string(),
        ));
    }
    Ok((branch_id << 32) | local_ino)
}

fn make_chunk_id(branch_id: u64, local_seq: u64) -> Result<u64> {
    if branch_id > LOW32_MASK || local_seq > LOW32_MASK {
        return Err(OceanError::Db(
            "chunk id namespace exhausted for branch".to_string(),
        ));
    }
    Ok((branch_id << 32) | local_seq)
}

// ---------------------------------------------------------------------------
// Per-branch store
// ---------------------------------------------------------------------------

/// Storage handle for one branch in the single-database CoW engine.
#[derive(Clone)]
pub struct CowBranchStore {
    cfg: OceanConfig,
    pool: Pool,
    branch_id: u64,
    branch_name: String,
    /// Resolution layers: `(branch_id, max_seq)`, newest (self) first.
    layers: Arc<Vec<(u64, u64)>>,
    next_ino: Arc<AtomicU64>,
    next_chunk_seq: Arc<AtomicU64>,
    inode_cache: Arc<RwLock<HashMap<(u64, u64), LayerEntry<InodeAttr>>>>,
    dentry_cache: Arc<RwLock<HashMap<(u64, u64, Vec<u8>), LayerEntry<u64>>>>,
}

impl CowBranchStore {
    /// Connect to a branch by name, loading its fixed ancestry chain.
    pub fn connect(cfg: &OceanConfig, branch_name: &str) -> Result<Self> {
        validate_branch_name(branch_name)?;
        let pool = connect_pool(cfg)?;
        let mut conn = pool.get_conn()?;
        let branch_sql = "SELECT `branch_id`, `parent_branch_id`, `fork_seq`, `head_seq`, \
                          `next_local_ino` FROM `ofs_branches` \
                          WHERE `name` = ? AND `dropped` = 0";
        let row = match conn
            .exec_first_opt::<(u64, Option<u64>, u64, u64, u64), _, _>(branch_sql, (branch_name,))
        {
            Ok(row) => decode_opt(row, "ofs_branches connect")?,
            Err(err) if is_missing_table_error(&err) => {
                ensure_schema(&mut conn, cfg)?;
                let row = conn.exec_first_opt::<(u64, Option<u64>, u64, u64, u64), _, _>(
                    branch_sql,
                    (branch_name,),
                )?;
                decode_opt(row, "ofs_branches connect")?
            }
            Err(err) => return Err(err.into()),
        };
        let (branch_id, parent_branch_id, fork_seq, _head_seq, next_local_ino) = match row {
            Some(values) => values,
            None => return Err(OceanError::NotFound(format!("branch '{}'", branch_name))),
        };
        if branch_id > LOW32_MASK {
            return Err(OceanError::Db(format!(
                "branch id {} exceeds 32-bit inode/chunk namespace",
                branch_id
            )));
        }

        let mut layers = vec![(branch_id, u64::MAX)];
        let mut current_parent = parent_branch_id;
        let mut current_fork_seq = fork_seq;
        let mut depth = 0usize;
        while let Some(parent_id) = current_parent {
            if depth >= 4096 {
                return Err(OceanError::Db(
                    "branch ancestry chain is too deep".to_string(),
                ));
            }
            layers.push((parent_id, current_fork_seq));
            let parent_row = conn.exec_first_opt::<(Option<u64>, u64), _, _>(
                "SELECT `parent_branch_id`, `fork_seq` FROM `ofs_branches` WHERE `branch_id` = ?",
                (parent_id,),
            )?;
            let (grandparent, parent_fork_seq) = decode_opt(parent_row, "ofs_branches ancestry")?
                .ok_or_else(|| {
                OceanError::Db(format!("missing ancestor branch {}", parent_id))
            })?;
            current_parent = grandparent;
            current_fork_seq = parent_fork_seq;
            depth += 1;
        }

        let ino_row = conn.exec_first_opt::<u64, _, _>(
            "SELECT CAST(COALESCE(MAX(`ino` & 4294967295), 0) + 1 AS UNSIGNED) FROM `ofs_inodes` \
             WHERE `branch_id` = ? AND (`ino` >> 32) = ?",
            (branch_id, branch_id),
        )?;
        let max_low = decode_opt(ino_row, "ofs_inodes max ino")?.unwrap_or(1);
        let next_ino = next_local_ino.max(max_low).max(1);

        let chunk_row = conn.exec_first_opt::<u64, _, _>(
            "SELECT CAST(COALESCE(MAX(`chunk_id` & 4294967295), 0) + 1 AS UNSIGNED) \
             FROM `ofs_chunks` WHERE `owner_branch_id` = ?",
            (branch_id,),
        )?;
        let next_chunk_seq = decode_opt(chunk_row, "ofs_chunks max chunk")?
            .unwrap_or(1)
            .max(1);

        let store = Self {
            cfg: cfg.clone(),
            pool,
            branch_id,
            branch_name: branch_name.to_string(),
            layers: Arc::new(layers),
            next_ino: Arc::new(AtomicU64::new(next_ino)),
            next_chunk_seq: Arc::new(AtomicU64::new(next_chunk_seq)),
            inode_cache: Arc::new(RwLock::new(HashMap::new())),
            dentry_cache: Arc::new(RwLock::new(HashMap::new())),
        };
        tracing::debug!(
            branch = %store.branch_name,
            branch_id = store.branch_id,
            next_ino,
            next_chunk_seq,
            "connected cow branch store"
        );
        Ok(store)
    }

    fn begin_mutation<'a>(
        &self,
        conn: &'a mut PooledConn,
    ) -> Result<(mysql::Transaction<'a>, u64, u64, u64)> {
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;
        let row = tx.exec_first_opt::<(u64, u64), _, _>(
            "SELECT `head_seq`, `next_local_ino` FROM `ofs_branches` \
             WHERE `branch_id` = ? AND `dropped` = 0 FOR UPDATE",
            (self.branch_id,),
        )?;
        let (head_seq, next_local_ino) = match decode_opt(row, "ofs_branches lock")? {
            Some(values) => values,
            None => {
                return Err(OceanError::NotFound(format!(
                    "branch '{}'",
                    self.branch_name
                )))
            }
        };
        let new_seq = head_seq
            .checked_add(1)
            .ok_or_else(|| OceanError::Db("branch sequence overflow".to_string()))?;
        tx.exec_drop(
            "UPDATE `ofs_branches` SET `head_seq` = ? WHERE `branch_id` = ?",
            (new_seq, self.branch_id),
        )?;
        // The branch row lock acquired above serializes with `fork_branch`
        // (which also locks the parent row FOR UPDATE), so this maximum is
        // race-free: no child fork can commit while this transaction holds
        // the lock. Any own row with `seq > max_pinned_seq` is invisible to
        // every child branch and can therefore be updated or pruned safely.
        let pinned_row = tx.exec_first_opt::<u64, _, _>(
            "SELECT CAST(COALESCE(MAX(`fork_seq`), 0) AS UNSIGNED) FROM `ofs_branches` \
             WHERE `parent_branch_id` = ?",
            (self.branch_id,),
        )?;
        let max_pinned_seq = decode_opt(pinned_row, "ofs_branches max fork_seq")?.unwrap_or(0);
        Ok((tx, new_seq, next_local_ino, max_pinned_seq))
    }

    fn insert_inode_row<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        seq: u64,
        deleted: bool,
        attr: &InodeAttr,
        max_pinned_seq: u64,
    ) -> Result<()> {
        // Superseded own rows above the highest child fork_seq are invisible
        // to every branch; drop them so repeated writes do not accumulate
        // redundant inode versions.
        conn.exec_drop(
            "DELETE FROM `ofs_inodes` \
             WHERE `branch_id` = ? AND `ino` = ? AND `seq` > ?",
            (self.branch_id, ino, max_pinned_seq),
        )?;
        let params = vec![
            Value::from(self.branch_id),
            Value::from(ino),
            Value::from(seq),
            Value::from(if deleted { 1u8 } else { 0u8 }),
            Value::from(attr.mode),
            Value::from(attr.nlink),
            Value::from(attr.uid),
            Value::from(attr.gid),
            Value::from(attr.size),
            Value::from(attr.atime_ns),
            Value::from(attr.mtime_ns),
            Value::from(attr.ctime_ns),
            Value::from(attr.symlink_target.as_deref()),
        ];
        conn.exec_drop(
            "INSERT INTO `ofs_inodes` (`branch_id`, `ino`, `seq`, `deleted`, `mode`, `nlink`, \
             `uid`, `gid`, `size`, `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params,
        )?;
        Ok(())
    }

    fn insert_dentry_row<Q: Queryable>(
        &self,
        conn: &mut Q,
        parent: u64,
        name: &[u8],
        seq: u64,
        child_ino: u64,
    ) -> Result<()> {
        conn.exec_drop(
            "INSERT INTO `ofs_dentries` (`branch_id`, `parent`, `name`, `seq`, `child_ino`) \
             VALUES (?, ?, ?, ?, ?)",
            (self.branch_id, parent, name, seq, child_ino),
        )?;
        Ok(())
    }

    fn insert_chunk_map_row<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        chunk_idx: u32,
        seq: u64,
        chunk_id: u64,
    ) -> Result<()> {
        conn.exec_drop(
            "INSERT INTO `ofs_chunk_map` (`branch_id`, `ino`, `chunk_idx`, `seq`, `chunk_id`) \
             VALUES (?, ?, ?, ?, ?)",
            (self.branch_id, ino, chunk_idx, seq, chunk_id),
        )?;
        Ok(())
    }

    fn insert_chunk_row<Q: Queryable>(
        &self,
        conn: &mut Q,
        chunk_id: u64,
        data: &[u8],
    ) -> Result<()> {
        conn.exec_drop(
            "INSERT INTO `ofs_chunks` (`chunk_id`, `owner_branch_id`, `data`) VALUES (?, ?, ?)",
            (chunk_id, self.branch_id, data),
        )?;
        Ok(())
    }

    fn delete_chunk_row<Q: Queryable>(&self, conn: &mut Q, chunk_id: u64) -> Result<()> {
        conn.exec_drop(
            "DELETE FROM `ofs_chunks` WHERE `chunk_id` = ? AND `owner_branch_id` = ?",
            (chunk_id, self.branch_id),
        )?;
        Ok(())
    }

    fn latest_own_chunk_map_row<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        chunk_idx: u32,
    ) -> Result<Option<(u64, u64)>> {
        let row = conn.exec_first_opt::<(u64, u64), _, _>(
            "SELECT `seq`, `chunk_id` FROM `ofs_chunk_map` \
             WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? \
             ORDER BY `seq` DESC LIMIT 1",
            (self.branch_id, ino, chunk_idx),
        )?;
        decode_opt(row, "ofs_chunk_map latest own")
    }

    fn unpinned_own_chunk_map_rows<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        chunk_idx: u32,
        max_pinned_seq: u64,
    ) -> Result<Vec<(u64, u64)>> {
        let mut rows = Vec::new();
        for row in conn.exec_iter(
            "SELECT `seq`, `chunk_id` FROM `ofs_chunk_map` \
             WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? AND `seq` > ? \
             ORDER BY `seq` DESC",
            (self.branch_id, ino, chunk_idx, max_pinned_seq),
        )? {
            rows.push(decode_row(row?, "ofs_chunk_map unpinned")?);
        }
        Ok(rows)
    }

    /// Write the chunk payload for `(ino, chunk_idx)` at `new_seq`.
    ///
    /// If `reusable_id` points to an unpinned chunk row owned by this branch,
    /// its payload is updated in place instead of inserting a new `ofs_chunks`
    /// row. Superseded unpinned map rows for the same chunk index (and their
    /// chunks) are pruned. Returns `Some(next_local_chunk_seq)` when a new
    /// chunk row was allocated.
    fn write_chunk_version<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        chunk_idx: u32,
        new_seq: u64,
        max_pinned_seq: u64,
        reusable_id: Option<u64>,
        data: &[u8],
    ) -> Result<Option<u64>> {
        let unpinned = self.unpinned_own_chunk_map_rows(conn, ino, chunk_idx, max_pinned_seq)?;
        for (old_seq, old_chunk_id) in unpinned {
            conn.exec_drop(
                "DELETE FROM `ofs_chunk_map` \
                 WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? AND `seq` = ?",
                (self.branch_id, ino, chunk_idx, old_seq),
            )?;
            if old_chunk_id != 0 && Some(old_chunk_id) != reusable_id {
                self.delete_chunk_row(conn, old_chunk_id)?;
            }
        }
        let (chunk_id, allocated_seq) = match reusable_id {
            Some(id) => {
                conn.exec_drop(
                    "UPDATE `ofs_chunks` SET `data` = ? \
                     WHERE `chunk_id` = ? AND `owner_branch_id` = ?",
                    (data, id, self.branch_id),
                )?;
                (id, None)
            }
            None => {
                let local_seq = self.next_chunk_seq_in_tx(conn)?;
                let id = make_chunk_id(self.branch_id, local_seq)?;
                self.insert_chunk_row(conn, id, data)?;
                (id, Some(local_seq + 1))
            }
        };
        self.insert_chunk_map_row(conn, ino, chunk_idx, new_seq, chunk_id)?;
        Ok(allocated_seq)
    }

    /// Whether a tombstone at `new_seq` is needed for `(ino, chunk_idx)` after
    /// its unpinned own rows have been removed: true if the remaining own
    /// version (if any) or the nearest ancestor version still exposes a chunk.
    fn chunk_index_needs_tombstone<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        chunk_idx: u32,
    ) -> Result<bool> {
        let own = conn.exec_first_opt::<u64, _, _>(
            "SELECT `chunk_id` FROM `ofs_chunk_map` \
             WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? \
             ORDER BY `seq` DESC LIMIT 1",
            (self.branch_id, ino, chunk_idx),
        )?;
        if let Some(chunk_id) = decode_opt(own, "ofs_chunk_map remaining own")? {
            return Ok(chunk_id != 0);
        }
        for &(branch_id, cap) in self.layers.iter().skip(1) {
            let row = conn.exec_first_opt::<u64, _, _>(
                "SELECT `chunk_id` FROM `ofs_chunk_map` \
                 WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? AND `seq` <= ? \
                 ORDER BY `seq` DESC LIMIT 1",
                (branch_id, ino, chunk_idx, cap),
            )?;
            if let Some(chunk_id) = decode_opt(row, "ofs_chunk_map ancestor")? {
                return Ok(chunk_id != 0);
            }
        }
        Ok(false)
    }

    /// Remove unpinned own versions of `(ino, chunk_idx)` (deleting their
    /// `ofs_chunks` rows too) and add a tombstone at `new_seq` if a pinned or
    /// ancestor version remains visible.
    fn prune_truncated_chunk_index<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        chunk_idx: u32,
        new_seq: u64,
        max_pinned_seq: u64,
    ) -> Result<()> {
        let unpinned = self.unpinned_own_chunk_map_rows(conn, ino, chunk_idx, max_pinned_seq)?;
        for (old_seq, old_chunk_id) in unpinned {
            conn.exec_drop(
                "DELETE FROM `ofs_chunk_map` \
                 WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? AND `seq` = ?",
                (self.branch_id, ino, chunk_idx, old_seq),
            )?;
            if old_chunk_id != 0 {
                self.delete_chunk_row(conn, old_chunk_id)?;
            }
        }
        if self.chunk_index_needs_tombstone(conn, ino, chunk_idx)? {
            self.insert_chunk_map_row(conn, ino, chunk_idx, new_seq, 0)?;
        }
        Ok(())
    }

    /// Reclaim unpinned chunks owned by this branch for an inode that is being
    /// deleted, and tombstone any chunk indices still pinned by a child or
    /// present in an ancestor layer.
    fn prune_deleted_inode_chunks<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        new_seq: u64,
        max_pinned_seq: u64,
    ) -> Result<()> {
        let mut unpinned: Vec<(u64, u32, u64)> = Vec::new();
        for row in conn.exec_iter(
            "SELECT `seq`, `chunk_idx`, `chunk_id` FROM `ofs_chunk_map` \
             WHERE `branch_id` = ? AND `ino` = ? AND `seq` > ?",
            (self.branch_id, ino, max_pinned_seq),
        )? {
            unpinned.push(decode_row(row?, "ofs_chunk_map unpinned inode")?);
        }
        for (seq, chunk_idx, chunk_id) in unpinned {
            conn.exec_drop(
                "DELETE FROM `ofs_chunk_map` \
                 WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? AND `seq` = ?",
                (self.branch_id, ino, chunk_idx, seq),
            )?;
            if chunk_id != 0 {
                self.delete_chunk_row(conn, chunk_id)?;
            }
        }
        let mut indices: BTreeSet<u32> = BTreeSet::new();
        for row in conn.exec_iter(
            "SELECT DISTINCT `chunk_idx` FROM `ofs_chunk_map` \
             WHERE `branch_id` = ? AND `ino` = ?",
            (self.branch_id, ino),
        )? {
            let (chunk_idx,): (u32,) = decode_row(row?, "ofs_chunk_map pinned indices")?;
            indices.insert(chunk_idx);
        }
        for &(branch_id, cap) in self.layers.iter().skip(1) {
            for row in conn.exec_iter(
                "SELECT DISTINCT `chunk_idx` FROM `ofs_chunk_map` \
                 WHERE `branch_id` = ? AND `ino` = ? AND `seq` <= ?",
                (branch_id, ino, cap),
            )? {
                let (chunk_idx,): (u32,) = decode_row(row?, "ofs_chunk_map ancestor indices")?;
                indices.insert(chunk_idx);
            }
        }
        for chunk_idx in indices {
            self.insert_chunk_map_row(conn, ino, chunk_idx, new_seq, 0)?;
        }
        Ok(())
    }

    fn next_chunk_seq_in_tx<Q: Queryable>(&self, conn: &mut Q) -> Result<u64> {
        let row = conn.exec_first_opt::<u64, _, _>(
            "SELECT CAST(COALESCE(MAX(`chunk_id` & 4294967295), 0) + 1 AS UNSIGNED) \
             FROM `ofs_chunks` WHERE `owner_branch_id` = ?",
            (self.branch_id,),
        )?;
        Ok(decode_opt(row, "ofs_chunks next chunk")?
            .unwrap_or(1)
            .max(1))
    }

    fn resolve_inode_q<Q: Queryable>(&self, conn: &mut Q, ino: u64) -> Result<Option<InodeAttr>> {
        if let Some((attr, deleted)) = latest_inode_row(conn, self.branch_id, ino, u64::MAX)? {
            return Ok(if deleted { None } else { Some(attr) });
        }
        for &(layer_branch, cap) in self.layers.iter().skip(1) {
            let key = (layer_branch, ino);
            let cached = self
                .inode_cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
                .cloned();
            let entry = match cached {
                Some(entry) => entry,
                None => {
                    let entry = match latest_inode_row(conn, layer_branch, ino, cap)? {
                        Some((_, true)) => LayerEntry::Deleted,
                        Some((attr, false)) => LayerEntry::Present(attr),
                        None => LayerEntry::Missing,
                    };
                    self.inode_cache
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(key, entry.clone());
                    entry
                }
            };
            match entry {
                LayerEntry::Missing => continue,
                LayerEntry::Deleted => return Ok(None),
                LayerEntry::Present(attr) => return Ok(Some(attr)),
            }
        }
        Ok(None)
    }

    fn resolve_dentry_q<Q: Queryable>(
        &self,
        conn: &mut Q,
        parent: u64,
        name: &[u8],
    ) -> Result<Option<u64>> {
        if let Some(child_ino) = latest_dentry_row(conn, self.branch_id, parent, name, u64::MAX)? {
            return Ok(if child_ino == 0 {
                None
            } else {
                Some(child_ino)
            });
        }
        for &(layer_branch, cap) in self.layers.iter().skip(1) {
            let key = (layer_branch, parent, name.to_vec());
            let cached = self
                .dentry_cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
                .cloned();
            let entry = match cached {
                Some(entry) => entry,
                None => {
                    let entry = match latest_dentry_row(conn, layer_branch, parent, name, cap)? {
                        Some(0) => LayerEntry::Deleted,
                        Some(child_ino) => LayerEntry::Present(child_ino),
                        None => LayerEntry::Missing,
                    };
                    self.dentry_cache
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(key, entry.clone());
                    entry
                }
            };
            match entry {
                LayerEntry::Missing => continue,
                LayerEntry::Deleted => return Ok(None),
                LayerEntry::Present(child_ino) => return Ok(Some(child_ino)),
            }
        }
        Ok(None)
    }

    fn resolve_chunk_id_q<Q: Queryable>(
        &self,
        conn: &mut Q,
        ino: u64,
        chunk_idx: u32,
    ) -> Result<Option<u64>> {
        for &(branch_id, cap) in self.layers.iter() {
            let row = conn.exec_first_opt::<u64, _, _>(
                "SELECT `chunk_id` FROM `ofs_chunk_map` \
                 WHERE `branch_id` = ? AND `ino` = ? AND `chunk_idx` = ? AND `seq` <= ? \
                 ORDER BY `seq` DESC LIMIT 1",
                (branch_id, ino, chunk_idx, cap),
            )?;
            if let Some(chunk_id) = decode_opt(row, "ofs_chunk_map")? {
                return Ok(if chunk_id == 0 { None } else { Some(chunk_id) });
            }
        }
        Ok(None)
    }

    fn resolve_inodes_batch<Q: Queryable>(
        &self,
        conn: &mut Q,
        inos: &[u64],
    ) -> Result<HashMap<u64, Option<InodeAttr>>> {
        let mut resolved: HashMap<u64, Option<InodeAttr>> = HashMap::new();
        let mut remaining: Vec<u64> = inos.to_vec();
        remaining.sort_unstable();
        remaining.dedup();
        for &(branch_id, cap) in self.layers.iter() {
            if remaining.is_empty() {
                break;
            }
            let found = latest_inodes_for_layer_batch(conn, branch_id, cap, &remaining)?;
            for (ino, attr) in found {
                resolved.insert(ino, attr);
            }
            remaining.retain(|ino| !resolved.contains_key(ino));
        }
        Ok(resolved)
    }

    fn latest_dentries_overlay_q<Q: Queryable>(
        &self,
        conn: &mut Q,
        parent: u64,
    ) -> Result<BTreeMap<Vec<u8>, u64>> {
        let mut map = BTreeMap::new();
        for &(branch_id, cap) in self.layers.iter().rev() {
            let layer = latest_dentry_map_for_layer(conn, branch_id, parent, cap)?;
            for (name, child_ino) in layer {
                if child_ino == 0 {
                    map.remove(&name);
                } else {
                    map.insert(name, child_ino);
                }
            }
        }
        Ok(map)
    }

    fn find_parent_q<Q: Queryable>(&self, conn: &mut Q, ino: u64) -> Result<Option<u64>> {
        for &(branch_id, cap) in self.layers.iter() {
            let sql = "SELECT d.`parent`, d.`name` FROM `ofs_dentries` d \
                       WHERE d.`branch_id` = ? AND d.`seq` <= ? AND d.`child_ino` = ? \
                         AND d.`seq` = ( \
                             SELECT MAX(d2.`seq`) FROM `ofs_dentries` d2 \
                             WHERE d2.`branch_id` = d.`branch_id` AND d2.`parent` = d.`parent` \
                               AND d2.`name` = d.`name` AND d2.`seq` <= ? \
                         ) \
                       ORDER BY d.`seq` DESC";
            let mut candidates: Vec<(u64, Vec<u8>)> = Vec::new();
            for row in conn.exec_iter(sql, (branch_id, cap, ino, cap))? {
                let row = row?;
                let (parent, name): (u64, Vec<u8>) = decode_row(row, "ofs_dentries parent")?;
                candidates.push((parent, name));
            }
            for (parent, name) in candidates {
                if self.resolve_dentry_q(conn, parent, &name)? == Some(ino) {
                    return Ok(Some(parent));
                }
            }
        }
        Ok(None)
    }

    fn is_descendant_q<Q: Queryable>(
        &self,
        conn: &mut Q,
        ancestor: u64,
        mut node: u64,
    ) -> Result<bool> {
        for _ in 0..4096 {
            if node == ancestor {
                return Ok(true);
            }
            if node == ROOT_INO {
                return Ok(false);
            }
            match self.find_parent_q(conn, node)? {
                Some(parent) if parent != node => node = parent,
                _ => return Ok(false),
            }
        }
        Ok(false)
    }

    fn flush_pending<Q: Queryable>(
        &self,
        conn: &mut Q,
        pending: &HashMap<u64, (InodeAttr, bool)>,
        new_seq: u64,
        max_pinned_seq: u64,
    ) -> Result<()> {
        for (ino, (attr, deleted)) in pending {
            self.insert_inode_row(conn, *ino, new_seq, *deleted, attr, max_pinned_seq)?;
        }
        Ok(())
    }

    pub fn import_directory(&self, src_dir: &Path, workers: usize) -> Result<ImportStats> {
        let started = Instant::now();
        // Imported inodes are dense 2..=N, allocated in plan order.
        let ino_counter = AtomicU64::new(ROOT_INO + 1);
        let mut plan = build_import_plan(src_dir, || ino_counter.fetch_add(1, Ordering::Relaxed))?;

        // Verify the branch is fresh and not dropped.
        {
            let mut conn = self.pool.get_conn()?;
            let row = conn.exec_first_opt::<(u64, i8), _, _>(
                "SELECT `head_seq`, `dropped` FROM `ofs_branches` WHERE `branch_id` = ?",
                (self.branch_id,),
            )?;
            let (head_seq, dropped) = decode_opt(row, "ofs_branches import")?
                .ok_or_else(|| OceanError::NotFound(format!("branch '{}'", self.branch_name)))?;
            if dropped != 0 {
                return Err(OceanError::NotFound(format!(
                    "branch '{}'",
                    self.branch_name
                )));
            }
            if head_seq != 0 {
                return Err(OceanError::AlreadyExists(format!(
                    "branch '{}' already contains data",
                    self.branch_name
                )));
            }
        }

        let next_local_ino = plan
            .entries
            .iter()
            .map(|entry| entry.inode.ino)
            .max()
            .unwrap_or(ROOT_INO)
            + 1;
        let max_workers = workers.max(1).min(self.cfg.pool_max_conns.max(1)).max(1);

        // Phase 0: insert root inode at seq=1.
        {
            let mut conn = self.pool.get_conn()?;
            let root_attr = InodeAttr {
                ino: ROOT_INO,
                mode: plan.root.mode,
                nlink: plan.root.nlink,
                uid: plan.root.uid,
                gid: plan.root.gid,
                size: 0,
                atime_ns: plan.root.atime_ns,
                mtime_ns: plan.root.mtime_ns,
                ctime_ns: plan.root.ctime_ns,
                symlink_target: None,
            };
            self.insert_inode_row(&mut conn, ROOT_INO, 1, false, &root_attr, 0)?;
        }

        let import_result: Result<()> = (|| {
            // Phase 1: inode + dentry metadata in parallel batches.
            if !plan.entries.is_empty() {
                let entries = &plan.entries;
                let next = AtomicUsize::new(0);
                let stop = AtomicBool::new(false);
                let worker_count = max_workers
                    .min(entries.len().div_ceil(METADATA_BATCH_ROWS))
                    .max(1);
                let result = std::thread::scope(|scope| {
                    let mut handles = Vec::with_capacity(worker_count);
                    for _ in 0..worker_count {
                        let pool = &self.pool;
                        let next = &next;
                        let stop = &stop;
                        let branch_id = self.branch_id;
                        handles.push(scope.spawn(move || -> Result<()> {
                            let mut conn = pool.get_conn()?;
                            loop {
                                if stop.load(Ordering::Relaxed) {
                                    break;
                                }
                                let start = next.fetch_add(METADATA_BATCH_ROWS, Ordering::Relaxed);
                                if start >= entries.len() {
                                    break;
                                }
                                let end = (start + METADATA_BATCH_ROWS).min(entries.len());
                                if let Err(err) = insert_cow_entries_batch(
                                    &mut conn,
                                    branch_id,
                                    &entries[start..end],
                                ) {
                                    stop.store(true, Ordering::Relaxed);
                                    return Err(err);
                                }
                            }
                            Ok(())
                        }));
                    }
                    join_workers(handles)
                });
                result?;
            }

            // Phase 2: read files and insert chunks + chunk map rows.
            if !plan.files.is_empty() {
                let files = &plan.files;
                let next = AtomicUsize::new(0);
                let stop = AtomicBool::new(false);
                let worker_count = max_workers.min(files.len()).max(1);
                let branch_id = self.branch_id;
                let next_chunk = self.next_chunk_seq.as_ref();
                let result = std::thread::scope(|scope| {
                    let mut handles = Vec::with_capacity(worker_count);
                    for _ in 0..worker_count {
                        let pool = &self.pool;
                        let next = &next;
                        let stop = &stop;
                        handles.push(scope.spawn(move || -> Result<()> {
                            let mut conn = pool.get_conn()?;
                            let mut chunk_batch: Vec<(u64, Vec<u8>)> = Vec::with_capacity(64);
                            let mut map_batch: Vec<(u64, u32, u64)> = Vec::with_capacity(64);
                            let mut batch_bytes: usize = 0;
                            let mut buf = vec![0u8; CHUNK_SIZE];
                            loop {
                                if stop.load(Ordering::Relaxed) {
                                    break;
                                }
                                let idx = next.fetch_add(1, Ordering::Relaxed);
                                if idx >= files.len() {
                                    break;
                                }
                                if let Err(err) = import_one_file_cow(
                                    &mut conn,
                                    branch_id,
                                    next_chunk,
                                    &files[idx],
                                    &mut chunk_batch,
                                    &mut map_batch,
                                    &mut batch_bytes,
                                    &mut buf,
                                ) {
                                    stop.store(true, Ordering::Relaxed);
                                    return Err(err);
                                }
                            }
                            if !stop.load(Ordering::Relaxed) && !chunk_batch.is_empty() {
                                if let Err(err) = flush_cow_chunk_batch(
                                    &mut conn,
                                    branch_id,
                                    &mut chunk_batch,
                                    &mut map_batch,
                                    &mut batch_bytes,
                                ) {
                                    stop.store(true, Ordering::Relaxed);
                                    return Err(err);
                                }
                            }
                            Ok(())
                        }));
                    }
                    join_workers(handles)
                });
                result?;
            }

            // Finalize branch: head_seq=1 and next_local_ino = N + 1.
            let mut conn = self.pool.get_conn()?;
            conn.exec_drop(
                "UPDATE `ofs_branches` SET `head_seq` = 1, `next_local_ino` = ? \
                 WHERE `branch_id` = ? AND `dropped` = 0 AND `head_seq` = 0",
                (next_local_ino, self.branch_id),
            )?;
            if conn.affected_rows() != 1 {
                return Err(OceanError::NotFound(format!(
                    "branch '{}'",
                    self.branch_name
                )));
            }
            Ok(())
        })();

        if let Err(err) = import_result {
            // Best-effort cleanup of the partially imported fresh branch.
            if let Ok(mut conn) = self.pool.get_conn() {
                let _ = delete_branch_rows_tx(&mut conn, self.branch_id);
            }
            return Err(err);
        }

        self.next_ino.store(next_local_ino, Ordering::Relaxed);
        plan.stats.elapsed_ms = started.elapsed().as_millis();
        Ok(plan.stats)
    }

    pub fn get_inode(&self, ino: u64) -> Result<InodeAttr> {
        let mut conn = self.pool.get_conn()?;
        self.resolve_inode_q(&mut conn, ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))
    }

    pub fn lookup(&self, parent: u64, name: &[u8]) -> Result<InodeAttr> {
        if name == b"." {
            return self.get_inode(parent);
        }
        let mut conn = self.pool.get_conn()?;
        if name == b".." {
            if parent == ROOT_INO {
                return self
                    .resolve_inode_q(&mut conn, ROOT_INO)?
                    .ok_or_else(|| OceanError::NotFound(format!("inode {}", ROOT_INO)));
            }
            let parent_ino = self.find_parent_q(&mut conn, parent)?.unwrap_or(ROOT_INO);
            return self
                .resolve_inode_q(&mut conn, parent_ino)?
                .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent_ino)));
        }
        validate_name(name)?;
        if let Some(child_ino) = self.resolve_dentry_q(&mut conn, parent, name)? {
            if let Some(attr) = self.resolve_inode_q(&mut conn, child_ino)? {
                return Ok(attr);
            }
        }
        match self.resolve_inode_q(&mut conn, parent)? {
            None => Err(OceanError::NotFound(format!("inode {}", parent))),
            Some(attr) if attr.mode & S_IFMT != S_IFDIR => {
                Err(OceanError::NotDir(format!("inode {}", parent)))
            }
            Some(_) => Err(OceanError::NotFound(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            ))),
        }
    }

    pub fn readdir(&self, parent: u64) -> Result<Vec<DirEntry>> {
        let mut conn = self.pool.get_conn()?;
        let parent_attr = self
            .resolve_inode_q(&mut conn, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if parent_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let map = self.latest_dentries_overlay_q(&mut conn, parent)?;
        let inos: Vec<u64> = map.values().copied().collect();
        let attrs = self.resolve_inodes_batch(&mut conn, &inos)?;
        let mut entries = Vec::with_capacity(map.len());
        for (name, ino) in map {
            if let Some(Some(attr)) = attrs.get(&ino) {
                entries.push(DirEntry {
                    ino,
                    name,
                    mode: attr.mode,
                });
            }
        }
        Ok(entries)
    }

    pub fn create_file(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        let mode = normalize_create_mode(mode);
        self.create_node(parent, name, mode, uid, gid, None, 0, 1, false)
    }

    pub fn mkdir(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        let mode = normalize_mkdir_mode(mode);
        self.create_node(parent, name, mode, uid, gid, None, 0, 2, true)
    }

    pub fn symlink(
        &self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        validate_name(name)?;
        if target.is_empty() {
            return Err(OceanError::InvalidArg(
                "symlink target must not be empty".to_string(),
            ));
        }
        if target.len() > MAX_SYMLINK_LEN {
            return Err(OceanError::InvalidArg(format!(
                "symlink target is too long ({} bytes)",
                target.len()
            )));
        }
        if target.contains(&0) {
            return Err(OceanError::InvalidArg(
                "symlink target must not contain NUL".to_string(),
            ));
        }
        let mode = S_IFLNK | 0o777;
        let target_vec = target.to_vec();
        let size = target_vec.len() as u64;
        self.create_node(
            parent,
            name,
            mode,
            uid,
            gid,
            Some(target_vec),
            size,
            1,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn create_node(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
        symlink_target: Option<Vec<u8>>,
        size: u64,
        nlink: u32,
        is_dir: bool,
    ) -> Result<InodeAttr> {
        validate_name(name)?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let (mut tx, new_seq, next_local_ino, max_pinned_seq) = self.begin_mutation(&mut conn)?;

        let parent_attr = self
            .resolve_inode_q(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if parent_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        if self.resolve_dentry_q(&mut tx, parent, name)?.is_some() {
            return Err(OceanError::AlreadyExists(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            )));
        }
        let local_ino = next_local_ino;
        let ino = make_ino(self.branch_id, local_ino)?;
        tx.exec_drop(
            "UPDATE `ofs_branches` SET `next_local_ino` = ? WHERE `branch_id` = ?",
            (local_ino + 1, self.branch_id),
        )?;
        let attr = InodeAttr {
            ino,
            mode,
            nlink,
            uid,
            gid,
            size,
            atime_ns: now,
            mtime_ns: now,
            ctime_ns: now,
            symlink_target,
        };
        self.insert_inode_row(&mut tx, ino, new_seq, false, &attr, max_pinned_seq)?;
        self.insert_dentry_row(&mut tx, parent, name, new_seq, ino)?;
        let mut parent_updated = parent_attr;
        if is_dir {
            parent_updated.nlink = parent_updated.nlink.saturating_add(1);
        }
        parent_updated.mtime_ns = now;
        parent_updated.ctime_ns = now;
        self.insert_inode_row(
            &mut tx,
            parent,
            new_seq,
            false,
            &parent_updated,
            max_pinned_seq,
        )?;
        tx.commit()?;
        self.next_ino.store(local_ino + 1, Ordering::Relaxed);
        Ok(attr)
    }

    pub fn link(&self, ino: u64, newparent: u64, newname: &[u8]) -> Result<InodeAttr> {
        validate_name(newname)?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let (mut tx, new_seq, _, max_pinned_seq) = self.begin_mutation(&mut conn)?;
        let mut attr = self
            .resolve_inode_q(&mut tx, ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))?;
        if attr.mode & S_IFMT == S_IFDIR {
            return Err(OceanError::InvalidArg(
                "hard links to directories are not allowed".to_string(),
            ));
        }
        let parent_attr = self
            .resolve_inode_q(&mut tx, newparent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", newparent)))?;
        if parent_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", newparent)));
        }
        if self
            .resolve_dentry_q(&mut tx, newparent, newname)?
            .is_some()
        {
            return Err(OceanError::AlreadyExists(format!(
                "entry '{}'",
                String::from_utf8_lossy(newname)
            )));
        }
        self.insert_dentry_row(&mut tx, newparent, newname, new_seq, ino)?;
        attr.nlink = attr.nlink.saturating_add(1);
        attr.ctime_ns = now;
        self.insert_inode_row(&mut tx, ino, new_seq, false, &attr, max_pinned_seq)?;
        let mut parent_updated = parent_attr;
        parent_updated.mtime_ns = now;
        parent_updated.ctime_ns = now;
        self.insert_inode_row(
            &mut tx,
            newparent,
            new_seq,
            false,
            &parent_updated,
            max_pinned_seq,
        )?;
        tx.commit()?;
        Ok(attr)
    }

    pub fn unlink(&self, parent: u64, name: &[u8]) -> Result<()> {
        validate_name(name)?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let (mut tx, new_seq, _, max_pinned_seq) = self.begin_mutation(&mut conn)?;
        let parent_attr = self
            .resolve_inode_q(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if parent_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let child_ino = self
            .resolve_dentry_q(&mut tx, parent, name)?
            .ok_or_else(|| {
                OceanError::NotFound(format!("entry '{}'", String::from_utf8_lossy(name)))
            })?;
        let mut attr = self
            .resolve_inode_q(&mut tx, child_ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", child_ino)))?;
        if attr.mode & S_IFMT == S_IFDIR {
            return Err(OceanError::IsDir(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            )));
        }
        self.insert_dentry_row(&mut tx, parent, name, new_seq, 0)?;
        if attr.nlink <= 1 {
            self.insert_inode_row(&mut tx, child_ino, new_seq, true, &attr, max_pinned_seq)?;
            self.prune_deleted_inode_chunks(&mut tx, child_ino, new_seq, max_pinned_seq)?;
        } else {
            attr.nlink -= 1;
            attr.ctime_ns = now;
            self.insert_inode_row(&mut tx, child_ino, new_seq, false, &attr, max_pinned_seq)?;
        }
        let mut parent_updated = parent_attr;
        parent_updated.mtime_ns = now;
        parent_updated.ctime_ns = now;
        self.insert_inode_row(
            &mut tx,
            parent,
            new_seq,
            false,
            &parent_updated,
            max_pinned_seq,
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn rmdir(&self, parent: u64, name: &[u8]) -> Result<()> {
        validate_name(name)?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let (mut tx, new_seq, _, max_pinned_seq) = self.begin_mutation(&mut conn)?;
        let parent_attr = self
            .resolve_inode_q(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if parent_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let child_ino = self
            .resolve_dentry_q(&mut tx, parent, name)?
            .ok_or_else(|| {
                OceanError::NotFound(format!("entry '{}'", String::from_utf8_lossy(name)))
            })?;
        let child_attr = self
            .resolve_inode_q(&mut tx, child_ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", child_ino)))?;
        if child_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            )));
        }
        let children = self.latest_dentries_overlay_q(&mut tx, child_ino)?;
        if !children.is_empty() {
            return Err(OceanError::NotEmpty(format!(
                "directory '{}'",
                String::from_utf8_lossy(name)
            )));
        }
        self.insert_dentry_row(&mut tx, parent, name, new_seq, 0)?;
        self.insert_inode_row(
            &mut tx,
            child_ino,
            new_seq,
            true,
            &child_attr,
            max_pinned_seq,
        )?;
        let mut parent_updated = parent_attr;
        parent_updated.nlink = if parent_updated.nlink > 2 {
            parent_updated.nlink - 1
        } else {
            2
        };
        parent_updated.mtime_ns = now;
        parent_updated.ctime_ns = now;
        self.insert_inode_row(
            &mut tx,
            parent,
            new_seq,
            false,
            &parent_updated,
            max_pinned_seq,
        )?;
        tx.commit()?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn rename(
        &self,
        parent: u64,
        name: &[u8],
        newparent: u64,
        newname: &[u8],
        flags: u32,
    ) -> Result<()> {
        validate_name(name)?;
        validate_name(newname)?;
        if flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE) != 0 {
            return Err(OceanError::InvalidArg(format!(
                "unsupported rename flags 0x{:x}",
                flags
            )));
        }
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let (mut tx, new_seq, _, max_pinned_seq) = self.begin_mutation(&mut conn)?;

        let old_parent_attr = self
            .resolve_inode_q(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if old_parent_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let new_parent_attr = self
            .resolve_inode_q(&mut tx, newparent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", newparent)))?;
        if new_parent_attr.mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", newparent)));
        }

        let src_ino = self
            .resolve_dentry_q(&mut tx, parent, name)?
            .ok_or_else(|| {
                OceanError::NotFound(format!("entry '{}'", String::from_utf8_lossy(name)))
            })?;
        let src_attr = self
            .resolve_inode_q(&mut tx, src_ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", src_ino)))?;
        let src_is_dir = src_attr.mode & S_IFMT == S_IFDIR;

        if parent == newparent && name == newname {
            if flags & RENAME_NOREPLACE != 0 {
                return Err(OceanError::AlreadyExists(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(name)
                )));
            }
            return Ok(());
        }
        if src_is_dir && self.is_descendant_q(&mut tx, src_ino, newparent)? {
            return Err(OceanError::InvalidArg(
                "cannot move a directory into itself".to_string(),
            ));
        }

        let mut pending: HashMap<u64, (InodeAttr, bool)> = HashMap::new();
        pending.insert(parent, (old_parent_attr, false));
        if newparent != parent {
            pending.insert(newparent, (new_parent_attr, false));
        }

        if flags & RENAME_EXCHANGE != 0 {
            let dst_ino = self
                .resolve_dentry_q(&mut tx, newparent, newname)?
                .ok_or_else(|| {
                    OceanError::NotFound(format!("entry '{}'", String::from_utf8_lossy(newname)))
                })?;
            let dst_attr = self
                .resolve_inode_q(&mut tx, dst_ino)?
                .ok_or_else(|| OceanError::NotFound(format!("inode {}", dst_ino)))?;
            let dst_is_dir = dst_attr.mode & S_IFMT == S_IFDIR;
            if src_is_dir != dst_is_dir {
                return if src_is_dir {
                    Err(OceanError::NotDir(format!(
                        "entry '{}'",
                        String::from_utf8_lossy(newname)
                    )))
                } else {
                    Err(OceanError::IsDir(format!(
                        "entry '{}'",
                        String::from_utf8_lossy(newname)
                    )))
                };
            }
            if src_ino == dst_ino {
                return Ok(());
            }
            if src_is_dir && self.is_descendant_q(&mut tx, dst_ino, parent)? {
                return Err(OceanError::InvalidArg(
                    "rename exchange creates a directory cycle".to_string(),
                ));
            }
            self.insert_dentry_row(&mut tx, parent, name, new_seq, dst_ino)?;
            self.insert_dentry_row(&mut tx, newparent, newname, new_seq, src_ino)?;
            put_pending(&mut pending, src_ino, src_attr, false);
            put_pending(&mut pending, dst_ino, dst_attr, false);
            if let Some(entry) = pending.get_mut(&src_ino) {
                entry.0.ctime_ns = now;
            }
            if let Some(entry) = pending.get_mut(&dst_ino) {
                entry.0.ctime_ns = now;
            }
            if let Some(entry) = pending.get_mut(&parent) {
                entry.0.mtime_ns = now;
                entry.0.ctime_ns = now;
            }
            if let Some(entry) = pending.get_mut(&newparent) {
                entry.0.mtime_ns = now;
                entry.0.ctime_ns = now;
            }
            self.flush_pending(&mut tx, &pending, new_seq, max_pinned_seq)?;
            tx.commit()?;
            return Ok(());
        }

        let dst = self.resolve_dentry_q(&mut tx, newparent, newname)?;
        if dst.is_some() && flags & RENAME_NOREPLACE != 0 {
            return Err(OceanError::AlreadyExists(format!(
                "entry '{}'",
                String::from_utf8_lossy(newname)
            )));
        }
        if let Some(dst_ino) = dst {
            if dst_ino == src_ino {
                return Ok(());
            }
            let dst_attr = self
                .resolve_inode_q(&mut tx, dst_ino)?
                .ok_or_else(|| OceanError::NotFound(format!("inode {}", dst_ino)))?;
            let dst_is_dir = dst_attr.mode & S_IFMT == S_IFDIR;
            if src_is_dir && !dst_is_dir {
                return Err(OceanError::NotDir(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(newname)
                )));
            }
            if !src_is_dir && dst_is_dir {
                return Err(OceanError::IsDir(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(newname)
                )));
            }
            if dst_is_dir {
                let children = self.latest_dentries_overlay_q(&mut tx, dst_ino)?;
                if !children.is_empty() {
                    return Err(OceanError::NotEmpty(format!(
                        "directory '{}'",
                        String::from_utf8_lossy(newname)
                    )));
                }
                put_pending(&mut pending, dst_ino, dst_attr, true);
                if parent != newparent {
                    if let Some(entry) = pending.get_mut(&parent) {
                        entry.0.nlink = if entry.0.nlink > 2 {
                            entry.0.nlink - 1
                        } else {
                            2
                        };
                    }
                }
            } else if dst_attr.nlink <= 1 {
                put_pending(&mut pending, dst_ino, dst_attr, true);
            } else {
                let mut updated = dst_attr;
                updated.nlink -= 1;
                updated.ctime_ns = now;
                put_pending(&mut pending, dst_ino, updated, false);
                if let Some(entry) = pending.get_mut(&dst_ino) {
                    entry.0.ctime_ns = now;
                }
            }
        } else if src_is_dir && parent != newparent {
            if let Some(entry) = pending.get_mut(&parent) {
                entry.0.nlink = if entry.0.nlink > 2 {
                    entry.0.nlink - 1
                } else {
                    2
                };
            }
            if let Some(entry) = pending.get_mut(&newparent) {
                entry.0.nlink = entry.0.nlink.saturating_add(1);
            }
        }

        self.insert_dentry_row(&mut tx, parent, name, new_seq, 0)?;
        self.insert_dentry_row(&mut tx, newparent, newname, new_seq, src_ino)?;
        put_pending(&mut pending, src_ino, src_attr, false);
        if let Some(entry) = pending.get_mut(&src_ino) {
            entry.0.ctime_ns = now;
        }
        if let Some(entry) = pending.get_mut(&parent) {
            entry.0.mtime_ns = now;
            entry.0.ctime_ns = now;
        }
        if let Some(entry) = pending.get_mut(&newparent) {
            entry.0.mtime_ns = now;
            entry.0.ctime_ns = now;
        }
        self.flush_pending(&mut tx, &pending, new_seq, max_pinned_seq)?;
        tx.commit()?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn setattr(
        &self,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime_ns: Option<i64>,
        mtime_ns: Option<i64>,
    ) -> Result<InodeAttr> {
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let (mut tx, new_seq, _, max_pinned_seq) = self.begin_mutation(&mut conn)?;
        let mut attr = self
            .resolve_inode_q(&mut tx, ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))?;
        let ftype = attr.mode & S_IFMT;
        let mut changed = false;
        let mut new_chunk_seq: Option<u64> = None;

        if let Some(new_mode) = mode {
            let type_bits = if ftype != 0 { ftype } else { new_mode & S_IFMT };
            attr.mode = type_bits | (new_mode & 0o7777);
            changed = true;
        }
        if let Some(new_uid) = uid {
            attr.uid = new_uid;
            changed = true;
        }
        if let Some(new_gid) = gid {
            attr.gid = new_gid;
            changed = true;
        }
        if let Some(new_atime) = atime_ns {
            attr.atime_ns = new_atime;
            changed = true;
        }
        if let Some(new_mtime) = mtime_ns {
            attr.mtime_ns = new_mtime;
            changed = true;
        }
        if let Some(new_size) = size {
            if ftype == S_IFDIR {
                return Err(OceanError::IsDir(format!("inode {}", ino)));
            }
            if ftype == S_IFLNK {
                return Err(OceanError::InvalidArg(format!(
                    "cannot truncate symlink inode {}",
                    ino
                )));
            }
            if new_size < attr.size {
                let old_chunks = chunk_count(attr.size);
                let new_chunks = chunk_count(new_size);
                for idx in new_chunks..old_chunks {
                    let idx_u32 = u32::try_from(idx)
                        .map_err(|_| OceanError::InvalidArg("file too large".to_string()))?;
                    self.prune_truncated_chunk_index(
                        &mut tx,
                        ino,
                        idx_u32,
                        new_seq,
                        max_pinned_seq,
                    )?;
                }
                if new_size > 0 && new_size % CHUNK_SIZE as u64 != 0 {
                    let idx_u64 = new_chunks - 1;
                    let idx = u32::try_from(idx_u64)
                        .map_err(|_| OceanError::InvalidArg("file too large".to_string()))?;
                    let keep_len = (new_size % CHUNK_SIZE as u64) as usize;
                    let latest_own = self.latest_own_chunk_map_row(&mut tx, ino, idx)?;
                    let reusable_id = match latest_own {
                        Some((seq, chunk_id)) if seq > max_pinned_seq && chunk_id != 0 => {
                            Some(chunk_id)
                        }
                        _ => None,
                    };
                    let existing_id = match reusable_id {
                        Some(chunk_id) => Some(chunk_id),
                        None => self.resolve_chunk_id_q(&mut tx, ino, idx)?,
                    };
                    let existing = match existing_id {
                        Some(chunk_id) => fetch_chunk_data(&mut tx, chunk_id)?,
                        None => None,
                    };
                    let mut data = existing.unwrap_or_default();
                    if data.len() > keep_len {
                        data.truncate(keep_len);
                    }
                    let next = self.write_chunk_version(
                        &mut tx,
                        ino,
                        idx,
                        new_seq,
                        max_pinned_seq,
                        reusable_id,
                        &data,
                    )?;
                    if let Some(next) = next {
                        new_chunk_seq = Some(next);
                    }
                }
            }
            attr.size = new_size;
            if mtime_ns.is_none() {
                attr.mtime_ns = now;
            }
            changed = true;
        }

        if changed {
            attr.ctime_ns = now;
            self.insert_inode_row(&mut tx, ino, new_seq, false, &attr, max_pinned_seq)?;
        }
        tx.commit()?;
        if let Some(next) = new_chunk_seq {
            self.next_chunk_seq.store(next, Ordering::Relaxed);
        }
        Ok(attr)
    }

    pub fn read_range(&self, ino: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        let mut conn = self.pool.get_conn()?;
        let attr = self
            .resolve_inode_q(&mut conn, ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))?;
        let ftype = attr.mode & S_IFMT;
        if ftype == S_IFDIR {
            return Err(OceanError::IsDir(format!("inode {}", ino)));
        }
        if ftype == S_IFLNK {
            let target = attr.symlink_target.unwrap_or_default();
            if size == 0 || offset >= target.len() as u64 {
                return Ok(Vec::new());
            }
            let end = offset.saturating_add(size as u64).min(target.len() as u64);
            return Ok(target[offset as usize..end as usize].to_vec());
        }
        if ftype != S_IFREG && ftype != 0 {
            return Ok(Vec::new());
        }
        if size == 0 || offset >= attr.size {
            return Ok(Vec::new());
        }
        let end = offset.saturating_add(size as u64).min(attr.size);
        let len = (end - offset) as usize;
        let first_chunk = offset / CHUNK_SIZE as u64;
        let last_chunk = (end - 1) / CHUNK_SIZE as u64;
        let first_idx = u32::try_from(first_chunk)
            .map_err(|_| OceanError::InvalidArg("offset too large".to_string()))?;
        let last_idx = u32::try_from(last_chunk)
            .map_err(|_| OceanError::InvalidArg("offset too large".to_string()))?;

        let mut resolved: HashMap<u32, Option<u64>> = HashMap::new();
        let mut remaining: Vec<u32> = (first_idx..=last_idx).collect();
        for &(branch_id, cap) in self.layers.iter() {
            if remaining.is_empty() {
                break;
            }
            let found = chunk_map_layer_range(&mut conn, branch_id, ino, first_idx, last_idx, cap)?;
            for (idx, chunk_id) in found {
                if !resolved.contains_key(&idx) {
                    resolved.insert(idx, if chunk_id == 0 { None } else { Some(chunk_id) });
                }
            }
            remaining.retain(|idx| !resolved.contains_key(idx));
        }
        let mut chunk_ids: Vec<u64> = resolved.values().filter_map(|value| *value).collect();
        chunk_ids.sort_unstable();
        chunk_ids.dedup();
        let data_map = fetch_chunks_data(&mut conn, &chunk_ids)?;
        let mut chunks: Vec<(u64, &[u8])> = Vec::new();
        for idx in first_idx..=last_idx {
            if let Some(Some(chunk_id)) = resolved.get(&idx) {
                if let Some(data) = data_map.get(chunk_id) {
                    chunks.push((idx as u64, data.as_slice()));
                }
            }
        }
        Ok(assemble_read(offset, len, &chunks))
    }

    pub fn write_at(&self, ino: u64, offset: u64, data: &[u8]) -> Result<usize> {
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| OceanError::InvalidArg("write offset overflow".to_string()))?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let (mut tx, new_seq, _, max_pinned_seq) = self.begin_mutation(&mut conn)?;
        let mut attr = self
            .resolve_inode_q(&mut tx, ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))?;
        let ftype = attr.mode & S_IFMT;
        if ftype == S_IFDIR {
            return Err(OceanError::IsDir(format!("inode {}", ino)));
        }
        if ftype == S_IFLNK {
            return Err(OceanError::InvalidArg(format!(
                "cannot write to symlink inode {}",
                ino
            )));
        }
        if data.is_empty() {
            tx.commit()?;
            return Ok(0);
        }

        let mut next_chunk_seq = self.next_chunk_seq_in_tx(&mut tx)?;
        let mut pos = offset;
        let mut remaining = data;
        while !remaining.is_empty() {
            let chunk_idx_u64 = pos / CHUNK_SIZE as u64;
            let chunk_idx = u32::try_from(chunk_idx_u64)
                .map_err(|_| OceanError::InvalidArg("file too large".to_string()))?;
            let within = (pos % CHUNK_SIZE as u64) as usize;
            let take = remaining.len().min(CHUNK_SIZE - within);
            let piece = &remaining[..take];
            let latest_own = self.latest_own_chunk_map_row(&mut tx, ino, chunk_idx)?;
            let reusable_id = match latest_own {
                Some((seq, chunk_id)) if seq > max_pinned_seq && chunk_id != 0 => Some(chunk_id),
                _ => None,
            };
            let buf = if within == 0 && take == CHUNK_SIZE {
                piece.to_vec()
            } else {
                let existing_id = match reusable_id {
                    Some(chunk_id) => Some(chunk_id),
                    None => self.resolve_chunk_id_q(&mut tx, ino, chunk_idx)?,
                };
                let existing = match existing_id {
                    Some(chunk_id) => fetch_chunk_data(&mut tx, chunk_id)?,
                    None => None,
                };
                merge_chunk(existing, within, piece)
            };
            if let Some(next) = self.write_chunk_version(
                &mut tx,
                ino,
                chunk_idx,
                new_seq,
                max_pinned_seq,
                reusable_id,
                &buf,
            )? {
                next_chunk_seq = next;
            }
            pos += take as u64;
            remaining = &remaining[take..];
        }
        let new_size = attr.size.max(end);
        attr.size = new_size;
        attr.mtime_ns = now;
        attr.ctime_ns = now;
        self.insert_inode_row(&mut tx, ino, new_seq, false, &attr, max_pinned_seq)?;
        tx.commit()?;
        self.next_chunk_seq.store(next_chunk_seq, Ordering::Relaxed);
        Ok(data.len())
    }

    pub fn statfs_counts(&self) -> Result<(u64, u64)> {
        let mut conn = self.pool.get_conn()?;
        let mut resolved: HashMap<u64, Option<u64>> = HashMap::new();
        for &(branch_id, cap) in self.layers.iter() {
            let sql = "SELECT i.`ino`, i.`deleted`, i.`size` FROM `ofs_inodes` i \
                       INNER JOIN ( \
                           SELECT `ino`, MAX(`seq`) AS `max_seq` FROM `ofs_inodes` \
                           WHERE `branch_id` = ? AND `seq` <= ? \
                           GROUP BY `ino` \
                       ) m ON i.`ino` = m.`ino` AND i.`seq` = m.`max_seq` \
                       WHERE i.`branch_id` = ?";
            for row in conn.exec_iter(sql, (branch_id, cap, branch_id))? {
                let row = row?;
                let (ino, deleted, size): (u64, i8, u64) = decode_row(row, "ofs_inodes statfs")?;
                resolved
                    .entry(ino)
                    .or_insert(if deleted != 0 { None } else { Some(size) });
            }
        }
        let mut total_files = 0u64;
        let mut total_bytes = 0u64;
        for value in resolved.values() {
            if let Some(size) = value {
                total_files = total_files.saturating_add(1);
                total_bytes = total_bytes.saturating_add(*size);
            }
        }
        Ok((total_files, total_bytes))
    }
}

fn put_pending(
    pending: &mut HashMap<u64, (InodeAttr, bool)>,
    ino: u64,
    attr: InodeAttr,
    deleted: bool,
) {
    if let Some(existing) = pending.get_mut(&ino) {
        if deleted {
            existing.1 = true;
        }
    } else {
        pending.insert(ino, (attr, deleted));
    }
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

fn validate_name(name: &[u8]) -> Result<()> {
    if name.is_empty() {
        return Err(OceanError::InvalidArg("name must not be empty".to_string()));
    }
    if name.len() > MAX_NAME_LEN {
        return Err(OceanError::InvalidArg(format!(
            "name too long ({} bytes)",
            name.len()
        )));
    }
    if name.iter().any(|&byte| byte == b'/' || byte == 0) {
        return Err(OceanError::InvalidArg(
            "name must not contain '/' or NUL".to_string(),
        ));
    }
    if name == b"." || name == b".." {
        return Err(OceanError::InvalidArg(
            "name must not be '.' or '..'".to_string(),
        ));
    }
    Ok(())
}

fn normalize_create_mode(mode: u32) -> u32 {
    if mode & S_IFMT != 0 {
        mode
    } else {
        S_IFREG | (mode & 0o7777)
    }
}

fn normalize_mkdir_mode(mode: u32) -> u32 {
    S_IFDIR | (mode & 0o7777)
}

fn chunk_count(size: u64) -> u64 {
    if size == 0 {
        0
    } else {
        size.div_ceil(CHUNK_SIZE as u64)
    }
}

fn assemble_read(offset: u64, len: usize, chunks: &[(u64, &[u8])]) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    if len == 0 {
        return buf;
    }
    let end = offset.saturating_add(len as u64);
    for &(idx, data) in chunks {
        let chunk_start = idx.saturating_mul(CHUNK_SIZE as u64);
        let chunk_end = chunk_start.saturating_add(data.len() as u64);
        let copy_start = chunk_start.max(offset);
        let copy_end = chunk_end.min(end);
        if copy_end > copy_start {
            let src_off = (copy_start - chunk_start) as usize;
            let dst_off = (copy_start - offset) as usize;
            let n = (copy_end - copy_start) as usize;
            buf[dst_off..dst_off + n].copy_from_slice(&data[src_off..src_off + n]);
        }
    }
    buf
}

fn merge_chunk(existing: Option<Vec<u8>>, within: usize, data: &[u8]) -> Vec<u8> {
    let needed = within + data.len();
    let mut buf = existing.unwrap_or_default();
    if buf.len() < needed {
        buf.resize(needed, 0);
    }
    if buf.len() > CHUNK_SIZE {
        buf.truncate(CHUNK_SIZE);
    }
    buf[within..within + data.len()].copy_from_slice(data);
    buf
}

// ---------------------------------------------------------------------------
// Import plan and batch builders
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct PendingInode {
    ino: u64,
    mode: u32,
    nlink: u32,
    uid: u32,
    gid: u32,
    size: u64,
    atime_ns: i64,
    mtime_ns: i64,
    ctime_ns: i64,
    symlink_target: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
struct PendingDentry {
    parent: u64,
    name: Vec<u8>,
    ino: u64,
}

#[derive(Debug, Clone)]
struct PendingEntry {
    inode: PendingInode,
    dentry: PendingDentry,
}

#[derive(Debug, Clone)]
struct PendingFile {
    ino: u64,
    path: PathBuf,
    expected_size: u64,
}

#[derive(Debug)]
struct ImportPlan {
    root: PendingInode,
    entries: Vec<PendingEntry>,
    files: Vec<PendingFile>,
    stats: ImportStats,
}

fn metadata_times(meta: &fs::Metadata) -> (i64, i64, i64) {
    let atime = meta
        .atime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.atime_nsec());
    let mtime = meta
        .mtime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.mtime_nsec());
    let ctime = meta
        .ctime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.ctime_nsec());
    (atime, mtime, ctime)
}

fn build_import_plan(src_dir: &Path, mut alloc_ino: impl FnMut() -> u64) -> Result<ImportPlan> {
    let root_path = match fs::canonicalize(src_dir) {
        Ok(path) => path,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(OceanError::NotFound(format!(
                "source directory '{}'",
                src_dir.display()
            )));
        }
        Err(err) => return Err(OceanError::Io(err)),
    };
    let root_meta = fs::symlink_metadata(&root_path)?;
    if !root_meta.is_dir() {
        return Err(OceanError::NotDir(format!(
            "source path '{}'",
            src_dir.display()
        )));
    }

    let mut child_dir_counts: HashMap<u64, u32> = HashMap::new();
    let mut path_to_ino: HashMap<PathBuf, u64> = HashMap::new();
    path_to_ino.insert(root_path.clone(), ROOT_INO);
    let mut entries: Vec<PendingEntry> = Vec::new();
    let mut files: Vec<PendingFile> = Vec::new();
    let mut stats = ImportStats {
        files: 0,
        dirs: 1,
        symlinks: 0,
        total_bytes: 0,
        elapsed_ms: 0,
    };

    for entry_res in WalkDir::new(&root_path).follow_links(false) {
        let entry = match entry_res {
            Ok(entry) => entry,
            Err(err) => {
                let message = err.to_string();
                return Err(match err.into_io_error() {
                    Some(io_err) => OceanError::Io(io_err),
                    None => OceanError::Db(format!("directory walk error: {message}")),
                });
            }
        };
        if entry.depth() == 0 {
            continue;
        }
        let path = entry.path();
        let parent_path = path
            .parent()
            .ok_or_else(|| OceanError::Db(format!("entry without parent: {}", path.display())))?;
        let parent_ino = *path_to_ino.get(parent_path).ok_or_else(|| {
            OceanError::Db(format!(
                "parent directory '{}' was not visited before '{}'",
                parent_path.display(),
                path.display()
            ))
        })?;
        let name = entry.file_name().as_bytes().to_vec();
        if name.is_empty() || name.len() > MAX_NAME_LEN {
            return Err(OceanError::InvalidArg(format!(
                "invalid or too-long entry name under '{}'",
                parent_path.display()
            )));
        }
        if name.contains(&b'/') || name.contains(&0) {
            return Err(OceanError::InvalidArg(format!(
                "invalid entry name under '{}'",
                parent_path.display()
            )));
        }

        let meta = fs::symlink_metadata(path)?;
        let (atime_ns, mtime_ns, ctime_ns) = metadata_times(&meta);
        let uid = meta.uid();
        let gid = meta.gid();
        let ino = alloc_ino();
        let file_type = meta.file_type();

        if file_type.is_dir() {
            path_to_ino.insert(path.to_path_buf(), ino);
            *child_dir_counts.entry(parent_ino).or_insert(0) += 1;
            stats.dirs += 1;
            let mode = S_IFDIR | (meta.mode() & 0o7777);
            entries.push(PendingEntry {
                inode: PendingInode {
                    ino,
                    mode,
                    nlink: 2,
                    uid,
                    gid,
                    size: 0,
                    atime_ns,
                    mtime_ns,
                    ctime_ns,
                    symlink_target: None,
                },
                dentry: PendingDentry {
                    parent: parent_ino,
                    name,
                    ino,
                },
            });
        } else if file_type.is_symlink() {
            let target = fs::read_link(path)?;
            let target_bytes = target.as_os_str().as_bytes().to_vec();
            if target_bytes.is_empty()
                || target_bytes.len() > MAX_SYMLINK_LEN
                || target_bytes.contains(&0)
            {
                return Err(OceanError::InvalidArg(format!(
                    "invalid symlink target for '{}'",
                    path.display()
                )));
            }
            stats.symlinks += 1;
            let mode = S_IFLNK | (meta.mode() & 0o7777);
            let size = target_bytes.len() as u64;
            entries.push(PendingEntry {
                inode: PendingInode {
                    ino,
                    mode,
                    nlink: 1,
                    uid,
                    gid,
                    size,
                    atime_ns,
                    mtime_ns,
                    ctime_ns,
                    symlink_target: Some(target_bytes),
                },
                dentry: PendingDentry {
                    parent: parent_ino,
                    name,
                    ino,
                },
            });
        } else if file_type.is_file() {
            let size = meta.size();
            stats.files += 1;
            stats.total_bytes = stats.total_bytes.saturating_add(size);
            let mode = S_IFREG | (meta.mode() & 0o7777);
            entries.push(PendingEntry {
                inode: PendingInode {
                    ino,
                    mode,
                    nlink: 1,
                    uid,
                    gid,
                    size,
                    atime_ns,
                    mtime_ns,
                    ctime_ns,
                    symlink_target: None,
                },
                dentry: PendingDentry {
                    parent: parent_ino,
                    name,
                    ino,
                },
            });
            files.push(PendingFile {
                ino,
                path: path.to_path_buf(),
                expected_size: size,
            });
        } else {
            entries.push(PendingEntry {
                inode: PendingInode {
                    ino,
                    mode: meta.mode(),
                    nlink: 1,
                    uid,
                    gid,
                    size: 0,
                    atime_ns,
                    mtime_ns,
                    ctime_ns,
                    symlink_target: None,
                },
                dentry: PendingDentry {
                    parent: parent_ino,
                    name,
                    ino,
                },
            });
        }
    }

    for entry in &mut entries {
        if entry.inode.mode & S_IFMT == S_IFDIR {
            entry.inode.nlink = 2 + child_dir_counts.get(&entry.inode.ino).copied().unwrap_or(0);
        }
    }
    let (root_atime, root_mtime, root_ctime) = metadata_times(&root_meta);
    let root = PendingInode {
        ino: ROOT_INO,
        mode: S_IFDIR | (root_meta.mode() & 0o7777),
        nlink: 2 + child_dir_counts.get(&ROOT_INO).copied().unwrap_or(0),
        uid: root_meta.uid(),
        gid: root_meta.gid(),
        size: 0,
        atime_ns: root_atime,
        mtime_ns: root_mtime,
        ctime_ns: root_ctime,
        symlink_target: None,
    };
    Ok(ImportPlan {
        root,
        entries,
        files,
        stats,
    })
}

fn build_cow_inode_insert(branch_id: u64, entries: &[PendingEntry]) -> (String, Vec<Value>) {
    let mut sql = String::with_capacity(entries.len() * 26 + 200);
    sql.push_str(
        "INSERT INTO `ofs_inodes` (`branch_id`, `ino`, `seq`, `deleted`, `mode`, `nlink`, \
         `uid`, `gid`, `size`, `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`) VALUES ",
    );
    let mut params = Vec::with_capacity(entries.len() * 13);
    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?,?,?,?,?,?,?,?,?,?,?)");
        let inode = &entry.inode;
        params.push(Value::from(branch_id));
        params.push(Value::from(inode.ino));
        params.push(Value::from(1u64));
        params.push(Value::from(0u8));
        params.push(Value::from(inode.mode));
        params.push(Value::from(inode.nlink));
        params.push(Value::from(inode.uid));
        params.push(Value::from(inode.gid));
        params.push(Value::from(inode.size));
        params.push(Value::from(inode.atime_ns));
        params.push(Value::from(inode.mtime_ns));
        params.push(Value::from(inode.ctime_ns));
        params.push(Value::from(inode.symlink_target.as_deref()));
    }
    (sql, params)
}

fn build_cow_dentry_insert(branch_id: u64, entries: &[PendingEntry]) -> (String, Vec<Value>) {
    let mut sql = String::with_capacity(entries.len() * 10 + 120);
    sql.push_str(
        "INSERT INTO `ofs_dentries` (`branch_id`, `parent`, `name`, `seq`, `child_ino`) VALUES ",
    );
    let mut params = Vec::with_capacity(entries.len() * 5);
    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?,?,?)");
        params.push(Value::from(branch_id));
        params.push(Value::from(entry.dentry.parent));
        params.push(Value::from(entry.dentry.name.as_slice()));
        params.push(Value::from(1u64));
        params.push(Value::from(entry.dentry.ino));
    }
    (sql, params)
}

fn insert_cow_entries_batch(
    conn: &mut PooledConn,
    branch_id: u64,
    entries: &[PendingEntry],
) -> Result<()> {
    let (sql, params) = build_cow_inode_insert(branch_id, entries);
    conn.exec_drop(sql.as_str(), params)?;
    let (sql, params) = build_cow_dentry_insert(branch_id, entries);
    conn.exec_drop(sql.as_str(), params)?;
    Ok(())
}

fn cow_chunk_insert_params(branch_id: u64, rows: Vec<(u64, Vec<u8>)>) -> (String, Vec<Value>) {
    let mut sql = String::with_capacity(rows.len() * 16 + 120);
    sql.push_str("INSERT INTO `ofs_chunks` (`chunk_id`, `owner_branch_id`, `data`) VALUES ");
    let mut params = Vec::with_capacity(rows.len() * 3);
    for (index, (chunk_id, data)) in rows.into_iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?)");
        params.push(Value::from(chunk_id));
        params.push(Value::from(branch_id));
        params.push(Value::from(data));
    }
    (sql, params)
}

fn cow_chunk_map_insert_params(branch_id: u64, rows: Vec<(u64, u32, u64)>) -> (String, Vec<Value>) {
    let mut sql = String::with_capacity(rows.len() * 14 + 140);
    sql.push_str(
        "INSERT INTO `ofs_chunk_map` (`branch_id`, `ino`, `chunk_idx`, `seq`, `chunk_id`) VALUES ",
    );
    let mut params = Vec::with_capacity(rows.len() * 5);
    for (index, (ino, chunk_idx, chunk_id)) in rows.into_iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?,?,?)");
        params.push(Value::from(branch_id));
        params.push(Value::from(ino));
        params.push(Value::from(chunk_idx));
        params.push(Value::from(1u64));
        params.push(Value::from(chunk_id));
    }
    (sql, params)
}

fn flush_cow_chunk_batch(
    conn: &mut PooledConn,
    branch_id: u64,
    chunk_batch: &mut Vec<(u64, Vec<u8>)>,
    map_batch: &mut Vec<(u64, u32, u64)>,
    batch_bytes: &mut usize,
) -> Result<()> {
    if chunk_batch.is_empty() {
        *batch_bytes = 0;
        return Ok(());
    }
    debug_assert!(*batch_bytes <= CHUNK_BATCH_MAX_BYTES);
    debug_assert!(
        *batch_bytes + chunk_batch.len() * PER_ROW_WIRE_OVERHEAD <= MAX_PACKET_BYTES,
        "bulk INSERT would exceed the 4 MiB packet bound"
    );
    let chunks = std::mem::take(chunk_batch);
    let maps = std::mem::take(map_batch);
    *batch_bytes = 0;
    let (sql, params) = cow_chunk_insert_params(branch_id, chunks);
    conn.exec_drop(sql.as_str(), params)?;
    let (sql, params) = cow_chunk_map_insert_params(branch_id, maps);
    conn.exec_drop(sql.as_str(), params)?;
    Ok(())
}

fn read_full(file: &mut fs::File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0usize;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

#[allow(clippy::too_many_arguments)]
fn import_one_file_cow(
    conn: &mut PooledConn,
    branch_id: u64,
    next_chunk_seq: &AtomicU64,
    job: &PendingFile,
    chunk_batch: &mut Vec<(u64, Vec<u8>)>,
    map_batch: &mut Vec<(u64, u32, u64)>,
    batch_bytes: &mut usize,
    buf: &mut [u8],
) -> Result<()> {
    let mut file = fs::File::open(&job.path)?;
    let mut chunk_idx: u32 = 0;
    let mut total: u64 = 0;
    loop {
        let n = read_full(&mut file, buf)?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if !chunk_batch.is_empty()
            && (chunk_batch.len() >= CHUNK_BATCH_MAX_ROWS
                || *batch_bytes + n > CHUNK_BATCH_MAX_BYTES)
        {
            flush_cow_chunk_batch(conn, branch_id, chunk_batch, map_batch, batch_bytes)?;
        }
        let local_seq = next_chunk_seq.fetch_add(1, Ordering::Relaxed);
        let chunk_id = make_chunk_id(branch_id, local_seq)?;
        chunk_batch.push((chunk_id, buf[..n].to_vec()));
        map_batch.push((job.ino, chunk_idx, chunk_id));
        *batch_bytes += n;
        chunk_idx = chunk_idx
            .checked_add(1)
            .ok_or_else(|| OceanError::InvalidArg("file has too many chunks".to_string()))?;
    }
    if total != job.expected_size {
        conn.exec_drop(
            "UPDATE `ofs_inodes` SET `size` = ? \
             WHERE `branch_id` = ? AND `ino` = ? AND `seq` = 1",
            (total, branch_id, job.ino),
        )?;
    }
    Ok(())
}

fn join_workers(handles: Vec<std::thread::ScopedJoinHandle<'_, Result<()>>>) -> Result<()> {
    let mut first_err: Option<OceanError> = None;
    for handle in handles {
        match handle.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(_) => {
                if first_err.is_none() {
                    first_err = Some(OceanError::Db("import worker panicked".to_string()));
                }
            }
        }
    }
    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;
    use std::sync::atomic::AtomicU64 as TestAtomicU64;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            static COUNTER: TestAtomicU64 = TestAtomicU64::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "oceanfs-cow-unit-{}-{}-{}",
                tag,
                std::process::id(),
                id
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn pending_entry(
        ino: u64,
        parent: u64,
        name: &[u8],
        mode: u32,
        target: Option<&[u8]>,
    ) -> PendingEntry {
        PendingEntry {
            inode: PendingInode {
                ino,
                mode,
                nlink: 1,
                uid: 1000,
                gid: 1000,
                size: target.map(|t| t.len() as u64).unwrap_or(0),
                atime_ns: 11,
                mtime_ns: 22,
                ctime_ns: 33,
                symlink_target: target.map(|t| t.to_vec()),
            },
            dentry: PendingDentry {
                parent,
                name: name.to_vec(),
                ino,
            },
        }
    }

    #[test]
    fn chunk_and_inode_ids_never_collide_across_branches() {
        assert_eq!(make_chunk_id(1, 1).unwrap(), (1u64 << 32) | 1);
        assert_eq!(make_chunk_id(2, 1).unwrap(), (2u64 << 32) | 1);
        assert_ne!(make_chunk_id(1, 2).unwrap(), make_chunk_id(2, 1).unwrap());
        assert_eq!(make_ino(3, 7).unwrap(), (3u64 << 32) | 7);
        assert_ne!(make_ino(1, 1).unwrap(), make_ino(2, 1).unwrap());
        assert_ne!(make_ino(1, 1).unwrap(), ROOT_INO);
        assert!(make_chunk_id(u32::MAX as u64 + 1, 1).is_err());
        assert!(make_chunk_id(1, u32::MAX as u64 + 1).is_err());
        assert!(make_ino(u32::MAX as u64 + 1, 1).is_err());
        assert!(make_ino(1, u32::MAX as u64 + 1).is_err());
    }

    #[test]
    fn chunk_count_boundaries() {
        assert_eq!(chunk_count(0), 0);
        assert_eq!(chunk_count(1), 1);
        assert_eq!(chunk_count(CHUNK_SIZE as u64 - 1), 1);
        assert_eq!(chunk_count(CHUNK_SIZE as u64), 1);
        assert_eq!(chunk_count(CHUNK_SIZE as u64 + 1), 2);
        assert_eq!(chunk_count(2 * CHUNK_SIZE as u64 + 123), 3);
    }

    #[test]
    fn name_validation_rejects_bad_names() {
        assert!(validate_name(b"file.txt").is_ok());
        assert!(validate_name(b"..hidden").is_ok());
        assert!(validate_name(b"").is_err());
        assert!(validate_name(b".").is_err());
        assert!(validate_name(b"..").is_err());
        assert!(validate_name(b"a/b").is_err());
        assert!(validate_name(b"a\0b").is_err());
        assert!(validate_name(&[b'x'; 256]).is_err());
        assert!(validate_name(&[b'x'; 255]).is_ok());
    }

    #[test]
    fn mode_normalization() {
        assert_eq!(normalize_create_mode(0o644), S_IFREG | 0o644);
        assert_eq!(normalize_create_mode(S_IFREG | 0o600), S_IFREG | 0o600);
        assert_eq!(
            normalize_create_mode(libc::S_IFIFO as u32 | 0o644),
            libc::S_IFIFO as u32 | 0o644
        );
        assert_eq!(normalize_mkdir_mode(0o755), S_IFDIR | 0o755);
        assert_eq!(normalize_mkdir_mode(S_IFDIR | 0o700), S_IFDIR | 0o700);
    }

    #[test]
    fn assemble_read_handles_offsets_chunks_and_holes() {
        let chunk0 = vec![1u8; CHUNK_SIZE];
        let chunk2 = vec![3u8; 10];
        let chunks: Vec<(u64, &[u8])> = vec![(0, &chunk0), (2, &chunk2)];
        let out = assemble_read(CHUNK_SIZE as u64 - 4, 16, &chunks);
        assert_eq!(&out[..4], &[1, 1, 1, 1]);
        assert_eq!(&out[4..], &[0u8; 12]);

        let offset = 2 * CHUNK_SIZE as u64 - 8;
        let out = assemble_read(offset, 16, &chunks);
        assert_eq!(&out[..8], &[0u8; 8]);
        assert_eq!(&out[8..], &[3u8; 8]);

        let out = assemble_read(2 * CHUNK_SIZE as u64 + 5, 10, &chunks);
        assert_eq!(out.len(), 10);
        assert_eq!(&out[..5], &[3u8; 5]);
        assert_eq!(&out[5..], &[0u8; 5]);
    }

    #[test]
    fn merge_chunk_preserves_prefix_and_tail() {
        let merged = merge_chunk(Some(vec![1u8; CHUNK_SIZE]), 100, &[9u8; 4]);
        assert_eq!(merged.len(), CHUNK_SIZE);
        assert_eq!(&merged[..100], &[1u8; 100]);
        assert_eq!(&merged[100..104], &[9u8; 4]);
        assert_eq!(&merged[104..], &[1u8; CHUNK_SIZE - 104]);

        let merged = merge_chunk(None, 4, &[7u8; 2]);
        assert_eq!(merged, vec![0, 0, 0, 0, 7, 7]);

        let merged = merge_chunk(Some(vec![5, 6]), 1, &[8, 10]);
        assert_eq!(merged, vec![5, 8, 10]);
    }

    #[test]
    fn import_plan_walks_trees_without_following_symlinks() {
        let tmp = TempDir::new("plan");
        let root = tmp.path.join("input");
        fs::create_dir_all(root.join("dir1/sub")).unwrap();
        fs::write(root.join("hello.txt"), b"hello").unwrap();
        fs::write(root.join("empty.bin"), b"").unwrap();
        let binary = (0..=255u8).cycle().take(4096).collect::<Vec<u8>>();
        fs::write(root.join("dir1/binary.bin"), &binary).unwrap();
        symlink("hello.txt", root.join("link-to-hello")).unwrap();
        symlink("dir1", root.join("link-to-dir")).unwrap();

        let counter = AtomicU64::new(ROOT_INO + 1);
        let plan = build_import_plan(&root, || counter.fetch_add(1, Ordering::Relaxed)).unwrap();

        assert_eq!(plan.stats.files, 3);
        assert_eq!(plan.stats.dirs, 3);
        assert_eq!(plan.stats.symlinks, 2);
        assert_eq!(plan.stats.total_bytes, 5 + 0 + binary.len() as u64);
        assert_eq!(plan.files.len(), 3);
        assert_eq!(plan.entries.len(), 3 + 2 + 2);
        assert_eq!(plan.root.ino, ROOT_INO);
        assert_eq!(plan.root.mode & S_IFMT, S_IFDIR);
        assert_eq!(plan.root.nlink, 3);

        let find = |name: &[u8]| -> &PendingEntry {
            plan.entries
                .iter()
                .find(|entry| entry.dentry.name == name)
                .unwrap_or_else(|| panic!("missing entry {}", String::from_utf8_lossy(name)))
        };
        let dir1 = find(b"dir1");
        assert_eq!(dir1.inode.mode & S_IFMT, S_IFDIR);
        assert_eq!(dir1.inode.nlink, 3);
        assert_eq!(dir1.dentry.parent, ROOT_INO);
        let sub = find(b"sub");
        assert_eq!(sub.dentry.parent, dir1.inode.ino);
        let hello = find(b"hello.txt");
        assert_eq!(hello.inode.mode & S_IFMT, S_IFREG);
        assert_eq!(hello.inode.size, 5);
        let link = find(b"link-to-hello");
        assert_eq!(link.inode.mode & S_IFMT, S_IFLNK);
        assert_eq!(
            link.inode.symlink_target.as_deref(),
            Some(&b"hello.txt"[..])
        );
        assert_eq!(
            plan.entries
                .iter()
                .filter(|e| e.dentry.name == b"sub")
                .count(),
            1
        );
        let mut inos: Vec<u64> = plan.entries.iter().map(|e| e.inode.ino).collect();
        inos.sort_unstable();
        inos.dedup();
        assert_eq!(inos.len(), plan.entries.len());
        assert!(inos.iter().all(|&ino| ino >= 2));
    }

    #[test]
    fn import_plan_rejects_missing_or_non_directory_source() {
        let tmp = TempDir::new("bad");
        let missing = tmp.path.join("does-not-exist");
        assert!(matches!(
            build_import_plan(&missing, || 2),
            Err(OceanError::NotFound(_))
        ));
        let file = tmp.path.join("file");
        fs::write(&file, b"x").unwrap();
        assert!(matches!(
            build_import_plan(&file, || 2),
            Err(OceanError::NotDir(_))
        ));
    }

    #[test]
    fn metadata_batch_builders_match_placeholders() {
        let entries = vec![
            pending_entry(2, ROOT_INO, b"alpha", S_IFREG | 0o644, None),
            pending_entry(3, ROOT_INO, b"link", S_IFLNK | 0o777, Some(b"target")),
        ];
        let (inode_sql, inode_params) = build_cow_inode_insert(7, &entries);
        assert!(inode_sql.starts_with("INSERT INTO `ofs_inodes`"));
        assert_eq!(inode_sql.matches('?').count(), entries.len() * 13);
        assert_eq!(inode_params.len(), entries.len() * 13);
        assert_eq!(inode_params[0], Value::from(7u64));
        assert_eq!(inode_params[1], Value::from(2u64));
        assert_eq!(inode_params[3], Value::from(0u8));
        assert_eq!(inode_params[12], Value::NULL);
        assert_eq!(inode_params[25], Value::from(&b"target"[..]));

        let (dentry_sql, dentry_params) = build_cow_dentry_insert(7, &entries);
        assert!(dentry_sql.starts_with("INSERT INTO `ofs_dentries`"));
        assert_eq!(dentry_sql.matches('?').count(), entries.len() * 5);
        assert_eq!(dentry_params.len(), entries.len() * 5);
        assert_eq!(dentry_params[1], Value::from(ROOT_INO));
        assert_eq!(dentry_params[2], Value::from(&b"alpha"[..]));
        assert_eq!(dentry_params[4], Value::from(2u64));
    }

    #[test]
    fn chunk_batch_builders_preserve_binary_data_and_bounds() {
        let (sql, params) = cow_chunk_insert_params(3, vec![(9u64, vec![0u8, 1, 2, 255])]);
        assert!(sql.starts_with("INSERT INTO `ofs_chunks`"));
        assert_eq!(sql.matches('?').count(), 3);
        assert_eq!(params[0], Value::from(9u64));
        assert_eq!(params[1], Value::from(3u64));
        assert_eq!(params[2], Value::from(&[0u8, 1, 2, 255][..]));

        let (sql, params) = cow_chunk_map_insert_params(3, vec![(5u64, 1u32, 9u64)]);
        assert!(sql.starts_with("INSERT INTO `ofs_chunk_map`"));
        assert_eq!(sql.matches('?').count(), 5);
        assert_eq!(params[0], Value::from(3u64));
        assert_eq!(params[1], Value::from(5u64));
        assert_eq!(params[2], Value::from(1u32));
        assert_eq!(params[3], Value::from(1u64));
        assert_eq!(params[4], Value::from(9u64));

        assert!(CHUNK_BATCH_MAX_BYTES <= MAX_PACKET_BYTES);
        assert!(
            CHUNK_BATCH_MAX_BYTES + CHUNK_BATCH_MAX_ROWS * PER_ROW_WIRE_OVERHEAD
                <= MAX_PACKET_BYTES
        );
        assert!(CHUNK_SIZE <= CHUNK_BATCH_MAX_BYTES);
    }

    #[test]
    fn read_full_handles_short_reads_and_eof() {
        let tmp = TempDir::new("read");
        let path = tmp.path.join("data.bin");
        let content: Vec<u8> = (0..10_000u32).map(|v| (v % 251) as u8).collect();
        fs::write(&path, &content).unwrap();
        let mut file = fs::File::open(&path).unwrap();
        let mut buf = vec![0u8; 4096];
        assert_eq!(read_full(&mut file, &mut buf).unwrap(), 4096);
        assert_eq!(&buf[..], &content[..4096]);
        assert_eq!(read_full(&mut file, &mut buf).unwrap(), 4096);
        assert_eq!(&buf[..], &content[4096..8192]);
        assert_eq!(read_full(&mut file, &mut buf).unwrap(), 10_000 - 8192);
        assert_eq!(&buf[..1808], &content[8192..]);
        assert_eq!(read_full(&mut file, &mut buf).unwrap(), 0);
    }
}
