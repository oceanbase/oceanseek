//! Per-branch filesystem storage backed by OceanBase/MySQL tables:
//! `inodes`, `dentries` and tiered-LOB `file_chunks`.

use std::collections::HashMap;
use std::fs;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use mysql::prelude::*;
use mysql::{Pool, PooledConn, Value};
use walkdir::WalkDir;

use crate::config::{OceanConfig, CHUNK_SIZE};
use crate::db::{
    decode_opt, decode_row, is_duplicate_key_error, is_missing_table_error, make_opts,
    mysql_error_code, now_ns, quote_ident,
};
use crate::error::{OceanError, Result};

/// Inode number of the filesystem root directory.
pub const ROOT_INO: u64 = 1;

const S_IFMT: u32 = libc::S_IFMT as u32;
const S_IFDIR: u32 = libc::S_IFDIR as u32;
const S_IFREG: u32 = libc::S_IFREG as u32;
const S_IFLNK: u32 = libc::S_IFLNK as u32;
const MAX_NAME_LEN: usize = 255;
const MAX_SYMLINK_LEN: usize = 4096;

/// Number of entries processed in one metadata batch by import workers.
const METADATA_BATCH_ROWS: usize = 128;
/// Maximum chunk rows (in addition to the byte cap) in one bulk INSERT.
const CHUNK_BATCH_MAX_ROWS: usize = 256;
/// Keep each bulk INSERT comfortably below a 4 MiB wire packet.
const CHUNK_BATCH_MAX_BYTES: usize = 3 * 1024 * 1024;
const MAX_PACKET_BYTES: usize = 4 * 1024 * 1024;
const PER_ROW_WIRE_OVERHEAD: usize = 64;

const RENAME_NOREPLACE: u32 = 1;
const RENAME_EXCHANGE: u32 = 2;

/// Metadata and content for an inode.
#[derive(Debug, Clone)]
pub struct InodeAttr {
    pub ino: u64,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub symlink_target: Option<Vec<u8>>,
}

/// One directory entry returned by [`BranchStore::readdir`].
#[derive(Debug, Clone)]
pub struct DirEntry {
    pub ino: u64,
    pub name: Vec<u8>,
    pub mode: u32,
}

/// Statistics returned by [`BranchStore::import_directory`].
#[derive(Debug, Clone)]
pub struct ImportStats {
    pub files: u64,
    pub dirs: u64,
    pub symlinks: u64,
    pub total_bytes: u64,
    pub elapsed_ms: u128,
}

/// Storage handle for a single branch database. Cheap to clone.
#[derive(Clone)]
pub struct BranchStore {
    cfg: OceanConfig,
    db_name: String,
    pool: Pool,
    next_ino: Arc<AtomicU64>,
}

type InodeRow = (u64, u32, u32, u32, u32, u64, i64, i64, i64, Option<Vec<u8>>);

const INODE_COLS: &str = "`ino`, `mode`, `nlink`, `uid`, `gid`, `size`, `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`";

fn inode_from_row(row: InodeRow) -> InodeAttr {
    InodeAttr {
        ino: row.0,
        mode: row.1,
        nlink: row.2,
        uid: row.3,
        gid: row.4,
        size: row.5,
        atime_ns: row.6,
        mtime_ns: row.7,
        ctime_ns: row.8,
        symlink_target: row.9,
    }
}

impl BranchStore {
    /// Connect to `db_name`, creating the schema and root inode if needed.
    pub fn connect(cfg: &OceanConfig, db_name: &str) -> Result<Self> {
        validate_db_name(db_name)?;
        let pool = match Pool::new(make_opts(cfg, Some(db_name))) {
            Ok(pool) => pool,
            Err(err) => {
                if mysql_error_code(&err) == Some(1049) {
                    return Err(OceanError::NotFound(format!("database '{}'", db_name)));
                }
                return Err(err.into());
            }
        };
        let mut conn = match pool.get_conn() {
            Ok(conn) => conn,
            Err(err) => {
                if mysql_error_code(&err) == Some(1049) {
                    return Err(OceanError::NotFound(format!("database '{}'", db_name)));
                }
                return Err(err.into());
            }
        };

        let init_sql = "SELECT CAST(COALESCE(MAX(`ino`), 1) AS UNSIGNED), \
                        COUNT(CASE WHEN `ino` = 1 THEN 1 END) FROM `inodes`";
        let init = match conn.exec_first_opt::<(u64, u64), _, _>(init_sql, ()) {
            Ok(row) => decode_opt(row, "inodes init")?,
            Err(err) if is_missing_table_error(&err) => {
                ensure_schema(&mut conn, db_name, cfg)?;
                insert_root_inode(&mut conn, db_name)?;
                Some((ROOT_INO, 1))
            }
            Err(err) => return Err(err.into()),
        };
        let (max_ino, root_count) = init.unwrap_or((ROOT_INO, 0));
        let max_ino = max_ino.max(ROOT_INO);
        if root_count == 0 {
            insert_root_inode(&mut conn, db_name)?;
        }
        let next_ino = max_ino.saturating_add(1).max(ROOT_INO + 1);
        let store = Self {
            cfg: cfg.clone(),
            db_name: db_name.to_string(),
            pool,
            next_ino: Arc::new(AtomicU64::new(next_ino)),
        };
        tracing::debug!(db = %store.db_name, next_ino, "connected branch store");
        Ok(store)
    }

    fn alloc_ino(&self) -> u64 {
        self.next_ino.fetch_add(1, Ordering::Relaxed)
    }

    /// Import a host directory tree into this branch (mapped to `ROOT_INO`).
    ///
    /// The walk does not follow symlinks; files, directories, symlinks, modes,
    /// ownership and timestamps are preserved. File contents are split into
    /// 1 MiB chunks and inserted with multi-threaded, multi-row batch INSERTs.
    pub fn import_directory(&self, src_dir: &Path, workers: usize) -> Result<ImportStats> {
        let started = Instant::now();
        let mut plan = build_import_plan(src_dir, || self.alloc_ino())?;

        {
            let mut conn = self.pool.get_conn()?;
            update_root_inode(&mut conn, &plan.root)?;
        }

        let max_workers = workers.max(1).min(self.cfg.pool_max_conns.max(1)).max(1);

        // Phase 1: insert inode and dentry metadata in parallel batches.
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
                            if let Err(err) = insert_entries_batch(&mut conn, &entries[start..end])
                            {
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

        // Phase 2: read files and insert chunks in parallel batches.
        if !plan.files.is_empty() {
            let files = &plan.files;
            let next = AtomicUsize::new(0);
            let stop = AtomicBool::new(false);
            let worker_count = max_workers.min(files.len()).max(1);
            let result = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(worker_count);
                for _ in 0..worker_count {
                    let pool = &self.pool;
                    let next = &next;
                    let stop = &stop;
                    handles.push(scope.spawn(move || -> Result<()> {
                        let mut conn = pool.get_conn()?;
                        let mut batch: Vec<(u64, u64, Vec<u8>)> = Vec::with_capacity(64);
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
                            if let Err(err) = import_one_file(
                                &mut conn,
                                &files[idx],
                                &mut batch,
                                &mut batch_bytes,
                                &mut buf,
                            ) {
                                stop.store(true, Ordering::Relaxed);
                                return Err(err);
                            }
                        }
                        if !stop.load(Ordering::Relaxed) && !batch.is_empty() {
                            if let Err(err) =
                                flush_chunk_batch(&mut conn, &mut batch, &mut batch_bytes)
                            {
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

        plan.stats.elapsed_ms = started.elapsed().as_millis();
        Ok(plan.stats)
    }

    /// Fetch an inode by number.
    pub fn get_inode(&self, ino: u64) -> Result<InodeAttr> {
        let mut conn = self.pool.get_conn()?;
        fetch_inode(&mut conn, ino)?.ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))
    }

    /// Look up a directory entry under `parent`.
    pub fn lookup(&self, parent: u64, name: &[u8]) -> Result<InodeAttr> {
        if name == b"." {
            return self.get_inode(parent);
        }
        if name == b".." {
            if parent == ROOT_INO {
                return self.get_inode(ROOT_INO);
            }
            let mut conn = self.pool.get_conn()?;
            let row = conn.exec_first_opt::<u64, _, _>(
                "SELECT `parent` FROM `dentries` WHERE `ino` = ? LIMIT 1",
                (parent,),
            )?;
            let parent_ino = decode_opt(row, "dentries.parent")?.unwrap_or(ROOT_INO);
            return fetch_inode(&mut conn, parent_ino)?
                .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent_ino)));
        }
        validate_name(name)?;
        let mut conn = self.pool.get_conn()?;
        let sql = format!(
            "SELECT i.`ino`, i.`mode`, i.`nlink`, i.`uid`, i.`gid`, i.`size`, \
             i.`atime_ns`, i.`mtime_ns`, i.`ctime_ns`, i.`symlink_target` \
             FROM `dentries` d JOIN `inodes` i ON i.`ino` = d.`ino` \
             WHERE d.`parent` = ? AND d.`name` = ?"
        );
        let row = conn.exec_first_opt::<InodeRow, _, _>(sql.as_str(), (parent, name))?;
        if let Some(attr) = decode_opt(row, "lookup")? {
            return Ok(inode_from_row(attr));
        }
        match fetch_inode_mode(&mut conn, parent)? {
            None => Err(OceanError::NotFound(format!("inode {}", parent))),
            Some(mode) if mode & S_IFMT != S_IFDIR => {
                Err(OceanError::NotDir(format!("inode {}", parent)))
            }
            Some(_) => Err(OceanError::NotFound(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            ))),
        }
    }

    /// List the children of directory `parent` (without `.` and `..`).
    pub fn readdir(&self, parent: u64) -> Result<Vec<DirEntry>> {
        let mut conn = self.pool.get_conn()?;
        let mode = fetch_inode_mode(&mut conn, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let sql = "SELECT d.`ino`, d.`name`, i.`mode` FROM `dentries` d \
                   JOIN `inodes` i ON i.`ino` = d.`ino` \
                   WHERE d.`parent` = ? ORDER BY d.`name`";
        let mut entries = Vec::new();
        for row in conn.exec_iter(sql, (parent,))? {
            let row = row?;
            let (ino, name, mode): (u64, Vec<u8>, u32) = decode_row(row, "readdir")?;
            entries.push(DirEntry { ino, name, mode });
        }
        Ok(entries)
    }

    /// Create a regular file (or a special node when `mode` carries another type).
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

    /// Create a subdirectory.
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

    /// Create a symbolic link.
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
        let ino = self.alloc_ino();
        let mut conn = self.pool.get_conn()?;
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;

        let parent_mode = fetch_inode_mode(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if parent_mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let existing = tx.exec_first_opt::<u64, _, _>(
            "SELECT `ino` FROM `dentries` WHERE `parent` = ? AND `name` = ?",
            (parent, name),
        )?;
        if decode_opt(existing, "dentries")?.is_some() {
            return Err(OceanError::AlreadyExists(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            )));
        }

        tx.exec_drop(
            "INSERT INTO `inodes` (`ino`, `mode`, `nlink`, `uid`, `gid`, `size`, \
             `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                ino,
                mode,
                nlink,
                uid,
                gid,
                size,
                now,
                now,
                now,
                symlink_target.as_deref(),
            ),
        )?;
        match tx.exec_drop(
            "INSERT INTO `dentries` (`parent`, `name`, `ino`) VALUES (?, ?, ?)",
            (parent, name, ino),
        ) {
            Ok(()) => {}
            Err(err) if is_duplicate_key_error(&err) => {
                return Err(OceanError::AlreadyExists(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(name)
                )));
            }
            Err(err) => return Err(err.into()),
        }
        if is_dir {
            tx.exec_drop(
                "UPDATE `inodes` SET `nlink` = `nlink` + 1, `mtime_ns` = ?, `ctime_ns` = ? \
                 WHERE `ino` = ?",
                (now, now, parent),
            )?;
        } else {
            tx.exec_drop(
                "UPDATE `inodes` SET `mtime_ns` = ?, `ctime_ns` = ? WHERE `ino` = ?",
                (now, now, parent),
            )?;
        }
        tx.commit()?;
        Ok(InodeAttr {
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
        })
    }

    /// Add a hard link to an existing non-directory inode.
    pub fn link(&self, ino: u64, newparent: u64, newname: &[u8]) -> Result<InodeAttr> {
        validate_name(newname)?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;

        let mut attr = fetch_inode_locked(&mut tx, ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))?;
        if attr.mode & S_IFMT == S_IFDIR {
            return Err(OceanError::InvalidArg(
                "hard links to directories are not allowed".to_string(),
            ));
        }
        let parent_mode = fetch_inode_mode(&mut tx, newparent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", newparent)))?;
        if parent_mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", newparent)));
        }
        let existing = tx.exec_first_opt::<u64, _, _>(
            "SELECT `ino` FROM `dentries` WHERE `parent` = ? AND `name` = ?",
            (newparent, newname),
        )?;
        if decode_opt(existing, "dentries")?.is_some() {
            return Err(OceanError::AlreadyExists(format!(
                "entry '{}'",
                String::from_utf8_lossy(newname)
            )));
        }
        match tx.exec_drop(
            "INSERT INTO `dentries` (`parent`, `name`, `ino`) VALUES (?, ?, ?)",
            (newparent, newname, ino),
        ) {
            Ok(()) => {}
            Err(err) if is_duplicate_key_error(&err) => {
                return Err(OceanError::AlreadyExists(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(newname)
                )));
            }
            Err(err) => return Err(err.into()),
        }
        tx.exec_drop(
            "UPDATE `inodes` SET `nlink` = `nlink` + 1, `ctime_ns` = ? WHERE `ino` = ?",
            (now, ino),
        )?;
        touch_mtime_ctime(&mut tx, newparent, now)?;
        tx.commit()?;
        attr.nlink = attr.nlink.saturating_add(1);
        attr.ctime_ns = now;
        Ok(attr)
    }

    /// Remove a non-directory entry, deleting its inode and chunks when the
    /// last link disappears.
    pub fn unlink(&self, parent: u64, name: &[u8]) -> Result<()> {
        validate_name(name)?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;

        let parent_mode = fetch_inode_mode(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if parent_mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let sql = "SELECT i.`ino`, i.`mode`, i.`nlink` FROM `dentries` d \
                   JOIN `inodes` i ON i.`ino` = d.`ino` \
                   WHERE d.`parent` = ? AND d.`name` = ? FOR UPDATE";
        let row = tx.exec_first_opt::<(u64, u32, u32), _, _>(sql, (parent, name))?;
        let (ino, mode, nlink) = match decode_opt(row, "unlink")? {
            Some(values) => values,
            None => {
                return Err(OceanError::NotFound(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(name)
                )))
            }
        };
        if mode & S_IFMT == S_IFDIR {
            return Err(OceanError::IsDir(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            )));
        }
        tx.exec_drop(
            "DELETE FROM `dentries` WHERE `parent` = ? AND `name` = ?",
            (parent, name),
        )?;
        if nlink <= 1 {
            tx.exec_drop("DELETE FROM `file_chunks` WHERE `ino` = ?", (ino,))?;
            tx.exec_drop("DELETE FROM `inodes` WHERE `ino` = ?", (ino,))?;
        } else {
            tx.exec_drop(
                "UPDATE `inodes` SET `nlink` = `nlink` - 1, `ctime_ns` = ? WHERE `ino` = ?",
                (now, ino),
            )?;
        }
        touch_mtime_ctime(&mut tx, parent, now)?;
        tx.commit()?;
        Ok(())
    }

    /// Remove an empty directory.
    pub fn rmdir(&self, parent: u64, name: &[u8]) -> Result<()> {
        validate_name(name)?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;

        let parent_mode = fetch_inode_mode(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if parent_mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let sql = "SELECT i.`ino`, i.`mode` FROM `dentries` d \
                   JOIN `inodes` i ON i.`ino` = d.`ino` \
                   WHERE d.`parent` = ? AND d.`name` = ? FOR UPDATE";
        let row = tx.exec_first_opt::<(u64, u32), _, _>(sql, (parent, name))?;
        let (ino, mode) = match decode_opt(row, "rmdir")? {
            Some(values) => values,
            None => {
                return Err(OceanError::NotFound(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(name)
                )))
            }
        };
        if mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!(
                "entry '{}'",
                String::from_utf8_lossy(name)
            )));
        }
        let child_count = tx.exec_first_opt::<u64, _, _>(
            "SELECT COUNT(*) FROM `dentries` WHERE `parent` = ?",
            (ino,),
        )?;
        if decode_opt(child_count, "rmdir children")?.unwrap_or(0) > 0 {
            return Err(OceanError::NotEmpty(format!(
                "directory '{}'",
                String::from_utf8_lossy(name)
            )));
        }
        tx.exec_drop(
            "DELETE FROM `dentries` WHERE `parent` = ? AND `name` = ?",
            (parent, name),
        )?;
        tx.exec_drop("DELETE FROM `file_chunks` WHERE `ino` = ?", (ino,))?;
        tx.exec_drop("DELETE FROM `inodes` WHERE `ino` = ?", (ino,))?;
        tx.exec_drop(
            "UPDATE `inodes` SET `nlink` = CASE WHEN `nlink` > 2 THEN `nlink` - 1 ELSE 2 END, \
             `mtime_ns` = ?, `ctime_ns` = ? WHERE `ino` = ?",
            (now, now, parent),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Rename an entry, optionally honoring `RENAME_NOREPLACE` and
    /// `RENAME_EXCHANGE` flags.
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
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;

        let old_parent_mode = fetch_inode_mode(&mut tx, parent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", parent)))?;
        if old_parent_mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", parent)));
        }
        let new_parent_mode = fetch_inode_mode(&mut tx, newparent)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", newparent)))?;
        if new_parent_mode & S_IFMT != S_IFDIR {
            return Err(OceanError::NotDir(format!("inode {}", newparent)));
        }

        let src_sql = "SELECT i.`ino`, i.`mode` FROM `dentries` d \
                       JOIN `inodes` i ON i.`ino` = d.`ino` \
                       WHERE d.`parent` = ? AND d.`name` = ? FOR UPDATE";
        let src_row = tx.exec_first_opt::<(u64, u32), _, _>(src_sql, (parent, name))?;
        let (src_ino, src_mode) = match decode_opt(src_row, "rename source")? {
            Some(values) => values,
            None => {
                return Err(OceanError::NotFound(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(name)
                )))
            }
        };
        let src_is_dir = src_mode & S_IFMT == S_IFDIR;

        if parent == newparent && name == newname {
            if flags & RENAME_NOREPLACE != 0 {
                return Err(OceanError::AlreadyExists(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(name)
                )));
            }
            return Ok(());
        }
        if src_is_dir && is_descendant(&mut tx, src_ino, newparent)? {
            return Err(OceanError::InvalidArg(
                "cannot move a directory into itself".to_string(),
            ));
        }

        let dst_sql = "SELECT i.`ino`, i.`mode`, i.`nlink` FROM `dentries` d \
                       JOIN `inodes` i ON i.`ino` = d.`ino` \
                       WHERE d.`parent` = ? AND d.`name` = ? FOR UPDATE";

        if flags & RENAME_EXCHANGE != 0 {
            let dst_row =
                tx.exec_first_opt::<(u64, u32, u32), _, _>(dst_sql, (newparent, newname))?;
            let (dst_ino, dst_mode, _dst_nlink) = match decode_opt(dst_row, "rename exchange dest")?
            {
                Some(values) => values,
                None => {
                    return Err(OceanError::NotFound(format!(
                        "entry '{}'",
                        String::from_utf8_lossy(newname)
                    )))
                }
            };
            let dst_is_dir = dst_mode & S_IFMT == S_IFDIR;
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
            if src_is_dir && is_descendant(&mut tx, dst_ino, parent)? {
                return Err(OceanError::InvalidArg(
                    "rename exchange creates a directory cycle".to_string(),
                ));
            }
            tx.exec_drop(
                "DELETE FROM `dentries` WHERE `parent` = ? AND `name` = ?",
                (parent, name),
            )?;
            tx.exec_drop(
                "DELETE FROM `dentries` WHERE `parent` = ? AND `name` = ?",
                (newparent, newname),
            )?;
            tx.exec_drop(
                "INSERT INTO `dentries` (`parent`, `name`, `ino`) VALUES (?, ?, ?)",
                (parent, name, dst_ino),
            )?;
            tx.exec_drop(
                "INSERT INTO `dentries` (`parent`, `name`, `ino`) VALUES (?, ?, ?)",
                (newparent, newname, src_ino),
            )?;
            tx.exec_drop(
                "UPDATE `inodes` SET `ctime_ns` = ? WHERE `ino` = ?",
                (now, src_ino),
            )?;
            tx.exec_drop(
                "UPDATE `inodes` SET `ctime_ns` = ? WHERE `ino` = ?",
                (now, dst_ino),
            )?;
            touch_mtime_ctime(&mut tx, parent, now)?;
            if newparent != parent {
                touch_mtime_ctime(&mut tx, newparent, now)?;
            }
            tx.commit()?;
            return Ok(());
        }

        let dst_row = tx.exec_first_opt::<(u64, u32, u32), _, _>(dst_sql, (newparent, newname))?;
        let dst = decode_opt(dst_row, "rename dest")?;
        if dst.is_some() && flags & RENAME_NOREPLACE != 0 {
            return Err(OceanError::AlreadyExists(format!(
                "entry '{}'",
                String::from_utf8_lossy(newname)
            )));
        }
        if let Some((dst_ino, dst_mode, dst_nlink)) = dst {
            if dst_ino == src_ino {
                return Ok(());
            }
            let dst_is_dir = dst_mode & S_IFMT == S_IFDIR;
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
                let child_count = tx.exec_first_opt::<u64, _, _>(
                    "SELECT COUNT(*) FROM `dentries` WHERE `parent` = ?",
                    (dst_ino,),
                )?;
                if decode_opt(child_count, "rename dest children")?.unwrap_or(0) > 0 {
                    return Err(OceanError::NotEmpty(format!(
                        "directory '{}'",
                        String::from_utf8_lossy(newname)
                    )));
                }
            }
            tx.exec_drop(
                "DELETE FROM `dentries` WHERE `parent` = ? AND `name` = ?",
                (newparent, newname),
            )?;
            if dst_is_dir {
                tx.exec_drop("DELETE FROM `file_chunks` WHERE `ino` = ?", (dst_ino,))?;
                tx.exec_drop("DELETE FROM `inodes` WHERE `ino` = ?", (dst_ino,))?;
                // src_is_dir == true here: newparent loses a dir and gains one,
                // while old parent loses a dir when moving across parents.
                if parent != newparent {
                    parent_nlink_dec(&mut tx, parent, now)?;
                }
            } else if dst_nlink <= 1 {
                tx.exec_drop("DELETE FROM `file_chunks` WHERE `ino` = ?", (dst_ino,))?;
                tx.exec_drop("DELETE FROM `inodes` WHERE `ino` = ?", (dst_ino,))?;
            } else {
                tx.exec_drop(
                    "UPDATE `inodes` SET `nlink` = `nlink` - 1, `ctime_ns` = ? WHERE `ino` = ?",
                    (now, dst_ino),
                )?;
            }
        } else if src_is_dir && parent != newparent {
            parent_nlink_dec(&mut tx, parent, now)?;
            parent_nlink_inc(&mut tx, newparent, now)?;
        }

        tx.exec_drop(
            "DELETE FROM `dentries` WHERE `parent` = ? AND `name` = ?",
            (parent, name),
        )?;
        match tx.exec_drop(
            "INSERT INTO `dentries` (`parent`, `name`, `ino`) VALUES (?, ?, ?)",
            (newparent, newname, src_ino),
        ) {
            Ok(()) => {}
            Err(err) if is_duplicate_key_error(&err) => {
                return Err(OceanError::AlreadyExists(format!(
                    "entry '{}'",
                    String::from_utf8_lossy(newname)
                )));
            }
            Err(err) => return Err(err.into()),
        }
        tx.exec_drop(
            "UPDATE `inodes` SET `ctime_ns` = ? WHERE `ino` = ?",
            (now, src_ino),
        )?;
        touch_mtime_ctime(&mut tx, parent, now)?;
        if newparent != parent {
            touch_mtime_ctime(&mut tx, newparent, now)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Change inode attributes and/or truncate a file.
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
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;
        let mut attr = fetch_inode_locked(&mut tx, ino)?
            .ok_or_else(|| OceanError::NotFound(format!("inode {}", ino)))?;
        let ftype = attr.mode & S_IFMT;
        let mut changed = false;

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
                let (delete_gt, truncate_last) = truncate_chunk_plan(new_size);
                match delete_gt {
                    None => {
                        tx.exec_drop("DELETE FROM `file_chunks` WHERE `ino` = ?", (ino,))?;
                    }
                    Some(last_idx) => {
                        tx.exec_drop(
                            "DELETE FROM `file_chunks` WHERE `ino` = ? AND `chunk_idx` > ?",
                            (ino, last_idx),
                        )?;
                    }
                }
                if let Some((idx, keep_len)) = truncate_last {
                    let row = tx.exec_first_opt::<Vec<u8>, _, _>(
                        "SELECT `data` FROM `file_chunks` WHERE `ino` = ? AND `chunk_idx` = ? FOR UPDATE",
                        (ino, idx),
                    )?;
                    if let Some(mut data) = decode_opt(row, "file_chunks truncate")? {
                        if data.len() > keep_len {
                            data.truncate(keep_len);
                            tx.exec_drop(
                                "UPDATE `file_chunks` SET `data` = ? WHERE `ino` = ? AND `chunk_idx` = ?",
                                (data, ino, idx),
                            )?;
                        }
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
            tx.exec_drop(
                "UPDATE `inodes` SET `mode` = ?, `uid` = ?, `gid` = ?, `size` = ?, \
                 `atime_ns` = ?, `mtime_ns` = ?, `ctime_ns` = ? WHERE `ino` = ?",
                (
                    attr.mode,
                    attr.uid,
                    attr.gid,
                    attr.size,
                    attr.atime_ns,
                    attr.mtime_ns,
                    attr.ctime_ns,
                    ino,
                ),
            )?;
        }
        tx.commit()?;
        Ok(attr)
    }

    /// Read up to `size` bytes starting at `offset`, filling sparse holes with zeros.
    pub fn read_range(&self, ino: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        let mut conn = self.pool.get_conn()?;
        let attr = fetch_inode(&mut conn, ino)?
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
            // Special files carry no data.
            return Ok(Vec::new());
        }
        if size == 0 || offset >= attr.size {
            return Ok(Vec::new());
        }
        let end = offset.saturating_add(size as u64).min(attr.size);
        let len = (end - offset) as usize;
        let first_chunk = offset / CHUNK_SIZE as u64;
        let last_chunk = (end - 1) / CHUNK_SIZE as u64;
        let sql = "SELECT `chunk_idx`, `data` FROM `file_chunks` \
                   WHERE `ino` = ? AND `chunk_idx` >= ? AND `chunk_idx` <= ? \
                   ORDER BY `chunk_idx`";
        let mut chunks = Vec::new();
        for row in conn.exec_iter(sql, (ino, first_chunk, last_chunk))? {
            let row = row?;
            let (idx, data): (u64, Vec<u8>) = decode_row(row, "file_chunks read")?;
            chunks.push((idx, data));
        }
        Ok(assemble_read(offset, len, &chunks))
    }

    /// Write `data` at `offset`, extending the file if needed.
    pub fn write_at(&self, ino: u64, offset: u64, data: &[u8]) -> Result<usize> {
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| OceanError::InvalidArg("write offset overflow".to_string()))?;
        let now = now_ns();
        let mut conn = self.pool.get_conn()?;
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;
        let attr = fetch_inode_locked(&mut tx, ino)?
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

        let mut pos = offset;
        let mut remaining = data;
        while !remaining.is_empty() {
            let chunk_idx = pos / CHUNK_SIZE as u64;
            let within = (pos % CHUNK_SIZE as u64) as usize;
            let take = remaining.len().min(CHUNK_SIZE - within);
            let piece = &remaining[..take];
            let buf = if within == 0 && take == CHUNK_SIZE {
                piece.to_vec()
            } else {
                let existing = tx.exec_first_opt::<Vec<u8>, _, _>(
                    "SELECT `data` FROM `file_chunks` WHERE `ino` = ? AND `chunk_idx` = ? FOR UPDATE",
                    (ino, chunk_idx),
                )?;
                let existing = decode_opt(existing, "file_chunks write")?;
                merge_chunk(existing, within, piece)
            };
            tx.exec_drop(
                "INSERT INTO `file_chunks` (`ino`, `chunk_idx`, `data`) VALUES (?, ?, ?) \
                 ON DUPLICATE KEY UPDATE `data` = VALUES(`data`)",
                (ino, chunk_idx, buf),
            )?;
            pos += take as u64;
            remaining = &remaining[take..];
        }

        let new_size = attr.size.max(end);
        tx.exec_drop(
            "UPDATE `inodes` SET `size` = ?, `mtime_ns` = ?, `ctime_ns` = ? WHERE `ino` = ?",
            (new_size, now, now, ino),
        )?;
        tx.commit()?;
        Ok(data.len())
    }

    /// Return `(total_files, total_bytes)` for the branch.
    ///
    /// `total_files` counts every inode in the branch (regular files,
    /// directories and symlinks) and `total_bytes` is the sum of their sizes.
    pub fn statfs_counts(&self) -> Result<(u64, u64)> {
        let mut conn = self.pool.get_conn()?;
        let row = conn.exec_first_opt::<(u64, u64), _, _>(
            "SELECT COUNT(*), CAST(COALESCE(SUM(`size`), 0) AS UNSIGNED) FROM `inodes`",
            (),
        )?;
        let (total_files, total_bytes) = decode_opt(row, "statfs")?.unwrap_or((0, 0));
        Ok((total_files, total_bytes))
    }
}

// ---------------------------------------------------------------------------
// Schema and low-level helpers
// ---------------------------------------------------------------------------

fn validate_db_name(db_name: &str) -> Result<()> {
    if db_name.is_empty() || db_name.len() > 64 {
        return Err(OceanError::InvalidArg(format!(
            "invalid database name '{}'",
            db_name
        )));
    }
    if db_name.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7f) {
        return Err(OceanError::InvalidArg(format!(
            "invalid database name '{}'",
            db_name
        )));
    }
    Ok(())
}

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

fn create_file_chunks_table(conn: &mut PooledConn, db_name: &str, cfg: &OceanConfig) -> Result<()> {
    let db = quote_ident(db_name);
    let base = format!(
        "CREATE TABLE IF NOT EXISTS {}.`file_chunks` (
            `ino` BIGINT UNSIGNED NOT NULL,
            `chunk_idx` BIGINT UNSIGNED NOT NULL,
            `data` LONGBLOB NOT NULL,
            PRIMARY KEY (`ino`, `chunk_idx`)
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
                        "tiered LOB table options unavailable; using simpler file_chunks schema"
                    );
                }
                return Ok(());
            }
            Err(err) => {
                tracing::debug!(
                    db = %db_name,
                    attempt = index + 1,
                    error = %err,
                    "file_chunks schema attempt failed"
                );
                last_err = Some(err);
            }
        }
    }
    tracing::debug!(attempts = total, "all file_chunks schema attempts failed");
    match last_err {
        Some(err) => Err(err.into()),
        None => Err(OceanError::Db(
            "failed to create file_chunks table".to_string(),
        )),
    }
}

/// Create the `inodes`, `dentries` and `file_chunks` tables in `db_name`.
pub(crate) fn ensure_schema(conn: &mut PooledConn, db_name: &str, cfg: &OceanConfig) -> Result<()> {
    let db = quote_ident(db_name);
    let inodes_sql = format!(
        "CREATE TABLE IF NOT EXISTS {}.`inodes` (
            `ino` BIGINT UNSIGNED NOT NULL,
            `mode` INT UNSIGNED NOT NULL,
            `nlink` INT UNSIGNED NOT NULL,
            `uid` INT UNSIGNED NOT NULL,
            `gid` INT UNSIGNED NOT NULL,
            `size` BIGINT UNSIGNED NOT NULL DEFAULT 0,
            `atime_ns` BIGINT NOT NULL DEFAULT 0,
            `mtime_ns` BIGINT NOT NULL DEFAULT 0,
            `ctime_ns` BIGINT NOT NULL DEFAULT 0,
            `symlink_target` VARBINARY(4096) NULL,
            PRIMARY KEY (`ino`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        db
    );
    conn.query_drop(inodes_sql.as_str())?;
    let dentries_sql = format!(
        "CREATE TABLE IF NOT EXISTS {}.`dentries` (
            `parent` BIGINT UNSIGNED NOT NULL,
            `name` VARBINARY(255) NOT NULL,
            `ino` BIGINT UNSIGNED NOT NULL,
            PRIMARY KEY (`parent`, `name`),
            KEY `idx_dentries_ino` (`ino`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        db
    );
    conn.query_drop(dentries_sql.as_str())?;
    create_file_chunks_table(conn, db_name, cfg)?;
    Ok(())
}

fn insert_root_inode(conn: &mut PooledConn, db_name: &str) -> Result<()> {
    let now = now_ns();
    // SAFETY: geteuid/getegid are always safe.
    let uid = unsafe { libc::geteuid() };
    let gid = unsafe { libc::getegid() };
    let sql = format!(
        "INSERT IGNORE INTO {}.`inodes` (`ino`, `mode`, `nlink`, `uid`, `gid`, `size`, \
         `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`) \
         VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, NULL)",
        quote_ident(db_name)
    );
    conn.exec_drop(
        sql.as_str(),
        (ROOT_INO, S_IFDIR | 0o755, 2u32, uid, gid, now, now, now),
    )?;
    Ok(())
}

fn update_root_inode(conn: &mut PooledConn, root: &PendingInode) -> Result<()> {
    conn.exec_drop(
        "UPDATE `inodes` SET `mode` = ?, `nlink` = ?, `uid` = ?, `gid` = ?, \
         `size` = 0, `atime_ns` = ?, `mtime_ns` = ?, `ctime_ns` = ?, \
         `symlink_target` = NULL WHERE `ino` = ?",
        (
            root.mode,
            root.nlink,
            root.uid,
            root.gid,
            root.atime_ns,
            root.mtime_ns,
            root.ctime_ns,
            ROOT_INO,
        ),
    )?;
    Ok(())
}

fn fetch_inode<Q: Queryable>(conn: &mut Q, ino: u64) -> Result<Option<InodeAttr>> {
    let sql = format!("SELECT {} FROM `inodes` WHERE `ino` = ?", INODE_COLS);
    let row = conn.exec_first_opt::<InodeRow, _, _>(sql.as_str(), (ino,))?;
    Ok(decode_opt(row, "inodes")?.map(inode_from_row))
}

fn fetch_inode_locked<Q: Queryable>(conn: &mut Q, ino: u64) -> Result<Option<InodeAttr>> {
    let sql = format!(
        "SELECT {} FROM `inodes` WHERE `ino` = ? FOR UPDATE",
        INODE_COLS
    );
    let row = conn.exec_first_opt::<InodeRow, _, _>(sql.as_str(), (ino,))?;
    Ok(decode_opt(row, "inodes")?.map(inode_from_row))
}

fn fetch_inode_mode<Q: Queryable>(conn: &mut Q, ino: u64) -> Result<Option<u32>> {
    let row =
        conn.exec_first_opt::<u32, _, _>("SELECT `mode` FROM `inodes` WHERE `ino` = ?", (ino,))?;
    decode_opt(row, "inodes.mode")
}

fn touch_mtime_ctime<Q: Queryable>(conn: &mut Q, ino: u64, now: i64) -> Result<()> {
    conn.exec_drop(
        "UPDATE `inodes` SET `mtime_ns` = ?, `ctime_ns` = ? WHERE `ino` = ?",
        (now, now, ino),
    )?;
    Ok(())
}

fn parent_nlink_dec<Q: Queryable>(conn: &mut Q, parent: u64, now: i64) -> Result<()> {
    conn.exec_drop(
        "UPDATE `inodes` SET `nlink` = CASE WHEN `nlink` > 2 THEN `nlink` - 1 ELSE 2 END, \
         `mtime_ns` = ?, `ctime_ns` = ? WHERE `ino` = ?",
        (now, now, parent),
    )?;
    Ok(())
}

fn parent_nlink_inc<Q: Queryable>(conn: &mut Q, parent: u64, now: i64) -> Result<()> {
    conn.exec_drop(
        "UPDATE `inodes` SET `nlink` = `nlink` + 1, `mtime_ns` = ?, `ctime_ns` = ? \
         WHERE `ino` = ?",
        (now, now, parent),
    )?;
    Ok(())
}

fn is_descendant<Q: Queryable>(conn: &mut Q, ancestor: u64, mut node: u64) -> Result<bool> {
    for _ in 0..4096 {
        if node == ancestor {
            return Ok(true);
        }
        if node == ROOT_INO {
            return Ok(false);
        }
        let row = conn.exec_first_opt::<u64, _, _>(
            "SELECT `parent` FROM `dentries` WHERE `ino` = ? LIMIT 1",
            (node,),
        )?;
        match decode_opt(row, "dentries.parent")? {
            Some(parent) if parent != node => node = parent,
            _ => return Ok(false),
        }
    }
    Ok(false)
}

// ---------------------------------------------------------------------------
// Pure chunk/range helpers (unit-tested without a database)
// ---------------------------------------------------------------------------

/// Plan a truncation to `new_size`.
///
/// Returns `(delete_gt, truncate_last)`:
/// - `delete_gt == None` means delete all chunks (`new_size == 0`);
/// - `delete_gt == Some(idx)` means delete chunks with `chunk_idx > idx`;
/// - `truncate_last == Some((idx, len))` means chunk `idx` must be cut to `len` bytes.
fn truncate_chunk_plan(new_size: u64) -> (Option<u64>, Option<(u64, usize)>) {
    if new_size == 0 {
        return (None, None);
    }
    let last_idx = (new_size - 1) / CHUNK_SIZE as u64;
    let keep_len = ((new_size - 1) % CHUNK_SIZE as u64 + 1) as usize;
    if keep_len == CHUNK_SIZE {
        (Some(last_idx), None)
    } else {
        (Some(last_idx), Some((last_idx, keep_len)))
    }
}

/// Copy chunk data into a zero-filled buffer for the requested byte range.
fn assemble_read(offset: u64, len: usize, chunks: &[(u64, Vec<u8>)]) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    if len == 0 {
        return buf;
    }
    let end = offset.saturating_add(len as u64);
    for (idx, data) in chunks {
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

/// Merge a partial-chunk write into existing chunk data.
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
            // Special files (FIFO, socket, device, ...): preserve type bits.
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

fn build_inode_insert(entries: &[PendingEntry]) -> (String, Vec<Value>) {
    let mut sql = String::with_capacity(entries.len() * 22 + 140);
    sql.push_str(
        "INSERT INTO `inodes` (`ino`, `mode`, `nlink`, `uid`, `gid`, `size`, \
         `atime_ns`, `mtime_ns`, `ctime_ns`, `symlink_target`) VALUES ",
    );
    let mut params = Vec::with_capacity(entries.len() * 10);
    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?,?,?,?,?,?,?,?)");
        let inode = &entry.inode;
        params.push(Value::from(inode.ino));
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

fn build_dentry_insert(entries: &[PendingEntry]) -> (String, Vec<Value>) {
    let mut sql = String::with_capacity(entries.len() * 9 + 90);
    sql.push_str("INSERT INTO `dentries` (`parent`, `name`, `ino`) VALUES ");
    let mut params = Vec::with_capacity(entries.len() * 3);
    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?)");
        params.push(Value::from(entry.dentry.parent));
        params.push(Value::from(entry.dentry.name.as_slice()));
        params.push(Value::from(entry.dentry.ino));
    }
    (sql, params)
}

fn chunk_insert_params(rows: Vec<(u64, u64, Vec<u8>)>) -> (String, Vec<Value>) {
    let mut sql = String::with_capacity(rows.len() * 12 + 90);
    sql.push_str("INSERT INTO `file_chunks` (`ino`, `chunk_idx`, `data`) VALUES ");
    let mut params = Vec::with_capacity(rows.len() * 3);
    for (index, (ino, chunk_idx, data)) in rows.into_iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?)");
        params.push(Value::from(ino));
        params.push(Value::from(chunk_idx));
        params.push(Value::from(data));
    }
    (sql, params)
}

fn insert_entries_batch(conn: &mut PooledConn, entries: &[PendingEntry]) -> Result<()> {
    let (sql, params) = build_inode_insert(entries);
    conn.exec_drop(sql.as_str(), params)?;
    let (sql, params) = build_dentry_insert(entries);
    conn.exec_drop(sql.as_str(), params)?;
    Ok(())
}

fn flush_chunk_batch(
    conn: &mut PooledConn,
    batch: &mut Vec<(u64, u64, Vec<u8>)>,
    batch_bytes: &mut usize,
) -> Result<()> {
    if batch.is_empty() {
        *batch_bytes = 0;
        return Ok(());
    }
    debug_assert!(*batch_bytes <= CHUNK_BATCH_MAX_BYTES);
    debug_assert!(
        *batch_bytes + batch.len() * PER_ROW_WIRE_OVERHEAD <= MAX_PACKET_BYTES,
        "bulk INSERT would exceed the 4 MiB packet bound"
    );
    let rows = std::mem::take(batch);
    *batch_bytes = 0;
    let (sql, params) = chunk_insert_params(rows);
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

fn import_one_file(
    conn: &mut PooledConn,
    job: &PendingFile,
    batch: &mut Vec<(u64, u64, Vec<u8>)>,
    batch_bytes: &mut usize,
    buf: &mut [u8],
) -> Result<()> {
    let mut file = fs::File::open(&job.path)?;
    let mut chunk_idx: u64 = 0;
    let mut total: u64 = 0;
    loop {
        let n = read_full(&mut file, buf)?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if !batch.is_empty()
            && (batch.len() >= CHUNK_BATCH_MAX_ROWS || *batch_bytes + n > CHUNK_BATCH_MAX_BYTES)
        {
            flush_chunk_batch(conn, batch, batch_bytes)?;
        }
        batch.push((job.ino, chunk_idx, buf[..n].to_vec()));
        *batch_bytes += n;
        chunk_idx += 1;
    }
    if total != job.expected_size {
        conn.exec_drop(
            "UPDATE `inodes` SET `size` = ? WHERE `ino` = ?",
            (total, job.ino),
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64 as TestAtomicU64;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            static COUNTER: TestAtomicU64 = TestAtomicU64::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "oceanfs-unit-{}-{}-{}",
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
    fn truncate_plan_covers_all_boundaries() {
        assert_eq!(truncate_chunk_plan(0), (None, None));
        assert_eq!(truncate_chunk_plan(1), (Some(0), Some((0, 1))));
        assert_eq!(
            truncate_chunk_plan(CHUNK_SIZE as u64 - 1),
            (Some(0), Some((0, CHUNK_SIZE - 1)))
        );
        assert_eq!(truncate_chunk_plan(CHUNK_SIZE as u64), (Some(0), None));
        assert_eq!(
            truncate_chunk_plan(CHUNK_SIZE as u64 + 1),
            (Some(1), Some((1, 1)))
        );
        assert_eq!(
            truncate_chunk_plan(2 * CHUNK_SIZE as u64 + 123),
            (Some(2), Some((2, 123)))
        );
    }

    #[test]
    fn assemble_read_handles_offsets_chunks_and_holes() {
        let chunks = vec![(0u64, vec![1u8; CHUNK_SIZE]), (2u64, vec![3u8; 10])];
        // Read crossing the boundary between chunk 0 and a missing chunk 1.
        let out = assemble_read(CHUNK_SIZE as u64 - 4, 16, &chunks);
        assert_eq!(&out[..4], &[1, 1, 1, 1]);
        assert_eq!(&out[4..], &[0u8; 12]);

        // Sparse hole of chunk 1 followed by chunk 2.
        let offset = CHUNK_SIZE as u64 + CHUNK_SIZE as u64 - 8;
        let out = assemble_read(offset, 16, &chunks);
        assert_eq!(&out[..8], &[0u8; 8]);
        assert_eq!(&out[8..], &[3u8; 8]);

        // Partial chunk shorter than read window is clamped.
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
        use std::os::unix::fs::symlink;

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
        assert_eq!(plan.stats.dirs, 3); // input, dir1, dir1/sub
        assert_eq!(plan.stats.symlinks, 2);
        assert_eq!(plan.stats.total_bytes, 5 + 0 + binary.len() as u64);
        assert_eq!(plan.files.len(), 3);
        assert_eq!(plan.entries.len(), 3 + 2 + 2);

        // Root has one subdirectory (dir1) => nlink = 3.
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
        assert_eq!(dir1.inode.nlink, 3); // itself + sub dir
        assert_eq!(dir1.dentry.parent, ROOT_INO);

        let sub = find(b"sub");
        assert_eq!(sub.inode.mode & S_IFMT, S_IFDIR);
        assert_eq!(sub.inode.nlink, 2);
        assert_eq!(sub.dentry.parent, dir1.inode.ino);

        let hello = find(b"hello.txt");
        assert_eq!(hello.inode.mode & S_IFMT, S_IFREG);
        assert_eq!(hello.inode.size, 5);
        assert_eq!(hello.inode.nlink, 1);
        assert_eq!(hello.dentry.parent, ROOT_INO);

        let empty = find(b"empty.bin");
        assert_eq!(empty.inode.size, 0);
        assert_eq!(empty.inode.mode & S_IFMT, S_IFREG);

        let binary_entry = find(b"binary.bin");
        assert_eq!(binary_entry.inode.size, binary.len() as u64);
        assert_eq!(binary_entry.dentry.parent, dir1.inode.ino);

        let link = find(b"link-to-hello");
        assert_eq!(link.inode.mode & S_IFMT, S_IFLNK);
        assert_eq!(
            link.inode.symlink_target.as_deref(),
            Some(&b"hello.txt"[..])
        );
        assert_eq!(link.inode.size, 9);
        assert_eq!(link.inode.nlink, 1);

        let dir_link = find(b"link-to-dir");
        assert_eq!(dir_link.inode.mode & S_IFMT, S_IFLNK);
        // The symlink to a directory is NOT descended into: sub only appears once.
        assert_eq!(
            plan.entries
                .iter()
                .filter(|e| e.dentry.name == b"sub")
                .count(),
            1
        );

        // All inode numbers are unique and >= 2 for non-root entries.
        let mut inos: Vec<u64> = plan.entries.iter().map(|e| e.inode.ino).collect();
        inos.sort_unstable();
        inos.dedup();
        assert_eq!(inos.len(), plan.entries.len());
        assert!(inos.iter().all(|&ino| ino >= 2));

        // File paths correspond to the regular files we created.
        let mut names: Vec<String> = plan
            .files
            .iter()
            .map(|f| f.path.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(names, vec!["binary.bin", "empty.bin", "hello.txt"]);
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
        let (inode_sql, inode_params) = build_inode_insert(&entries);
        assert!(inode_sql.starts_with("INSERT INTO `inodes`"));
        assert_eq!(inode_sql.matches('?').count(), entries.len() * 10);
        assert_eq!(inode_params.len(), entries.len() * 10);
        assert_eq!(inode_params[0], Value::from(2u64));
        assert_eq!(inode_params[9], Value::NULL);
        assert_eq!(inode_params[19], Value::from(&b"target"[..]));

        let (dentry_sql, dentry_params) = build_dentry_insert(&entries);
        assert!(dentry_sql.starts_with("INSERT INTO `dentries`"));
        assert_eq!(dentry_sql.matches('?').count(), entries.len() * 3);
        assert_eq!(dentry_params.len(), entries.len() * 3);
        assert_eq!(dentry_params[1], Value::from(&b"alpha"[..]));
        assert_eq!(dentry_params[4], Value::from(&b"link"[..]));
    }

    #[test]
    fn chunk_batch_builder_preserves_binary_data_and_bounds() {
        let rows = vec![
            (5u64, 0u64, vec![0u8, 1, 2, 255]),
            (5u64, 1u64, vec![9u8; 128]),
        ];
        let (sql, params) = chunk_insert_params(rows);
        assert!(sql.starts_with("INSERT INTO `file_chunks`"));
        assert_eq!(sql.matches('?').count(), 6);
        assert_eq!(params.len(), 6);
        assert_eq!(params[0], Value::from(5u64));
        assert_eq!(params[1], Value::from(0u64));
        assert_eq!(params[2], Value::from(&[0u8, 1, 2, 255][..]));
        assert_eq!(params[3], Value::from(5u64));
        assert_eq!(params[4], Value::from(1u64));
        assert_eq!(params[5], Value::from(vec![9u8; 128]));

        // The chunk batching cap must keep wire packets below 4 MiB.
        assert!(CHUNK_BATCH_MAX_BYTES <= MAX_PACKET_BYTES);
        assert!(
            CHUNK_BATCH_MAX_BYTES + CHUNK_BATCH_MAX_ROWS * PER_ROW_WIRE_OVERHEAD
                <= MAX_PACKET_BYTES
        );
        // Even a maximum-size single chunk always fits.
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
