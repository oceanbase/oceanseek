//! Branch metadata management and lifecycle (`fork`/`drop` included).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use mysql::prelude::*;
use mysql::{Pool, PooledConn};

use crate::config::{OceanConfig, StorageMode};
use crate::db::fork;
use crate::db::{
    decode_opt, decode_row, is_duplicate_key_error, make_pool, mysql_error_code, now_ms,
    quote_ident,
};
use crate::error::{OceanError, Result};

/// Persistent metadata for one OceanFS branch.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BranchRecord {
    pub name: String,
    pub db_name: String,
    pub parent_branch: Option<String>,
    pub created_at_ms: i64,
}

/// Result of a `fork_branch` call.
#[derive(Debug, Clone)]
pub struct ForkResult {
    pub branch: BranchRecord,
    /// `"fork"` when OceanBase `FORK DATABASE` was used, `"snapshot"` when
    /// the transactional snapshot-copy fallback ran.
    pub mode: String,
    pub elapsed_ms: u128,
}

/// Client for the shared `oceanfs_meta` metadata database.
pub(crate) struct ForkMetaClient {
    cfg: OceanConfig,
    pool: Pool,
    ensured: AtomicBool,
}

impl ForkMetaClient {
    /// Connect to the server. The metadata schema is created separately by
    /// [`MetaClient::ensure_meta_schema`], so connecting works on a fresh server.
    pub fn connect(cfg: &OceanConfig) -> Result<Self> {
        // `Pool::new` eagerly opens its minimum (1) connection, so this verifies
        // connectivity and credentials immediately.
        let pool = make_pool(cfg, None)?;
        Ok(Self {
            cfg: cfg.clone(),
            pool,
            ensured: AtomicBool::new(false),
        })
    }

    /// Create the metadata database and `branches` table if absent.
    pub fn ensure_meta_schema(&self) -> Result<()> {
        let mut conn = self.pool.get_conn()?;
        let meta_db = self.cfg.meta_db_name();
        let meta_db_ident = quote_ident(&meta_db);
        let probe = format!("SELECT `name` FROM {}.`branches` LIMIT 0", meta_db_ident);
        match conn.exec_first_opt::<String, _, _>(probe.as_str(), ()) {
            Ok(_) => {
                self.ensured.store(true, Ordering::Relaxed);
                return Ok(());
            }
            Err(err) => match mysql_error_code(&err) {
                Some(1049) | Some(1146) | Some(1054) => {}
                _ => return Err(err.into()),
            },
        }
        conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS {}", meta_db_ident))?;
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {}.`branches` (
                `name` VARCHAR(191) NOT NULL,
                `db_name` VARCHAR(64) NOT NULL,
                `parent_branch` VARCHAR(191) NULL,
                `created_at_ms` BIGINT NOT NULL,
                PRIMARY KEY (`name`),
                UNIQUE KEY `uk_branches_db_name` (`db_name`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            meta_db_ident
        );
        conn.query_drop(sql)?;
        self.ensured.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn ensure_once(&self) -> Result<()> {
        if self.ensured.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.ensure_meta_schema()
    }

    fn branches_table(&self) -> String {
        format!("{}.`branches`", quote_ident(&self.cfg.meta_db_name()))
    }

    /// List all branches ordered by creation time.
    pub fn list_branches(&self) -> Result<Vec<BranchRecord>> {
        self.ensure_once()?;
        let mut conn = self.pool.get_conn()?;
        let sql = format!(
            "SELECT `name`, `db_name`, `parent_branch`, `created_at_ms` FROM {} \
             ORDER BY `created_at_ms`, `name`",
            self.branches_table()
        );
        let mut branches = Vec::new();
        for row in conn.query_iter(sql.as_str())? {
            let row = row?;
            let (name, db_name, parent_branch, created_at_ms): (
                String,
                String,
                Option<String>,
                i64,
            ) = decode_row(row, "branches")?;
            branches.push(BranchRecord {
                name,
                db_name,
                parent_branch,
                created_at_ms,
            });
        }
        Ok(branches)
    }

    /// Fetch a single branch record by name.
    pub fn get_branch(&self, name: &str) -> Result<BranchRecord> {
        self.ensure_once()?;
        let mut conn = self.pool.get_conn()?;
        self.get_branch_with_conn(&mut conn, name)
    }

    fn get_branch_with_conn(&self, conn: &mut PooledConn, name: &str) -> Result<BranchRecord> {
        let sql = format!(
            "SELECT `name`, `db_name`, `parent_branch`, `created_at_ms` FROM {} WHERE `name` = ?",
            self.branches_table()
        );
        let row = conn
            .exec_first_opt::<(String, String, Option<String>, i64), _, _>(sql.as_str(), (name,))?;
        match decode_opt(row, "branches")? {
            Some((found_name, db_name, parent_branch, created_at_ms)) => Ok(BranchRecord {
                name: found_name,
                db_name,
                parent_branch,
                created_at_ms,
            }),
            None => Err(OceanError::NotFound(format!("branch '{}'", name))),
        }
    }

    /// Create the database and metadata record for a new branch that will be
    /// populated by `BranchStore::import_directory`.
    pub fn create_branch_for_import(&self, name: &str) -> Result<BranchRecord> {
        self.ensure_once()?;
        validate_branch_name(name)?;
        let db_name = Self::db_name_for_branch(&self.cfg, name)?;
        let mut conn = self.pool.get_conn()?;
        match self.get_branch_with_conn(&mut conn, name) {
            Ok(_) => {
                return Err(OceanError::AlreadyExists(format!("branch '{}'", name)));
            }
            Err(OceanError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }

        // Make sure a stale (unregistered) database with the same name cannot
        // leak old data into the fresh import. Disable recyclebin when supported.
        let _ = conn.query_drop("SET SESSION recyclebin = OFF");
        let db_ident = quote_ident(&db_name);
        conn.query_drop(format!("DROP DATABASE IF EXISTS {}", db_ident))?;
        conn.query_drop(format!("CREATE DATABASE {}", db_ident))?;

        let record = BranchRecord {
            name: name.to_string(),
            db_name: db_name.clone(),
            parent_branch: None,
            created_at_ms: now_ms(),
        };
        if let Err(err) = self.insert_branch_with_conn(&mut conn, &record) {
            if !matches!(err, OceanError::AlreadyExists(_)) {
                let _ = conn.query_drop(format!("DROP DATABASE IF EXISTS {}", db_ident));
            }
            return Err(err);
        }
        Ok(record)
    }

    /// Insert an externally prepared branch metadata record.
    pub fn register_branch(&self, rec: &BranchRecord) -> Result<()> {
        self.ensure_once()?;
        validate_branch_name(&rec.name)?;
        validate_db_name(&rec.db_name)?;
        let mut conn = self.pool.get_conn()?;
        match self.get_branch_with_conn(&mut conn, &rec.name) {
            Ok(_) => {
                return Err(OceanError::AlreadyExists(format!("branch '{}'", rec.name)));
            }
            Err(OceanError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }
        self.insert_branch_with_conn(&mut conn, rec)
    }

    fn insert_branch_with_conn(&self, conn: &mut PooledConn, rec: &BranchRecord) -> Result<()> {
        let sql = format!(
            "INSERT INTO {} (`name`, `db_name`, `parent_branch`, `created_at_ms`) \
             VALUES (?, ?, ?, ?)",
            self.branches_table()
        );
        match conn.exec_drop(
            sql.as_str(),
            (
                rec.name.as_str(),
                rec.db_name.as_str(),
                rec.parent_branch.as_deref(),
                rec.created_at_ms,
            ),
        ) {
            Ok(()) => Ok(()),
            Err(err) if is_duplicate_key_error(&err) => {
                Err(OceanError::AlreadyExists(format!("branch '{}'", rec.name)))
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Fork `src_name` into a new branch `dst_name`.
    ///
    /// Uses OceanBase `FORK DATABASE` when available (waiting for the async
    /// fork DDL tasks and data readiness) and transparently falls back to a
    /// consistent-snapshot copy on servers without `FORK DATABASE` support.
    pub fn fork_branch(&self, src_name: &str, dst_name: &str) -> Result<ForkResult> {
        self.ensure_once()?;
        validate_branch_name(src_name)?;
        validate_branch_name(dst_name)?;
        if src_name == dst_name {
            return Err(OceanError::InvalidArg(
                "source and destination branches must differ".to_string(),
            ));
        }
        let dst_db = Self::db_name_for_branch(&self.cfg, dst_name)?;
        let src = self.get_branch(src_name)?;
        match self.get_branch(dst_name) {
            Ok(_) => {
                return Err(OceanError::AlreadyExists(format!("branch '{}'", dst_name)));
            }
            Err(OceanError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }

        let started = Instant::now();
        let (mode, _) = fork::fork_database(&self.pool, &self.cfg, &src.db_name, &dst_db)?;
        let elapsed_ms = started.elapsed().as_millis();

        let record = BranchRecord {
            name: dst_name.to_string(),
            db_name: dst_db.clone(),
            parent_branch: Some(src.name.clone()),
            created_at_ms: now_ms(),
        };
        let insert_result = match self.pool.get_conn() {
            Ok(mut conn) => self.insert_branch_with_conn(&mut conn, &record),
            Err(err) => Err(err.into()),
        };
        if let Err(err) = insert_result {
            // Best-effort cleanup of the destination database if metadata insertion failed.
            if !matches!(err, OceanError::AlreadyExists(_)) {
                if let Ok(mut conn) = self.pool.get_conn() {
                    let _ = conn.query_drop("SET SESSION recyclebin = OFF");
                    let _ = conn
                        .query_drop(format!("DROP DATABASE IF EXISTS {}", quote_ident(&dst_db)));
                }
            }
            return Err(err);
        }
        Ok(ForkResult {
            branch: record,
            mode,
            elapsed_ms,
        })
    }

    /// Drop a branch: physically drop its database and remove its metadata row.
    pub fn drop_branch(&self, name: &str) -> Result<()> {
        self.ensure_once()?;
        let record = self.get_branch(name)?;
        let mut conn = self.pool.get_conn()?;
        // Best-effort: OceanBase supports `recyclebin`; MySQL/MariaDB do not.
        let _ = conn.query_drop("SET SESSION recyclebin = OFF");
        conn.query_drop(format!(
            "DROP DATABASE IF EXISTS {}",
            quote_ident(&record.db_name)
        ))?;
        let sql = format!("DELETE FROM {} WHERE `name` = ?", self.branches_table());
        conn.exec_drop(sql.as_str(), (name,))?;
        Ok(())
    }

    /// Compute the deterministic database name for a branch.
    ///
    /// Simple lowercase names map to `{prefix}_{name}` for readability; any
    /// other name is sanitized and suffixed with a stable 64-bit hash so that
    /// distinct branch names never collide on the same database.
    pub fn db_name_for_branch(cfg: &OceanConfig, name: &str) -> Result<String> {
        validate_branch_name(name)?;
        let prefix = {
            let trimmed = cfg.db_prefix.trim();
            if trimmed.is_empty() {
                "oceanfs"
            } else {
                trimmed
            }
        };
        let simple = name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        let candidate = if simple {
            format!("{}_{}", prefix, name)
        } else {
            let sanitized: String = name
                .chars()
                .map(|ch| {
                    if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' {
                        ch
                    } else {
                        '_'
                    }
                })
                .collect();
            let suffix = format!("_{:016x}", fnv1a64(name.as_bytes()));
            let reserved = prefix.len() + 1 + suffix.len();
            let max_base = 64usize.saturating_sub(reserved);
            let truncated: String = sanitized.chars().take(max_base).collect();
            format!("{}_{}{}", prefix, truncated, suffix)
        };
        if candidate.len() > 64 {
            return Err(OceanError::InvalidArg(format!(
                "branch name '{}' is too long to form a database name",
                name
            )));
        }
        if candidate == cfg.meta_db_name() {
            return Err(OceanError::InvalidArg(format!(
                "branch name '{}' conflicts with the metadata database",
                name
            )));
        }
        Ok(candidate)
    }
}

enum MetaBackend {
    Cow(crate::db::cow::CowClient),
    ForkDb(ForkMetaClient),
}

/// Storage-mode dispatching metadata client.
///
/// In `cow` mode this drives the single-database copy-on-write engine; in
/// `fork-db` mode it drives the OceanSeek `FORK DATABASE` engine.
pub struct MetaClient {
    backend: MetaBackend,
}

impl MetaClient {
    /// Connect using the storage mode selected in `cfg`.
    pub fn connect(cfg: &OceanConfig) -> Result<Self> {
        let backend = match cfg.storage_mode {
            StorageMode::Cow => MetaBackend::Cow(crate::db::cow::CowClient::connect(cfg)?),
            StorageMode::ForkDb => MetaBackend::ForkDb(ForkMetaClient::connect(cfg)?),
        };
        Ok(Self { backend })
    }

    /// Create the metadata schema if absent.
    pub fn ensure_meta_schema(&self) -> Result<()> {
        match &self.backend {
            MetaBackend::Cow(client) => client.ensure_meta_schema(),
            MetaBackend::ForkDb(client) => client.ensure_meta_schema(),
        }
    }

    /// List all branches ordered by creation time.
    pub fn list_branches(&self) -> Result<Vec<BranchRecord>> {
        match &self.backend {
            MetaBackend::Cow(client) => client.list_branches(),
            MetaBackend::ForkDb(client) => client.list_branches(),
        }
    }

    /// Fetch a single branch record by name.
    pub fn get_branch(&self, name: &str) -> Result<BranchRecord> {
        match &self.backend {
            MetaBackend::Cow(client) => client.get_branch(name),
            MetaBackend::ForkDb(client) => client.get_branch(name),
        }
    }

    /// Create the metadata record for a new branch to be populated by import.
    pub fn create_branch_for_import(&self, name: &str) -> Result<BranchRecord> {
        match &self.backend {
            MetaBackend::Cow(client) => client.create_branch_for_import(name),
            MetaBackend::ForkDb(client) => client.create_branch_for_import(name),
        }
    }

    /// Insert an externally prepared branch metadata record.
    pub fn register_branch(&self, rec: &BranchRecord) -> Result<()> {
        match &self.backend {
            MetaBackend::Cow(client) => client.register_branch(rec),
            MetaBackend::ForkDb(client) => client.register_branch(rec),
        }
    }

    /// Fork `src_name` into a new branch `dst_name`.
    pub fn fork_branch(&self, src_name: &str, dst_name: &str) -> Result<ForkResult> {
        match &self.backend {
            MetaBackend::Cow(client) => client.fork_branch(src_name, dst_name),
            MetaBackend::ForkDb(client) => client.fork_branch(src_name, dst_name),
        }
    }

    /// Drop a branch and its data.
    pub fn drop_branch(&self, name: &str) -> Result<()> {
        match &self.backend {
            MetaBackend::Cow(client) => client.drop_branch(name),
            MetaBackend::ForkDb(client) => client.drop_branch(name),
        }
    }

    /// Compute the deterministic database name for a branch in `fork-db` mode.
    pub fn db_name_for_branch(cfg: &OceanConfig, name: &str) -> Result<String> {
        ForkMetaClient::db_name_for_branch(cfg, name)
    }
}

pub(crate) fn validate_branch_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(OceanError::InvalidArg(
            "branch name must not be empty".to_string(),
        ));
    }
    if name.len() > 128 {
        return Err(OceanError::InvalidArg(
            "branch name is too long (max 128 bytes)".to_string(),
        ));
    }
    if name
        .bytes()
        .any(|b| b == 0 || b < 0x20 || b == 0x7f || b == b'`')
    {
        return Err(OceanError::InvalidArg(
            "branch name contains invalid characters".to_string(),
        ));
    }
    Ok(())
}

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

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn test_cfg() -> OceanConfig {
        OceanConfig {
            host: "127.0.0.1".to_string(),
            port: 2881,
            user: "root".to_string(),
            password: String::new(),
            db_prefix: "oceanfs".to_string(),
            database: "oceanfs".to_string(),
            storage_mode: StorageMode::Cow,
            state_dir: PathBuf::from("/tmp"),
            lob_inrow_threshold: 8192,
            lob_intable_threshold: 65536,
            import_workers: 2,
            pool_max_conns: 4,
        }
    }

    #[test]
    fn simple_branch_names_map_to_readable_db_names() {
        let cfg = test_cfg();
        assert_eq!(
            MetaClient::db_name_for_branch(&cfg, "main").unwrap(),
            "oceanfs_main"
        );
        assert_eq!(
            MetaClient::db_name_for_branch(&cfg, "branch_2").unwrap(),
            "oceanfs_branch_2"
        );
    }

    #[test]
    fn special_branch_names_are_sanitized_and_collision_free() {
        let cfg = test_cfg();
        let a = MetaClient::db_name_for_branch(&cfg, "feature-x").unwrap();
        let b = MetaClient::db_name_for_branch(&cfg, "feature_x").unwrap();
        let c = MetaClient::db_name_for_branch(&cfg, "Feature-X").unwrap();
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_ne!(b, c);
        assert_eq!(b, "oceanfs_feature_x");
        assert!(a.starts_with("oceanfs_feature_x_"));
        assert!(a.len() <= 64);
        // Deterministic.
        assert_eq!(
            a,
            MetaClient::db_name_for_branch(&cfg, "feature-x").unwrap()
        );
        // Only valid identifier characters in the generated names.
        for name in [&a, &b, &c] {
            assert!(name
                .bytes()
                .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'_'));
        }
    }

    #[test]
    fn branch_names_are_validated() {
        let cfg = test_cfg();
        assert!(MetaClient::db_name_for_branch(&cfg, "").is_err());
        assert!(MetaClient::db_name_for_branch(&cfg, "bad\nname").is_err());
        assert!(MetaClient::db_name_for_branch(&cfg, "meta").is_err());
        let long = "a".repeat(120);
        assert!(MetaClient::db_name_for_branch(&cfg, &long).is_err());
    }

    #[test]
    fn custom_prefix_is_used() {
        let mut cfg = test_cfg();
        cfg.db_prefix = "demo".to_string();
        assert_eq!(
            MetaClient::db_name_for_branch(&cfg, "main").unwrap(),
            "demo_main"
        );
        assert_eq!(cfg.meta_db_name(), "demo_meta");
    }

    #[test]
    fn branch_record_serde_roundtrip() {
        let rec = BranchRecord {
            name: "trial".to_string(),
            db_name: "oceanfs_trial".to_string(),
            parent_branch: Some("main".to_string()),
            created_at_ms: 1234567890,
        };
        let json = serde_json::to_string(&rec).unwrap();
        let back: BranchRecord = serde_json::from_str(&json).unwrap();
        assert_eq!(back.name, rec.name);
        assert_eq!(back.db_name, rec.db_name);
        assert_eq!(back.parent_branch, rec.parent_branch);
        assert_eq!(back.created_at_ms, rec.created_at_ms);
    }
}
