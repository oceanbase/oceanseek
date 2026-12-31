//! Configuration for OceanFS loaded from environment variables.

use std::env;
use std::path::PathBuf;

/// Size of a single `file_chunks` row (1 MiB).
pub const CHUNK_SIZE: usize = 1024 * 1024;

/// Default in-row LOB threshold (8 KiB).
pub const DEFAULT_LOB_INROW_THRESHOLD: u64 = 8192;

/// Default in-table LOB threshold (64 KiB).
pub const DEFAULT_LOB_INTABLE_THRESHOLD: u64 = 65536;

/// Storage engine selected for OceanFS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageMode {
    /// Single-database copy-on-write engine (default).
    Cow,
    /// OceanSeek `FORK DATABASE` engine (one database per branch).
    ForkDb,
}

impl StorageMode {
    /// Canonical CLI/env string for this mode.
    pub fn as_str(self) -> &'static str {
        match self {
            StorageMode::Cow => "cow",
            StorageMode::ForkDb => "fork-db",
        }
    }

    /// Parse a storage mode string; returns `None` for unknown values.
    pub fn from_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "cow" | "single-db-cow" => Some(StorageMode::Cow),
            "fork-db" | "fork_db" | "forkdb" => Some(StorageMode::ForkDb),
            _ => None,
        }
    }
}

impl Default for StorageMode {
    fn default() -> Self {
        StorageMode::Cow
    }
}

impl std::str::FromStr for StorageMode {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        StorageMode::from_str(value).ok_or_else(|| {
            format!(
                "unknown storage mode '{}' (expected 'cow' or 'fork-db')",
                value
            )
        })
    }
}

/// Runtime configuration for OceanFS.
#[derive(Debug, Clone)]
pub struct OceanConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub db_prefix: String,
    pub database: String,
    pub storage_mode: StorageMode,
    pub state_dir: PathBuf,
    pub lob_inrow_threshold: u64,
    pub lob_intable_threshold: u64,
    pub import_workers: usize,
    pub pool_max_conns: usize,
}

impl OceanConfig {
    /// Build a configuration from `OCEANFS_*` environment variables.
    pub fn from_env() -> Self {
        let host = env_nonempty("OCEANFS_HOST").unwrap_or_else(|| "127.0.0.1".to_string());
        let port = env_parse::<u16>("OCEANFS_PORT").unwrap_or(2881);
        let user = env_nonempty("OCEANFS_USER").unwrap_or_else(|| "root".to_string());
        let password = env::var("OCEANFS_PASSWORD").unwrap_or_default();
        let db_prefix = env_nonempty("OCEANFS_DB_PREFIX").unwrap_or_else(|| "oceanfs".to_string());
        let database = env_nonempty("OCEANFS_DATABASE")
            .or_else(|| env_nonempty("OCEANFS_DB"))
            .unwrap_or_else(|| "oceanfs".to_string());
        let storage_mode = env_nonempty("OCEANFS_STORAGE_MODE")
            .and_then(|value| StorageMode::from_str(&value))
            .unwrap_or(StorageMode::Cow);
        let state_dir = env::var_os("OCEANFS_STATE_DIR")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(default_state_dir);
        let lob_inrow_threshold =
            env_parse::<u64>("OCEANFS_LOB_INROW_THRESHOLD").unwrap_or(DEFAULT_LOB_INROW_THRESHOLD);
        let lob_intable_threshold = env_parse::<u64>("OCEANFS_LOB_INTABLE_THRESHOLD")
            .unwrap_or(DEFAULT_LOB_INTABLE_THRESHOLD);
        let import_workers = env_parse::<usize>("OCEANFS_IMPORT_WORKERS")
            .filter(|value| *value > 0)
            .unwrap_or_else(default_import_workers);
        let pool_max_conns = env_parse::<usize>("OCEANFS_POOL_MAX_CONNS")
            .filter(|value| *value > 0)
            .unwrap_or(16);

        Self {
            host,
            port,
            user,
            password,
            db_prefix,
            database,
            storage_mode,
            state_dir,
            lob_inrow_threshold,
            lob_intable_threshold,
            import_workers,
            pool_max_conns,
        }
    }

    /// Name of the metadata database shared by all branches.
    pub fn meta_db_name(&self) -> String {
        format!("{}_meta", self.db_prefix)
    }
}

fn env_nonempty(key: &str) -> Option<String> {
    env::var(key).ok().filter(|value| !value.is_empty())
}

fn env_parse<T: std::str::FromStr>(key: &str) -> Option<T> {
    env::var(key).ok()?.trim().parse::<T>().ok()
}

fn default_state_dir() -> PathBuf {
    if let Some(dir) = env::var_os("XDG_RUNTIME_DIR") {
        if !dir.is_empty() {
            return PathBuf::from(dir).join("oceanfs");
        }
    }
    // SAFETY: geteuid is always safe to call and has no preconditions.
    let uid = unsafe { libc::geteuid() };
    PathBuf::from(format!("/tmp/oceanfs-{}", uid))
}

fn default_import_workers() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get().clamp(2, 8))
        .unwrap_or(4)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    const KEYS: [&str; 14] = [
        "OCEANFS_HOST",
        "OCEANFS_PORT",
        "OCEANFS_USER",
        "OCEANFS_PASSWORD",
        "OCEANFS_DB_PREFIX",
        "OCEANFS_DATABASE",
        "OCEANFS_DB",
        "OCEANFS_STORAGE_MODE",
        "OCEANFS_STATE_DIR",
        "OCEANFS_LOB_INROW_THRESHOLD",
        "OCEANFS_LOB_INTABLE_THRESHOLD",
        "OCEANFS_IMPORT_WORKERS",
        "OCEANFS_POOL_MAX_CONNS",
        "XDG_RUNTIME_DIR",
    ];

    struct EnvRestore {
        saved: Vec<(&'static str, Option<OsString>)>,
    }

    impl EnvRestore {
        fn capture() -> Self {
            let saved = KEYS
                .iter()
                .map(|key| (*key, std::env::var_os(key)))
                .collect();
            Self { saved }
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (key, value) in &self.saved {
                match value {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
        }
    }

    fn clear_keys() {
        for key in KEYS {
            std::env::remove_var(key);
        }
    }

    #[test]
    fn defaults_match_contract() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = EnvRestore::capture();
        clear_keys();

        let cfg = OceanConfig::from_env();
        assert_eq!(cfg.host, "127.0.0.1");
        assert_eq!(cfg.port, 2881);
        assert_eq!(cfg.user, "root");
        assert_eq!(cfg.password, "");
        assert_eq!(cfg.db_prefix, "oceanfs");
        assert_eq!(cfg.meta_db_name(), "oceanfs_meta");
        assert_eq!(cfg.database, "oceanfs");
        assert_eq!(cfg.storage_mode, StorageMode::Cow);
        assert_eq!(cfg.lob_inrow_threshold, DEFAULT_LOB_INROW_THRESHOLD);
        assert_eq!(cfg.lob_intable_threshold, DEFAULT_LOB_INTABLE_THRESHOLD);
        assert_eq!(cfg.import_workers, default_import_workers());
        assert_eq!(cfg.pool_max_conns, 16);
        // With XDG_RUNTIME_DIR unset the state dir falls back to /tmp/oceanfs-<uid>.
        let uid = unsafe { libc::geteuid() };
        assert_eq!(
            cfg.state_dir,
            PathBuf::from(format!("/tmp/oceanfs-{}", uid))
        );
        assert_eq!(CHUNK_SIZE, 1024 * 1024);
    }

    #[test]
    fn env_overrides_are_parsed() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = EnvRestore::capture();
        clear_keys();

        std::env::set_var("OCEANFS_HOST", "db.example");
        std::env::set_var("OCEANFS_PORT", "3307");
        std::env::set_var("OCEANFS_USER", "alice");
        std::env::set_var("OCEANFS_PASSWORD", "s3cr3t");
        std::env::set_var("OCEANFS_DB_PREFIX", "testfs");
        std::env::set_var("OCEANFS_DATABASE", "ofs_single");
        std::env::set_var("OCEANFS_STORAGE_MODE", "fork-db");
        std::env::set_var("OCEANFS_STATE_DIR", "/var/tmp/oceanfs-state");
        std::env::set_var("OCEANFS_LOB_INROW_THRESHOLD", "4096");
        std::env::set_var("OCEANFS_LOB_INTABLE_THRESHOLD", "131072");
        std::env::set_var("OCEANFS_IMPORT_WORKERS", "3");
        std::env::set_var("OCEANFS_POOL_MAX_CONNS", "7");

        let cfg = OceanConfig::from_env();
        assert_eq!(cfg.host, "db.example");
        assert_eq!(cfg.port, 3307);
        assert_eq!(cfg.user, "alice");
        assert_eq!(cfg.password, "s3cr3t");
        assert_eq!(cfg.db_prefix, "testfs");
        assert_eq!(cfg.meta_db_name(), "testfs_meta");
        assert_eq!(cfg.database, "ofs_single");
        assert_eq!(cfg.storage_mode, StorageMode::ForkDb);
        assert_eq!(cfg.state_dir, PathBuf::from("/var/tmp/oceanfs-state"));
        assert_eq!(cfg.lob_inrow_threshold, 4096);
        assert_eq!(cfg.lob_intable_threshold, 131072);
        assert_eq!(cfg.import_workers, 3);
        assert_eq!(cfg.pool_max_conns, 7);
    }

    #[test]
    fn xdg_runtime_dir_is_used_for_state_dir() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = EnvRestore::capture();
        clear_keys();

        std::env::set_var("XDG_RUNTIME_DIR", "/run/user/1234");
        let cfg = OceanConfig::from_env();
        assert_eq!(cfg.state_dir, PathBuf::from("/run/user/1234/oceanfs"));

        std::env::set_var("XDG_RUNTIME_DIR", "");
        let cfg = OceanConfig::from_env();
        let uid = unsafe { libc::geteuid() };
        assert_eq!(
            cfg.state_dir,
            PathBuf::from(format!("/tmp/oceanfs-{}", uid))
        );
    }

    #[test]
    fn invalid_numeric_env_falls_back_to_default() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = EnvRestore::capture();
        clear_keys();

        std::env::set_var("OCEANFS_PORT", "not-a-port");
        std::env::set_var("OCEANFS_POOL_MAX_CONNS", "0");
        std::env::set_var("OCEANFS_IMPORT_WORKERS", "0");
        let cfg = OceanConfig::from_env();
        assert_eq!(cfg.port, 2881);
        assert_eq!(cfg.pool_max_conns, 16);
        assert_eq!(cfg.import_workers, default_import_workers());
    }

    #[test]
    fn database_env_fallbacks_and_storage_mode_parsing() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = EnvRestore::capture();
        clear_keys();

        std::env::set_var("OCEANFS_DB", "fallback_db");
        let cfg = OceanConfig::from_env();
        assert_eq!(cfg.database, "fallback_db");
        assert_eq!(cfg.storage_mode, StorageMode::Cow);

        std::env::set_var("OCEANFS_DATABASE", "primary_db");
        std::env::set_var("OCEANFS_STORAGE_MODE", "FORK-DB");
        let cfg = OceanConfig::from_env();
        assert_eq!(cfg.database, "primary_db");
        assert_eq!(cfg.storage_mode, StorageMode::ForkDb);

        std::env::set_var("OCEANFS_STORAGE_MODE", "bogus");
        let cfg = OceanConfig::from_env();
        assert_eq!(cfg.storage_mode, StorageMode::Cow);

        assert_eq!(StorageMode::Cow.as_str(), "cow");
        assert_eq!(StorageMode::ForkDb.as_str(), "fork-db");
        assert_eq!(StorageMode::from_str("cow"), Some(StorageMode::Cow));
        assert_eq!(StorageMode::from_str("fork-db"), Some(StorageMode::ForkDb));
        assert_eq!(StorageMode::from_str("nope"), None);
        assert_eq!(
            "fork-db".parse::<StorageMode>().unwrap(),
            StorageMode::ForkDb
        );
    }
}
