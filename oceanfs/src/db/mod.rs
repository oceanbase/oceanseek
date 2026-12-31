//! Database layer for OceanFS: branch metadata, `FORK DATABASE` orchestration
//! and per-branch inode/dentry/chunk storage.

pub mod cow;
pub mod fork;
pub mod meta;
pub mod store;

pub use meta::{BranchRecord, ForkResult, MetaClient};
pub use store::{DirEntry, ImportStats, InodeAttr, ROOT_INO};

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mysql::prelude::FromRow;
use mysql::{OptsBuilder, PoolConstraints, PoolOpts};

use crate::config::{OceanConfig, StorageMode};
use crate::db::cow::CowBranchStore;
use crate::db::store::BranchStore as ForkBranchStore;
use crate::error::{OceanError, Result};

/// Storage-mode dispatching per-branch store.
#[derive(Clone)]
pub struct BranchStore {
    inner: BranchStoreInner,
}

#[derive(Clone)]
enum BranchStoreInner {
    Cow(CowBranchStore),
    ForkDb(ForkBranchStore),
}

impl BranchStore {
    /// Connect to `db_name` (fork-db mode) or branch name (cow mode).
    pub fn connect(cfg: &OceanConfig, db_name: &str) -> Result<Self> {
        let inner = match cfg.storage_mode {
            StorageMode::Cow => BranchStoreInner::Cow(CowBranchStore::connect(cfg, db_name)?),
            StorageMode::ForkDb => {
                BranchStoreInner::ForkDb(ForkBranchStore::connect(cfg, db_name)?)
            }
        };
        Ok(Self { inner })
    }

    /// Connect to the branch described by `rec`, selecting the engine from
    /// `cfg.storage_mode`.
    pub fn connect_branch(cfg: &OceanConfig, rec: &crate::db::BranchRecord) -> Result<Self> {
        let inner = match cfg.storage_mode {
            StorageMode::Cow => BranchStoreInner::Cow(CowBranchStore::connect(cfg, &rec.name)?),
            StorageMode::ForkDb => {
                BranchStoreInner::ForkDb(ForkBranchStore::connect(cfg, &rec.db_name)?)
            }
        };
        Ok(Self { inner })
    }

    pub fn import_directory(
        &self,
        src_dir: &std::path::Path,
        workers: usize,
    ) -> Result<ImportStats> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.import_directory(src_dir, workers),
            BranchStoreInner::ForkDb(store) => store.import_directory(src_dir, workers),
        }
    }

    pub fn get_inode(&self, ino: u64) -> Result<InodeAttr> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.get_inode(ino),
            BranchStoreInner::ForkDb(store) => store.get_inode(ino),
        }
    }

    pub fn lookup(&self, parent: u64, name: &[u8]) -> Result<InodeAttr> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.lookup(parent, name),
            BranchStoreInner::ForkDb(store) => store.lookup(parent, name),
        }
    }

    pub fn readdir(&self, parent: u64) -> Result<Vec<DirEntry>> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.readdir(parent),
            BranchStoreInner::ForkDb(store) => store.readdir(parent),
        }
    }

    pub fn create_file(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.create_file(parent, name, mode, uid, gid),
            BranchStoreInner::ForkDb(store) => store.create_file(parent, name, mode, uid, gid),
        }
    }

    pub fn mkdir(
        &self,
        parent: u64,
        name: &[u8],
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.mkdir(parent, name, mode, uid, gid),
            BranchStoreInner::ForkDb(store) => store.mkdir(parent, name, mode, uid, gid),
        }
    }

    pub fn symlink(
        &self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.symlink(parent, name, target, uid, gid),
            BranchStoreInner::ForkDb(store) => store.symlink(parent, name, target, uid, gid),
        }
    }

    pub fn link(&self, ino: u64, newparent: u64, newname: &[u8]) -> Result<InodeAttr> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.link(ino, newparent, newname),
            BranchStoreInner::ForkDb(store) => store.link(ino, newparent, newname),
        }
    }

    pub fn unlink(&self, parent: u64, name: &[u8]) -> Result<()> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.unlink(parent, name),
            BranchStoreInner::ForkDb(store) => store.unlink(parent, name),
        }
    }

    pub fn rmdir(&self, parent: u64, name: &[u8]) -> Result<()> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.rmdir(parent, name),
            BranchStoreInner::ForkDb(store) => store.rmdir(parent, name),
        }
    }

    pub fn rename(
        &self,
        parent: u64,
        name: &[u8],
        newparent: u64,
        newname: &[u8],
        flags: u32,
    ) -> Result<()> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.rename(parent, name, newparent, newname, flags),
            BranchStoreInner::ForkDb(store) => {
                store.rename(parent, name, newparent, newname, flags)
            }
        }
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
        match &self.inner {
            BranchStoreInner::Cow(store) => {
                store.setattr(ino, mode, uid, gid, size, atime_ns, mtime_ns)
            }
            BranchStoreInner::ForkDb(store) => {
                store.setattr(ino, mode, uid, gid, size, atime_ns, mtime_ns)
            }
        }
    }

    pub fn read_range(&self, ino: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.read_range(ino, offset, size),
            BranchStoreInner::ForkDb(store) => store.read_range(ino, offset, size),
        }
    }

    pub fn write_at(&self, ino: u64, offset: u64, data: &[u8]) -> Result<usize> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.write_at(ino, offset, data),
            BranchStoreInner::ForkDb(store) => store.write_at(ino, offset, data),
        }
    }

    pub fn statfs_counts(&self) -> Result<(u64, u64)> {
        match &self.inner {
            BranchStoreInner::Cow(store) => store.statfs_counts(),
            BranchStoreInner::ForkDb(store) => store.statfs_counts(),
        }
    }
}

/// Quote a MySQL/OceanBase identifier with backticks.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Extract the server error code from a `mysql::Error`, if any.
pub(crate) fn mysql_error_code(err: &mysql::Error) -> Option<u16> {
    match err {
        mysql::Error::MySqlError(err) => Some(err.code),
        _ => None,
    }
}

/// Duplicate key / unique constraint violation (ER_DUP_ENTRY).
pub(crate) fn is_duplicate_key_error(err: &mysql::Error) -> bool {
    mysql_error_code(err) == Some(1062)
}

/// Errors that indicate that a table/column is not present yet (or is absent
/// on a non-OceanBase server), used by `BranchStore::connect` to decide
/// whether schema initialization is required.
pub(crate) fn is_missing_table_error(err: &mysql::Error) -> bool {
    matches!(mysql_error_code(err), Some(1146) | Some(1054))
}

/// Build connection options honoring pool limits, timeouts and TCP transport.
pub(crate) fn make_opts(cfg: &OceanConfig, db_name: Option<&str>) -> OptsBuilder {
    let max_conns = cfg.pool_max_conns.max(1);
    let constraints = PoolConstraints::new(1, max_conns).unwrap_or(PoolConstraints::DEFAULT);
    let pool_opts = PoolOpts::new()
        .with_constraints(constraints)
        .with_reset_connection(false)
        .with_check_health(false);
    let mut builder = OptsBuilder::new()
        .ip_or_hostname(Some(cfg.host.clone()))
        .tcp_port(cfg.port)
        .user(Some(cfg.user.clone()))
        .pass(Some(cfg.password.clone()))
        .prefer_socket(false)
        .tcp_connect_timeout(Some(Duration::from_secs(5)))
        .read_timeout(Some(Duration::from_secs(300)))
        .write_timeout(Some(Duration::from_secs(300)))
        .pool_opts(Some(pool_opts));
    if let Some(db) = db_name {
        builder = builder.db_name(Some(db.to_string()));
    }
    builder
}

/// Create a MySQL connection pool for the given configuration.
pub(crate) fn make_pool(cfg: &OceanConfig, db_name: Option<&str>) -> Result<mysql::Pool> {
    mysql::Pool::new(make_opts(cfg, db_name)).map_err(OceanError::from)
}

/// Decode an optional row without panicking on unexpected column types.
pub(crate) fn decode_opt<T: FromRow>(
    row: Option<std::result::Result<T, mysql::FromRowError>>,
    context: &str,
) -> Result<Option<T>> {
    match row {
        None => Ok(None),
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(err)) => Err(OceanError::Db(format!(
            "{context}: row decode error: {err}"
        ))),
    }
}

/// Decode one row without panicking on unexpected column types.
pub(crate) fn decode_row<T: FromRow>(row: mysql::Row, context: &str) -> Result<T> {
    mysql::from_row_opt(row)
        .map_err(|err| OceanError::Db(format!("{context}: row decode error: {err}")))
}

/// Current unix time in nanoseconds.
pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Current unix time in milliseconds.
pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::BranchStore as Store;
    use mysql::prelude::Queryable;
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;

    #[test]
    fn quote_ident_escapes_backticks() {
        assert_eq!(quote_ident("oceanfs_main"), "`oceanfs_main`");
        assert_eq!(quote_ident("weird`name"), "`weird``name`");
    }

    #[test]
    fn time_helpers_are_positive() {
        assert!(now_ns() > 1_600_000_000_000_000_000);
        assert!(now_ms() > 1_600_000_000_000);
    }

    struct TestDir {
        path: PathBuf,
    }

    impl TestDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "oceanfs-it-{}-{}-{}",
                tag,
                std::process::id(),
                now_ns()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn run_meta_store_lifecycle(cfg: &OceanConfig) {
        let cow = cfg.storage_mode == StorageMode::Cow;

        // ---- metadata schema ----
        let meta = MetaClient::connect(&cfg).unwrap();
        meta.ensure_meta_schema().unwrap();
        assert!(meta.list_branches().unwrap().is_empty());
        assert!(matches!(
            meta.get_branch("main"),
            Err(OceanError::NotFound(_))
        ));
        let manual_db = if cow {
            cfg.database.clone()
        } else {
            format!("{}_manual", cfg.db_prefix)
        };
        let manual = BranchRecord {
            name: "manual".to_string(),
            db_name: manual_db.clone(),
            parent_branch: None,
            created_at_ms: now_ms(),
        };
        meta.register_branch(&manual).unwrap();
        let manual_found = meta.get_branch("manual").unwrap();
        if cow {
            assert_eq!(manual_found.db_name, cfg.database);
        } else {
            assert_eq!(manual_found.db_name, manual_db);
        }
        assert!(matches!(
            meta.register_branch(&manual),
            Err(OceanError::AlreadyExists(_))
        ));
        meta.drop_branch("manual").unwrap();
        assert!(matches!(
            meta.drop_branch("manual"),
            Err(OceanError::NotFound(_))
        ));

        // ---- source tree ----
        let tmp = TestDir::new("src");
        let src = tmp.path.join("input");
        fs::create_dir_all(src.join("dir/sub")).unwrap();
        fs::create_dir_all(src.join("empty-dir")).unwrap();
        fs::write(src.join("readme.md"), b"hello oceanfs\n").unwrap();
        fs::write(src.join("empty"), b"").unwrap();
        fs::write(src.join("weird name.txt"), b"spaces").unwrap();
        let expected_bin: Vec<u8> = (0..1_500_000usize)
            .map(|i| ((i.wrapping_mul(31).wrapping_add(7)) % 256) as u8)
            .collect();
        fs::write(src.join("bin.dat"), &expected_bin).unwrap();
        fs::write(src.join("dir/sub/deep.txt"), b"deep").unwrap();
        symlink("../readme.md", src.join("dir/link")).unwrap();
        fs::create_dir_all(src.join("many")).unwrap();
        let mut many_bytes = 0u64;
        for i in 0..300u32 {
            let content = format!("v{}", i);
            many_bytes += content.len() as u64;
            fs::write(src.join("many").join(format!("f{:03}.txt", i)), content).unwrap();
        }
        let expected_large: Vec<u8> = (0..4_500_000usize)
            .map(|i| ((i.wrapping_mul(131).wrapping_add(17)) % 256) as u8)
            .collect();
        fs::write(src.join("large.bin"), &expected_large).unwrap();

        // ---- import ----
        let main_rec = meta.create_branch_for_import("main").unwrap();
        assert_eq!(main_rec.name, "main");
        assert!(main_rec.parent_branch.is_none());
        if cow {
            assert_eq!(main_rec.db_name, cfg.database);
        } else {
            assert_eq!(main_rec.db_name, format!("{}_main", cfg.db_prefix));
        }
        let main_store = Store::connect_branch(&cfg, &main_rec).unwrap();
        let stats = main_store.import_directory(&src, 4).unwrap();
        assert_eq!(stats.files, 306);
        assert_eq!(stats.dirs, 5); // input root, dir, dir/sub, empty-dir, many
        assert_eq!(stats.symlinks, 1);
        assert_eq!(
            stats.total_bytes,
            14 + 0 + 6 + 1_500_000 + 4 + many_bytes + 4_500_000
        );

        // ---- imported tree checks ----
        let root = main_store.get_inode(ROOT_INO).unwrap();
        assert_eq!(root.mode & 0o170000, libc::S_IFDIR as u32);
        assert_eq!(root.ino, ROOT_INO);
        assert_eq!(root.nlink, 5); // 2 + dir + empty-dir + many

        let readme = main_store.lookup(ROOT_INO, b"readme.md").unwrap();
        assert_eq!(readme.mode & 0o170000, libc::S_IFREG as u32);
        assert_eq!(readme.size, 14);
        assert_eq!(
            main_store.read_range(readme.ino, 0, 100).unwrap(),
            b"hello oceanfs\n"
        );
        assert_eq!(
            main_store.read_range(readme.ino, 6, 8).unwrap(),
            b"oceanfs\n"
        );

        let empty = main_store.lookup(ROOT_INO, b"empty").unwrap();
        assert_eq!(empty.size, 0);
        assert!(main_store.read_range(empty.ino, 0, 100).unwrap().is_empty());

        let bin = main_store.lookup(ROOT_INO, b"bin.dat").unwrap();
        assert_eq!(bin.size, expected_bin.len() as u64);
        let all = main_store.read_range(bin.ino, 0, u32::MAX).unwrap();
        assert_eq!(all, expected_bin);
        let large = main_store.lookup(ROOT_INO, b"large.bin").unwrap();
        assert_eq!(large.size, expected_large.len() as u64);
        assert_eq!(
            main_store.read_range(large.ino, 0, u32::MAX).unwrap(),
            expected_large
        );
        let many = main_store.lookup(ROOT_INO, b"many").unwrap();
        for (name, expected) in [
            (&b"f000.txt"[..], &b"v0"[..]),
            (&b"f127.txt"[..], &b"v127"[..]),
            (&b"f299.txt"[..], &b"v299"[..]),
        ] {
            let entry = main_store.lookup(many.ino, name).unwrap();
            assert_eq!(main_store.read_range(entry.ino, 0, 100).unwrap(), expected);
        }
        let tail = main_store.read_range(bin.ino, 1_048_570, 20).unwrap();
        assert_eq!(tail, expected_bin[1_048_570..1_048_590]);
        // Read beyond EOF clamps.
        let eof = main_store.read_range(bin.ino, 1_499_990, 100).unwrap();
        assert_eq!(eof, expected_bin[1_499_990..]);
        assert!(main_store
            .read_range(bin.ino, 2_000_000, 10)
            .unwrap()
            .is_empty());

        let dir = main_store.lookup(ROOT_INO, b"dir").unwrap();
        assert_eq!(dir.mode & 0o170000, libc::S_IFDIR as u32);
        assert_eq!(dir.nlink, 3);
        let sub = main_store.lookup(dir.ino, b"sub").unwrap();
        assert_eq!(sub.nlink, 2);
        let deep = main_store.lookup(sub.ino, b"deep.txt").unwrap();
        assert_eq!(main_store.read_range(deep.ino, 0, 10).unwrap(), b"deep");
        let link = main_store.lookup(dir.ino, b"link").unwrap();
        assert_eq!(link.mode & 0o170000, libc::S_IFLNK as u32);
        assert_eq!(link.symlink_target.as_deref(), Some(&b"../readme.md"[..]));
        assert_eq!(link.size, 12);

        let root_names: Vec<Vec<u8>> = main_store
            .readdir(ROOT_INO)
            .unwrap()
            .into_iter()
            .map(|entry| entry.name)
            .collect();
        assert_eq!(
            root_names,
            vec![
                b"bin.dat".to_vec(),
                b"dir".to_vec(),
                b"empty".to_vec(),
                b"empty-dir".to_vec(),
                b"large.bin".to_vec(),
                b"many".to_vec(),
                b"readme.md".to_vec(),
                b"weird name.txt".to_vec(),
            ]
        );
        assert!(matches!(
            main_store.lookup(readme.ino, b"child"),
            Err(OceanError::NotDir(_))
        ));
        assert!(matches!(
            main_store.readdir(readme.ino),
            Err(OceanError::NotDir(_))
        ));
        assert!(matches!(
            main_store.lookup(ROOT_INO, b"missing"),
            Err(OceanError::NotFound(_))
        ));

        // ---- direct mutations ----
        let work = main_store
            .mkdir(ROOT_INO, b"work", 0o755, 1000, 1000)
            .unwrap();
        assert_eq!(work.mode & 0o7777, 0o755);
        assert_eq!(root_nlink(&main_store), 6);
        assert!(matches!(
            main_store.mkdir(ROOT_INO, b"work", 0o755, 1000, 1000),
            Err(OceanError::AlreadyExists(_))
        ));

        let data = main_store
            .create_file(work.ino, b"data.bin", 0o644, 1000, 1000)
            .unwrap();
        assert_eq!(data.mode & 0o170000, libc::S_IFREG as u32);
        assert_eq!(data.nlink, 1);

        // 2.2 MiB write spanning chunks, then partial overwrite, then truncate.
        let big: Vec<u8> = (0..2_200_000usize)
            .map(|i| ((i.wrapping_mul(17).wrapping_add(3)) % 256) as u8)
            .collect();
        assert_eq!(main_store.write_at(data.ino, 0, &big).unwrap(), big.len());
        let attr = main_store.get_inode(data.ino).unwrap();
        assert_eq!(attr.size, big.len() as u64);
        assert_eq!(main_store.read_range(data.ino, 0, u32::MAX).unwrap(), big);

        // Partial overwrite in the middle of a chunk preserves surrounding bytes.
        main_store
            .write_at(data.ino, 500_000, &[0xAAu8; 123])
            .unwrap();
        let mut expected = big.clone();
        expected[500_000..500_123].fill(0xAA);
        assert_eq!(
            main_store.read_range(data.ino, 0, u32::MAX).unwrap(),
            expected
        );

        // Truncate to a non-chunk-aligned size: trailing chunks removed and
        // the partial last chunk is cut cleanly.
        let cut = 1_500_000u64;
        main_store
            .setattr(data.ino, None, None, None, Some(cut), None, None)
            .unwrap();
        assert_eq!(main_store.get_inode(data.ino).unwrap().size, cut);
        assert_eq!(
            main_store.read_range(data.ino, 0, u32::MAX).unwrap(),
            expected[..cut as usize]
        );
        // Extend sparsely and verify zeros.
        let extended = 3_000_000u64;
        main_store
            .setattr(data.ino, None, None, None, Some(extended), None, None)
            .unwrap();
        let sparse_tail = main_store
            .read_range(data.ino, cut, (extended - cut) as u32)
            .unwrap();
        assert_eq!(sparse_tail, vec![0u8; (extended - cut) as usize]);

        // Overwrite shorter content after truncation to zero (binary overwrite).
        main_store
            .setattr(data.ino, None, None, None, Some(0), None, None)
            .unwrap();
        assert_eq!(main_store.get_inode(data.ino).unwrap().size, 0);
        main_store.write_at(data.ino, 0, b"shorter").unwrap();
        assert_eq!(main_store.read_range(data.ino, 0, 100).unwrap(), b"shorter");

        // Mode/ownership/timestamps via setattr preserve the file type.
        let updated = main_store
            .setattr(
                data.ino,
                Some(0o600),
                Some(123),
                Some(456),
                None,
                Some(111),
                Some(222),
            )
            .unwrap();
        assert_eq!(updated.mode & 0o170000, libc::S_IFREG as u32);
        assert_eq!(updated.mode & 0o7777, 0o600);
        assert_eq!(updated.uid, 123);
        assert_eq!(updated.gid, 456);
        assert_eq!(updated.atime_ns, 111);
        assert_eq!(updated.mtime_ns, 222);

        // Hard links and unlink semantics.
        let linked = main_store.link(data.ino, work.ino, b"hardlink").unwrap();
        assert_eq!(linked.nlink, 2);
        let by_link = main_store.lookup(work.ino, b"hardlink").unwrap();
        assert_eq!(by_link.ino, data.ino);
        main_store.unlink(work.ino, b"hardlink").unwrap();
        assert_eq!(main_store.get_inode(data.ino).unwrap().nlink, 1);
        assert!(matches!(
            main_store.lookup(work.ino, b"hardlink"),
            Err(OceanError::NotFound(_))
        ));

        // Rename, rename-over, NOREPLACE, directory moves and EXCHANGE.
        main_store
            .create_file(work.ino, b"old.txt", 0o644, 1000, 1000)
            .unwrap();
        main_store
            .write_at(
                main_store.lookup(work.ino, b"old.txt").unwrap().ino,
                0,
                b"old",
            )
            .unwrap();
        main_store
            .rename(work.ino, b"old.txt", work.ino, b"new.txt", 0)
            .unwrap();
        assert!(main_store.lookup(work.ino, b"old.txt").is_err());
        assert_eq!(
            main_store
                .read_range(main_store.lookup(work.ino, b"new.txt").unwrap().ino, 0, 10)
                .unwrap(),
            b"old"
        );
        main_store
            .create_file(work.ino, b"other.txt", 0o644, 1000, 1000)
            .unwrap();
        main_store
            .write_at(
                main_store.lookup(work.ino, b"other.txt").unwrap().ino,
                0,
                b"other",
            )
            .unwrap();
        assert!(matches!(
            main_store.rename(work.ino, b"new.txt", work.ino, b"other.txt", 1),
            Err(OceanError::AlreadyExists(_))
        ));
        main_store
            .rename(work.ino, b"new.txt", work.ino, b"other.txt", 0)
            .unwrap();
        assert_eq!(
            main_store
                .read_range(
                    main_store.lookup(work.ino, b"other.txt").unwrap().ino,
                    0,
                    10
                )
                .unwrap(),
            b"old"
        );
        // Exchange two entries.
        main_store
            .rename(work.ino, b"other.txt", work.ino, b"data.bin", 2)
            .unwrap();
        assert_eq!(
            main_store
                .read_range(
                    main_store.lookup(work.ino, b"other.txt").unwrap().ino,
                    0,
                    10
                )
                .unwrap(),
            b"shorter"
        );
        let data_ino = main_store.lookup(work.ino, b"data.bin").unwrap().ino;
        assert_ne!(data_ino, data.ino);
        assert_eq!(main_store.read_range(data_ino, 0, 10).unwrap(), b"old");
        // Move directory across parents.
        main_store
            .rename(ROOT_INO, b"empty-dir", work.ino, b"moved-empty", 0)
            .unwrap();
        assert_eq!(
            main_store.lookup(work.ino, b"moved-empty").unwrap().mode & 0o170000,
            libc::S_IFDIR as u32
        );
        assert_eq!(root_nlink(&main_store), 5);

        // rmdir / unlink errors.
        assert!(matches!(
            main_store.rmdir(ROOT_INO, b"work"),
            Err(OceanError::NotEmpty(_))
        ));
        assert!(matches!(
            main_store.unlink(ROOT_INO, b"dir"),
            Err(OceanError::IsDir(_))
        ));
        assert!(matches!(
            main_store.rmdir(ROOT_INO, b"readme.md"),
            Err(OceanError::NotDir(_))
        ));
        main_store.rmdir(work.ino, b"moved-empty").unwrap();
        assert_eq!(root_nlink(&main_store), 5);

        // Deleting the last link of a file removes its inode and chunks.
        let temp_file = main_store
            .create_file(ROOT_INO, b"doomed", 0o644, 1000, 1000)
            .unwrap();
        main_store.write_at(temp_file.ino, 0, b"gone").unwrap();
        main_store.unlink(ROOT_INO, b"doomed").unwrap();
        assert!(matches!(
            main_store.get_inode(temp_file.ino),
            Err(OceanError::NotFound(_))
        ));

        let (total_files, total_bytes) = main_store.statfs_counts().unwrap();
        assert_eq!(total_files, 314);
        assert_eq!(total_bytes, 6_001_136);

        // ---- fork + isolation ----
        // Make a change immediately before the fork; it must be included.
        main_store
            .setattr(readme.ino, None, None, None, Some(0), None, None)
            .unwrap();
        main_store.write_at(readme.ino, 0, b"before-fork").unwrap();
        let fork = meta.fork_branch("main", "trial").unwrap();
        if cow {
            assert_eq!(fork.mode, "single_db_cow");
        } else {
            assert_eq!(fork.mode, "snapshot");
        }
        assert_eq!(fork.branch.name, "trial");
        assert_eq!(fork.branch.parent_branch.as_deref(), Some("main"));
        if cow {
            assert_eq!(fork.branch.db_name, cfg.database);
        } else {
            assert_eq!(fork.branch.db_name, format!("{}_trial", cfg.db_prefix));
        }
        assert!(fork.elapsed_ms < 60_000);

        let trial_store = Store::connect_branch(&cfg, &fork.branch).unwrap();
        let trial_readme = trial_store.lookup(ROOT_INO, b"readme.md").unwrap();
        assert_eq!(
            trial_store.read_range(trial_readme.ino, 0, 100).unwrap(),
            b"before-fork"
        );
        let trial_work = trial_store.lookup(ROOT_INO, b"work").unwrap();
        let trial_data = trial_store.lookup(trial_work.ino, b"data.bin").unwrap();
        assert_eq!(
            trial_store.read_range(trial_data.ino, 0, 100).unwrap(),
            b"old"
        );
        assert!(trial_store.lookup(ROOT_INO, b"empty-dir").is_err());

        // Snapshot timing: mutation to original after fork returns is absent.
        main_store
            .setattr(readme.ino, None, None, None, Some(0), None, None)
            .unwrap();
        main_store
            .write_at(readme.ino, 0, b"main-after-fork")
            .unwrap();
        main_store
            .create_file(ROOT_INO, b"main-only", 0o644, 1000, 1000)
            .unwrap();
        main_store.unlink(ROOT_INO, b"empty").unwrap();
        assert_eq!(
            trial_store.read_range(trial_readme.ino, 0, 100).unwrap(),
            b"before-fork"
        );
        assert!(trial_store.lookup(ROOT_INO, b"main-only").is_err());
        assert!(trial_store.lookup(ROOT_INO, b"empty").is_ok());

        // Branch isolation: mutations to trial stay in trial.
        trial_store
            .create_file(ROOT_INO, b"trial-only", 0o644, 1000, 1000)
            .unwrap();
        trial_store.unlink(ROOT_INO, b"empty").unwrap();
        assert_eq!(
            main_store.read_range(readme.ino, 0, 100).unwrap(),
            b"main-after-fork"
        );
        assert!(main_store.lookup(ROOT_INO, b"trial-only").is_err());
        assert!(main_store.lookup(ROOT_INO, b"empty").is_err());

        let branches: Vec<String> = meta
            .list_branches()
            .unwrap()
            .into_iter()
            .map(|branch| branch.name)
            .collect();
        assert_eq!(branches, vec!["main".to_string(), "trial".to_string()]);
        assert!(matches!(
            meta.fork_branch("main", "trial"),
            Err(OceanError::AlreadyExists(_))
        ));
        assert!(matches!(
            meta.fork_branch("missing", "x"),
            Err(OceanError::NotFound(_))
        ));

        // Drop + re-fork captures latest main state.
        meta.drop_branch("trial").unwrap();
        assert!(matches!(
            meta.get_branch("trial"),
            Err(OceanError::NotFound(_))
        ));
        let gone = Store::connect_branch(&cfg, &fork.branch).err();
        assert!(
            matches!(&gone, Some(OceanError::NotFound(_))),
            "expected NotFound after drop, got {:?}",
            gone
        );
        assert_eq!(meta.list_branches().unwrap().len(), 1);

        let fork2 = meta.fork_branch("main", "trial").unwrap();
        if cow {
            assert_eq!(fork2.mode, "single_db_cow");
        } else {
            assert_eq!(fork2.mode, "snapshot");
        }
        let trial2 = Store::connect_branch(&cfg, &fork2.branch).unwrap();
        let trial2_readme = trial2.lookup(ROOT_INO, b"readme.md").unwrap();
        assert_eq!(
            trial2.read_range(trial2_readme.ino, 0, 100).unwrap(),
            b"main-after-fork"
        );
        assert!(trial2.lookup(ROOT_INO, b"main-only").is_ok());
        assert!(trial2.lookup(ROOT_INO, b"empty").is_err());
        assert!(trial2.lookup(ROOT_INO, b"trial-only").is_err());

        meta.drop_branch("trial").unwrap();
        meta.drop_branch("main").unwrap();
        assert!(meta.list_branches().unwrap().is_empty());
    }

    fn mysql_test_enabled() -> bool {
        std::env::var("OCEANFS_TEST_MYSQL").unwrap_or_default() == "1"
    }

    #[test]
    #[ignore = "requires a running MySQL/MariaDB server; set OCEANFS_TEST_MYSQL=1 and OCEANFS_HOST/PORT/USER/PASSWORD"]
    fn integration_meta_store_fork_lifecycle() {
        if !mysql_test_enabled() {
            return;
        }
        let mut cfg = OceanConfig::from_env();
        cfg.storage_mode = StorageMode::ForkDb;
        cfg.db_prefix = format!("oceanfs_it_{}_{}", std::process::id(), now_ms());
        cfg.pool_max_conns = 8;
        cfg.state_dir = std::env::temp_dir();
        run_meta_store_lifecycle(&cfg);
        // Best-effort metadata DB cleanup.
        if let Ok(pool) = make_pool(&cfg, None) {
            if let Ok(mut conn) = pool.get_conn() {
                let _ = conn.query_drop(format!(
                    "DROP DATABASE IF EXISTS {}",
                    quote_ident(&cfg.meta_db_name())
                ));
            }
        }
    }

    #[test]
    #[ignore = "requires a running MySQL/MariaDB server; set OCEANFS_TEST_MYSQL=1 and OCEANFS_HOST/PORT/USER/PASSWORD"]
    fn integration_cow_store_fork_lifecycle() {
        if !mysql_test_enabled() {
            return;
        }
        let mut cfg = OceanConfig::from_env();
        cfg.storage_mode = StorageMode::Cow;
        cfg.database = format!("oceanfs_cow_it_{}_{}", std::process::id(), now_ms());
        cfg.db_prefix = format!("oceanfs_cow_it_{}", std::process::id());
        cfg.pool_max_conns = 8;
        cfg.state_dir = std::env::temp_dir();
        run_meta_store_lifecycle(&cfg);
        if let Ok(pool) = make_pool(&cfg, None) {
            if let Ok(mut conn) = pool.get_conn() {
                let _ = conn.query_drop(format!(
                    "DROP DATABASE IF EXISTS {}",
                    quote_ident(&cfg.database)
                ));
            }
        }
    }

    #[test]
    #[ignore = "requires a running MySQL/MariaDB server; set OCEANFS_TEST_MYSQL=1 and OCEANFS_HOST/PORT/USER/PASSWORD"]
    fn integration_cow_nested_forks_and_drop_cascade() {
        if !mysql_test_enabled() {
            return;
        }
        let mut cfg = OceanConfig::from_env();
        cfg.storage_mode = StorageMode::Cow;
        cfg.database = format!("oceanfs_cow_nested_{}_{}", std::process::id(), now_ms());
        cfg.db_prefix = format!("oceanfs_cow_nested_{}", std::process::id());
        cfg.pool_max_conns = 8;
        cfg.state_dir = std::env::temp_dir();

        let meta = MetaClient::connect(&cfg).unwrap();
        meta.ensure_meta_schema().unwrap();

        let tmp = TestDir::new("nested");
        let src = tmp.path.join("input");
        fs::create_dir_all(src.join("dir")).unwrap();
        fs::write(src.join("a.txt"), b"main-v1").unwrap();
        fs::write(src.join("dir/b.txt"), b"b-v1").unwrap();

        let main_rec = meta.create_branch_for_import("main").unwrap();
        let main = Store::connect_branch(&cfg, &main_rec).unwrap();
        main.import_directory(&src, 2).unwrap();

        let child_rec = meta.fork_branch("main", "child").unwrap().branch;
        let child = Store::connect_branch(&cfg, &child_rec).unwrap();
        // Mutate main after child fork; child must not see it.
        let main_a = main.lookup(ROOT_INO, b"a.txt").unwrap();
        main.setattr(main_a.ino, None, None, None, Some(0), None, None)
            .unwrap();
        main.write_at(main_a.ino, 0, b"main-v2").unwrap();

        // Mutate child before grandchild fork.
        let child_dir = child.lookup(ROOT_INO, b"dir").unwrap();
        let child_b = child.lookup(child_dir.ino, b"b.txt").unwrap();
        child
            .setattr(child_b.ino, None, None, None, Some(0), None, None)
            .unwrap();
        child.write_at(child_b.ino, 0, b"child-b-v2").unwrap();
        let child_c = child
            .create_file(ROOT_INO, b"c.txt", 0o644, 1000, 1000)
            .unwrap();
        child.write_at(child_c.ino, 0, b"child-c-v1").unwrap();

        let grand_rec = meta.fork_branch("child", "grand").unwrap().branch;
        let grand = Store::connect_branch(&cfg, &grand_rec).unwrap();
        // Mutate child after grandchild fork; grandchild must stay at fork point.
        child
            .setattr(child_c.ino, None, None, None, Some(0), None, None)
            .unwrap();
        child.write_at(child_c.ino, 0, b"child-c-v2").unwrap();
        main.create_file(ROOT_INO, b"main-only", 0o644, 1000, 1000)
            .unwrap();

        let grand_a = grand.lookup(ROOT_INO, b"a.txt").unwrap();
        assert_eq!(grand.read_range(grand_a.ino, 0, 100).unwrap(), b"main-v1");
        let grand_dir = grand.lookup(ROOT_INO, b"dir").unwrap();
        let grand_b = grand.lookup(grand_dir.ino, b"b.txt").unwrap();
        assert_eq!(
            grand.read_range(grand_b.ino, 0, 100).unwrap(),
            b"child-b-v2"
        );
        let grand_c = grand.lookup(ROOT_INO, b"c.txt").unwrap();
        assert_eq!(
            grand.read_range(grand_c.ino, 0, 100).unwrap(),
            b"child-c-v1"
        );
        assert!(grand.lookup(ROOT_INO, b"main-only").is_err());

        assert_eq!(
            child.read_range(child_c.ino, 0, 100).unwrap(),
            b"child-c-v2"
        );
        assert!(child.lookup(ROOT_INO, b"main-only").is_err());
        assert_eq!(main.read_range(main_a.ino, 0, 100).unwrap(), b"main-v2");
        assert!(main.lookup(ROOT_INO, b"c.txt").is_err());

        // Drop main while child exists: hidden from list, data retained for children.
        meta.drop_branch("main").unwrap();
        let names: Vec<String> = meta
            .list_branches()
            .unwrap()
            .into_iter()
            .map(|branch| branch.name)
            .collect();
        assert_eq!(names, vec!["child".to_string(), "grand".to_string()]);
        assert!(matches!(
            meta.get_branch("main"),
            Err(OceanError::NotFound(_))
        ));
        assert!(matches!(
            Store::connect_branch(&cfg, &main_rec).err(),
            Some(OceanError::NotFound(_))
        ));
        assert_eq!(
            grand.read_range(grand_b.ino, 0, 100).unwrap(),
            b"child-b-v2"
        );
        assert_eq!(
            child.read_range(child_b.ino, 0, 100).unwrap(),
            b"child-b-v2"
        );

        // Branch name main is free again for a fresh import.
        let main2_rec = meta.create_branch_for_import("main").unwrap();
        let main2 = Store::connect_branch(&cfg, &main2_rec).unwrap();
        main2.import_directory(&src, 2).unwrap();
        let main2_a = main2.lookup(ROOT_INO, b"a.txt").unwrap();
        assert_eq!(main2.read_range(main2_a.ino, 0, 100).unwrap(), b"main-v1");
        assert!(main2.lookup(ROOT_INO, b"c.txt").is_err());
        meta.drop_branch("main").unwrap();

        // Drop child while grand exists: hidden, grand still readable.
        meta.drop_branch("child").unwrap();
        let names: Vec<String> = meta
            .list_branches()
            .unwrap()
            .into_iter()
            .map(|branch| branch.name)
            .collect();
        assert_eq!(names, vec!["grand".to_string()]);
        assert_eq!(
            grand.read_range(grand_c.ino, 0, 100).unwrap(),
            b"child-c-v1"
        );

        // Dropping the last descendant physically deletes the whole chain.
        meta.drop_branch("grand").unwrap();
        assert!(meta.list_branches().unwrap().is_empty());
        let pool = make_pool(&cfg, None).unwrap();
        let mut conn = pool.get_conn().unwrap();
        for table in [
            "ofs_branches",
            "ofs_inodes",
            "ofs_dentries",
            "ofs_chunk_map",
            "ofs_chunks",
        ] {
            let sql = format!(
                "SELECT COUNT(*) FROM {}.`{}`",
                quote_ident(&cfg.database),
                table
            );
            let count: u64 = conn.query_first(sql.as_str()).unwrap().unwrap_or(0);
            assert_eq!(count, 0, "table {} not cleaned after cascade drop", table);
        }
        let _ = conn.query_drop(format!(
            "DROP DATABASE IF EXISTS {}",
            quote_ident(&cfg.database)
        ));
    }

    #[test]
    #[ignore = "requires a running MySQL/MariaDB server; set OCEANFS_TEST_MYSQL=1 and OCEANFS_HOST/PORT/USER/PASSWORD"]
    fn integration_cow_single_db_restricted_user() {
        if !mysql_test_enabled() {
            return;
        }
        let mut admin = OceanConfig::from_env();
        admin.pool_max_conns = 8;
        let tag = format!("{}_{}", std::process::id(), now_ms());
        let db = format!("oceanfs_cow_restr_{}", tag);
        let user = format!("ofscow_{}", tag);
        let password = "OfsCowTestPw_123!";
        let admin_pool = make_pool(&admin, None).unwrap();
        let mut admin_conn = admin_pool.get_conn().unwrap();
        let _ = admin_conn.query_drop(format!("DROP DATABASE IF EXISTS {}", quote_ident(&db)));
        admin_conn
            .query_drop(format!("CREATE DATABASE {}", quote_ident(&db)))
            .unwrap();
        let _ = admin_conn.query_drop(format!("DROP USER IF EXISTS '{}'@'%'", user));
        admin_conn
            .query_drop(format!(
                "CREATE USER '{}'@'%' IDENTIFIED BY '{}'",
                user, password
            ))
            .unwrap();
        admin_conn
            .query_drop(format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, \
                 REFERENCES, LOCK TABLES, CREATE TEMPORARY TABLES ON {}.* TO '{}'@'%'",
                quote_ident(&db),
                user
            ))
            .unwrap();
        let _ = admin_conn.query_drop("FLUSH PRIVILEGES");

        let mut restricted = admin.clone();
        restricted.user = user.clone();
        restricted.password = password.to_string();
        restricted.database = db.clone();
        restricted.db_prefix = format!("oceanfs_restr_{}", std::process::id());
        restricted.storage_mode = StorageMode::Cow;
        restricted.pool_max_conns = 8;
        restricted.state_dir = std::env::temp_dir();

        // Sanity check: the restricted user cannot create a different database.
        let mut probe = mysql::Conn::new(make_opts(&restricted, None)).unwrap();
        assert!(probe
            .query_drop(format!(
                "CREATE DATABASE {}",
                quote_ident(&format!("{}_other", db))
            ))
            .is_err());
        drop(probe);

        run_meta_store_lifecycle(&restricted);

        // All CoW tables live inside the one pre-created database.
        let mut tables: Vec<String> = Vec::new();
        for row in admin_conn
            .exec_iter(
                "SELECT `table_name` FROM `information_schema`.`tables` \
                 WHERE `table_schema` = ? ORDER BY `table_name`",
                (db.as_str(),),
            )
            .unwrap()
        {
            let row = row.unwrap();
            let (name,): (String,) = decode_row(row, "information_schema.tables").unwrap();
            tables.push(name);
        }
        for expected in [
            "ofs_branches",
            "ofs_chunk_map",
            "ofs_chunks",
            "ofs_dentries",
            "ofs_inodes",
        ] {
            assert!(
                tables.iter().any(|table| table == expected),
                "missing table {expected}"
            );
        }
        let _ = admin_conn.query_drop(format!("DROP USER IF EXISTS '{}'@'%'", user));
        let _ = admin_conn.query_drop(format!("DROP DATABASE IF EXISTS {}", quote_ident(&db)));
    }

    fn root_nlink(store: &Store) -> u32 {
        store.get_inode(ROOT_INO).unwrap().nlink
    }

    fn chunk_table_stats(conn: &mut mysql::PooledConn) -> (u64, u64) {
        let stats: Option<(u64, u64)> = conn
            .query_first(
                "SELECT CAST(COUNT(*) AS UNSIGNED), \
                        CAST(COALESCE(SUM(OCTET_LENGTH(`data`)), 0) AS UNSIGNED) \
                 FROM `ofs_chunks`",
            )
            .unwrap();
        stats.unwrap_or((0, 0))
    }

    fn count_rows_for_ino(conn: &mut mysql::PooledConn, table: &str, ino: u64) -> u64 {
        let sql = format!(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM `{}` WHERE `ino` = ?",
            table
        );
        let count: Option<u64> = conn.exec_first(sql.as_str(), (ino,)).unwrap();
        count.unwrap_or(0)
    }

    #[test]
    #[ignore = "requires a running MySQL/MariaDB server; set OCEANFS_TEST_MYSQL=1 and OCEANFS_HOST/PORT/USER/PASSWORD"]
    fn integration_cow_write_amplification_and_fork_isolation() {
        if !mysql_test_enabled() {
            return;
        }
        let mut cfg = OceanConfig::from_env();
        cfg.storage_mode = StorageMode::Cow;
        cfg.database = format!("oceanfs_cow_wamp_{}_{}", std::process::id(), now_ms());
        cfg.db_prefix = format!("oceanfs_cow_wamp_{}", std::process::id());
        cfg.pool_max_conns = 8;
        cfg.state_dir = std::env::temp_dir();

        let meta = MetaClient::connect(&cfg).unwrap();
        meta.ensure_meta_schema().unwrap();

        let tmp = TestDir::new("wamp");
        let src = tmp.path.join("input");
        fs::create_dir_all(&src).unwrap();

        let main_rec = meta.create_branch_for_import("main").unwrap();
        let main = Store::connect_branch(&cfg, &main_rec).unwrap();
        main.import_directory(&src, 2).unwrap();

        let pool = make_pool(&cfg, Some(&cfg.database)).unwrap();
        let mut conn = pool.get_conn().unwrap();

        let block_size = 4096usize;
        let total_bytes = 1024 * 1024usize;
        let make_payload = |seed: usize| -> Vec<u8> {
            (0..total_bytes)
                .map(|i| ((i.wrapping_mul(31).wrapping_add(seed)) % 256) as u8)
                .collect()
        };

        // 1) A 1 MiB file written as 256 x 4 KiB sequential FUSE-style writes
        // must collapse into a single chunk instead of O(N^2) copies.
        let original = make_payload(7);
        let file = main
            .create_file(ROOT_INO, b"wamp.bin", 0o644, 1000, 1000)
            .unwrap();
        for (i, block) in original.chunks(block_size).enumerate() {
            assert_eq!(
                main.write_at(file.ino, (i * block_size) as u64, block)
                    .unwrap(),
                block.len()
            );
        }
        assert_eq!(main.read_range(file.ino, 0, u32::MAX).unwrap(), original);
        let (chunk_count, payload_bytes) = chunk_table_stats(&mut conn);
        assert_eq!(
            chunk_count, 1,
            "256 sequential 4 KiB writes must produce one ofs_chunks row"
        );
        assert_eq!(
            payload_bytes, total_bytes as u64,
            "sequential writes must not amplify logical chunk payload"
        );
        assert_eq!(
            count_rows_for_ino(&mut conn, "ofs_chunk_map", file.ino),
            1,
            "superseded unpinned chunk_map rows must be pruned"
        );
        assert_eq!(
            count_rows_for_ino(&mut conn, "ofs_inodes", file.ino),
            1,
            "superseded unpinned inode rows must be pruned"
        );

        // 2) Fork main -> snap, then overwrite the file in main via 256 x 4 KiB
        // writes. The first write must copy-on-write the pinned snapshot chunk;
        // the remaining writes must reuse main's new unpinned chunk in place.
        let snap_rec = meta.fork_branch("main", "snap").unwrap().branch;
        let snap = Store::connect_branch(&cfg, &snap_rec).unwrap();
        let snap_file = snap.lookup(ROOT_INO, b"wamp.bin").unwrap();
        assert_eq!(snap_file.ino, file.ino);
        assert_eq!(
            snap.read_range(snap_file.ino, 0, u32::MAX).unwrap(),
            original
        );

        let overwritten = make_payload(99);
        for (i, block) in overwritten.chunks(block_size).enumerate() {
            assert_eq!(
                main.write_at(file.ino, (i * block_size) as u64, block)
                    .unwrap(),
                block.len()
            );
        }
        assert_eq!(main.read_range(file.ino, 0, u32::MAX).unwrap(), overwritten);
        assert_eq!(
            snap.read_range(snap_file.ino, 0, u32::MAX).unwrap(),
            original,
            "snapshot chunk must stay intact after main is overwritten"
        );
        let (chunk_count, payload_bytes) = chunk_table_stats(&mut conn);
        assert_eq!(
            chunk_count, 2,
            "expected one pinned snapshot chunk plus one reused main chunk"
        );
        assert_eq!(
            payload_bytes,
            (2 * total_bytes) as u64,
            "post-fork overwrite must grow by one chunk, not O(N^2)"
        );
        assert_eq!(
            count_rows_for_ino(&mut conn, "ofs_chunk_map", file.ino),
            2,
            "one pinned map row plus one reused unpinned map row"
        );
        assert_eq!(
            count_rows_for_ino(&mut conn, "ofs_inodes", file.ino),
            2,
            "one pinned inode row plus one current inode row"
        );

        // 3) Once the snapshot is dropped, truncating to zero reclaims every
        // chunk owned by main.
        meta.drop_branch("snap").unwrap();
        main.setattr(file.ino, None, None, None, Some(0), None, None)
            .unwrap();
        assert_eq!(main.get_inode(file.ino).unwrap().size, 0);
        assert!(main.read_range(file.ino, 0, 100).unwrap().is_empty());
        let (chunk_count, payload_bytes) = chunk_table_stats(&mut conn);
        assert_eq!(
            chunk_count, 0,
            "truncate after the snapshot is gone must reclaim chunks"
        );
        assert_eq!(payload_bytes, 0);

        meta.drop_branch("main").unwrap();
        drop(conn);
        let admin_pool = make_pool(&cfg, None).unwrap();
        let mut admin_conn = admin_pool.get_conn().unwrap();
        let _ = admin_conn.query_drop(format!(
            "DROP DATABASE IF EXISTS {}",
            quote_ident(&cfg.database)
        ));
    }
}
