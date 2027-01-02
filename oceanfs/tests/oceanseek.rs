//! Opt-in CLI checks. Use a disposable tenant. Volumes are left for inspection.
use anyhow::{Result, ensure};
use mysql_async::{Conn, Opts, prelude::Queryable};
use oceanfs::catalog;
use std::{
    fs,
    os::unix::{fs::symlink, net::UnixListener},
    process::{Command, Output},
};

fn cli(args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_oceanfs"))
        .env("OCEANFS_URL", std::env::var("OCEANFS_TEST_URL")?)
        .args(args)
        .output()?)
}

fn run(args: &[&str]) -> Result<Vec<u8>> {
    let out = cli(args)?;
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(out.stdout)
}

async fn connect() -> Result<Conn> {
    let url = std::env::var("OCEANFS_TEST_URL")?;
    Ok(Conn::new(Opts::from_url(&url)?).await?)
}

#[tokio::test]
#[ignore = "requires a disposable MySQL-mode tenant"]
async fn import_and_list() -> Result<()> {
    let mut db = connect().await?;
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("tree");
    fs::create_dir_all(root.join("empty"))?;
    fs::write(root.join("binary"), [0, 255])?;
    symlink("../absent", root.join("link"))?;
    for i in 0..520 {
        fs::write(root.join(format!("z{i:03}")), [])?;
    }
    let name = format!("test-'雪-{}", rand::random::<u64>());
    let args = ["import", root.to_str().unwrap(), &name];
    run(&args)?;
    assert!(!cli(&args)?.status.success());
    fs::remove_dir_all(&root)?;

    let volume = catalog::resolve(&mut db, &name.parse().unwrap())
        .await?
        .unwrap();
    let rows: Vec<Option<Vec<u8>>> = db
        .query(format!(
            "SELECT content FROM {}.files WHERE layer_id=0 ORDER BY id LIMIT 5",
            volume.database()
        ))
        .await?;
    assert_eq!(
        rows,
        [
            None,
            Some(vec![0, 255]),
            None,
            Some(b"../absent".to_vec()),
            Some(vec![])
        ]
    );

    // An error after registration must not publish even a partially loaded volume.
    fs::create_dir(&root)?;
    let _socket = UnixListener::bind(root.join("socket"))?;
    let bad = format!("{name}-failed");
    assert!(
        !cli(&["import", root.to_str().unwrap(), &bad])?
            .status
            .success()
    );
    let list: Vec<serde_json::Value> = serde_json::from_slice(&run(&["list"])?)?;
    assert!(list.contains(&serde_json::json!({"name":name,"mounted":false,"mountpoint":null})));
    assert!(!list.iter().any(|row| row["name"] == bad));
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux FUSE and OceanSeek LOB_WRITEAPPEND"]
async fn stream_and_fork() -> Result<()> {
    let mut db = connect().await?;
    let temp = tempfile::tempdir()?;
    let bytes: Vec<u8> = (0..=255).cycle().take(2 * 1024 * 1024 + 7).collect();
    fs::write(temp.path().join("large"), &bytes)?;
    let main = format!("main-{}", rand::random::<u64>());
    let trial = format!("{main}-trial");
    run(&["import", temp.path().to_str().unwrap(), &main])?;
    temp.close()?;
    run(&["fork", &main, &trial])?;
    let source = catalog::resolve(&mut db, &main.parse().unwrap())
        .await?
        .unwrap();
    let target = catalog::resolve(&mut db, &trial.parse().unwrap())
        .await?
        .unwrap();
    assert_ne!(source, target);
    let stores: Vec<Vec<u8>> = db
        .exec(
            "SELECT store_id FROM oceanfs_catalog.volumes WHERE workspace IN (?,?)",
            (&main, &trial),
        )
        .await?;
    assert_eq!(stores, [source.0, source.0]);
    let mount = tempfile::tempdir()?;
    let point = mount.path().to_str().unwrap();
    run(&["mount", &main, point])?;
    let parent = Cleanup(point);
    fs::write(mount.path().join("large"), [1])?;
    drop(parent);
    run(&["mount", "--read-only", &trial, point])?;
    let _child = Cleanup(point);
    assert_eq!(fs::read(mount.path().join("large"))?, bytes);
    let root: Option<Vec<u8>> = db
        .query_first(format!(
            "SELECT content FROM {}.files WHERE layer_id=0 AND id=2",
            source.database()
        ))
        .await?;
    assert_eq!(root, Some(bytes));
    Ok(())
}

#[cfg(target_os = "linux")]
struct Cleanup<'a>(&'a str);
#[cfg(target_os = "linux")]
impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let _ = cli(&["unmount", self.0]);
    }
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires Linux /dev/fuse and a disposable MySQL-mode tenant"]
fn read_only_mount() -> Result<()> {
    use std::{
        ffi::OsStr,
        os::unix::{ffi::OsStrExt, fs::FileExt},
    };
    let temp = tempfile::tempdir()?;
    let input = temp.path().join("input");
    let mount = temp.path().join("read only");
    let point = mount.to_str().unwrap();
    let name = format!("read-{}", rand::random::<u64>());
    fs::create_dir(&mount)?;
    fs::create_dir_all(input.join("sub"))?;
    let raw = OsStr::from_bytes(b"non-utf8-\xff");
    let bytes: Vec<u8> = (0..=255).cycle().take(513 * 1024 + 7).collect();
    fs::write(input.join(raw), &bytes)?;
    symlink(raw, input.join("link"))?;
    for i in 0..801 {
        fs::write(input.join("sub").join(i.to_string()), [])?;
    }
    for i in 0..18 {
        fs::write(input.join(format!("sub/.{i:02}")), [i])?;
    }
    run(&["import", input.to_str().unwrap(), &name])?;
    fs::remove_dir_all(&input)?;
    run(&["mount", "--read-only", &name, point])?;
    let guard = Cleanup(point);
    let list: Vec<serde_json::Value> = serde_json::from_slice(&run(&["list"])?)?;
    assert!(list.contains(&serde_json::json!({"name":name, "mounted":true, "mountpoint":point})));
    assert!(!cli(&["mount", &name, point])?.status.success());
    for _ in 0..2 {
        assert_eq!(
            fs::read_link(mount.join("link"))?,
            std::path::Path::new(raw)
        );
        ensure!(fs::read(mount.join("link"))? == bytes, "binary mismatch");
        // Probe both sides of the 17-row prefix between open and getdents.
        let entries = fs::read_dir(mount.join("sub"))?;
        assert!(!mount.join("sub/.00a").try_exists()?);
        assert_eq!(fs::read(mount.join("sub/.16"))?, [16]);
        assert_eq!(fs::read(mount.join("sub/.17"))?, [17]);
        let names = entries
            .map(|child| Ok(child?.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        assert_eq!(names.len(), 819);
        let names: std::collections::HashSet<_> = names.into_iter().collect();
        assert_eq!(names.len(), 819);
        assert!(names.contains(OsStr::new("800")));
        assert!(!mount.join("missing").try_exists()?);
    }
    let file = fs::File::open(mount.join(raw))?;
    let mut tail = [0; 16];
    assert_eq!(file.read_at(&mut tail, bytes.len() as u64 - 7)?, 7);
    assert_eq!(&tail[..7], &bytes[bytes.len() - 7..]);
    // After the first OPEN, a capable kernel can open files locally. The
    // read-only mount must still reject writes and keep live descriptors busy.
    let reopened = fs::File::open(mount.join(raw))?;
    assert_eq!(reopened.read_at(&mut tail, 0)?, tail.len());
    assert_eq!(tail, bytes[..tail.len()]);
    drop(reopened);
    assert!(
        fs::OpenOptions::new()
            .write(true)
            .open(mount.join(raw))
            .is_err()
    );
    assert!(fs::write(mount.join("new"), []).is_err());
    assert!(!cli(&["unmount", point])?.status.success());
    drop(file);
    drop(guard);
    let list: Vec<serde_json::Value> = serde_json::from_slice(&run(&["list"])?)?;
    assert!(list.contains(&serde_json::json!({"name":name, "mounted":false, "mountpoint":null})));
    assert!(fs::read_dir(&mount)?.next().is_none());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires Linux /dev/fuse and a disposable MySQL-mode tenant"]
fn writable_mount() -> Result<()> {
    use std::{
        io::Write,
        os::unix::fs::{FileExt, MetadataExt, PermissionsExt},
    };

    let temp = tempfile::tempdir()?;
    let input = temp.path().join("input");
    let mount = temp.path().join("work");
    let point = mount.to_str().unwrap();
    let name = format!("write-{}", rand::random::<u64>());
    fs::create_dir(&mount)?;
    fs::create_dir(&input)?;
    fs::write(input.join("base"), b"abcdef")?;
    let many = input.join("many");
    fs::create_dir(&many)?;
    for i in 0..640 {
        fs::write(many.join(format!("f{i:0180}")), [])?;
    }
    fs::create_dir(input.join("ordered"))?;
    fs::write(input.join("ordered/a"), [1, 255])?;
    fs::write(input.join("ordered/b"), b"old")?;
    fs::create_dir(input.join("scan"))?;
    fs::write(input.join("scan/a"), [0, 255])?;
    fs::write(input.join("scan/b"), [0x81; 4096])?;
    run(&["import", input.to_str().unwrap(), &name])?;
    fs::remove_dir_all(&input)?;
    run(&["mount", &name, point])?;
    let guard = Cleanup(point);

    // Force several getdents calls. Removing the consumed prefix changes
    // every remaining ordinal, but must not skip any surviving names.
    let many = mount.join("many");
    let mut removed = 0;
    for child in fs::read_dir(&many)? {
        fs::remove_file(child?.path())?;
        removed += 1;
    }
    assert_eq!(removed, 640);
    fs::remove_dir(many)?;

    // Index refresh looks up a file and probes hidden names before readdir.
    // A missing key must never alias the first sibling in its range.
    let ordered = mount.join("ordered");
    assert_eq!(fs::metadata(ordered.join("a"))?.len(), 2);
    assert!(!ordered.join(".attributes").try_exists()?);
    assert_eq!(fs::read(ordered.join("a"))?, [1, 255]);
    fs::write(ordered.join("b"), b"new")?;
    assert_eq!(fs::read(ordered.join("b"))?, b"new");
    fs::remove_dir_all(ordered)?;

    // Reading a may fetch b. A later write must discard the undelivered
    // sibling and creating a hidden file must invalidate the negative range.
    let scan = mount.join("scan");
    let entries = fs::read_dir(&scan)?;
    assert!(!scan.join(".missing").try_exists()?);
    fs::write(scan.join(".created"), b"x")?;
    assert_eq!(entries.count(), 3);
    fs::remove_file(scan.join(".created"))?;
    assert_eq!(fs::read_dir(&scan)?.count(), 2);
    assert_eq!(fs::read(scan.join("a"))?, [0, 255]);
    fs::write(scan.join("b"), b"new")?;
    assert_eq!(fs::read(scan.join("b"))?, b"new");
    let ignore = scan.join(".ignore");
    assert!(!ignore.try_exists()?);
    fs::write(&ignore, b"a")?;
    assert_eq!(fs::read(&ignore)?, b"a");
    fs::remove_dir_all(scan)?;

    let path = mount.join("base");
    let file = fs::OpenOptions::new().read(true).write(true).open(&path)?;
    assert_eq!(fs::read(&path)?, b"abcdef");
    file.write_all_at(&[0, 255], 2)?;
    assert_eq!(fs::read(&path)?, b"ab\0\xffef");
    file.write_all_at(b"xy", 9)?;
    file.sync_all()?;
    assert_eq!(fs::read(&path)?, b"ab\0\xffef\0\0\0xy");
    file.set_len(4)?;
    file.set_len(7)?;
    assert_eq!(fs::read(&path)?, b"ab\0\xff\0\0\0");
    assert!(file.set_len(128 << 20).is_err());
    assert_eq!(fs::read(&path)?, b"ab\0\xff\0\0\0");
    file.set_len(0)?;
    assert_eq!(fs::metadata(&path)?.len(), 0);
    file.write_all_at(b"original", 0)?;

    // Warm negative dentries, attributes and the directory stream before mutations.
    let dir = mount.join("sub");
    assert!(!dir.try_exists()?);
    assert_eq!(fs::read_dir(&mount)?.count(), 1);
    fs::create_dir(&dir)?;
    assert_eq!(fs::read_dir(&mount)?.count(), 2);
    let replacement = dir.join("new");
    fs::write(&replacement, b"replacement")?;
    assert!(fs::remove_dir(&dir).is_err());
    fs::rename(&replacement, &path)?;
    assert_eq!(file.metadata()?.nlink(), 0);
    assert_eq!(fs::metadata(&path)?.nlink(), 1);
    assert_eq!(fs::read(&path)?, b"replacement");
    file.write_all_at(b"OLD", 0)?;
    let mut old = [0; 8];
    file.read_exact_at(&mut old, 0)?;
    assert_eq!(&old, b"OLDginal");
    drop(file);
    assert_eq!(fs::read(&path)?, b"replacement");
    fs::write(&path, [255, 0])?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o750))?;
    symlink("../base", dir.join("link"))?;
    assert_eq!(fs::read(dir.join("link"))?, [255, 0]);

    // Compare unaligned writes against an in-memory model across page boundaries.
    let random = dir.join("random");
    let mut expected = vec![0x81; 131_077];
    fs::write(&random, &expected)?;
    let writer = fs::OpenOptions::new().write(true).open(&random)?;
    for offset in [0usize, 4093, 65535, 127, 131_075, 139_100] {
        let patch = [0, 0xff, offset as u8, 0x82, 0];
        writer.write_all_at(&patch, offset as u64)?;
        expected.resize(expected.len().max(offset + patch.len()), 0);
        expected[offset..offset + patch.len()].copy_from_slice(&patch);
        ensure!(fs::read(&random)? == expected, "cache mismatch at {offset}");
    }
    drop(writer);
    fs::rename(&random, mount.join("saved"))?;

    let deleted = dir.join("gone");
    let open = fs::File::create(&deleted)?;
    fs::remove_file(&deleted)?;
    assert_eq!(open.metadata()?.nlink(), 0);
    open.set_len(1)?;
    assert_eq!(open.metadata()?.nlink(), 0);
    open.write_all_at(b"alive", 0)?;
    drop(open);
    assert!(!deleted.try_exists()?);
    assert_eq!(fs::read_dir(&dir)?.count(), 1);
    let log = mount.join("log");
    fs::write(&log, [])?;
    std::thread::scope(|scope| {
        for tag in 1..=4u8 {
            let log = &log;
            scope.spawn(move || {
                let mut file = fs::OpenOptions::new().append(true).open(log).unwrap();
                for _ in 0..16 {
                    file.write_all(&[tag; 32]).unwrap();
                }
                file.sync_data().unwrap();
            });
        }
    });
    let bytes = fs::read(&log)?;
    assert_eq!(bytes.len(), 4 * 16 * 32);
    for tag in 1..=4u8 {
        assert_eq!(
            bytes
                .as_chunks::<32>()
                .0
                .iter()
                .filter(|chunk| **chunk == [tag; 32])
                .count(),
            16
        );
    }
    drop(guard);
    run(&["mount", &name, point])?;
    let _guard = Cleanup(point);
    assert_eq!(fs::read(&log)?, bytes);
    ensure!(
        fs::read(mount.join("saved"))? == expected,
        "persisted random writes differ"
    );
    assert_eq!(fs::read(&path)?, [255, 0]);
    assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o750);
    fs::remove_file(dir.join("link"))?;
    fs::remove_dir(&dir)?;
    assert!(!dir.try_exists()?);
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux /dev/fuse and a disposable MySQL-mode tenant"]
async fn concurrent_replace_and_unlink() -> Result<()> {
    use std::{
        os::unix::fs::{FileExt, MetadataExt},
        sync::Barrier,
        thread,
        time::{Duration, Instant},
    };

    let mut db = connect().await?;
    let work = tempfile::tempdir()?;
    let point = work.path().to_str().unwrap();
    fs::write(work.path().join("pinned"), b"original")?;
    let name = format!("race-{}", rand::random::<u64>());
    run(&["import", point, &name])?;
    fs::remove_file(work.path().join("pinned"))?;
    let volume = catalog::resolve(&mut db, &name.parse().unwrap())
        .await?
        .unwrap();
    run(&["mount", &name, point])?;
    let _mount = Cleanup(point);
    // O_PATH holds a kernel lookup reference without a FUSE OPEN. Prime
    // READDIRPLUS, unlink, then reopen the original object through procfs.
    use nix::{
        fcntl::{OFlag, open},
        sys::stat::{Mode, fstat},
    };
    use std::os::fd::AsRawFd;
    let path = work.path().join("pinned");
    assert_eq!(fs::read_dir(work.path())?.count(), 1);
    let pin = open(&path, OFlag::O_PATH | OFlag::O_CLOEXEC, Mode::empty())?;
    let id = fstat(&pin)?.st_ino;
    let schema = volume.database();
    fs::remove_file(&path)?;
    assert!(!path.try_exists()?);
    let pinned: Option<(u64, Vec<u8>)> = db
        .exec_first(
            format!(
                "SELECT f.size,f.content FROM {schema}.files f JOIN {schema}.entries e
         ON f.id=e.file_id AND f.layer_id=e.layer_id WHERE e.parent_id=0 AND f.id=?"
            ),
            (id,),
        )
        .await?;
    assert_eq!(pinned, Some((8, b"original".to_vec())));
    assert_eq!(
        fs::read(format!("/proc/self/fd/{}", pin.as_raw_fd()))?,
        b"original"
    );
    assert_eq!(fstat(&pin)?.st_nlink, 0);
    drop(pin);

    let path = work.path().join("current");
    let next = work.path().join("next");
    for round in 0..8u8 {
        fs::write(&path, [b'a', round])?;
        fs::write(&next, [b'b', round])?;
        let old = fs::File::options().write(true).open(&path)?;
        let new = fs::File::options().write(true).open(&next)?;
        let old_id = old.metadata()?.ino();
        let new_id = new.metadata()?.ino();

        // An open racing atomic replacement must acquire one of the two
        // objects. Keep that descriptor across unlink and check its identity.
        let start = Barrier::new(3);
        let reader = thread::scope(|scope| -> Result<_> {
            let read = scope.spawn(|| -> Result<_> {
                start.wait();
                let file = fs::File::open(&path)?;
                let mut tag = [0];
                file.read_exact_at(&mut tag, 1)?;
                assert_eq!(tag, [round]);
                Ok(file)
            });
            let write = scope.spawn(|| {
                start.wait();
                old.write_all_at(b"A", 0)
            });
            start.wait();
            fs::rename(&next, &path)?;
            write.join().unwrap()?;
            read.join().unwrap()
        })?;
        assert_eq!(fs::metadata(&path)?.ino(), new_id);
        let start = Barrier::new(2);
        thread::scope(|scope| -> Result<()> {
            let write = scope.spawn(|| {
                start.wait();
                new.write_all_at(b"B", 0)
            });
            start.wait();
            fs::remove_file(&path)?;
            write.join().unwrap()?;
            Ok(())
        })?;
        for (id, tag) in [(old_id, b'A'), (new_id, b'B')] {
            assert_eq!(
                db.exec_first::<Vec<u8>, _, _>(
                    format!("SELECT content FROM {schema}.files WHERE layer_id<>0 AND id=?"),
                    (id,)
                )
                .await?,
                Some(vec![tag, round])
            );
        }
        drop((old, new));
        let id = reader.metadata()?.ino();
        assert!(id == old_id || id == new_id);
        let mut bytes = [0; 2];
        reader.read_exact_at(&mut bytes, 0)?;
        assert_eq!(bytes, [if id == old_id { b'A' } else { b'B' }, round]);
        assert_eq!(reader.metadata()?.nlink(), 0);
    }

    // Allow asynchronous RELEASE to drain without remounting to repair leaks.
    let counts = format!(
        "SELECT (SELECT COUNT(*) FROM {schema}.entries WHERE parent_id=0),
         (SELECT COUNT(*) FROM {schema}.files WHERE layer_id<>0 AND id<>1)"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.query_first::<(u64, u64), _>(&counts).await? != Some((0, 0)) {
        ensure!(Instant::now() < deadline, "leaked rows after replacement");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires Linux /dev/fuse and a disposable OceanSeek tenant"]
fn fork_while_mounted() -> Result<()> {
    use std::{io::Write, os::unix::fs::FileExt};
    let temp = tempfile::tempdir()?;
    let base = temp.path().join("base");
    let trial = temp.path().join("trial");
    fs::create_dir(&base)?;
    fs::create_dir(&trial)?;
    let name = format!("parent-{}", rand::random::<u64>());
    let child = format!("{name}-child");
    let parent_path = base.to_str().unwrap();
    let child_path = trial.to_str().unwrap();
    run(&["import", parent_path, &name])?;
    run(&["mount", &name, parent_path])?;
    let parent_mount = Cleanup(parent_path);
    let log = base.join("log");
    let mut snapshot: Vec<u8> = (0..=255).cycle().take(512 * 1024 + 7).collect();
    fs::write(&log, &snapshot)?;
    let mut handle = fs::OpenOptions::new().append(true).open(&log)?;
    handle.write_all(b"-before")?;
    snapshot.extend_from_slice(b"-before");
    run(&["fork", &name, &child])?;
    handle.write_all(b"-after")?;
    drop(handle);

    run(&["mount", &child, child_path])?;
    let child_mount = Cleanup(child_path);
    let copy = trial.join("log");
    ensure!(fs::read(&copy)? == snapshot, "incorrect fork boundary");
    let writer = fs::OpenOptions::new().write(true).open(&copy)?;
    let offset = 256 * 1024 - 2;
    let patch = [0xff, 0, 0x80, 1];
    writer.write_all_at(&patch, offset as u64)?;
    writer.set_len(snapshot.len() as u64 - 3)?;
    drop(writer);

    // Reopen both volumes without any pages from the original mounts.
    drop(child_mount);
    drop(parent_mount);
    run(&["mount", &name, parent_path])?;
    let _parent = Cleanup(parent_path);
    run(&["mount", &child, child_path])?;
    let _child = Cleanup(child_path);
    let mut parent_bytes = snapshot.clone();
    parent_bytes.extend_from_slice(b"-after");
    ensure!(fs::read(log)? == parent_bytes, "child changed parent bytes");
    snapshot[offset..offset + patch.len()].copy_from_slice(&patch);
    snapshot.truncate(snapshot.len() - 3);
    ensure!(fs::read(&copy)? == snapshot, "child edits did not persist");

    // A modified child is itself a baseline. Its existing object survives
    // under the old name in the grandchild even after a rename and overwrite.
    let grandchild = format!("{child}-child");
    run(&["fork", &child, &grandchild])?;
    let renamed = trial.join("renamed");
    fs::rename(&copy, &renamed)?;
    fs::write(&renamed, b"new")?;
    let leaf = temp.path().join("leaf");
    fs::create_dir(&leaf)?;
    let leaf_path = leaf.to_str().unwrap();
    run(&["mount", &grandchild, leaf_path])?;
    let _leaf = Cleanup(leaf_path);
    assert_eq!(fs::read(leaf.join("log"))?, snapshot);
    assert!(!leaf.join("renamed").try_exists()?);
    Ok(())
}

#[cfg(target_os = "linux")]
fn start_worker(name: &str, point: &str) -> Result<std::process::Child> {
    use std::{
        io::{BufRead, BufReader},
        process::Stdio,
    };
    // Own the worker so we can interrupt it before the final FUSE RELEASE.
    let mut worker = Command::new(env!("CARGO_BIN_EXE_oceanfs"))
        .env("OCEANFS_URL", std::env::var("OCEANFS_TEST_URL")?)
        .args(["serve", name, point])
        .stdout(Stdio::piped())
        .spawn()?;
    let mut ready = String::new();
    BufReader::new(worker.stdout.take().unwrap()).read_line(&mut ready)?;
    assert_eq!(ready, "READY\n");
    Ok(worker)
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux /dev/fuse and a disposable OceanSeek tenant"]
async fn detached_file_recovery() -> Result<()> {
    use oceanfs::volume::Volume;
    use std::{
        os::unix::fs::{FileExt, MetadataExt},
        time::{Duration, Instant},
    };

    async fn markers(db: &mut Conn, volume: Volume) -> mysql_async::Result<Vec<u64>> {
        db.query(format!(
            "SELECT file_id FROM {}.entries WHERE parent_id=0",
            volume.database()
        ))
        .await
    }

    let mut db = connect().await?;
    let work = tempfile::tempdir()?;
    let trial = tempfile::tempdir()?;
    let point = work.path().to_str().unwrap();
    let branch = trial.path().to_str().unwrap();
    let name = format!("orphan-{}", rand::random::<u64>());
    let child = format!("{name}-child");
    run(&["import", point, &name])?;
    let source = catalog::resolve(&mut db, &name.parse().unwrap())
        .await?
        .unwrap();

    let mut worker = start_worker(&name, point)?;
    let mounted = Cleanup(point);
    let path = work.path().join("file");
    fs::write(&path, vec![0x51; 1024 * 1024 + 1])?;
    let open = fs::OpenOptions::new().read(true).write(true).open(&path)?;
    let id = open.metadata()?.ino();
    fs::remove_file(&path)?;
    fs::write(&path, b"new")?;
    assert_eq!(open.metadata()?.nlink(), 0);
    assert_eq!(markers(&mut db, source).await?, [id]);

    // The new shared layer must exclude both marker and detached content.
    run(&["fork", &name, &child])?;
    let shared: u64 = db
        .exec_first(
            "SELECT shared_layer FROM oceanfs_catalog.volumes WHERE workspace=? AND store_id=?",
            (&child, source.0.as_slice()),
        )
        .await?
        .unwrap();
    let schema = source.database();
    let leaks: Option<(u64, u64)> = db
        .exec_first(
            format!(
                "SELECT (SELECT COUNT(*) FROM {schema}.entries WHERE layer_id=? AND parent_id=0),
         (SELECT COUNT(*) FROM {schema}.files WHERE layer_id=? AND id=?)"
            ),
            (shared, shared, id),
        )
        .await?;
    assert_eq!(leaks, Some((0, 0)));
    run(&["mount", "--read-only", &child, branch])?;
    let _child = Cleanup(branch);
    assert_eq!(fs::read(trial.path().join("file"))?, b"new");
    open.write_all_at(b"OLD", 0)?;
    let mut bytes = [0; 3];
    open.read_exact_at(&mut bytes, 0)?;
    assert_eq!(&bytes, b"OLD");

    worker.kill()?;
    worker.wait()?;
    drop(open);
    drop(mounted);
    let detached = format!(
        "SELECT f.id FROM {schema}.files f JOIN oceanfs_catalog.volumes v
        ON f.layer_id=v.head_layer WHERE v.workspace=? AND f.id=?"
    );
    assert_eq!(
        db.exec_first::<u64, _, _>(&detached, (&name, id)).await?,
        Some(id)
    );
    run(&["mount", &name, point])?;
    let _remount = Cleanup(point);
    assert!(
        db.exec_first::<u64, _, _>(&detached, (&name, id))
            .await?
            .is_none()
    );
    assert!(markers(&mut db, source).await?.is_empty());
    assert_eq!(fs::read(&path)?, b"new");

    // RELEASE is asynchronous. Only the last open may reclaim the file.
    let first = fs::File::open(&path)?;
    let last = fs::File::open(&path)?;
    let id = last.metadata()?.ino();
    fs::remove_file(&path)?;
    drop(first);
    last.read_exact_at(&mut bytes, 0)?;
    assert_eq!(&bytes, b"new");
    drop(last);
    let deadline = Instant::now() + Duration::from_secs(5);
    while db
        .exec_first::<u64, _, _>(&detached, (&name, id))
        .await?
        .is_some()
    {
        ensure!(Instant::now() < deadline, "final RELEASE left inode {id}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(markers(&mut db, source).await?.is_empty());
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux FUSE and a disposable tenant with DROP privileges"]
async fn lifecycle_recovery() -> Result<()> {
    use oceanfs::{lifecycle::Guard, volume::Volume};
    let mut db = connect().await?;
    let name = format!("recover-{}", rand::random::<u64>());
    let workspace = name.parse().unwrap();
    let input = tempfile::tempdir()?;
    let point = tempfile::tempdir()?;
    let mount = point.path().to_str().unwrap();
    fs::write(input.path().join("file"), b"base")?;
    let import = ["import", input.path().to_str().unwrap(), &name];
    run(&import)?;
    let parent = catalog::resolve(&mut db, &workspace).await?.unwrap();
    let remove = ["drop", &name];
    let defer = ["drop", "--defer", &name];
    let start = ["mount", &name, mount];
    let guard = Guard::lock(parent)?;
    assert!(!cli(&start)?.status.success());
    assert!(!cli(&remove)?.status.success());
    drop(guard);
    run(&start)?;
    let mounted = Cleanup(mount);
    assert!(!cli(&defer)?.status.success());
    assert!(!cli(&remove)?.status.success());
    assert_eq!(fs::read(point.path().join("file"))?, b"base");
    drop(mounted);
    assert!(!cli(&["recover", &parent.database()])?.status.success());

    // Model a legacy fork interrupted between registration and publication.
    let child = Volume(rand::random());
    let build = Guard::lock(child)?;
    db.exec_drop(
        "INSERT INTO oceanfs_catalog.volumes(volume_id,source_id) VALUES(?,?)",
        (child.0.as_slice(), parent.0.as_slice()),
    )
    .await?;
    db.query_drop(format!("CREATE DATABASE {}", child.database()))
        .await?;
    let reclaim = ["recover", &child.database()];
    assert!(!cli(&remove)?.status.success());
    assert!(!cli(&defer)?.status.success());
    assert!(!cli(&reclaim)?.status.success());
    drop(build);
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&run(&["recover"])?)?;
    assert!(rows.contains(&serde_json::json!({"volume":child.database(),"retired":false})));
    run(&reclaim)?;
    assert!(!cli(&reclaim)?.status.success());

    // A reused name must never redirect deferred reclamation.
    assert_eq!(run(&defer)?, format!("{}\n", parent.database()).as_bytes());
    assert!(catalog::resolve(&mut db, &workspace).await?.is_none());
    assert_eq!(
        db.query_first::<Vec<u8>, _>(format!(
            "SELECT content FROM {}.files WHERE layer_id=0 AND id=2",
            parent.database()
        ))
        .await?,
        Some(b"base".to_vec())
    );
    assert!(
        !cli(&["fork", &name, &format!("{name}-retired")])?
            .status
            .success()
    );
    run(&import)?;
    let current = catalog::resolve(&mut db, &workspace).await?.unwrap();
    assert_ne!(parent, current);
    run(&["recover", &parent.database()])?;
    assert_eq!(catalog::resolve(&mut db, &workspace).await?, Some(current));
    let (a, b) = std::thread::scope(|s| {
        let first = s.spawn(|| cli(&remove));
        let second = cli(&remove);
        (first.join().unwrap(), second)
    });
    assert_ne!(a?.status.success(), b?.status.success());
    for volume in [child, parent, current] {
        let count: Option<u64> = db
            .exec_first(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?",
                (volume.database(),),
            )
            .await?;
        assert_eq!(count, Some(0));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux FUSE, DROP privileges"]
async fn branch_lifecycle() -> Result<()> {
    let mut db = connect().await?;
    let base = format!("life-{}", rand::random::<u64>());
    let trial = format!("{base}-trial");
    let name = trial.parse().unwrap();
    let input = tempfile::tempdir()?;
    let work = tempfile::tempdir()?;
    let trial_dir = tempfile::tempdir()?;
    let a = work.path().to_str().unwrap();
    let b = trial_dir.path().to_str().unwrap();
    fs::write(input.path().join("value"), b"old")?;
    run(&["import", input.path().to_str().unwrap(), &base])?;
    run(&["mount", &base, a])?;
    let parent = Cleanup(a);
    let fork = ["fork", &base, &trial];
    run(&fork)?;
    let original = catalog::resolve(&mut db, &name).await?.unwrap();
    fs::write(work.path().join("value"), b"new")?;
    run(&["mount", &trial, b])?;
    let branch = Cleanup(b);
    assert_eq!(fs::read(trial_dir.path().join("value"))?, b"old");
    fs::write(trial_dir.path().join("private"), b"child")?;
    drop(branch);
    assert_eq!(catalog::resolve(&mut db, &name).await?, Some(original));
    run(&["drop", &trial])?;
    assert!(catalog::resolve(&mut db, &name).await?.is_none());
    run(&fork)?;
    let replacement = catalog::resolve(&mut db, &name).await?.unwrap();
    assert_ne!(original, replacement);
    drop(parent);
    run(&["drop", &base])?;
    run(&["mount", &trial, b])?;
    let branch = Cleanup(b);
    assert_eq!(fs::read(trial_dir.path().join("value"))?, b"new");
    assert!(!trial_dir.path().join("private").try_exists()?);
    drop(branch);
    run(&["drop", &trial])?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires Linux FUSE, OceanSeek Full Direct Load and LOCAL INFILE"]
fn direct_import() -> Result<()> {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    let input = tempfile::tempdir()?;
    let root = input.path();
    let file = OsStr::from_bytes(b"raw\t\n\xff\\N");
    let bytes: Vec<u8> = (0..=255).cycle().take(8 * 1024 * 1024 + 7).collect();
    fs::write(root.join(file), &bytes)?;
    fs::create_dir(root.join("dir"))?;
    fs::write(root.join("dir/empty"), [])?;
    fs::write(root.join("literal"), b"\\N")?;
    symlink(file, root.join("link"))?;
    let name = format!("direct-{}", rand::random::<u64>());
    run(&["import", "--direct", root.to_str().unwrap(), &name])?;
    input.close()?;
    let point = tempfile::tempdir()?;
    let mount = point.path().to_str().unwrap();
    let child = format!("{name}-trial");
    run(&["fork", &name, &child])?;
    for workspace in [&child, &name] {
        run(&["mount", workspace, mount])?;
        let _cleanup = Cleanup(mount);
        assert_eq!(fs::read_link(point.path().join("link"))?.as_os_str(), file);
        assert_eq!(fs::read(point.path().join(file))?, bytes);
        assert_eq!(fs::read(point.path().join("literal"))?, b"\\N");
        assert!(fs::read(point.path().join("dir/empty"))?.is_empty());
        fs::write(point.path().join(file), b"changed")?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux FUSE and a disposable tenant with layered catalog columns"]
async fn layered_workspaces() -> Result<()> {
    use oceanfs::volume::Volume;
    use std::os::unix::fs::{FileExt, MetadataExt};

    async fn layers(db: &mut Conn, name: &str) -> Result<(Volume, Option<u64>, Option<u64>)> {
        let (store, shared, head) = db.exec_first(
            "SELECT store_id,shared_layer,head_layer FROM oceanfs_catalog.volumes WHERE workspace=?",
            (name,),
        ).await?.unwrap();
        Ok((Volume(store), shared, head))
    }

    let mut db = connect().await?;
    let base = format!("layers-{}", rand::random::<u64>());
    let branch = format!("{base}-branch");
    let tip = format!("{base}-tip");
    let input = tempfile::tempdir()?;
    let work = tempfile::tempdir()?;
    let other = tempfile::tempdir()?;
    let a = work.path().to_str().unwrap();
    let b = other.path().to_str().unwrap();
    let path = |name: &str| work.path().join(name);
    let child = |name: &str| other.path().join(name);
    fs::create_dir(input.path().join("dir"))?;
    fs::write(input.path().join("dir/file"), b"abcdef")?;
    for i in 0..520 {
        fs::write(input.path().join(format!("item{i:03}")), b"root")?;
    }
    run(&["import", input.path().to_str().unwrap(), &base])?;
    let (store, _, _) = layers(&mut db, &base).await?;
    let database = store.database();
    run(&["fork", &base, &branch])?;
    run(&["mount", &base, a])?;
    let parent = Cleanup(a);
    run(&["mount", &branch, b])?;
    let sibling = Cleanup(b);
    assert_eq!(fs::read(child("dir/file"))?, b"abcdef");
    for name in [&base, &branch] {
        assert_eq!(layers(&mut db, name).await?, (store, None, None));
    }
    for table in ["entries", "files"] {
        let count: Option<u64> = db
            .query_first(format!(
                "SELECT COUNT(*) FROM {database}.{table} WHERE layer_id<>0"
            ))
            .await?;
        assert_eq!(count, Some(0));
    }

    // Both mounts start with R only. New object identities must be unique
    // across concurrent first edits, even when the two names match.
    std::thread::scope(|scope| -> Result<()> {
        let edits: Vec<_> = [work.path(), other.path()]
            .into_iter()
            .flat_map(|dir| {
                (0..4)
                    .map(move |i| scope.spawn(move || fs::write(dir.join(format!("new{i}")), [i])))
            })
            .collect();
        for edit in edits {
            edit.join().unwrap()?;
        }
        Ok(())
    })?;
    let (_, _, head) = layers(&mut db, &base).await?;
    let (_, _, sibling_head) = layers(&mut db, &branch).await?;
    assert_ne!(head.unwrap(), sibling_head.unwrap());
    assert_ne!(
        fs::metadata(path("new0"))?.ino(),
        fs::metadata(child("new0"))?.ino()
    );
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path("dir/file"))?;
    file.write_all_at(b"X", 1)?;
    fs::write(path("item000"), b"changed")?;
    fs::rename(path("dir"), path("moved"))?;
    assert_eq!(fs::read(child("dir/file"))?, b"abcdef");
    // Publication failure must roll back the freeze as well as the new name.
    assert!(!cli(&["fork", &base, &branch])?.status.success());
    assert_eq!(layers(&mut db, &base).await?, (store, None, head));
    run(&["fork", &base, &tip])?;
    assert_eq!(layers(&mut db, &tip).await?, (store, head, None));
    assert_eq!(layers(&mut db, &base).await?, (store, head, None));
    file.set_len(3)?;
    file.set_len(6)?;
    drop(file);
    assert_eq!(fs::read(path("moved/file"))?, b"aXc\0\0\0");
    drop(sibling);
    run(&["drop", &branch])?;
    run(&["mount", &tip, b])?;
    let frozen = Cleanup(b);
    assert_eq!(fs::read(child("moved/file"))?, b"aXcdef");
    assert!(!child("dir").try_exists()?);
    drop(frozen);
    run(&["drop", &tip])?;

    // A subsequent fork must fold S into H, then reclaim the last old S.
    run(&["fork", &base, &tip])?;
    let (same, shared, private) = layers(&mut db, &base).await?;
    assert_eq!(same, store);
    assert_eq!(private, None);
    assert_ne!(shared.unwrap(), head.unwrap());
    let old: Option<u64> = db
        .exec_first(
            format!("SELECT COUNT(*) FROM {database}.files WHERE layer_id=?"),
            (head,),
        )
        .await?;
    assert_eq!(old, Some(0));
    assert_eq!(fs::read(path("new2"))?, [2]);

    // Keep an inherited inode open across unlink, recreation and another fork.
    let old = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path("item000"))?;
    let removed_id = old.metadata()?.ino();
    fs::remove_file(path("item000"))?;
    fs::write(path("item000"), b"replacement")?;
    fs::remove_file(path("item511"))?;
    run(&["fork", &base, &branch])?;
    old.write_all_at(b"gone", 0)?;
    let mut buf = [0; 4];
    old.read_exact_at(&mut buf, 0)?;
    assert_eq!(&buf, b"gone");
    drop(old);
    let (_, pinned_snapshot, _) = layers(&mut db, &branch).await?;
    let leaks: Option<u64> = db
        .exec_first(
            format!("SELECT COUNT(*) FROM {database}.entries WHERE layer_id=? AND parent_id=0"),
            (pinned_snapshot.unwrap(),),
        )
        .await?;
    assert_eq!(leaks, Some(0));
    let leaked_body: Option<u64> = db
        .exec_first(
            format!("SELECT COUNT(*) FROM {database}.files WHERE layer_id=? AND id=?"),
            (pinned_snapshot.unwrap(), removed_id),
        )
        .await?;
    assert_eq!(leaked_body, Some(0));
    drop(parent);
    let retired = String::from_utf8(run(&["drop", "--defer", &base])?)?;
    run(&["fork", &tip, &base])?;
    run(&["recover", retired.trim()])?;
    run(&["drop", &tip])?;
    run(&["drop", &base])?;
    run(&["mount", &branch, b])?;
    let last = Cleanup(b);
    assert_eq!(fs::read(child("moved/file"))?, b"aXc\0\0\0");
    assert_eq!(fs::read(child("item000"))?, b"replacement");
    assert!(!child("item511").try_exists()?);
    let names = fs::read_dir(other.path())?
        .map(|e| e.map(|e| e.file_name()))
        .collect::<std::io::Result<Vec<_>>>()?;
    assert_eq!(names.len(), 519 + 4 + 1);
    assert_eq!(
        names.iter().collect::<std::collections::HashSet<_>>().len(),
        names.len()
    );
    // Race one FUSE write against the fork. A later write through the same
    // descriptor must never affect the published snapshot.
    let fd = fs::OpenOptions::new().write(true).open(child("new2"))?;
    for i in 0..3 {
        fd.write_all_at(&[1; 4096], 0)?;
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| -> Result<()> {
            let write = scope.spawn(|| {
                barrier.wait();
                fd.write_all_at(&[2; 4096], 0)
            });
            barrier.wait();
            run(&["fork", &branch, &tip])?;
            write.join().unwrap()?;
            Ok(())
        })?;
        fd.write_all_at(&[3; 4096], 0)?;
        run(&["mount", "--read-only", &tip, a])?;
        let reader = Cleanup(a);
        let bytes = fs::read(path("new2"))?;
        assert!(bytes == [1; 4096] || bytes == [2; 4096], "torn fork {i}");
        assert_eq!(fs::read(child("new2"))?, [3; 4096]);
        drop(reader);
        run(&["drop", &tip])?;
    }
    drop(fd);
    drop(last);
    run(&["drop", &branch])?;
    let count: Option<u64> = db
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?",
            (database,),
        )
        .await?;
    assert_eq!(count, Some(0));
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux FUSE and a disposable tenant with layered catalog columns"]
async fn layered_worker_recovery() -> Result<()> {
    let mut db = connect().await?;
    let name = format!("crash-{}", rand::random::<u64>());
    let temp = tempfile::tempdir()?;
    let point = temp.path().to_str().unwrap();
    let path = temp.path().join("file");
    fs::write(&path, b"original")?;
    run(&["import", point, &name])?;
    fs::remove_file(&path)?;
    let store = catalog::resolve(&mut db, &name.parse().unwrap())
        .await?
        .unwrap()
        .database();
    let counts = format!(
        "SELECT (SELECT COUNT(*) FROM {store}.entries WHERE parent_id=0),
                                  (SELECT COUNT(*) FROM {store}.files WHERE layer_id=0)"
    );
    let mut worker = start_worker(&name, point)?;
    let mounted = Cleanup(point);
    let open = fs::File::open(&path)?;
    fs::remove_file(&path)?;
    fs::write(&path, b"replacement")?;
    worker.kill()?;
    worker.wait()?;
    drop(open);
    drop(mounted);
    assert_eq!(
        db.query_first::<(u64, u64), _>(&counts).await?,
        Some((1, 2))
    );
    run(&["mount", "--read-only", &name, point])?;
    let reader = Cleanup(point);
    assert_eq!(
        db.query_first::<(u64, u64), _>(&counts).await?,
        Some((0, 2))
    );
    assert_eq!(fs::read(&path)?, b"replacement");
    drop(reader);
    run(&["drop", &name])?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux FUSE and a disposable tenant with layered catalog columns"]
async fn layered_baseline_mount() -> Result<()> {
    use fuser::{Config, MountOption, Session};
    use mysql_async::Pool;
    use oceanfs::{Baseline, fuse::OceanFs, mountinfo::PREFIX};
    use std::{
        os::unix::fs::{FileExt, OpenOptionsExt},
        time::Duration,
    };

    let tree = tempfile::tempdir()?;
    let point = tempfile::tempdir()?;
    let path = point.path().to_str().unwrap();
    let source = format!("pin-{}", rand::random::<u64>());
    let first = format!("{source}-child");
    let sibling = format!("{source}-sibling");
    fs::write(tree.path().join("inherited"), [9; 8192])?;
    run(&["import", tree.path().to_str().unwrap(), &source])?;
    let pool = Pool::new(Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?);
    let id = catalog::resolve(&mut connect().await?, &source.parse().unwrap())
        .await?
        .unwrap();
    let target = first.parse().unwrap();

    run(&["mount", &source, path, "--read-only"])?;
    let cleanup = Cleanup(path);
    assert!(Baseline::start(pool.clone(), id, &target).await.is_err());
    drop(cleanup);
    let (batch, child) = Baseline::start(pool, id, &target).await?;
    assert!(!cli(&["mount", &source, path])?.status.success());
    assert!(!cli(&["drop", "--defer", &source])?.status.success());
    run(&["fork", &source, &sibling])?;
    let storage = batch
        .session(child, false, Duration::from_secs(30), |e| {
            panic!("uncertain commit: {e}")
        })
        .await?;

    tokio::task::spawn_blocking(move || -> Result<()> {
        let root = point.path();
        let mut config = Config::default();
        config.mount_options = vec![
            MountOption::FSName(format!("{PREFIX}{}", child.database())),
            MountOption::Subtype("oceanfs".into()),
            MountOption::DefaultPermissions,
        ];
        let mounted = Session::new(OceanFs::new(storage), root, &config)?.spawn()?;
        fs::write(root.join("local"), b"private")?;
        // Force separate FUSE requests for the protected and fallback reads.
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_DIRECT)
            .open(root.join("inherited"))?;
        let mut bytes = [0; 4096];
        file.read_exact_at(&mut bytes, 0)?;
        assert_eq!(bytes, [9; 4096]);
        drop(batch);
        run(&["drop", &source])?;
        bytes.fill(0);
        file.read_exact_at(&mut bytes, 0)?;
        assert_eq!(bytes, [9; 4096]);
        drop(file);
        mounted.umount_and_join()?;
        run(&["drop", &first])?;
        run(&["drop", &sibling])?;
        Ok(())
    })
    .await?
}

#[cfg(target_os = "linux")]
#[path = "oceanseek/isolation.rs"]
mod isolation;

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires Linux FUSE and a disposable tenant with DROP privileges"]
async fn legacy_read_only_and_reclaim() -> Result<()> {
    use oceanfs::volume::Volume;
    let mut db = connect().await?;
    let mount = tempfile::tempdir()?;
    let point = mount.path().to_str().unwrap();
    let name = format!("legacy-{}", rand::random::<u64>());
    let new = format!("{name}-new");
    // Initialize the catalog through the public API, then emulate a volume
    // whose two tables predate layer_id. Its contents must never be mutated.
    run(&["import", point, &new])?;
    run(&["drop", &new])?;
    let volume = Volume(rand::random());
    let schema = volume.database();
    for sql in [
        format!("CREATE DATABASE {schema}"),
        format!("CREATE TABLE {schema}.entries (parent_id BIGINT UNSIGNED, name VARBINARY(255),
            file_id BIGINT UNSIGNED, kind TINYINT UNSIGNED, PRIMARY KEY(parent_id,name))"),
        format!("CREATE TABLE {schema}.files (id BIGINT UNSIGNED PRIMARY KEY, parent_id BIGINT UNSIGNED,
            mode SMALLINT UNSIGNED,size BIGINT UNSIGNED,mtime_ns BIGINT,ctime_ns BIGINT,content LONGBLOB)"),
        format!("INSERT INTO {schema}.entries VALUES(1,'value',2,1)"),
        format!("INSERT INTO {schema}.files VALUES(1,1,16877,0,0,0,NULL),(2,NULL,33188,3,0,0,X'00FF01')"),
    ] {
        db.query_drop(sql).await?;
    }
    db.exec_drop(
        "INSERT INTO oceanfs_catalog.volumes (volume_id,workspace) VALUES(?,?)",
        (volume.0.as_slice(), &name),
    )
    .await?;
    for args in [["mount", &name, point], ["fork", &name, &new]] {
        let result = cli(&args)?;
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("legacy"));
    }
    run(&["mount", "--read-only", &name, point])?;
    let mounted = Cleanup(point);
    let file = mount.path().join("value");
    assert_eq!(fs::read(&file)?, [0, 255, 1]);
    assert!(fs::write(&file, b"no").is_err());
    assert!(!cli(&["drop", &name])?.status.success());
    run(&["import", point, &new])?;
    drop(mounted);
    run(&["drop", "--defer", &name])?;
    run(&["fork", &new, &name])?;
    run(&["recover", &schema])?;
    run(&["mount", &name, point])?;
    let mounted = Cleanup(point);
    assert_eq!(fs::read(&file)?, [0, 255, 1]);
    fs::write(&file, b"new")?;
    drop(mounted);
    run(&["drop", &new])?;
    run(&["drop", &name])?;
    Ok(())
}
