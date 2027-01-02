//! Two real writable FUSE connections, one runtime, one two-connection pool.
use super::*;
use mysql_async::{OptsBuilder, Pool, PoolConstraints};
use nix::errno::Errno;
use oceanfs::{Capacity, WorkspaceRuntime, fuse::MountedWorkspace, volume::Volume};
use std::{
    fs::File,
    io::{BufRead, BufReader, Write},
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
    process::Stdio,
    thread,
    time::{Duration, Instant},
};

const TIMEOUT: Duration = Duration::from_secs(2);

#[track_caller]
fn disconnected<T: std::fmt::Debug>(result: std::io::Result<T>) {
    let error = result.unwrap_err();
    assert!(
        matches!(
            Errno::from_raw(error.raw_os_error().unwrap()),
            Errno::ENOTCONN | Errno::ECONNABORTED | Errno::EIO
        ),
        "{error}"
    );
}

#[tokio::test]
#[ignore = "requires writable fusectl, Python 3 and a disposable plaintext TCP tenant"]
async fn layered_commit_isolation() -> Result<()> {
    let mut relay = Command::new("python3")
        .args([
            "-u",
            "-c",
            include_str!("../faults.py"),
            "--workspace-relay",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    tokio::task::spawn_blocking(move || {
        let mut input = relay.stdin.take().unwrap();
        let mut output = BufReader::new(relay.stdout.take().unwrap()).lines();
        let result = exercise(&mut input, &mut output);
        drop(input);
        ensure!(relay.wait()?.success(), "relay failed");
        result
    })
    .await?
}

fn exercise(
    input: &mut impl Write,
    output: &mut impl Iterator<Item = std::io::Result<String>>,
) -> Result<()> {
    let port = output.next().unwrap()?;
    let mut command = |line: &str| -> Result<()> {
        writeln!(input, "{line}")?;
        ensure!(output.next().unwrap()? == "ok", "relay command failed");
        Ok(())
    };
    let rt = tokio::runtime::Handle::current();
    let opts = Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?;
    ensure!(opts.socket().is_none(), "requires TCP");
    let pool_opts = opts
        .pool_opts()
        .clone()
        .with_reset_connection(false)
        .with_constraints(PoolConstraints::new(1, 2).unwrap());
    let pool = Pool::new(
        OptsBuilder::from_opts(opts)
            .pool_opts(pool_opts)
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port.parse()?)
            .prefer_socket(false),
    );
    let total = Capacity {
        requests: 16,
        connections: 2,
        bytes: 256 << 10,
    };
    let runtime = WorkspaceRuntime::new(
        pool.clone(),
        total,
        Capacity {
            requests: 8,
            connections: 1,
            ..total
        },
    )?;
    let tree = tempfile::tempdir()?;
    let left = tempfile::tempdir()?;
    let right = tempfile::tempdir()?;
    let source = format!("isolate-{}", rand::random::<u64>());
    let sibling = format!("{source}-healthy");
    fs::write(tree.path().join("log"), b"base")?;
    fs::write(tree.path().join("queued"), b"original")?;
    fs::write(tree.path().join("warm"), b"original")?;
    run(&["import", tree.path().to_str().unwrap(), &source])?;
    let mut db = rt.block_on(connect())?;
    let base = rt
        .block_on(catalog::resolve(&mut db, &source.parse().unwrap()))?
        .unwrap();
    let (batch, b) = rt.block_on(runtime.start(base, &sibling.parse().unwrap()))?;
    // A warm immutable result must never outlive A's admission to the mount.
    batch.set_read_cache(64 << 10);
    let healthy = rt.block_on(batch.mount_writable(b, right.path(), TIMEOUT))?;
    let mut log = File::options()
        .append(true)
        .open(right.path().join("log"))?;
    let mut expected = b"base".to_vec();
    let mut progress = || -> Result<()> {
        log.write_all(b"B")?;
        log.sync_all()?;
        expected.push(b'B');
        assert_eq!(fs::read(right.path().join("log"))?, expected);
        assert_eq!(fs::read(right.path().join("queued"))?, b"original");
        assert!(healthy.failure().is_none());
        Ok(())
    };
    for fault in ["commit", "ack", "late_ack"] {
        let name = format!("{source}-{fault}");
        let a = rt.block_on(batch.fork(&name.parse().unwrap()))?;
        let root = left.path();
        let mounted = rt.block_on(batch.mount_writable(a, root, TIMEOUT))?;
        let cleanup = Cleanup(root.to_str().unwrap());
        interrupt_commit(root, &mounted, a, fault, &mut command, &mut progress)?;
        assert!(!cli(&["drop", "--defer", &name])?.status.success());
        progress()?;
        drop(cleanup);
        // The old fuser handle can still attempt a path-based unmount.
        // The underlying directory becomes reusable only after join.
        assert!(rt.block_on(batch.mount_writable(a, root, TIMEOUT)).is_err());
        mounted.join()?;
        let recovered = rt.block_on(batch.mount_writable(a, root, TIMEOUT))?;
        assert_eq!(
            fs::read(root.join("log"))?,
            if fault == "commit" {
                b"base".as_slice()
            } else {
                b"baseA"
            }
        );
        assert_eq!(fs::read(root.join("queued"))?, b"original");
        if fault == "commit" {
            // A lost allocator ACK wastes a range but no file operation
            // reached COMMIT. A lost binding lock request is also retryable.
            let next = |db: &mut Conn| -> Result<u64> {
                Ok(rt
                    .block_on(db.exec_first(
                        "SELECT next_id FROM oceanfs_catalog.stores WHERE store_id=?",
                        (base.0.as_slice(),),
                    ))?
                    .unwrap())
            };
            let mut old = next(&mut db)?;
            let mut file = File::options().append(true).open(root.join("log"))?;
            for (mode, id) in [("lease_ack", base), ("statement", a)] {
                command(&format!("{mode} {:032x}", u128::from_be_bytes(id.0)))?;
                assert_eq!(
                    file.write(b"X").unwrap_err().raw_os_error(),
                    Some(Errno::EIO as i32)
                );
                command("wait")?;
                assert!(recovered.failure().is_none());
                assert_eq!(fs::read(root.join("log"))?, b"base");
                let new = next(&mut db)?;
                assert_eq!(new, old + 256);
                old = new;
            }
            file.write_all(b"Y")?;
            assert_eq!(fs::read(root.join("log"))?, b"baseY");
            let head: Option<u64> = rt.block_on(db.exec_first(
                "SELECT head_layer FROM oceanfs_catalog.volumes WHERE volume_id=?",
                (a.0.as_slice(),),
            ))?;
            assert_eq!(head, Some(old));
        }
        fs::write(root.join("new"), b"recovered")?;
        assert!(!right.path().join("new").try_exists()?);
        recovered.umount_and_join()?;
        run(&["drop", &name])?;
    }
    drop(log);
    healthy.umount_and_join()?;
    drop(batch);
    rt.block_on(pool.disconnect())?;
    run(&["drop", &sibling])?;
    run(&["drop", &source])?;
    Ok(())
}

fn interrupt_commit(
    root: &Path,
    mounted: &MountedWorkspace,
    a: Volume,
    fault: &str,
    command: &mut impl FnMut(&str) -> Result<()>,
    progress: &mut impl FnMut() -> Result<()>,
) -> Result<()> {
    let mut file = File::options()
        .read(true)
        .append(true)
        .open(root.join("log"))?;
    let queued = File::options()
        .read(true)
        .write(true)
        .open(root.join("queued"))?;
    let dir = File::open(root)?;
    let waiting = format!("/sys/fs/fuse/connections/{}/waiting", dir.metadata()?.dev());
    let mut bytes = [0; 8];
    let warm = File::open(root.join("warm"))?;
    warm.read_exact_at(&mut bytes, 0)?;
    assert_eq!(&bytes, b"original");
    assert_eq!(warm.metadata()?.len(), 8);
    command(&format!("{fault} {:032x}", u128::from_be_bytes(a.0)))?;
    thread::scope(|scope| -> Result<()> {
        let start = Instant::now();
        let write = scope.spawn(|| file.write(b"A"));
        command("wait")?;
        let second = scope.spawn(|| queued.write_at(b"x", 0));
        let fence = scope.spawn(|| dir.sync_all());
        // Even this exact cache hit must queue behind the current writer.
        let cached = scope.spawn(|| warm.read_at(&mut [0; 8], 0));
        let attr = scope.spawn(|| warm.metadata());
        while fs::read_to_string(&waiting)?.trim().parse::<u32>()? < 5 {
            ensure!(start.elapsed() < TIMEOUT, "requests never queued");
            thread::sleep(Duration::from_millis(1));
        }
        let before = Instant::now();
        progress()?;
        let healthy = before.elapsed();
        ensure!(
            !write.is_finished(),
            "healthy mount waited for failed commit"
        );
        if fault != "late_ack" {
            command("release")?;
        }
        disconnected(write.join().unwrap());
        disconnected(second.join().unwrap());
        disconnected(fence.join().unwrap());
        disconnected(cached.join().unwrap());
        disconnected(attr.join().unwrap());
        if fault == "late_ack" {
            command("release")?;
        }
        eprintln!(
            "{fault} {:?} {:?}, healthy I/O {healthy:?}",
            mounted.failure(),
            start.elapsed()
        );
        Ok(())
    })?;
    assert_eq!(
        mounted.failure(),
        Some(if fault == "late_ack" {
            Errno::ETIMEDOUT
        } else {
            Errno::EIO
        })
    );
    assert!(mounted.abort_error().is_none());
    disconnected(file.write(b"!"));
    disconnected(warm.read_at(&mut bytes, 0));
    disconnected(warm.metadata());
    disconnected(queued.read_at(&mut bytes, 0));
    disconnected(fs::read(root.join("log")));
    Ok(())
}
