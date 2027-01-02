//! Opt-in A/B on a disposable tenant. Both paths use real sessions, the same
//! protected view, the same pool and identical batches. Separate FUSE check below.
use super::*;
use crate::object::SMALL_BATCH;
use mysql_async::{OptsBuilder, PoolConstraints};
use std::sync::{Barrier, OnceLock};

const POOL: usize = 8;
const FILES: usize = 384;
const AGENTS: usize = 100;

fn sample(i: usize) -> Vec<u8> {
    let mut data = vec![i as u8; 1024];
    data[..8].copy_from_slice(&(i as u64).to_le_bytes());
    data
}

fn await_readers(pin: &Pin, count: usize) {
    let deadline = Instant::now() + TIMEOUT;
    while pin.subscribers() != count {
        assert!(
            Instant::now() < deadline,
            "observed {} of {count} readers",
            pin.subscribers()
        );
        thread::sleep(Duration::from_millis(1));
    }
}

fn test_pool() -> anyhow::Result<Pool> {
    let opts = Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?;
    let limits = opts
        .pool_opts()
        .clone()
        .with_constraints(PoolConstraints::new(POOL, POOL).unwrap());
    Ok(Pool::new(OptsBuilder::from_opts(opts).pool_opts(limits)))
}

fn hold_pool(pool: &Pool) -> Vec<Conn> {
    (0..POOL)
        .map(|_| Handle::current().block_on(pool.get_conn()).unwrap())
        .collect()
}

fn overlap(batch: &Baseline, sessions: &[VolumeSession], id: u64) {
    // Prevent dispatch until all requests have joined, independent of timing.
    let held = hold_pool(&batch.pool);
    batch.pin.checkouts.store(0, Ordering::Relaxed);
    thread::scope(|scope| {
        for session in sessions {
            scope.spawn(move || {
                let bytes = session.read(id, 3, 32).unwrap();
                assert_eq!(bytes.as_ref(), &sample(0)[3..35]);
            });
        }
        await_readers(&batch.pin, sessions.len());
        assert_eq!(batch.pin.checkouts.load(Ordering::Relaxed), 0);
        drop(held);
    });
    assert_eq!(batch.pin.checkouts.load(Ordering::Relaxed), 1);
    assert_eq!(batch.pin.subscribers(), 0);
    println!("range readers={} checkouts=1", sessions.len());
}

fn overlapping_groups(batch: &Baseline, sessions: &[VolumeSession], files: &[(u64, Vec<u8>)]) {
    let held = hold_pool(&batch.pool);
    batch.pin.checkouts.store(0, Ordering::Relaxed);
    thread::scope(|scope| {
        for (i, session) in sessions[..3].iter().enumerate() {
            let group = &files[i..i + 4];
            scope.spawn(move || {
                let rows = session
                    .read_small(group.iter().map(|f| f.0).collect())
                    .unwrap();
                assert_eq!(rows.len(), group.len());
                for (id, expected) in group {
                    let row = rows.iter().find(|r| r.0 == *id).unwrap();
                    assert_eq!(&row.1, expected);
                }
            });
        }
        await_readers(&batch.pin, 3);
        drop(held);
    });
    assert_eq!(batch.pin.checkouts.load(Ordering::Relaxed), 1);
}

fn timeouts(batch: &Baseline, sessions: &mut [VolumeSession], id: u64) {
    sessions[0].io_timeout = Duration::from_millis(500);
    let held = hold_pool(&batch.pool);
    batch.pin.checkouts.store(0, Ordering::Relaxed);
    thread::scope(|scope| {
        let first = scope.spawn(|| sessions[0].read(id, 0, 16));
        await_readers(&batch.pin, 1);
        let second = scope.spawn(|| sessions[1].read(id, 0, 16));
        await_readers(&batch.pin, 2);
        assert_eq!(first.join().unwrap().unwrap_err().0, Errno::ETIMEDOUT);
        await_readers(&batch.pin, 1);
        drop(held);
        assert_eq!(second.join().unwrap().unwrap().as_ref(), &sample(0)[..16]);
    });
    assert_eq!(batch.pin.checkouts.load(Ordering::Relaxed), 1);
    let held = hold_pool(&batch.pool);
    assert_eq!(sessions[0].read(id, 0, 16).unwrap_err().0, Errno::ETIMEDOUT);
    await_readers(&batch.pin, 0);
    drop(held);
    sessions[0].io_timeout = TIMEOUT;
    assert_eq!(
        sessions[0].read(id, 0, 16).unwrap().as_ref(),
        &sample(0)[..16]
    );
    assert_eq!(batch.pin.checkouts.load(Ordering::Relaxed), 2);
}

fn scan_files(session: &VolumeSession, files: &[(u64, Vec<u8>)], shared: bool) -> Vec<u128> {
    let mut times = Vec::with_capacity(files.len().div_ceil(SMALL_BATCH));
    for group in files.chunks(SMALL_BATCH) {
        let ids = group.iter().map(|r| r.0).collect::<Vec<_>>();
        let now = Instant::now();
        let mut rows = if shared {
            session.read_small(ids)
        } else {
            session
                .plan(&ids)
                .run(async |db, v| v.read_small(db, ids).await)
        }
        .unwrap();
        times.push(now.elapsed().as_micros());
        rows.sort_unstable_by_key(|r| r.0);
        assert_eq!(rows.len(), group.len());
        for ((id, bytes), (expected, data)) in rows.iter().zip(group) {
            assert_eq!(id, expected);
            assert_eq!(bytes, data);
        }
    }
    times
}

fn scan(batch: &Baseline, sessions: &[VolumeSession], files: &[(u64, Vec<u8>)], shared: bool) {
    let start = Barrier::new(sessions.len());
    let clock = OnceLock::new();
    batch.pin.checkouts.store(0, Ordering::Relaxed);
    let mut times = vec![];
    let elapsed = thread::scope(|scope| {
        let mut handles = vec![];
        for session in sessions {
            let gate = &start;
            let clock = &clock;
            handles.push(scope.spawn(move || {
                gate.wait();
                clock.get_or_init(Instant::now);
                let times = scan_files(session, files, shared);
                (Instant::now(), times)
            }));
        }
        let end = handles
            .into_iter()
            .map(|handle| {
                let (end, samples) = handle.join().unwrap();
                times.extend(samples);
                end
            })
            .max()
            .unwrap();
        end - *clock.get().unwrap()
    });
    times.sort_unstable();
    let physical = batch.pin.checkouts.load(Ordering::Relaxed);
    assert!(physical > 0 && physical <= times.len() as u64);
    if !shared {
        assert_eq!(physical, times.len() as u64);
    }
    println!(
        "scan n={} mode={} groups={} checkouts={physical} elapsed_us={} p50_us={} p99_us={}",
        sessions.len(),
        if shared { "P2" } else { "P1" },
        times.len(),
        elapsed.as_micros(),
        times[times.len() / 2],
        times[times.len() * 99 / 100]
    );
}

#[tokio::test]
#[ignore = "creates 100 workspaces in a disposable MySQL-mode tenant"]
async fn shared_scan() -> anyhow::Result<()> {
    let path = tempfile::tempdir()?;
    for i in 0..FILES {
        fs::write(path.path().join(format!("f{i:03}")), sample(i))?;
    }
    fs::write(path.path().join("a"), b"base")?;
    fs::write(path.path().join("b"), b"base")?;
    let pool = test_pool()?;
    let seed = name();
    let mut db = pool.get_conn().await?;
    let base = seed.import(&mut db, path.path(), Import::Batched).await?;
    drop(db);
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let rt = Handle::current();
        let first = name();
        let (batch, a) = rt.block_on(Baseline::start(pool.clone(), base, &first))?;
        let mut children = vec![(a, first)];
        for _ in 1..AGENTS {
            let child = name();
            children.push((rt.block_on(batch.fork(&child))?, child));
        }
        let mut sessions = Vec::new();
        for (id, _) in &children {
            sessions.push(rt.block_on(batch.session(*id, false, TIMEOUT, uncertain))?);
        }
        let mut files: Vec<_> = (0..FILES)
            .map(|i| {
                (
                    sessions[0]
                        .lookup(ROOT, format!("f{i:03}").as_bytes())
                        .unwrap(),
                    sample(i),
                )
            })
            .collect();
        let first = files[0].0;
        let a = sessions[0].lookup(ROOT, b"a").unwrap();
        let b = sessions[0].lookup(ROOT, b"b").unwrap();
        for (i, s) in sessions.iter().enumerate() {
            let (own, other) = if i % 2 == 0 { (a, b) } else { (b, a) };
            s.write(own, 0, &[i as u8; 4]);
            assert!(s.plan(&[first, own]).pin.is_none());
            assert!(s.plan(&[first, other]).pin.is_some());
            let rows = s.read_small(vec![first, own, other]).unwrap();
            assert_eq!(rows.len(), 3);
            for (id, data) in rows {
                if id == own {
                    assert_eq!(data.as_ref(), [i as u8; 4]);
                } else if id == other {
                    assert_eq!(data.as_ref(), b"base");
                } else {
                    assert_eq!(data, sample(0));
                }
            }
        }
        overlap(&batch, &sessions[..2], first);
        overlap(&batch, &sessions, first);
        overlapping_groups(&batch, &sessions, &files);
        timeouts(&batch, &mut sessions, first);

        files.sort_by_key(|r| r.0);
        for n in [1, 10, AGENTS] {
            for round in 0..3 {
                for shared in [round % 2 == 1, round % 2 == 0] {
                    scan(&batch, &sessions[..n], &files, shared);
                }
            }
        }
        staggered(&batch, &sessions, &files);
        // Every pool connection is busy. Whole-file and partial hits
        // still finish without checkout, even through a different session.
        let held = hold_pool(&pool);
        sessions[1].io_timeout = Duration::from_millis(500);
        let id = files[0].0;
        assert_eq!(sessions[1].read(id, 3, 16).unwrap(), files[0].1[3..19]);
        let rows = sessions[1].read_small(vec![id, files[1].0]).unwrap();
        assert_eq!(rows.len(), 2);
        drop(held);
        // A private write excludes the entire mixed query. It must not
        // replace the cached immutable value seen by another workspace.
        sessions[0].write(id, 0, b"edit");
        let rows = sessions[0].read_small(vec![id, files[1].0]).unwrap();
        assert_eq!(&rows.iter().find(|r| r.0 == id).unwrap().1[..4], b"edit");
        assert_eq!(sessions[1].read(id, 0, 4).unwrap(), files[0].1[..4]);
        drop(sessions);
        let reopened = rt.block_on(batch.session(children[0].0, true, TIMEOUT, uncertain))?;
        assert!(reopened.plan(&[first]).pin.is_none());
        assert_eq!(reopened.read(a, 0, 4).unwrap().as_ref(), [0; 4]);
        drop(reopened);
        drop(batch);
        let mut db = rt.block_on(pool.get_conn())?;
        children.push((base, seed));
        for (id, workspace) in children {
            rt.block_on(Guard::lock(id)?.reclaim(&mut db, Some(&workspace)))?;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires Linux FUSE and a disposable MySQL-mode tenant"]
async fn shared_direct_mounts() -> anyhow::Result<()> {
    use crate::{fuse::OceanFs, mountinfo::PREFIX};
    use fuser::{Config, MountOption, Session};
    use std::os::unix::fs::{FileExt, OpenOptionsExt};

    let pool = test_pool()?;
    let path = tempfile::tempdir()?;
    fs::write(path.path().join("shared"), [42; 8192])?;
    let mut db = pool.get_conn().await?;
    let (source, a, b) = (name(), name(), name());
    let base = source.import(&mut db, path.path(), Import::Batched).await?;
    drop(db);
    // A single physical slot is enough for both mounts. The other
    // request must join before it competes for the slot.
    let limits = Capacity {
        requests: 4,
        connections: 1,
        bytes: 64 << 10,
    };
    let runtime = WorkspaceRuntime::new(pool.clone(), limits, limits)?;
    let (batch, first) = runtime.start(base, &a).await?;
    let other = batch.fork(&b).await?;
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let rt = Handle::current();
        let mut mounts = Vec::new();
        let mut files = Vec::new();
        for child in [first, other] {
            let storage = rt.block_on(batch.session(child, true, TIMEOUT, uncertain))?;
            let root = tempfile::tempdir()?;
            let mut config = Config::default();
            config.mount_options = vec![
                MountOption::FSName(format!("{PREFIX}{}", child.database())),
                MountOption::Subtype("oceanfs".into()),
                MountOption::RO,
                MountOption::DefaultPermissions,
            ];
            let mount = Session::new(OceanFs::new(storage), root.path(), &config)?.spawn()?;
            files.push(
                fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(nix::libc::O_DIRECT)
                    .open(root.path().join("shared"))?,
            );
            mounts.push((mount, root));
        }
        let held = hold_pool(&pool);
        thread::scope(|scope| {
            for file in &files {
                scope.spawn(move || {
                    let mut data = [0; 4096];
                    file.read_exact_at(&mut data, 4096).unwrap();
                    assert_eq!(data, [42; 4096]);
                });
            }
            await_readers(&batch.pin, 2);
            drop(held);
        });
        assert_eq!(batch.pin.checkouts.load(Ordering::Relaxed), 1);
        drop(files);
        for (mount, _root) in mounts {
            mount.umount_and_join()?;
        }
        drop(batch);
        let mut db = rt.block_on(pool.get_conn())?;
        for (id, workspace) in [(first, a), (other, b), (base, source)] {
            rt.block_on(Guard::lock(id)?.reclaim(&mut db, Some(&workspace)))?;
        }
        Ok(())
    })
    .await?
}

// Ten non-overlapping waves with ten sessions per wave. Each trial starts
// cold. Synchronize only the wave boundaries, never the individual queries.
fn staggered(batch: &Baseline, sessions: &[VolumeSession], files: &[(u64, Vec<u8>)]) {
    let groups = files.len().div_ceil(SMALL_BATCH);
    for budget in [0, 512 << 10, 512 << 10, 0, 0, 512 << 10] {
        batch.set_read_cache(budget);
        batch.pin.checkouts.store(0, Ordering::Relaxed);
        let start = Instant::now();
        let mut times = vec![];
        for wave in sessions.chunks(10) {
            thread::scope(|scope| {
                let handles: Vec<_> = wave
                    .iter()
                    .map(|session| scope.spawn(move || scan_files(session, files, true)))
                    .collect();
                for handle in handles {
                    times.extend(handle.join().unwrap());
                }
            });
        }
        let elapsed = start.elapsed();
        let queries = batch.pin.checkouts.load(Ordering::Relaxed) as usize;
        assert_eq!(times.len(), groups * sessions.len());
        if budget == 0 {
            assert!(queries >= groups * sessions.len().div_ceil(10));
        } else {
            assert_eq!(queries, groups);
        }
        times.sort_unstable();
        println!(
            "waves budget={budget} groups={} checkouts={queries} elapsed_us={} p99_us={}",
            times.len(),
            elapsed.as_micros(),
            times[times.len() * 99 / 100]
        );
    }
}

#[tokio::test]
#[ignore = "requires two writable Linux FUSE mounts, fusectl and a disposable MySQL-mode tenant"]
async fn cached_mounts() -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt;
    const COUNT: usize = 64;
    let pool = test_pool()?;
    let tree = tempfile::tempdir()?;
    let files: Vec<_> = (0..COUNT)
        .map(|n| (format!("f{n:03}"), sample(n)))
        .collect();
    for (name, data) in &files {
        fs::write(tree.path().join(name), data)?;
    }
    let (source, a, b) = (name(), name(), name());
    let mut db = pool.get_conn().await?;
    let base = source.import(&mut db, tree.path(), Import::Batched).await?;
    drop(db);
    let capacity = Capacity {
        requests: 16,
        connections: 2,
        bytes: 128 << 10,
    };
    let runtime = WorkspaceRuntime::new(
        pool.clone(),
        capacity,
        Capacity {
            connections: 1,
            bytes: 64 << 10,
            ..capacity
        },
    )?;
    let (batch, first) = runtime.start(base, &a).await?;
    let other = batch.fork(&b).await?;
    let left = tempfile::tempdir()?;
    let right = tempfile::tempdir()?;
    let mount_a = batch.mount_writable(first, left.path(), TIMEOUT).await?;
    let mount_b = batch.mount_writable(other, right.path(), TIMEOUT).await?;
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let rt = Handle::current();
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        // Measure the initial metadata work separately from pathname reopens.
        drop(hold_pool(&pool));
        let metrics = pool.metrics();
        let returned = || {
            let deadline = Instant::now() + TIMEOUT;
            while metrics.connections_in_pool.load(Ordering::Acquire) != POOL {
                assert!(Instant::now() < deadline, "pool did not drain");
                thread::sleep(Duration::from_millis(1));
            }
            metrics.connection_returned_to_pool.load(Ordering::Relaxed)
        };
        let cold = returned();
        let mut handles = Vec::new();
        for root in [&left, &right] {
            for (name, data) in &files {
                handles.push((fs::File::open(root.path().join(name))?, data));
            }
        }
        let opens = returned() - cold;
        println!("cold opens={} leases={opens}", handles.len());
        assert!(opens < COUNT);
        // pread on already open descriptors. 2 KiB requests bypass the
        // mount's 4 KiB scan hints. Both mounts use P4's FOPEN_DIRECT_IO.
        let scan = || -> anyhow::Result<()> {
            let mut buf = [0; 2048];
            for (fd, expected) in &handles {
                let n = fd.read_at(&mut buf, 0)?;
                assert_eq!(&buf[..n], expected.as_slice());
            }
            Ok(())
        };
        scan()?;
        for budget in [0, 128 << 10, 128 << 10, 0, 0, 128 << 10] {
            batch.set_read_cache(budget);
            for pass in 0..2 {
                batch.pin.checkouts.store(0, Ordering::Relaxed);
                let start = Instant::now();
                scan()?;
                let elapsed = start.elapsed();
                let physical = batch.pin.checkouts.load(Ordering::Relaxed) as usize;
                assert_eq!(physical, match (budget, pass) {
                    (0, _) => COUNT * 2,
                    (_, 0) => COUNT,
                    _ => 0,
                });
                println!("mounted budget={budget} pass={pass} reads={} checkouts={physical} elapsed_us={}",
                    handles.len(), elapsed.as_micros());
            }
            // Start cold again. A prefix matching the exact file size
            // should also answer the follow-up EOF probe and B's read.
            batch.set_read_cache(budget);
            batch.pin.checkouts.store(0, Ordering::Relaxed);
            let before = returned();
            let start = Instant::now();
            for root in [&left, &right] {
                for (name, data) in &files {
                    assert_eq!(&fs::read(root.path().join(name))?, data);
                }
            }
            let elapsed = start.elapsed();
            let leases = returned() - before;
            let content = batch.pin.checkouts.load(Ordering::Relaxed);
            println!("reopen budget={budget} content={content} leases={leases} elapsed_us={}", elapsed.as_micros());
            assert_eq!(leases as u64, content, "warm path required a metadata checkout");
            if budget != 0 {
                assert_eq!(content, COUNT as u64);
            }
        }

        batch.pin.checkouts.store(0, Ordering::Relaxed);
        // A hot reply must obey the same per-workspace limits as a miss.
        let c = name();
        let third = rt.block_on(batch.fork(&c))?;
        let session = Arc::new(rt.block_on(batch.session(third, true, TIMEOUT, uncertain))?);
        let id = session.lookup(ROOT, b"f000").unwrap();
        assert_eq!(session.fetch(id, 0, 65537).unwrap_err().0, Errno::EFBIG);
        let permits: Vec<_> = (0..16).map(|_| session.begin().unwrap()).collect();
        assert_eq!(session.fetch(id, 0, 8).unwrap_err().0, Errno::EAGAIN);
        drop(permits);
        assert_eq!(session.fetch(id, 0, 8).unwrap(), files[0].1[..8]);
        drop(session);

        // Same inode, different byte range. Never consult a warm base
        // object once this session has modified or replaced it.
        let file = &handles[0].0;
        let sibling = &handles[COUNT].0;
        let mut buf = [0; 16];
        file.read_exact_at(&mut buf, 3)?;
        assert_eq!(buf, files[0].1[3..19]);
        let target = left.path().join("f000");
        let held = hold_pool(&pool);
        assert_eq!(fs::metadata(&target)?.ino(), file.metadata()?.ino());
        drop(held);
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600))?;
        assert_eq!(file.metadata()?.mode() & 0o777, 0o600);
        fs::write(&target, b"private")?;
        assert_eq!(file.metadata()?.len(), 7);
        assert_eq!(sibling.metadata()?.len(), 1024);
        assert_eq!(file.read_at(&mut buf, 0)?, 7);
        assert_eq!(&buf[..7], b"private");
        fs::remove_file(&target)?;
        fs::write(&target, b"replacement")?;
        assert_eq!(fs::read(&target)?, b"replacement");
        assert_ne!(fs::metadata(&target)?.ino(), file.metadata()?.ino());
        assert_eq!(file.metadata()?.nlink(), 0);
        assert_eq!(file.metadata()?.len(), 7);
        let nested = left.path().join("nested");
        fs::create_dir(&nested)?;
        let victim = nested.join("victim");
        fs::write(&victim, b"old")?;
        let old = fs::File::open(&victim)?;
        let moved = fs::metadata(&target)?.ino();
        assert_eq!(old.metadata()?.len(), 3);
        fs::rename(&target, &victim)?;
        assert!(!target.try_exists()?);
        assert_eq!(fs::metadata(&victim)?.ino(), moved);
        assert_eq!(old.metadata()?.nlink(), 0);
        assert_eq!(old.metadata()?.len(), 3);
        drop(old);
        assert_eq!(file.read_at(&mut buf, 0)?, 7);
        assert_eq!(&buf[..7], b"private");
        sibling.read_exact_at(&mut buf, 0)?;
        assert_eq!(buf, files[0].1[..16]);
        assert_eq!(batch.pin.checkouts.load(Ordering::Relaxed), 0);
        let weak = Arc::downgrade(&batch.pin);
        drop(batch);
        assert!(weak.upgrade().is_none());
        sibling.read_exact_at(&mut buf, 0)?;
        assert_eq!(buf, files[0].1[..16]);
        drop(handles);
        mount_a.umount_and_join()?;
        mount_b.umount_and_join()?;
        let mut db = rt.block_on(pool.get_conn())?;
        for (id, workspace) in [(first, a), (other, b), (third, c), (base, source)] {
            rt.block_on(Guard::lock(id)?.reclaim(&mut db, Some(&workspace)))?;
        }
        Ok(())
    }).await?
}
