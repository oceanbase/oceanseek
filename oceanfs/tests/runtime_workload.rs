//! Opt-in mixed workload. One fresh batch, three writable mounts, one pool.
#![cfg(target_os = "linux")]

use anyhow::{Context, Result, ensure};
use mysql_async::{Opts, OptsBuilder, Pool, PoolConstraints};
use oceanfs::{Capacity, Import, WorkspaceRuntime, catalog::Workspace, lifecycle::Guard};
use std::{
    fs,
    path::Path,
    process::Command,
    sync::{Barrier, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

const POOL: usize = 8;
const TIMEOUT: Duration = Duration::from_secs(30);
const HEADER: &str = "src/d00/h00.h";

fn run(root: &Path, cmd: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new(cmd[0])
        .args(&cmd[1..])
        .current_dir(root)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("LC_ALL", "C")
        .output()
        .with_context(|| format!("starting {}", cmd[0]))?;
    ensure!(
        out.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(out.stdout)
}

fn header(value: usize) -> String {
    format!("#define VALUE {value} /* needle */\n")
}

// Twelve translation units, each with 31 local headers. A single private
// header changes the result of the program in each fork.
fn fixture(root: &Path, units: usize) -> Result<()> {
    fs::create_dir(root.join("out"))?;
    fs::write(root.join("out/.keep"), [])?;
    let mut rules = String::from("all: out/check\nout/check:");
    let mut main = String::new();
    for d in 0..units {
        let dir = root.join(format!("src/d{d:02}"));
        fs::create_dir_all(&dir)?;
        let mut source = String::from("/* needle */\n");
        for h in 0..31 {
            let name = format!("h{h:02}.h");
            fs::write(
                dir.join(&name),
                if h == 0 {
                    header(0)
                } else {
                    format!("/* needle {d} {h} */\n")
                },
            )?;
            source.push_str(&format!("#include \"{name}\"\n"));
        }
        source.push_str(&format!("int unit{d}(void) {{ return VALUE; }}\n"));
        fs::write(dir.join("unit.c"), source)?;
        rules.push_str(&format!(" out/d{d:02}.o"));
        main.push_str(&format!("int unit{d}(void);\n"));
    }
    main.push_str("int main(void) { return 0");
    for d in 0..units {
        main.push_str(&format!(" + unit{d}()"));
    }
    main.push_str(" == 3 ? 0 : 1; }\n");
    fs::write(root.join("main.c"), main)?;
    rules.push_str(" main.c\n\tgcc -o $@ $^\nout/%.o: src/%/unit.c\n\tgcc -O2 -c $< -o $@\n");
    fs::write(root.join("Makefile"), rules)?;
    run(root, &["git", "init", "-q"])?;
    run(root, &["git", "add", "."])?;
    run(
        root,
        &[
            "git",
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "fixture",
        ],
    )?;
    run(root, &["git", "gc", "--quiet"])?;
    Ok(())
}

// Wait for mysql_async's recycler outside the timed interval.
fn returns(pool: &Pool) -> usize {
    let metrics = pool.metrics();
    let deadline = Instant::now() + TIMEOUT;
    while metrics.connections_in_pool.load(Ordering::Acquire) != POOL {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    metrics.connection_returned_to_pool.load(Ordering::Relaxed)
}

fn measure(pool: &Pool, roots: &[tempfile::TempDir], units: usize) -> Result<()> {
    let commands: [&[&str]; 3] = [
        &[
            "rg",
            "--no-config",
            "-j4",
            "--with-filename",
            "needle",
            "src",
        ],
        &[
            "git",
            "--no-optional-locks",
            "status",
            "--porcelain=v1",
            "-uall",
        ],
        &["make", "-s", "-j4"],
    ];
    for (i, root) in roots.iter().enumerate() {
        fs::write(root.path().join(HEADER), header(i + 1))?;
    }
    let start = Barrier::new(4);
    let before = returns(pool);
    let (results, elapsed) = thread::scope(|s| {
        let jobs: Vec<_> = roots
            .iter()
            .zip(commands)
            .map(|(root, cmd)| {
                s.spawn(|| {
                    start.wait();
                    let now = Instant::now();
                    let output = run(root.path(), cmd);
                    (output, now.elapsed())
                })
            })
            .collect();
        let now = Instant::now();
        start.wait();
        let results: Vec<_> = jobs.into_iter().map(|t| t.join().unwrap()).collect();
        (results, now.elapsed())
    });
    let leases = returns(pool) - before;
    let mut outputs = vec![];
    let mut times = vec![];
    for (result, time) in results {
        outputs.push(String::from_utf8(result?)?);
        times.push(time.as_micros());
    }
    assert_eq!(outputs[0].lines().count(), units * 32);
    assert!(outputs[0].contains(&format!("{HEADER}:{}", header(1))));
    assert_eq!(outputs[1], format!(" M {HEADER}\n"));
    for (i, root) in roots.iter().enumerate() {
        assert_eq!(fs::read_to_string(root.path().join(HEADER))?, header(i + 1));
        assert_eq!(
            fs::read_dir(root.path().join("out"))?.count(),
            if i == 2 { units + 2 } else { 1 }
        );
    }
    // Direct-I/O mounts need not support mapping an executable.
    let local = tempfile::tempdir()?;
    fs::copy(
        roots[2].path().join("out/check"),
        local.path().join("check"),
    )?;
    run(local.path(), &["./check"])?;
    println!(
        "mixed leases={leases} rg_us={} git_us={} make_us={} elapsed_us={}",
        times[0],
        times[1],
        times[2],
        elapsed.as_micros()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable tenant, writable fusectl, Git, rg, GNU Make and GCC"]
async fn mixed_mounts() -> Result<()> {
    let opts = Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?;
    let limits = opts
        .pool_opts()
        .clone()
        .with_constraints(PoolConstraints::new(POOL, POOL).unwrap());
    let pool = Pool::new(OptsBuilder::from_opts(opts).pool_opts(limits));
    let mut connections = Vec::new();
    for _ in 0..POOL {
        connections.push(pool.get_conn().await?);
    }
    let mut db = connections.pop().unwrap();
    drop(connections);
    let tree = tempfile::tempdir()?;
    let units =
        std::env::var("OCEANFS_TEST_UNITS").map_or(Ok(12), |value| value.parse::<usize>())?;
    anyhow::ensure!((1..=99).contains(&units), "expected 1 to 99 build units");
    fixture(tree.path(), units)?;
    let name = || {
        format!("mixed-{}", rand::random::<u64>())
            .parse::<Workspace>()
            .unwrap()
    };
    let source = name();
    let base = source.import(&mut db, tree.path(), Import::Batched).await?;
    drop(db);
    let total = Capacity {
        requests: 32,
        connections: POOL,
        bytes: 4 << 20,
    };
    let runtime = WorkspaceRuntime::new(
        pool.clone(),
        total,
        Capacity {
            connections: 4,
            ..total
        },
    )?;
    let first = name();
    let (batch, child) = runtime.start(base, &first).await?;
    batch.set_read_cache(512 << 10);
    let mut children = vec![(child, first)];
    for _ in 1..3 {
        let target = name();
        children.push((batch.fork(&target).await?, target));
    }
    let mut roots = vec![];
    let mut mounts = vec![];
    for (id, _) in &children {
        let root = tempfile::tempdir()?;
        mounts.push(batch.mount_writable(*id, root.path(), TIMEOUT).await?);
        roots.push(root);
    }
    let result = measure(&pool, &roots, units);
    for mount in mounts {
        mount.umount_and_join()?;
    }
    drop(batch);
    let mut db = pool.get_conn().await?;
    children.push((base, source));
    for (id, name) in children {
        Guard::lock(id)?.reclaim(&mut db, Some(&name)).await?;
    }
    result
}
