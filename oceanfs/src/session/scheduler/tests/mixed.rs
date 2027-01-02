//! Compare caller threads, async tasks and async tasks with workspace turns.
//! Uses the same sessions and protected content in all three configurations.
use super::*;
use crate::Import;
use mysql_async::{OptsBuilder, PoolConstraints, prelude::Queryable};
use std::{fs, sync::OnceLock, thread};
use tokio::sync::Barrier;

const ACTIVE: usize = 30;
const REGISTERED: usize = 1000;
const POOL: usize = 8;
const HOT: usize = 24;
const BLOCK: usize = 32 << 10;

fn name() -> Workspace {
    format!("mix-{}", rand::random::<u64>()).parse().unwrap()
}

fn usage() -> (usize, usize, usize) {
    fn get(file: &str, key: &str) -> usize {
        fs::read_to_string(file)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }
    let stat = fs::read_to_string("/proc/self/stat").unwrap();
    let ticks = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .skip(11)
        .take(2)
        .map(|s| s.parse::<usize>().unwrap())
        .sum();
    (
        get("/proc/self/status", "Threads:"),
        get("/proc/self/smaps_rollup", "Pss:"),
        ticks,
    )
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Threads,
    Async,
    Fair,
}

struct Trial {
    start: Barrier,
    clock: OnceLock<Instant>,
    shared: Vec<u64>,
    local: u64,
    pool: Pool,
    pool_wait: AtomicU64,
}

struct Sample {
    index: usize,
    times: Vec<u128>,
    end: Instant,
}

async fn work(i: usize, s: Arc<VolumeSession>, t: Arc<Trial>) -> Sample {
    let mut times = Vec::new();
    t.start.wait().await;
    t.clock.get_or_init(Instant::now);
    let metrics = t.pool.metrics();
    let count = match i {
        0..=1 => 32,
        2..=9 => 24,
        10..=25 => 24,
        _ => 10,
    };
    for j in 0..count {
        let start = Instant::now();
        match i {
            0..=1 => {
                let bytes = s.range(t.local, 0, BLOCK as u32).await.unwrap();
                assert_eq!(bytes.as_ref(), &[i as u8; BLOCK]);
            }
            2..=9 => {
                let group = &t.shared[j * 16..j * 16 + 16];
                let mut bytes = s.batch(group.to_vec()).await.unwrap();
                bytes.sort_unstable_by_key(|r| r.0);
                assert_eq!(bytes.len(), group.len());
                for ((id, data), expected) in bytes.iter().zip(group) {
                    assert_eq!(id, expected);
                    assert_eq!(data.as_ref(), [17; 1024]);
                }
            }
            10..=25 => {
                let data = s.range(t.local, j as u64, 64).await.unwrap();
                assert_eq!(data.as_ref(), [i as u8; 64]);
            }
            _ => {
                s.modify(
                    t.local,
                    Edit::Write {
                        offset: 0,
                        data: &[i as u8, j as u8],
                    },
                )
                .await
                .unwrap();
            }
        }
        times.push(start.elapsed().as_micros());
        t.pool_wait.fetch_max(
            metrics.active_wait_requests.load(Ordering::Relaxed) as u64,
            Ordering::Relaxed,
        );
        if (10..=25).contains(&i) && j + 1 < count {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    Sample {
        index: i,
        times,
        end: Instant::now(),
    }
}

// A returned connection may still be resetting in mysql_async's recycler.
// Sample cumulative returns only at quiescence and outside the timed region.
async fn drained(pool: &Pool) {
    let metrics = pool.metrics();
    tokio::time::timeout(Duration::from_secs(10), async {
        while metrics.connections_in_pool.load(Ordering::Acquire) != POOL {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

async fn trial(
    mode: Mode,
    runtime: &WorkspaceRuntime,
    sessions: &mut [Arc<VolumeSession>],
    shared: &[u64],
    local: u64,
) {
    for s in sessions.iter_mut() {
        let session = Arc::get_mut(s).unwrap();
        session.lane =
            (mode == Mode::Fair).then(|| Arc::new(Lane::new(&runtime.scheduler, session.volume)));
    }
    let jobs: Vec<_> = (0..ACTIVE)
        .flat_map(|i| std::iter::repeat_n(i, if i < 2 { HOT } else { 1 }))
        .collect();
    let t = Arc::new(Trial {
        start: Barrier::new(jobs.len() + 1),
        clock: OnceLock::new(),
        local,
        shared: shared.to_vec(),
        pool: runtime.pool.clone(),
        pool_wait: AtomicU64::new(0),
    });
    empty(runtime);
    runtime.scheduler.state.lock().unwrap().peak = Usage::default();
    let mut threads = vec![];
    let mut tasks = vec![];
    for i in jobs {
        let job = work(i, sessions[i].clone(), t.clone());
        if mode == Mode::Threads {
            let rt = Handle::current();
            threads.push(thread::spawn(move || rt.block_on(job)));
        } else {
            tasks.push(tokio::spawn(job));
        }
    }
    let metrics = runtime.pool.metrics();
    drained(&runtime.pool).await;
    let before = metrics.connection_returned_to_pool.load(Ordering::Relaxed);
    let (workers, pss, cpu) = usage();
    t.start.wait().await;
    let mut samples = vec![];
    for job in threads {
        samples.push(job.join().unwrap());
    }
    for job in tasks {
        samples.push(job.await.unwrap());
    }
    let start = *t.clock.get().unwrap();
    let end = samples.iter().map(|r| r.end).max().unwrap();
    let elapsed = (end - start).as_micros();
    let used = usage().2 - cpu;
    drained(&runtime.pool).await;
    let returns = metrics.connection_returned_to_pool.load(Ordering::Relaxed) - before;
    let mut point = vec![];
    let mut write = vec![];
    let mut scan = Duration::ZERO;
    for sample in samples {
        match sample.index {
            2..=9 => scan = scan.max(sample.end - start),
            10..=25 => point.extend(sample.times),
            26.. => write.extend(sample.times),
            _ => {}
        }
    }
    point.sort_unstable();
    write.sort_unstable();
    // 1,536 private bulk reads, 384 private points, 40 committed writes,
    // and 24..192 coalesced scan groups.
    assert!((1984..=2152).contains(&returns));
    assert_eq!(point.len(), 384);
    assert_eq!(write.len(), 40);
    empty(runtime);
    let (io, bytes) = {
        let state = runtime.scheduler.state.lock().unwrap();
        (state.peak.running, state.peak.bytes)
    };
    if mode == Mode::Fair {
        assert!((1..=POOL).contains(&io));
        assert!(bytes <= runtime.scheduler.total.bytes);
    }
    println!(
        "MIX {mode:?} us={elapsed} scan={} point50={} point99={} write_max={} leases={returns} threads={workers} pss={pss} ticks={used} pool_wait={} io={io} bytes={bytes}",
        scan.as_micros(),
        point[point.len() / 2],
        point[point.len() * 99 / 100],
        write[write.len() - 1],
        t.pool_wait.load(Ordering::Relaxed)
    );
    for (i, s) in sessions.iter().enumerate().skip(26) {
        assert_eq!(s.range(local, 0, 2).await.unwrap().as_ref(), [i as u8, 9]);
    }
}

// With all connections held, enqueue a read, a write, a fence and a
// later read. Only the first read can have a physical turn. Cancelling a
// queued writer cannot publish an edit or leave a hole in the read queue.
async fn ordering(rt: &WorkspaceRuntime, s: &VolumeSession, local: u64, held: Vec<Conn>) {
    let mut read = Box::pin(s.range(local, 0, 1));
    pending(read.as_mut()).await;
    let mut cancelled = Box::pin(s.modify(
        local,
        Edit::Write {
            offset: 0,
            data: &[91],
        },
    ));
    pending(cancelled.as_mut()).await;
    drop(cancelled);
    let mut write = Box::pin(s.modify(
        local,
        Edit::Write {
            offset: 0,
            data: &[55],
        },
    ));
    pending(write.as_mut()).await;
    let mut fence = Box::pin(s.fence());
    pending(fence.as_mut()).await;
    let mut later = Box::pin(s.range(local, 0, 1));
    pending(later.as_mut()).await;
    assert_eq!(rt.scheduler.state.lock().unwrap().usage.running, 1);
    drop(held);
    assert_eq!(read.await.unwrap()[0], 0);
    pending(fence.as_mut()).await;
    write.await.unwrap();
    fence.await.unwrap();
    assert_eq!(later.await.unwrap()[0], 55);
    s.modify(
        local,
        Edit::Write {
            offset: 0,
            data: &[0],
        },
    )
    .await
    .unwrap();
    empty(rt);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "creates 1000 layered workspaces on a disposable Linux tenant"]
async fn mixed_load() -> anyhow::Result<()> {
    let path = tempfile::tempdir()?;
    fs::write(path.path().join("local"), [0; BLOCK])?;
    for n in 0..384 {
        fs::write(path.path().join(format!("f{n:03}")), [17; 1024])?;
    }
    let opts = Opts::from_url(&std::env::var("OCEANFS_TEST_URL")?)?;
    let limits = opts
        .pool_opts()
        .clone()
        .with_constraints(PoolConstraints::new(POOL, POOL).unwrap());
    let pool = Pool::new(OptsBuilder::from_opts(opts).pool_opts(limits));
    let runtime = WorkspaceRuntime::new(
        pool.clone(),
        Capacity {
            requests: 256,
            connections: POOL,
            bytes: 512 << 10,
        },
        Capacity {
            requests: 32,
            connections: 2,
            bytes: 128 << 10,
        },
    )?;
    let seed = name();
    let mut db = pool.get_conn().await?;
    let base = seed.import(&mut db, path.path(), Import::Batched).await?;
    let shared: Vec<u64> = db
        .query(format!(
            "SELECT file_id FROM {}.entries WHERE layer_id=0 AND name <> 'local' ORDER BY file_id",
            base.database()
        ))
        .await?;
    assert_eq!(shared.len(), 384);
    let local = db
        .query_first::<u64, _>(format!(
            "SELECT file_id FROM {}.entries WHERE layer_id=0 AND name='local'",
            base.database()
        ))
        .await?
        .unwrap();
    drop(db);
    let first = name();
    let (batch, id) = runtime.start(base, &first).await?;
    let mut children = vec![(id, first)];
    for i in 1..REGISTERED {
        if i == ACTIVE {
            println!("registered={i} usage={:?}", usage());
        }
        let child = name();
        children.push((batch.fork(&child).await?, child));
    }
    empty(&runtime);
    let mut db = pool.get_conn().await?;
    let rows = db
        .exec_first::<u64, _, _>(
            "SELECT COUNT(*) FROM oceanfs_catalog.volumes WHERE store_id=? AND volume_id<>store_id",
            (base.0.as_slice(),),
        )
        .await?;
    assert_eq!(rows, Some(REGISTERED as u64));
    drop(db);
    println!("registered={REGISTERED} usage={:?}", usage());
    let mut sessions = Vec::new();
    for (i, (id, _)) in children.iter().take(ACTIVE).enumerate() {
        let s = batch
            .session(*id, false, Duration::from_secs(30), |e| {
                panic!("unknown commit {e}")
            })
            .await?;
        s.modify(
            local,
            Edit::Write {
                offset: 0,
                data: &[i as u8; BLOCK],
            },
        )
        .await
        .unwrap();
        sessions.push(Arc::new(s));
    }
    let mut warm = vec![];
    for _ in 0..POOL {
        warm.push(pool.get_conn().await?);
    }
    ordering(&runtime, &sessions[0], local, warm).await;
    println!("active={ACTIVE} usage={:?}", usage());
    use Mode::*;
    for mode in [
        Threads, Async, Fair, Async, Fair, Threads, Fair, Threads, Async,
    ] {
        trial(mode, &runtime, &mut sessions, &shared, local).await;
    }
    drop(sessions);
    drop(batch);
    let mut db = pool.get_conn().await?;
    children.push((base, seed));
    for (id, workspace) in children {
        Guard::lock(id)?.reclaim(&mut db, Some(&workspace)).await?;
    }
    Ok(())
}
