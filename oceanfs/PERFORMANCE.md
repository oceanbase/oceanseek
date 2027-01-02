# OceanFS performance notes

These are local [#15](https://github.com/oceanbase/oceanseek/issues/15) experiments.
The organizers supply the ranking workload. No official score is implied.
The [P2 comparison](#p2-in-flight-content-reads) covers in-process sharing.
[P3](#p3-shared-execution) measures mixed workloads and scheduling.
[P4](#p4-writable-mount-isolation) tests two writable FUSE mounts in one process.
[P5](#p5-immutable-content-reuse) measures reuse between scans that start at different times.
[Metadata revalidation](#mount-local-metadata-revalidation) covers concurrent search, Git and compilation.
Independent CLI mounts still use the original execution path. The
[single-host acceptance plan](ACCEPTANCE.md) tracks remaining work.

## Single layout results

Release build at [ccade90c](https://github.com/NeverENG/oceanseek/commit/ccade90c735ec27d3badad94c730e63e61e6b1ce)
on one Linux 6.12.123 arm64 guest, 6 vCPUs, 14 GiB, real FUSE and
OceanSeek 4.6.3.1 in shared storage mode. The tenant already contained
data. Commands ran serially between suites. Within each stress test the
clients or sessions ran concurrently. All timings include local contention.

**Functional checks.** Both batched and Full Direct Load passed all ten
[scenarios](tests/acceptance.sh). The Linux build passed 51 library tests
including the opt-in cases, one CLI unit test, 15 integration tests and
eight CLI fault injections. The three-mount workload passed six runs.
There were no OceanFS mounts or FUSE connections left at the end.

A separate compatibility check used the previous dual-layout binary
to import a legacy volume. The new CLI read it before catalog migration,
rejected a writable mount, fork and premature import, then imported the
read-only tree under a fresh name after migration. Forking, writing, deferred
retirement, reusing the old name and recovering the old ID all passed.

### CLI latency and storage

One validated 32 MiB import per row. Each trial starts at CLI fork and ends after
mount and the first verified 4 KiB read on a distinct child. The third row adds
a physical inventory outside the timers on a separate fixture.

| Loader | Import ms | MiB/s | Three first reads, ms | Median ms |
|---|---:|---:|---|---:|
| Batched | 2,043.56 | 15.66 | 32.73, 24.43, 24.57 | 24.57 |
| Direct | 8,708.63 | 3.67 | 34.09, 55.49, 34.85 | 34.85 |
| Direct with inventory | 6,214.95 | 5.15 | 34.97, 22.72, 27.58 | 27.58 |

All runs kept **2,100 root entries, 2,101 root objects and zero delta
rows** from one to four workspaces in the same store. Three sets of edits
created six delta entries and twelve delta objects. Every manifest passed.
In the third run the store had 25 visible SSTable blocks occupying
33,669,417 bytes at all three checkpoints, including immediately after edits.
This excludes memtables, logs, catalog space and later compaction. Unchanged
visible bytes cannot establish free edits or a physical reuse percentage.
Both loaders share the same fork path. Three forks per fixture cannot
establish a latency bound or a loader advantage on later reads.

[Fan-out](tests/fanout.py) ran eight CLI clients against one fresh 520-file
root per trial. Each trial created 100 branches, raced eight more forks for
one name, retired the original and dropped the 100 distinct branches.
Exactly one contender won. Root counts stayed at 520 entries and 521
objects. The surviving branch read back all files before its final drop
removed the store, database and bindings. Fork timings here end at CLI
exit and exclude mount. Drop timing excludes the last database deletion.

| Run | 100 forks, s | Fork median ms | Fork p95 ms | Max ms | 100 drops, s |
|---|---:|---:|---:|---:|---:|
| 1 | 0.447 | 32.961 | 47.315 | 54.255 | 0.476 |
| 2 | 0.480 | 36.695 | 47.921 | 74.391 | 0.492 |
| 3 | 0.502 | 35.451 | 76.792 | 194.619 | 0.466 |

### Embedded runtime

In the [100-session scan](#p2-in-flight-content-reads) each session verifies
the same 384 inherited 1 KiB files in 24 groups. Comparing direct reads with in-flight
coalescing in the same binary, the median of three trials changed from
**2,400 to 55 content checkouts** and from 585.626 to 36.692 ms.
The forced-overlap range case served 100 readers with one checkout.

The [scheduler test](#p3-shared-execution) registered 1,000 children and
opened 30 active sessions. It uses two Tokio workers and eight pool
connections. These are in-process sessions. Real mounted workspaces still
have FUSE callback threads. Each mode ran three trials of 2,152 operations.
The point column is the median of the three within-run p99 values.

| Mode | Wall ms | Shared scan ms | Point p99 ms | Threads |
|---|---:|---:|---:|---:|
| Threads | 520.962 | 407.247 | 22.291 | 80 |
| Async | 489.760 | 332.352 | 21.088 | 4 |
| Fair | 466.054 | 74.166 | 5.146 | 4 |

Each run returned 1,984 pool leases. Fair scheduling peaked at eight
running plans and 196,800 charged payload bytes. The scheduler only
accounts for the payload it admits. The test process used 7,428 KiB PSS
after registering 30 branches, 7,496 KiB after registering 1,000 and
8,556 KiB after opening 30 sessions and warming the pool. These snapshots
include the test harness. They do not estimate per-mount memory.

In the [staggered scan](#p5-immutable-content-reuse) a 512 KiB content
budget reduced median checkouts from 306 to 24 across 2,400 logical groups.
Median elapsed time fell from 98.705 to 17.966 ms. This optional budget
is local to one protected baseline.

[Three real writable mounts](tests/runtime_workload.rs) run `rg -j4`,
`git --no-optional-locks status` and `make -j4` concurrently, each with
a different private header. The test verifies search results, exact Git
output, isolated artifacts and the linked executable. The two sizes
alternated for three trials each. Values are per-column medians. Pool
returns count connection leases across all commands. One lease may carry
several SQL statements. Earlier [before and after measurements](#mount-local-metadata-revalidation)
isolate the metadata change.

| Source paths | Pool returns | rg s | Git s | make s | Wall s |
|---:|---:|---:|---:|---:|---:|
| 384 | 1,912 | 0.343 | 0.552 | 2.868 | 2.868 |
| 1,536 | 8,859 | 1.393 | 2.113 | 8.629 | 8.629 |

<details>
<summary>CLI and three-mount samples in execution order</summary>

```csv
loader,trial,fork_ms,mount_ms,read_ms,total_ms
batched,1,16.917750,14.674667,1.141125,32.733542
batched,2,12.836584,10.195416,1.397584,24.429584
batched,3,10.686791,12.782334,1.104750,24.573875
direct,1,22.932000,9.734292,1.419583,34.085875
direct,2,27.531792,25.950667,2.009833,55.492292
direct,3,24.770834,8.806291,1.276334,34.853459
inventory,1,21.637959,12.019291,1.310459,34.967709
inventory,2,8.341916,11.451292,2.927917,22.721125
inventory,3,15.723584,10.360291,1.499292,27.583167
```

```csv
paths,leases,rg_us,git_us,make_us,wall_us
384,1873,342522,551513,2867506,2867581
1536,8344,1461204,2189829,8629047,8629104
384,1951,345079,556532,3090497,3090543
1536,8859,1393276,2112606,8860598,8860650
384,1912,328552,538811,2622057,2622101
1536,8864,1374801,2028851,8348674,8348735
```

</details>

**Reliability limit.** An earlier guest completed its functional and mixed
runs, then reported ext4 inode checksum errors while MinIO was running and
an arm64 kernel oops in `__switch_to`. That entire guest is excluded from
the results above. On a fresh copy of the image we ran offline `e2fsck`,
verified it again read-only and staged all binaries before boot. The rerun
used the same OceanFS binaries. Kernel logs remained clear of these errors
through the final sync. No cause has been established. See also
the earlier [kernel incident](#silent-connections). Long-duration testing
on an independent host and tenant failover remain open.

## Reproduce the timing run

Use a disposable MySQL-mode tenant, a Linux FUSE host and Python 3.12.
Set `OCEANFS_URL` as in the [README](README.md). Run from `oceanfs/`.

```sh
cargo build --release --locked
python3 tests/benchmark.py target/release/oceanfs
python3 tests/benchmark.py target/release/oceanfs --direct
```

The script prints JSON lines including the fixture directory and workspace.
Keep the four workspaces for inspection. After testing, unmount any remaining
mounts and use `drop` on the three generated suffixes and then the base.
The script never recursively deletes a potentially mounted directory.

- The seed is 15. The 32 MiB fixture includes 2,048 files of 4 KiB each,
  16 files of 1 MiB, one 8 MiB file, an empty file, an empty directory and a
  relative symlink. The probe is `d0/f0` (4 KiB).
- Time one import until CLI exit. Rename the input, mount and compare the
  full path, type, size, SHA-256 and symlink manifest before reporting.
- Keep the base mounted. Time each new CLI fork through mount and an exact
  byte comparison of the first read. Validate the complete branch and
  unmount before the next trial. A failure aborts the run before the median.
- Each child adds `added`, overwrites `d0/f1` and deletes `d0/f2`. Each
  operation involves a 4 KiB file. Verify each changed manifest and check
  the original again. Generation and full validation are outside timing.

### Inspecting the shared store

Set `OCEANFS_TENANT_SQL` to a local executable that runs one SQL argument
in the same disposable tenant and prints headerless TSV. For example, use
a protected client option file. Avoid credentials on command lines.

```sh
#!/bin/sh
exec mysql --defaults-extra-file="$HOME/.my-bench.cnf" --batch --skip-column-names -e "$1"
```

```sh
export OCEANFS_SAMPLE="$PWD/tests/blocks.py"
python3 tests/benchmark.py target/release/oceanfs
python3 tests/benchmark.py target/release/oceanfs --direct
python3 tests/fanout.py target/release/oceanfs
```

[blocks.py](tests/blocks.py) checks for a single store and counts root and
delta rows before fork, after three forks and after edits. To also inspect
visible SSTables on one observer, provide a separate `OCEANFS_SYS_SQL`
wrapper for the sys tenant. Point `OCEANFS_SAMPLE` to an executable like
this one, with `BLOCKS` set to the absolute path of `tests/blocks.py`.

```sh
#!/bin/sh
set -eu
python3 "$BLOCKS" "$@"
python3 "$BLOCKS" "$2" "$OBSERVER" "$RPC_PORT" "$USER_LS"
```

The hook runs outside the timed regions. It expects one LS with four
tablets covering entries, files and LOB storage. It counts each complete
macro-block ID once at its reported occupy size. Incomplete SSTable coverage
fails the inventory. Batched imports may still be in memtables. No freeze
or tenant-wide compaction is requested by these scripts.

## Shared workspace forks

**Historical comparison.** The [previous dual-layout build](https://github.com/NeverENG/oceanseek/blob/e14793c3a23f740b48fba18b8e352f0a0ea5e3ab/oceanfs/README.md)
provided the native control below. The current CLI only creates layered
workspaces. Use the earlier revision in a separate tenant to reproduce
the control. The two builds must never manage the same live stores.

Two pairs ran in opposite order on a populated disposable OceanSeek 4.6.3.1
tenant, Linux 6.12.123 arm64, 6 vCPUs, 14 GiB, release build and real FUSE.
Both layouts used batched import. The test tenant used a 5 s
`_shared_inc_sstable_upload_interval` for native cleanup. OceanFS does not
set this parameter. The second pair included explicit layer-zero predicates
on the import root check and initial ID lookup. No mount or fork code changed
between pairs. The three samples in each row include CLI, mount, first read
and byte comparison. All manifests and branch edits passed.

| Pair and order | Layout | Import ms | First readable ms, three forks | Median ms |
|---|---|---:|---|---:|
| 1, first | Layered | 2,578.63 | 41.50, 21.61, 23.35 | 23.35 |
| 1, second | Native | 2,846.94 | 819.69, 407.90, 402.23 | 407.90 |
| 2, first | Native | 1,724.37 | 196.31, 157.10, 147.73 | 157.10 |
| 2, second | Layered | 5,096.48 | 28.37, 14.77, 19.65 | 19.65 |

A clean layered fork publishes a binding in one transaction. It avoids native
fork DDL. Import time varied in both directions. These samples do not establish
an import improvement, a tail latency bound or a cost for merging modified
layers. A first partial write can still copy an inherited LOB.

A separate fan-out check imported 520 files of 4 KiB each and forked the
unmodified workspace 100 times sequentially. At 1, 10 and 100 forks the
store held 520 entries and 521 objects including the root, all in layer zero.
At the end there were 101 catalog bindings, one distinct store ID and zero
shared or private layer IDs. Creating 300 files in the original mount
produced one private layer and 300 distinct inodes across two ID leases.
Dropping the original followed by four concurrent cleanup clients left no
store registration. These are logical row counts. Physical bytes and
post-compaction write amplification require separate storage measurements.

That release build passed the ten scenarios with both layered loaders. During a later combined regression
run the guest kernel reported soft lockups across several CPUs. The guest
stopped responding. The cause is unresolved. The interrupted run is excluded.
A fresh disposable guest ran all 15 integration tests serially in 171.88 s,
including three write/fork races and recovery after killing a mounted worker.
This is functional coverage under a local workload. A long-running concurrent
soak remains open.

### P0 change tracking

Compared `e14793c3` and P0 on a disposable OceanSeek 4.6.3.1 tenant,
Linux 6.12.123 arm64, 6 vCPUs and 14 GiB. Both used debug builds and real
FUSE mounts. A loopback TCP relay counted MySQL command types from mount
through the final file operation, including the fork clients. Import,
initial clean branch creation and cleanup ran outside the relay.
Each run started on a fresh branch of the same layered import.

| Workload | Build | COM_QUERY | COM_STMT_EXECUTE | COM_STMT_PREPARE | Distinct prepared SQL texts |
|---|---|---:|---:|---|---:|
| Mixed, four runs | Before | 87 | 247 | 55, 55, 55, 65 | 45 |
| Mixed, four runs | P0 | 87 | 247 | 58, 66, 55, 55 | 45 |
| 520 outputs, one run | Before | 2,105 | 5,794 | 108 | 60 |
| 520 outputs, one run | P0 | 2,105 | 5,794 | 108 | 60 |

The mixed run listed and read 12 files, wrote 16 small outputs in two
groups, appended and forked after each group, replaced one output by rename,
unlinked another and verified the resulting bytes. The order was ABBA twice.
The larger run wrote numbered nonempty files under an inherited directory.
After files 1, 256, 512 and 520 it forked and used direct reads to check
the first output, latest output and an inherited file. It then overwrote
the inherited file and checked its bytes and the output count.

The [change record](src/layer/mount.rs) uses the existing transaction results.
Both workloads had identical query and execution counts across builds.
Repeated prepares varied on the mixed workload, so total wire traffic can
vary even with the same set of statements. These counts do not measure
latency or cross-mount read sharing. The separate [shadow test](src/session/shadow.rs)
checks classifications against known bytes from ordinary full-view reads.

### P1 baseline protection

On the same Linux arm64 and OceanSeek 4.6.3.1 setup, the
[`layered_baseline_mount` test](tests/oceanseek.rs) used a real FUSE
connection and a loopback MySQL relay. Starting a batch from a known
binding ID issued the ordinary clean fork transaction. The relay observed
`START TRANSACTION`, a locking read of the source, the child insert and
`COMMIT`. No extra lookup established the pin.

After a private write, two 4 KiB direct reads on the same open descriptor
each issued one `SUBSTR` execution. The first used R. After closing the
batch and deleting the source binding, the second used H and R. Each SQL
shape needed one prepare on the test pool. There was no catalog probe or
retry for either read. A separate [controlled test](src/session/baseline/tests.rs)
held a query open across another fork and verified reclamation of the old S.

The 520-output workload above also ran three times per build on ordinary
CLI mounts, in P0, P1, P1, P0, P0, P1 order. This checks the default path
including the mount lookup and worker lifetime changes. CLI mounts do
not attach to an in-process batch.

| Build | COM_QUERY per run | COM_STMT_EXECUTE per run | COM_STMT_PREPARE | Distinct prepared SQL texts |
|---|---:|---:|---|---:|
| P0 | 2,105 | 5,794 | 105, 109, 108 | 60 |
| P1 | 2,105 | 5,794 | 108, 108, 108 | 61 |

The mount now checks publication with a locking read in place of its
previous catalog lookup. This distinguishes its SQL text from the ordinary
fork lookup. The median prepare count was 108 for both builds. The sample
does not establish constant packet counts or a throughput improvement.

During the first full regression, other workloads ran on the same guest.
All six layered integration tests passed. Four subsequent native tests
failed while creating their fixtures with OceanSeek error 4009. The
observer logged tenant metadata and log object write timeouts, followed
by an AIO submission failure with errno 110. Retrying those four tests in
the same guest failed again. On a fresh copy of the test guest, the same
binaries passed all 16 integration tests serially in 195.52 s with no
concurrent benchmarks. The cause of the earlier storage failure remains
unresolved.

### P2 in-flight content reads

The [scan test](src/session/baseline/tests/scan.rs) forks 100 workspaces from
one clean R and opens a writable session for each. Even and odd workers
modify different files with unique bytes. Each checks a mixed read of its
own edit, the other inherited file and one shared source file. Timed scans
cover 384 unchanged files of 1 KiB each. Every worker verifies all IDs
and bytes. The two private-edit targets are outside the timed set.

Run on Linux with a disposable OceanSeek tenant and `OCEANFS_TEST_URL` set.

```sh
cargo test --release --locked --lib shared_scan -- --ignored --nocapture
cargo test --release --locked --lib shared_direct_mounts -- --ignored
cargo test --release --locked --lib last_reader_discards -- --ignored
cargo test --release --locked --lib failed_batch_is_shared_once -- --ignored
```

Linux arm64, 6 vCPUs, 14 GiB VM, OceanSeek 4.6.3.1, release build, same
eight-connection pool throughout. P1 calls the protected view directly.
P2 calls the session's [in-flight path](src/session/baseline/flights.rs)
in the same binary. Each session runs on one caller thread. A single
barrier starts the scan, with no per-group synchronization or artificial
delay. The timer covers the first worker starting through the last worker
finishing byte verification. It excludes thread creation, setup, path
resolution and cleanup. The order was P1, P2, P2, P1, P1, P2 at each
concurrency. Columns report independent medians of three runs.

| Sessions | Path | Logical 16-file groups | Checkouts and content executions | Wall ms | Group p50 ms | Group p99 ms |
|---:|---|---:|---:|---:|---:|---:|
| 1 | P1 | 24 | 24 | 9.531 | 0.355 | 0.869 |
| 1 | P2 | 24 | 24 | 7.842 | 0.304 | 0.710 |
| 10 | P1 | 240 | 240 | 55.749 | 2.197 | 4.095 |
| 10 | P2 | 240 | 30 | 10.138 | 0.343 | 1.156 |
| 100 | P1 | 2,400 | 2,400 | 572.312 | 23.061 | 29.545 |
| 100 | P2 | 2,400 | 52 | 28.226 | 1.061 | 2.832 |

At 100 sessions the P1 samples took 572.312, 561.499 and 573.692 ms.
P2 took 28.226, 28.200 and 30.453 ms with 50, 52 and 73 executions.
That is a **97.8% reduction in median content executions** and a **20.3×**
ratio of median elapsed times on this synchronized workload. Later callers
can miss a completed group. There is no persistent shared result cache.
A repeat during the full test suite gave 100-session medians of 687.663 ms
and 29.417 ms, with 43, 39 and 31 P2 executions. One individual P1
single-session scan in that repeat took 112.837 ms. A single session
saved no SQL. These short runs cannot establish a
single-session speedup or predict staggered scans, compilation, or real
`rg` throughput on 100 FUSE mounts.

Each successful timed checkout executes one content statement. In two
separate checks, a loopback relay matched prepared statement IDs to MySQL
commands. Across 18 scans per run it counted 8,273 and 8,244 executions of
the 16-key query, exactly matching reported checkouts in each run. This
pool configuration also issued a prepare for each execution. Each run
issued 100 three-key executions for 100 mixed requests. The second run
also checked three overlapping four-key requests and observed one six-key
execution. Counts exclude catalog, metadata, session initialization and
resets. Relay timings are excluded from the table. An execution count
does not measure physical storage reads.

On a separate clean R with 384 files, `EXPLAIN EXTENDED` on the
[existing small-file query](src/object.rs) with literal IDs 2 through 17
and on a direct `layer_id=0` query both showed `TABLE GET`, point ranges
on `(layer_id, id)` and no index back. This is consistent with OceanSeek's
[iterator selection](../src/storage/access/ob_table_scan_iterator.cpp#L283-L285).
It does not establish the runtime storage iterator or the plan for R plus S.

Further checks deliberately held the pool until every subscriber arrived.
Both two and 100 sessions requesting the same range used one checkout. Two real read-only FUSE mounts in one process issued overlapping
`O_DIRECT` reads at offset 4,096 and shared one 4 KiB fetch. The coordinated
checks establish overlap independently of the timing experiment.

### P3 shared execution

The [mixed test](src/session/scheduler/tests/mixed.rs) creates **1,000
children of one clean baseline**, verifies the catalog count, opens 30
sessions and leaves 970 unmounted. It deletes the fixtures on success.
Run on Linux with `/proc` and a disposable tenant, from `oceanfs/`.

```sh
cargo test --release --locked --lib mixed_load -- --ignored --nocapture
```

The release run used a Linux arm64 VM with 6 vCPUs and 14 GiB of RAM,
OceanSeek 4.6.3.1, two Tokio worker threads and a warmed eight-connection
pool. The following operations ran together after one start barrier.

| Workspaces | Work per workspace | Logical operations |
|---:|---|---:|
| 2 | 24 concurrent callers each reading a private 32 KiB file 32 times | 1,536 |
| 8 | Scan 384 inherited 1 KiB files in 24 groups of 16 | 192 |
| 16 | Read 64 private bytes 24 times with a 2 ms sleep between requests | 384 |
| 4 | Commit ten two-byte overwrites of a private 32 KiB file | 40 |

Every session had a private edit before timing. The test checks read IDs
and contents, confirms each write completed and reads back each writer's
last value. Setup, final verification and cleanup are outside the timer.
The three modes use the **same binary, data, pool, P2 coalescing and async
session operations**. Threads drives 76 request streams on separate caller
threads. Async drives them on the two Tokio workers. Fair adds
[workspace scheduling](src/session/scheduler.rs) to Async. Its total limits
are 256 logical requests, 8 physical plans and 512 KiB of file payload.
Per-workspace limits are 32 requests, 2 plans and 128 KiB. These are
experiment settings. Standalone mounts keep their existing process model.

| Median of three runs | Threads | Async | Fair |
|---|---:|---:|---:|
| Entire workload ms | 502.937 | 464.674 | 456.524 |
| Logical operations/s | 4,279 | 4,631 | 4,714 |
| Last shared scan finished ms | 409.294 | 367.651 | 93.121 |
| Point read p50 ms | 16.666 | 14.649 | 3.582 |
| Point read p99 ms | 21.871 | 24.069 | 5.896 |
| Slowest committed write ms | 44.368 | 44.366 | 32.388 |
| Pool leases returned | 1,984 | 1,984 | 1,984 |
| Highest sampled pool waiters | 68 | 68 | 7 |
| Process threads at start | 80 | 4 | 4 |
| Process PSS at start, KiB | 14,716 | 12,724 | 12,724 |
| Process CPU ticks | 28 | 19 | 20 |

At the same worker count, scheduling reduced point p99 by **75.5%** and
time to finish the eight scans by **74.7%**. The 1.8% difference in total
elapsed time is small relative to run-to-run variation. CPU time rose by
one tick versus Async. This workload primarily shows isolation. All nine
runs returned 1,984 leases after pool resets drained. Of these, 1,960
served private reads or writes, leaving 24 for 192 shared scan groups.
A transaction can execute multiple statements per lease.

At 30 and 1,000 registered children the process had four threads and PSS
of 7,072 and 7,124 KiB respectively. With 30 sessions open it had four
threads and 8,228 KiB PSS. The scheduler had no entries at rest. These
snapshots include allocator history, the test's list of names and IDs and
the shared pool. They do not measure per-workspace memory or peak RSS.
The Fair runs reached exactly eight simultaneous physical reservations
and 196,800 bytes of reserved file payload. The latter is a bound on
in-flight file requests, separate from metadata, result delivery and
kernel pages. Pool waiters are sampled after each operation, so brief
spikes can be missed.

This is a session-level experiment. The 76 caller threads model synchronous
contention. Actual FUSE uses its own callback threads. A separate two-mount
test exercises sharing with one physical slot. P4 covers uncertain commits
on writable mounts. Sustained builds remain untested.

<details>
<summary>Raw runs in execution order</summary>

Durations use microseconds. CPU ticks are process user plus system ticks
from `/proc/self/stat`. The last two columns are scheduler high-water marks
and are zero when scheduling is disabled.

```csv
mode,elapsed_us,scan_us,point_p50_us,point_p99_us,slowest_write_us,leases,threads,pss_kib,cpu_ticks,pool_waiters,plans,payload_bytes
Threads,742242,594259,26221,45077,60441,1984,80,12644,34,68,0,0
Async,457776,363850,14649,19330,39774,1984,4,12648,18,68,0,0
Fair,478673,93121,3743,5903,33317,1984,4,12720,20,7,8,196800
Async,464674,367651,14533,24069,44366,1984,4,12724,19,68,0,0
Fair,449148,87313,3479,5623,29764,1984,4,12724,20,7,8,196800
Threads,502937,409294,16454,21871,44368,1984,80,14716,28,68,0,0
Fair,456524,97267,3582,5896,32388,1984,4,12724,19,7,8,196800
Threads,496228,399003,16666,21347,43218,1984,80,14860,28,68,0,0
Async,489828,390017,15937,25043,44576,1984,4,12724,19,69,0,0
```
</details>

### P4 writable mount isolation

Two real writable mounts shared one Tokio runtime, one baseline and one
two-connection data pool on Linux 6.12.123 arm64 and OceanSeek 4.6.3.1.
Each mount had four FUSE threads and at most one physical turn. The
two-connection limit covers the runtime pool. The fixture CLI and
independent catalog checks used their own connections. The
[release test](tests/oceanseek/isolation.rs) and [loopback relay](tests/faults.py)
ran five consecutive times on a disposable plaintext TCP tenant with
writable fusectl. Run from this directory with `OCEANFS_TEST_URL` set.

```sh
for round in 1 2 3 4 5; do
    cargo test --release --locked --test oceanseek layered_commit_isolation \
        -- --ignored --nocapture || break
done
```

The relay identified A by the binary volume ID in the binding lock,
then held the chosen packet. We waited for at least three kernel requests
on A (append, another inode's write and directory sync). B appended a byte,
synced, read the result and checked a second file before A's write returned.
B repeated that work after the fault without reopening its original writer.

| Packet withheld from A's transaction | A median until all three calls failed | B median while A waited (range) | A log after remount |
|---|---:|---:|---|
| Outbound COMMIT | 119.5 ms | 94.9 ms (93.0–115.6) | `base` |
| Successful COMMIT response | 67.4 ms | 26.6 ms (22.8–32.5) | `baseA` |
| Successful response past the 2 s deadline | 2,001.7 ms | 26.1 ms (20.0–32.4) | `baseA` |

The first case includes B's first private write. The relay deliberately
waited for B before closing A's socket in the first two cases. A's times
include this coordination. These samples measure progress during a fault
and cannot estimate production latency or the overhead of direct I/O.

All 15 uncertain commits sealed A. Its queued edit never appeared. Reads
through a previously warmed descriptor, metadata reads and subsequent
writes failed. Retirement was blocked until unmount. Reusing the path was
blocked until the old fuser handle was joined. Each remount verified the
exact bytes and a new private write. Five lost allocator responses and five
dropped binding lock requests left the session usable. The two unused
ranges per trial remained gaps, and the next confirmed edit used the next
range. No mounts or fusectl connections remained after the five runs.

Three earlier failures changed the implementation.

- A held the Store counter lock until COMMIT. With two cold writers B
  timed out, while an already allocated B progressed. Shared writers now
  reserve a range via one autocommit UPDATE before the file transaction.
- Aborting a connection still let an old descriptor read eight resident bytes.
  The isolated path now bypasses the kernel page cache and sets metadata
  and entry TTLs to zero. CLI measurements below use their original caches.
- Reusing the directory before the old fuser handle dropped allowed a late
  unmount to detach its successor. The directory lock now spans handle teardown.

In a separate startup check, removing fusectl in the disposable guest
prevented admission and left no OceanFS mount. These tests cover one
connection failure at a time. Whole-process failure, tenant failover,
shared pool exhaustion and network partitions remain outside this result.

### P5 immutable content reuse

The pathname measurements below predate [mount-local metadata
revalidation](#mount-local-metadata-revalidation). On current shared
writable mounts, resetting the content budget leaves the local name
and attribute window intact.

The [scan tests](src/session/baseline/tests/scan.rs) compare the same release
binary with the batch cache disabled and enabled. Both use the same protected
baseline and P2 in-flight coalescing. The cache starts empty in each trial.
Tests ran on Linux 6.12.123 arm64 and OceanSeek 4.6.3.1 in a disposable guest.
Set `OCEANFS_TEST_URL` to the test tenant. The second test requires writable
fusectl. The budgets are experimental settings. Retention defaults to zero.

```sh
cargo test --locked --release --lib shared_scan -- --ignored --nocapture
cargo test --locked --release --lib cached_mounts -- --ignored --nocapture
```

**Staggered reads.** The 100 workspaces ran in ten successive waves of ten
sessions. Each session read the same 384 immutable 1 KiB files in groups of
16 and checked every byte. The sessions also had separate private edits.
There were 2,400 logical groups, eight pool connections and no pauses inside
a wave. Timing includes thread launches and checks. Group p99 covers the
read call. The benchmark uses the session API without a FUSE mount.

| Median of three trials | In-flight only | With 512 KiB | Reduction |
|---|---:|---:|---:|
| Physical content checkouts | 292 | 24 | 91.8% |
| Elapsed | 123.00 ms | 16.82 ms | 86.3% |
| Group p99 | 1.522 ms | 0.636 ms | 58.2% |

A checkout corresponds to one content query here. The shared files fit
in the budget. With retention each distinct group ran once. Without it,
the result depends on timing within the wave. The three counts were 279,
344 and 292. An earlier development run had 252, 267 and 256.

**Two writable mounts.** Two real FUSE mounts used the same WorkspaceRuntime,
with two physical slots and one per workspace. Each mount read the same 64
files sequentially. The kernel used direct I/O and zero metadata TTLs in
both modes. The first two rows use 2 KiB `pread` requests on open descriptors.
The third row starts with an empty batch cache again and calls `fs::read`
by pathname for all 128 reads. Each trial checked the bytes.

| Median of three trials | Content checkouts off → on | Elapsed off → on | Time reduction |
|---|---:|---:|---:|
| First pass over open files | 128 → 64 | 37.92 → 23.05 ms | 39.2% |
| Repeated pass on the same descriptors | 128 → 0 | 40.06 → 3.59 ms | 91.1% |
| Open, read and close by path | 256 → 64 | 235.96 → 174.67 ms | 26.0% |

The pathname test also sampled all pool returns after the recycler drained.
Total leases fell from 644 to 452 (29.8%). The remaining 388 non-content
leases include name and attribute checks. A path read requests the exact
file length and then probes EOF. The [prefix query](src/object.rs) projects
the stored length alongside the bytes. It can therefore answer EOF locally
after one successful query. A separate warm-path experiment using already
populated content observed 388 total leases.

A development comparison alternated builds with and without the callback
fast path, nine samples per build. With retention and warm descriptors,
median time for 128 reads went from 8.31 to 3.29 ms. That comparison
predates the exact-length projection. Timings varied with guest load.
A separate run of the final binary recorded a 131 ms hot pass and a 1.2 s
uncached pathname pass. Query counts were stable on the two mounts.
These small working sets do not establish a general speedup for builds,
Git, streaming files or workloads larger than the cache.

<details>
<summary>Final regression trials in execution order</summary>

Each row pairs the corresponding trial number from the two independent
tests. Times are microseconds. The first and repeated passes use open files.

```csv
retention,wave_queries,wave_us,wave_p99_us,first_us,repeated_us,path_us,path_leases
off,279,115151,1344,41072,40062,216187,644
on,24,16190,636,23046,3585,178227,452
on,24,18542,696,21612,4039,151003,452
off,344,147701,2159,37922,42550,237480,644
off,292,122998,1522,37195,37505,235962,644
on,24,16821,536,28585,2815,174674,452
```

</details>

### Mount-local metadata revalidation

**Where the 388 leases went.** For the [P5 pathname test](#p5-immutable-content-reuse),
two shared writable mounts each opened the same 64 files. After the
initial opens, each trial reset the content cache to 128 KiB and called
`fs::read` on all 128 paths. Temporary counters on FUSE callbacks,
`Namespace::probe` and `Object::stat` isolated the sources of the pool
returns. The number of callbacks stayed the same.

| Reopen step | FUSE requests | Before, metadata queries | After, metadata queries |
|---|---:|---:|---:|
| Parent GETATTR | 128 | 128 | 0 |
| File GETATTR | 256 | 256 | 0 |
| LOOKUP | 128 | 4 | 0 |
| OPEN | 128 | 0 | 0 |
| Total | | 388 | 0 |

With [default permissions](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1430-L1457),
Linux checks expired attributes during path traversal. A file can require
additional GETATTR requests around open and stat. The counts above are
observations for this kernel and caller. An open pins the inode locally.
The linked files needed no cleanup SQL on release.

On **initial** open, the two mounts went from 260 metadata queries
(256 stats and four ordered range probes) to six (two root stats and
the same four probes). On reopen, both builds issued 64 content queries.
Total pool returns fell from 452 to 64. The median of six instrumented
reopens per build fell from 147.32 to 43.33 ms (70.6%). The runs used
before/after/after/before order with three cache resets per run. The
[regression test](src/session/baseline/tests/scan.rs) checks that warm
reopens need only the content leases, including with P5 disabled.

**Three simultaneous mounts.** The [opt-in workload](tests/runtime_workload.rs)
creates a Git repository, imports it into a disposable tenant, forks three
workspaces and mounts them in one process. Each edits the same tracked
header to a distinct value before a barrier. The timed region runs
`rg -j4`, `git --no-optional-locks status --porcelain=v1 -uall` and
`make -s -j4` concurrently, one command per mount. GCC reads 12 C units
and 372 small headers, writes objects to its own mount and links a program.
Checks cover the 384 search matches, private marker, exact status output,
isolated build products and the linked executable's exit code. The binary
is copied to a local directory for execution. Setup, validation, pool drain
and teardown are outside timing.

The baseline was the P5 working tree with the new workload harness copied
in before the metadata changes. Both release builds used two Tokio workers, eight
database connections, up to four physical operations per workspace and a
512 KiB P5 content budget. Each trial started with new mounts and a new
batch. Linux 6.12.123 arm64, six vCPUs, 14 GiB guest, OceanSeek 4.6.3.1,
ripgrep 14.1.1, Git 2.49.1, GNU Make 4.4.1 and GCC 14.2.0.
Run on a Linux test host with writable fusectl and `OCEANFS_TEST_URL` set.

```sh
cargo test --locked --release --lib cached_mounts -- --ignored --nocapture
cargo test --locked --release --test runtime_workload -- --ignored --nocapture
```

| Median of five trials per build | P5 baseline | With local revalidation | Reduction |
|---|---:|---:|---:|
| Pool returns across all three commands | 19,900 | 2,015 | 89.9% |
| rg | 3.131 s | 0.358 s | 88.6% |
| git status | 4.742 s | 0.595 s | 87.4% |
| make | 5.544 s | 3.013 s | 45.7% |
| Wall time for the three commands | 5.544 s | 3.013 s | 45.7% |

A separate instrumented pair recorded 8,168 LOOKUP and 10,383 GETATTR
callbacks on **each** build. Name probes fell from 8,043 to 382 and
single-object stats from 10,383 to 15. Both recorded 45 page queries,
13 previews and 18 dot lookups. The mixed workload measures pool returns
because a write transaction can run many SQL statements on one lease.
It does not count physical storage reads. The build finished last
in each 384-file trial. These measurements cover a generated source tree that
fits the local window. Sustained churn, other kernels and separate CLI
processes can behave differently.

<details>
<summary>Uninstrumented mixed trials in execution order</summary>

```csv
build,leases,rg_us,git_us,make_us,elapsed_us
before,19881,3130807,4741583,5438492,5438553
after,1884,350794,542813,3085830,3085881
after,1985,341730,535837,2944379,2944423
before,19903,3099738,4635342,5544346,5544397
before,19900,3113940,4706517,5404501,5404564
after,2023,379440,595407,3013171,3013226
after,2015,358206,604043,2838301,2838371
before,19923,3652494,5258393,6262164,6262280
before,19865,3903790,5727009,6184147,6184202
after,2086,420540,679070,3394139,3394225
```

</details>

**More names than the window holds.** A second series expanded the same
fixture to 48 translation units and 1,488 headers, for 1,536 source paths
per fork. Each mount can retain 1,024 positive bindings and 1,024 attribute
records. Reproduce with `OCEANFS_TEST_UNITS=48` on the mixed workload.
All other code and budgets stayed fixed. The byte content still fits
the P5 budget. This series exercises metadata turnover across directories,
not a working set of large files.

| Median of three trials per build | P5 baseline | With local revalidation | Reduction |
|---|---:|---:|---:|
| Pool returns | 88,776 | 8,235 | 90.7% |
| rg | 17.334 s | 2.201 s | 87.3% |
| git status | 27.031 s | 3.388 s | 87.5% |
| make | 22.581 s | 11.129 s | 50.7% |
| Wall time | 27.031 s | 11.129 s | 58.8% |

<details>
<summary>Expanded trials in execution order</summary>

```csv
build,leases,rg_us,git_us,make_us,elapsed_us
before,88565,18560306,29759864,23484745,29759966
after,8235,2200559,3388158,12221685,12221757
after,8345,2035717,3195151,10156195,10156306
before,88776,17242770,25531742,22105169,25531814
before,90031,17334051,27031046,22581157,27031127
after,8172,2475777,3709036,11128553,11128671
```

</details>

## Recursive walks on fresh mounts

Compare release builds of `60aab9f0` and the directory hint change on the
Linux arm64 setup above. In a Git repository, create 12 directories, each
with 8 subdirectories containing 4 short text files each. Put one unique
line containing `needle` in each file. Commit all 384 files, run `git gc`
and import the repository once, including `.git`.

For each command, alternate which binary runs first over 12 pairs. Use a
fresh read-only mount for every invocation and run from its root. Compare
stdout byte for byte across all runs. Time only the command, including
process startup. The database stays warm. The disposable tenant used a
5 s incremental upload interval. Sample the tenant's `ps execute count`
in `oceanbase.gv$sysstat` immediately before and after each command with
no other client workload.

| Command | Median ms before | Median ms after | Prepared executions before → after |
|---|---:|---:|---:|
| `ls -lR` | 45.750 | 30.955 | 218 → 110 |
| `rg --sort path needle` | 191.690 | 167.280 | 1,045 → 936 |
| `git --no-optional-locks status --porcelain` | 208.090 | 188.895 | 1,072 → 964 |

Counts were identical across repetitions for each build. For `ls`, the
root still needs a metadata query and a listing. All 108 child directories
reuse the attributes from the parent listing for `.` and `..`, leaving
one listing query each. Timings varied with background activity. For
example, Git ranged from 197–595 ms before and 180–399 ms after.

### Small-file reads and missing names

A separate diagnostic build of `bf4e0718` logged the queries for
`rg --sort path needle` on the same fixture. Excluding the mount's root stat,
all 936 prepared executions were accounted for.

| Query | Count |
|---|---:|
| Directory listings, including the root and `.git` | 110 |
| Root dot entries | 1 |
| Name probes for `.git` | 109 |
| Name probes for `.rgignore`, `.ignore`, `.gitignore` | 330 |
| Git metadata probes for `info` and `exclude` | 2 |
| File ranges | 384 |

Sorted search listed first. The first name of each of 109 directories
ruled out four missing names, saving 436 probes. Reading four files per
leaf in one primary-key query reduced 384 reads to 96. A batch-only build
measured 648 executions. Both changes together measured 212. Parallel
search probed first, so it benefited from retaining the empty interval
between a requested name and the first greater key.

The following run used uninstrumented release builds, default upload
settings, ten alternating pairs and the same tenant counter as above.
Repeat each command immediately on its own mount before unmounting.
Compare all output, sorting parallel search results before comparison.
Times are medians in ms. A fresh mount resets client caches only.

| Command | First scan before → after | Executions before → after | Repeat before → after |
|---|---:|---:|---:|
| `rg --sort path needle` | 181.500 → 89.935 | 936 → 212 | 19.525 → 18.845 |
| `rg -j4 needle` | 56.635 → 35.180 | 932 → 321 | 8.595 → 8.465 |
| `ls -lR` | 42.650 → 39.970 | 110 → 110 | 6.100 → 6.320 |
| `git --no-optional-locks status --porcelain` | 217.835 → 222.440 | 964 → 948 | 16.995 → 18.765 |

Every immediate repeat recorded zero prepared executions on both builds.
Parallel search ranged from 320 to 325 executions after the change.
Concurrent readers can use ordinary range reads while a batch is in
flight. Git took slightly longer despite fewer executions. These results
cover short files in narrow directories. A sparse reader can fetch up
to 15 unused siblings per batch, so the scan gains should not be
extrapolated to random reads.

### Sharing the first directory page with LOOKUP

A diagnostic build showed that parallel search opens each directory
*before* probing hidden names. A prototype that handed off the preview
at open missed that opportunity. The final build fills the open handle's
own cursor between OPENDIR and the first READDIRPLUS. Only hidden-name
probes can trigger the 17-row preview. A full preview leaves EOF unknown.

Compare `3ff44f36` with this change using ten alternating pairs and
fresh read-only mounts. The setup and counter are the same as in the
small-file run. The table shows medians. Fractional counts are the
average of the two central samples. All 120 immediate repeats across
both builds recorded zero prepared executions.

| Workload | First run ms before → after | Executions before → after |
|---|---:|---:|
| `rg -j4 needle` | 33.114 → 26.545 | 322.5 → 211 |
| `rg --sort path needle` | 86.474 → 83.485 | 212 → 212 |
| `git --no-optional-locks status --porcelain` | 191.394 → 192.132 | 948 → 948 |
| Random lstat | 106.295 → 106.545 | 255 → 255 |
| After listing the parent | 105.476 → 105.798 | 254 → 254 |
| After listing the parent, including a missing hidden name | 106.219 → 106.506 | 255 → 255 |

For the random workloads import a separate tree with 4,096 one-byte
files named `wide/f0000` through `wide/f4095`. Use Python
`random.Random(15).sample(range(4096), 256)` for the lstat order.
For the last two rows list the mount root outside timing. The last
row probes `wide/.ignore` before the sample. Check inode and size
against the baseline, and compare command output (sort parallel
matches first). These rows leave the wide directory unopened.
The Git and random medians increased slightly with unchanged counts.

To exercise the preview on the same wide tree, open `os.scandir("wide")`
after listing the root but leave the iterator unread. In 12 alternating
pairs, probing `.ignore` cost **0.616 → 0.682 ms** (one execution each).
The 256 random stats then took 111.661 → 109.409 ms (254 executions
each). Consuming the iterator took 7.781 → 6.425 ms (9 → 8 executions).
Verify all 4,096 names in order. A caller that closes the iterator without
reading it pays for unused metadata. The preview never fetches file data.

### Git index refresh before directory enumeration

Use the same 384 tracked files and ten alternating pairs, comparing
`0a019b93` with the lookup handoff. Import the committed repository
including its original index. Run `git --no-optional-locks status --porcelain`
on a new read-only mount per trial. For diagnosis only, set
`GIT_TRACE2_PERF` to an absolute path outside the mount, inspect
`refresh/sum_lstat` and `refresh/sum_scan`, and log each volume query.
Exclude the mount's root stat. Time uninstrumented release builds.

Git 2.49.1 [refreshes the index](https://github.com/git/git/blob/v2.49.1/builtin/commit.c#L1591-L1599)
before scanning untracked paths. Its [stat comparison](https://github.com/git/git/blob/v2.49.1/statinfo.c#L63-L100)
includes the inode. Compare `git ls-files --debug pkg1/mod1/src1` with
`stat pkg1/mod1/src1` on the mount. For this file the indexed inode was
6667 and the imported inode was 127 with matching size and timestamps.
Both builds recorded 384 stats and 384 [content checks](https://github.com/git/git/blob/v2.49.1/read-cache.c#L1404-L1454).
Later READDIRPLUS replies cannot supply those earlier reads.

| Prepared executions | Before | After |
|---|---:|---:|
| Name probes | 442 | 345 |
| Single file ranges | 392 | 12 |
| Small-file batches | 0 | 95 |
| Directory pages | 111 | 111 |
| Dot pairs | 3 | 3 |
| Total | 948 | 566 |

The baseline probed `.gitattributes` 109 times. A common sequence was
`LOOKUP src1`, [attribute lookup](https://github.com/git/git/blob/v2.49.1/attr.c#L1010-L1028),
then `READ src1`. A missing attributes file still yields later keys in
the ordered range. Keep those keys and use their IDs for demand reads.
The 95 batches served 380 tracked files. The first directory had
intervening lookups in other directories and used individual reads.

On OceanSeek 4.6.3.1, `EXPLAIN EXTENDED` on the batch SELECT for
IDs 127 through 130 showed TABLE GET with four point ranges on
`files.id`. The [scan iterator](../src/storage/access/ob_table_scan_iterator.cpp#L279-L286)
selects multi-get for multiple point keys. Execution counts measure
prepared statements, not physical disk operations.

| Fresh mount | Median ms before → after | Executions before → after |
|---|---:|---:|
| Git status | 192.077 → 146.106 | 948 → 566 |
| Git status with `-uno` | 170.720 → 123.865 | 837 → 455 |
| `rg -j4 needle` | 40.852 → 40.091 | 213 → 212 |
| `rg --sort path needle` | 81.945 → 81.998 | 212 → 212 |
| Random lstat | 127.203 → 120.150 | 255 → 255 |
| Random full reads | 179.879 → 184.478 | 511 → 511 |

Use the same 256 paths from the wide test for both random workloads.
Random reads took 2.6% longer in this run. A broader prototype also
grouped ordinary increasing lookups, saving two more Git executions
but risking up to 15 unwanted sibling reads per sparse request.
The selected version only hands off ranges triggered by hidden names.
All 120 immediate repeats used zero prepared executions. Repeat Git
medians were 17.922 and 17.518 ms. Linux [attribute validity](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/dir.c#L1300-L1346)
and [KEEP_CACHE](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/file.c#L276-L280)
let the kernel serve repeat work. A separate dirty fixture with staged,
modified, deleted and untracked paths matched local Git output on both builds.

#### Let Git persist a refreshed index

As a separate control, run `git status --porcelain` once on a writable
mount of the clean fixture, allowing Git to refresh its index. Unmount
and repeat the read-only benchmark for ten pairs. Trace2 now reported
384 stats and zero content checks. Fresh-mount medians were 102.350 ms
and 455 executions before, 102.024 ms and 453 executions after. This
improvement comes mainly from Git's refreshed stat data. OceanFS does
not edit the index or change Git's validation settings.

### Parallel search and FUSE request costs

An earlier comparison saw `rg -j4 needle` rise from 31.30 to 33.95 ms
after directory hints moved into the scan window. To isolate locking,
use four release builds on the same 384-file repository. Run all 24
permutations once in shuffled order (Python seed 15). For each build,
mount read-only, time the search and its immediate repeat, then unmount.
Compare sorted output to all 384 local matches. Sample prepared executions
outside each timed interval. Only the client mount starts cold.

| Build | First scan median ms | Repeat median ms | First scan executions |
|---|---:|---:|---:|
| Before the directory fixes, `35b64bcc` | 26.237 | 7.684 | 211 |
| Shared scan window, `0b889169` | 26.395 | 7.602 | 211 |
| Same fixes with only the directory hint split restored | 26.256 | 7.804 | 211.5 |
| Shared window with kernel file opens | 25.284 | 5.297 | 212 |

All 96 repeats recorded zero prepared executions. The split prototype
kept directory resumption and detached-handle fixes. It won 16 of 24
first scans against the shared window, with a median paired saving of
0.336 ms and a median absolute deviation of 0.832 ms. The earlier 8.5%
difference did not recur consistently. Keep the shared window.

In separate diagnostic builds, time each scan mutex acquisition with
`Instant` and aggregate counters once at teardown. Over 16 fresh mounts
of the shared-window baseline, 1,137 acquisitions per scan took a
median of 0.459 ms in total (maximum total 0.676 ms). This includes
uncontended acquisition and timer cost. It does not measure lock hold
time or rule out scheduling effects. Worker times overlap and cannot
be subtracted from elapsed time.

On read-only mounts Linux can [handle file opens](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/file.c#L123-L153)
and [suppress flush requests](https://github.com/torvalds/linux/blob/v6.12/fs/fuse/file.c#L494-L519).
Median regular-file OPEN / FLUSH / RELEASE callback counts fell from
384 / 0 / 384 to 1 / 1 / 0. Against `0b889169`, kernel opens won 18 of
24 first scans and all 24 repeats. Median paired savings were 1.443 and
2.468 ms. The read-write mount still tracks open references, including
read-only descriptors, across unlink and rename.

For a two-build check, keep the original tree outside the mount and use
a workspace imported from that tree. The script alternates build order,
checks both results against local ripgrep and emits raw timings in ns.

```sh
python3 tests/scan.py ./repo walk ./before ./after --pairs 24 > scans.csv
```

## Namespace and object boundaries

Compare `4f2a5b56` with `38bd105b` in the same Linux arm64 VM on OceanSeek
4.6.3.1. Import the 384-file Git fixture once. Alternate the two binaries
over six pairs per operation, mounting fresh each time. Sample the tenant's
`ps execute count` immediately before and after each operation. All pairs
returned identical output and counts. This counter excludes mount setup and
does not measure every network packet or transaction command.

| Operation | Before | After |
|---|---:|---:|
| Stat a file two directories below the root | 3 | 3 |
| `ls -R` | 110 | 110 |
| `rg --sort path needle .` | 212 | 212 |
| `git --no-optional-locks status --porcelain` | 566 | 566 |
| Create, write, append, patch, truncate, rename, unlink and read via the open descriptor | 29 | 29 |

For the writable case, create an unbuffered file, write `abc` then `def`,
overwrite byte 1 with `Z`, and truncate to five bytes. After rename and
unlink, verify that the descriptor still reads `aZcde`. The other four
cases use read-only mounts.

An immediate remount once encountered a draining worker. The paired run
allowed 200 ms after unmount, outside measurement. After adding bounded
worker acquisition, all five cases passed twelve more times each without
a delay between mounts, with the same counts.

## Transaction fault injection

On Linux arm64 6.12 and OceanSeek 4.6.3.1, [faults.py](tests/faults.py)
uses a loopback TCP relay for the affected operation. Import and the
verification mount connect directly. Each trial starts with `log` containing
`base`, caches a missing target name, and opens an append descriptor.
The test interrupts an append of `A` or a rename, then tries to append `B`
through the same descriptor. The first operation reports an error in all
four cases. Five runs per case and one independent rerun on a clean
guest gave the following results.

| Disconnected at | Next write | Fresh mount |
|---|---|---|
| First prepared execute before COMMIT | Accepted | log = baseB |
| Before forwarding COMMIT | Rejected | log = base |
| After receiving COMMIT OK for append | Rejected | log = baseA |
| After receiving COMMIT OK for rename | Rejected | renamed = base |

The last two cases deliberately discard a confirmed success. At
`1fd791a4`, losing the append response allowed the next write to overwrite
`A`, leaving `baseB`. Direct SQL confirmed the baseline overwrite and the
four new outcomes on both guests. The client cannot infer the result
of COMMIT from a broken connection. Disconnecting the affected mount
trades availability for protection against stale kernel offsets and names.
These disconnect cases do not model tenant failover.

### Uncertain layered fork publication

Two extra trials put the fork CLI behind the relay and
leave the parent directly connected. The parent opens `log`, appends `A`,
runs a fork and appends `B` through the same descriptor after the fork
command reports failure. A fresh child mount verifies the bytes.

| Interrupted step | Target after error | Parent | Child |
|---|---|---|---|
| COMMIT never forwarded | Absent, a new fork under that name succeeded after B | `baseAB` | `baseAB` |
| COMMIT OK discarded | Already published, mounted directly | `baseAB` | `baseA` |

The client sees an error in both cases. The second result checks that a
mounted parent refreshes its write target after a different process froze
the old head. Inspect the target binding before deciding how to recover.
The deliberate second fork in the first trial depends on knowing exactly
which packet the test relay removed.

### Small-file batch errors

Withhold every execute response during the first read of a four-byte file
after READDIRPLUS. On Linux 6.12 and OceanSeek 4.6.3.1 the relay checked
that the first stalled statement was the batch query. With a one-second
budget, `57b32d0a` issued a second range read after the timeout. Propagating
the batch error removed that extra execution.

| Read mode | Before | After |
|---|---:|---:|
| O_DIRECT, one FUSE request | 2 executions, 2.001 s | 1 execution, 1.002 s |
| Buffered read | 3 executions, 3.003 s | 2 executions, 2.003 s |

The regression test uses O_DIRECT only to isolate the request. The mount
still uses Linux page caching. The test requires ETIMEDOUT, then reads the
original bytes on the same descriptor after restoring traffic. A successful
batch missing the requested ID can still fall back to a range read.

### Silent connections

The relay can also hold a response without closing TCP. The test uses
a 1,000 ms client budget and a separate five-second relay safety limit.
With `88264a4a`, four parallel cold reads waited for the relay to break
the connections. The harness observed two groups of four requests about
five seconds apart and eventually received EIO. The client had no deadline.

| Withheld response | Elapsed in one local run | Outcome |
|---|---:|---|
| Initial server greeting | 1.002 s | Mount failed, next mount succeeded |
| Four parallel 8 KiB reads | 2.004 s | All returned ETIMEDOUT, all four rereads matched |
| Prepared execute inside the write transaction | 1.002 s | ETIMEDOUT, next append succeeded, log = baseB |
| COMMIT OK for append | 1.002 s | Worker disconnected, next write rejected, log = baseA |

The parallel read time covers the application calls. A diagnostic run
showed two waves of four database operations about one second apart.
The deadline applies to each database operation. A single application
read can involve multiple requests. Direct SQL and a fresh mount agreed
on the contents of all six volumes in the extended test.

One guest running the fault tests, extra stress cases and lifecycle suite
together logged a soft lockup and a Linux kernel oops in `filp_flush`.
That run is excluded from the full regression totals. The cause remains
unresolved. A separate clean guest ran the regression suite without the
additional load. Long-running mixed workloads still need validation.

## Kernel references and concurrent replacement

At `1fd791a4`, unlinking a file held only by O_PATH deleted its database
row. The [concurrency test](tests/oceanseek.rs) verifies the row survives,
reopens the inode via procfs and checks the link count. Each run also races
open and write against replacement, then unlink against a write, for eight
rounds. It checks both objects by ID in SQL and waits for all private entries
to drain without a remount. Five additional runs passed.

A separate walk unlinked 513 files while holding nine O_PATH descriptors.
The database retained nine private entries and ten file rows including
the root. All nine descriptors reopened with the expected data. After
closing them only the root remained. Tracking writable lookup references
can defer deletion until FORGET and adds an entry per referenced inode
in the existing reference map. Read-only mounts skip this accounting.

## Earlier storage and recovery experiments

The [previous measurements](https://github.com/NeverENG/oceanseek/blob/e14793c3a23f740b48fba18b8e352f0a0ea5e3ab/oceanfs/PERFORMANCE.md#detached-object-recovery)
cover detached objects on physical forks, major and minor SSTable reuse,
Full Direct Load, DDL rejection and delayed database deletion. The old
block inventory attributed physical blocks to four independent databases.
The current [probe](#inspecting-the-shared-store) follows a single store ID.
For a clean fork the relevant invariant is one more binding and zero new
data rows, independent of whether the root is in memory or on disk.
