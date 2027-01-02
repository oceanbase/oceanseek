# OceanFS

A Linux workspace filesystem for [OceanSeek #15](https://github.com/oceanbase/oceanseek/issues/15).
Import a tree once, then give each agent a writable copy-on-write workspace.
A clean fork inserts one catalog row. All descendants share the same physical
store. OceanSeek handles transactions, LOB storage and durability.
See [the current design and ten acceptance scenarios](DESIGN.md).
The [design vision](VISION.md) follows a group of agents starting from the same
project version. [ADR 0001](decisions/0001-agent-workspace-runtime.md) describes
the proposed single-database layout, resource budgets and cross-node handoff.
[ADR 0002](decisions/0002-single-node-read-sharing.md) covers change tracking
and shared reads. [ADR 0003](decisions/0003-single-node-runtime.md) defines
operation ordering and resource ownership for the embedded single-host runtime.
Layered mounts [track changes](src/layer/mount.rs) in memory after commit.
The [shadow test](src/session/shadow.rs) checks predictions against full-view
reads. Embedded mounts can share immutable reads and execution capacity.

```text
workspace name → catalog binding (store, shared?, head?)
                       │
                       ├── root 0         immutable import
                       ├── shared delta  frozen changes visible to descendants
                       └── private head  local changes since the last fork

one store → entries (layer_id, parent_id, name) → file_id
          → files   (layer_id, id)              → attributes + LONGBLOB
```

The CLI runs each mount in its own worker. An embedded Linux application
can host several mounts with a shared Tokio runtime and connection pool.
Both paths resolve the same bounded view and commit writes before replying.

## Try the draft

Use stable Rust with Cargo from the oceanfs directory. The Linux build includes
fuser with its default features disabled. The other modules also build on macOS.

```sh
cargo build --locked
cargo run --locked -- --help
cargo test --locked
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
```

Set `OCEANFS_URL` to the MySQL URL of a local, dedicated OceanSeek
MySQL-mode tenant. The login needs database and table creation, DML and
database deletion privileges. Fork uses ordinary DML and row locks. The minimal client build uses no TLS. Use a local
connection and keep credentials out of command arguments.

```sh
# Example endpoint. Supply credentials through your local environment.
export OCEANFS_URL='mysql://user@127.0.0.1:2881/'
cargo build --release --locked
./target/release/oceanfs import ./input main
./target/release/oceanfs fork main trial
./target/release/oceanfs list
```

Expected output on a fresh tenant

```json
[{"mounted":false,"mountpoint":null,"name":"main"},{"mounted":false,"mountpoint":null,"name":"trial"}]
```

| Command | Current behavior |
| --- | --- |
| `oceanfs import ./input main` | Load a read-only directory tree and publish the volume |
| `oceanfs fork main trial` | Publish an independently writable view in one transaction |
| `oceanfs list` | Print published names and current mount paths in binary name order |
| `oceanfs mount main ./work` | Start a writable Linux FUSE session. Use `--read-only` for inspection |
| `oceanfs unmount ./work` | Unmount without removing the volume |
| `oceanfs drop trial` | Retire an unmounted name and reclaim unreferenced storage on Linux |

Keep the input unchanged for the duration of import. Each directory is sorted
by raw filename bytes before assigning consecutive sibling IDs. Inserts batch
up to 256 files with a 1 MiB content budget. Larger regular files start with an
empty LOB and use 1 MiB `LOB_WRITEAPPEND` segments. Symlinks store the literal
target. Special files fail the import.

## Shared workspaces

Batched import and `--direct` both create the same immutable root. Upgrade
the [catalog and workers](#upgrading-an-earlier-draft) before importing into
an existing installation.

```sh
./target/release/oceanfs import ./input base
./target/release/oceanfs fork base agent-a
./target/release/oceanfs fork base agent-b
mkdir -p ./work
./target/release/oceanfs mount agent-a ./work
printf 'new file\n' > ./work/note
./target/release/oceanfs fork agent-a checkpoint
./target/release/oceanfs unmount ./work
./target/release/oceanfs drop agent-a
```

The import creates two data tables, `entries` and `files`, keyed by layer
and then by the original primary key. Layer zero is the immutable root.
Each workspace sees the root, at most one shared delta and at most one
private delta. Lookup and enumeration resolve names and objects separately.
A name with `file_id=0` masks an inherited entry. Reads use the mount's view.
Each write locks the workspace binding, refreshes the view and commits before
replying. The first committed edit allocates a private layer. Workers lease
IDs in ranges of 256 from one `oceanfs_catalog.stores` row per physical database.

- A clean fork inserts one catalog binding. It creates no database or file rows.
  If the CLI loses the commit response, check the target with `list` and verify
  its identity before retrying. The name can already be published.
- A fork with a private layer freezes it in place. When a shared delta already
  exists, OceanFS first copies its missing, still-visible rows into the private
  layer inside the publication transaction. This can block writers during a
  large merge. While unlinked files are pinned, the child receives its own
  merged delta without those handles. The parent's layer stays writable.
- Copy-on-write operates on whole objects. Full replacement and truncation
  to zero skip the inherited body. A first partial write, rename or attribute
  change can copy an entire inherited LOB within OceanSeek.
- The ID printed by `drop --defer` identifies the binding. Treat it as opaque.
  Recovery keeps shared layers until their last reference is gone. The last
  binding owns database cleanup, even if the original import was dropped first.

This path requires one Linux host and a single mount per workspace. Separate
workspaces in a store can be mounted concurrently. Keep direct SQL writes
out of the data tables. See [Layer and View](LAYERS.md) for the invariants.

### Protecting a batch baseline

Linux applications embedding OceanFS can use [Baseline](src/session/baseline.rs)
to keep an existing clean layered workspace alive. Pass its stable volume ID
from import or fork. Use one pool and access domain for the batch. The first
fork validates the source under its existing catalog row lock.

```rust
let (batch, a) = oceanfs::Baseline::start(pool, base_id, &first).await?;
let b = batch.fork(&second).await?;
let left = batch.session(a, true, timeout, commit_failed).await?;
let right = batch.session(b, true, timeout, commit_failed).await?;
```

Keep the batch alive while admitting protected reads. The source must be
unmounted and have no private head. Mount and retirement are excluded on
this host, including while a previously admitted read is finishing. Ordinary
forks remain available. A busy or dirty source fails batch creation without
freezing it. To prepare a dirty source, fork it first and use the child's ID.

Sessions in the same batch [share in-flight content reads](src/session/baseline/flights.rs)
before checking out a connection. Use a running Tokio runtime and pass each
session to its own `OceanFs` mount. Small-file groups can overlap. Range
reads must match the object, offset and length. Each caller has its own
deadline. By default the last subscriber releases the completed result.

A private edit excludes that object. Mixed groups, metadata, unknown origins
and reads admitted after the batch closes use the session's complete view.
Dropping the batch releases protection after the last admitted read and its
cleanup finish. Retirement of the published workspace remains explicit.
CLI mounts run independently. See the [two-mount test](src/session/baseline/tests/scan.rs)
and [measurements](PERFORMANCE.md#p2-in-flight-content-reads).

### Reusing immutable content between scans

An embedded host can opt into a [bounded read cache](src/session/baseline/flights/cache.rs)
for one protected batch. This example sets a 512 KiB budget after
`runtime.start` or `Baseline::start`.

```rust
batch.set_read_cache(512 << 10);
```

Choose a budget in bytes **per batch**. Setting it again clears retained
entries. Zero disables retention. The limit charges at least 256 bytes per
entry and skips values over 128 KiB. It covers retained payload, excluding
index overhead, in-flight work, outstanding replies and mount windows.
The cache allocates no per-workspace state.

Each read still checks local ordering, private edits and the exact protected
view. Whole files can serve subranges and EOF. Partial reads only match
identical ranges. Missing small files join the ordinary in-flight batch.
Metadata, private data, mixed groups, failures and missing rows never enter
this cache. The CLI and the kernel cache policy are unchanged. See the
[staggered and writable-mount measurements](PERFORMANCE.md#p5-immutable-content-reuse).

### Sharing execution across active workspaces

To opt into [fair scheduling](src/session/scheduler.rs), create one runtime
per pool and access domain inside the host's Tokio runtime. Pick its worker
thread count independently of the database concurrency. For example, the
[mixed workload](PERFORMANCE.md#p3-shared-execution) used two Tokio workers
and a pool with a maximum of eight connections.

```rust
use oceanfs::{Capacity, WorkspaceRuntime};

let total = Capacity { requests: 256, connections: 8, bytes: 512 << 10 };
let workspace = Capacity { requests: 32, connections: 2, bytes: 128 << 10 };
let runtime = WorkspaceRuntime::new(pool, total, workspace)?;
let (batch, a) = runtime.start(base_id, &first).await?;
let b = batch.fork(&second).await?;
let left = batch.session(a, true, timeout, commit_failed).await?;
let right = batch.session(b, true, timeout, commit_failed).await?;
```

Only open sessions for active workspaces. Multiple batches from the same
runtime compete for turns, while each keeps its own baseline and in-flight
reads. Keep the Tokio runtime running through unmount. Standalone
`Baseline::start` retains sharing without scheduling.

Request limits include subscribers. Exhaustion returns `EAGAIN` before
the operation starts. Physical plans rotate by workspace before pool
checkout. Set the connection limit within the pool maximum. Size the
per-workspace file payload limit for the largest single request and at
least one 64 KiB small-file group. Oversized requests return `EFBIG`.
These limits cover data-plane work. Control operations, FUSE callback
threads, mount windows and kernel pages have separate costs.

### Isolated writable mounts in one process

For two writable layered workspaces, use this alternative to the two
read-only sessions above. Both mountpoints must be empty directories.

```rust
let left = batch.mount_writable(a, left_path, timeout).await?;
let right = batch.mount_writable(b, right_path, timeout).await?;
```

The host needs Linux FUSE and write access to its own
[fusectl abort files](https://docs.kernel.org/filesystems/fuse/fuse.html).
Startup fails if OceanFS cannot pin the right connection. Leave spare
capacity for other workspaces in both the scheduler and the pool. Use a
MySQL-mode pool with autocommit enabled. On the first mutation and when
less than two IDs remain, a separate UPDATE allocates a range. A failed
operation can leave unused IDs. The
[two-mount test](tests/oceanseek/isolation.rs) uses two physical slots,
at most one per workspace.

If `left.failure()` reports an uncertain COMMIT, stop clients of that mount.
The session rejects queued work and aborts its own FUSE connection. The
other mount keeps its pool, scheduling budget and baseline. Check
`left.abort_error()` for a kernel abort error. Close old file handles,
run `oceanfs unmount` on the disconnected root and call `left.join()` on
a blocking thread. Verify the workspace before resuming work. Use
`umount_and_join()` for a healthy mount. Keep the Tokio runtime alive
through teardown. The mountpoint stays locked until the old handle drops.

This opt-in path uses [direct I/O](https://docs.kernel.org/filesystems/fuse/fuse-io.html)
and zero entry and attribute TTLs so old handles cannot serve cached bytes
or metadata across an abort. It forgoes kernel readahead, shared memory
mappings and directory and symlink caching. CLI mounts keep their existing
cache policy and one worker process per mount. See the
[isolation results](PERFORMANCE.md#p4-writable-mount-isolation).

### Metadata on shared writable mounts

Each `mount_writable` session automatically reuses positive names and
attributes from ordered lookups, directory previews and READDIRPLUS. A
[local window](src/session/metadata.rs) holds up to 1,024 names and 1,024
attribute records. The indexes grow on demand and rotate independently.
This window is separate from the optional batch content budget.

Each write invalidates the affected attributes and directory bindings
under the layer write lock after COMMIT. Repeated lookups still pass through
FUSE and respect the mount's failure state. No other mount sees these
records. See the [mixed workload and reproduction steps](PERFORMANCE.md#mount-local-metadata-revalidation).

## Full Direct Load

```sh
./target/release/oceanfs import --direct ./input template
./target/release/oceanfs fork template trial
```

Use this option on a trusted OceanSeek shared-storage endpoint with TCP,
Full Direct Load and LOCAL INFILE enabled. The CLI disables automatic Unix
socket selection for this import. It walks the tree once, streams two
ordered tables over two connections and publishes only after both succeed.
The one-shot handlers supply bytes from the walk and never open a path
requested by the server. The two statements request a ten-minute timeout.
There is no intermediate file or tenant-wide merge.

Both import methods share the root immediately. Direct load is an optional
ingestion optimization. It can add setup time for small imports. Compare the
[validated timings](PERFORMANCE.md#single-layout-results) on your workload.

Each escaped file must fit in one 64 MiB parser record, with 256 bytes
reserved for attributes. NUL, tab, newline, carriage return and backslash
each take two bytes. Use ordinary import for larger records. A failed load
leaves the name unpublished. Inspect the volume with `recover` on Linux.

## Volume lifecycle

Run all control commands on one Linux host in the same mount and network
namespaces, using one dedicated tenant and one CLI version. The kernel
tracks mounts and releases the per-workspace abstract socket on process exit.
Fork locks the source binding and publishes the child in one transaction.
The unique workspace key arbitrates competing names. An aborted fork leaves
no target registration. A failed import can leave a partial store.

`drop` refuses mounted workspaces and honors unfinished source references
from older versions. Unmount first, including after a worker has died.
Retirement releases the name. Reclamation removes unreferenced deltas and
only drops the database for the last binding. A legacy volume owns its
database outright. After a lost response, **do not retry deletion by name**.
Inspect `list` and the original registration ID in the diagnostic.

- `oceanfs recover` lists unpublished registrations without changing them.
  A record with `retired: false` can still be building.
- `oceanfs recover <volume-id>` permanently discards that unpublished volume,
  including a partial import or a legacy fork, or finishes an interrupted drop.
  Confirm the build and any server-side DDL have stopped first. Use the exact
  ID returned by the diagnostic command, including the `ofs_v_` prefix. Published, mounted, locally locked,
  referenced and unknown IDs are rejected. Never sweep by database prefix.

For a scheduler that owns cleanup, `drop --defer` performs the same safety
checks and commits retirement, then prints the exact ID. Physical storage
and the catalog row remain until the scheduler calls `recover`. There is no
background worker. Persist the ID before scheduling cleanup.

```sh
old=$(oceanfs drop --defer trial) || exit 1
oceanfs fork main trial
# Later, off the branch creation path
oceanfs recover "$old"
```

### Upgrading an earlier draft

A fresh tenant needs no manual setup. Stop older workers and builders before
upgrading. Check the columns of `oceanfs_catalog.volumes` and add **only
missing columns**. If the catalog already has all five, skip both statements.
The earliest drafts first need the lifecycle columns for safe recovery.

```sql
ALTER TABLE oceanfs_catalog.volumes
  ADD COLUMN source_id BINARY(16) NULL,
  ADD COLUMN retired_at TIMESTAMP(6) NULL DEFAULT NULL;
```

Add the three binding columns before the next import. Existing layered
workspaces keep their store and layer IDs. The first import creates
`oceanfs_catalog.stores` if needed. Never run older clients against shared
stores. They may drop a database still used by another workspace.

```sql
ALTER TABLE oceanfs_catalog.volumes
  ADD COLUMN store_id BINARY(16) NULL,
  ADD COLUMN shared_layer BIGINT UNSIGNED NULL,
  ADD COLUMN head_layer BIGINT UNSIGNED NULL;
```

A pre-layer volume stays readable with `mount --read-only`, including before
the three binding columns are added. List, unmount, drop and recovery remain
available. Writable mount and fork reject it. To upgrade contents, import
the read-only tree under a **fresh name** after the catalog upgrade.

```sh
mkdir ./legacy-view
oceanfs mount --read-only old ./legacy-view
oceanfs import ./legacy-view new
oceanfs unmount ./legacy-view
oceanfs fork new trial
```

Validate the new tree before retiring the original. No command rewrites a
legacy data table in place. Resolve abandoned historical forks by their exact
unpublished IDs before dropping the source.

## Linux mounts

Use a Linux host with access to `/dev/fuse` and install the distribution's
`fuse3` package for unprivileged mounts. Choose an empty directory with a
UTF-8 path. Names inside the volume may contain arbitrary Linux filename bytes.

```sh
mkdir ./work
./target/release/oceanfs mount main ./work
./target/release/oceanfs list
ls -la ./work
printf 'hello\n' > ./work/note
printf 'again\n' >> ./work/note
rg --files ./work
./target/release/oceanfs unmount ./work
```

The CLI waits for the kernel handshake and a successful root stat. Each
mount runs in a separate worker with four FUSE threads and up to four
connections. The kernel enforces Unix permissions and the optional read-only flag.
The owner is the mounting user. Raw symlink targets are preserved, including
those that resolve outside the mount. Only use trusted trees or an isolated
environment.

Use one mount per workspace in a single mount namespace. Multiple local processes
can share that mount. Send all writes through it. CLI mounts cache positive and
negative lookups and attributes for 60 seconds and can retain file pages,
directory listings and symlink targets across opens. Out-of-band SQL writes
have no invalidation channel. Mount status comes from the calling process's
Linux mount namespace. A busy mount is left intact on unmount failure.

## Write semantics

Mounted database operations default to a 30-second deadline. Set
`OCEANFS_IO_TIMEOUT_MS` to a positive integer in milliseconds before
mounting to override it. Pool checkout and all statements in one operation
share the budget, including commit or rollback. Workspace resolution and
volume initialization each get a startup budget. Import, fork and drop
have separate lifecycles. This is not a wall-clock limit on a system call.
Linux can issue several FUSE requests, and requests can wait on local locks.

A timeout before COMMIT returns `ETIMEDOUT` and discards the connection
if one was acquired. The server may still be rolling back the transaction.
A timeout during COMMIT follows the same recovery procedure as a lost reply.

Each FUSE write commits its content and attributes in one database transaction
before replying. A large system call may span several requests. Kernel
writeback caching is disabled. An append at EOF uses OceanSeek
`LOB_WRITEAPPEND` under the workspace lock. Linux resolves the append offset.
Only the MariaDB compatibility path uses `CONCAT` for append. Ambiguous
commits are never retried. A statement failure before COMMIT fails that
request. Later requests can use a fresh connection. Any error returned
by COMMIT disconnects the affected mount. The CLI exits its worker process. Linux may still have
cached the old file length or pathname. Stop using the mount, close its
descriptors, unmount and remount. Verify the result of all in-flight
changes before deciding whether to retry. A failed write may have committed.

| Operation | Current behavior |
| --- | --- |
| Complete replacement or truncate to zero | Assign a binary value directly |
| Overwrite in the middle | Preserve both untouched slices with server-side SUBSTR and CONCAT |
| Shorten to a nonzero size | Keep a prefix with SUBSTR |
| Extend or write past EOF | Append zero bytes before the payload |
| Rename over an existing file | Replace the name atomically. Existing handles keep the old object until release |

SQL expressions may rebuild the entire result. The draft bounds splice and
nonzero shrink results at 64 MiB and zero filling at 16 MiB per request.
Larger requests in those paths return EFBIG. Server packet and transaction
limits may be lower. Ordinary sequential append and truncate-to-zero avoid
these rebuild limits. Sparse allocation, hard links, writable mmap, owner
changes and full POSIX compatibility are outside the current contract.
Open files remain accessible through their existing handles after unlink or
replacement and report a link count of zero. Writable mounts count both
kernel lookup references and open handles, including the lookup held by
`O_PATH`. Linux may deliver FORGET and RELEASE asynchronously. The final
reference triggers deletion of the file and its private entry.

A fork inherits no handles. Its shared view excludes detached objects.
After a worker crash, unmount the disconnected mount and mount again.
Mount recovery can delete detached rows in a private head, even when the
requested mount is read-only. Legacy tables are read without cleanup.
An external lazy unmount can leave a worker serving old descriptors. Close them before mounting or dropping the
volume.

Stop all earlier workers before upgrading. Existing legacy tables are unchanged.
Earlier drafts left no marker for detached files, so this cleanup cannot
identify those historical rows. Do not mix worker versions on a volume.

## Opt-in CLI tests

Use a disposable OceanSeek MySQL-mode tenant with Linux FUSE and a local
plaintext TCP URL in `OCEANFS_TEST_URL`. Enable Full Direct Load and LOCAL
INFILE. The embedded writable mounts require writable fusectl abort files.
Use Python 3, Git, ripgrep, GNU Make, GCC and standard Linux utilities.
Run from `oceanfs/`. Tests create unique workspace names and may leave
volumes and directories for inspection. Check mounts before cleanup.

```sh
cargo build --locked --release
cargo test --locked --release --lib -- --include-ignored --test-threads=1 --nocapture
cargo test --locked --release --bin oceanfs
cargo test --locked --release --test oceanseek -- --ignored --test-threads=1
export OCEANFS_URL="$OCEANFS_TEST_URL"
sh tests/acceptance.sh target/release/oceanfs
sh tests/acceptance.sh target/release/oceanfs --direct
python3 tests/faults.py target/release/oceanfs
```

The [single-host plan](ACCEPTANCE.md) distinguishes embedded tests from
separate CLI workers. The integration suite exercises legacy recovery,
LOB streaming, concurrent replacement, open unlinked files, repeated forks,
name reuse and mount-local failure handling. The black-box walkthrough
checks all ten #15 scenarios for each loader.

## Performance

Run the [local #15 benchmark](PERFORMANCE.md#single-layout-results) for
validated import and three fresh fork-to-read trials. The mixed workload
runs search, status and compilation in three separate writable workspaces.

```sh
python3 tests/benchmark.py target/release/oceanfs
python3 tests/benchmark.py target/release/oceanfs --direct
cargo test --locked --release --test runtime_workload -- --ignored --nocapture
OCEANFS_TEST_UNITS=48 cargo test --locked --release --test runtime_workload -- --ignored --nocapture
```

## Remaining work

Measure physical storage amplification after compaction and run the official
ranking workload.
