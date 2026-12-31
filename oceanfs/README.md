# OceanFS — a forkable file system backed by OceanSeek

OceanFS turns a local project directory into a set of independently writable,
copy-on-write (CoW) file-system branches stored in OceanSeek. Importing a
project is a single non-interactive command; forking it is a cheap CoW snapshot
so a new branch is usable almost immediately and consumes storage only for
changed data.

OceanFS supports two storage modes:

- **`cow` (default) — Single-DB Copy-on-Write.** Everything lives inside one
  pre-created empty database (`OCEANFS_DATABASE` / `--database`). It requires
  **zero `CREATE DATABASE` privilege**, works identically on OceanSeek 4.6.3.0,
  OceanSeek 4.6.3.1, MySQL, and MariaDB, and makes `fork` an O(1) single-row
  metadata insert with ~0 B duplicated file data.
- **`fork-db` — Branch-per-Database.** One database per branch under
  `OCEANFS_DB_PREFIX`, using OceanSeek 4.6.3.1's native `FORK DATABASE`,
  asynchronous DDL completion waiting, `recyclebin = OFF` drops, and tiered LOB
  `file_chunks`.

This directory is the submission for
[oceanbase/oceanseek#15 — Build OceanFS, a forkable file system backed by OceanSeek](https://github.com/oceanbase/oceanseek/issues/15).

## Overview & Architecture

```
                          +--------------------------------------+
  oceanfs CLI / wrapper ->|  OceanFS runtime / branch catalog    |
  (import/mount/fork/     |  - branch name, parent, mount state  |
   list/unmount/drop)     |  - storage mode (cow | fork-db)      |
                          +------------------+-------------------+
                                             |
             +-------------------------------+-------------------------------+
             |                                                               |
   default: --storage-mode cow                              --storage-mode fork-db
   Single-DB Copy-on-Write                                  Branch-per-Database
   one pre-created empty DB                                 one DB per branch
   OCEANFS_DATABASE / --database                            OCEANFS_DB_PREFIX
             |                                                               |
   +---------v-----------------------------+            +-------------------v-------------------+
   | One OceanSeek / MySQL / MariaDB DB    |            | OceanSeek 4.6.3.1 MySQL-mode tenant   |
   | (no CREATE DATABASE needed)           |            |                                       |
   |                                       |            |  meta DB: branches catalog            |
   |  ofs_branches   branch metadata       |            |  branch DB "main"  branch DB "trial"  |
   |  ofs_inodes     immutable inode state |            |  +--------------+  +--------------+   |
   |  ofs_dentries   directory entries     |            |  | inodes       |  | inodes       |   |
   |  ofs_chunk_map  branch/chunk refs     |            |  | dentries     |  | dentries     |   |
   |  ofs_chunks     tiered LOB payloads   |            |  | file_chunks  |  | file_chunks  |   |
   |                                       |            |  | (tiered LOB) |  | (tiered LOB) |   |
   |  fork = O(1) single-row insert;       |            |  +--------------+  +--------------+   |
   |  ~0 B duplicated file data;           |            |          ^                 ^          |
   |  immutable ancestor caching           |            |          +-- FORK DATABASE -+          |
   |  safe drop + storage reclamation      |            |             + async DDL wait          |
   +----------------^----------------------+            +----------------^------------------------+
                    | SQL reads / write-through                          |
                    |                                                    |
          +---------+---------+                                +---------+---------+
          | FUSE mount daemon |                                | fork / drop cmds  |
          | (one per mount)   |                                | - flush barrier   |
          | pure-Rust fuser   |                                | - FORK DATABASE   |
          | lazy on-demand IO |                                | - async DDL wait  |
          +---------+---------+                                | - recyclebin=OFF  |
                    ^                                        +-------------------+
                    | ready pipe (OK/ERR) before `mount` returns
          +---------+---------+
          | `oceanfs mount`   |
          +-------------------+
```

### Default mode: Single-DB Copy-on-Write (`--storage-mode cow`)

- **One pre-created empty database.** `OCEANFS_DATABASE` (or `--database
  <DB>`) names a single empty OceanSeek/MySQL database. OceanFS creates and
  uses five tables inside it: `ofs_branches`, `ofs_inodes`, `ofs_dentries`,
  `ofs_chunk_map`, and `ofs_chunks`. The database must already exist, so the
  runtime needs **no `CREATE DATABASE` privilege** and never issues `DROP
  DATABASE` against a caller-provided database. Grant only database-local
  table/read/write privileges (for example `CREATE`, `SELECT`, `INSERT`,
  `UPDATE`, `DELETE`, `DROP` on that database's tables).
- **Portable across backends.** Because the single-DB CoW engine uses ordinary
  SQL tables rather than `FORK DATABASE`, the default mode works identically
  on OceanSeek 4.6.3.0, OceanSeek 4.6.3.1, MySQL, and MariaDB.
- **O(1) single-row `fork` (~0 B duplicated file data).** Branches share
  immutable ancestor metadata and chunk payloads. Creating a branch inserts a
  single metadata row into `ofs_branches` (recording the parent and snapshot
  state) and duplicates no file data; `ofs_chunks` payload bytes are shared
  through `ofs_chunk_map`. Ancestor resolution uses an immutable ancestor cache
  so repeated path/inode/chunk lookups do not re-walk the ancestry on every
  operation.
- **Tiered LOB `ofs_chunks`.** File contents are stored in `ofs_chunks` split
  into at most 1 MiB chunks. On table creation OceanFS requests OceanSeek
  4.6.3.1's tiered LOB table options (`LOB_INROW_THRESHOLD = 8192`,
  `LOB_INTABLE_THRESHOLD = 65536`; tunable with `--lob-inrow-threshold` /
  `OCEANFS_LOB_INROW_THRESHOLD` and `--lob-intable-threshold` /
  `OCEANFS_LOB_INTABLE_THRESHOLD`). OceanSeek then chooses the physical tier
  per value:
  - `<= 8 KiB`: stored inline in the row;
  - `> 8 KiB` and `<= 64 KiB`: stored as an in-table LOB;
  - `> 64 KiB`: stored as an off-table LOB.
  On servers that do not recognize the LOB table options (plain
  MySQL/MariaDB), OceanFS automatically falls back to a plain `LONGBLOB`
  schema so the same mode runs everywhere.
- **No write amplification under small sequential writes.** Each mutation
  transaction reads the maximum `fork_seq` of any child branch while holding
  the branch row lock, so any own version row with `seq > max_pinned_seq` is
  guaranteed invisible to all children. Sequential writes (for example FUSE
  splitting a large write into 4 KiB requests) update that unpinned chunk row
  in place and prune superseded unpinned `ofs_chunks` / `ofs_chunk_map` /
  `ofs_inodes` rows instead of accumulating O(N^2) intermediate copies, while
  pinned snapshot rows are never modified or deleted. FUSE file handles also
  negotiate direct I/O (`FOPEN_DIRECT_IO`) so large writes arrive as single
  requests, reducing physical InnoDB LOB rewrite churn.
- **Safe leaf-branch + cascade-dropped storage reclamation.** `drop <branch>`
  requires the branch to be unmounted, removes its branch metadata and
  cascades its branch-scoped overlay rows, and reclaims chunks that are no
  longer referenced by any surviving branch. Chunks still referenced by
  another branch are preserved, so dropping a leaf branch is safe and dropping
  an intermediate branch also leaves descendant branches readable (covered by
  the extended nested-fork check in `verify_all.sh`).
- **Same FUSE behavior as `fork-db`.** Mutations are write-through and durable
  before the FUSE reply; reads are lazy and on-demand; mounts use a ready-pipe
  handshake so the filesystem is usable as soon as `mount` returns.

### Optional mode: Native `FORK DATABASE` (`--storage-mode fork-db`)

- **One database per branch.** The branch catalog lives in the metadata
  database under `OCEANFS_DB_PREFIX`; each branch owns its own database
  containing `inodes`, `dentries`, and `file_chunks`.
- **OceanSeek 4.6.3.1 native CoW.** `fork <src> <dst>` flushes a mounted
  source, executes `FORK DATABASE <src_db> TO <dst_db>`, and waits for
  OceanSeek's asynchronous DDL completion before returning, so the new branch
  is immediately mountable. This mode targets OceanSeek 4.6.3.1's native
  `FORK DATABASE`; on servers without it, use the default `cow` mode.
- **`recyclebin = OFF` drop.** `drop <branch>` drops the branch database with
  recyclebin retention disabled/purged, freeing storage immediately and
  allowing the same branch name to be re-forked right away.
- **Tiered LOB `file_chunks`.** File data is stored in `file_chunks(ino,
  chunk_idx, data LONGBLOB)` with the same OceanSeek 4.6.3.1 tiered LOB table
  options (`LOB_INROW_THRESHOLD = 8192`, `LOB_INTABLE_THRESHOLD = 65536`).

### Shared runtime design

- **Pure-Rust zero-C-dep `fuser` FUSE layer.** The mount daemon uses the
  `fuser` crate with default features disabled (`fuser = { version = "0.15",
  default-features = false }`), so no `libfuse` C development package is needed
  at build time. Only the runtime `fusermount`/`fusermount3` helper (or root)
  is needed to attach/detach mounts.
- **Ready-pipe fast mount daemon.** `mount` spawns a detached `_serve` daemon
  with a pipe; the daemon performs database initialization and FUSE mounting,
  then writes `OK` (or `ERR:...`) to the ready pipe. `mount` returns only after
  receiving `OK`, so the filesystem is usable the moment the command exits
  (typically in milliseconds, with no polling sleep).
- **Write-through and lazy reads.** Mutations are written synchronously to the
  backing store before the FUSE reply is sent, so acknowledged writes survive
  unmount/crash and a fork flush barrier sees them. Reads are fetched lazily
  from the backing store on demand, so mounting a fork does not copy or
  download the whole project.
- **Persistence outside the local state directory.** All durable state (branch
  registry, inodes, directory entries, file data) lives in OceanSeek/MySQL.
  The local `OCEANFS_STATE_DIR` holds only runtime mount registry/logs; wiping
  it after an unmount simulates a host restart and remounting from a different
  path works.

## Repository layout

```
oceanfs/
  Cargo.toml
  src/                    # Rust implementation (DB layer, CLI, FUSE daemon)
  scripts/oceanfs         # Convenience entrypoint; auto-builds if binary missing
  scripts/verify_all.sh   # Automated 10-test + 3-metric dual-mode evaluator
  README.md               # This document
```

## Prerequisites & Build

Requirements:

- Linux host with FUSE enabled (`/dev/fuse` present) and `fusermount3` or
  `fusermount` installed for unprivileged mounts.
- Rust toolchain (`cargo`, `rustc`; edition 2021). No system `libfuse` C
  development headers are required because the FUSE layer uses pure-Rust
  `fuser` with default features disabled.
- A reachable SQL endpoint:
  - **`cow` mode (default):** OceanSeek 4.6.3.0/4.6.3.1 in MySQL mode, MySQL,
    or MariaDB. Pre-create one empty database for OceanFS; no `CREATE
    DATABASE` privilege is required.
  - **`fork-db` mode:** OceanSeek 4.6.3.1 MySQL-mode user tenant with
    `FORK DATABASE` support and privileges to create/drop/fork databases under
    `OCEANFS_DB_PREFIX`.

Build the release binary:

```sh
cd oceanfs
cargo build --release
./target/release/oceanfs --help
```

`oceanfs/scripts/oceanfs` is an executable wrapper that locates
`oceanfs/target/release/oceanfs` and runs `cargo build --release` in `oceanfs/`
automatically if the binary is missing, then `exec`s it with all arguments and
all inherited `OCEANFS_*` environment variables forwarded unchanged (including
`OCEANFS_STORAGE_MODE`, `OCEANFS_DATABASE`, `OCEANFS_HOST`, `OCEANFS_PORT`,
`OCEANFS_USER`, `OCEANFS_PASSWORD`, `OCEANFS_DB_PREFIX`, and
`OCEANFS_STATE_DIR`):

```sh
export PATH="$PWD/oceanfs/scripts:$PATH"
oceanfs --help
# or directly:
./oceanfs/scripts/oceanfs --help
```

## Configuration

OceanFS reads the following environment variables (global CLI flags override
them; flags may appear before or after the subcommand):

| Environment variable | CLI flag | Default | Purpose |
|---|---|---|---|
| `OCEANFS_STORAGE_MODE` | `--storage-mode <MODE>` | `cow` | Storage architecture: `cow` (single-DB Copy-on-Write) or `fork-db` (one database per branch, OceanSeek `FORK DATABASE`). |
| `OCEANFS_DATABASE` | `--database <DB>` | unset | **`cow` mode only:** pre-created empty database that holds `ofs_branches`, `ofs_inodes`, `ofs_dentries`, `ofs_chunk_map`, and `ofs_chunks`. OceanFS never creates or drops this database. |
| `OCEANFS_HOST` | `--host <HOST>` | `127.0.0.1` | OceanSeek / MySQL host. |
| `OCEANFS_PORT` | `--port <PORT>` | `2881` | MySQL-wire port (use `3306` for MySQL/MariaDB). |
| `OCEANFS_USER` | `--user <USER>` | `root` | Database user. |
| `OCEANFS_PASSWORD` | `--password <PASSWORD>` | empty | Database password. |
| `OCEANFS_DB_PREFIX` | `--db-prefix <PREFIX>` | `oceanfs` | Prefix for `fork-db` metadata/branch databases (and isolated test database names); use a unique prefix per run. |
| `OCEANFS_STATE_DIR` | `--state-dir <DIR>` | `$XDG_RUNTIME_DIR/oceanfs` or `/tmp/oceanfs-<uid>` | Local runtime state directory (mount registry + daemon logs). |

Additional tuning flags/environment variables (optional):

| Environment variable | CLI flag | Default | Purpose |
|---|---|---|---|
| `OCEANFS_LOB_INROW_THRESHOLD` | `--lob-inrow-threshold <BYTES>` | `8192` | In-row LOB threshold for `ofs_chunks` / `file_chunks`. |
| `OCEANFS_LOB_INTABLE_THRESHOLD` | `--lob-intable-threshold <BYTES>` | `65536` | In-table LOB threshold for `ofs_chunks` / `file_chunks`. |
| `OCEANFS_IMPORT_WORKERS` | `--import-workers <N>` | CPU-based (2–8) | Parallel import workers. |
| `OCEANFS_POOL_MAX_CONNS` | `--pool-max-conns <N>` | `16` | SQL connection pool size. |

### Privileges

- **`cow` mode (default):** create the empty database once (as an admin or
  evaluator) and grant the runtime user only database-local privileges
  (table create/read/write/drop on that database). No `CREATE DATABASE` or
  `DROP DATABASE` privilege is required, and `verify_all.sh` never runs
  `CREATE DATABASE` or `DROP DATABASE` when the caller supplies
  `OCEANFS_DATABASE`.
- **`fork-db` mode:** use a MySQL-mode user tenant that can create, drop, and
  fork databases under `OCEANFS_DB_PREFIX` on OceanSeek 4.6.3.1.

Example `cow` configuration (pre-created empty database, restricted user):

```sh
export OCEANFS_STORAGE_MODE=cow                 # default; may be omitted
export OCEANFS_HOST=127.0.0.1
export OCEANFS_PORT=2881
export OCEANFS_USER='oceanfs_user@mysql_tenant'
export OCEANFS_PASSWORD='your-password'
export OCEANFS_DATABASE='oceanfs_eval_db'       # already exists and is empty
export OCEANFS_STATE_DIR="$HOME/.local/state/oceanfs"

./oceanfs/scripts/oceanfs list
```

Example `fork-db` configuration (OceanSeek 4.6.3.1 native `FORK DATABASE`):

```sh
export OCEANFS_STORAGE_MODE=fork-db
export OCEANFS_HOST=127.0.0.1
export OCEANFS_PORT=2881
export OCEANFS_USER='root@mysql_tenant'
export OCEANFS_PASSWORD='your-password'
export OCEANFS_DB_PREFIX="oceanfs_$(id -u)_$(date +%s)"
export OCEANFS_STATE_DIR="$HOME/.local/state/oceanfs"

./oceanfs/scripts/oceanfs list
```

Or equivalently pass global flags:

```sh
./oceanfs/scripts/oceanfs \
  --storage-mode cow --database oceanfs_eval_db \
  --host 127.0.0.1 --port 2881 \
  --user 'oceanfs_user@mysql_tenant' --password 'your-password' \
  --state-dir /tmp/oceanfs-state \
  list
```

## Command mapping

All six evaluator operations are non-interactive. Their semantics are the same
in both storage modes; the table shows the mode-specific backing behavior.

| Issue operation | OceanFS command | Behavior |
|---|---|---|
| `import` | `oceanfs import <src_dir> <branch>` | Imports a local directory as a new branch, storing directory entries, metadata, and file contents. In `cow` mode it writes the branch and files into the single `OCEANFS_DATABASE` (`ofs_*` tables); in `fork-db` mode it creates a branch database under `OCEANFS_DB_PREFIX` (`inodes`, `dentries`, `file_chunks`). |
| `mount` | `oceanfs mount <branch> <mountpoint>` | Starts the detached FUSE daemon and returns after the ready-pipe handshake; creates the mountpoint if needed. Works identically in both modes. |
| `fork` | `oceanfs fork <src_branch> <dst_branch>` | Flushes a mounted source; the new branch is initially **unmounted**. **`cow`:** O(1) single-row insert into `ofs_branches` sharing immutable ancestor metadata and chunk payloads (~0 B duplicated file data). **`fork-db`:** runs OceanSeek `FORK DATABASE` for a native CoW snapshot and waits for async DDL completion. |
| `list` | `oceanfs list` (or `oceanfs list --json`) | Prints every branch with `BRANCH`, `STATUS` (`mounted`/`unmounted`), `MOUNTPOINT`, `PARENT`, `DATABASE`. In `cow` mode `DATABASE` is the single shared database; in `fork-db` mode it is the branch's own database. |
| `unmount` | `oceanfs unmount <mountpoint_or_branch>` | Detaches FUSE, stops the daemon, and removes the live mount registry entry; the branch and its data remain. |
| `drop` | `oceanfs drop <branch>` | Requires the branch to be unmounted. **`cow`:** removes branch metadata and cascades branch-scoped rows, reclaiming unreferenced chunks while preserving chunks still shared by surviving branches. **`fork-db`:** drops the branch database with `recyclebin = OFF`/purged so storage is freed and the name can be reused immediately. |

Example `oceanfs list` output:

```text
# cow mode (single shared database)
BRANCH  STATUS     MOUNTPOINT        PARENT  DATABASE
main    mounted    /abs/work         -       oceanfs_eval_db
trial   unmounted  -                 main    oceanfs_eval_db

# fork-db mode (one database per branch)
BRANCH  STATUS     MOUNTPOINT        PARENT  DATABASE
main    mounted    /abs/work         -       ofs_..._main
trial   unmounted  -                 main    ofs_..._trial
```

### Verbatim example workflow

The issue #15 workflow works identically in `cow` (default) and `fork-db`
modes:

```sh
oceanfs import ./input main
oceanfs mount main ./work
# Move ./input out of the way. The mounted files must remain readable and writable.

oceanfs fork main trial
oceanfs list
# main is mounted. trial exists but is not mounted yet.

echo "Try a different route" > ./work/route-note.txt
oceanfs mount trial ./test
# The new note must be absent from ./test.
# Delete a shared configuration file in ./test. It must still exist in ./work.

oceanfs unmount ./test
oceanfs drop trial
oceanfs fork main trial
oceanfs mount trial ./test
# The new fork includes both the note and the original configuration file.
```

## Verification & Benchmark

`oceanfs/scripts/verify_all.sh` is a non-interactive, self-cleaning evaluator
that verifies all 10 functional tests (10 points each, 100 points total) and
measures all 3 performance/ranking metrics from issue #15. It supports both
storage modes through `OCEANFS_STORAGE_MODE` (default `cow`).

- **`cow` mode (default):** if the caller sets `OCEANFS_DATABASE`, the script
  uses that pre-created database directly and **never attempts `CREATE
  DATABASE` or `DROP DATABASE`**. Cleanup drops branches and then the OceanFS
  tables (`ofs_branches`, `ofs_inodes`, `ofs_dentries`, `ofs_chunk_map`,
  `ofs_chunks`) only. If `OCEANFS_DATABASE` is unset, the script creates an
  isolated database `${prefix}_cow` and drops that database on exit.
- **`fork-db` mode:** the script uses isolated databases under the random
  `OCEANFS_DB_PREFIX` and drops branches/databases on exit.

The script:

1. Builds `oceanfs/target/release/oceanfs` with `cargo build --release` if the
   release binary is missing (so build time is not counted as import time).
2. Creates an isolated temporary workspace, a random `OCEANFS_DB_PREFIX`, and a
   temporary `OCEANFS_STATE_DIR`.
3. Generates a deterministic synthetic project at `./input` containing nested
   directories, empty directories, text files, a 128 KiB binary, two large
   binaries (> 2 MiB: 2.75 MiB and 2.25 MiB) to exercise multi-chunk and tiered
   LOB storage, zero-byte files, executable scripts (`0755`), relative symlinks,
   and UTF-8 filenames, and records a full manifest (path, type, mode, size,
   SHA-256, symlink target).
4. Runs the 10 official functional tests in order:
   1. Import integrity (import, mount, move `./input` away, list status, full
      manifest verification)
   2. Persistence (write, unmount, wipe `OCEANFS_STATE_DIR`, remount at a
      different path, verify originals + new file)
   3. Binary overwrite (2.5 MiB with NUL bytes, then 17 KiB, then 37 bytes;
      exact size + SHA-256 each time)
   4. Empty files (create 0-byte file, verify list/read, delete, verify absent
      from `listdir` and `open` raises `ENOENT`)
   5. Initial fork state (new fork listed `unmounted`, `main` `mounted`; mounted
      fork matches full main snapshot)
   6. Changes before the fork (add/modify/delete in main before fork, all
      reflected in fork)
   7. Snapshot timing (fork, immediately add/modify/delete in main before first
      branch mount; all post-fork changes absent from branch)
   8. Branch isolation (add/modify/delete in branch leaves main unchanged)
   9. Original project isolation (add/modify/delete in main leaves mounted
      branch unchanged)
   10. Branch lifecycle (unmount preserves branch; drop removes it from list;
       re-forking captures latest main state)
5. Measures and prints the 3 performance metrics:
   - **Time to a usable branch:** three distinct branches (`bench_1`,
     `bench_2`, `bench_3`) forked from `main`, immediately mounted, with the
     timer running through the first SHA-256-verified read of the designated
     file (`data/medium.bin` by default; override with `OCEANFS_BENCH_FILE`).
     Unmounting/dropping is outside the timed region. Reports all three times
     and the median (median is reported only if all three trials pass).
   - **Initialization time:** elapsed time from the start of
     `oceanfs import ./input main` until it exits successfully; counts as valid
     only after `./input` is moved away and test 1 validation passes.
   - **Additional storage:** before each snapshot the script runs best-effort
     `ANALYZE TABLE` on `ofs_branches`, `ofs_inodes`, `ofs_dentries`,
     `ofs_chunk_map`, `ofs_chunks` (`cow` mode) or `inodes`, `dentries`,
     `file_chunks` (`fork-db` mode) so table statistics are fresh. It then
     reports **both**:
     - **Physical bytes:** `information_schema.TABLES`
       (`SUM(DATA_LENGTH + INDEX_LENGTH)`), scoped to `OCEANFS_DATABASE` in
       `cow` mode or to `OCEANFS_DB_PREFIX` databases in `fork-db` mode; and
     - **Logical payload bytes:** `SUM(OCTET_LENGTH(data))` from `ofs_chunks`
       (`cow`) or all `file_chunks` tables (`fork-db`).
     Measurements are taken before forking, after creating a CoW branch, and
     after a common mutation set in that branch (add 512 KiB file, overwrite
     `data/medium.bin` with 128 KiB, delete `docs/user guide.md`). In `cow`
     mode the logical `ofs_chunks` payload increase on fork is exactly ~0 B,
     demonstrating byte-for-byte CoW sharing; in `fork-db` mode logical rows
     appear in the branch table while physical storage is shared by native
     `FORK DATABASE`. Storage queries try installed Python MySQL drivers, then
     `mysql`/`mariadb` CLI if present, then a built-in stdlib raw MySQL
     wire-protocol client (`mysql_native_password` and `caching_sha2_password`
     with TLS/RSA); if no client/server query succeeds, the metric prints `N/A`
     gracefully without failing the functional tests.
6. Runs an **extended/bonus check** after the official 100/100 scorecard
   (clearly labeled as bonus and excluded from the score): nested fork
   `main` -> `nested_a` -> `nested_b`, then drops the intermediate `nested_a`
   while `nested_b` remains intact and mountable.
7. On exit (including signals), an `EXIT` trap unmounts every tracked
   mountpoint (with `fusermount`/`fusermount3` lazy-unmount fallback), drops
   every tracked branch (including `main`, benchmark, and trial branches),
   cleans up the test database/tables as described above, and removes the
   temporary workspace and state directory.

Run it with the default `cow` mode (script creates its own isolated database):

```sh
export OCEANFS_HOST=127.0.0.1
export OCEANFS_PORT=2881
export OCEANFS_USER='root@mysql_tenant'
export OCEANFS_PASSWORD='your-password'

OCEANFS_STORAGE_MODE=cow bash oceanfs/scripts/verify_all.sh
```

Run it with a caller-provided pre-created empty database (no `CREATE DATABASE`
or `DROP DATABASE`; suitable for restricted-privilege evaluation):

```sh
OCEANFS_STORAGE_MODE=cow \
OCEANFS_DATABASE=oceanfs_eval_db \
OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=2881 \
OCEANFS_USER='oceanfs_user@mysql_tenant' OCEANFS_PASSWORD='your-password' \
  bash oceanfs/scripts/verify_all.sh
```

Run it with native `fork-db` mode on OceanSeek 4.6.3.1:

```sh
OCEANFS_STORAGE_MODE=fork-db \
OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=2881 \
OCEANFS_USER='root@mysql_tenant' OCEANFS_PASSWORD='your-password' \
  bash oceanfs/scripts/verify_all.sh
```

Save a machine-readable report (including the generated manifest, physical and
logical storage fields, and extended check result) with:

```sh
OCEANFS_VERIFY_REPORT=/tmp/oceanfs-verify-report.json \
  bash oceanfs/scripts/verify_all.sh
```

Optional evaluator environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `OCEANFS_STORAGE_MODE` | `cow` | `cow` (single-DB CoW) or `fork-db` (branch-per-database OceanSeek `FORK DATABASE`). |
| `OCEANFS_DATABASE` | unset | Pre-created empty database for `cow` mode. If set, `verify_all.sh` uses it directly and never creates/drops a database. |
| `OCEANFS_BIN` | `scripts/oceanfs` | Override CLI executable; skips release build check |
| `OCEANFS_VERIFY_REPORT` | unset | Path to write JSON report |
| `OCEANFS_BENCH_FILE` | `data/medium.bin` | Designated manifest file for time-to-branch metric |
| `OCEANFS_CMD_TIMEOUT` | `120` | Per-command timeout (seconds) |
| `OCEANFS_IMPORT_TIMEOUT` | `600` | Import timeout (seconds) |
| `OCEANFS_VERBOSE` | unset | Print Python tracebacks on failures when `1` |

The script exits `0` only when the official functional score is `100/100` and
all three time-to-usable-branch trials pass; the extended nested-fork check is
reported as a bonus and does not change the 100/100 scorecard. Storage
unavailability is reported as a warning/`N/A` rather than a hard failure.

## Verification Results

Measured on **2026-12-31** on branch `feat/oceanfs` (PR #16) against a live
database and real Linux FUSE3 mounts.

### Test environment & build

- **Host / FUSE:** Linux `7.4.0-6-cachyos-deckify` x86_64 with real Linux
  FUSE3 (`fusermount3` 3.18.3, `/dev/fuse` present).
- **Database:** MariaDB `10.11.20-MariaDB-ubu2204` in a local Docker container
  exposed on `127.0.0.1:13306` (`--max-allowed-packet=64M`).
  OceanSeek 4.6.3.1 native `FORK DATABASE` and tiered LOB table options were
  not available in this test environment; see **Notes** for how each storage
  mode maps onto MariaDB.
- **Toolchain:** `rustc 1.101.0`, `cargo 1.101.0`.
  `RUSTFLAGS="-D warnings" cargo build --release` succeeded with **zero
  warnings**.
- **Unit tests:** `RUSTFLAGS="-D warnings" cargo test` ->
  **40 passed; 0 failed; 5 ignored** (the 5 ignored tests require a live
  MySQL/MariaDB server).
- **DB integration tests:**
  ```sh
  OCEANFS_TEST_MYSQL=1 OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=13306 \
  OCEANFS_USER=root OCEANFS_PASSWORD=oceanfs_test_pw \
    cargo test -- --ignored
  ```
  -> **5 passed; 0 failed**:
  `integration_cow_store_fork_lifecycle`,
  `integration_cow_nested_forks_and_drop_cascade`,
  `integration_cow_single_db_restricted_user`,
  `integration_meta_store_fork_lifecycle`,
  `integration_cow_write_amplification_and_fork_isolation`.

### 1. Single-DB CoW with a restricted evaluator database (`OCEANFS_STORAGE_MODE=cow`, default)

- **Date / branch:** 2026-12-31 / `feat/oceanfs`.
- **Test environment / privilege setup:** MariaDB 10.11.20 on
  `127.0.0.1:13306`; one pre-created empty database `oceanfs_eval_db` and a
  restricted user created with:
  ```sql
  CREATE DATABASE oceanfs_eval_db;
  CREATE USER 'evaluser'@'%' IDENTIFIED BY 'eval_pw';
  GRANT ALL PRIVILEGES ON oceanfs_eval_db.* TO 'evaluser'@'%';
  ```
  `evaluser` has **no `CREATE DATABASE` / `DROP DATABASE` privilege** (verified:
  `CREATE DATABASE should_fail` fails with `ERROR 1044 (42000): Access denied`).
  `verify_all.sh` used the caller-provided database directly and never issued
  `CREATE DATABASE` or `DROP DATABASE`; after cleanup the database remained
  empty (zero `ofs_*` tables).
- **Command:**
  ```sh
  OCEANFS_STORAGE_MODE=cow OCEANFS_DATABASE=oceanfs_eval_db \
  OCEANFS_USER=evaluser OCEANFS_PASSWORD=eval_pw \
  OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=13306 \
    ./oceanfs/scripts/verify_all.sh
  ```
- **Build / unit tests:** `cargo build --release` with `RUSTFLAGS="-D warnings"`
  (zero warnings); `cargo test`: 40 passed, 5 ignored; `cargo test -- --ignored`
  against MariaDB: 5/5 passed (including
  `integration_cow_single_db_restricted_user` and
  `integration_cow_write_amplification_and_fork_isolation`).
- **Functional score:** **100/100**.
- **Functional tests:** **10/10 PASS** (all ten tests 10/10 each).
- **Extended nested-fork bonus check:** **PASS** (`main -> nested_a ->
  nested_b`, then dropping intermediate `nested_a` left `nested_b` and `main`
  intact).
- **Performance metrics:**

| Metric | Result |
|---|---|
| 1. Time to a usable branch — `bench_1` / `bench_2` / `bench_3` | 33.05 ms / 29.09 ms / 29.29 ms |
| 1. Time to a usable branch — median | **29.29 ms** (`29.288960999110714 ms`) |
| 2. Initialization time (`import ./input main`) | **132.31 ms** (`132.31021299725398 ms`) |
| 3. Physical storage — before fork | 5,865,472 B (5.594 MiB) |
| 3. Physical storage — after fork (increase) | 5,865,472 B (**+0 B**) |
| 3. Physical storage — after mutations (increase) | 7,962,624 B (+2,097,152 B / 2.000 MiB) |
| 3. Logical payload (`ofs_chunks`) — before fork | 5,375,355 B (5.126 MiB) |
| 3. Logical payload (`ofs_chunks`) — after fork (increase, expected ~0 B) | 5,375,355 B (**+0 B**) |
| 3. Logical payload (`ofs_chunks`) — after mutations (increase) | 6,030,715 B (+655,360 B / 640.00 KiB) |
| 3. Sum of increases — physical / logical | 2,097,152 B / 655,360 B |

- **Raw verification output:**

```text
[verify] storage mode: cow; using caller-provided OCEANFS_DATABASE=oceanfs_eval_db (no CREATE/DROP DATABASE)
==========================================================================
OceanFS Verification Suite
==========================================================================
server:       127.0.0.1:13306 (user=evaluser)
server ver:   10.11.20-MariaDB-ubu2204
storage mode: cow
database:     oceanfs_eval_db (caller-provided, not dropped)
db_prefix:    ofs_eval_91eb9817
state_dir:    /tmp/oceanfs-verify.duFf8H/state
workspace:    /tmp/oceanfs-verify.duFf8H/workspace
cli:          /home/zzstar/.lody/repos/github---zzstar101---oceanseek/worktrees/cba644c4-e53c-4339-838e-9133b6f003ca/oceanfs/scripts/oceanfs
bench file:   data/medium.bin

[setup] generating deterministic synthetic project at ./input ...
[setup] generated 44 manifest entries (2 files > 2 MiB, 2 zero-byte files, 3 symlinks, 19 directories)

[ 1/10] Import integrity ... PASS (+10) - import=132.31 ms; verified 44 manifest entries after moving ./input away

[perf] measuring all 3 performance ranking metrics ...

[ 2/10] Persistence ... PASS (+10) - persisted new file + original files after state-dir wipe and remount at ./work_restarted

[ 3/10] Binary overwrite ... PASS (+10) - verified binary overwrite stages: 2.5 MiB=06ab8cc4f1ab..., 17 KiB=6f9c0368adc0..., 37 bytes=609717be91f2...

[ 4/10] Empty files ... PASS (+10) - zero-byte file listed/read as empty; deletion removes it from listdir and open() raises ENOENT

[ 5/10] Initial fork state ... PASS (+10) - trial listed unmounted while main mounted; mounted trial matches main (48 entries)

[ 6/10] Changes before the fork ... PASS (+10) - add, modify and delete before fork all present in before_fork_branch

[ 7/10] Snapshot timing ... PASS (+10) - snap_timing excluded all post-fork add/modify/delete mutations made before first mount

[ 8/10] Branch isolation ... PASS (+10) - branch add/modify/delete isolated from main

[ 9/10] Original project isolation ... PASS (+10) - main add/modify/delete isolated from mounted branch

[10/10] Branch lifecycle ... PASS (+10) - unmount preserves branch; drop removes it from list; re-fork captures latest main state

==========================================================================
Extended Bonus Check (not part of the official 100/100 scorecard)
==========================================================================
[extended/bonus] Nested fork + intermediate drop ... PASS
  nested fork main -> nested_a -> nested_b; dropping intermediate nested_a left nested_b and main intact

==========================================================================
Performance Ranking Metrics
==========================================================================
1. Time to a usable branch (designated file: data/medium.bin)
   - bench_1: 33.05 ms  [PASS]
   - bench_2: 29.09 ms  [PASS]
   - bench_3: 29.29 ms  [PASS]
   median (all 3 trials passed): 29.29 ms
2. Initialization time
   import ./input main: 132.31 ms  [VALID]
3. Additional storage (cow mode; physical table+index bytes + logical payload bytes)
   physical (information_schema.TABLES, DATA_LENGTH + INDEX_LENGTH):
     before fork:        5865472 B (5.594 MiB)
     after fork:         5865472 B (5.594 MiB)  (increase: 0 B (0 B))
     after mutations:    7962624 B (7.594 MiB)  (increase: 2097152 B (2.000 MiB))
     sum of increases:   2097152 B (2.000 MiB)
     total delta:        2097152 B (2.000 MiB)
   logical payload (SUM(OCTET_LENGTH(data)) from ofs_chunks):
     before fork:        5375355 B (5.126 MiB)
     after fork:         5375355 B (5.126 MiB)  (increase: 0 B (0 B))
     after mutations:    6030715 B (5.751 MiB)  (increase: 655360 B (640.00 KiB))
     sum of increases:   655360 B (640.00 KiB)
     total delta:        655360 B (640.00 KiB)
   ANALYZE TABLE: refreshed before before-fork / after-fork / after-mutations snapshots

==========================================================================
Functional Test Summary
==========================================================================
   1. Import integrity             PASS  10/10
   2. Persistence                  PASS  10/10
   3. Binary overwrite             PASS  10/10
   4. Empty files                  PASS  10/10
   5. Initial fork state           PASS  10/10
   6. Changes before the fork      PASS  10/10
   7. Snapshot timing              PASS  10/10
   8. Branch isolation             PASS  10/10
   9. Original project isolation   PASS  10/10
  10. Branch lifecycle             PASS  10/10
--------------------------------------------------------------------------
Functional score: 100/100
Performance summary:
  storage_mode = cow
  time_to_usable_branch_median_ms = 29.288960999110714 (valid=True)
  initialization_time_ms = 132.31021299725398 (valid=True)
  additional_storage: before=5865472 B, after_fork=5865472 B, after_mutations=7962624 B, fork_increase=0 B, mutation_increase=2097152 B, sum_increases=2097152 B
  additional_storage_logical: before=5375355 B, after_fork=5375355 B, after_mutations=6030715 B, fork_increase=0 B, mutation_increase=655360 B, sum_increases=655360 B
  extended_bonus (not scored): Nested fork + intermediate drop = PASS

[report] wrote JSON report to /tmp/verify_cow_direct_report.json

RESULT: functional=100/100, storage_mode=cow, time_to_usable_branch_valid=True, initialization_valid=True, storage_available=True, extended_bonus=True
```

### 2. Native-style `fork-db` mode (`OCEANFS_STORAGE_MODE=fork-db`)

- **Date / branch:** 2026-12-31 / `feat/oceanfs`.
- **Test environment:** MariaDB 10.11.20 on `127.0.0.1:13306` with the `root`
  user. Because MariaDB does not implement `FORK DATABASE`, this run exercised
  `fork-db` mode's transactional snapshot-copy fallback; the native OceanSeek
  4.6.3.1 `FORK DATABASE` path was not available in this environment (see
  **Notes**).
- **Command:**
  ```sh
  OCEANFS_STORAGE_MODE=fork-db \
  OCEANFS_USER=root OCEANFS_PASSWORD=oceanfs_test_pw \
  OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=13306 \
    ./oceanfs/scripts/verify_all.sh
  ```
- **Functional score:** **100/100**.
- **Functional tests:** **10/10 PASS** (all ten tests 10/10 each).
- **Extended nested-fork bonus check:** **PASS** (`main -> nested_a ->
  nested_b`, then dropping intermediate `nested_a` left `nested_b` and `main`
  intact).
- **Performance metrics:**

| Metric | Result |
|---|---|
| 1. Time to a usable branch — `bench_1` / `bench_2` / `bench_3` | 126.69 ms / 130.56 ms / 183.15 ms |
| 1. Time to a usable branch — median | **130.56 ms** (`130.55697199888527 ms`) |
| 2. Initialization time (`import ./input main`) | **119.99 ms** (`119.98757798573934 ms`) |
| 3. Physical storage — before fork | 5,865,472 B (5.594 MiB) |
| 3. Physical storage — after fork (increase) | 11,698,176 B (+5,832,704 B / 5.562 MiB) |
| 3. Physical storage — after mutations (increase) | 13,795,328 B (+2,097,152 B / 2.000 MiB) |
| 3. Logical payload (`file_chunks`) — before fork | 5,375,355 B (5.126 MiB) |
| 3. Logical payload (`file_chunks`) — after fork (increase) | 10,750,710 B (+5,375,355 B / 5.126 MiB) |
| 3. Logical payload (`file_chunks`) — after mutations (increase) | 11,274,957 B (+524,247 B / 511.96 KiB) |
| 3. Sum of increases — physical / logical | 7,929,856 B / 5,899,602 B |

- **Raw verification output:**

```text
[verify] storage mode: fork-db (one database per branch under prefix ofs_eval_9db90603)
==========================================================================
OceanFS Verification Suite
==========================================================================
server:       127.0.0.1:13306 (user=root)
server ver:   10.11.20-MariaDB-ubu2204
storage mode: fork-db
db_prefix:    ofs_eval_9db90603
state_dir:    /tmp/oceanfs-verify.H1u7ZM/state
workspace:    /tmp/oceanfs-verify.H1u7ZM/workspace
cli:          /home/zzstar/.lody/repos/github---zzstar101---oceanseek/worktrees/cba644c4-e53c-4339-838e-9133b6f003ca/oceanfs/scripts/oceanfs
bench file:   data/medium.bin

[setup] generating deterministic synthetic project at ./input ...
[setup] generated 44 manifest entries (2 files > 2 MiB, 2 zero-byte files, 3 symlinks, 19 directories)

[ 1/10] Import integrity ... PASS (+10) - import=119.99 ms; verified 44 manifest entries after moving ./input away

[perf] measuring all 3 performance ranking metrics ...

[ 2/10] Persistence ... PASS (+10) - persisted new file + original files after state-dir wipe and remount at ./work_restarted

[ 3/10] Binary overwrite ... PASS (+10) - verified binary overwrite stages: 2.5 MiB=06ab8cc4f1ab..., 17 KiB=6f9c0368adc0..., 37 bytes=609717be91f2...

[ 4/10] Empty files ... PASS (+10) - zero-byte file listed/read as empty; deletion removes it from listdir and open() raises ENOENT

[ 5/10] Initial fork state ... PASS (+10) - trial listed unmounted while main mounted; mounted trial matches main (48 entries)

[ 6/10] Changes before the fork ... PASS (+10) - add, modify and delete before fork all present in before_fork_branch

[ 7/10] Snapshot timing ... PASS (+10) - snap_timing excluded all post-fork add/modify/delete mutations made before first mount

[ 8/10] Branch isolation ... PASS (+10) - branch add/modify/delete isolated from main

[ 9/10] Original project isolation ... PASS (+10) - main add/modify/delete isolated from mounted branch

[10/10] Branch lifecycle ... PASS (+10) - unmount preserves branch; drop removes it from list; re-fork captures latest main state

==========================================================================
Extended Bonus Check (not part of the official 100/100 scorecard)
==========================================================================
[extended/bonus] Nested fork + intermediate drop ... PASS
  nested fork main -> nested_a -> nested_b; dropping intermediate nested_a left nested_b and main intact

==========================================================================
Performance Ranking Metrics
==========================================================================
1. Time to a usable branch (designated file: data/medium.bin)
   - bench_1: 126.69 ms  [PASS]
   - bench_2: 130.56 ms  [PASS]
   - bench_3: 183.15 ms  [PASS]
   median (all 3 trials passed): 130.56 ms
2. Initialization time
   import ./input main: 119.99 ms  [VALID]
3. Additional storage (fork-db mode; physical table+index bytes + logical payload bytes)
   physical (information_schema.TABLES, DATA_LENGTH + INDEX_LENGTH):
     before fork:        5865472 B (5.594 MiB)
     after fork:         11698176 B (11.156 MiB)  (increase: 5832704 B (5.562 MiB))
     after mutations:    13795328 B (13.156 MiB)  (increase: 2097152 B (2.000 MiB))
     sum of increases:   7929856 B (7.562 MiB)
     total delta:        7929856 B (7.562 MiB)
   logical payload (SUM(OCTET_LENGTH(data)) from file_chunks):
     before fork:        5375355 B (5.126 MiB)
     after fork:         10750710 B (10.253 MiB)  (increase: 5375355 B (5.126 MiB))
     after mutations:    11274957 B (10.753 MiB)  (increase: 524247 B (511.96 KiB))
     sum of increases:   5899602 B (5.626 MiB)
     total delta:        5899602 B (5.626 MiB)
   ANALYZE TABLE: refreshed before before-fork / after-fork / after-mutations snapshots

==========================================================================
Functional Test Summary
==========================================================================
   1. Import integrity             PASS  10/10
   2. Persistence                  PASS  10/10
   3. Binary overwrite             PASS  10/10
   4. Empty files                  PASS  10/10
   5. Initial fork state           PASS  10/10
   6. Changes before the fork      PASS  10/10
   7. Snapshot timing              PASS  10/10
   8. Branch isolation             PASS  10/10
   9. Original project isolation   PASS  10/10
  10. Branch lifecycle             PASS  10/10
--------------------------------------------------------------------------
Functional score: 100/100
Performance summary:
  storage_mode = fork-db
  time_to_usable_branch_median_ms = 130.55697199888527 (valid=True)
  initialization_time_ms = 119.98757798573934 (valid=True)
  additional_storage: before=5865472 B, after_fork=11698176 B, after_mutations=13795328 B, fork_increase=5832704 B, mutation_increase=2097152 B, sum_increases=7929856 B
  additional_storage_logical: before=5375355 B, after_fork=10750710 B, after_mutations=11274957 B, fork_increase=5375355 B, mutation_increase=524247 B, sum_increases=5899602 B
  extended_bonus (not scored): Nested fork + intermediate drop = PASS

[report] wrote JSON report to /tmp/verify_forkdb_report.json

RESULT: functional=100/100, storage_mode=fork-db, time_to_usable_branch_valid=True, initialization_valid=True, storage_available=True, extended_bonus=True
```

### Notes

- **Backend/version.** All live measurements above were taken on MariaDB
  10.11.20 with real Linux FUSE3. The `cow` engine uses only ordinary SQL
  tables, so it runs unchanged on MariaDB, MySQL, OceanSeek 4.6.3.0, and
  OceanSeek 4.6.3.1. On MariaDB, OceanSeek-specific tiered LOB table options
  are not recognized, so OceanFS automatically uses its plain `LONGBLOB`
  fallback schema; on OceanSeek 4.6.3.1 the same tables are created with
  `LOB_INROW_THRESHOLD = 8192` / `LOB_INTABLE_THRESHOLD = 65536`.
- **`fork-db` on MariaDB.** MariaDB does not support `FORK DATABASE`, so the
  measured `fork-db` numbers reflect OceanFS's transactional snapshot-copy
  fallback (which duplicates the branch data at fork: +5,375,355 B logical and
  +5,832,704 B physical). On OceanSeek 4.6.3.1, `fork-db` uses native `FORK
  DATABASE` plus async DDL waiting, so branch payloads are physically shared
  and the logical rows appear in the branch `file_chunks` table; that native
  path is the production target for `fork-db` mode.
- **`ANALYZE TABLE` behavior.** `verify_all.sh` runs best-effort `ANALYZE TABLE`
  on the OceanFS tables before each of the three storage snapshots; on MariaDB
  10.11 all three refreshes succeeded. `information_schema.TABLES` values are
  engine statistics (InnoDB `DATA_LENGTH + INDEX_LENGTH`, including page
  overhead and free space), so physical deltas are larger than raw payload
  bytes after mutations.
- **Physical CoW sharing vs. logical payload accounting.** In `cow` mode,
  `fork` inserts a single row into `ofs_branches` and shares immutable
  inode/dentry/chunk payload rows through `ofs_chunk_map`, so **both** the
  physical table bytes and the logical `SUM(OCTET_LENGTH(data))` over
  `ofs_chunks` increase by exactly **0 B** at fork time. After the mutation set
  only new/changed chunk payloads are written: the 512 KiB add + 128 KiB
  overwrite produce **+655,360 B (640.00 KiB) logical** payload growth
  (previously +35,979,264 B / 34.312 MiB from O(N^2) per-write chunk copies),
  while physical storage grows by **+2,097,152 B (2.000 MiB)** including
  InnoDB page overhead. The sequential-write collapse and post-fork pinned
  snapshot preservation are covered by
  `integration_cow_write_amplification_and_fork_isolation`: 256 x 4 KiB writes
  produce one chunk, a fork pins that chunk, and 256 x 4 KiB post-fork writes
  reuse a single new unpinned chunk while the snapshot stays byte-identical. In
  `fork-db` mode the logical accounting is per-branch `file_chunks` rows; on
  OceanSeek 4.6.3.1 native `FORK DATABASE` shares the underlying storage
  physically while the branch table logically exposes the copied rows.
