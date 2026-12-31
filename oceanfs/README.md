# OceanFS

A Linux file system stored in OceanSeek whose workspaces can be forked in milliseconds.
A fork is one inserted row: no file, table or database is copied, and the new workspace
is complete, writable and independent of the original.

## Requirements

- Linux with FUSE (`/dev/fuse`); `fusermount3` (package `fuse3`) unless you run as root
- Rust through `rustup` (the version is pinned in `rust-toolchain.toml`)
- A MySQL-mode OceanSeek tenant and an account that may create tables in one database

```sh
cd oceanfs
./build.sh        # or `cargo build --release`; the script links statically, which starts faster
export PATH="$PWD/target/release:$PATH"

export OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=2881
export OCEANFS_USER=root@my_tenant OCEANFS_PASSWORD=...
export OCEANFS_DATABASE=oceanfs      # created if missing
```

## Commands

| Operation | Command | |
|---|---|---|
| import | `oceanfs import <directory> <branch>` | Load a directory into a new branch |
| mount | `oceanfs mount <branch> <mountpoint>` | Mount read-write; creates the mountpoint |
| fork | `oceanfs fork <branch> <new-branch>` | Branch off the current contents, mounted or not |
| list | `oceanfs list [--json]` | Name, `mounted`/`unmounted`, mountpoint, parent |
| unmount | `oceanfs unmount <mountpoint\|branch>` | Save everything and detach |
| drop | `oceanfs drop <branch>` | Delete an unmounted branch |

Commands never prompt. They exit with 0 on success, otherwise with 1 and a message on stderr.

```sh
oceanfs import ./input main
oceanfs mount main ./work
oceanfs fork main trial
echo "Try a different route" > ./work/route-note.txt
oceanfs mount trial ./test           # the note is not here
oceanfs unmount ./test
oceanfs drop trial
```

## How it works

```
 oceanfs CLI ──unix socket──> daemon ──SQL──> ofs_branch   name, parent, fork_seq
 kernel ─────────FUSE───────> (one per        ofs_journal  (branch, seq) -> metadata changes
                              database)       ofs_object   (branch, id)  -> immutable contents
```

- **Contents** are cut into 128 KiB chunks and packed into immutable, LZ4-compressed
  objects of up to 1 MiB. Branches share objects.
- **Metadata** is an append-only journal per branch. The daemon holds the directory tree in
  a persistent (structurally shared) map, which it copies in O(1).
- **Fork** waits until every acknowledged write is committed, then inserts a branch row
  holding the parent's journal position. Rows after that position are invisible to the child,
  so later changes cannot leak in, however long the child stays unmounted. The child
  starts from the parent's in-memory tree; without one it replays the journal.
- **Mount** of a branch forked by the same daemon returns once the mountpoint is attached. The
  kernel holds back every access until a query has confirmed what the branch contains, so
  nobody sees outdated files if another host changed it. If another host dropped it, accesses
  fail with "not connected".
- **Writes** are acknowledged once applied in memory. A committer continuously writes
  everything that changed as one transaction, so OceanSeek always holds a state that the file
  system really had. `fsync`, `fork` and `unmount` wait for it.
- **Reclaiming.** A long journal is replaced by a checkpoint and unreferenced objects are
  deleted. Whatever a child still needs is kept, even after its parent is dropped. `drop` hides
  the branch at once and frees its storage in the background.
- **One writer.** Two processes appending to one branch collide on the journal's primary key.
  The loser stops with an error instead of overwriting.

### Why not `FORK DATABASE`?

We measured both on OceanSeek 4.6.3.1 with `lab/probe.py` from
[oceanfs-lab](https://github.com/Xiranwuxianxi/oceanfs-lab/actions/runs/52953808849), on three
GitHub-hosted machines (4 vCPU, 16 GB). Values are the medians of each machine:

| | `FORK DATABASE`, 3 tables | One inserted row |
|---|---|---|
| Fork (`FORK DATABASE` up to the first correct read) | 160 / 194 / 271 ms | 6.4 / 5.5 / 3.9 ms |
| `DROP DATABASE` of a fork | 40 / 74 / 73 s | not needed |

A new connection took 40–58 ms, which is why a daemon keeps connections open. The first
command starts it; it exits after 30 idle minutes.

## Limits

- After a crash of the daemon or host, writes from the last moments that were not followed by
  `fsync` can be missing, as on a local file system. What remains is always a consistent
  earlier state. The kernel does not tell FUSE file systems about a global `sync`, so use
  `fsync` (or `sync FILE`), `fork` or `unmount` to be sure.
- A daemon crash disconnects all mounts of that database. Mount again to continue.
- While OceanSeek restarts or is unreachable, mounts keep working from memory. `fsync`,
  `unmount`, reads that are not cached and writes beyond a buffer of pending changes wait for
  it. If it is still away after ten minutes, changes not yet saved are lost and the mount
  returns `EIO` until it is mounted again. Other commands give up after about a minute.
- Directory trees of mounted branches are kept in memory: about 1.5 KB per file, shared
  between a branch and its forks.
- Extended attributes are not stored, and reading does not update access times.
- Without root, only the mounting user can access a mount.

## Tests

```sh
export OCEANFS_BIN=target/release/oceanfs
python3 tests/e2e.py            # all tests, or name some
python3 tests/bench.py 2000     # the three ranking metrics
```

`tests/e2e.py` uses real mounts and the public commands only. It covers the ten functional
tests of the challenge and:

- random operations compared with a local directory, across remounts and forks
- `kill -9` of the daemon at random moments, and synced data afterwards
- commands issued while a daemon is still exiting
- forks taken while files are being written
- branches changed or dropped by a second daemon, as on another host
- journal replay through several generations, and children of dropped parents
- 100 branches created and mounted concurrently

`tests/stress.py` stops the database while files are being written, and works on large trees:

```sh
OUTAGE_CMD="docker compose restart observer" python3 tests/stress.py outage
python3 tests/stress.py scale 1000000
```
