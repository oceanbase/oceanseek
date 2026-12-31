# OceanFS

A Linux file system stored in OceanSeek. Every workspace can be forked at any moment. The
fork is complete, writable and independent, and costs one small row.

## Build and connect

You need Linux with `/dev/fuse`, a stable Rust toolchain (1.85 or later), and a MySQL-mode
OceanSeek tenant. `fusermount3` (package `fuse3`) is needed only when not running as root. No C
libraries are required. `build.sh` links the program statically if the system has a static C
library, because each command then starts faster; otherwise it builds as usual.

```sh
cd tools/oceanfs-log
./build.sh            # or: cargo build --release
export PATH="$PWD/target/release:$PATH"

export OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=2881
export OCEANFS_USER=root@my_tenant OCEANFS_PASSWORD=...
export OCEANFS_DATABASE=oceanfs      # created if missing
```

## Commands

| Operation | Command |
|---|---|
| import | `oceanfs import <directory> <workspace>` |
| mount | `oceanfs mount <workspace> <mountpoint>` |
| fork | `oceanfs fork <workspace> <new-workspace>` |
| list | `oceanfs list [--json]` |
| unmount | `oceanfs unmount <mountpoint \| workspace>` |
| drop | `oceanfs drop <workspace>` |

No command asks for input. The exit status is 0 on success, and 1 with a message on standard
error otherwise. `list` shows each workspace as `mounted` or `unmounted`, with its mount point and
parent. `mount` creates a missing mount point.

```sh
oceanfs import ./input main
oceanfs mount main ./work
oceanfs fork main trial
echo "Try a different route" > ./work/route-note.txt
oceanfs mount trial ./test           # does not contain the note
oceanfs unmount ./test
oceanfs drop trial
```

Three more commands help with operation: `usage` prints stored rows and bytes, `collect` compacts
the log and deletes unused content immediately, and `stop` unmounts everything and ends the
background process. The first command starts that process again.

## Design

```
 oceanfs CLI --- socket ---> daemon --- SQL ---> ofs_store (kind, id, part) -> data
 kernel -------- FUSE -----> (one per            kind 0: ordered log records
                             database)           kind 1: immutable content packs
```

**One log for all workspaces.** Imports, file changes, forks and drops are records of a single
ordered log, and a record is the only commit point. Because the log orders everything, a fork
record alone defines a snapshot: it means "a copy of the parent as of here". Later changes come
later in the log and cannot reach the fork, however long it stays unmounted.

**Forks.** In memory, a workspace is a persistent map, so copying it takes constant time and
shares all state. The changes that the parent has not committed yet and the fork itself go into
the same record. A fork is therefore one single-statement transaction, even while the parent is
being written.

**Content** is split into 64 KiB chunks, compressed with LZ4 and collected in packs of up to
1.9 MB, which are never modified. Workspaces share packs. A change writes only the affected chunks.

**Mounting.** With root privileges and Linux 5.2 or later, the daemon keeps two FUSE mounts ready
that are not attached to any path. Their protocol handshake is already done, and `mount` only moves
one to its mount point. Otherwise it mounts on request. The kernel may cache everything, as a
mount is the only writer of its workspace, and it is told not to send `open`, `flush` and
`access` requests at all.

**Import** reads, compresses and uploads in parallel, and starts reading while the database
connection is still being set up. The workspace becomes visible with the final log record. A
failed import leaves only unreferenced packs, which garbage collection removes.

**Durability.** A write is acknowledged when it is in the daemon's memory, and committed within
milliseconds. `fsync`, `fork` and `unmount` wait for the commit. A crash can lose the last moments
of writes without `fsync`, as on a local file system, but always leaves a state that existed.
While OceanSeek is unreachable, mounts keep working from memory up to a limit of unsaved changes,
and the commit is repeated. Its sequence number shows whether an earlier attempt succeeded.
Commands and `fsync` report an error after a minute.

**Space.** When the log has grown to a multiple of its useful size, it is replaced by a checkpoint
that stores related workspaces as differences. Packs that no workspace uses are deleted in the
background, at most every 30 seconds.

## Limits

- A writer waits when it is 64 MiB ahead of the database, for example during an outage.
- One daemon per database. If a second one writes, for example on another host or as another
  user, one of them stops with an error. The log is never corrupted.
- Changes through a writable shared memory mapping are part of a fork only after `msync` or
  `munmap`, since the kernel does not report them earlier.
- Extended attributes and access times are not stored. File locks work within one mount.
- Metadata of all workspaces is kept in memory. Content is cached up to an eighth
  of the memory, or `OCEANFS_CACHE_MB`.
- A pack is deleted when nothing in it is used. Partly used packs are not rewritten.
- Without root, imported files belong to the importing user and only that user can enter the
  mount. Permission bits are stored but do not restrict that user, so a project imported from a
  read-only directory is writable.
- If the daemon is killed, its mounts have to be mounted again. Its messages are in
  `~/.local/state/oceanfs/daemon.log`, or in the file named by `OCEANFS_LOG`.

## Tests

```sh
cargo test                                   # in memory, without FUSE or a database
OCEANFS_TEST_DATABASE=1 cargo test           # the same against the configured server
python3 tests/functional.py                  # real mounts: the ten challenge tests and more
python3 tests/benchmark.py 2000              # the three ranking metrics, on an empty database
```

`cargo test` sends FUSE requests to the file system without a kernel. It compares random histories
with a model across forks, restarts, checkpoints and garbage collection, and injects lost
connections before and after a commit. `functional.py` also stops the database while files are
written if `OUTAGE_COMMAND` holds a command that does so.
