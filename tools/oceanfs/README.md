# OceanFS

OceanFS mounts an OceanSeek-backed directory on Linux. Create a fork while
the original remains mounted, then edit either version independently. A fork
inserts one row, regardless of the number of files. No source directory,
local mirror or snapshot service is needed after import.

## Build

Build this standalone tool from `tools/oceanfs` with CMake 3.16+, a C++17
compiler, pkg-config, FUSE 3.10+ and MariaDB Connector/C. On Debian or Ubuntu
the development packages are `libfuse3-dev` and `libmariadb-dev`. Install
`fuse3` for `fusermount3` and verify access to `/dev/fuse`. Install
`libssl-dev` to enable reuse of password-protected sessions.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
export PATH="$PWD/build:$PATH"
```

For lower CLI startup cost on a host with static development libraries,
including OpenSSL and zlib (`zlib1g-dev`), use the following build instead.
Build and run on the same system. A statically linked glibc can still need
matching runtime libraries for name resolution and dynamically loaded plugins.

```sh
cmake -S . -B static -DCMAKE_BUILD_TYPE=Release -DOCEANFS_STATIC=ON
cmake --build static --parallel
export PATH="$PWD/static:$PATH"
```

Use a dedicated **empty** MySQL-mode database on a running OceanSeek instance.
The account needs SELECT, INSERT, UPDATE, DELETE, CREATE and INDEX.
Use a local or otherwise trusted database endpoint. Set credentials in the
environment of the process, never as arguments.

```sh
export OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=2881
export OCEANFS_USER='my_user@my_tenant' OCEANFS_DATABASE=oceanfs_test
# Supply OCEANFS_PASSWORD through your environment if the account requires it.
```

Only `OCEANFS_DATABASE` is mandatory. The host and port default to those
above and the default user is `root`. Use a least-privileged account. Keep
these settings consistent between commands. If using Connector/C with
`OCEANFS_HOST=localhost` and a Unix socket, set `MYSQL_UNIX_PORT` to its
absolute path. Local connection reuse checks the socket setting too.

## Commands

All six operations are noninteractive. Success returns 0. Errors go to
stderr and return nonzero. Use 1–128 ASCII letters, digits, periods,
underscores or hyphens for workspace names, excluding `.` and `..`.

| Command | Result |
| --- | --- |
| `oceanfs import DIR NAME` | Read a stable directory, creating tables if needed. Publish only after the final batch succeeds. |
| `oceanfs mount NAME DIR` | Create the mount point if needed. Require an empty directory. Return once the background FUSE mount is live. |
| `oceanfs fork SOURCE NAME` | Create an immediately durable, independently writable snapshot of SOURCE. Both names remain usable. |
| `oceanfs list` | Print a JSON array sorted by name. Each object has `name`, `mounted` and `mountpoint` (null when unmounted). |
| `oceanfs unmount DIR` | Unmount an OceanFS directory, preserving its contents. Close files and leave the directory first. |
| `oceanfs drop NAME` | Refuse a mounted workspace. Remove its name and reclaim data when no descendant needs it. |

Try this in an empty scratch directory using a dedicated test database.

```sh
set -eu
mkdir input
printf 'base' >input/route
oceanfs import input main
mv input offline
oceanfs mount main work
oceanfs fork main trial
oceanfs list
printf 'parent' >work/route
oceanfs mount trial test
test "$(cat test/route)" = base
printf 'branch' >test/route
test "$(cat work/route)" = parent
oceanfs unmount test
oceanfs drop trial
oceanfs fork main trial
oceanfs mount trial test
test "$(cat test/route)" = parent
oceanfs unmount test
oceanfs unmount work
oceanfs drop trial
oceanfs drop main
```

## Storage and isolation

- `ofs_workspace` contains a random identity, optional public name, immutable
  parent and cutoff, current epoch, and next available inode number. A new
  import has no public name until it is complete. A reused name gets a fresh
  identity.
- `ofs_inode` stores attributes and symlink targets. `ofs_edge` maps binary
  names to inode numbers. An edge with inode zero hides an older entry.
  `ofs_block` stores file contents in 64 KiB blocks using binary prepared
  statements. Imports batch up to 128 blocks or 512 metadata entries, also
  limiting batch size based on the server's `max_allowed_packet`.
- Fork uses one autocommitted `INSERT ... SELECT ... FOR UPDATE`. It locks
  the same source row as a mutating FUSE request. Each child pins the current
  epoch `e` and starts writing at `e + 1` under its own workspace ID. Any
  number of siblings can pin the same epoch. The next parent write checks
  the indexed pair `(source_id, cutoff)` while holding the parent lock and
  advances the parent's head if pinned. Unnamed ancestors count until
  their last child is gone.
- Transactions use `READ COMMITTED`. Writers and drops acquire the parent
  lock before checking for committed children. A drop moves up the tree.
  Locking a sibling on the way back down could deadlock with a simultaneous
  drop of that sibling. A nonlocking read sees the sibling until its
  deletion commits. The last drop checks again under the parent lock.
- For each key, only versions inside the ancestor cutoffs are visible. A
  first four-byte overwrite in an inherited block can store just four bytes.
  Edits in the same epoch coalesce into one span, retaining intervening
  bytes. Reads apply spans in epoch order. A replacement (`patch_offset = -1`)
  clears the old tail. Truncation masks allocated blocks beyond EOF with
  empty replacements. Sparse holes read as zeroes. Open descriptors use
  immutable inode numbers.
- Mounts use direct I/O and commit before acknowledging writes. Finish and
  flush buffered application writes before invoking `fork`. Concurrent writes
  are ordered at the granularity of one kernel request. A multi-request write
  has no file-wide atomicity guarantee.

## Mount lifetime and cache

Each mount has its own daemon and a kernel-held workspace lease. With an
existing mount, `fork` can reuse a database connection. A subsequent `mount`
can inherit a read cache through Linux process copy-on-write. The child
closes inherited service descriptors and opens its own SQL connection on
demand. Killing the parent leaves the child able to read and write.

Ordinary reads populate up to 16,384 entries in each cache and up to 32 MiB
of file data per cache generation. At most 128 pending forks share one
generation. A parent mutation detaches from the pinned generation. Under
the child's lease, the launcher rechecks the workspace ID, name, parent,
cutoff and absence of child inode versions in SQL. If the child has already
been written through another mount or the name has been reused, it loads
the current view from OceanSeek. Eviction and cold starts work the same way.

Local handoff uses an abstract Unix socket. Both peers check the user,
group, executable and mount namespace. The server checks connection settings.
Password-protected sessions also require a fresh challenge verified using
OpenSSL HMAC-SHA256. Without libcrypto, those commands connect directly.
Set `OCEANFS_NO_WARM=1` to run commands independently. After credential
rotation, unmount and restart existing sessions. The CLI never automatically
replays a delivered request after a missing reply.

## Operational limits

Run as one user on one Linux host in a shared mount and network namespace.
Keep the same executable, environment and trusted user for a given database.
Each workspace supports one mount with one request loop and at most one
active SQL connection.
Keep all writers behind OceanFS. After a daemon or connection failure, close
handles, unmount and mount again. If the server lost a commit response,
inspect the saved state before retrying a mutation.

Import regular files, directories and symlinks from a quiescent project. The
importer preserves executability, grants the owner write access, copies hard
links as independent files and rejects devices, sockets and FIFOs. Symlinks
are stored verbatim. Inspect untrusted links before following them. This is a
single-user project filesystem. It does not implement ownership changes,
hard-link creation, extended attributes, reliable free-space accounting or
shared writable memory mappings. Atime is reported as mtime.

Read cost can grow with ancestry depth and historical versions. File data
unlinked from a still-live workspace, and historical versions needed by
snapshots, can remain until the last dependent workspace is dropped. Keep
enough space for the working set and transaction logs. An interrupted import
can leave invisible rows. Never manually purge unnamed rows, as dropped
ancestors also have no name. Use a fresh database for each evaluation.
Reclamation deletes up to 2,048 rows per statement in the same transaction.
A large drop can take time and needs transaction space for the whole tree.
If it fails and rolls back, the mountable workspace remains intact.

## Verification

Use Python 3.11+ and the same environment as above. All tests create random
workspace names and clean up their own data. Use a local temporary directory
outside any OceanFS mount. Substitute `static/oceanfs` for the static build.

```sh
python3 tests/verify.py build/oceanfs --files 1000
python3 tests/edge_cases.py build/oceanfs
python3 tests/daemon_recovery.py build/oceanfs
```

The first test validates every path, type, file size and digest after moving
the source. It exercises all ten scenarios in
[issue #15](https://github.com/oceanbase/oceanseek/issues/15). Each of three
distinct branches must return the expected 262,151-byte file and pass a full
manifest check before the median is printed. The second test covers mount
conflicts, failed import, sparse and overlapping I/O, unlink and rename with
open handles, cache invalidation and 12 generations of edits with dropped
ancestors. The Linux recovery test kills only mount daemons it adopts as
direct children. It checks the last acknowledged write to an open file in
each workspace after both daemons have been killed and the views remounted.

With PyMySQL installed, `python3 tests/branches.py build/oceanfs --race-rounds 20` creates
100 siblings, mounts all of them, modifies the same block in each, adds a
different note and removes a file. It checks every branch, verifies that
the original is unchanged, and compares row and payload counts before
forking, after forking, after edits and after dropping the branches. Each
of the 100 four-byte overwrites plus a decimal note adds just the changed
bytes. Twenty rounds also race six forks against writes and six drops
against another write, first with standalone forks and then with reuse.

For the 100-agent scenario use `python3 tests/branches.py build/oceanfs --burst`.
After validating the 2,000-file project, 100 clients start at the same barrier.
Each invokes the normal fork and mount commands and reads the entire
262,151-byte file. The test reports median, p95 and maximum time from
the common release through each correct read. Each client then changes
four bytes across a 64 KiB boundary, creates a note and deletes a file.
The test drops the original while all children are mounted, verifies
every edited manifest, remounts each child and checks reclamation in all
four tables. Use a host with room for 100 mounts and client processes.
These timings are separate from the three sequential trials below.

Add `--check-drop` to test a parent write and a sibling drop during an
uncommitted child deletion. The surviving fork must still read the original
bytes after rollback. A separate case exercises rollback and retry with
4,097 small files. It holds a root inode update on another connection, waits for the
blocked drop to fail, verifies the complete tree after remounting, then
retries and checks that all four tables have no rows for that workspace.
Use a test server with the default 10-second statement timeout for this case.
The PyMySQL tests use the TCP settings above.

For timings, select a **new empty database for each run**. The benchmark
creates a deterministic read-only input with exactly 2,000 regular files,
includes table creation in import time and moves the source away. After
validating the parent it times three independent CLI forks through mount
and the first verified read. Each branch must pass a full manifest check
and unmount before the next trial. The three columns are cumulative elapsed
milliseconds. A fourth untimed branch checks isolation after a delayed mount.

```sh
python3 tests/benchmark.py build/oceanfs --files 2000
```

The payload count in `branches.py` excludes metadata, indexes, compression
and logs. To cross-check table accounting on a separate, isolated evaluation
tenant, sample the following after import, after forks and after edits. Wait
for a minor freeze to finish and the figures to settle at each stage. Initial
zeroes and in-progress compaction are unsuitable for comparing storage.

```sql
SELECT TABLE_NAME, OCCUPY_SIZE, REQUIRED_SIZE
FROM oceanbase.DBA_OB_TABLE_SPACE_USAGE
WHERE DATABASE_NAME = DATABASE() ORDER BY TABLE_NAME;
```

Sum the tables and their index rows for each stage. Report the two successive
differences separately. This view does not measure total device or log usage.
