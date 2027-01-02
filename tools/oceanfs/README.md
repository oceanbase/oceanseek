# OceanFS

OceanFS mounts an OceanSeek-backed directory on Linux. Create a fork while
the original remains mounted, then edit either version independently. A fork
writes one catalog row and updates one counter, regardless of the number of
files. No source directory, local mirror or snapshot service is needed after
import.

## Build

Build this standalone tool from `tools/oceanfs` with CMake 3.16+, a C++17
compiler, pkg-config, FUSE 3.10+ and MariaDB Connector/C. On Debian or Ubuntu
the development packages are `libfuse3-dev` and `libmariadb-dev`. Install
`fuse3` for `fusermount3` and verify access to `/dev/fuse`.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
export PATH="$PWD/build:$PATH"
```

Use a dedicated **empty** MySQL-mode database on a running OceanSeek instance.
The account needs SELECT, INSERT, UPDATE, DELETE and CREATE with indexes.
Use a local or otherwise trusted database endpoint. Set credentials in the
environment of the process, never as arguments.

```sh
export OCEANFS_HOST=127.0.0.1 OCEANFS_PORT=2881
export OCEANFS_USER='my_user@my_tenant' OCEANFS_DATABASE=oceanfs_test
# Supply OCEANFS_PASSWORD through your environment if the account requires it.
```

Only `OCEANFS_DATABASE` is mandatory. The host and port default to those
above and the default user is `root`. Use a least-privileged account. Keep
these settings consistent between commands.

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
  statements. An empty block masks an inherited block after truncation.
- Each mutating FUSE request and each fork locks the source workspace row
  in an OceanSeek transaction. A fork freezes epoch `e` for the child and
  starts both writable heads at `e + 1`. The two heads have different workspace
  IDs. Further forks repeat this rule. The latest visible epoch for a key is
  unambiguous along the ancestry chain, including after a parent is dropped.
- A mount reads only its ancestry and the root metadata initially. Subsequent
  reads select the newest row from the current workspace and the ancestors
  within their frozen cutoffs. Repeated writes to the same block in an epoch
  replace that row. Sparse holes read as zeroes. Truncating enumerates allocated
  blocks, never the entire hole. Open descriptors use immutable inode numbers.
- Mounts use direct I/O and commit before acknowledging writes. Finish and
  flush buffered application writes before invoking `fork`. Concurrent writes
  are ordered at the granularity of one kernel request. A multi-request write
  has no file-wide atomicity guarantee.

## Operational limits

Run as one user on one Linux host in a shared mount and network namespace.
The kernel mount table and an abstract Unix socket lease enforce one mount
per workspace there. Each mount has one request loop and one SQL connection.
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

## Verification

Use Python 3.11+ and the same environment as above. All tests create random
workspace names and clean up their own data. Run the timed test first on a
fresh database to include table creation. Use a local temporary directory
outside any OceanFS mount.

```sh
python3 tests/verify.py build/oceanfs --files 1000
python3 tests/edge_cases.py build/oceanfs
```

The first test validates every path, type, file size and digest after moving
the source. It exercises all ten scenarios in
[issue #15](https://github.com/oceanbase/oceanseek/issues/15). Each of three
distinct branches must return the expected 262,151-byte file and pass a full
manifest check before the median is printed. The second test covers mount
conflicts, failed import, sparse and overlapping I/O, unlink and rename with
open handles, concurrent writes and nested forks with dropped ancestors.

With PyMySQL installed, `python3 tests/branches.py build/oceanfs` creates
100 siblings, mounts all of them, modifies the same block in each, adds a
different note and removes a file. It checks every branch, verifies that
the original is unchanged, and compares row and payload counts before
forking, after forking, after edits and after dropping the branches.
Logical payload excludes database metadata, indexes, compression and logs.
