# OceanFS on OceanSeek

Fork a mounted project at a committed point in time. Each branch has its own writable Linux FUSE mount. No input path is needed once import succeeds.

## Quick start

Use one Linux host and one OS user, Python 3.10+, libfuse 2 (including `fusermount`), and access to `/dev/fuse`. Provide an empty, dedicated OceanSeek MySQL-compatible database. The account needs CREATE TABLE, SELECT, INSERT, UPDATE and DELETE in this database. Use a trusted local network and a protected shell environment. This prototype does not configure TLS for the database connection.

```sh
cd tools/oceanfs
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
export OCEANSEEK_HOST=127.0.0.1 OCEANSEEK_PORT=2881
export OCEANSEEK_USER=workspace_user OCEANSEEK_DATABASE=workspace_demo
# 通过本机的机密配置注入 OCEANSEEK_PASSWORD。
test -n "$OCEANSEEK_PASSWORD"
mkdir input
printf 'route A\n' >input/plan
python oceanfs.py import input main
mv input moved
python oceanfs.py mount main work
python oceanfs.py fork main trial
python oceanfs.py list
printf 'route B\n' >work/plan
python oceanfs.py mount trial experiment
cat experiment/plan
printf 'route C\n' >experiment/plan
cat work/plan
python oceanfs.py unmount experiment
python oceanfs.py drop trial
python oceanfs.py unmount work
python oceanfs.py drop main
```

The two reads return `route A` and `route B`. The first read is deliberately delayed until after the change to main.

| Command after `python oceanfs.py` | Behavior |
| --- | --- |
| `import DIR NAME` | Create the two tables on first import. Publish a new root after copying the complete tree. |
| `mount NAME DIR` | Create or use an empty directory. Wait for the kernel mount before returning. |
| `fork SOURCE NAME` | Insert a new branch with the source's committed root in one SQL statement. |
| `list` | Print a JSON array of names with absolute mountpoints, or null for unmounted branches. |
| `unmount DIR` | Use fusermount and wait for the serving process to release the branch. |
| `drop NAME` | Delete one unmounted branch reference. Its name may immediately be reused. |
| `stats` | Count branch references, immutable objects and their payload bytes. |

All commands are noninteractive. Branch names start with an ASCII letter or digit and may include dots, dashes or underscores, up to 96 characters. Use identical connection settings, local temporary directory and mount namespace for every invocation. Each active mount keeps a Python process and a database session.

## Snapshot semantics

`ofs_branches` maps a branch name to one root digest. `ofs_objects` maps SHA-256 digests to immutable payloads. A directory stores a map from names to child digests. A regular file stores metadata and an ordered list of 256 KiB block references. Empty spans can be represented by null references. A symlink stores its target verbatim. The importer never follows symlinks. Only import trusted trees because following a symlink on the mounted filesystem can lead outside it.

A write locks the branch row, creates the affected blocks, copies metadata on the path to the root and updates that root in one transaction. A failed transaction leaves the previous root reachable. Cross-directory rename publishes both directory changes together. Fork uses `INSERT ... SELECT` and reads no directory or file objects. A concurrent write can be visible only after it commits. Complete application writes before forking if the snapshot must include them. Separate FUSE operations have separate commit points.

For one local user, advisory locks prevent a second writable mount of a branch, concurrent mounts at the same path and dropping a mounted branch. The kernel mount table supplies the live entries for `list`. Imported copies grant the owner read/write permissions and directory traversal, preserving executable bits. Mounts use the current user's uid and gid.

## Reproduce the checks

Run each command with the virtual environment active and the database idle. Use a fresh empty database to compare sizes or timings. The tests use generated names, unmount their workspaces and drop their branch references.

```sh
python tests/acceptance.py
python tests/fanout.py
OCEANFS_EXTRA_FILES=1024 python tests/acceptance.py
```

The first test compares a 13-entry manifest including binary content, Unicode paths, an empty directory and a symlink. It moves the input away, checks kernel mounts, remounts at a second path, writes across a block boundary, truncates and extends a sparse file, and tests isolation on both sides of a fork. It drops and recreates a branch. All three timed forks must pass the manifest check. The second test measures 100 sequential snapshot operations on one open database connection. It also checks rollback after flushing objects and edits one branch while checking the other 99 roots.

The optional third run adds 1,024 deterministic 4 KiB files across 16 directories. Set `OCEANFS_EXTRA_FILES` to an integer from 0 to 4096. Each additional file has a different payload. The test still checks every path and byte outside the timed interval. Compare the object and payload deltas within each run, since dropped branches leave unreachable objects.

### Observed on Linux x86_64 with OceanSeek 4.6.3.0

Python 3.12.13, PyMySQL 1.1.2, fusepy 3.0.1. All ten functional checks passed on a fresh database. These measurements use the generated fixture. They do not predict the organizer's results.

| Operation | Observed time |
| --- | ---: |
| Import including CLI startup and table creation | 415.79 ms |
| Fork, mount and first verified read, three trials | 434.12 / 582.74 / 538.48 ms |
| Median of those trials | 538.48 ms |
| 100 additional forks without CLI startup or mounts | 147.73 ms total |

| Measurement point | Branches | Objects | Payload bytes |
| --- | ---: | ---: | ---: |
| Before fork | 1 | 111 | 954,773 |
| After fork | 2 | 111 | 954,773 |
| After adding, changing and deleting files | 2 | 122 | 959,755 |

The fork added one branch row. File and directory payloads grew by 0 bytes on fork and 4,982 bytes after edits. The metric sums `OCTET_LENGTH(payload)`. It excludes database pages, branch rows, indexes, logs and replication overhead.

## Limits

This is a single-host prototype. Use a stable input tree and a reliable database connection. After a connection failure, unmount and remount to recover the committed root. It supports regular files, directories and symbolic links. Hard links are imported as separate file entries. Devices, special files, ACLs, extended attributes, multi-host locking and transparent reconnect are outside its scope.

A changed directory rewrites its entry map, so very large flat directories increase write cost. Drop removes the branch reference only. Replaced objects and interrupted imports can leave unreachable objects. The tests deliberately include them in payload counts. Use a disposable database until a separate garbage collector is available.
