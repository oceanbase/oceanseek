# OceanFS

A forkable FUSE file system backed by **OceanSeek** (single-DB O(1) logical CoW + 16 KiB content-addressed chunk CoW + adaptive LZ4 + persistent `oceanfsd` daemon), built for [oceanbase/oceanseek#15](https://github.com/oceanbase/oceanseek/issues/15).

## Core Parameters (Current)

| Parameter | Value | Notes |
| :--- | :--- | :--- |
| DB schema | 5 tables | `branches`, `dentries`, `inodes`, `blob_chunks`, `branch_chunks` |
| Inline threshold | `64 KiB` | Small files & symlinks live in `inodes.inline_data` |
| CoW chunk size | `16 KiB` | Content-addressed by XXH3-128 (`blob_chunks`) with adaptive LZ4 (`>512 B`) |
| Import pipeline | `4×4×4` workers | 128-chunk (~2 MiB) CAS batches; single-commit metadata coalescing for small imports |
| Read cache | Shared + Local | Shared: 262k dentries / 262k inodes / 64 MiB inline / 128 MiB chunk LRU |
| FUSE TTL | `60 s` | Single-writer mount per branch; kernel self-invalidates local mutations |
| Packaging | Single binary | `oceanfs` CLI + internal `_daemon` (`oceanfsd` Unix-socket RPC) |

## Source Map

| File | Responsibility |
| :--- | :--- |
| [src/main.rs](src/main.rs) | CLI parsing (`clap`) and Unix-socket RPC dispatch |
| [src/config.rs](src/config.rs) | Env-var config and `mysql::Pool` builder |
| [src/daemon.rs](src/daemon.rs) | Persistent daemon lifecycle, RPC handlers (`fork`/`mount`/`unmount`/`list`/`drop`/`import`), mount table |
| [src/db.rs](src/db.rs) | Schema bootstrap, lineage queries, XXH3-128 hashing, adaptive LZ4, CAS insert templates |
| [src/import.rs](src/import.rs) | Multi-stage pipelined directory importer and manifest encode/decode |
| [src/fs/mod.rs](src/fs/mod.rs) | Shared constants, imports, and module re-exports |
| [src/fs/cache.rs](src/fs/cache.rs) | `ChunkLruCache`, `SharedReadCache`, `LocalReadCache`, background prewarm, `max_child_snap` cache |
| [src/fs/runtime.rs](src/fs/runtime.rs) | `DirtyFile` write buffers, `PendingMeta` batching, `BranchRuntime` state |
| [src/fs/persist.rs](src/fs/persist.rs) | `persist_dirty_file`, `truncate_dirty_file`, single-tx exclusive-chunk & unpinned-inode GC |
| [src/fs/core.rs](src/fs/core.rs) | `OceanFs` DB/lineage/lookup/cold-preload helpers |
| [src/fs/fuse_ops.rs](src/fs/fuse_ops.rs) | `fuser::Filesystem` callback implementations |

## Commands

| Operation | Command |
| :--- | :--- |
| `import` | `oceanfs import <source_dir> <branch>` |
| `mount` | `oceanfs mount <branch> <mountpoint>` |
| `fork` | `oceanfs fork <source_branch> <target_branch>` |
| `list` | `oceanfs list` |
| `unmount` | `oceanfs unmount <mountpoint_or_branch>` |
| `drop` | `oceanfs drop <branch>` |

## Configuration (Environment Variables)

- `OCEANFS_HOST` (default: `127.0.0.1`)
- `OCEANFS_PORT` (default: `32881`)
- `OCEANFS_USER` (default: `root`, e.g. `root@oceanfs`)
- `OCEANFS_PASSWORD` (default: empty)
- `OCEANFS_DB` (default: `oceanfs_db`)
- `OCEANFS_RUNTIME_DIR` (default: `/tmp/oceanfs`)

## Verified Baseline Snapshot

Recorded by `tests/rsi_gate.py` on Linux `aarch64` + OceanSeek (`host.orb.internal:32881`, quick scale):

- **Hard gate**: `eval_suite` PASS (100/100), `agent_suite` PASS, `stress_suite` PASS, `space_suite` PASS.
- **Storage efficiency**: `fork` delta `76 B`, `4 KiB` partial edit in `4 MiB` file `+20.5 KiB` (`5.0×` amp), `overwrite_churn` `1.0×` retained (`48 B` orphan), `drop` residual `0 B`.
- **Throughput & latency**: `rand_write_4k_fsync` `86.45 IOPS` (baseline `cf527fd`), `seq_read_128k` `521 MiB/s`, `rand_read_4k` `1,728 MiB/s`, daemon RSS `~31 MiB`.
