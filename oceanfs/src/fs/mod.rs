//! OceanFS FUSE filesystem module, split into focused submodules:
//! - `cache`: shared/local read caches, chunk LRU, background prewarm
//! - `runtime`: in-memory dirty write buffers, pending metadata batching, branch runtime state
//! - `persist`: chunk fetch, truncate, exclusive-chunk & unpinned-inode GC, durable flush
//! - `core`: `OceanFs` core lookup, preload, and mutation helpers
//! - `fuse_ops`: `fuser::Filesystem` callback implementations

use crate::import::CHUNK_SIZE;
use std::time::Duration;

// Single-writer mount per branch: kernel VFS self-invalidates on local mutations,
// so 60s positive TTL eliminates redundant getattr/lookup crossings with zero staleness.
pub(super) const TTL: Duration = Duration::from_secs(60);

pub(super) const PREFETCH_CHUNKS: usize = (2 * 1024 * 1024) / CHUNK_SIZE; // Prefetch up to 2 MiB on chunk cache miss

pub(super) const SHARED_MAX_DENTRIES: usize = 262_144;
pub(super) const SHARED_MAX_INODES: usize = 262_144;
pub(super) const SHARED_MAX_INLINE_BYTES: usize = 64 * 1024 * 1024;
pub(super) const SHARED_MAX_CHUNK_BYTES: usize = 128 * 1024 * 1024;
pub(super) const SHARED_MAX_EXCLUSIVE_CHUNKS: usize = 65_536;

pub(super) const LOCAL_MAX_DENTRIES: usize = 65_536;
pub(super) const LOCAL_MAX_INODES: usize = 65_536;
pub(super) const LOCAL_MAX_INLINE_BYTES: usize = 16 * 1024 * 1024;
pub(super) const LOCAL_MAX_DIRS: usize = 16_384;
pub(super) const LOCAL_MAX_DIR_ENTRIES: usize = 262_144;

pub(super) const READDIRPLUS_BATCH_WINDOW: usize = 256;


mod cache;
mod core;
mod fuse_ops;
mod persist;
mod runtime;

pub use cache::{prewarm_active_branches_bg, CachedInode, InodeMeta, LocalReadCache, SharedReadCache};
pub use core::OceanFs;
pub use runtime::{BranchRuntime, PendingMeta};

// Internal helpers are imported directly by sibling submodules via `super::cache`, `super::persist`, `super::runtime`.
