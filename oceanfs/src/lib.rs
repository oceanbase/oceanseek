//! OceanFS storage primitives. A mounted session resolves its workspace once.
pub mod catalog;
#[cfg(target_os = "linux")]
pub mod fuse;
mod import;
mod layer;
pub mod namespace;
pub mod object;
pub mod volume;
mod workspace;

pub use workspace::Import;

#[cfg(target_os = "linux")]
mod fs;
#[cfg(target_os = "linux")]
mod session;
#[cfg(target_os = "linux")]
pub use session::{Baseline, Capacity, VolumeSession, WorkspaceRuntime};

#[cfg(target_os = "linux")]
pub mod lifecycle;
#[cfg(target_os = "linux")]
pub mod mountinfo;
