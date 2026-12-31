// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! OceanFS stores every workspace of a database in one ordered log.
//!
//! * [`tree`] holds file system state in persistent maps, so copying a workspace is O(1).
//! * [`record`] is the binary format of log records.
//! * [`store`] persists records and content packs in OceanSeek.
//! * [`engine`] commits changes, forks, drops, checkpoints and garbage collection.
//! * [`volume`] implements file operations on one workspace.
//! * [`fuse`] translates the FUSE kernel protocol into volume operations.
//! * [`import`] loads a directory tree in parallel.
//! * [`daemon`] and [`client`] connect the command line to the engine.

pub mod cache;
pub mod client;
pub mod daemon;
pub mod engine;
pub mod fuse;
pub mod import;
pub mod mount;
pub mod record;
pub mod store;
pub mod tree;
pub mod volume;
