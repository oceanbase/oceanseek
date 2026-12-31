// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use oceanfs::store::Config;
use oceanfs::{client, daemon, mount};

const USAGE: &str = "\
OceanFS: forkable workspaces stored in OceanSeek

  oceanfs import <directory> <workspace>
  oceanfs mount <workspace> <mountpoint>
  oceanfs fork <workspace> <new-workspace>
  oceanfs list [--json]
  oceanfs unmount <mountpoint | workspace>
  oceanfs drop <workspace>
  oceanfs usage      print rows and bytes stored for the log and for content
  oceanfs collect    compact the log and delete unused content now
  oceanfs stop       unmount everything and end the background process

Connection: OCEANFS_HOST, OCEANFS_PORT, OCEANFS_USER, OCEANFS_PASSWORD, OCEANFS_DATABASE
";

/// Resolve everything except the last component, which may be a mount that does not answer.
fn resolve(path: &Path) -> std::io::Result<PathBuf> {
    if let Ok(path) = path.canonicalize() {
        return Ok(path);
    }
    let path = std::path::absolute(path)?;
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => Ok(parent.canonicalize()?.join(name)),
        _ => Ok(path),
    }
}

fn run(args: &[OsString]) -> Result<String, String> {
    let words: Vec<&str> = args.iter().map(|a| a.to_str().unwrap_or("")).collect();
    let config = Config::from_env()?;
    let call = |request: &[&[u8]]| client::call(&config, request);
    let failed = |path: &OsString, e: std::io::Error| format!("{}: {e}", path.to_string_lossy());
    match words.as_slice() {
        ["import", _, name] => {
            let source = Path::new(&args[1]).canonicalize().map_err(|e| failed(&args[1], e))?;
            call(&[b"import", source.as_os_str().as_bytes(), name.as_bytes()])
        }
        ["mount", name, _] => {
            let path = Path::new(&args[2]);
            if !path.is_dir() && !mount::is_stale(path) {
                std::fs::create_dir_all(path).map_err(|e| failed(&args[2], e))?;
            }
            let path = resolve(path).map_err(|e| failed(&args[2], e))?;
            call(&[b"mount", name.as_bytes(), path.as_os_str().as_bytes()])
        }
        ["fork", source, name] => call(&[b"fork", source.as_bytes(), name.as_bytes()]),
        ["list"] => call(&[b"list", b"text"]),
        ["list", "--json"] => call(&[b"list", b"json"]),
        ["unmount" | "umount", _] => {
            let path = resolve(Path::new(&args[1])).unwrap_or_else(|_| PathBuf::from(&args[1]));
            call(&[b"unmount", path.as_os_str().as_bytes(), args[1].as_bytes()])
        }
        ["drop", name] => call(&[b"drop", name.as_bytes()]),
        ["usage"] => call(&[b"usage"]),
        ["collect"] => call(&[b"collect"]),
        ["stop"] => call(&[b"stop"]),
        ["daemon"] => daemon::run(config).map(|_| String::new()),
        ["help" | "--help" | "-h"] => Ok(USAGE.into()),
        _ => Err(format!("invalid arguments\n\n{USAGE}")),
    }
}

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    match run(&args) {
        Ok(text) => {
            let _ = std::io::stdout().write_all(text.as_bytes());
            ExitCode::SUCCESS
        }
        Err(text) => {
            eprintln!("oceanfs: {}", text.trim_end());
            ExitCode::FAILURE
        }
    }
}
