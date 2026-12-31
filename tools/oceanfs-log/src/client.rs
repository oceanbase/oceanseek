// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! The connection between the command line and the daemon.
//!
//! A request is a length followed by arguments separated by NUL. A reply is a length followed
//! by a status byte and text.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{self, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::store::Config;

pub enum Reply {
    Done(String),
    Failed(String),
    /// The daemon is about to exit and did not carry out the request.
    Again,
}

pub fn encode(reply: &Reply) -> Vec<u8> {
    let (code, text) = match reply {
        Reply::Done(text) => (0, text.as_str()),
        Reply::Failed(text) => (1, text.as_str()),
        Reply::Again => (2, ""),
    };
    let mut out = (text.len() as u32 + 1).to_le_bytes().to_vec();
    out.push(code);
    out.extend_from_slice(text.as_bytes());
    out
}

fn reply_length(reply: &[u8]) -> usize {
    4 + u32::from_le_bytes(reply[..4].try_into().expect("four bytes")) as usize
}

/// One daemon serves each combination of user and database settings.
fn endpoint(config: &Config) -> String {
    let mut hasher = DefaultHasher::new();
    config.hash(&mut hasher);
    format!("oceanfs-{}-{:016x}", unsafe { libc::geteuid() }, hasher.finish())
}

/// Linux has socket names outside the file system. They vanish with their process and do not
/// depend on any directory that could be cleaned.
#[cfg(target_os = "linux")]
mod socket {
    use super::*;
    use std::os::fd::AsRawFd;
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::SocketAddr;

    pub fn listen(config: &Config) -> io::Result<UnixListener> {
        UnixListener::bind_addr(&SocketAddr::from_abstract_name(endpoint(config))?)
    }

    pub fn connect(config: &Config) -> io::Result<UnixStream> {
        UnixStream::connect_addr(&SocketAddr::from_abstract_name(endpoint(config))?)
    }

    /// Abstract names have no permissions, so both sides check who the other one is.
    pub fn is_trusted(stream: &UnixStream) -> bool {
        let mut peer = libc::ucred { pid: 0, uid: u32::MAX, gid: u32::MAX };
        let mut len = std::mem::size_of_val(&peer) as libc::socklen_t;
        let result = unsafe {
            libc::getsockopt(stream.as_raw_fd(), libc::SOL_SOCKET, libc::SO_PEERCRED, (&raw mut peer).cast(), &mut len)
        };
        result == 0 && peer.uid == unsafe { libc::geteuid() }
    }
}

#[cfg(not(target_os = "linux"))]
mod socket {
    use super::*;

    fn path(config: &Config) -> std::path::PathBuf {
        std::env::temp_dir().join(endpoint(config))
    }

    pub fn listen(config: &Config) -> io::Result<UnixListener> {
        if connect(config).is_ok() {
            return Err(io::ErrorKind::AddrInUse.into());
        }
        let _ = std::fs::remove_file(path(config));
        UnixListener::bind(path(config))
    }

    pub fn connect(config: &Config) -> io::Result<UnixStream> {
        UnixStream::connect(path(config))
    }

    pub fn is_trusted(_: &UnixStream) -> bool {
        true
    }
}

pub use socket::{is_trusted, listen};

/// Whether a daemon accepts requests for this database.
pub fn is_served(config: &Config) -> bool {
    socket::connect(config).is_ok()
}

fn log_file() -> Stdio {
    let path = std::env::var_os("OCEANFS_LOG").map(std::path::PathBuf::from).or_else(|| {
        let state = std::env::var_os("XDG_STATE_HOME").map(std::path::PathBuf::from);
        let state =
            state.or_else(|| std::env::var_os("HOME").map(|h| std::path::Path::new(&h).join(".local/state")))?;
        std::fs::create_dir_all(state.join("oceanfs")).ok()?;
        Some(state.join("oceanfs/daemon.log"))
    });
    path.and_then(|p| std::fs::OpenOptions::new().create(true).append(true).open(p).ok())
        .map_or_else(Stdio::null, Stdio::from)
}

fn start_daemon() -> Result<(), String> {
    let program = std::env::current_exe().map_err(|e| e.to_string())?;
    let mut command = Command::new(program);
    command.arg("daemon").current_dir("/").stdin(Stdio::null()).stdout(Stdio::null()).stderr(log_file());
    unsafe {
        command.pre_exec(|| {
            // Survive the terminal and the process group of the caller.
            libc::setsid();
            Ok(())
        });
    }
    command.spawn().map(drop).map_err(|e| format!("cannot start the daemon: {e}"))
}

/// Send a request, starting the daemon if necessary.
pub fn call(config: &Config, args: &[&[u8]]) -> Result<String, String> {
    if args.iter().any(|a| a.contains(&0)) {
        return Err("arguments cannot contain NUL".into());
    }
    let body = args.join(&0u8);
    let mut request = (body.len() as u32).to_le_bytes().to_vec();
    request.extend_from_slice(&body);
    let start = Instant::now();
    let mut started: Option<Instant> = None;
    while start.elapsed() < Duration::from_secs(60) {
        let Ok(mut stream) = socket::connect(config) else {
            if args[0] == b"stop" {
                return Ok(String::new());
            }
            // A daemon that is just exiting makes the new one give up, so try again after a while.
            if started.is_none_or(|t| t.elapsed() > Duration::from_millis(500)) {
                start_daemon()?;
                started = Some(Instant::now());
            }
            std::thread::sleep(Duration::from_micros(500));
            continue;
        };
        if !is_trusted(&stream) {
            return Err("the daemon socket belongs to another user".into());
        }
        let mut reply = Vec::new();
        stream.write_all(&request).map_err(|e| format!("cannot reach the daemon: {e}"))?;
        // Nearly every reply arrives as a whole.
        let mut part = [0u8; 4096];
        while reply.len() < 5 || reply.len() < reply_length(&reply) {
            match stream.read(&mut part) {
                Ok(0) => return Err("the daemon ended unexpectedly".into()),
                Ok(n) => reply.extend_from_slice(&part[..n]),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(format!("the daemon ended unexpectedly: {e}")),
            }
        }
        let text = String::from_utf8_lossy(&reply[5..]).into_owned();
        match reply[4] {
            0 => return Ok(text),
            1 => return Err(text),
            _ => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    Err("the daemon does not respond".into())
}
