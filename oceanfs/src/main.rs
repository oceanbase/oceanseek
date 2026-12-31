//! OceanFS: a forkable file system backed by OceanSeek.

mod branch;
mod daemon;
mod db;
mod fs;
mod import;
mod mount;
mod tree;

use std::ffi::OsString;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::time::{Duration, Instant};

const USAGE: &str = "\
usage:
  oceanfs import <directory> <branch>     load a directory into a new branch
  oceanfs mount <branch> <mountpoint>     mount a branch read-write
  oceanfs fork <branch> <new-branch>      branch off the current contents
  oceanfs list [--json]                   name, status, mountpoint and parent
  oceanfs unmount <mountpoint|branch>     save and detach
  oceanfs drop <branch>                   delete an unmounted branch

environment:
  OCEANFS_HOST (127.0.0.1)  OCEANFS_PORT (2881)  OCEANFS_USER (root)
  OCEANFS_PASSWORD ()       OCEANFS_DATABASE (oceanfs)
  OCEANFS_STATE_DIR ($XDG_RUNTIME_DIR/oceanfs or /tmp/oceanfs-<uid>)
  OCEANFS_CACHE_MB (256)
";

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

struct Settings {
    host: String,
    port: u16,
    user: String,
    database: String,
    dir: PathBuf,
}

impl Settings {
    fn read() -> Result<Settings, String> {
        let dir = std::env::var_os("OCEANFS_STATE_DIR").map(PathBuf::from).unwrap_or_else(|| {
            match std::env::var_os("XDG_RUNTIME_DIR") {
                Some(d) => Path::new(&d).join("oceanfs"),
                None => format!("/tmp/oceanfs-{}", unsafe { libc::geteuid() }).into(),
            }
        });
        Ok(Settings {
            host: env("OCEANFS_HOST", "127.0.0.1"),
            port: env("OCEANFS_PORT", "2881").parse().map_err(|_| "OCEANFS_PORT is not a port number")?,
            user: env("OCEANFS_USER", "root"),
            database: env("OCEANFS_DATABASE", "oceanfs"),
            dir,
        })
    }

    /// One daemon per database: its files are named after a hash of the connection.
    fn file(&self, ext: &str) -> PathBuf {
        let id = format!("{}\0{}\0{}\0{}", self.host, self.port, self.user, self.database);
        let h = id.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
        self.dir.join(format!("{h:016x}.{ext}"))
    }
}

fn serve(s: &Settings) -> Result<(), String> {
    // The lock, not the socket file, decides who is the daemon.
    let lock = std::fs::File::create(s.file("lock")).map_err(|e| e.to_string())?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Ok(());
    }
    let sock = s.file("sock");
    let _ = std::fs::remove_file(&sock);
    let listener = UnixListener::bind(&sock).map_err(|e| format!("{}: {e}", sock.display()))?;
    // Every mount needs five zeroed 16 MB buffers and uses little of them. Fresh pages from
    // the kernel are free until touched, but by default glibc stops asking for them after
    // the first unmount and clears used memory instead, which takes 10 to 20 ms.
    #[cfg(target_env = "gnu")]
    unsafe {
        libc::mallopt(libc::M_MMAP_THRESHOLD, 8 << 20);
        libc::mallopt(libc::M_TRIM_THRESHOLD, 32 << 20);
    }
    let db = db::Db::new(&s.host, s.port, &s.user, &env("OCEANFS_PASSWORD", ""), &s.database);
    let mb: usize = env("OCEANFS_CACHE_MB", "256").parse().map_err(|_| "OCEANFS_CACHE_MB is not a number")?;
    daemon::run(listener, db, mb << 20);
    drop(lock);
    Ok(())
}

/// Send a request to a daemon that will serve it. One that is just starting or ending may
/// hold the socket without serving it, so a daemon confirms a request before running it.
/// Without this byte the request never ran, and trying again cannot run it twice.
fn accepted(sock: &Path, req: &[u8]) -> std::io::Result<UnixStream> {
    let mut c = UnixStream::connect(sock)?;
    daemon::write_frame(&mut c, req)?;
    c.read_exact(&mut [0])?;
    Ok(c)
}

fn spawn(s: &Settings) -> Result<Child, String> {
    // The socket gives access to the database, so only the owner may reach it.
    let _ = std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&s.dir);
    let meta = std::fs::metadata(&s.dir).map_err(|e| format!("{}: {e}", s.dir.display()))?;
    if std::os::unix::fs::MetadataExt::uid(&meta) != unsafe { libc::geteuid() } {
        return Err(format!("{} belongs to another user", s.dir.display()));
    }
    let log_path = s.file("log");
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&log_path)
        .map_err(|e| format!("{}: {e}", log_path.display()))?;
    let mut cmd = Command::new(std::env::current_exe().map_err(|e| e.to_string())?);
    cmd.arg("serve").current_dir("/").stdin(Stdio::null()).stdout(Stdio::null()).stderr(log);
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid(); // outlive the terminal and the caller's process group
            Ok(())
        });
    }
    cmd.spawn().map_err(|e| format!("cannot start the OceanFS daemon: {e}"))
}

/// Hand a request to the daemon, starting it if needed.
fn send(s: &Settings, req: &[u8]) -> Result<UnixStream, String> {
    let sock = s.file("sock");
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut child: Option<Child> = None;
    loop {
        let e = match accepted(&sock, req) {
            Ok(c) => return Ok(c),
            Err(e) => e,
        };
        let failed = |why: String| format!("the OceanFS daemon did not start ({why}); see {}", s.file("log").display());
        if Instant::now() > deadline {
            return Err(failed(e.to_string()));
        }
        let mut pause = Duration::from_micros(500);
        match child.as_mut().map(Child::try_wait) {
            Some(Ok(None)) => {}
            Some(Ok(Some(status))) if !status.success() => return Err(failed(status.to_string())),
            // It found another daemon in charge, which is starting or about to end.
            Some(_) => {
                pause = Duration::from_millis(5);
                child = Some(spawn(s)?);
            }
            None => child = Some(spawn(s)?),
        }
        std::thread::sleep(pause);
    }
}

/// Make a path absolute without touching its last component, which may be a dead mount.
fn absolute(p: &OsString) -> Result<OsString, String> {
    let p = std::path::absolute(p).map_err(|e| e.to_string())?;
    let real = match (p.parent().and_then(|d| d.canonicalize().ok()), p.file_name()) {
        (Some(d), Some(f)) => d.join(f),
        _ => p,
    };
    Ok(real.into_os_string())
}

fn run() -> Result<(), String> {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let words: Vec<&str> = args.iter().map(|a| a.to_str().unwrap_or("?")).collect();
    let req: Vec<OsString> = match words.as_slice() {
        ["serve"] => return serve(&Settings::read()?),
        ["import", _, _] => vec!["import".into(), absolute(&args[1])?, args[2].clone()],
        ["mount", _, _] => vec!["mount".into(), args[1].clone(), absolute(&args[2])?],
        ["fork", _, _] | ["drop", _] => args.clone(),
        ["unmount", _] => vec!["unmount".into(), args[1].clone(), absolute(&args[1])?],
        ["list"] => vec!["list".into(), "text".into()],
        ["list", "--json"] => vec!["list".into(), "json".into()],
        ["help" | "--help" | "-h"] => {
            print!("{USAGE}");
            return Ok(());
        }
        _ => return Err(format!("invalid arguments\n{USAGE}")),
    };
    let name = match words[0] {
        "fork" | "import" => Some(&args[2]),
        _ => None,
    };
    if name.is_some_and(|n| n.is_empty() || n.len() > 200 || n.as_bytes().iter().any(|b| *b < b' ' || *b == b'/')) {
        return Err("a branch name is 1 to 200 bytes without '/' or control characters".into());
    }
    let settings = Settings::read()?;
    let req: Vec<&[u8]> = req.iter().map(|a| a.as_bytes()).collect();
    let mut s = send(&settings, &req.join(&0))?;
    let reply = daemon::read_frame(&mut s)
        .map_err(|e| format!("lost the OceanFS daemon ({e}); see {}", settings.file("log").display()))?;
    match reply.split_first() {
        Some((0, text)) => std::io::stdout().write_all(text).map_err(|e| e.to_string()),
        Some((_, text)) => Err(String::from_utf8_lossy(text).into_owned()),
        None => Err("empty reply from the OceanFS daemon".into()),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("oceanfs: {e}");
            ExitCode::FAILURE
        }
    }
}
