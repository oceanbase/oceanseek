//! Daemon spawning and mount registry management for OceanFS.
//!
//! The mount registry lives in `$state_dir/mounts.json` and is protected by an
//! advisory `flock` on `$state_dir/mounts.lock`. Each mount runs in a detached
//! `oceanfs _serve` daemon whose readiness is reported over an OS pipe, so
//! `mount` returns as soon as the FUSE session is live (typically 10-30 ms)
//! without any polling sleep.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::config::OceanConfig;
use crate::error::{OceanError, Result};

pub mod cli;

/// Registry entry for a running FUSE mount daemon.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MountRecord {
    pub branch: String,
    pub db_name: String,
    pub mountpoint: String,
    pub pid: u32,
    pub mounted_at_ms: i64,
}

struct FileLock {
    file: File,
}

impl FileLock {
    fn acquire(state_dir: &Path) -> Result<Self> {
        fs::create_dir_all(state_dir)?;
        let lock_path = state_dir.join("mounts.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        let fd = file.as_raw_fd();
        loop {
            let rc = unsafe { libc::flock(fd, libc::LOCK_EX) };
            if rc == 0 {
                break;
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(OceanError::Io(err));
        }
        Ok(Self { file })
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn mounts_path(state_dir: &Path) -> PathBuf {
    state_dir.join("mounts.json")
}

fn read_mounts(state_dir: &Path) -> Result<Vec<MountRecord>> {
    let path = mounts_path(state_dir);
    match fs::read(&path) {
        Ok(data) => {
            if data.iter().all(|b| b.is_ascii_whitespace()) {
                return Ok(Vec::new());
            }
            serde_json::from_slice(&data).map_err(|err| {
                OceanError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("failed to parse {}: {}", path.display(), err),
                ))
            })
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(OceanError::Io(err)),
    }
}

fn write_mounts(state_dir: &Path, mounts: &[MountRecord]) -> Result<()> {
    fs::create_dir_all(state_dir)?;
    let data = serde_json::to_vec_pretty(mounts).map_err(|err| {
        OceanError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("failed to serialize mount registry: {}", err),
        ))
    })?;
    let tmp_path = state_dir.join(format!("mounts.json.tmp.{}", std::process::id()));
    {
        let mut file = File::create(&tmp_path)?;
        file.write_all(&data)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, mounts_path(state_dir))?;
    Ok(())
}

fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let proc_dir = PathBuf::from(format!("/proc/{}", pid));
    if !proc_dir.exists() {
        return false;
    }
    if let Ok(stat) = fs::read_to_string(proc_dir.join("stat")) {
        if let Some(rparen) = stat.rfind(')') {
            if let Some(state) = stat[rparen + 1..].chars().find(|c| !c.is_whitespace()) {
                if state == 'Z' || state == 'X' {
                    return false;
                }
            }
        }
    }
    true
}

fn unescape_mount_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
            && bytes[i + 2].is_ascii_digit()
            && bytes[i + 3].is_ascii_digit()
            && (b'0'..=b'7').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let value =
                (bytes[i + 1] - b'0') * 64 + (bytes[i + 2] - b'0') * 8 + (bytes[i + 3] - b'0');
            out.push(value);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn proc_mounts_contains(mountpoint: &str) -> bool {
    let mp_path = Path::new(mountpoint);
    let mp_canon = fs::canonicalize(mp_path).ok();
    let mp_canon_str = mp_canon
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned());
    let trimmed = mountpoint.trim_end_matches('/');
    let proc_mounts = match fs::read_to_string("/proc/mounts") {
        Ok(contents) => contents,
        Err(_) => return false,
    };
    for line in proc_mounts.lines() {
        let mut fields = line.split_whitespace();
        let _device = fields.next();
        let Some(mount_field) = fields.next() else {
            continue;
        };
        let mounted_at = unescape_mount_path(mount_field);
        if mounted_at == mountpoint || (!trimmed.is_empty() && mounted_at == trimmed) {
            return true;
        }
        if let Some(canon) = &mp_canon_str {
            if &mounted_at == canon {
                return true;
            }
        }
        if let Ok(canon) = fs::canonicalize(&mounted_at) {
            if canon == mp_path {
                return true;
            }
            if let Some(expected) = &mp_canon_str {
                if canon.to_string_lossy() == expected.as_str() {
                    return true;
                }
            }
        }
    }
    false
}

fn record_is_live(record: &MountRecord) -> bool {
    is_pid_alive(record.pid) && proc_mounts_contains(&record.mountpoint)
}

fn live_mounts_locked(state_dir: &Path) -> Result<Vec<MountRecord>> {
    let records = read_mounts(state_dir)?;
    let original_len = records.len();
    let mut live = Vec::with_capacity(records.len());
    for record in records {
        if record_is_live(&record) {
            live.push(record);
        }
    }
    if live.len() != original_len {
        write_mounts(state_dir, &live)?;
    }
    Ok(live)
}

/// Return all live mounts, pruning stale registry entries in the process.
///
/// A record is considered live only if both `/proc/<pid>` is alive (and not a
/// zombie) and `/proc/mounts` contains the record's mountpoint.
pub fn live_mounts(state_dir: &Path) -> Result<Vec<MountRecord>> {
    let _lock = FileLock::acquire(state_dir)?;
    live_mounts_locked(state_dir)
}

fn sanitize_component(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() || out == "." || out == ".." {
        out = format!("branch_{}", out.replace('.', "_"));
    }
    out
}

fn read_ready_message(fd: i32, timeout: Duration) -> std::result::Result<String, String> {
    let deadline = Instant::now() + timeout;
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 256];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for mount daemon readiness".to_string());
        }
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let timeout_ms = remaining.as_millis().min(i32::MAX as u128) as i32;
        let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms.max(1)) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!("poll on ready pipe failed: {}", err));
        }
        if rc == 0 {
            return Err("timed out waiting for mount daemon readiness".to_string());
        }
        if pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0 {
            let n = unsafe { libc::read(fd, chunk.as_mut_ptr() as *mut libc::c_void, chunk.len()) };
            if n > 0 {
                buf.extend_from_slice(&chunk[..n as usize]);
                if buf.contains(&b'\n') {
                    break;
                }
            } else if n == 0 {
                break;
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(format!("read from ready pipe failed: {}", err));
            }
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// Spawn a detached `oceanfs _serve` daemon and wait for its ready pipe.
pub fn spawn_mount_daemon(
    cfg: &OceanConfig,
    branch: &str,
    db_name: &str,
    mountpoint: &Path,
) -> Result<MountRecord> {
    if branch.is_empty() {
        return Err(OceanError::InvalidArg(
            "branch name must not be empty".to_string(),
        ));
    }
    let absolute_mp = absolute_path_string(mountpoint)
        .unwrap_or_else(|| mountpoint.to_string_lossy().into_owned());
    match fs::metadata(mountpoint) {
        Ok(meta) => {
            if !meta.is_dir() {
                return Err(OceanError::NotDir(format!(
                    "mountpoint is not a directory: {}",
                    mountpoint.display()
                )));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            fs::create_dir_all(mountpoint)?;
        }
        Err(err)
            if matches!(err.raw_os_error(), Some(libc::ENOTCONN) | Some(libc::EIO))
                && proc_mounts_contains(&absolute_mp) =>
        {
            // The mountpoint is a dead FUSE mount left behind by a crashed
            // daemon. Clean it up so the path can be reused.
            let _ = run_unmount_command(&absolute_mp);
            match fs::metadata(mountpoint) {
                Ok(meta) if meta.is_dir() => {}
                Ok(_) => {
                    return Err(OceanError::NotDir(format!(
                        "mountpoint is not a directory: {}",
                        mountpoint.display()
                    )));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    fs::create_dir_all(mountpoint)?;
                }
                Err(e) => return Err(OceanError::Io(e)),
            }
        }
        Err(err) => return Err(OceanError::Io(err)),
    }
    let canonical_mp = match fs::canonicalize(mountpoint) {
        Ok(path) => path,
        Err(err) => {
            if proc_mounts_contains(&absolute_mp) {
                let _ = run_unmount_command(&absolute_mp);
                fs::canonicalize(mountpoint)?
            } else {
                return Err(OceanError::Io(err));
            }
        }
    };
    let mountpoint_str = canonical_mp.to_string_lossy().into_owned();

    let state_dir = &cfg.state_dir;
    fs::create_dir_all(state_dir)?;
    let _lock = FileLock::acquire(state_dir)?;
    let mut mounts = live_mounts_locked(state_dir)?;

    if let Some(existing) = mounts.iter().find(|record| record.branch == branch) {
        return Err(OceanError::Busy(format!(
            "branch '{}' is already mounted at {}",
            branch, existing.mountpoint
        )));
    }
    if mounts
        .iter()
        .any(|record| record.mountpoint == mountpoint_str)
        || proc_mounts_contains(&mountpoint_str)
    {
        return Err(OceanError::Busy(format!(
            "mountpoint '{}' is already mounted or in use",
            mountpoint_str
        )));
    }

    let logs_dir = state_dir.join("logs");
    fs::create_dir_all(&logs_dir)?;
    let log_path = logs_dir.join(format!("{}.log", sanitize_component(branch)));
    let mut log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let _ = writeln!(
        log_file,
        "\n--- oceanfs mount branch={} db={} mountpoint={} at {} ---",
        branch,
        db_name,
        mountpoint_str,
        now_ms()
    );
    let log_file_stderr = log_file.try_clone()?;

    let mut pipe_fds = [0i32; 2];
    if unsafe { libc::pipe(pipe_fds.as_mut_ptr()) } != 0 {
        return Err(OceanError::Io(io::Error::last_os_error()));
    }
    let (read_fd, write_fd) = (pipe_fds[0], pipe_fds[1]);

    let exe = std::env::current_exe()?;
    let mut cmd = Command::new(exe);
    cmd.arg("_serve")
        .arg("--branch")
        .arg(branch)
        .arg("--db")
        .arg(db_name)
        .arg("--mountpoint")
        .arg(&canonical_mp)
        .arg("--ready-fd")
        .arg(write_fd.to_string())
        .arg("--host")
        .arg(&cfg.host)
        .arg("--port")
        .arg(cfg.port.to_string())
        .arg("--user")
        .arg(&cfg.user)
        .arg("--password")
        .arg(&cfg.password)
        .arg("--db-prefix")
        .arg(&cfg.db_prefix)
        .arg("--database")
        .arg(&cfg.database)
        .arg("--storage-mode")
        .arg(cfg.storage_mode.as_str())
        .arg("--state-dir")
        .arg(&cfg.state_dir)
        .arg("--lob-inrow-threshold")
        .arg(cfg.lob_inrow_threshold.to_string())
        .arg("--lob-intable-threshold")
        .arg(cfg.lob_intable_threshold.to_string())
        .arg("--pool-max-conns")
        .arg(cfg.pool_max_conns.to_string());
    cmd.stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_file_stderr));

    unsafe {
        cmd.pre_exec(move || {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            let flags = libc::fcntl(write_fd, libc::F_GETFD);
            if flags < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::fcntl(write_fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                return Err(io::Error::last_os_error());
            }
            libc::close(read_fd);
            Ok(())
        });
    }

    let child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            unsafe {
                libc::close(read_fd);
                libc::close(write_fd);
            }
            return Err(OceanError::Io(err));
        }
    };
    let pid = child.id();
    unsafe {
        libc::close(write_fd);
    }

    let ready = read_ready_message(read_fd, Duration::from_secs(30));
    unsafe {
        libc::close(read_fd);
    }
    let message = match ready {
        Ok(message) => message,
        Err(err) => {
            let mut child = child;
            let _ = child.kill();
            let _ = child.wait();
            return Err(OceanError::Db(format!(
                "mount daemon failed before becoming ready: {}",
                err
            )));
        }
    };
    let trimmed = message.trim();
    if trimmed == "OK" || trimmed.starts_with("OK\n") {
        let record = MountRecord {
            branch: branch.to_string(),
            db_name: db_name.to_string(),
            mountpoint: mountpoint_str,
            pid,
            mounted_at_ms: now_ms(),
        };
        mounts.retain(|existing| {
            existing.branch != record.branch && existing.mountpoint != record.mountpoint
        });
        mounts.push(record.clone());
        write_mounts(state_dir, &mounts)?;
        // Do not wait on the detached daemon; dropping Child leaves it running
        // in its own session and it will be reaped by init after exit.
        drop(child);
        Ok(record)
    } else {
        let detail = if let Some(rest) = trimmed.strip_prefix("ERR:") {
            rest.trim().to_string()
        } else if trimmed.is_empty() {
            "mount daemon exited before reporting readiness".to_string()
        } else {
            trimmed.to_string()
        };
        let mut child = child;
        let _ = child.kill();
        let _ = child.wait();
        Err(OceanError::Db(format!("mount daemon failed: {}", detail)))
    }
}

fn run_unmount_command(mountpoint: &str) -> std::result::Result<(), String> {
    let candidates: [(&str, Vec<&str>); 3] = [
        ("fusermount3", vec!["-u", mountpoint]),
        ("fusermount", vec!["-u", mountpoint]),
        ("umount", vec![mountpoint]),
    ];
    let mut last_err = String::from("no unmount helper available");
    for (program, args) in candidates {
        match Command::new(program).args(&args).output() {
            Ok(output) if output.status.success() => return Ok(()),
            Ok(output) => {
                let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                last_err = if stderr.is_empty() {
                    format!("{} exited with {}", program, output.status)
                } else {
                    format!("{} failed: {}", program, stderr)
                };
                if !proc_mounts_contains(mountpoint) {
                    return Ok(());
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                last_err = format!("{} not found", program);
            }
            Err(err) => {
                last_err = format!("{} failed to run: {}", program, err);
            }
        }
    }
    if !proc_mounts_contains(mountpoint) {
        Ok(())
    } else {
        Err(last_err)
    }
}

fn wait_pid_exit(pid: u32, timeout: Duration) {
    if pid == 0 {
        return;
    }
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !is_pid_alive(pid) {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if !is_pid_alive(pid) {
        return;
    }
    unsafe {
        libc::kill(pid as libc::pid_t, libc::SIGTERM);
    }
    let term_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < term_deadline {
        if !is_pid_alive(pid) {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if is_pid_alive(pid) {
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGKILL);
        }
        let kill_deadline = Instant::now() + Duration::from_secs(1);
        while Instant::now() < kill_deadline && is_pid_alive(pid) {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn absolute_path_string(path: &Path) -> Option<String> {
    if path.is_absolute() {
        Some(path.to_string_lossy().into_owned())
    } else {
        std::env::current_dir()
            .ok()
            .map(|cwd| cwd.join(path).to_string_lossy().into_owned())
    }
}

fn record_matches(record: &MountRecord, target: &str) -> bool {
    if record.mountpoint == target || record.branch == target {
        return true;
    }
    let target_trimmed = target.trim_end_matches('/');
    if !target_trimmed.is_empty() && record.mountpoint == target_trimmed {
        return true;
    }
    let target_canon = fs::canonicalize(target)
        .ok()
        .map(|path| path.to_string_lossy().into_owned());
    if let Some(canon) = &target_canon {
        if &record.mountpoint == canon {
            return true;
        }
    }
    let record_canon = fs::canonicalize(&record.mountpoint)
        .ok()
        .map(|path| path.to_string_lossy().into_owned());
    if let Some(canon) = &record_canon {
        if canon == target || target_canon.as_deref() == Some(canon.as_str()) {
            return true;
        }
    }
    if let Some(abs) = absolute_path_string(Path::new(target)) {
        if record.mountpoint == abs {
            return true;
        }
        if let Ok(canon) = fs::canonicalize(&abs) {
            if canon.to_string_lossy() == record.mountpoint {
                return true;
            }
        }
    }
    false
}

/// Unmount the mount matching `target` (canonical/raw mountpoint or branch
/// name), wait for its daemon to exit, and remove it from the registry.
pub fn unmount_target(state_dir: &Path, target: &str) -> Result<MountRecord> {
    if target.is_empty() {
        return Err(OceanError::InvalidArg(
            "unmount target must not be empty".to_string(),
        ));
    }
    fs::create_dir_all(state_dir)?;
    let _lock = FileLock::acquire(state_dir)?;
    let all_records = read_mounts(state_dir)?;
    let mut live = Vec::with_capacity(all_records.len());
    let mut stale_match: Option<MountRecord> = None;
    let mut stale_mounted_match: Option<MountRecord> = None;
    for record in all_records {
        if record_is_live(&record) {
            live.push(record);
        } else if proc_mounts_contains(&record.mountpoint) {
            // The daemon is gone but the kernel still has the (dead) FUSE
            // mount registered; remember it so an explicit unmount can clean
            // it up.
            if stale_mounted_match.is_none() && record_matches(&record, target) {
                stale_mounted_match = Some(record);
            }
        } else if stale_match.is_none() && record_matches(&record, target) {
            stale_match = Some(record);
        }
    }

    let Some(index) = live
        .iter()
        .position(|record| record_matches(record, target))
    else {
        if let Some(record) = stale_mounted_match {
            if let Err(message) = run_unmount_command(&record.mountpoint) {
                return Err(OceanError::Busy(format!(
                    "failed to unmount stale mount '{}': {}",
                    record.mountpoint, message
                )));
            }
            wait_pid_exit(record.pid, Duration::from_secs(5));
            write_mounts(state_dir, &live)?;
            return Ok(record);
        }
        // Persist pruning of any stale entries before returning.
        write_mounts(state_dir, &live)?;
        if let Some(record) = stale_match {
            // The daemon was already gone and the mountpoint no longer
            // appears in /proc/mounts; just report the pruned record.
            return Ok(record);
        }
        return Err(OceanError::NotFound(format!(
            "no mounted branch or mountpoint matches '{}'",
            target
        )));
    };

    let record = live.remove(index);
    if let Err(message) = run_unmount_command(&record.mountpoint) {
        return Err(OceanError::Busy(format!(
            "failed to unmount '{}': {}",
            record.mountpoint, message
        )));
    }
    wait_pid_exit(record.pid, Duration::from_secs(5));
    write_mounts(state_dir, &live)?;
    Ok(record)
}
