use crate::config::Config;
use crate::db::{self, BranchRecord, Lineage};
use crate::fs::{BranchRuntime, LocalReadCache, OceanFs, PendingMeta, SharedReadCache};
use crate::import;
use anyhow::{bail, Context, Result};
use fuser::{BackgroundSession, Config as FuserConfig, Session, SessionACL};
use mysql::{Conn, Pool};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "cmd")]
pub enum RpcRequest {
    Ping,
    Import { source: PathBuf, branch: String },
    Mount { branch: String, mountpoint: PathBuf },
    Fork { source: String, target: String },
    List,
    Unmount {
        target: String,
        #[serde(default)]
        resolved_path: Option<PathBuf>,
    },
    Drop { branch: String },
    Shutdown,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RpcResponse {
    pub ok: bool,
    pub output: String,
}

struct ActiveMount {
    branch: String,
    branch_id: u64,
    mountpoint: PathBuf,
    rt: BranchRuntime,
    _session: BackgroundSession,
}

struct DaemonState {
    cfg: Config,
    pool: Pool,
    ctrl_conn: Mutex<Option<Conn>>,
    next_branch_id: AtomicU64,
    mounts: HashMap<String, ActiveMount>,
    branch_cache: HashMap<String, (BranchRecord, Lineage)>,
    shared_cache: Arc<SharedReadCache>,
}

/// Fast O(1) mountpoint check (~2 us via two stat calls) instead of reading /proc/mounts.
fn is_path_mounted(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    let Some(parent) = path.parent() else {
        return true;
    };
    let Ok(pmeta) = fs::metadata(parent) else {
        return false;
    };
    meta.dev() != pmeta.dev()
}

/// Attach a FUSE mountpoint and return the `/dev/fuse` file descriptor.
/// - As root: mounts directly via `libc::mount` on `/dev/fuse` (0 subprocesses).
/// - As non-root (or rootless container `EPERM`): spawns `fusermount3`/`fusermount`
///   via `posix_spawn` (passing the Unix socket as stdin with `_FUSE_COMMFD=0`,
///   avoiding `fork()` page-table duplication of the daemon's read cache).
fn attach_fuse_mount(path: &Path, branch: &str) -> Result<OwnedFd> {
    let is_root = unsafe { libc::geteuid() == 0 };
    if is_root {
        match attach_fuse_direct(path, branch) {
            Ok(fd) => return Ok(fd),
            Err(e) if e.raw_os_error() == Some(libc::EPERM) => {}
            Err(e) => return Err(e).with_context(|| format!("direct FUSE mount failed on {:?}", path)),
        }
    }
    attach_fuse_helper(path, branch, is_root)
}

fn attach_fuse_direct(path: &Path, branch: &str) -> std::io::Result<OwnedFd> {
    let mode = fs::metadata(path)?.mode() & libc::S_IFMT;
    let dev = File::options().read(true).write(true).open("/dev/fuse")?;
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    let opts = format!(
        "fd={},rootmode={:o},user_id={},group_id={},default_permissions,allow_other",
        dev.as_raw_fd(),
        mode,
        uid,
        gid
    );
    let c_src = CString::new(format!("oceanfs:{}", branch))
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let c_type = CString::new("fuse.oceanfs").unwrap();
    let c_opts = CString::new(opts)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let flags = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOATIME;
    let rc = unsafe {
        libc::mount(
            c_src.as_ptr(),
            c_path.as_ptr(),
            c_type.as_ptr(),
            flags,
            c_opts.as_ptr().cast(),
        )
    };
    if rc == 0 {
        Ok(dev.into())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn attach_fuse_helper(path: &Path, branch: &str, is_root: bool) -> Result<OwnedFd> {
    let fsname = format!("oceanfs:{}", branch)
        .replace('\\', "\\\\")
        .replace(',', "\\,");
    let allow_other = if is_root { ",allow_other" } else { "" };
    let mount_opts = format!(
        "fsname={},subtype=oceanfs,default_permissions,noatime{}",
        fsname, allow_other
    );
    let mut last_err = anyhow::anyhow!("neither fusermount3 nor fusermount found");
    for helper in ["fusermount3", "fusermount"] {
        let (ours, theirs) = UnixStream::pair()?;
        let child = Command::new(helper)
            .args(["-o", &mount_opts, "--"])
            .arg(path)
            .env("_FUSE_COMMFD", "0")
            .stdin(OwnedFd::from(theirs))
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn();
        let mut child = match child {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                last_err = anyhow::anyhow!("{}: {}", helper, e);
                continue;
            }
            Err(e) => bail!("failed to spawn {}: {}", helper, e),
        };
        match recv_fuse_fd(&ours) {
            Ok(fd) => {
                std::thread::spawn(move || {
                    let _ = child.wait();
                });
                return Ok(fd);
            }
            Err(e) => {
                let stderr = child
                    .wait_with_output()
                    .ok()
                    .map(|o| String::from_utf8_lossy(&o.stderr).trim().to_string())
                    .unwrap_or_default();
                if !stderr.is_empty() {
                    bail!("{} failed on {:?}: {}", helper, path, stderr);
                }
                bail!("{} failed on {:?}: {}", helper, path, e);
            }
        }
    }
    Err(last_err)
}

fn recv_fuse_fd(sock: &UnixStream) -> std::io::Result<OwnedFd> {
    let mut byte = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: 1,
    };
    let mut control = [0u64; 8];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = std::mem::size_of_val(&control) as _;
    loop {
        let n = unsafe { libc::recvmsg(sock.as_raw_fd(), &mut msg, libc::MSG_CMSG_CLOEXEC) };
        if n > 0 {
            break;
        }
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "fusermount closed channel without sending fd",
            ));
        }
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        if cmsg.is_null()
            || (*cmsg).cmsg_level != libc::SOL_SOCKET
            || (*cmsg).cmsg_type != libc::SCM_RIGHTS
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "fusermount sent no SCM_RIGHTS fd",
            ));
        }
        let fd = libc::CMSG_DATA(cmsg).cast::<libc::c_int>().read_unaligned();
        Ok(OwnedFd::from_raw_fd(fd))
    }
}

fn unmount_path_impl(mp: &Path, lazy: bool) -> Result<()> {
    let c_path = CString::new(mp.as_os_str().as_bytes())
        .with_context(|| format!("invalid mountpoint path {:?}", mp))?;
    let flags = if lazy { libc::MNT_DETACH } else { 0 };
    let action = if lazy {
        "detach stale mountpoint"
    } else {
        "unmount"
    };
    let rc = unsafe { libc::umount2(c_path.as_ptr(), flags) };
    if rc == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::EBUSY) if !lazy => bail!("mountpoint {:?} is busy (target is in use)", mp),
        Some(libc::EINVAL | libc::ENOENT) => Ok(()),
        Some(libc::EPERM | libc::EACCES) => {
            let args: &[&str] = if lazy { &["-u", "-z"] } else { &["-u"] };
            for bin in ["fusermount3", "fusermount"] {
                match Command::new(bin).args(args).arg(mp).output() {
                    Ok(out) if out.status.success() => return Ok(()),
                    Ok(out) => {
                        let still_problem = if lazy {
                            fs::symlink_metadata(mp)
                                .err()
                                .and_then(|e| e.raw_os_error())
                                == Some(libc::ENOTCONN)
                        } else {
                            is_path_mounted(mp)
                        };
                        if !still_problem {
                            return Ok(());
                        }
                        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
                        let detail = if !stderr.is_empty() { stderr } else { stdout };
                        bail!("failed to {} {:?}: {}", action, mp, detail);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => bail!("failed to execute {} {:?} {:?}: {}", bin, args, mp, e),
                }
            }
            bail!(
                "failed to {} {:?}: permission denied for umount2 and neither fusermount3 nor fusermount is available",
                action,
                mp
            );
        }
        _ => bail!("failed to {} {:?}: {}", action, mp, err),
    }
}

/// Explicitly perform a non-lazy unmount so busy mountpoints (EBUSY) fail cleanly
/// before the FUSE background session is torn down.
fn try_unmount_path(mp: &Path) -> Result<()> {
    unmount_path_impl(mp, false)
}

/// Lazily detach a dead/stale FUSE mountpoint (e.g. ENOTCONN after a daemon crash)
/// so the directory can be reused for remounting.
fn detach_dead_mountpoint(mp: &Path) -> Result<()> {
    unmount_path_impl(mp, true)
}

fn unescape_proc_mount_path(raw: &str) -> String {
    if !raw.contains('\\') {
        return raw.to_string();
    }
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            match &bytes[i + 1..i + 4] {
                b"040" => {
                    out.push(' ');
                    i += 4;
                    continue;
                }
                b"011" => {
                    out.push('\t');
                    i += 4;
                    continue;
                }
                b"012" => {
                    out.push('\n');
                    i += 4;
                    continue;
                }
                b"134" => {
                    out.push('\\');
                    i += 4;
                    continue;
                }
                _ => {}
            }
        }
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn read_active_mountpoints() -> Option<HashSet<String>> {
    let content = fs::read_to_string("/proc/mounts").ok()?;
    let mut set = HashSet::new();
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        let _dev = parts.next();
        if let Some(mp) = parts.next() {
            set.insert(unescape_proc_mount_path(mp));
        }
    }
    Some(set)
}

fn resolve_lineage_from_map(
    by_id: &HashMap<u64, BranchRecord>,
    branch_id: u64,
) -> Result<Lineage> {
    let mut lineage = Vec::new();
    let mut cur_id = branch_id;
    let mut cur_max_seq = u64::MAX;
    let mut depth = 0usize;
    while cur_id != 0 {
        if depth > 256 {
            bail!("branch lineage cycle detected");
        }
        let Some(rec) = by_id.get(&cur_id) else {
            lineage.push((cur_id, cur_max_seq));
            break;
        };
        if depth == 0 || rec.parent_id == 0 || cur_max_seq > 1 {
            lineage.push((cur_id, cur_max_seq));
        }
        cur_id = rec.parent_id;
        cur_max_seq = rec.parent_snap_seq;
        depth += 1;
    }
    Ok(lineage)
}

impl DaemonState {
    fn new(cfg: &Config) -> Result<Self> {
        let pool = db::ensure_schema(cfg)?;
        let shared_cache = Arc::new(SharedReadCache::new());
        let (max_branch, all_branches) = {
            let mut conn = pool.get_conn()?;
            let max_b = db::load_max_branch_id(&mut conn)?;
            let mut all = db::list_all_branches(&mut conn)?;
            for rec in &mut all {
                if rec.active {
                    db::recover_branch_counters(&mut conn, rec)?;
                    shared_cache.register_existing_branch(rec.branch_id, rec.head_seq);
                }
            }
            let known_hashes = db::load_known_chunk_hashes(&mut conn)?;
            shared_cache.seed_known_chunks(known_hashes);
            (max_b, all)
        };
        let mut by_id: HashMap<u64, BranchRecord> = HashMap::with_capacity(all_branches.len());
        for rec in &all_branches {
            by_id.insert(rec.branch_id, rec.clone());
            if rec.parent_id != 0 {
                shared_cache.record_child_fork(rec.parent_id, rec.parent_snap_seq);
            }
        }
        for rec in &all_branches {
            if rec.active && shared_cache.get_max_child_snap(rec.branch_id).is_none() {
                shared_cache.set_max_child_snap(rec.branch_id, 0);
            }
        }
        let mut branch_cache = HashMap::new();
        let mut prewarm_targets: Vec<(u64, u64)> = Vec::new();
        for rec in all_branches {
            if rec.active {
                if rec.parent_id == 0 || rec.head_seq > 1 {
                    prewarm_targets.push((rec.branch_id, rec.head_seq));
                }
                let lineage = resolve_lineage_from_map(&by_id, rec.branch_id)?;
                branch_cache.insert(rec.name.clone(), (rec, lineage));
            }
        }
        if !prewarm_targets.is_empty() {
            crate::fs::prewarm_active_branches_bg(
                pool.clone(),
                shared_cache.clone(),
                prewarm_targets,
            );
        }
        let ctrl_conn = Conn::new(cfg.opts_builder(Some(&cfg.db_name))).ok();
        Ok(Self {
            cfg: cfg.clone(),
            pool,
            ctrl_conn: Mutex::new(ctrl_conn),
            next_branch_id: AtomicU64::new(max_branch + 1),
            mounts: HashMap::new(),
            branch_cache,
            shared_cache,
        })
    }

    fn with_ctrl_conn<T, F>(&self, mut f: F) -> Result<T>
    where
        F: FnMut(&mut Conn) -> Result<T>,
    {
        let mut guard = self
            .ctrl_conn
            .lock()
            .map_err(|_| anyhow::anyhow!("ctrl_conn lock poisoned"))?;
        let c = match guard.as_mut() {
            Some(c) => c,
            None => guard.insert(Conn::new(self.cfg.opts_builder(Some(&self.cfg.db_name)))?),
        };
        match f(c) {
            Ok(val) => Ok(val),
            Err(first_err) => {
                // Reconnect once if the persistent connection was dropped by server/network.
                if let Ok(mut fresh) = Conn::new(self.cfg.opts_builder(Some(&self.cfg.db_name))) {
                    match f(&mut fresh) {
                        Ok(val) => {
                            *guard = Some(fresh);
                            return Ok(val);
                        }
                        Err(_) => {
                            *guard = Some(fresh);
                        }
                    }
                } else {
                    *guard = None;
                }
                Err(first_err)
            }
        }
    }

    fn prune_stale_mounts(&mut self) {
        if self.mounts.is_empty() {
            return;
        }
        let Some(mps) = read_active_mountpoints() else {
            return;
        };
        let stale: Vec<String> = self
            .mounts
            .iter()
            .filter(|(_, m)| !mps.contains(m.mountpoint.to_string_lossy().as_ref()))
            .map(|(k, _)| k.clone())
            .collect();
        for k in stale {
            if let Some(m) = self.mounts.remove(&k) {
                match m.rt.flush_all() {
                    Ok((hseq, nino)) => {
                        if let Some((rec, _)) = self.branch_cache.get_mut(&m.branch) {
                            rec.head_seq = hseq;
                            rec.next_ino = nino;
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "oceanfs daemon: failed to flush stale mount '{}': {}",
                            m.branch, e
                        );
                    }
                }
            }
        }
    }

    fn get_branch_and_lineage(&self, name: &str) -> Option<(BranchRecord, Lineage)> {
        self.branch_cache.get(name).cloned()
    }

    fn rpc_result(res: Result<String>) -> (RpcResponse, bool) {
        match res {
            Ok(output) => (RpcResponse { ok: true, output }, false),
            Err(e) => (
                RpcResponse {
                    ok: false,
                    output: format!("{:#}", e),
                },
                false,
            ),
        }
    }

    fn handle(&mut self, req: RpcRequest) -> (RpcResponse, bool) {
        match req {
            RpcRequest::Ping => (
                RpcResponse {
                    ok: true,
                    output: "PONG".to_string(),
                },
                false,
            ),
            RpcRequest::Shutdown => {
                let mut flush_errors = Vec::new();
                for (_, m) in self.mounts.drain() {
                    if let Err(e) = m.rt.flush_all() {
                        flush_errors.push(format!("{}: {}", m.branch, e));
                    }
                    let _ = try_unmount_path(&m.mountpoint);
                    drop(m._session);
                }
                if flush_errors.is_empty() {
                    (
                        RpcResponse {
                            ok: true,
                            output: "Daemon stopped".to_string(),
                        },
                        true,
                    )
                } else {
                    (
                        RpcResponse {
                            ok: false,
                            output: format!(
                                "Daemon stopped with flush errors: {}",
                                flush_errors.join("; ")
                            ),
                        },
                        true,
                    )
                }
            }
            RpcRequest::Import { source, branch } => {
                Self::rpc_result(self.do_import(&source, &branch))
            }
            RpcRequest::Mount { branch, mountpoint } => {
                Self::rpc_result(self.do_mount(&branch, &mountpoint))
            }
            RpcRequest::Fork { source, target } => Self::rpc_result(self.do_fork(&source, &target)),
            RpcRequest::List => Self::rpc_result(self.do_list()),
            RpcRequest::Unmount {
                target,
                resolved_path,
            } => Self::rpc_result(self.do_unmount(&target, resolved_path.as_deref())),
            RpcRequest::Drop { branch } => Self::rpc_result(self.do_drop(&branch)),
        }
    }

    fn do_import(&mut self, source: &Path, branch: &str) -> Result<String> {
        db::validate_branch_name(branch)?;
        if self.branch_cache.contains_key(branch) {
            bail!("branch '{}' already exists", branch);
        }
        let rec = import::run_import(
            &self.pool,
            &self.next_branch_id,
            &self.shared_cache,
            source,
            branch,
        )?;
        let lineage = vec![(rec.branch_id, u64::MAX)];
        self.branch_cache.insert(branch.to_string(), (rec, lineage));
        Ok(format!("Imported {:?} into branch '{}'", source, branch))
    }

    fn do_fork(&mut self, source: &str, target: &str) -> Result<String> {
        db::validate_branch_name(target)?;
        if self.branch_cache.contains_key(target) {
            bail!("target branch '{}' already exists", target);
        }

        // Flush source if mounted and capture exact snapshot sequence (0 DB RTT when clean)
        let (src_id, snap_seq, src_next_ino, src_lineage) =
            if let Some(active) = self.mounts.get(source) {
                let (hseq, nino) = active.rt.flush_all()?;
                let bid = active.branch_id;
                let lin = active.rt.lineage.clone();
                if let Some((rec, _)) = self.branch_cache.get_mut(source) {
                    rec.head_seq = hseq;
                    rec.next_ino = nino;
                }
                (bid, hseq, nino, lin)
            } else {
                let Some((src_rec, lineage)) = self.get_branch_and_lineage(source) else {
                    bail!("source branch '{}' does not exist", source);
                };
                (src_rec.branch_id, src_rec.head_seq, src_rec.next_ino, lineage)
            };

        let new_branch_id = self.next_branch_id.fetch_add(1, Ordering::SeqCst);
        let new_rec = BranchRecord {
            branch_id: new_branch_id,
            name: target.to_string(),
            parent_id: src_id,
            parent_snap_seq: snap_seq,
            head_seq: 1,
            next_ino: src_next_ino,
            active: true,
            created_at: db::now_secs(),
        };

        // Single DML INSERT via persistent ctrl_conn + COM_QUERY (0 COM_PING, 0 COM_STMT_PREPARE)
        self.with_ctrl_conn(|conn| db::insert_branch(conn, &new_rec))?;

        self.shared_cache.register_new_branch(new_branch_id);
        self.shared_cache.set_max_child_snap(new_branch_id, 0);
        self.shared_cache.record_child_fork(src_id, snap_seq);

        // Build child lineage: [(new_branch_id, MAX), (src_id, snap_seq)?, ...rest of src_lineage]
        // Omit unmodified non-root ancestors (snap_seq == 1) since forks have no rows at seq <= 1.
        let mut new_lineage = Vec::with_capacity(src_lineage.len() + 1);
        new_lineage.push((new_branch_id, u64::MAX));
        if let Some((_, rest)) = src_lineage.split_first() {
            if rest.is_empty() || snap_seq > 1 {
                new_lineage.push((src_id, snap_seq));
            }
            new_lineage.extend_from_slice(rest);
        } else {
            new_lineage.push((src_id, snap_seq));
        }

        self.branch_cache
            .insert(target.to_string(), (new_rec, new_lineage));
        Ok(format!("Forked branch '{}' -> '{}'", source, target))
    }

    fn do_mount(&mut self, branch: &str, mountpoint: &Path) -> Result<String> {
        if let Some(existing) = self.mounts.get(branch) {
            if is_path_mounted(&existing.mountpoint) {
                bail!(
                    "branch '{}' is already mounted at {:?}",
                    branch,
                    existing.mountpoint
                );
            }
            let (hseq, nino) = existing.rt.flush_all()?;
            if let Some(m) = self.mounts.remove(branch) {
                if let Some((rec, _)) = self.branch_cache.get_mut(&m.branch) {
                    rec.head_seq = hseq;
                    rec.next_ino = nino;
                }
            }
        }

        let Some((rec, lineage)) = self.get_branch_and_lineage(branch) else {
            bail!("branch '{}' does not exist", branch);
        };

        if let Err(e) = fs::symlink_metadata(mountpoint) {
            if e.raw_os_error() == Some(libc::ENOTCONN) {
                detach_dead_mountpoint(mountpoint)?;
            }
        }

        fs::create_dir_all(mountpoint)
            .with_context(|| format!("failed to create mountpoint {:?}", mountpoint))?;
        let canon_mp = fs::canonicalize(mountpoint)
            .with_context(|| format!("failed to canonicalize mountpoint {:?}", mountpoint))?;

        if is_path_mounted(&canon_mp) {
            bail!("mountpoint {:?} is already mounted", canon_mp);
        }

        let has_local_writes = rec.parent_id == 0 || rec.head_seq > 1;
        let rt = BranchRuntime {
            pool: self.pool.clone(),
            branch_id: rec.branch_id,
            lineage,
            head_seq: Arc::new(AtomicU64::new(rec.head_seq)),
            persisted_head_seq: Arc::new(AtomicU64::new(rec.head_seq)),
            next_ino: Arc::new(AtomicU64::new(rec.next_ino)),
            persisted_next_ino: Arc::new(AtomicU64::new(rec.next_ino)),
            has_local_writes: Arc::new(AtomicBool::new(has_local_writes)),
            dirty: Arc::new(Mutex::new(HashMap::new())),
            pending_meta: Arc::new(Mutex::new(PendingMeta::default())),
            shared_cache: self.shared_cache.clone(),
            local_cache: Arc::new(LocalReadCache::new()),
            cold_preloaded: Arc::new(AtomicBool::new(false)),
        };

        let fs_impl = OceanFs::new(rt.clone());
        let fd = attach_fuse_mount(&canon_mp, branch)
            .with_context(|| format!("failed to attach FUSE mount on {:?}", canon_mp))?;
        let mut fuser_cfg = FuserConfig::default();
        fuser_cfg.n_threads = Some(4);
        let acl = if unsafe { libc::geteuid() == 0 } {
            SessionACL::All
        } else {
            SessionACL::Owner
        };
        let session = Session::from_fd(fs_impl, fd, acl, fuser_cfg)
            .and_then(Session::spawn)
            .with_context(|| {
                let _ = detach_dead_mountpoint(&canon_mp);
                format!("fuser::Session::from_fd failed on {:?}", canon_mp)
            })?;

        self.mounts.insert(
            branch.to_string(),
            ActiveMount {
                branch: branch.to_string(),
                branch_id: rec.branch_id,
                mountpoint: canon_mp.clone(),
                rt,
                _session: session,
            },
        );
        Ok(format!("Mounted branch '{}' at {:?}", branch, canon_mp))
    }

    fn do_list(&mut self) -> Result<String> {
        self.prune_stale_mounts();
        let branches = self.with_ctrl_conn(|conn| db::list_active_branches(conn))?;
        if branches.is_empty() {
            return Ok("(no branches)".to_string());
        }
        let mut lines = Vec::with_capacity(branches.len() + 1);
        lines.push(format!("{:<20} {:<10} {}", "BRANCH", "STATUS", "MOUNTPOINT"));
        for b in branches {
            if let Some(m) = self.mounts.get(&b.name) {
                lines.push(format!(
                    "{:<20} {:<10} {}",
                    b.name,
                    "mounted",
                    m.mountpoint.display()
                ));
            } else {
                lines.push(format!("{:<20} {:<10} -", b.name, "unmounted"));
            }
        }
        Ok(lines.join("\n"))
    }

    fn do_unmount(&mut self, target: &str, resolved_path: Option<&Path>) -> Result<String> {
        self.prune_stale_mounts();
        let key = if self.mounts.contains_key(target) {
            Some(target.to_string())
        } else {
            let tpath = resolved_path.unwrap_or_else(|| Path::new(target));
            let tcanon = fs::canonicalize(tpath).unwrap_or_else(|_| tpath.to_path_buf());
            self.mounts
                .iter()
                .find(|(_, m)| {
                    m.mountpoint == tpath
                        || m.mountpoint == tcanon
                        || fs::canonicalize(&m.mountpoint)
                            .map(|c| c == tcanon)
                            .unwrap_or(false)
                })
                .map(|(k, _)| k.clone())
        };

        let Some(branch_key) = key else {
            bail!("no active OceanFS mount found for '{}'", target);
        };

        // Flush dirty state while the mount is still active and tracked.
        let (branch_name, mp, hseq, nino) = {
            let Some(active) = self.mounts.get(&branch_key) else {
                bail!("no active OceanFS mount found for '{}'", target);
            };
            let (hseq, nino) = active.rt.flush_all()?;
            (
                active.branch.clone(),
                active.mountpoint.clone(),
                hseq,
                nino,
            )
        };
        // Update cached head_seq / next_ino so subsequent remount sees exact latest values
        if let Some((rec, _)) = self.branch_cache.get_mut(&branch_name) {
            rec.head_seq = hseq;
            rec.next_ino = nino;
        }

        // Perform an explicit non-lazy unmount before removing from `self.mounts` or dropping
        // the FUSE BackgroundSession, so EBUSY leaves the mount intact and usable.
        if is_path_mounted(&mp) {
            try_unmount_path(&mp)?;
            if is_path_mounted(&mp) {
                bail!("mountpoint {:?} is still mounted (target is busy)", mp);
            }
        }

        let Some(active) = self.mounts.remove(&branch_key) else {
            bail!("no active OceanFS mount found for '{}'", target);
        };
        drop(active._session);
        Ok(format!("Unmounted '{}'", target))
    }

    fn do_drop(&mut self, branch: &str) -> Result<String> {
        self.prune_stale_mounts();
        if let Some(m) = self.mounts.get(branch) {
            bail!(
                "branch '{}' is currently mounted at {:?}; unmount it first",
                branch,
                m.mountpoint
            );
        }
        let Some((rec, _)) = self.branch_cache.get(branch) else {
            bail!("branch '{}' does not exist", branch);
        };
        let branch_id = rec.branch_id;
        let parent_id = rec.parent_id;
        let _gc_guard = self.shared_cache.write_gc_guard();
        let (deleted, invalidated_parents) =
            self.with_ctrl_conn(|conn| db::drop_branch_and_gc(conn, branch_id))?;
        self.branch_cache.remove(branch);
        self.shared_cache.evict_branch(branch_id);
        self.shared_cache.invalidate_max_child_snap(parent_id);
        for pid in invalidated_parents {
            self.shared_cache.invalidate_max_child_snap(pid);
        }
        self.shared_cache.evict_deleted_chunks(&deleted);
        Ok(format!("Dropped branch '{}'", branch))
    }
}

pub fn run_daemon(cfg: &Config) -> Result<()> {
    // Keep glibc M_MMAP_THRESHOLD at 128 KiB so fuser's 16 MiB session buffer always uses
    // lazy-zero mmap() (~5 us) instead of heap calloc() + 16 MiB memset() (~2.0-3.6 ms)
    // after the first unmount raises glibc's dynamic mmap threshold.
    #[cfg(target_os = "linux")]
    unsafe {
        libc::mallopt(libc::M_MMAP_THRESHOLD, 128 * 1024);
    }

    fs::create_dir_all(&cfg.runtime_dir)?;
    let sock_path = cfg.daemon_sock_path();
    let _ = fs::remove_file(&sock_path);

    let mut state = DaemonState::new(cfg)?;
    let listener = UnixListener::bind(&sock_path)
        .with_context(|| format!("failed to bind daemon socket {:?}", sock_path))?;

    for stream_res in listener.incoming() {
        let Ok(mut stream) = stream_res else {
            continue;
        };
        let mut line = String::new();
        let Ok(cloned) = stream.try_clone() else {
            continue;
        };
        let mut reader = BufReader::new(cloned);
        if reader.read_line(&mut line).is_err() || line.trim().is_empty() {
            continue;
        }
        let (resp, should_exit) = match serde_json::from_str::<RpcRequest>(line.trim()) {
            Ok(req) => state.handle(req),
            Err(e) => (
                RpcResponse {
                    ok: false,
                    output: format!("invalid RPC request: {}", e),
                },
                false,
            ),
        };
        let payload = serde_json::to_string(&resp).unwrap_or_default();
        let _ = stream.write_all(payload.as_bytes());
        let _ = stream.write_all(b"\n");
        let _ = stream.flush();
        if should_exit {
            break;
        }
    }

    let _ = fs::remove_file(&sock_path);
    Ok(())
}

pub fn send_rpc(cfg: &Config, req: &RpcRequest) -> Result<RpcResponse> {
    let sock_path = cfg.daemon_sock_path();
    if let Ok(resp) = try_send_rpc(&sock_path, req) {
        return Ok(resp);
    }

    // Start persistent daemon automatically if not running
    ensure_daemon_started(cfg)?;
    try_send_rpc(&sock_path, req)
}

pub fn try_send_rpc(sock_path: &Path, req: &RpcRequest) -> Result<RpcResponse> {
    let mut stream = UnixStream::connect(sock_path)?;
    stream.set_read_timeout(Some(Duration::from_secs(600)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let payload = serde_json::to_string(req)?;
    stream.write_all(payload.as_bytes())?;
    stream.write_all(b"\n")?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let resp: RpcResponse = serde_json::from_str(line.trim())
        .with_context(|| format!("invalid daemon response: {:?}", line))?;
    Ok(resp)
}

fn ensure_daemon_started(cfg: &Config) -> Result<()> {
    fs::create_dir_all(&cfg.runtime_dir)?;
    let sock_path = cfg.daemon_sock_path();
    let log_path = cfg.runtime_dir.join("oceanfsd.log");
    let log_file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&log_path)?;
    let log_file_err = log_file.try_clone()?;

    let exe = std::env::current_exe().context("failed to locate oceanfs executable")?;
    let mut cmd = Command::new(&exe);
    cmd.arg("_daemon")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_file_err));
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }

    let mut child = cmd.spawn().context("failed to spawn oceanfs daemon")?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            let log_txt = fs::read_to_string(&log_path).unwrap_or_default();
            bail!(
                "oceanfs daemon exited prematurely ({}): {}",
                status,
                log_txt.trim()
            );
        }
        if sock_path.exists() {
            if let Ok(resp) = try_send_rpc(&sock_path, &RpcRequest::Ping) {
                if resp.ok {
                    return Ok(());
                }
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }

    let _ = child.kill();
    let log_txt = fs::read_to_string(&log_path).unwrap_or_default();
    bail!("timed out waiting for oceanfs daemon: {}", log_txt.trim());
}
