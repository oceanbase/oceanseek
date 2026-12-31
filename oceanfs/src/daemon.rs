//! The per-host service behind the command line.
//!
//! It owns all mounts, keeps connections open and shares the object cache between
//! branches. Everything durable is in OceanSeek: killing it loses no committed state.

use crate::branch::Branch;
use crate::db::{Cache, Db, Error, Info, Res, DUPLICATE};
use crate::fs::Fs;
use crate::import::import;
use crate::mount::{self, detach, is_stale};
use crate::tree::Tree;
use fuser::{BackgroundSession, Config, Session, SessionACL};
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

const CONNECTIONS: usize = 8;
/// Images of unmounted branches to keep, so that mounting them needs no replay.
const WARM: usize = 256;
const IDLE_EXIT: Duration = Duration::from_secs(1800);
/// Threads waiting for the next request.
const LISTENERS: usize = 4;

struct Mounted {
    name: Vec<u8>,
    path: PathBuf,
    /// Filled in once the branch is served, with `None` if that failed.
    serving: Arc<OnceLock<Option<Serving>>>,
    /// Set when it is not served any more, or never will be.
    ended: Arc<AtomicBool>,
}

struct Serving {
    branch: Arc<Branch>,
    threads: Mutex<Option<(std::thread::JoinHandle<()>, BackgroundSession)>>,
}

pub struct Daemon {
    db: Arc<Db>,
    cache: Arc<Cache>,
    mounts: Mutex<Vec<Mounted>>,
    warm: Mutex<Warm>,
    /// Branch names with an operation in progress.
    busy: Mutex<HashSet<Vec<u8>>>,
    idle: Condvar,
    gate: Mutex<Gate>,
    left: Condvar,
}

/// Decides whether requests are still served, so that none is cut off by an exit.
struct Gate {
    active: usize,
    closing: bool,
    last_used: Instant,
}

struct Entered<'a>(&'a Daemon);

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        let mut g = self.0.gate.lock().unwrap();
        g.active -= 1;
        g.last_used = Instant::now();
        self.0.left.notify_all();
    }
}

#[derive(Default)]
struct Warm {
    /// Branches forked here and not mounted since.
    forked: HashSet<Vec<u8>>,
    /// Branch id to journal position, image and time of last use.
    map: HashMap<u64, (u64, Tree, u64)>,
    clock: u64,
}

impl Warm {
    fn put(&mut self, id: u64, seq: u64, tree: Tree) {
        self.clock += 1;
        self.map.insert(id, (seq, tree, self.clock));
        if self.map.len() > WARM {
            let oldest = self.map.iter().min_by_key(|(_, v)| v.2).map(|(id, _)| *id);
            oldest.map(|id| self.map.remove(&id));
        }
    }

    /// The image, if it is still what the database holds.
    fn get(&mut self, id: u64, seq: u64) -> Option<Tree> {
        self.clock += 1;
        let e = self.map.get_mut(&id).filter(|e| e.0 == seq)?;
        e.2 = self.clock;
        Some(e.1.clone())
    }
}

impl Serving {
    /// Persist everything after the mount was detached. Returns the final image.
    fn close(&self) -> Res<(u64, Tree)> {
        let threads = self.threads.lock().unwrap().take();
        let (committer, session) = threads.unzip();
        // Wait for queued requests, but do not unmount the path again, as something else
        // may be mounted there by now.
        session.map(BackgroundSession::join);
        let last = self.branch.stop()?;
        committer.map(std::thread::JoinHandle::join);
        Ok(last)
    }
}

struct Claim<'a>(&'a Daemon, Vec<u8>);

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.0.busy.lock().unwrap().remove(&self.1);
        self.0.idle.notify_all();
    }
}

fn show(name: &[u8]) -> String {
    String::from_utf8_lossy(name).into_owned()
}

impl Daemon {
    fn enter(&self) -> Option<Entered<'_>> {
        let mut g = self.gate.lock().unwrap();
        if g.closing {
            return None;
        }
        g.active += 1;
        Some(Entered(self))
    }

    fn claim(&self, name: &[u8]) -> Claim<'_> {
        let mut busy = self.busy.lock().unwrap();
        while !busy.insert(name.to_vec()) {
            busy = self.idle.wait(busy).unwrap();
        }
        Claim(self, name.to_vec())
    }

    fn remember(&self, id: u64, seq: u64, tree: Tree) {
        self.warm.lock().unwrap().put(id, seq, tree);
    }

    /// Persist and forget a mount whose session is over.
    fn retire(&self, m: Mounted) -> Res<()> {
        if let Some(s) = m.serving.wait() {
            let (seq, tree) = s.close()?;
            self.remember(s.branch.id, seq, tree);
        }
        Ok(())
    }

    /// Clean up after mounts removed behind our back, such as by `umount`.
    fn prune(&self) {
        let gone: Vec<Mounted> = {
            let mut l = self.mounts.lock().unwrap();
            let (gone, keep) = std::mem::take(&mut *l).into_iter().partition(|m| m.ended.load(Relaxed));
            *l = keep;
            gone
        };
        for m in gone {
            if let Err(e) = self.retire(m) {
                eprintln!("unmounted branch: {e}");
            }
        }
    }

    fn mountpoint(&self, name: &[u8]) -> Option<PathBuf> {
        self.mounts.lock().unwrap().iter().find(|m| m.name == name).map(|m| m.path.clone())
    }

    fn live(&self, name: &[u8]) -> Option<Arc<Branch>> {
        let serving = self.mounts.lock().unwrap().iter().find(|m| m.name == name).map(|m| m.serving.clone())?;
        serving.wait().as_ref().map(|s| s.branch.clone())
    }

    fn import(&self, src: &Path, name: &[u8]) -> Res<String> {
        let _claim = self.claim(name);
        let Some((id, tree)) = import(&self.db, &self.cache, src, name, CONNECTIONS)? else {
            return Err(format!("branch '{}' already exists", show(name)).into());
        };
        let n = tree.nodes.len() - 1;
        if let Some(info) = self.db.info(name)?.filter(|i| i.id == id) {
            self.remember(id, info.seq, tree);
        }
        Ok(format!("imported {n} entries into '{}'\n", show(name)))
    }

    fn fork(&self, src: &[u8], name: &[u8]) -> Res<String> {
        let exists = |e: Error| match e.code == DUPLICATE {
            true => format!("branch '{}' already exists", show(name)).into(),
            false => e,
        };
        // Always claim in the same order, or two forks could wait for each other.
        let (a, b) = (src.min(name), src.max(name));
        let _first = self.claim(a);
        let _second = (a != b).then(|| self.claim(b));
        let (id, tree) = match self.live(src) {
            Some(b) => {
                let (id, tree) = b.fork(name).map_err(exists)?;
                (id, Some(tree))
            }
            None => {
                let i = self.db.info(src)?.ok_or_else(|| Error::from(format!("no branch '{}'", show(src))))?;
                let tree = self.warm.lock().unwrap().get(i.id, i.seq);
                (self.db.fork(i.id, i.seq, name).map_err(exists)?, tree)
            }
        };
        if let Some(tree) = tree {
            let mut warm = self.warm.lock().unwrap();
            warm.put(id, 0, tree);
            if warm.forked.len() >= WARM {
                warm.forked.clear();
            }
            warm.forked.insert(name.to_vec());
        }
        Ok(format!("forked '{}' from '{}'\n", show(name), show(src)))
    }

    fn mount(self: &Arc<Self>, name: &[u8], path: &Path) -> Res<String> {
        let _claim = self.claim(name);
        if let Some(at) = self.mountpoint(name) {
            return Err(format!("branch '{}' is already mounted at {}", show(name), at.display()).into());
        }
        // A branch just forked here is certain to exist, unless another host dropped it.
        // So attach it while asking what it holds.
        let forked = self.warm.lock().unwrap().forked.remove(name);
        let known = if forked { None } else { Some(self.image(name)?) };

        let (attached, fd) = sync_channel::<OwnedFd>(1);
        let m = Mounted { name: name.to_vec(), path: PathBuf::new(), serving: Arc::default(), ended: Arc::default() };
        let (d, name, serving, ended) = (self.clone(), m.name.clone(), m.serving.clone(), m.ended.clone());
        std::thread::spawn(move || {
            let image = known.map_or_else(|| d.image(&name), Ok);
            let Ok(fd) = fd.recv() else { return };
            // Until now the kernel has held back every access, so nobody can have seen
            // anything but this image. On failure they get "not connected".
            let r = image.and_then(|(info, tree)| d.serve(fd, &info, tree, ended.clone()));
            if let Err(e) = &r {
                eprintln!("mount of '{}': {e}", show(&name));
                ended.store(true, Relaxed);
            }
            let _ = serving.set(r.ok());
        });

        if is_stale(path) {
            detach(path, true)?;
        }
        std::fs::create_dir_all(path).map_err(|e| Error::from(format!("{}: {e}", path.display())))?;
        let path = path.canonicalize()?;
        let _path = self.claim(path.as_os_str().as_bytes()); // cannot equal a branch name
        if self.mounts.lock().unwrap().iter().any(|m| m.path == path) {
            return Err(format!("{} is already a mountpoint", path.display()).into());
        }
        let fd = mount::attach(&path, &show(&m.name))
            .map_err(|e| Error::from(format!("cannot mount at {}: {e}", path.display())))?;
        let text = format!("mounted '{}' at {}\n", show(&m.name), path.display());
        self.mounts.lock().unwrap().push(Mounted { path, ..m });
        let _ = attached.send(fd);
        Ok(text)
    }

    /// What the database holds for a branch now.
    fn image(&self, name: &[u8]) -> Res<(Info, Tree)> {
        let info = self.db.info(name)?.ok_or_else(|| Error::from(format!("no branch '{}'", show(name))))?;
        let warm = self.warm.lock().unwrap().get(info.id, info.seq);
        let tree = match warm {
            Some(t) => t,
            None => self.db.load(&info, info.seq)?,
        };
        Ok((info, tree))
    }

    /// Start answering the kernel.
    fn serve(&self, fd: OwnedFd, info: &Info, tree: Tree, ended: Arc<AtomicBool>) -> Res<Serving> {
        let (branch, committer) = Branch::start(self.db.clone(), self.cache.clone(), info, tree);
        let fs = Fs { branch: branch.clone(), ended, dirs: Mutex::default(), next_fh: AtomicU64::new(1) };
        let mut config = Config::default();
        config.n_threads = Some(4);
        let acl = if unsafe { libc::geteuid() } == 0 { SessionACL::All } else { SessionACL::Owner };
        match Session::from_fd(fs, fd, acl, config).and_then(Session::spawn) {
            Ok(session) => Ok(Serving { branch, threads: Mutex::new(Some((committer, session))) }),
            Err(e) => {
                let _ = branch.stop();
                let _ = committer.join();
                Err(e.into())
            }
        }
    }

    fn unmount(&self, target: &[u8], path: &Path) -> Res<String> {
        // The path comes first: `unmount ./work` must not pick a branch named "work".
        let name = {
            let l = self.mounts.lock().unwrap();
            l.iter().find(|m| m.path == path).or(l.iter().find(|m| m.name == target)).map(|m| m.name.clone())
        };
        let Some(name) = name else {
            if is_stale(path) {
                detach(path, true)?;
                return Ok(format!("removed stale mount {}\n", path.display()));
            }
            return Err(format!("'{}' is not mounted", show(target)).into());
        };
        let _claim = self.claim(&name);
        let Some(path) = self.mountpoint(&name) else { return Ok(String::new()) };
        // Detach first: a busy mount is reported and stays fully usable.
        if let Err(e) = detach(&path, false) {
            return Err(format!("cannot unmount {}: {e}", path.display()).into());
        }
        let m = {
            let mut l = self.mounts.lock().unwrap();
            l.iter().position(|m| m.name == name).map(|i| l.remove(i))
        };
        if let Some(m) = m {
            self.retire(m)?;
        }
        Ok(format!("unmounted '{}'\n", show(&name)))
    }

    fn drop_branch(self: &Arc<Self>, name: &[u8]) -> Res<String> {
        let _claim = self.claim(name);
        if let Some(at) = self.mountpoint(name) {
            return Err(format!("branch '{}' is mounted at {}; unmount it first", show(name), at.display()).into());
        }
        if !self.db.hide(name)? {
            return Err(format!("no branch '{}'", show(name)).into());
        }
        let d = self.clone();
        std::thread::spawn(move || d.reap());
        Ok(format!("dropped '{}'\n", show(name)))
    }

    fn reap(&self) {
        if let Err(e) = self.db.reap() {
            eprintln!("reclaiming dropped branches: {e}"); // retried after the next drop or start
        }
    }

    fn list(&self, json: bool) -> Res<String> {
        let rows = self.db.list()?;
        let mut out = String::new();
        for (i, (name, parent)) in rows.iter().enumerate() {
            let at = self.mountpoint(name).map(|p| p.display().to_string());
            let status = if at.is_some() { "mounted" } else { "unmounted" };
            let parent = parent.as_deref().map(show);
            if json {
                let opt = |v: Option<String>| v.map_or("null".into(), |v| quote(&v));
                out += &format!(
                    "{}\n  {{\"name\": {}, \"status\": \"{status}\", \"mountpoint\": {}, \"parent\": {}}}",
                    if i == 0 { "[" } else { "," },
                    quote(&show(name)),
                    opt(at),
                    opt(parent)
                );
            } else {
                out += &format!("{}\t{status}\t{}\t{}\n", show(name), at.as_deref().unwrap_or("-"), parent.as_deref().unwrap_or("-"));
            }
        }
        if json {
            out += if rows.is_empty() { "[]\n" } else { "\n]\n" };
        }
        Ok(out)
    }

    fn handle(self: &Arc<Self>, args: &[Vec<u8>]) -> Res<String> {
        if args[0] != b"import" {
            // An import does this itself, along with other work.
            self.db.ensure_schema(CONNECTIONS)?;
            self.db.ensure_journal()?;
        }
        self.prune();
        let path = |i: usize| Path::new(OsStr::from_bytes(&args[i]));
        match (args[0].as_slice(), args.len()) {
            (b"import", 3) => self.import(path(1), &args[2]),
            (b"mount", 3) => self.mount(&args[1], path(2)),
            (b"fork", 3) => self.fork(&args[1], &args[2]),
            (b"unmount", 3) => self.unmount(&args[1], path(2)),
            (b"drop", 2) => self.drop_branch(&args[1]),
            (b"list", 2) => self.list(args[1] == b"json"),
            _ => Err("malformed request".into()),
        }
    }

    fn answer(self: &Arc<Self>, mut s: UnixStream) {
        let Some(_entered) = self.enter() else { return };
        let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
        let Ok(req) = read_frame(&mut s) else { return };
        // Only a request confirmed like this may run, as the client repeats any other.
        if s.write_all(&[1]).is_err() {
            return;
        }
        let args: Vec<Vec<u8>> = req.split(|b| *b == 0).map(<[u8]>::to_vec).collect();
        let reply = match self.handle(&args) {
            Ok(text) => [&[0], text.as_bytes()].concat(),
            Err(e) => [&[1], e.msg.as_bytes()].concat(),
        };
        let _ = write_frame(&mut s, &reply);
    }

    /// Unmount everything and make it durable.
    fn shutdown(&self) {
        let mut g = self.gate.lock().unwrap();
        g.closing = true;
        let _ = self.left.wait_timeout_while(g, Duration::from_secs(10), |g| g.active > 0);
        let all = std::mem::take(&mut *self.mounts.lock().unwrap());
        for m in all {
            if detach(&m.path, false).is_err() {
                let _ = detach(&m.path, true);
            }
            // One that is not served yet cannot have changed.
            if let Some(Some(s)) = m.serving.get() {
                if let Err(e) = s.branch.stop() {
                    eprintln!("branch '{}': {e}", show(&m.name));
                }
            }
            std::mem::forget(m); // the process is about to end
        }
    }
}

fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            c if c < ' ' => out += &format!("\\u{:04x}", c as u32),
            c => out.push(c),
        }
    }
    out + "\""
}

pub fn read_frame(s: &mut UnixStream) -> std::io::Result<Vec<u8>> {
    let mut len = [0; 4];
    s.read_exact(&mut len)?;
    let mut buf = Vec::new();
    s.take(u32::from_le_bytes(len) as u64).read_to_end(&mut buf)?;
    Ok(buf)
}

pub fn write_frame(s: &mut UnixStream, data: &[u8]) -> std::io::Result<()> {
    s.write_all(&[&(data.len() as u32).to_le_bytes(), data].concat())
}

pub fn run(listener: UnixListener, db: Db, cache_bytes: usize) {
    let db = Arc::new(db);
    let d = Arc::new(Daemon {
        cache: Arc::new(Cache::new(db.clone(), cache_bytes)),
        db,
        mounts: Mutex::default(),
        warm: Mutex::default(),
        busy: Mutex::default(),
        idle: Condvar::new(),
        gate: Mutex::new(Gate { active: 0, closing: false, last_used: Instant::now() }),
        left: Condvar::new(),
    });

    // Threads inherit this mask, so only the thread below sees the signals.
    let mut set = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut set);
        for s in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            libc::sigaddset(&mut set, s);
        }
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
    }
    let d2 = d.clone();
    std::thread::spawn(move || {
        let mut sig = 0;
        unsafe { libc::sigwait(&set, &mut sig) };
        d2.shutdown();
        std::process::exit(0);
    });

    let d2 = d.clone();
    std::thread::spawn(move || {
        if d2.db.ensure_schema(CONNECTIONS).and_then(|_| d2.db.ensure_journal()).is_ok() {
            d2.reap(); // finish what an earlier process left behind
        }
        loop {
            std::thread::sleep(Duration::from_secs(60));
            d2.prune();
            let mut g = d2.gate.lock().unwrap();
            if g.active == 0 && g.last_used.elapsed() > IDLE_EXIT && d2.mounts.lock().unwrap().is_empty() {
                g.closing = true;
                std::process::exit(0);
            }
        }
    });

    let listener = Arc::new(listener);
    let waiting = Arc::new(AtomicUsize::new(LISTENERS));
    for _ in 1..LISTENERS {
        let (d, l, w) = (d.clone(), listener.clone(), waiting.clone());
        std::thread::spawn(move || listen(d, l, w));
    }
    loop {
        // The process ends when this returns, so take the place of threads that have left.
        listen(d.clone(), listener.clone(), waiting.clone());
        waiting.fetch_add(1, SeqCst);
    }
}

/// Serve one request after another. Whoever accepts a request also runs it, which saves
/// starting a thread for each. There is always another thread left to accept the next.
fn listen(d: Arc<Daemon>, listener: Arc<UnixListener>, waiting: Arc<AtomicUsize>) {
    loop {
        let conn = listener.accept();
        if waiting.fetch_sub(1, SeqCst) == 1 {
            waiting.fetch_add(1, SeqCst);
            let (d, l, w) = (d.clone(), listener.clone(), waiting.clone());
            std::thread::spawn(move || listen(d, l, w));
        }
        if let Ok((s, _)) = conn {
            d.answer(s);
        }
        if waiting.fetch_add(1, SeqCst) >= LISTENERS {
            waiting.fetch_sub(1, SeqCst);
            return;
        }
    }
}
