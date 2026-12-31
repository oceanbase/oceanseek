//! The per-host service behind the command line.
//!
//! It owns all mounts, keeps connections open and shares the object cache between
//! branches. Everything durable is in OceanSeek: killing it loses no committed state.

use crate::branch::Branch;
use crate::db::{Cache, Db, Error, Info, Res, DUPLICATE};
use crate::fs::Fs;
use crate::import::import;
use crate::mount::{self, detach, is_stale, source, SUBTYPE};
use crate::tree::Tree;
use fuser::{BackgroundSession, Config, MountOption, Session, SessionACL};
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const CONNECTIONS: usize = 8;
/// Images of unmounted branches to keep, so that mounting them needs no replay.
const WARM: usize = 256;
const IDLE_EXIT: Duration = Duration::from_secs(1800);

struct Mounted {
    name: Vec<u8>,
    path: PathBuf,
    branch: Arc<Branch>,
    committer: std::thread::JoinHandle<()>,
    session: Option<BackgroundSession>,
    ended: Arc<AtomicBool>,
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
    forked: HashMap<Vec<u8>, Info>,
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

impl Mounted {
    /// Persist everything after the mount was detached. Returns the final image.
    fn close(mut self) -> Res<(u64, Tree)> {
        // Wait for queued requests, but do not unmount the path again, as something else
        // may be mounted there by now.
        if let Some(s) = self.session.take() {
            let _ = s.join();
        }
        let last = self.branch.stop()?;
        let _ = self.committer.join();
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
        let id = m.branch.id;
        let (seq, tree) = m.close()?;
        self.remember(id, seq, tree);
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

    fn live(&self, name: &[u8]) -> Option<(Arc<Branch>, PathBuf)> {
        let l = self.mounts.lock().unwrap();
        l.iter().find(|m| m.name == name).map(|m| (m.branch.clone(), m.path.clone()))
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
        let (info, tree) = match self.live(src) {
            Some((b, _)) => {
                let (info, tree) = b.fork(name).map_err(exists)?;
                (info, Some(tree))
            }
            None => {
                let i = self.db.info(src)?.ok_or_else(|| Error::from(format!("no branch '{}'", show(src))))?;
                let tree = self.warm.lock().unwrap().get(i.id, i.seq);
                (Info::child(self.db.fork(i.id, i.seq, name).map_err(exists)?, i.id, i.seq), tree)
            }
        };
        if let Some(tree) = tree {
            let mut warm = self.warm.lock().unwrap();
            warm.put(info.id, 0, tree);
            if warm.forked.len() >= WARM {
                warm.forked.clear();
            }
            warm.forked.insert(name.to_vec(), info);
        }
        Ok(format!("forked '{}' from '{}'\n", show(name), show(src)))
    }

    fn mount(&self, name: &[u8], path: &Path) -> Res<String> {
        let _claim = self.claim(name);
        if let Some((_, at)) = self.live(name) {
            return Err(format!("branch '{}' is already mounted at {}", show(name), at.display()).into());
        }
        let lookup = || self.db.info(name)?.ok_or_else(|| Error::from(format!("no branch '{}'", show(name))));
        // A branch just forked here is most likely unchanged, so mount it while asking.
        let (info, guess) = {
            let mut warm = self.warm.lock().unwrap();
            let forked = warm.forked.remove(name).and_then(|i| warm.get(i.id, i.seq).map(|t| (i, t)));
            drop(warm);
            match forked {
                Some((info, tree)) => (info, Some(tree)),
                None => (lookup()?, None),
            }
        };
        if is_stale(path) {
            detach(path, true)?;
        }
        std::fs::create_dir_all(path).map_err(|e| Error::from(format!("{}: {e}", path.display())))?;
        let path = path.canonicalize()?;
        let _path = self.claim(path.as_os_str().as_bytes()); // cannot equal a branch name
        if self.mounts.lock().unwrap().iter().any(|m| m.path == path) {
            return Err(format!("{} is already a mountpoint", path.display()).into());
        }
        let done = |m: Mounted| {
            let text = format!("mounted '{}' at {}\n", show(name), m.path.display());
            self.mounts.lock().unwrap().push(m);
            Ok(text)
        };

        let info = match guess {
            None => info,
            Some(tree) => {
                let (mounted, now) = std::thread::scope(|s| {
                    let now = s.spawn(lookup);
                    (self.attach(name, &path, &info, tree), now.join().unwrap())
                });
                if now.as_ref().is_ok_and(|n| *n == info) {
                    return done(mounted?);
                }
                // Another host changed or dropped it.
                if let Ok(m) = mounted {
                    detach(&path, true)?;
                    m.close()?;
                }
                now?
            }
        };
        let warm = self.warm.lock().unwrap().get(info.id, info.seq);
        let tree = match warm {
            Some(t) => t,
            None => self.db.load(&info, info.seq)?,
        };
        done(self.attach(name, &path, &info, tree)?)
    }

    fn attach(&self, name: &[u8], path: &Path, info: &Info, tree: Tree) -> Res<Mounted> {
        let (branch, committer) = Branch::start(self.db.clone(), self.cache.clone(), info, tree);
        let ended = Arc::new(AtomicBool::new(false));
        let fs = Fs {
            branch: branch.clone(),
            ended: ended.clone(),
            dirs: Mutex::default(),
            next_fh: AtomicU64::new(1),
        };
        let mut config = Config::default();
        config.mount_options = vec![
            MountOption::FSName(source(&show(name))),
            MountOption::Subtype(SUBTYPE.into()),
            MountOption::DefaultPermissions,
        ];
        config.n_threads = Some(4);
        let session = if unsafe { libc::geteuid() } == 0 {
            config.acl = SessionACL::All;
            fuser::spawn_mount(fs, path, &config)
        } else {
            mount::attach(path, &show(name)).and_then(|fd| {
                let session = Session::from_fd(fs, fd, SessionACL::Owner, config).and_then(Session::spawn);
                session.inspect_err(|_| drop(detach(path, true)))
            })
        };
        let session = match session {
            Ok(s) => s,
            Err(e) => {
                let _ = branch.stop();
                let _ = committer.join();
                return Err(format!("cannot mount at {}: {e}", path.display()).into());
            }
        };
        Ok(Mounted { name: name.to_vec(), path: path.into(), branch, committer, session: Some(session), ended })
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
        let Some((_, path)) = self.live(&name) else { return Ok(String::new()) };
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
        if let Some((_, at)) = self.live(name) {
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
            let at = self.live(name).map(|(_, p)| p.display().to_string());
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
            if let Err(e) = m.branch.stop() {
                eprintln!("branch '{}': {e}", show(&m.name));
            }
            std::mem::forget(m.session); // the process is about to end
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

    for s in listener.incoming().flatten() {
        let d = d.clone();
        std::thread::spawn(move || {
            let mut s = s;
            let Some(_entered) = d.enter() else { return };
            let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
            let Ok(req) = s.write_all(&[1]).and_then(|_| read_frame(&mut s)) else { return };
            let args: Vec<Vec<u8>> = req.split(|b| *b == 0).map(<[u8]>::to_vec).collect();
            let reply = match d.handle(&args) {
                Ok(text) => [&[0], text.as_bytes()].concat(),
                Err(e) => [&[1], e.msg.as_bytes()].concat(),
            };
            let _ = write_frame(&mut s, &reply);
        });
    }
}
