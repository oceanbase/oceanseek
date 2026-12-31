// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! The background process that serves all mounts of one database.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::client::{self, Reply};
use crate::engine::{Branch, Engine, PackIds};
use crate::fuse::{Session, BUFFER};
use crate::import::Import;
use crate::mount::{self, Device};
use crate::store::{Config, OceanSeek, Store};
use crate::volume::Volume;

const MAX_WORKERS: usize = 8;
const PREPARED: usize = 2;
const IDLE_EXIT: Duration = Duration::from_secs(3600);
const COLLECT_EVERY: Duration = Duration::from_secs(30);

/// A FUSE session with its worker threads.
struct Mount {
    session: Session,
    fd: OwnedFd,
    idle: AtomicUsize,
    workers: Mutex<usize>,
    ended: Condvar,
    /// Set once the mount is attached. A mount that never was has nothing to clean up.
    attached: AtomicBool,
}

impl Mount {
    /// Start serving. The first worker answers the protocol handshake.
    fn serve(fd: OwnedFd) -> Arc<Mount> {
        let mount = Arc::new(Mount {
            session: Session::default(),
            fd,
            idle: AtomicUsize::new(0),
            workers: Mutex::new(0),
            ended: Condvar::new(),
            attached: AtomicBool::new(false),
        });
        mount.add_worker();
        mount
    }

    fn add_worker(self: &Arc<Mount>) {
        let mut workers = self.workers.lock().unwrap();
        if *workers >= MAX_WORKERS {
            return;
        }
        let mount = self.clone();
        // Count the worker as idle from the start, or a burst would add too many.
        self.idle.fetch_add(1, Ordering::Relaxed);
        if std::thread::Builder::new().name("fuse".into()).spawn(move || mount.work()).is_ok() {
            *workers += 1;
        } else {
            self.idle.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn work(self: Arc<Mount>) {
        let mut request = vec![0u8; BUFFER];
        let mut reply = Vec::new();
        loop {
            let n = unsafe { libc::read(self.fd.as_raw_fd(), request.as_mut_ptr().cast(), request.len()) };
            if n < 0 {
                match io::Error::last_os_error().raw_os_error() {
                    // The request was interrupted before it could be read.
                    Some(libc::ENOENT | libc::EINTR | libc::EAGAIN) => continue,
                    _ => break,
                }
            }
            if self.idle.fetch_sub(1, Ordering::Relaxed) == 1 {
                self.add_worker();
            }
            if self.session.handle(&request[..n as usize], &mut reply) {
                // The kernel answers ENOENT if the caller has gone away. Nothing is left to do.
                unsafe { libc::write(self.fd.as_raw_fd(), reply.as_ptr().cast(), reply.len()) };
            }
            self.idle.fetch_add(1, Ordering::Relaxed);
        }
        let mut workers = self.workers.lock().unwrap();
        *workers -= 1;
        if *workers == 0 {
            // The mount is gone, whoever removed it.
            if let Some(volume) = self.session.volume.get().filter(|_| self.attached.load(Ordering::SeqCst)) {
                volume.forget_all();
                *volume.branch.mounted.lock().unwrap() = None;
            }
            self.ended.notify_all();
        }
    }

    fn wait(&self) -> bool {
        let workers = self.workers.lock().unwrap();
        *self.ended.wait_timeout_while(workers, Duration::from_secs(30), |n| *n > 0).unwrap().0 == 0
    }
}

struct Prepared {
    mount: Arc<Mount>,
    device: Device,
}

/// The engine is opened in the background, so that an import can start reading at once.
#[derive(Default)]
struct Opening {
    result: Mutex<Option<Result<Arc<Engine>, String>>>,
    done: Condvar,
}

pub struct Daemon {
    opening: Opening,
    store: Arc<dyn Store>,
    ids: Arc<PackIds>,
    mounts: Mutex<HashMap<PathBuf, Arc<Mount>>>,
    prepared: Mutex<Vec<Prepared>>,
    last_command: Mutex<Instant>,
    listener: OnceLock<UnixListener>,
    /// Threads that wait for a request, and threads that handle one.
    waiting: AtomicUsize,
    active: AtomicUsize,
    stopping: AtomicBool,
}

type Outcome = Result<String, String>;

impl Daemon {
    pub fn new(store: Arc<dyn Store>) -> Arc<Daemon> {
        Arc::new(Daemon {
            opening: Opening::default(),
            store,
            ids: PackIds::new(),
            mounts: Mutex::default(),
            prepared: Mutex::default(),
            last_command: Mutex::new(Instant::now()),
            listener: OnceLock::new(),
            waiting: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            stopping: AtomicBool::new(false),
        })
    }

    pub fn open(&self) {
        let result = Engine::open(self.store.clone(), self.ids.clone());
        *self.opening.result.lock().unwrap() = Some(result);
        self.opening.done.notify_all();
    }

    fn engine(&self) -> Result<Arc<Engine>, String> {
        let result = self.opening.result.lock().unwrap();
        let result = self.opening.done.wait_while(result, |r| r.is_none()).unwrap();
        result.clone().expect("the engine was opened")
    }

    fn opened(&self) -> Option<Result<Arc<Engine>, String>> {
        self.opening.result.lock().unwrap().clone()
    }

    /// Create mounts ahead of time, as far as this system allows.
    fn prepare(&self) {
        while mount::privileged() && self.prepared.lock().unwrap().len() < PREPARED {
            let mut device = match mount::prepare() {
                Ok(device) => device,
                Err(e) => return eprintln!("oceanfs: mounts are created on request: {e}"),
            };
            let Ok(fd) = device.fd.try_clone() else { return };
            let ready = Prepared {
                mount: Mount::serve(fd),
                device: Device { fd: device.fd, detached: device.detached.take() },
            };
            mount::rehearse(&ready.device);
            self.prepared.lock().unwrap().push(ready);
        }
    }

    pub fn execute(self: &Arc<Daemon>, args: &[&[u8]]) -> Outcome {
        *self.last_command.lock().unwrap() = Instant::now();
        let text = |i: usize| std::str::from_utf8(args[i]).map_err(|_| "workspace names must be UTF-8".to_string());
        let path = |i: usize| PathBuf::from(std::ffi::OsStr::from_bytes(args[i]));
        match (args.first().copied().unwrap_or_default(), args.len()) {
            (b"import", 3) => self.import(&path(1), text(2)?),
            (b"mount", 3) => self.mount(text(1)?, &path(2)),
            (b"fork", 3) => self.engine()?.fork(text(1)?, text(2)?).map(|_| String::new()),
            (b"list", 2) => self.list(args[1] == b"json"),
            (b"unmount", 3) => self.unmount(&path(1), args[2]),
            (b"drop", 2) => self.engine()?.drop_branch(text(1)?).map(|_| String::new()),
            (b"usage", 1) => {
                let engine = self.engine()?;
                engine.flush()?;
                let [log, packs] = engine.store.usage().map_err(|e| e.to_string())?;
                Ok(format!("log\t{}\t{}\ncontent\t{}\t{}\n", log.0, log.1, packs.0, packs.1))
            }
            (b"collect", 1) => {
                let engine = self.engine()?;
                engine.checkpoint()?;
                Ok(format!("{} packs deleted\n", engine.collect()?))
            }
            _ => Err("unknown request".into()),
        }
    }

    fn import(&self, source: &Path, name: &str) -> Outcome {
        let _hold = self.ids.hold();
        for _ in 0..3 {
            let store = self.store.clone();
            std::thread::spawn(move || store.warm());
        }
        let import = Import::start(source, &self.ids)?;
        let engine = self.engine()?;
        let result = engine.create(name, || import.finish(&engine));
        if result.is_err() {
            engine.mark_garbage();
        }
        result.map(|_| String::new())
    }

    fn mount(self: &Arc<Daemon>, name: &str, path: &Path) -> Outcome {
        let engine = self.engine()?;
        let branch = engine.branch(name)?;
        let mut mounted = branch.mounted.lock().unwrap();
        if let Some(path) = &*mounted {
            return Err(format!("workspace '{name}' is already mounted at {path}"));
        }
        // It may have been dropped while this request waited for the lock.
        if !Arc::ptr_eq(&engine.branch(name)?, &branch) {
            return Err(format!("workspace '{name}' was replaced"));
        }
        if mount::is_stale(path) {
            mount::unmount(path, true).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        if let Some(mount) = self.mounts.lock().unwrap().get(path) {
            if *mount.workers.lock().unwrap() > 0 {
                return Err(format!("{} already has a workspace mounted", path.display()));
            }
        }
        let volume = Volume { engine: engine.clone(), branch: branch.clone() };
        let prepared = self.prepared.lock().unwrap().pop();
        let mount = match prepared {
            Some(mut ready) => {
                let _ = ready.mount.session.volume.set(volume);
                mount::attach(&mut ready.device, path).map(|_| ready.mount)
            }
            None => mount::mount(path).map(|device| {
                let mount = Mount::serve(device.fd);
                let _ = mount.session.volume.set(volume);
                mount
            }),
        };
        let mount = mount.map_err(|e| format!("cannot mount at {}: {e}", path.display()))?;
        *mounted = Some(path.display().to_string());
        mount.attached.store(true, Ordering::SeqCst);
        self.mounts.lock().unwrap().insert(path.into(), mount);
        Ok(String::new())
    }

    /// Unmount by path, or by workspace name if nothing is mounted at the path.
    fn unmount(&self, path: &Path, name: &[u8]) -> Outcome {
        let engine = self.engine()?;
        let find =
            |path: &Path| self.mounts.lock().unwrap().get(path).filter(|m| *m.workers.lock().unwrap() > 0).cloned();
        let mut path = path.to_path_buf();
        let mount = match find(&path) {
            Some(mount) => mount,
            None => {
                let branch: Option<Arc<Branch>> = std::str::from_utf8(name).ok().and_then(|n| engine.branch(n).ok());
                let place = branch.and_then(|b| b.mounted.lock().unwrap().clone());
                match place.and_then(|p| find(Path::new(&p)).map(|m| (p, m))) {
                    Some((place, mount)) => {
                        path = place.into();
                        mount
                    }
                    None if mount::is_stale(&path) => {
                        mount::unmount(&path, true).map_err(|e| format!("{}: {e}", path.display()))?;
                        return Ok(String::new());
                    }
                    None => return Err(format!("nothing is mounted at {}", path.display())),
                }
            }
        };
        // A process that has just finished may still hold the mount for a moment.
        let start = Instant::now();
        while let Err(e) = mount::unmount(&path, false) {
            if start.elapsed() > Duration::from_secs(2) {
                return Err(format!("cannot unmount {}: {e}", path.display()));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        self.finish_unmount(&engine, &path, &mount)
    }

    fn finish_unmount(&self, engine: &Engine, path: &Path, mount: &Arc<Mount>) -> Outcome {
        if !mount.wait() {
            return Err(format!("{} is still in use", path.display()));
        }
        let mut mounts = self.mounts.lock().unwrap();
        if mounts.get(path).is_some_and(|m| Arc::ptr_eq(m, mount)) {
            mounts.remove(path);
        }
        drop(mounts);
        engine.flush().map(|_| String::new())
    }

    fn list(&self, json: bool) -> Outcome {
        let rows = self.engine()?.branches().into_iter().map(|b| {
            let place = b.mounted.lock().unwrap().clone();
            (b.name.clone(), place, b.parent.clone())
        });
        let mut out = String::new();
        if json {
            let quote = |s: &str| {
                let escaped: String = s
                    .chars()
                    .map(|c| match c {
                        '"' | '\\' => format!("\\{c}"),
                        c if c.is_control() => format!("\\u{:04x}", c as u32),
                        c => c.into(),
                    })
                    .collect();
                format!("\"{escaped}\"")
            };
            let rows: Vec<String> = rows
                .map(|(name, place, parent)| {
                    format!(
                        "{{\"name\": {}, \"status\": \"{}\", \"mountpoint\": {}, \"parent\": {}}}",
                        quote(&name),
                        if place.is_some() { "mounted" } else { "unmounted" },
                        place.map_or("null".into(), |p| quote(&p)),
                        if parent.is_empty() { "null".into() } else { quote(&parent) }
                    )
                })
                .collect();
            out = format!("[{}]\n", rows.join(", "));
        } else {
            out.push_str("NAME\tSTATUS\tMOUNTPOINT\tPARENT\n");
            for (name, place, parent) in rows {
                let status = if place.is_some() { "mounted" } else { "unmounted" };
                let parent = if parent.is_empty() { "-" } else { &parent };
                out.push_str(&format!("{name}\t{status}\t{}\t{parent}\n", place.as_deref().unwrap_or("-")));
            }
        }
        Ok(out)
    }

    /// Unmount everything and commit. Returns the first problem.
    fn shut_down(&self) -> Outcome {
        self.stopping.store(true, Ordering::SeqCst);
        let mounts: Vec<_> = self.mounts.lock().unwrap().drain().collect();
        for (path, mount) in mounts {
            if *mount.workers.lock().unwrap() > 0 && mount::unmount(&path, false).is_err() {
                let _ = mount::unmount(&path, true);
            }
        }
        match self.opened() {
            Some(Ok(engine)) => engine.flush().map(|_| String::new()),
            _ => Ok(String::new()),
        }
    }

    fn has_mounts(&self) -> bool {
        self.mounts.lock().unwrap().values().any(|m| *m.workers.lock().unwrap() > 0)
    }

    /// Whether this process can only report errors, and a new one could do better.
    fn is_useless(&self) -> bool {
        match self.opened() {
            None => false,
            Some(Err(_)) => true,
            Some(Ok(engine)) => engine.failed.load(Ordering::Relaxed) && !self.has_mounts(),
        }
    }

    fn maintain(self: Arc<Daemon>) {
        let mut collected: Option<Instant> = None;
        loop {
            std::thread::sleep(Duration::from_secs(1));
            let idle = self.last_command.lock().unwrap().elapsed();
            if idle > IDLE_EXIT && !self.has_mounts() && self.active.load(Ordering::SeqCst) == 0 {
                let _ = self.shut_down();
                self.close(0);
                std::process::exit(0);
            }
            let due = collected.is_none_or(|t| t.elapsed() > COLLECT_EVERY);
            if let Some(Ok(engine)) = self.opened().filter(|_| idle > Duration::from_secs(3) && due) {
                if engine.has_garbage() {
                    if let Err(e) = engine.collect() {
                        eprintln!("oceanfs: garbage collection failed: {e}");
                    }
                    collected = Some(Instant::now());
                }
            }
        }
    }

    /// Handle one request. Returns whether a prepared mount may have been used.
    fn converse(self: &Arc<Daemon>, mut stream: UnixStream) -> bool {
        let mut request = Vec::new();
        let mut length = [0u8; 4];
        let received = client::is_trusted(&stream)
            && stream.read_exact(&mut length).is_ok()
            && (&stream).take(u32::from_le_bytes(length).into()).read_to_end(&mut request).is_ok();
        if !received {
            return false;
        }
        if self.stopping.load(Ordering::SeqCst) {
            let _ = stream.write_all(&client::encode(&Reply::Again));
            return false;
        }
        let args: Vec<&[u8]> = request.split(|b| *b == 0).collect();
        let is_stop = args[0] == b"stop";
        let result = if is_stop { self.shut_down() } else { self.execute(&args) };
        let useless = self.is_useless();
        if useless {
            self.stopping.store(true, Ordering::SeqCst);
        }
        let reply = match result {
            Ok(text) => Reply::Done(text),
            // A workspace changed by another process is visible to a fresh daemon.
            Err(_) if useless && matches!(self.opened(), Some(Ok(_))) => Reply::Again,
            Err(text) => Reply::Failed(text),
        };
        if is_stop || useless {
            self.close(1);
        }
        let _ = stream.write_all(&client::encode(&reply));
        if is_stop || useless {
            std::process::exit(0);
        }
        args[0] == b"mount"
    }

    /// Refuse new connections and wait until every accepted one has its answer. A command that
    /// comes later finds no daemon and starts a new one. `own` counts the calling thread.
    fn close(&self, own: usize) {
        self.stopping.store(true, Ordering::SeqCst);
        if let Some(listener) = self.listener.get() {
            unsafe { libc::shutdown(listener.as_raw_fd(), libc::SHUT_RDWR) };
        }
        // Only Linux wakes waiting threads.
        let limit = Duration::from_millis(if cfg!(target_os = "linux") { 5000 } else { 50 });
        let start = Instant::now();
        let busy = || self.waiting.load(Ordering::SeqCst) > 0 || self.active.load(Ordering::SeqCst) > own;
        while busy() && start.elapsed() < limit {
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}

impl Daemon {
    /// Serve requests on this thread. Another thread is always ready for the next request, so
    /// that no request waits for a thread to start.
    fn accept(self: Arc<Daemon>) {
        const SPARE: usize = 3;
        let listener = self.listener.get().expect("set before the first thread starts");
        while self.waiting.fetch_add(1, Ordering::SeqCst) < SPARE {
            let accepted = listener.accept();
            self.active.fetch_add(1, Ordering::SeqCst);
            let left = self.waiting.fetch_sub(1, Ordering::SeqCst) - 1;
            let used = match accepted {
                Ok((stream, _)) => {
                    if left == 0 {
                        let daemon = self.clone();
                        std::thread::spawn(move || daemon.accept());
                    }
                    self.converse(stream)
                }
                Err(_) if self.stopping.load(Ordering::SeqCst) => {
                    self.active.fetch_sub(1, Ordering::SeqCst);
                    return;
                }
                // For example, too many open files. It may pass.
                Err(_) => {
                    std::thread::sleep(Duration::from_millis(10));
                    false
                }
            };
            self.active.fetch_sub(1, Ordering::SeqCst);
            if used {
                // Refill after the caller has had time to use the mount.
                std::thread::sleep(Duration::from_millis(100));
                self.prepare();
            }
        }
        self.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

fn stop_on_signals(daemon: Arc<Daemon>) {
    let mut set: libc::sigset_t = unsafe { std::mem::zeroed() };
    // Blocked here, before any other thread starts, and received by one thread only.
    unsafe {
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
    }
    std::thread::spawn(move || {
        let mut signal = 0;
        unsafe { libc::sigwait(&set, &mut signal) };
        let _ = daemon.shut_down();
        daemon.close(0);
        std::process::exit(0);
    });
}

/// Take over the socket. Returns nothing if another daemon serves this database already.
fn listen(config: &Config) -> Option<UnixListener> {
    let start = Instant::now();
    loop {
        match client::listen(config) {
            Ok(listener) => return Some(listener),
            // A daemon that is just exiting keeps the name but refuses connections.
            Err(_) if client::is_served(config) || start.elapsed() > Duration::from_secs(10) => return None,
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
    }
}

/// Serve until told to stop. Returns early if another daemon already serves this database.
pub fn run(config: Config) -> Result<(), String> {
    let Some(listener) = listen(&config) else { return Ok(()) };
    let daemon = Daemon::new(Arc::new(OceanSeek::new(config)));
    let _ = daemon.listener.set(listener);
    stop_on_signals(daemon.clone());
    let (opener, preparer, maintainer) = (daemon.clone(), daemon.clone(), daemon.clone());
    std::thread::spawn(move || opener.open());
    std::thread::spawn(move || preparer.prepare());
    std::thread::spawn(move || maintainer.maintain());
    for _ in 0..2 {
        let daemon = daemon.clone();
        std::thread::spawn(move || daemon.accept());
    }
    // The process ends through `exit`.
    loop {
        std::thread::park();
    }
}
