// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0

//! Parallel import of a directory tree.
//!
//! Workers walk directories, compress files and fill packs. Uploaders store full packs on
//! their own connections. Reading starts before the database connection is ready, and nothing
//! becomes visible until the workspace itself is committed.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use imbl::OrdMap;

use crate::engine::{Engine, PackIds, Packer};
use crate::store::Pack;
use crate::tree::*;

const UPLOADERS: usize = 6;
/// Files handed to a worker at once, so that one large directory keeps all workers busy.
const BATCH: usize = 64;

type Found = (u64, PathBuf, Inode);

enum Item {
    Directory(Found),
    Files(Vec<Found>),
}

struct Work {
    items: Vec<Item>,
    active: usize,
    error: Option<String>,
}

struct Scan {
    work: Mutex<Work>,
    ready: Condvar,
    next: AtomicU64,
    /// Inodes with several names, by device and inode number.
    linked: Mutex<HashMap<(u64, u64), (u64, u32)>>,
    owner: Option<(u32, u32)>,
}

type Worker = std::thread::JoinHandle<(Vec<(u64, Inode)>, Option<Pack>)>;

/// An import whose workers are running.
pub struct Import {
    scan: Arc<Scan>,
    workers: Vec<Worker>,
    full: Receiver<Pack>,
}

fn describe(path: &Path, error: std::io::Error) -> String {
    format!("{}: {error}", path.display())
}

impl Import {
    /// Start reading `source`. The caller keeps `ids` held until the workspace is committed.
    pub fn start(source: &Path, ids: &Arc<PackIds>) -> Result<Import, String> {
        let meta = fs::metadata(source).map_err(|e| describe(source, e))?;
        if !meta.is_dir() {
            return Err(format!("{} is not a directory", source.display()));
        }
        // Without root, files must belong to the importing user to stay writable.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let scan = Arc::new(Scan {
            work: Mutex::new(Work { items: Vec::new(), active: 0, error: None }),
            ready: Condvar::new(),
            next: AtomicU64::new(ROOT + 1),
            linked: Mutex::default(),
            owner: (uid != 0).then_some((uid, gid)),
        });
        let root = scan.inode(&meta);
        scan.work.lock().unwrap().items.push(Item::Directory((ROOT, source.into(), root)));
        let count = std::thread::available_parallelism().map_or(4, |n| n.get()).clamp(2, 16);
        let (send, full) = sync_channel(16);
        let workers = (0..count)
            .map(|_| {
                let (scan, send, ids) = (scan.clone(), send.clone(), ids.clone());
                std::thread::spawn(move || scan.run(send, ids))
            })
            .collect();
        Ok(Import { scan, workers, full })
    }

    /// Store everything that was read. Returns the tree and the packs left to commit with it.
    pub fn finish(self, engine: &Engine) -> Result<(Tree, Vec<Pack>), String> {
        let full = Mutex::new(self.full);
        let failure = Mutex::new(None);
        std::thread::scope(|scope| {
            for _ in 0..UPLOADERS {
                scope.spawn(|| loop {
                    let next = full.lock().unwrap().recv();
                    let Ok(pack) = next else { return };
                    // After a failure, keep draining so that the workers can end.
                    if failure.lock().unwrap().is_some() {
                        continue;
                    }
                    match engine.put_pack(&pack, Some(Duration::from_secs(120))) {
                        Ok(()) => engine.remember(pack.0, pack.1),
                        Err(e) => {
                            self.scan.fail(e.to_string());
                            *failure.lock().unwrap() = Some(e.to_string());
                        }
                    }
                });
            }
        });
        let mut inodes = Vec::new();
        let mut rest = Vec::new();
        for worker in self.workers {
            let (part, pack) = worker.join().map_err(|_| "import worker failed")?;
            inodes.extend(part);
            rest.extend(pack);
        }
        if let Some(error) = self.scan.work.lock().unwrap().error.take() {
            return Err(error);
        }
        // Count only names inside the imported tree.
        let links: HashMap<u64, u32> = self.scan.linked.lock().unwrap().values().copied().collect();
        if !links.is_empty() {
            for (ino, inode) in &mut inodes {
                inode.nlink = links.get(ino).copied().unwrap_or(inode.nlink);
            }
        }
        inodes.sort_unstable_by_key(|(ino, _)| *ino);
        let next = self.scan.next.load(Ordering::Relaxed);
        let inodes: OrdMap<u64, Arc<Inode>> = inodes.into_iter().map(|(i, n)| (i, Arc::new(n))).collect();
        Ok((Tree { inodes, next }, rest))
    }
}

impl Scan {
    fn inode(&self, meta: &fs::Metadata) -> Inode {
        let (uid, gid) = self.owner.unwrap_or((meta.uid(), meta.gid()));
        let mut inode = Inode::new(meta.mode(), uid, gid);
        inode.rdev = meta.rdev() as u32;
        inode.mtime = meta.mtime().saturating_mul(1_000_000_000).saturating_add(meta.mtime_nsec());
        inode.ctime = inode.mtime;
        inode
    }

    fn fail(&self, error: String) {
        let mut work = self.work.lock().unwrap();
        work.error.get_or_insert(error);
        self.ready.notify_all();
    }

    fn run(&self, send: SyncSender<Pack>, ids: Arc<PackIds>) -> (Vec<(u64, Inode)>, Option<Pack>) {
        let mut done = Vec::new();
        let mut packer = Packer::new(ids);
        let mut buffer = vec![0u8; CHUNK];
        loop {
            let item = {
                let mut work = self.work.lock().unwrap();
                loop {
                    if work.error.is_some() {
                        return (done, None);
                    }
                    if let Some(next) = work.items.pop() {
                        work.active += 1;
                        break next;
                    }
                    if work.active == 0 {
                        return (done, packer.finish());
                    }
                    work = self.ready.wait(work).unwrap();
                }
            };
            let result = match item {
                Item::Directory(found) => self.directory(found, &mut done),
                Item::Files(files) => files.into_iter().try_for_each(|(ino, path, mut inode)| {
                    self.file(&path, &mut inode, &mut packer, &mut buffer, &send)?;
                    done.push((ino, inode));
                    Ok(())
                }),
            };
            let mut work = self.work.lock().unwrap();
            work.active -= 1;
            if let Err(e) = result {
                work.error.get_or_insert(e);
            }
            if work.active == 0 || work.error.is_some() {
                self.ready.notify_all();
            }
        }
    }

    fn push(&self, item: Item) {
        self.work.lock().unwrap().items.push(item);
        self.ready.notify_one();
    }

    fn directory(&self, (dir, path, mut inode): Found, done: &mut Vec<(u64, Inode)>) -> Result<(), String> {
        let path = &path;
        let mut names = Vec::new();
        let mut files = Vec::new();
        for entry in fs::read_dir(path).map_err(|e| describe(path, e))? {
            let entry = entry.map_err(|e| describe(path, e))?;
            let child = entry.path();
            let meta = entry.metadata().map_err(|e| describe(&child, e))?;
            let name: Name = Arc::from(entry.file_name().as_bytes());
            if !meta.is_dir() && meta.nlink() > 1 {
                let mut linked = self.linked.lock().unwrap();
                if let Some((ino, links)) = linked.get_mut(&(meta.dev(), meta.ino())) {
                    *links += 1;
                    names.push((name, *ino));
                    continue;
                }
                let ino = self.next.fetch_add(1, Ordering::Relaxed);
                linked.insert((meta.dev(), meta.ino()), (ino, 1));
                names.push((name, ino));
                files.push((ino, child, self.inode(&meta)));
                continue;
            }
            if files.len() >= BATCH {
                self.push(Item::Files(std::mem::take(&mut files)));
            }
            let ino = self.next.fetch_add(1, Ordering::Relaxed);
            names.push((name, ino));
            if meta.is_dir() {
                inode.nlink += 1;
                self.push(Item::Directory((ino, child, self.inode(&meta))));
            } else {
                files.push((ino, child, self.inode(&meta)));
            }
        }
        *inode.entries_mut().expect("directory") = names.into_iter().collect();
        done.push((dir, inode));
        if !files.is_empty() {
            self.push(Item::Files(files));
        }
        Ok(())
    }

    fn file(
        &self,
        path: &Path,
        inode: &mut Inode,
        packer: &mut Packer,
        buffer: &mut [u8],
        send: &SyncSender<Pack>,
    ) -> Result<(), String> {
        match &mut inode.body {
            Body::Link(target) => {
                let link = fs::read_link(path).map_err(|e| describe(path, e))?;
                *target = Arc::from(link.into_os_string().into_vec());
                inode.size = target.len() as u64;
            }
            Body::File(chunks) => {
                let mut file = File::open(path).map_err(|e| describe(path, e))?;
                for index in 0.. {
                    let mut len = 0;
                    while len < buffer.len() {
                        match file.read(&mut buffer[len..]) {
                            Ok(0) => break,
                            Ok(n) => len += n,
                            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                            Err(e) => return Err(describe(path, e)),
                        }
                    }
                    if len > 0 {
                        let (loc, full) = packer.add(&buffer[..len]);
                        chunks.set(index, Chunk::Stored(loc));
                        inode.size += len as u64;
                        if let Some(pack) = full {
                            send.send(pack).map_err(|_| "import was cancelled")?;
                        }
                    }
                    if len < buffer.len() {
                        break;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}
