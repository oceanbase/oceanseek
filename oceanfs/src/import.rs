//! Bulk load of a local directory into a new branch.
//!
//! Files are cut into chunks and chunks are packed into 1 MiB objects. Some threads read
//! and compress them while others insert them. The branch gets its
//! name in the transaction that writes its metadata, so a failed import is never visible.

use crate::branch::{now, OBJECT};
use crate::db::{Cache, Db, Error, Res};
use crate::tree::{pack, Chunk, Kind, Node, ObjRef, Tree, CHUNK, ROOT};
use std::collections::HashMap;
use std::fs::{File, Metadata};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, Mutex, OnceLock};

const PACKERS: usize = 4;
const SENDERS: usize = 8;
/// Objects read ahead of the senders.
const QUEUE: usize = 32;

/// `len` bytes at `off` of file `file`, always within one chunk.
struct Part {
    file: usize,
    off: u64,
    len: usize,
}

fn at(path: &Path, e: impl std::fmt::Display) -> Error {
    format!("{}: {e}", path.display()).into()
}

fn node(path: &Path, m: &Metadata) -> Res<Node> {
    let t = m.file_type();
    let kind = match () {
        _ if t.is_file() => Kind::File,
        _ if t.is_dir() => Kind::Dir,
        _ if t.is_symlink() => Kind::Symlink,
        _ if t.is_fifo() => Kind::Fifo,
        _ if t.is_socket() => Kind::Socket,
        _ if t.is_char_device() => Kind::Char,
        _ => Kind::Block,
    };
    let mut n = Node::new(kind, m.mode() as u16 & 0o7777, m.uid(), m.gid(), now());
    n.atime = m.atime() * 1_000_000_000 + m.atime_nsec();
    n.mtime = m.mtime() * 1_000_000_000 + m.mtime_nsec();
    n.rdev = m.rdev() as u32;
    match kind {
        Kind::File => n.size = m.len(),
        Kind::Symlink => {
            n.target = Arc::from(std::fs::read_link(path).map_err(|e| at(path, e))?.as_os_str().as_bytes());
            n.size = n.target.len() as u64;
        }
        _ => {}
    }
    Ok(n)
}

/// Inode number and source path of a file whose contents have to be read.
type Source = (u64, PathBuf);

/// Read the directory structure. Returns nodes by position (inode number - 1) and
/// the regular files that have contents.
fn scan(root: &Path) -> Res<(Vec<Node>, Vec<Source>)> {
    let m = std::fs::metadata(root).map_err(|e| at(root, e))?;
    if !m.is_dir() {
        return Err(at(root, "not a directory"));
    }
    let mut nodes = vec![node(root, &m)?];
    let mut files = Vec::new();
    let mut links: HashMap<(u64, u64), u64> = HashMap::new();
    let mut todo = vec![(root.to_path_buf(), ROOT)];
    while let Some((dir, ino)) = todo.pop() {
        for e in std::fs::read_dir(&dir).map_err(|e| at(&dir, e))? {
            let e = e.map_err(|e| at(&dir, e))?;
            let path = e.path();
            let m = e.metadata().map_err(|e| at(&path, e))?;
            let name = Arc::from(e.file_name().as_bytes());
            let id = (m.dev(), m.ino());
            if !m.is_dir() && m.nlink() > 1 {
                if let Some(first) = links.get(&id) {
                    nodes[*first as usize - 1].nlink += 1;
                    nodes[ino as usize - 1].children.insert(name, *first);
                    continue;
                }
            }
            let mut n = node(&path, &m)?;
            n.parent = ino;
            nodes.push(n);
            let child = nodes.len() as u64;
            let parent = &mut nodes[ino as usize - 1];
            parent.children.insert(name, child);
            if m.is_dir() {
                parent.nlink += 1;
                todo.push((path, child));
            } else {
                if m.nlink() > 1 {
                    links.insert(id, child);
                }
                if m.is_file() && m.len() > 0 {
                    files.push((child, path));
                }
            }
        }
    }
    Ok((nodes, files))
}

/// Cut the files into chunks and assign them to objects.
fn plan(nodes: &[Node], files: &[Source]) -> Vec<Vec<Part>> {
    let mut objects: Vec<Vec<Part>> = Vec::new();
    let mut room = 0;
    for (file, (ino, _)) in files.iter().enumerate() {
        let size = nodes[*ino as usize - 1].size;
        let mut off = 0;
        while off < size {
            let len = CHUNK.min((size - off) as usize);
            if len > room {
                objects.push(Vec::new());
                room = OBJECT;
            }
            room -= len;
            objects.last_mut().unwrap().push(Part { file, off, len });
            off += len as u64;
        }
    }
    objects
}

fn read(parts: &[Part], files: &[Source]) -> Res<Vec<u8>> {
    let mut buf = Vec::with_capacity(OBJECT);
    let mut open: Option<(usize, File)> = None;
    for p in parts {
        let path = &files[p.file].1;
        if open.as_ref().is_none_or(|(f, _)| *f != p.file) {
            open = Some((p.file, File::open(path).map_err(|e| at(path, e))?));
        }
        let start = buf.len();
        buf.resize(start + p.len, 0);
        let f = &open.as_ref().unwrap().1;
        f.read_exact_at(&mut buf[start..], p.off).map_err(|e| at(path, format!("changed during import: {e}")))?;
    }
    Ok(buf)
}

/// Store everything below `src` and return its image. `branch` is filled in by another
/// thread, with `None` if there will be no branch.
fn load(db: &Db, cache: &Cache, src: &Path, branch: &OnceLock<Option<u64>>) -> Res<Tree> {
    let (mut nodes, files) = scan(src)?;
    let objects = plan(&nodes, &files);
    let next = AtomicUsize::new(0);
    let abort = AtomicBool::new(false);
    let (tx, rx) = sync_channel::<(u64, Vec<u8>, Vec<u8>)>(QUEUE);
    let rx = Mutex::new(rx);

    let pack_all = |tx: SyncSender<_>| -> Res<()> {
        loop {
            let i = next.fetch_add(1, Relaxed);
            let Some(parts) = objects.get(i).filter(|_| !abort.load(Relaxed)) else { return Ok(()) };
            let raw = read(parts, &files)?;
            let stored = pack(&raw);
            tx.send((i as u64 + 1, raw, stored)).unwrap(); // the receiver outlives us
        }
    };
    let send_all = || -> Res<()> {
        let branch = *branch.wait();
        let mut result = Ok(());
        loop {
            // After a failure keep emptying the queue, or the packers could wait forever.
            let Ok((id, raw, stored)) = rx.lock().unwrap().recv() else { return result };
            if abort.load(Relaxed) {
                continue;
            }
            match branch.map(|b| db.put_object(b, id, 1, &stored).map(|_| b)) {
                Some(Ok(b)) => cache.put((b, id), Arc::new(raw)),
                failed => {
                    abort.store(true, Relaxed);
                    result = failed.map_or(Ok(()), |r| r.map(|_| ()));
                }
            }
        }
    };
    std::thread::scope(|s| {
        let mut all = Vec::new();
        for _ in 0..PACKERS.min(objects.len()) {
            let tx = tx.clone();
            all.push(s.spawn(|| pack_all(tx).inspect_err(|_| abort.store(true, Relaxed))));
        }
        drop(tx);
        for _ in 0..SENDERS.min(objects.len()) {
            all.push(s.spawn(send_all));
        }
        all.into_iter().try_for_each(|t| t.join().unwrap())
    })?;

    let branch = branch.wait().unwrap_or(0);
    for (i, parts) in objects.iter().enumerate() {
        let mut off = 0;
        for p in parts {
            let r = ObjRef { branch, id: i as u64 + 1, off, len: p.len as u32 };
            let ino = files[p.file].0;
            nodes[ino as usize - 1].chunks.insert((p.off / CHUNK as u64) as u32, Chunk::Obj(r));
            off += r.len;
        }
    }
    let mut tree = Tree::default();
    for (i, n) in nodes.into_iter().enumerate() {
        tree.insert(i as u64 + 1, n);
    }
    Ok(tree)
}

/// Returns the branch id and its image, or `None` if the name is taken.
///
/// On first use the tables have to be created, which takes longer than anything else here.
/// Meanwhile the files are read and compressed.
pub fn import(db: &Arc<Db>, cache: &Cache, src: &Path, name: &[u8], connections: usize) -> Res<Option<(u64, Tree)>> {
    let branch = OnceLock::new();
    std::thread::scope(|s| {
        let reserved = s.spawn(|| {
            let r = db.ensure_schema(connections).and_then(|_| db.new_branch(name));
            let _ = branch.set(r.as_ref().ok().copied().flatten());
            r
        });
        let journal = s.spawn(|| match branch.wait() {
            Some(_) => {
                db.rehearse_fork(); // likely to come next
                db.ensure_journal()
            }
            None => Ok(()),
        });
        let tree = load(db, cache, src, &branch);
        let Some(id) = reserved.join().unwrap()? else { return Ok(None) };
        let journal = journal.join().unwrap();
        let done = tree.and_then(|t| journal.and_then(|_| db.publish(id, &t.encode_all(), name)).map(|_| t));
        match done {
            Ok(tree) => Ok(Some((id, tree))),
            Err(e) => {
                let _ = db.erase(id);
                Err(e)
            }
        }
    })
}
