//! Bulk load of a local directory into a new branch.
//!
//! Files are cut into chunks, chunks are packed into 1 MiB objects, and several
//! workers read, compress and insert objects at the same time. The branch gets its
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
use std::sync::Arc;

const WORKERS: usize = 8;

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

/// Returns the branch id and its image.
pub fn import(db: &Arc<Db>, cache: &Cache, src: &Path, name: &[u8]) -> Res<(u64, Tree)> {
    let (nodes, files) = scan(src)?;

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

    let branch = db.new_branch()?;
    let result = (|| {
        let next = AtomicUsize::new(0);
        let abort = AtomicBool::new(false);
        let work = || -> Res<Vec<(u64, u32, ObjRef)>> {
            let mut out = Vec::new();
            let mut open: Option<(usize, File)> = None;
            let mut buf = Vec::with_capacity(OBJECT);
            loop {
                let i = next.fetch_add(1, Relaxed);
                let Some(parts) = objects.get(i).filter(|_| !abort.load(Relaxed)) else { return Ok(out) };
                buf.clear();
                for p in parts {
                    let (ino, path) = &files[p.file];
                    if open.as_ref().is_none_or(|(f, _)| *f != p.file) {
                        open = Some((p.file, File::open(path).map_err(|e| at(path, e))?));
                    }
                    let start = buf.len();
                    buf.resize(start + p.len, 0);
                    let f = &open.as_ref().unwrap().1;
                    f.read_exact_at(&mut buf[start..], p.off)
                        .map_err(|e| at(path, format!("changed during import: {e}")))?;
                    let r = ObjRef { branch, id: i as u64 + 1, off: start as u32, len: p.len as u32 };
                    out.push((*ino, (p.off / CHUNK as u64) as u32, r));
                }
                db.put_object(branch, i as u64 + 1, 1, &pack(&buf))?;
                let data = std::mem::replace(&mut buf, Vec::with_capacity(OBJECT));
                cache.put((branch, i as u64 + 1), Arc::new(data));
            }
        };
        let done: Vec<_> = std::thread::scope(|s| {
            let ws: Vec<_> = (0..WORKERS.min(objects.len()))
                .map(|_| s.spawn(|| work().inspect_err(|_| abort.store(true, Relaxed))))
                .collect();
            ws.into_iter().map(|w| w.join().unwrap()).collect::<Res<_>>()
        })?;
        let mut nodes = nodes;
        for (ino, idx, r) in done.into_iter().flat_map(|v: Vec<_>| v) {
            nodes[ino as usize - 1].chunks.insert(idx, Chunk::Obj(r));
        }
        let mut tree = Tree::default();
        for (i, n) in nodes.into_iter().enumerate() {
            tree.insert(i as u64 + 1, n);
        }
        db.publish(branch, &tree.encode_all(), name)?;
        Ok(tree)
    })();
    match result {
        Ok(tree) => Ok((branch, tree)),
        Err(e) => {
            let _ = db.erase(branch);
            Err(e)
        }
    }
}
