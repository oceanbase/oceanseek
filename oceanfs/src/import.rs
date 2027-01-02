//! Import a read-only Unix tree into an unpublished volume. Each statement
//! may commit independently: a partial tree has no workspace name.
use crate::{
    namespace::{DIRECTORY, REGULAR, SYMLINK},
    volume::{ROOT, Volume},
};
use anyhow::{Context, Result, bail, ensure};
use mysql_async::{Conn, Value, prelude::Queryable};
use std::{
    collections::VecDeque,
    fs::{self, File, Metadata},
    io::Read,
    os::unix::{ffi::OsStringExt, fs::MetadataExt},
    path::{Path, PathBuf},
};

pub(crate) mod direct;

const MAX_ROWS: usize = 256;
const MAX_BYTES: usize = 1024 * 1024;

#[derive(Default)]
struct Batch {
    files: Vec<[Value; 7]>,
    entries: Vec<[Value; 4]>,
    bytes: usize,
}

impl Batch {
    async fn flush(&mut self, db: &mut Conn, database: &str) -> Result<()> {
        insert(
            db,
            database,
            "files",
            "(id,parent_id,mode,size,mtime_ns,ctime_ns,content)",
            &mut self.files,
        )
        .await?;
        insert(
            db,
            database,
            "entries",
            "(parent_id,name,file_id,kind)",
            &mut self.entries,
        )
        .await?;
        self.bytes = 0;
        Ok(())
    }
}

async fn insert<const N: usize>(
    db: &mut Conn,
    database: &str,
    table: &str,
    columns: &str,
    values: &mut Vec<[Value; N]>,
) -> Result<()> {
    if values.is_empty() {
        return Ok(());
    }
    let row = format!("({})", ["?"; N].join(","));
    let count = values.len();
    let rows = vec![row.as_str(); count].join(",");
    db.exec_drop(
        format!("INSERT INTO {database}.{table} {columns} VALUES {rows}"),
        std::mem::take(values).into_flattened(),
    )
    .await?;
    ensure!(
        db.affected_rows() == count as u64,
        "incomplete {table} batch"
    );
    Ok(())
}

fn nanos(seconds: i64, fraction: i64) -> Result<i64> {
    Ok((i128::from(seconds) * 1_000_000_000 + i128::from(fraction)).try_into()?)
}

fn file_row(
    id: u64,
    parent: u64,
    meta: &Metadata,
    size: u64,
    content: Option<Vec<u8>>,
) -> Result<[Value; 7]> {
    Ok([
        id.into(),
        meta.is_dir().then_some(parent).into(),
        (meta.mode() as u16).into(),
        size.into(),
        nanos(meta.mtime(), meta.mtime_nsec())?.into(),
        nanos(meta.ctime(), meta.ctime_nsec())?.into(),
        content.into(),
    ])
}

/// Directories use NULL. Empty files and the seed for a streamed LOB use
/// a non-NULL, zero-length binary value.
struct Payload {
    kind: u8,
    size: u64,
    content: Option<Vec<u8>>,
    stream: Option<File>,
}

impl Payload {
    fn read(path: &Path, meta: &Metadata) -> Result<Self> {
        let mut stream = None;
        let (kind, size, content) = if meta.is_dir() {
            (DIRECTORY, 0, None)
        } else if meta.is_symlink() {
            let bytes = fs::read_link(path)?.into_os_string().into_vec();
            (SYMLINK, bytes.len() as u64, Some(bytes))
        } else if meta.is_file() {
            let mut file = File::open(path)?;
            let mut bytes = Vec::new();
            if meta.len() > MAX_BYTES as u64 {
                stream = Some(file);
            } else {
                bytes.resize(meta.len() as usize, 0);
                file.read_exact(&mut bytes)?;
                ensure!(file.metadata()?.len() == meta.len(), "file changed");
            }
            (REGULAR, meta.len(), Some(bytes))
        } else {
            bail!("unsupported file type");
        };
        Ok(Self {
            kind,
            size,
            content,
            stream,
        })
    }
}

async fn append(db: &mut Conn, database: &str, id: u64, file: &mut File, size: u64) -> Result<()> {
    let sql =
        format!("UPDATE {database}.files SET content=LOB_WRITEAPPEND(content,?,?) WHERE id=?");
    let mut remaining = size;
    while remaining > 0 {
        let len = remaining.min(MAX_BYTES as u64);
        let mut bytes = vec![0; len as usize];
        file.read_exact(&mut bytes)?;
        db.exec_drop(&sql, (len, bytes, id)).await?;
        remaining -= len;
    }
    let stored: Option<u64> = db
        .exec_first(
            format!("SELECT OCTET_LENGTH(content) FROM {database}.files WHERE id=?"),
            (id,),
        )
        .await?;
    ensure!(stored == Some(size), "incomplete LOB for file {id}");
    Ok(())
}

struct Node {
    parent: u64,
    id: u64,
    name: Vec<u8>,
    path: PathBuf,
    meta: Metadata,
    payload: Payload,
}

// Breadth first, with siblings sorted by raw bytes. Both files.id and
// entries.(parent_id, name) are strictly increasing, even across empty dirs.
fn walk(root: &Path) -> impl Iterator<Item = Result<Node>> {
    let mut pending = VecDeque::from([(ROOT, root.to_owned())]);
    let mut siblings = Vec::<fs::DirEntry>::new().into_iter();
    let mut parent = ROOT;
    let mut id = ROOT;
    let mut next = move || -> Result<Option<Node>> {
        let child = loop {
            if let Some(child) = siblings.next() {
                break child;
            }
            let Some((dir, path)) = pending.pop_front() else {
                return Ok(None);
            };
            parent = dir;
            let mut children = fs::read_dir(&path)
                .and_then(|entries| entries.collect::<std::io::Result<Vec<_>>>())
                .with_context(|| format!("reading {}", path.display()))?;
            children.sort_by_cached_key(|child| child.file_name());
            siblings = children.into_iter();
        };
        id += 1;
        let path = child.path();
        let meta = child.metadata()?;
        let name = child.file_name().into_vec();
        ensure!(name.len() <= 255, "name too long: {}", path.display());
        let payload =
            Payload::read(&path, &meta).with_context(|| format!("reading {}", path.display()))?;
        if payload.kind == DIRECTORY {
            pending.push_back((id, path.clone()));
        }
        Ok(Some(Node {
            parent,
            id,
            name,
            path,
            meta,
            payload,
        }))
    };
    std::iter::from_fn(move || next().transpose())
}

pub(crate) async fn load(db: &mut Conn, volume: Volume, root: &Path) -> Result<()> {
    let database = volume.database();
    let mut batch = Batch::default();
    let meta = root.symlink_metadata()?;
    ensure!(meta.is_dir(), "import root must be a directory");
    batch.files.push(file_row(ROOT, ROOT, &meta, 0, None)?);
    for node in walk(root) {
        let Node {
            id,
            parent,
            name,
            path,
            meta,
            payload,
        } = node?;
        let Payload {
            kind,
            size,
            content,
            stream,
        } = payload;
        let bytes = name.len() + content.as_ref().map_or(0, Vec::len);
        if batch.files.len() >= MAX_ROWS || batch.bytes + bytes > MAX_BYTES {
            batch.flush(db, &database).await?;
        }
        batch
            .files
            .push(file_row(id, parent, &meta, size, content)?);
        batch
            .entries
            .push([Value::from(parent), name.into(), id.into(), kind.into()]);
        batch.bytes += bytes;
        if let Some(mut file) = stream {
            batch.flush(db, &database).await?;
            append(db, &database, id, &mut file, size)
                .await
                .with_context(|| format!("appending {}", path.display()))?;
            ensure!(
                file.metadata()?.len() == size,
                "file changed: {}",
                path.display()
            );
        }
    }
    batch.flush(db, &database).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguish_directories_empty_files_and_dangling_links() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let read = |path: &Path| Payload::read(path, &path.symlink_metadata()?);
        assert!(read(dir.path())?.content.is_none());
        let file = dir.path().join("zero");
        fs::write(&file, [])?;
        assert_eq!(read(&file)?.content, Some(vec![]));
        let link = dir.path().join("link");
        std::os::unix::fs::symlink("../absent", &link)?;
        assert_eq!(read(&link)?.content, Some(b"../absent".to_vec()));
        Ok(())
    }

    #[test]
    fn large_payload_starts_at_byte_zero_and_short_reads_fail() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("file");
        fs::write(&path, vec![0xff; MAX_BYTES])?;
        let meta = path.metadata()?;
        assert_eq!(
            Payload::read(&path, &meta)?.content.unwrap().len(),
            MAX_BYTES
        );
        File::options()
            .write(true)
            .open(&path)?
            .set_len(MAX_BYTES as u64 + 1)?;
        let large = Payload::read(&path, &path.metadata()?)?;
        assert_eq!(large.content, Some(vec![]));
        let mut first = [0];
        large.stream.unwrap().read_exact(&mut first)?;
        assert_eq!(first, [0xff]);
        fs::write(&path, [])?;
        assert!(Payload::read(&path, &meta).is_err());
        Ok(())
    }
}
