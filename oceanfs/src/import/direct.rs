//! Full Direct Load into two fresh, unpublished tables. One tree walk
//! feeds both primary keys in order through bounded LOCAL streams.
use super::{MAX_BYTES, ROOT, Volume, nanos, walk};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use mysql_async::{Conn, prelude::Queryable};
use std::{
    fs::Metadata,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};
use tokio::sync::mpsc;

// Reserve space for separators, decimal metadata and the line terminator.
const MAX_FIELD: usize = 64 * 1024 * 1024 - 256;

fn escape(out: &mut Vec<u8>, input: &[u8]) {
    let mut start = 0;
    for (i, byte) in input.iter().enumerate() {
        let code = match byte {
            b'\\' => b'\\',
            b'\t' => b't',
            b'\n' => b'n',
            b'\r' => b'r',
            0 => b'0',
            _ => continue,
        };
        out.extend_from_slice(&input[start..i]);
        out.extend_from_slice(&[b'\\', code]);
        start = i + 1;
    }
    out.extend_from_slice(&input[start..]);
}

fn attributes(out: &mut Vec<u8>, id: u64, parent: u64, meta: &Metadata, size: u64) -> Result<()> {
    // A trailing empty field can be parsed as a missing column. End with id.
    let mtime = nanos(meta.mtime(), meta.mtime_nsec())?;
    let ctime = nanos(meta.ctime(), meta.ctime_nsec())?;
    if meta.is_dir() {
        write!(out, "\t{parent}")?;
    } else {
        out.extend_from_slice(b"\t\\N");
    }
    writeln!(
        out,
        "\t{}\t{size}\t{mtime}\t{ctime}\t{id}",
        meta.mode() as u16
    )?;
    Ok(())
}

fn send(tx: &mpsc::Sender<Bytes>, out: &mut Vec<u8>) -> Result<()> {
    if !out.is_empty() {
        tx.blocking_send(std::mem::take(out).into())
            .context("direct load stopped")?;
    }
    Ok(())
}

fn encode(root: &Path, data: mpsc::Sender<Bytes>, index: mpsc::Sender<Bytes>) -> Result<u64> {
    let mut entries = Vec::new();
    let mut files = b"\\N".to_vec();
    attributes(&mut files, ROOT, ROOT, &root.symlink_metadata()?, 0)?;
    let mut id = ROOT;
    let mut buf = vec![0; MAX_BYTES / 4];
    for node in walk(root) {
        let node = node?;
        id = node.id;
        let parent = node.parent;
        let kind = node.payload.kind;
        if let Some(bytes) = node.payload.content {
            escape(&mut files, &bytes);
        } else {
            files.extend_from_slice(b"\\N");
        }
        if let Some(mut file) = node.payload.stream {
            let meta = &node.meta;
            let path = &node.path;
            ensure!(
                meta.len() <= MAX_FIELD as u64,
                "direct load row too large: {}. Use ordinary import",
                path.display()
            );
            let mut remaining = meta.len();
            let mut encoded = 0;
            while remaining > 0 {
                let len = remaining.min(buf.len() as u64) as usize;
                file.read_exact(&mut buf[..len])?;
                remaining -= len as u64;
                let start = files.len();
                escape(&mut files, &buf[..len]);
                encoded += files.len() - start;
                // OceanSeek's direct parser buffers one record (64 MiB).
                ensure!(
                    encoded <= MAX_FIELD,
                    "direct load row too large: {}. Use ordinary import",
                    path.display()
                );
                if files.len() >= MAX_BYTES {
                    send(&data, &mut files)?;
                }
            }
            ensure!(
                file.metadata()?.len() == meta.len(),
                "file changed: {}",
                path.display()
            );
        }
        attributes(&mut files, id, parent, &node.meta, node.payload.size)?;
        if files.len() >= MAX_BYTES {
            send(&data, &mut files)?;
        }
        write!(entries, "{parent}\t")?;
        escape(&mut entries, &node.name);
        writeln!(entries, "\t{id}\t{kind}")?;
        if entries.len() >= MAX_BYTES {
            send(&index, &mut entries)?;
        }
    }
    send(&data, &mut files)?;
    send(&index, &mut entries)?;
    Ok(id)
}

async fn load_table(
    db: &mut Conn,
    table: &str,
    columns: &str,
    mut rx: mpsc::Receiver<Bytes>,
) -> Result<u64> {
    // An empty root has no entries to load.
    let Some(first) = rx.recv().await else {
        return Ok(0);
    };
    db.set_infile_handler(async move {
        Ok(stream::once(async move { Ok(first) })
            .chain(stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|bytes| (Ok(bytes), rx))
            }))
            .boxed())
    });
    db.query_drop(format!(
        r"LOAD DATA /*+ DIRECT(false,0) PARALLEL(2) QUERY_TIMEOUT(600000000) */ LOCAL INFILE 'oceanfs'
        INTO TABLE {table} CHARACTER SET binary FIELDS TERMINATED BY '\t'
        ESCAPED BY '\\' LINES TERMINATED BY '\n' ({columns})"
    ))
    .await?;
    ensure!(db.get_warnings() == 0, "direct load warnings for {table}");
    Ok(db.affected_rows())
}

pub(crate) async fn load(db: &mut Conn, volume: Volume, root: &Path) -> Result<()> {
    let name = volume.database();
    let root = root.to_owned();
    let mut index = Conn::new(db.opts().clone()).await?;
    let (files_tx, files_rx) = mpsc::channel(2);
    let (entries_tx, entries_rx) = mpsc::channel(2);
    let producer = tokio::task::spawn_blocking(move || encode(&root, files_tx, entries_tx));
    let files = format!("{name}.files");
    let entries = format!("{name}.entries");
    let (rows, links) = tokio::try_join!(
        load_table(
            db,
            &files,
            "content,parent_id,mode,size,mtime_ns,ctime_ns,id",
            files_rx
        ),
        load_table(
            &mut index,
            &entries,
            "parent_id,name,file_id,kind",
            entries_rx
        ),
    )?;
    let count = producer.await??;
    ensure!(
        rows == count && links == count - ROOT,
        "incomplete direct load"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_fields_escape_only_record_syntax() {
        let mut out = Vec::new();
        escape(&mut out, b"\0\t\n\r\\N\xff");
        assert_eq!(out, b"\\0\\t\\n\\r\\\\N\xff");
    }

    #[test]
    fn oversized_file_stops_before_streaming() -> Result<()> {
        let root = tempfile::tempdir()?;
        std::fs::File::create(root.path().join("large"))?.set_len(MAX_FIELD as u64 + 1)?;
        let (data, _files) = mpsc::channel(1);
        let (index, _entries) = mpsc::channel(1);
        let error = encode(root.path(), data, index).unwrap_err();
        assert!(error.to_string().contains("ordinary import"));
        Ok(())
    }
}
