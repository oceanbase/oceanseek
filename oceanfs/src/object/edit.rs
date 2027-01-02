//! Plan edits from locked attributes without reading the old file body.
use super::{Attributes, Metadata, Object};
use crate::fs::{Failure, Result, nanos};
use mysql_async::{Transaction, prelude::Queryable};
use nix::errno::Errno;
use std::time::SystemTime;

pub(crate) enum Mtime {
    Now,
    SpecificTime(SystemTime),
}

pub(crate) enum Edit<'a> {
    Write {
        offset: u64,
        data: &'a [u8],
    },
    Set {
        size: Option<u64>,
        mode: Option<u32>,
        mtime: Option<Mtime>,
    },
}

// A splice materializes a SQL value on the server. Bound that work independently
// of the size of files that can be appended or truncated to zero.
const MAX_SPLICE: u64 = 64 << 20;
const MAX_GAP: u64 = 16 << 20;

enum Change<'a> {
    Metadata,
    Replace(&'a [u8]),
    Append { gap: u64, data: &'a [u8] },
    Splice { offset: u64, data: &'a [u8] },
    Shrink,
}

impl<'a> Edit<'a> {
    fn plan(self, attr: &mut Attributes, now: i64) -> Result<Change<'a>> {
        let old = attr.size;
        attr.ctime_ns = now;
        let (offset, data) = match self {
            Self::Set { size, mode, mtime } => {
                if let Some(mode) = mode {
                    attr.mode = (attr.mode & 0o170000) | (mode as u16 & 0o7777);
                }
                attr.mtime_ns = match mtime {
                    Some(Mtime::SpecificTime(t)) => nanos(t)?,
                    Some(Mtime::Now) => now,
                    None if size.is_some() => now,
                    None => attr.mtime_ns,
                };
                let Some(size) = size else {
                    return Ok(Change::Metadata);
                };
                if attr.mode & 0o170000 != 0o100000 {
                    return Err(Failure(Errno::EISDIR));
                }
                attr.size = size;
                if size == old {
                    return Ok(Change::Metadata);
                }
                if size == 0 {
                    return Ok(Change::Replace(&[]));
                }
                if size < old {
                    if size > MAX_SPLICE {
                        return Err(Failure(Errno::EFBIG));
                    }
                    return Ok(Change::Shrink);
                }
                (size, &[][..])
            }
            Self::Write { offset, data } => {
                let end = offset
                    .checked_add(data.len() as u64)
                    .ok_or(Failure(Errno::EFBIG))?;
                attr.size = old.max(end);
                attr.mtime_ns = now;
                if offset == 0 && end >= old {
                    return Ok(Change::Replace(data));
                }
                (offset, data)
            }
        };
        if offset >= old {
            let gap = offset - old;
            if gap > MAX_GAP {
                return Err(Failure(Errno::EFBIG));
            }
            return Ok(Change::Append { gap, data });
        }
        if attr.size > MAX_SPLICE {
            return Err(Failure(Errno::EFBIG));
        }
        Ok(Change::Splice { offset, data })
    }
}

impl Object {
    pub(crate) async fn edit(
        self,
        tx: &mut Transaction<'_>,
        edit: Edit<'_>,
        native_append: bool,
    ) -> Result<Metadata> {
        let id = self.id;
        let table = format!("{}.files", self.view.store.database());
        let filter = self.view.write_filter();
        // The binding lock already excludes other layered writers. Plan
        // from visible attributes so a full replacement never copies a LOB.
        let sql = format!(
            "SELECT layer_id,mode,size,mtime_ns,ctime_ns FROM {} f WHERE id=?",
            self.view.attributes()
        );
        let (layer, mode, size, mtime, ctime): (u64, u16, u64, i64, i64) = tx
            .exec_first(sql, (id,))
            .await?
            .ok_or(Failure(Errno::ENOENT))?;
        let mut attr = Attributes::from((mode, size, mtime, ctime));
        let now = nanos(SystemTime::now())?.max(attr.ctime_ns.saturating_add(1));
        let change = edit.plan(&mut attr, now)?;
        if layer != self.view.head() {
            if let Change::Replace(data) = change {
                tx.exec_drop(
                    format!(
                        "INSERT INTO {table} (layer_id,id,mode,size,mtime_ns,ctime_ns,content)
                             VALUES (?,?,?,?,?,?,?)"
                    ),
                    (
                        self.view.head(),
                        id,
                        attr.mode,
                        attr.size,
                        attr.mtime_ns,
                        attr.ctime_ns,
                        data,
                    ),
                )
                .await?;
                return Ok(Metadata { id, attr });
            }
            self.view.copy_up(tx, id).await?;
        }
        change
            .apply(tx, &table, &filter, id, &attr, native_append)
            .await?;
        Ok(Metadata { id, attr })
    }
}

impl Change<'_> {
    async fn apply(
        self,
        tx: &mut Transaction<'_>,
        table: &str,
        filter: &str,
        id: u64,
        attr: &Attributes,
        native_append: bool,
    ) -> Result<()> {
        use mysql_async::Value;

        // Updating attributes separately after a splice can log the new LOB
        // a second time. Only LOB_WRITEAPPEND requires a separate assignment.
        let (content, mut params): (&str, Vec<Value>) = match self {
            Change::Metadata => ("", vec![]),
            Change::Replace(data) => ("content=?,", vec![data.into()]),
            Change::Append { gap, data } if native_append => {
                if gap != 0 {
                    let sql = format!(
                        "UPDATE {table} SET content=LOB_WRITEAPPEND(content,?,REPEAT(X'00',?)) WHERE {filter}id=?"
                    );
                    tx.exec_drop(sql, (gap, gap, id)).await?;
                }
                if !data.is_empty() {
                    let sql = format!(
                        "UPDATE {table} SET content=LOB_WRITEAPPEND(content,?,?) WHERE {filter}id=?"
                    );
                    tx.exec_drop(sql, (data.len(), data, id)).await?;
                }
                ("", vec![])
            }
            Change::Append { gap, data } => (
                "content=CONCAT(content,REPEAT(X'00',?),?),",
                vec![gap.into(), data.into()],
            ),
            Change::Shrink => ("content=SUBSTR(content,1,?),", vec![attr.size.into()]),
            Change::Splice { offset, data } => (
                "content=CONCAT(SUBSTR(content,1,?),?,SUBSTR(content,?)),",
                vec![
                    offset.into(),
                    data.into(),
                    (offset + data.len() as u64 + 1).into(),
                ],
            ),
        };
        params.extend([
            Value::from(attr.mode),
            attr.size.into(),
            attr.mtime_ns.into(),
            attr.ctime_ns.into(),
            id.into(),
        ]);
        tx.exec_drop(
            format!(
                "UPDATE {table} SET {content}mode=?,size=?,mtime_ns=?,ctime_ns=? WHERE {filter}id=?"
            ),
            params,
        )
        .await?;
        if tx.affected_rows() != 1 {
            return Err(Failure(Errno::EIO));
        }
        // SQL expressions can return NULL or a short result with a warning.
        // Verify before commit without sending the file body to the client.
        if matches!(self, Change::Shrink | Change::Splice { .. })
            || matches!(self, Change::Append { .. }) && !native_append
        {
            let length: Option<Option<u64>> = tx
                .exec_first(
                    format!("SELECT OCTET_LENGTH(content) FROM {table} WHERE {filter}id=?"),
                    (id,),
                )
                .await?;
            if length != Some(Some(attr.size)) {
                return Err(Failure(Errno::EIO));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(size: u64) -> Attributes {
        Attributes {
            mode: 0o100644,
            size,
            mtime_ns: 0,
            ctime_ns: 0,
        }
    }

    fn resize(size: u64) -> Edit<'static> {
        Edit::Set {
            size: Some(size),
            mode: None,
            mtime: None,
        }
    }

    #[test]
    fn large_lobs_allow_append_growth_and_reset_without_rebuilding() {
        let mut attr = file(MAX_SPLICE + 1);
        let write = Edit::Write {
            offset: attr.size,
            data: b"x",
        };
        assert!(matches!(
            write.plan(&mut attr, 1),
            Ok(Change::Append { gap: 0, .. })
        ));
        assert_eq!(attr.size, MAX_SPLICE + 2);
        assert!(matches!(
            resize(attr.size + 3).plan(&mut attr, 2),
            Ok(Change::Append { gap: 3, .. })
        ));
        assert!(matches!(
            resize(0).plan(&mut attr, 3),
            Ok(Change::Replace([]))
        ));
        assert_eq!(attr.size, 0);
    }

    #[test]
    fn reject_unbounded_rebuilds_and_overflow() {
        for edit in [
            Edit::Write {
                offset: 1,
                data: b"x",
            },
            Edit::Write {
                offset: u64::MAX,
                data: b"x",
            },
            resize(MAX_SPLICE + 1),
            resize(MAX_SPLICE + 2 + MAX_GAP + 1),
        ] {
            assert!(matches!(
                edit.plan(&mut file(MAX_SPLICE + 2), 1),
                Err(Failure(Errno::EFBIG))
            ));
        }
    }

    #[test]
    fn overwrites_keep_the_suffix_and_chmod_preserves_file_type() {
        let mut attr = file(12);
        let edit = Edit::Write {
            offset: 2,
            data: b"\0x",
        };
        assert!(matches!(edit.plan(&mut attr, 5), Ok(Change::Splice { .. })));
        assert_eq!(attr.size, 12);
        let chmod = Edit::Set {
            size: None,
            mode: Some(0o750),
            mtime: None,
        };
        assert!(matches!(chmod.plan(&mut attr, 6), Ok(Change::Metadata)));
        assert_eq!((attr.mode, attr.mtime_ns, attr.ctime_ns), (0o100750, 5, 6));
    }
}
