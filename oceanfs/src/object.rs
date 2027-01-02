//! A file, directory or symlink is identified by its ID within a volume.
//! Renaming it never changes that ID. Only explicit reads fetch content.
#[cfg(target_os = "linux")]
mod edit;
use crate::layer::View;
#[cfg(target_os = "linux")]
pub(crate) use edit::{Edit, Mtime};
use mysql_async::{Result, prelude::Queryable};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Attributes {
    pub mode: u16,
    pub size: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Metadata {
    pub id: u64,
    pub attr: Attributes,
}

#[cfg(target_os = "linux")]
pub(crate) const SMALL_FILE: u32 = 4096;
#[cfg(target_os = "linux")]
pub(crate) const SMALL_BATCH: usize = 16;
#[cfg(target_os = "linux")]
pub(crate) type Contents = Vec<(u64, bytes::Bytes)>;

type AttributeRow = (u16, u64, i64, i64);

impl From<AttributeRow> for Attributes {
    fn from((mode, size, mtime_ns, ctime_ns): AttributeRow) -> Self {
        Self {
            mode,
            size,
            mtime_ns,
            ctime_ns,
        }
    }
}

impl From<(u64, u16, u64, i64, i64)> for Metadata {
    fn from((id, mode, size, mtime, ctime): (u64, u16, u64, i64, i64)) -> Self {
        Self {
            id,
            attr: (mode, size, mtime, ctime).into(),
        }
    }
}

/// A volume-local identity. Constructing it neither queries nor pins the inode.
/// The session owns live references. IDs may be reused after a remount.
#[derive(Clone, Copy)]
pub struct Object {
    view: View,
    id: u64,
}

#[cfg(target_os = "linux")]
impl View {
    pub fn object(self, id: u64) -> Object {
        Object { view: self, id }
    }

    /// Recheck the size in SQL in case a sibling grew after enumeration.
    #[cfg(target_os = "linux")]
    pub(crate) async fn read_small(
        self,
        db: &mut impl Queryable,
        ids: Vec<u64>,
    ) -> Result<Contents> {
        let keys = vec!["?"; ids.len()].join(",");
        let sql = format!(
            "SELECT id,content FROM {} f WHERE id IN ({keys})
             AND size <= {SMALL_FILE} AND content IS NOT NULL",
            self.files()
        );
        db.exec_map(sql, ids, |(id, bytes): (u64, Vec<u8>)| (id, bytes.into()))
            .await
    }
}

impl Object {
    pub async fn stat(self, db: &mut impl Queryable) -> Result<Option<Metadata>> {
        let id = self.id;
        let sql = format!(
            "SELECT mode,size,mtime_ns,ctime_ns FROM {} f WHERE id=?",
            self.view.attributes()
        );
        let row: Option<AttributeRow> = db.exec_first(sql, (id,)).await?;
        Ok(row.map(|attr| Metadata {
            id,
            attr: attr.into(),
        }))
    }

    // The immutable reader can prove it received the entire object even
    // when the caller requested exactly its length. Use the same snapshot
    // as the LOB slice, without a separate stat or an extra byte of data.
    #[cfg(target_os = "linux")]
    pub(crate) async fn read_prefix(
        self,
        db: &mut impl Queryable,
        size: u32,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        let sql = format!(
            "SELECT size,SUBSTR(content,1,?) FROM {} f WHERE id=? AND content IS NOT NULL",
            self.view.files()
        );
        db.exec_first(sql, (size, self.id)).await
    }

    pub async fn read(
        self,
        db: &mut impl Queryable,
        offset: u64,
        size: u32,
    ) -> Result<Option<Vec<u8>>> {
        // Linux file offsets are signed. No valid file extends beyond this range.
        if offset >= i64::MAX as u64 || size == 0 {
            return Ok(Some(Vec::new()));
        }
        let sql = format!(
            "SELECT SUBSTR(content,?,?) FROM {} f WHERE id=? AND content IS NOT NULL",
            self.view.files()
        );
        db.exec_first(sql, (offset + 1, size, self.id)).await
    }
}
