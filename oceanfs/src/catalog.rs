use crate::volume::Volume;
use mysql_async::{Result, prelude::Queryable};
use std::str::FromStr;

/// Logical name, bound as a value in SQL. Physical names come only from Volume.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Workspace(String);

impl FromStr for Workspace {
    type Err = &'static str;

    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        if name.is_empty() || name.len() > 255 || name.contains('\0') {
            return Err("workspace must contain 1 to 255 UTF-8 bytes without NUL");
        }
        Ok(Self(name.to_owned()))
    }
}

impl Workspace {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub(crate) async fn initialize(db: &mut impl Queryable) -> Result<()> {
    db.query_drop("CREATE DATABASE IF NOT EXISTS oceanfs_catalog")
        .await?;
    db.query_drop(
        "CREATE TABLE IF NOT EXISTS oceanfs_catalog.volumes (
        volume_id BINARY(16) PRIMARY KEY,
        workspace VARBINARY(255) UNIQUE,
        source_id BINARY(16) NULL,
        store_id BINARY(16) NULL,
        shared_layer BIGINT UNSIGNED NULL,
        head_layer BIGINT UNSIGNED NULL,
        retired_at TIMESTAMP(6) NULL DEFAULT NULL,
        created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
    )",
    )
    .await
}

// Only imports allocate a database. source_id remains nullable for
// recovery of unfinished forks created by earlier releases.
pub(crate) async fn register(db: &mut impl Queryable, store: Volume) -> Result<()> {
    db.exec_drop(
        "INSERT INTO oceanfs_catalog.volumes (volume_id) VALUES (?)",
        (store.0.as_slice(),),
    )
    .await
}

pub async fn resolve(db: &mut impl Queryable, name: &Workspace) -> Result<Option<Volume>> {
    let id: Option<[u8; 16]> = db
        .exec_first(
            "SELECT volume_id FROM oceanfs_catalog.volumes WHERE workspace = ?",
            (name.as_str(),),
        )
        .await?;
    Ok(id.map(Volume))
}

/// A new tenant has no catalog until the first import. Listing is read-only.
pub async fn published(db: &mut impl Queryable) -> Result<Vec<(String, Volume)>> {
    match db
        .query_map(
            "SELECT workspace,volume_id FROM oceanfs_catalog.volumes
                    WHERE workspace IS NOT NULL ORDER BY workspace",
            |(name, id)| (name, Volume(id)),
        )
        .await
    {
        Err(mysql_async::Error::Server(e)) if matches!(e.code, 1049 | 1146) => Ok(Vec::new()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_limit_is_in_bytes() {
        for invalid in ["", "a\0b", &"界".repeat(86)] {
            assert!(invalid.parse::<Workspace>().is_err());
        }
        assert_eq!(
            "界".repeat(85).parse::<Workspace>().unwrap().as_str().len(),
            255
        );
    }
}
