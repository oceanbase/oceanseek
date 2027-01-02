//! Import creates one physical store. Fork only publishes a logical binding.
use crate::{
    catalog::{self, Workspace},
    import, layer,
    volume::Volume,
};
use anyhow::{Context, Result, ensure};
use mysql_async::Conn;
use std::path::Path;

pub enum Import {
    Batched,
    Direct,
}

impl Workspace {
    /// Both loaders populate the immutable root of the same CoW layout.
    pub async fn import(&self, db: &mut Conn, path: &Path, method: Import) -> Result<Volume> {
        ensure!(
            path.symlink_metadata()?.is_dir(),
            "expected a directory: {}",
            path.display()
        );
        catalog::initialize(db).await?;
        layer::initialize(db).await?;
        ensure!(
            catalog::resolve(db, self).await?.is_none(),
            "workspace already exists: {}",
            self.as_str()
        );
        let store = Volume(rand::random());
        #[cfg(target_os = "linux")]
        let _guard = crate::lifecycle::Guard::lock(store)?;
        // Import spans DDL. Retain the unpublished ID for explicit recovery.
        catalog::register(db, store).await?;
        async {
            store.create_tables(db).await?;
            match method {
                Import::Batched => import::load(db, store, path).await?,
                Import::Direct => import::direct::load(db, store, path).await?,
            }
            store.verify_root(db).await?;
            layer::publish(db, store, self).await?;
            Ok::<_, anyhow::Error>(store)
        }
        .await
        .with_context(|| {
            format!(
                "importing workspace {} (store {})",
                self.as_str(),
                store.database()
            )
        })
    }

    /// Snapshot a named workspace and publish its child in one transaction.
    pub async fn fork(&self, db: &mut Conn, target: &Workspace) -> Result<Volume> {
        layer::fork_named(db, self, target).await
    }
}
