use anyhow::{Context, Result};
use mysql::{OptsBuilder, Pool, PoolConstraints, PoolOpts};
use std::env;
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub db_name: String,
    pub runtime_dir: PathBuf,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let host = env::var("OCEANFS_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let port = env::var("OCEANFS_PORT")
            .unwrap_or_else(|_| "32881".to_string())
            .parse::<u16>()
            .context("invalid OCEANFS_PORT")?;
        let user = env::var("OCEANFS_USER").unwrap_or_else(|_| "root".to_string());
        let password = env::var("OCEANFS_PASSWORD").unwrap_or_default();
        let db_name = env::var("OCEANFS_DB")
            .or_else(|_| env::var("OCEANFS_META_DB"))
            .unwrap_or_else(|_| "oceanfs_db".to_string());
        let runtime_dir = env::var("OCEANFS_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/tmp/oceanfs"));

        Ok(Self {
            host,
            port,
            user,
            password,
            db_name,
            runtime_dir,
        })
    }

    pub fn daemon_sock_path(&self) -> PathBuf {
        self.runtime_dir.join("oceanfsd.sock")
    }

    pub fn opts_builder(&self, db_name: Option<&str>) -> OptsBuilder {
        let mut b = OptsBuilder::new()
            .ip_or_hostname(Some(self.host.as_str()))
            .tcp_port(self.port)
            .user(Some(self.user.as_str()))
            .pass(if self.password.is_empty() {
                None
            } else {
                Some(self.password.as_str())
            })
            .tcp_nodelay(true);
        if let Some(db) = db_name {
            b = b.db_name(Some(db));
        }
        b
    }

    pub fn make_pool(&self, db_name: Option<&str>, min_conns: usize, max_conns: usize) -> Result<Pool> {
        let constraints = PoolConstraints::new(min_conns, max_conns)
            .context("invalid pool constraints")?;
        let pool_opts = PoolOpts::default()
            .with_constraints(constraints)
            .with_reset_connection(false)
            .with_check_health(false);
        let opts = self.opts_builder(db_name).pool_opts(pool_opts);
        Pool::new(opts).with_context(|| {
            format!(
                "failed to connect to OceanSeek at {}:{} (db={:?})",
                self.host, self.port, db_name
            )
        })
    }
}
