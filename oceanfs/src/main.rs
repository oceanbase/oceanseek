mod config;
mod daemon;
mod db;
mod fs;
mod import;

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use config::Config;
use daemon::RpcRequest;
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "oceanfs",
    about = "OceanFS: A forkable FUSE file system backed by OceanSeek (Single-DB DML CoW + Tiered LOB)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Import a local directory into a new OceanFS branch
    Import {
        /// Source directory to import
        source: PathBuf,
        /// Branch name to create
        branch: String,
    },
    /// Mount an existing OceanFS branch at a local directory
    Mount {
        /// Branch name to mount
        branch: String,
        /// Mountpoint directory
        mountpoint: PathBuf,
    },
    /// Fork an existing branch into a new branch via O(1) DML logical CoW
    Fork {
        /// Source branch name
        source: String,
        /// New target branch name
        target: String,
    },
    /// List all branches and their mount status
    List,
    /// Unmount a mounted branch (by mountpoint path or branch name)
    Unmount {
        /// Mountpoint path or branch name
        target: String,
    },
    /// Drop an OceanFS branch and reclaim unshared storage
    Drop {
        /// Branch name to drop
        branch: String,
    },
    /// Stop the background persistent daemon cleanly
    #[command(hide = true, name = "stop-daemon")]
    StopDaemon,
    /// Internal persistent daemon entrypoint
    #[command(hide = true, name = "_daemon")]
    Daemon,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = Config::from_env()?;

    match cli.command {
        Commands::Daemon => {
            daemon::run_daemon(&cfg)?;
        }
        Commands::StopDaemon => {
            let sock = cfg.daemon_sock_path();
            if sock.exists() {
                if let Err(err) = daemon::try_send_rpc(&sock, &RpcRequest::Shutdown) {
                    if err
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::ConnectionRefused)
                    {
                        let _ = std::fs::remove_file(&sock);
                    }
                }
            }
        }
        cmd => {
            let req = match cmd {
                Commands::Import { source, branch } => {
                    let abs_src = std::fs::canonicalize(&source).unwrap_or(source);
                    RpcRequest::Import {
                        source: abs_src,
                        branch,
                    }
                }
                Commands::Mount { branch, mountpoint } => {
                    let abs_mp = if mountpoint.is_absolute() {
                        mountpoint
                    } else {
                        std::env::current_dir()?.join(mountpoint)
                    };
                    RpcRequest::Mount {
                        branch,
                        mountpoint: abs_mp,
                    }
                }
                Commands::Fork { source, target } => RpcRequest::Fork { source, target },
                Commands::List => RpcRequest::List,
                Commands::Unmount { target } => {
                    let p = PathBuf::from(&target);
                    let resolved_path = if p.is_absolute() {
                        Some(p)
                    } else {
                        std::env::current_dir().ok().map(|cwd| cwd.join(p))
                    };
                    RpcRequest::Unmount {
                        target,
                        resolved_path,
                    }
                }
                Commands::Drop { branch } => RpcRequest::Drop { branch },
                Commands::Daemon | Commands::StopDaemon => unreachable!(),
            };

            let resp = daemon::send_rpc(&cfg, &req)?;
            if !resp.ok {
                bail!("{}", resp.output);
            }
            if !resp.output.is_empty() {
                println!("{}", resp.output);
            }
        }
    }

    Ok(())
}
