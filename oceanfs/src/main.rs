#[cfg(target_os = "linux")]
mod mount;
#[cfg(not(target_os = "linux"))]
use anyhow::bail;
use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use mysql_async::{Conn, Opts};
#[cfg(target_os = "linux")]
use oceanfs::lifecycle::{self, Guard};
use oceanfs::{
    Import,
    catalog::{self, Workspace},
};
use serde_json::json;
use std::{path::PathBuf, process::ExitCode};

#[derive(Parser)]
#[command(version, about = "OceanSeek-backed workspaces")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, PartialEq, Subcommand)]
enum Command {
    /// Import a directory into a new workspace.
    Import {
        input: PathBuf,
        /// Use OceanSeek Full Direct Load for a reusable baseline.
        #[arg(long)]
        direct: bool,
        workspace: Workspace,
    },
    /// Mount a workspace on Linux.
    Mount {
        workspace: Workspace,
        mountpoint: PathBuf,
        #[arg(long)]
        read_only: bool,
    },
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    Serve {
        workspace: Workspace,
        mountpoint: PathBuf,
        #[arg(long)]
        read_only: bool,
    },
    /// Create an independently writable snapshot of a workspace.
    Fork {
        source: Workspace,
        target: Workspace,
    },
    /// List published workspaces and mount status.
    List,
    /// Detach a mount without deleting its volume.
    Unmount { mountpoint: PathBuf },
    /// Remove an unmounted workspace.
    Drop {
        workspace: Workspace,
        /// Retire the name and print the volume ID for later explicit recovery.
        #[arg(long)]
        defer: bool,
    },
    /// List unpublished volumes or reclaim one by its exact registration ID.
    #[cfg(target_os = "linux")]
    Recover {
        volume: Option<oceanfs::volume::Volume>,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Cli::parse().command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("oceanfs: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn options() -> Result<Opts> {
    let url =
        std::env::var("OCEANFS_URL").context("set OCEANFS_URL to the OceanSeek MySQL endpoint")?;
    Opts::from_url(&url).map_err(|_| anyhow::anyhow!("invalid OCEANFS_URL"))
}

async fn connect() -> Result<Conn> {
    Ok(Conn::new(options()?).await?)
}

async fn run(command: Command) -> Result<()> {
    match command {
        Command::Import {
            input,
            workspace,
            direct,
        } => {
            let (mut db, method) = if direct {
                // LOCAL INFILE needs the TCP packet reader, unavailable on the Unix listener.
                let opts = options()?;
                anyhow::ensure!(opts.socket().is_none(), "direct import requires TCP");
                let opts = mysql_async::OptsBuilder::from_opts(opts).prefer_socket(false);
                (Conn::new(opts).await?, Import::Direct)
            } else {
                (connect().await?, Import::Batched)
            };
            workspace.import(&mut db, &input, method).await?;
        }
        Command::Fork { source, target } => {
            let mut db = connect().await?;
            source.fork(&mut db, &target).await?;
        }
        Command::List => {
            #[cfg(target_os = "linux")]
            let mounts = oceanfs::mountinfo::active()?;
            #[cfg(not(target_os = "linux"))]
            let mounts = std::collections::HashMap::<oceanfs::volume::Volume, PathBuf>::new();
            let rows: Vec<_> = catalog::published(&mut connect().await?)
                .await?
                .into_iter()
                .map(|(name, volume)| {
                    let point = mounts.get(&volume);
                    json!({"name": name, "mounted": point.is_some(), "mountpoint": point})
                })
                .collect();
            serde_json::to_writer(std::io::stdout().lock(), &rows)?;
            println!();
        }
        #[cfg(target_os = "linux")]
        Command::Mount {
            workspace,
            mountpoint,
            read_only,
        } => mount::start(&workspace, &mountpoint, read_only)?,
        #[cfg(target_os = "linux")]
        Command::Serve {
            workspace,
            mountpoint,
            read_only,
        } => mount::serve(workspace, mountpoint, read_only).await?,
        #[cfg(target_os = "linux")]
        Command::Unmount { mountpoint } => mount::stop(&mountpoint)?,
        #[cfg(not(target_os = "linux"))]
        Command::Mount { .. } | Command::Unmount { .. } => bail!("mounts require Linux"),
        #[cfg(not(target_os = "linux"))]
        Command::Drop { .. } => bail!("drop requires Linux mount information"),
        #[cfg(target_os = "linux")]
        Command::Drop { workspace, defer } => {
            let mut db = connect().await?;
            let guard = Guard::resolve(&mut db, &workspace).await?;
            let id = guard.volume().database();
            if defer {
                guard
                    .retire(&mut db, Some(&workspace))
                    .await
                    .with_context(|| format!("retiring {id}"))?;
                println!("{id}");
            } else {
                guard
                    .reclaim(&mut db, Some(&workspace))
                    .await
                    .with_context(|| format!("dropping {id}"))?;
            }
        }
        #[cfg(target_os = "linux")]
        Command::Recover { volume } => {
            let mut db = connect().await?;
            if let Some(volume) = volume {
                Guard::lock(volume)?
                    .reclaim(&mut db, None)
                    .await
                    .with_context(|| format!("recovering {}", volume.database()))?;
            } else {
                let rows: Vec<_> = lifecycle::candidates(&mut db)
                    .await?
                    .into_iter()
                    .map(|(volume, retired)| json!({"volume":volume.database(),"retired":retired}))
                    .collect();
                serde_json::to_writer(std::io::stdout().lock(), &rows)?;
                println!();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn challenge_command_contract() {
        let main = "main".parse::<Workspace>().unwrap();
        let trial = "trial".parse::<Workspace>().unwrap();
        let cases = [
            (
                "import ./input main",
                Command::Import {
                    input: "./input".into(),
                    direct: false,
                    workspace: main.clone(),
                },
            ),
            (
                "mount main ./work",
                Command::Mount {
                    workspace: main.clone(),
                    mountpoint: "./work".into(),
                    read_only: false,
                },
            ),
            (
                "fork main trial",
                Command::Fork {
                    source: main,
                    target: trial.clone(),
                },
            ),
            ("list", Command::List),
            (
                "unmount ./test",
                Command::Unmount {
                    mountpoint: "./test".into(),
                },
            ),
            (
                "drop trial",
                Command::Drop {
                    workspace: trial.clone(),
                    defer: false,
                },
            ),
            (
                "drop --defer trial",
                Command::Drop {
                    workspace: trial,
                    defer: true,
                },
            ),
        ];
        for (args, expected) in cases {
            let argv = std::iter::once("oceanfs").chain(args.split_whitespace());
            assert_eq!(Cli::try_parse_from(argv).unwrap().command, expected);
        }
        for args in [
            "fork main",
            "drop",
            "list trial",
            "mount main",
            "import --layered ./input main",
            "fork --native main trial",
        ] {
            assert!(
                Cli::try_parse_from(std::iter::once("oceanfs").chain(args.split_whitespace()))
                    .is_err()
            );
        }
    }
}
