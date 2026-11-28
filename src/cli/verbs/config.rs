//! `rb-cli config <subcommand>` — manage the rbcli.conf file.

use anyhow::{Context, Result};
use clap::Subcommand;

use crate::cli::config::{default_path, TEMPLATE};
use crate::cli::logging::{log_stderr, out_stdout};

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Write a commented template to the user's config location (or
    /// to `--path PATH`). Refuses to overwrite an existing file
    /// unless `--overwrite`.
    Init {
        /// Override the destination path.
        #[arg(long)]
        path: Option<std::path::PathBuf>,
        /// Replace an existing file (`--force` is the old spelling).
        #[arg(long, alias = "force")]
        overwrite: bool,
    },
    /// Print the resolved config-file path (whether it exists or not).
    Path,
    /// Print the loaded config as `section.key = value` lines.
    Show {
        #[arg(long)]
        path: Option<std::path::PathBuf>,
    },
}

pub fn run(cmd: ConfigCommand) -> Result<()> {
    match cmd {
        ConfigCommand::Init { path, overwrite } => init(path, overwrite),
        ConfigCommand::Path => path_cmd(),
        ConfigCommand::Show { path } => show(path),
    }
}

fn init(path: Option<std::path::PathBuf>, overwrite: bool) -> Result<()> {
    let dest = match path.or_else(in_effect) {
        Some(p) => p,
        None => default_path()
            .ok_or_else(|| anyhow::anyhow!("can't locate config home (set HOME or pass --path)"))?,
    };
    if dest.exists() && !overwrite {
        anyhow::bail!(
            "{} already exists; pass --overwrite to replace it",
            dest.display()
        );
    }
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    std::fs::write(&dest, TEMPLATE).with_context(|| format!("writing {}", dest.display()))?;
    log_stderr(format!("Wrote template config to {}", dest.display()));
    Ok(())
}

/// The file `--config` named, else the default `install` read; every subcommand agrees on it.
fn in_effect() -> Option<std::path::PathBuf> {
    crate::cli::logging::loaded_config_path().map(|p| p.to_path_buf())
}

fn path_cmd() -> Result<()> {
    // The file `--config` named wins, as it does for every verb (LCO-017).
    let p = match crate::cli::logging::loaded_config_path() {
        Some(p) => p.to_path_buf(),
        None => default_path()
            .ok_or_else(|| anyhow::anyhow!("can't locate config home (HOME unset)"))?,
    };
    out_stdout(p.display().to_string());
    Ok(())
}

fn show(path: Option<std::path::PathBuf>) -> Result<()> {
    let p = match path.or_else(in_effect) {
        Some(p) => p,
        None => default_path().ok_or_else(|| anyhow::anyhow!("can't locate config home"))?,
    };
    let cfg = crate::cli::config::Config::load(&p)?;
    if cfg.sections.is_empty() {
        log_stderr(format!("{} is empty or missing", p.display()));
        return Ok(());
    }
    for (section, entries) in &cfg.sections {
        for (k, v) in entries {
            out_stdout(format!("{section}.{k} = {v}"));
        }
    }
    Ok(())
}
