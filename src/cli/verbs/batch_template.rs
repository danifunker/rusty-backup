//! `rb-cli batch-template HOSTDIR --target IMG@N --dst /MAC/PATH` —
//! scan a host directory and emit a `rb-cli batch` JSON script that
//! mirrors the tree under `--dst` on the target. The user reviews +
//! tweaks the script, then feeds it to `rb-cli batch`.
//!
//! Phase D scope: **add-to-existing-image only** (the host tree is
//! turned into `mkdir` + `put` ops). Whole-volume creation via a
//! leading `format` op is gated on the FAT/EFS/AFFS blank creators
//! still pending in Phase B, so `--format` is not accepted yet.
//!
//! Type/creator inference is intentionally minimal — a small builtin
//! extension table for common HFS cases, otherwise `BINA`/`????`. A
//! `--type-table FILE.json` flag will be added once a real table
//! ships in `assets/`.

use anyhow::{anyhow, bail, Context, Result};
use clap::Args;
use serde::Serialize;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::cli::glob::Pattern;
use crate::cli::img_at::ImageRef;
use crate::cli::logging::log_stderr;

#[derive(Debug, Args)]
pub struct BatchTemplateArgs {
    /// Host directory to mirror.
    pub hostdir: PathBuf,

    /// Target image (and optional partition) the batch script will modify.
    /// Written verbatim into the script's `target` field.
    #[arg(long)]
    pub target: ImageRef,

    /// Destination directory inside the target filesystem (`/` for root).
    #[arg(long, default_value = "/")]
    pub dst: String,

    /// Write the script here. Defaults to stdout.
    #[arg(long)]
    pub out: Option<PathBuf>,

    /// Include only paths matching these globs (repeatable). Default is "all".
    #[arg(long = "include")]
    pub includes: Vec<String>,

    /// Exclude paths matching these globs (repeatable). Exclude wins on conflict.
    #[arg(long = "exclude")]
    pub excludes: Vec<String>,

    /// Glob matching is case-insensitive.
    #[arg(long = "icase")]
    pub icase: bool,

    /// Default HFS type code for files with no extension match.
    #[arg(long = "default-type", default_value = "BINA")]
    pub default_type: String,

    /// Default HFS creator code for files with no extension match.
    #[arg(long = "default-creator", default_value = "????")]
    pub default_creator: String,
}

#[derive(Serialize)]
struct Script {
    schema: String,
    target: String,
    created_by: String,
    operations: Vec<Op>,
}

#[derive(Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Op {
    Mkdir {
        path: String,
    },
    Put {
        src: PathBuf,
        dst: String,
        #[serde(rename = "type")]
        type_code: String,
        creator: String,
    },
}

pub fn run(args: BatchTemplateArgs) -> Result<()> {
    let meta =
        fs::metadata(&args.hostdir).with_context(|| format!("stat {}", args.hostdir.display()))?;
    if !meta.is_dir() {
        bail!("{} is not a directory", args.hostdir.display());
    }
    // Absolute, so the script's `put` sources do not depend on the folder it is run from (LCO-029).
    let source = plain_path(
        fs::canonicalize(&args.hostdir)
            .with_context(|| format!("resolving {}", args.hostdir.display()))?,
    );

    let dst_root = normalize_dst(&args.dst)?;
    let includes = compile_patterns(&args.includes, args.icase)?;
    let excludes = compile_patterns(&args.excludes, args.icase)?;

    let mut ops: Vec<Op> = Vec::new();
    walk(
        &source,
        &source,
        &dst_root,
        &includes,
        &excludes,
        &args.default_type,
        &args.default_creator,
        &mut ops,
    )?;

    let target_str = target_string(&args.target);
    let script = Script {
        schema: "rb-cli-batch/1".to_string(),
        target: target_str,
        created_by: created_by(),
        operations: ops,
    };

    let json = serde_json::to_string_pretty(&script)?;
    match &args.out {
        Some(p) => {
            fs::write(p, &json).with_context(|| format!("writing {}", p.display()))?;
            log_stderr(format!(
                "wrote {} ({} op(s))",
                p.display(),
                script.operations.len()
            ));
        }
        None => {
            let mut stdout = std::io::stdout().lock();
            stdout.write_all(json.as_bytes())?;
            stdout.write_all(b"\n")?;
        }
    }
    Ok(())
}

/// `IMG@N` as `batch` parses it; the selector prints its own `@` (it printed `@@N`, LCO-029).
fn target_string(target: &ImageRef) -> String {
    match &target.partition {
        Some(n) => format!("{}{n}", target.path.display()),
        None => target.path.display().to_string(),
    }
}

/// `p` without Windows' `\\?\` verbatim prefix (kept on a UNC path), so the script stays readable.
fn plain_path(p: PathBuf) -> PathBuf {
    let plain = p
        .to_str()
        .and_then(|s| s.strip_prefix(r"\\?\"))
        .filter(|rest| !rest.starts_with("UNC\\"))
        .map(PathBuf::from);
    plain.unwrap_or(p)
}

/// The command line that made the script, every flag and the `@N` included, quoted for a shell.
fn created_by() -> String {
    let argv: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    format!("rb-cli {}", shell_words::join(argv))
}

fn normalize_dst(dst: &str) -> Result<String> {
    if !dst.starts_with('/') {
        bail!("--dst must be an absolute Mac path starting with '/'");
    }
    // Strip trailing slash, keep root as "/" itself.
    let trimmed = dst.trim_end_matches('/');
    if trimmed.is_empty() {
        Ok(String::new()) // root -> empty prefix; child becomes "/name"
    } else {
        Ok(trimmed.to_string())
    }
}

fn compile_patterns(patterns: &[String], icase: bool) -> Result<Vec<Pattern>> {
    let mut out = Vec::new();
    for p in patterns {
        out.extend(crate::cli::glob::compile_patterns(p, icase)?);
    }
    Ok(out)
}

fn matches(includes: &[Pattern], excludes: &[Pattern], rel: &str) -> bool {
    if excludes.iter().any(|p| p.is_match(rel)) {
        return false;
    }
    if includes.is_empty() {
        return true;
    }
    includes.iter().any(|p| p.is_match(rel))
}

#[allow(clippy::too_many_arguments)] // recursive directory walker threads filters + sinks
fn walk(
    root: &Path,
    cur: &Path,
    dst_prefix: &str,
    includes: &[Pattern],
    excludes: &[Pattern],
    default_type: &str,
    default_creator: &str,
    ops: &mut Vec<Op>,
) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(cur)
        .with_context(|| format!("read_dir {}", cur.display()))?
        .filter_map(|e| e.ok())
        .collect();
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let path = entry.path();
        let name = match path.file_name().and_then(|n| n.to_str()) {
            Some(s) => s,
            None => {
                log_stderr(format!("  skip (name is not UTF-8): {}", path.display()));
                continue;
            }
        };
        if name.starts_with('.') {
            log_stderr(format!("  skip (hidden): {}", path.display()));
            continue;
        }
        // Rooted with `/`, so an anchored pattern matches as it does in `ls` / `get` (LCO-008).
        let rel = format!(
            "/{}",
            path.strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/")
        );
        let dst = format!("{dst_prefix}/{name}");
        let ft = entry.file_type().ok();
        let is_dir = ft.map(|t| t.is_dir()).unwrap_or(false);
        // Includes pick files; a folder is always walked so its matching files are found.
        if excludes.iter().any(|p| p.is_match(&rel))
            || (!is_dir && !matches(includes, excludes, &rel))
        {
            continue;
        }
        if is_dir {
            let before = ops.len();
            ops.push(Op::Mkdir { path: dst.clone() });
            walk(
                root,
                &path,
                &dst,
                includes,
                excludes,
                default_type,
                default_creator,
                ops,
            )?;
            // Under an include filter, a folder with no matching file is not created.
            if !includes.is_empty() && ops.len() == before + 1 {
                ops.pop();
            }
        } else if ft.map(|t| t.is_file()).unwrap_or(false) {
            let (type_code, creator) = infer_type_creator(name, default_type, default_creator);
            ops.push(Op::Put {
                src: path.clone(),
                dst,
                type_code,
                creator,
            });
        } else {
            return Err(anyhow!(
                "{} is neither a regular file nor a directory",
                path.display()
            ));
        }
    }
    Ok(())
}

/// Tiny built-in extension table for the most common classic-Mac cases.
/// Anything not listed falls back to the user-supplied defaults.
fn infer_type_creator(name: &str, default_type: &str, default_creator: &str) -> (String, String) {
    let ext = Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase());
    let pair = match ext.as_deref() {
        Some("txt") => Some(("TEXT", "ttxt")),
        Some("html" | "htm") => Some(("TEXT", "MSIE")),
        Some("rtf") => Some(("TEXT", "MSWD")),
        Some("pict" | "pct") => Some(("PICT", "ttxt")),
        Some("gif") => Some(("GIFf", "ogle")),
        Some("jpg" | "jpeg") => Some(("JPEG", "ogle")),
        Some("png") => Some(("PNGf", "ogle")),
        Some("hqx") => Some(("TEXT", "SITx")),
        Some("sit") => Some(("SIT!", "SIT!")),
        Some("zip") => Some(("ZIP ", "SITx")),
        Some("dmg") => Some(("devr", "ddsk")),
        Some("pdf") => Some(("PDF ", "CARO")),
        _ => None,
    };
    match pair {
        Some((t, c)) => (t.to_string(), c.to_string()),
        None => (default_type.to_string(), default_creator.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_verbatim_windows_path_loses_its_prefix_but_unc_keeps_it() {
        assert_eq!(
            plain_path(PathBuf::from(r"\\?\C:\a")),
            PathBuf::from(r"C:\a")
        );
        let unc = PathBuf::from(r"\\?\UNC\srv\s");
        assert_eq!(plain_path(unc.clone()), unc);
        assert_eq!(plain_path(PathBuf::from("/tmp/a")), PathBuf::from("/tmp/a"));
    }

    #[test]
    fn the_target_round_trips_through_image_ref() {
        for s in ["d.img", "d.img@2", "d.img@s3"] {
            let r = ImageRef::parse(s).unwrap();
            assert_eq!(target_string(&r), s);
            assert_eq!(ImageRef::parse(&target_string(&r)).unwrap(), r);
        }
    }

    fn dsts(ops: &[Op]) -> Vec<String> {
        ops.iter()
            .map(|o| match o {
                Op::Mkdir { path } => format!("d {path}"),
                Op::Put { dst, .. } => format!("f {dst}"),
            })
            .collect()
    }

    #[test]
    fn includes_reach_nested_files_and_anchor_at_the_root() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("docs/sub")).unwrap();
        std::fs::create_dir_all(dir.path().join("empty")).unwrap();
        std::fs::write(dir.path().join("docs/a.txt"), b"a").unwrap();
        std::fs::write(dir.path().join("docs/sub/b.txt"), b"b").unwrap();
        std::fs::write(dir.path().join("c.bin"), b"c").unwrap();
        let run = |pat: &str| {
            let inc = compile_patterns(&[pat.to_string()], true).unwrap();
            let mut ops = Vec::new();
            walk(
                dir.path(),
                dir.path(),
                "",
                &inc,
                &[],
                "TEXT",
                "ttxt",
                &mut ops,
            )
            .unwrap();
            dsts(&ops)
        };
        let all = run("*.txt");
        assert!(all.contains(&"f /docs/sub/b.txt".to_string()), "{all:?}");
        assert!(
            !all.iter()
                .any(|d| d.contains("empty") || d.contains("c.bin")),
            "{all:?}"
        );
        let anchored = run("/docs/*");
        assert!(
            anchored.contains(&"f /docs/a.txt".to_string()),
            "{anchored:?}"
        );
    }
}
