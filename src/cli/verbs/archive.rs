//! `rb-cli archive <SUBCOMMAND>` — read/write classic Mac archives (StuffIt,
//! Compact Pro, MAR, BinHex). (`sit` is kept as a hidden back-compat alias.)
//!
//! `archive list ARCHIVE` prints the entries; `archive extract ARCHIVE DEST`
//! unpacks them to the host, preserving both forks and Finder info via a chosen
//! container format (BinHex by default).
//!
//! ARCHIVE may be a raw `.sit` / `.cpt` / `.mar`, a self-extracting `.sea`, or
//! any of the StuffIt/Compact-Pro forms BinHex-wrapped as `.hqx` — the wrapper
//! is decoded transparently, and the format (classic StuffIt, StuffIt 5,
//! Compact Pro, or MAR) is detected from content. StuffIt X (`.sitx`) is
//! recognized but not yet extractable; LZW/LZ4-compressed MAR isn't yet either.

use anyhow::{bail, Context, Result};
use clap::{Args, Subcommand, ValueEnum};
use std::path::{Path, PathBuf};

use crate::cli::logging::log_stderr;
use arc_mac::data::ArchiveData;
use arc_mac::extract;
use arc_mac::mar;
use arc_mac::stuffit;
use arc_mac::writer::{FileMeta, ForkSource, PathSource};
use fs_mac::binhex;
use fs_mac::resource_fork;

#[derive(Debug, Subcommand)]
pub enum ArchiveCommand {
    /// List the entries in a StuffIt archive.
    List(ListArgs),
    /// Extract a StuffIt archive to a directory on the host.
    Extract(ExtractArgs),
    /// Create a StuffIt or MAR archive from host files (.hqx / .bin / plain).
    Create(CreateArgs),
}

#[derive(Debug, Args)]
pub struct CreateArgs {
    /// Output path. `.sit` writes a raw StuffIt archive; `.hqx` BinHex-wraps it
    /// (the classic `.sit.hqx` format); `.mar` writes a stored MAR archive
    /// (a single file, or several wrapped in a folder named after the output).
    pub output: PathBuf,

    /// Input files. Each may be a BinHex `.hqx`, a MacBinary `.bin`, or a
    /// plain file (with an optional `._name` / `.rsrc` sidecar).
    #[arg(required = true)]
    pub inputs: Vec<PathBuf>,

    /// Compress forks with RLE90 (method 1) instead of storing uncompressed.
    #[arg(long)]
    pub rle: bool,

    /// Replace the output file if it already exists.
    #[arg(long)]
    pub overwrite: bool,
}

#[derive(Debug, Args)]
pub struct ListArgs {
    /// StuffIt, Compact Pro, MAR or Installer Tome archive (`.sit`, `.sea`, `.cpt`, `.mar`, `.hqx`, or a Tome).
    pub archive: PathBuf,
}

#[derive(Debug, Args)]
pub struct ExtractArgs {
    /// StuffIt, Compact Pro, MAR or Installer Tome archive (`.sit`, `.sea`, `.cpt`, `.mar`, `.hqx`, or a Tome).
    pub archive: PathBuf,

    /// Destination directory on the host (created if missing).
    pub dest: PathBuf,

    /// Container format for the extracted files.
    #[arg(long, value_enum, default_value_t = ForkFormat::BinHex)]
    pub format: ForkFormat,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ForkFormat {
    /// One `.hqx` per file (both forks + Finder info).
    #[value(name = "binhex")]
    BinHex,
    /// One `.bin` MacBinary III per file.
    #[value(name = "macbinary")]
    MacBinary,
    /// Data fork + `._name` AppleDouble sidecar.
    #[value(name = "appledouble")]
    AppleDouble,
    /// Data fork + `name.rsrc` sidecar (resource fork only).
    #[value(name = "raw")]
    Raw,
}

impl ForkFormat {
    fn to_core(self) -> extract::ForkFormat {
        match self {
            ForkFormat::BinHex => extract::ForkFormat::BinHex,
            ForkFormat::MacBinary => extract::ForkFormat::MacBinary,
            ForkFormat::AppleDouble => extract::ForkFormat::AppleDouble,
            ForkFormat::Raw => extract::ForkFormat::Raw,
        }
    }
}

pub fn run(cmd: ArchiveCommand) -> Result<()> {
    match cmd {
        ArchiveCommand::List(args) => run_list(args),
        ArchiveCommand::Extract(args) => run_extract(args),
        ArchiveCommand::Create(args) => run_create(args),
    }
}

fn run_list(args: ListArgs) -> Result<()> {
    let (_, archive) =
        extract::open(&args.archive).with_context(|| args.archive.display().to_string())?;
    if let Some(t) = archive.truncated {
        log_stderr(t.describe());
    }
    for d in &archive.damage {
        log_stderr(d.describe());
    }
    for e in &archive.entries {
        if e.is_dir {
            crate::cli::logging::out_stdout(format!("DIR   {}/", e.display_path()));
            continue;
        }
        let data_desc = e
            .data
            .as_ref()
            .filter(|f| f.uncompressed_len > 0)
            .map(|f| format!("data {} ({})", f.uncompressed_len, f.method_name()))
            .unwrap_or_default();
        let rsrc_desc = e
            .rsrc
            .as_ref()
            .filter(|f| f.uncompressed_len > 0)
            .map(|f| format!("rsrc {} ({})", f.uncompressed_len, f.method_name()))
            .unwrap_or_default();
        let type_str = fs_mac::hfs::format_ostype(&e.type_code);
        let creator_str = fs_mac::hfs::format_ostype(&e.creator_code);
        crate::cli::logging::out_stdout(format!(
            "FILE  {:<40} {:>4} {:>4}  {}  {}",
            e.display_path(),
            type_str,
            creator_str,
            data_desc,
            rsrc_desc,
        ));
    }
    Ok(())
}

fn run_extract(args: ExtractArgs) -> Result<()> {
    let (bytes, archive) =
        extract::open(&args.archive).with_context(|| args.archive.display().to_string())?;

    let stats = extract::extract_all(
        &bytes,
        &archive,
        &args.dest,
        args.format.to_core(),
        |_done, _total, _name| {},
        log_stderr,
    )?;

    log_stderr(format!(
        "archive extract: {} files extracted to {}{}",
        stats.files,
        args.dest.display(),
        if stats.skipped > 0 {
            format!(" ({} skipped)", stats.skipped)
        } else {
            String::new()
        }
    ));
    Ok(())
}

fn run_create(args: CreateArgs) -> Result<()> {
    let method = if args.rle {
        stuffit::WriteMethod::Rle
    } else {
        stuffit::WriteMethod::Store
    };

    // AppleDouble / .rsrc sidecars are consumed with their primary file.
    let inputs: Vec<PathBuf> = args
        .inputs
        .iter()
        .filter(|p| !resource_fork::is_resource_fork_sidecar(p))
        .cloned()
        .collect();
    if inputs.is_empty() {
        bail!("no input files to archive");
    }
    // Inputs are read while the output is written, so the output cannot be one of them.
    if let Ok(out) = std::fs::canonicalize(&args.output) {
        if inputs
            .iter()
            .any(|p| std::fs::canonicalize(p).is_ok_and(|p| p == out))
        {
            bail!("{} is also an input", args.output.display());
        }
    }

    let out_ext = args
        .output
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase());
    crate::cli::outputs::check_new_output(&args.output, args.overwrite)?;
    let mut out = Output {
        path: &args.output,
        created: false,
    };
    let written = match out_ext.as_deref() {
        // MAR holds a single root, so several inputs go in a folder named after the output;
        // MAR is always stored (no `--rle`).
        Some("mar") => write_mar(&mut out, &inputs).map(|_| "mar"),
        // A `.hqx` output BinHex-wraps the archive (the classic `.sit.hqx` distribution format).
        Some("hqx") => write_sit_hqx(&mut out, &inputs, method).map(|_| "sit.hqx"),
        _ => write_sit(&mut out, &inputs, method).map(|_| "sit"),
    };
    let kind = match written {
        Ok(kind) => kind,
        Err(e) => {
            // A half-written archive is not left behind under the name asked for.
            if out.created {
                let _ = std::fs::remove_file(&args.output);
            }
            return Err(e);
        }
    };
    let size = std::fs::metadata(&args.output)
        .map(|m| m.len())
        .unwrap_or(0);
    log_stderr(format!(
        "archive create: {} file(s) -> {} ({kind} format, {size} bytes)",
        inputs.len(),
        args.output.display(),
    ));
    Ok(())
}

/// The archive being written, and whether this run has created (truncated) it yet.
struct Output<'a> {
    path: &'a Path,
    created: bool,
}

impl Output<'_> {
    fn create(&mut self) -> Result<std::io::BufWriter<std::fs::File>> {
        let f = std::fs::File::create(self.path)
            .with_context(|| format!("writing {}", self.path.display()))?;
        self.created = true;
        Ok(std::io::BufWriter::new(f))
    }
}

/// Stream every input into a StuffIt archive written to `out`, opening each only as it is added.
fn write_sit_to<W: std::io::Write + std::io::Seek>(
    out: W,
    inputs: &[PathBuf],
    method: stuffit::WriteMethod,
) -> Result<W> {
    let mut w = stuffit::SitWriter::new(out, method)?;
    for path in inputs {
        let mut f = host_input(path)?;
        w.add_file(&f.meta, f.data.as_mut(), f.rsrc.as_mut())?;
    }
    w.finish()
}

fn write_sit(out: &mut Output, inputs: &[PathBuf], method: stuffit::WriteMethod) -> Result<()> {
    write_sit_to(out.create()?, inputs, method)?;
    Ok(())
}

/// The StuffIt archive to a temp file, then BinHex-encoded from it into the output.
fn write_sit_hqx(out: &mut Output, inputs: &[PathBuf], method: stuffit::WriteMethod) -> Result<()> {
    let tmp = tempfile::tempfile().context("creating a temp file for the archive")?;
    let mut sit = write_sit_to(std::io::BufWriter::new(tmp), inputs, method)?
        .into_inner()
        .map_err(|e| anyhow::anyhow!("writing the archive: {}", e.error()))?;
    let sit_len = std::io::Seek::seek(&mut sit, std::io::SeekFrom::End(0))?;
    std::io::Seek::rewind(&mut sit)?;
    let name = inner_sit_name(out.path);
    let mut bh =
        binhex::BinHexWriter::new(out.create()?, &name, *b"SITD", *b"SIT!", 0, sit_len, 0)?;
    std::io::copy(&mut sit, &mut bh)?;
    bh.end_fork()?;
    bh.end_fork()?;
    std::io::Write::flush(&mut bh.finish()?)?;
    Ok(())
}

fn write_mar(out: &mut Output, inputs: &[PathBuf]) -> Result<()> {
    let root_name = out
        .path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("archive")
        .to_string();
    let root = (inputs.len() > 1).then_some(root_name.as_str());
    let mut w = mar::MarWriter::new(out.create()?, root)?;
    for path in inputs {
        let mut f = host_input(path)?;
        w.add_file(&f.meta, f.data.as_mut(), f.rsrc.as_mut())?;
    }
    w.finish()?;
    Ok(())
}

/// Derive the inner StuffIt filename for a `.sit.hqx` wrapper from the output
/// path, ensuring it ends in `.sit`.
fn inner_sit_name(output: &Path) -> String {
    // Strip the trailing `.hqx`, then ensure a `.sit` suffix.
    let stem = output
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("archive");
    if stem.to_ascii_lowercase().ends_with(".sit") {
        stem.to_string()
    } else {
        format!("{stem}.sit")
    }
}

/// One host file to archive: its Finder info, and where its forks are read from as they are written.
struct HostInput {
    meta: FileMeta,
    data: Box<dyn ForkSource>,
    rsrc: Box<dyn ForkSource>,
}

/// How much of an input's start is read to recognize BinHex and MacBinary.
const INPUT_HEAD: u64 = 64 * 1024;

/// A host file to archive, recognizing BinHex and MacBinary containers and plain files (with
/// optional fork sidecars). No fork is read now; each streams from disk as it is written.
fn host_input(path: &Path) -> Result<HostInput> {
    let reading = || format!("reading {}", path.display());
    let data = ArchiveData::file(std::fs::File::open(path).with_context(reading)?)?;
    let head = data
        .bytes_at(0, data.len().min(INPUT_HEAD) as usize)?
        .into_owned();

    // BinHex: full fidelity (name + both forks + Finder info), decoded into a temp file. A banner
    // past the head is looked for only in a file named .hqx; decode scans to it.
    let named_hqx = path
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("hqx"));
    if named_hqx || arc_mac::binhex_file::has_banner(&head) {
        if let Ok(bh) = arc_mac::binhex_file::decode(data.reader()) {
            let (dat, rsr) = (
                bh.data.sub(bh.data_fork.0, bh.data_fork.1)?,
                bh.data.sub(bh.rsrc_fork.0, bh.rsrc_fork.1)?,
            );
            return Ok(HostInput {
                meta: FileMeta {
                    name: bh.name,
                    type_code: bh.type_code,
                    creator_code: bh.creator_code,
                    finder_flags: bh.flags,
                    create_date: 0,
                    mod_date: 0,
                },
                data: Box::new(dat),
                rsrc: Box::new(rsr),
            });
        }
    }

    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("untitled")
        .to_string();
    let full_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("untitled")
        .to_string();

    // MacBinary II / III: the header keeps the Mac name, Finder flags and dates (LFI-025).
    if macbinary_header_ok(&head, data.len()) {
        if let Some(mb) = arc_mac::macbinary::layout_lenient(&head, data.len()) {
            let dat = data.sub(mb.data_fork.0, mb.data_fork.1)?;
            let rsr = data.sub(mb.rsrc_fork.0, mb.rsrc_fork.1)?;
            return Ok(HostInput {
                meta: FileMeta {
                    name: if mb.filename.is_empty() {
                        stem
                    } else {
                        mb.filename
                    },
                    type_code: mb.type_code,
                    creator_code: mb.creator_code,
                    finder_flags: mb.finder_flags,
                    create_date: mb.create_date,
                    mod_date: mb.modify_date,
                },
                data: Box::new(dat),
                rsrc: Box::new(rsr),
            });
        }
        // The header checks out but the forks do not fit where it says: forks at their plain places.
        let data_len = u32::from_be_bytes([head[83], head[84], head[85], head[86]]) as u64;
        let rsrc_len = u32::from_be_bytes([head[87], head[88], head[89], head[90]]) as u64;
        let rsrc_start = 128 + data_len.div_ceil(128) * 128;
        let code = |b: &[u8]| -> [u8; 4] {
            match [b[0], b[1], b[2], b[3]] {
                [0, 0, 0, 0] => *b"????",
                c => c,
            }
        };
        return Ok(HostInput {
            meta: FileMeta {
                name: stem,
                type_code: code(&head[65..69]),
                creator_code: code(&head[69..73]),
                ..FileMeta::default()
            },
            data: Box::new(data.sub(128, data_len)?),
            rsrc: Box::new(data.sub(rsrc_start, rsrc_len)?),
        });
    }
    drop(data);

    // Plain file, picking up an AppleDouble / .rsrc sidecar if present.
    let detected = resource_fork::detect_resource_fork(path);
    let (rsrc, type_code, creator_code) = detected
        .map(|d| {
            (
                d.data,
                d.type_code.unwrap_or(*b"????"),
                d.creator_code.unwrap_or(*b"????"),
            )
        })
        .unwrap_or_else(|| (Vec::new(), *b"????", *b"????"));
    Ok(HostInput {
        meta: FileMeta {
            name: full_name,
            type_code,
            creator_code,
            ..FileMeta::default()
        },
        data: Box::new(PathSource::new(path.to_path_buf())?),
        rsrc: Box::new(rsrc),
    })
}

/// `resource_fork::parse_macbinary`'s check from the header and the file's length alone:
/// MacBinary II or III with a valid header CRC and both forks inside the file.
fn macbinary_header_ok(head: &[u8], total: u64) -> bool {
    if head.len() < 128 || head[0] != 0 || !(1..=63).contains(&head[1]) {
        return false;
    }
    if head[122] != 129 && head[122] != 130 {
        return false;
    }
    let stored = u16::from_be_bytes([head[124], head[125]]);
    if stored != resource_fork::macbinary_crc16(&head[0..124]) {
        return false;
    }
    let data_len = u32::from_be_bytes([head[83], head[84], head[85], head[86]]) as u64;
    let rsrc_len = u32::from_be_bytes([head[87], head[88], head[89], head[90]]) as u64;
    let rsrc_start = 128 + data_len.div_ceil(128) * 128;
    rsrc_start + rsrc_len <= total && 128 + data_len <= total
}
