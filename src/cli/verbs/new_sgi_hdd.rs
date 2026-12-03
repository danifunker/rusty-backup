//! `rb-cli new hd sgi-efs IMG --size 50M [--fs efs|xfs] [--swap SIZE] [--label-only]
//! [--name LABEL] [--heads N --sectors N]` — Build a dvh-wrapped IRIX hard-disk
//! image: an SGI volume header + partition table at sector 0 and a root partition
//! formatted EFS (mountable by IRIX 5.3–6.5 as a SCSI HDD) or XFS.
//!
//! Wraps [`crate::partition::sgi_hdd_builder::write_sgi_disk`]. Unlike
//! `new volume efs` — which makes a *bare* EFS superfloppy — this produces a
//! real hard disk that `fx` / `prtvtoc` and the IRIX disk driver recognize,
//! populatable through the normal verbs (`import IMG <dir>`,
//! `put IMG@1 host/file /file`, `ls`, `get`, `fsck`).
//!
//! `--fs xfs` writes a v5 (CRC) XFS root, which IRIX itself cannot mount (IRIX
//! reads v1/v2 XFS only); it suits Linux and other modern readers. `--label-only`
//! writes the volume header alone and leaves the partitions as they were.
//! `--from-dir` formats and populates in one step; `--size auto` then sizes the
//! disk to the tree, with the volume header, `--swap` and the root filesystem's
//! own overhead on top (`sgi_disk::disk_bytes_for_root`).

use anyhow::{Context, Result};
use clap::{Args, ValueEnum};
use std::path::PathBuf;

use crate::cli::logging::log_stderr;
use crate::cli::parse::parse_size;
use crate::partition::sgi_hdd_builder::{
    disk_bytes_for_root, write_sgi_disk, SgiFit, SgiHddOptions, SgiMedia, SgiPartitionLayout,
    SgiRootFs, DEFAULT_HEADS, DEFAULT_SECTORS_PER_TRACK,
};
use fs_unix::efs::resolve_bytes_per_inode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum SgiFs {
    /// IRIX EFS root partition (IRIX 5.3–6.5).
    Efs,
    /// XFS root partition (type 10). Written as v5 / CRC XFS, which IRIX itself cannot mount.
    Xfs,
}

#[derive(Debug, Args)]
pub struct NewSgiHddArgs {
    /// Image file to create.
    pub image: PathBuf,

    /// Replace the image if it already exists.
    #[arg(long)]
    pub overwrite: bool,

    /// Disk size (bytes or `K`/`M`/`G` suffixes, e.g. `50M`), or `auto` to fit `--from-dir` plus the
    /// volume header, `--swap` and filesystem overhead. Rounded up to a whole cylinder. Default 50M.
    #[arg(long, default_value = "50M")]
    pub size: String,

    /// Populate the root filesystem from this host directory after formatting.
    /// The directory's *contents* land at the volume root.
    #[arg(long = "from-dir")]
    pub from_dir: Option<PathBuf>,

    /// With `--from-dir`: unpack tar and ZIP archives found in the tree into a
    /// directory named after each, instead of copying them in verbatim.
    /// Detected by content, so IRIX `.tardist` files count.
    #[arg(long = "expand-archives", requires = "from_dir")]
    pub expand_archives: bool,

    /// With `--from-dir`: strip the gzip layer off `.gz` files (a `.tgz` lands as `.tar`).
    /// With `--expand-archives` too, tarballs unpack fully and this takes the other `.gz` files.
    #[arg(long = "expand-gunzip", requires = "from_dir")]
    pub expand_gunzip: bool,

    /// With `--from-dir`: copy the files out of disk images (`.dsk`, `.img`, DiskCopy, `.dmg`,
    /// `.hfv`, ...) into a folder named after each, forks included, instead of the image.
    #[arg(long = "expand-images", requires = "from_dir")]
    pub expand_images: bool,

    /// With `--expand-archives`: unpack each archive into the volume root
    /// rather than a subdirectory named after it, so every archive shares one
    /// root - the shape IRIX `inst` wants. Overlapping entries are then
    /// expected, so this skips entries that already exist unless `--force`.
    #[arg(long = "flatten-folders", requires = "expand_archives")]
    pub flatten_folders: bool,

    /// With `--from-dir`: overwrite entries that already exist rather than
    /// skipping them.
    #[arg(long, requires = "from_dir")]
    pub force: bool,

    /// With `--from-dir`: ignore the host's Unix mode and ownership.
    #[arg(long = "no-permissions", requires = "from_dir")]
    pub no_permissions: bool,

    /// With `--from-dir`: import macOS AppleDouble sidecars (`._*`) too.
    #[arg(long = "include-appledouble", requires = "from_dir")]
    pub include_appledouble: bool,
    /// Leave macOS `._*` sidecars out entirely: neither copied as files nor taken as a file's
    /// resource fork. For a folder that only has them because it came off a modern Mac.
    #[arg(
        long = "exclude-appledouble",
        requires = "from_dir",
        conflicts_with = "include_appledouble"
    )]
    pub exclude_appledouble: bool,

    /// Convert text files' line endings as they go in: keep (default), unix, mac or dos.
    #[arg(long = "line-endings", value_name = "MODE", default_value = "keep", value_parser = super::import::parse_line_endings)]
    pub line_endings: fs_tar::line_endings::LineEndings,

    /// Volume label (EFS keeps up to 6 bytes, XFS 12; longer is truncated). Defaults to
    /// `rusty`.
    #[arg(long, default_value = "rusty")]
    pub name: String,

    /// Root filesystem: it sets the root partition's type and, unless `--label-only`, is
    /// formatted. XFS is written as v5 (CRC), which IRIX itself cannot mount.
    #[arg(long, value_enum, default_value = "efs")]
    pub fs: SgiFs,

    /// Write the SGI volume header and partition table only; leave the partitions as they are
    /// (unformatted on a new image).
    #[arg(long = "label-only", conflicts_with = "from_dir")]
    pub label_only: bool,

    /// Lay the disk out as an IRIX system disk: swap of this size in slot 1, the root after it.
    #[arg(long)]
    pub swap: Option<String>,

    /// Heads (tracks per cylinder). Must match the geometry the target drive
    /// reports over SCSI: IRIX `fx` rejects the volume header if its geometry
    /// disagrees with the drive, which stops the disk from mounting. The IRIS
    /// emulator and typical SGI SCSI HDDs report 16 heads; change this only for
    /// a drive you know reports otherwise.
    #[arg(long, default_value_t = DEFAULT_HEADS)]
    pub heads: u16,

    /// Sectors per track (512-byte sectors). Like `--heads`, must match the
    /// drive's reported geometry or IRIX `fx` rejects the label. Default 63
    /// (the IRIS emulator's value; 16 × 63 = 1008-sector cylinders).
    #[arg(long, default_value_t = DEFAULT_SECTORS_PER_TRACK)]
    pub sectors: u16,

    /// Approximate total inode count for the EFS root. The formatter scales the
    /// cylinder groups to hit roughly this many inodes. Mutually exclusive with
    /// `--bytes-per-inode`. When neither is given the density is ~1 inode/4 KiB.
    #[arg(long, conflicts_with = "bytes_per_inode")]
    pub inodes: Option<u64>,

    /// EFS inode density, in bytes per inode (smaller = more inodes). Floored at
    /// one inode per 512-byte block. Mutually exclusive with `--inodes`.
    #[arg(long)]
    pub bytes_per_inode: Option<u64>,
}

pub fn run(args: NewSgiHddArgs) -> Result<()> {
    crate::cli::outputs::check_new_output(&args.image, args.overwrite)?;
    let root_fs = match args.fs {
        SgiFs::Efs => SgiRootFs::Efs,
        SgiFs::Xfs => SgiRootFs::Xfs,
    };
    let layout_kind = match &args.swap {
        None => SgiPartitionLayout::DataOnly,
        Some(s) => SgiPartitionLayout::RootSwap {
            swap_bytes: parse_size(s).context("parsing --swap")?,
        },
    };

    let mut opts = SgiHddOptions {
        size_bytes: 0,
        name: args.name.clone(),
        heads: args.heads,
        sectors_per_track: args.sectors,
        bytes_per_inode: 0,
        media: SgiMedia::HardDisk,
        root_fs,
        layout: layout_kind,
        format_root: !args.label_only,
        fit: SgiFit::RoundUp,
    };
    // Resolve the inode density against the disk size (the root is most of the disk).
    let bytes_per_inode =
        |size: u64| resolve_bytes_per_inode(size, args.inodes, args.bytes_per_inode);
    opts.size_bytes = if args.size.eq_ignore_ascii_case("auto") {
        let Some(dir) = &args.from_dir else {
            anyhow::bail!("--size auto needs --from-dir to measure; pass an explicit size instead");
        };
        let (files, dirs, bytes) =
            crate::fs::dir_import::measure_dir_for(dir, &import_options(&args))
                .with_context(|| format!("measuring {}", dir.display()))?;
        // The density depends on the size and the size on the density: settle it in two passes.
        opts.bytes_per_inode = bytes_per_inode(bytes);
        let first = disk_bytes_for_root(files, dirs, bytes, &opts);
        opts.bytes_per_inode = bytes_per_inode(first);
        let projected = disk_bytes_for_root(files, dirs, bytes, &opts).max(first);
        log_stderr(format!(
            "size auto: {files} file(s), {dirs} dir(s), {} MiB of content{} -> {} MiB disk",
            bytes / (1024 * 1024),
            if args.expand_archives || args.expand_gunzip || args.expand_images {
                " (measured as it will land)"
            } else {
                ""
            },
            projected / (1024 * 1024),
        ));
        projected
    } else {
        parse_size(&args.size).context("parsing --size")?
    };
    opts.bytes_per_inode = bytes_per_inode(opts.size_bytes);
    // Stream directly to the output file: the volume header + EFS metadata are
    // written and the rest stays sparse, so even multi-GB disks never
    // materialize the whole image in memory.
    let mut file = std::fs::File::create(&args.image)
        .with_context(|| format!("creating {}", args.image.display()))?;
    let layout = write_sgi_disk(&mut file, &opts)
        .with_context(|| format!("writing {}", args.image.display()))?;
    file.set_len(layout.disk_bytes)
        .with_context(|| format!("sizing {}", args.image.display()))?;

    let fs_name = match root_fs {
        SgiRootFs::Efs => "EFS",
        SgiRootFs::Xfs => "XFS",
    };
    log_stderr(format!(
        "wrote {} ({} bytes, {} MiB) - SGI volume header + {}",
        args.image.display(),
        layout.disk_bytes,
        layout.disk_bytes / (1024 * 1024),
        if args.label_only {
            format!("an unformatted {fs_name} root (label only)")
        } else {
            format!("{fs_name} root")
        },
    ));
    log_stderr(format!(
        "  geometry: {} cyls x {} heads x {} secs/trk x 512 ({} sectors, {}-sector cylinders)",
        layout.cylinders,
        layout.heads,
        layout.sectors_per_track,
        layout.disk_sectors,
        layout.cylinder_sectors,
    ));
    log_stderr(format!(
        "  slot 8 VOLHDR: sectors 0..{}   slot 10 VOLUME: sectors 0..{} (whole disk)",
        layout.volhdr_sectors, layout.disk_sectors,
    ));
    if layout.swap_sectors > 0 {
        log_stderr(format!(
            "  slot 1 swap: sectors {}..{} ({} MiB)",
            layout.swap_first_sector,
            layout.swap_first_sector + layout.swap_sectors,
            (layout.swap_sectors * 512) / (1024 * 1024),
        ));
    }
    log_stderr(format!(
        "  slot 0 {fs_name} root: sectors {}..{} ({} sectors, {} MiB)",
        layout.root_first_sector,
        layout.root_first_sector + layout.root_sectors,
        layout.root_sectors,
        (layout.root_sectors * 512) / (1024 * 1024),
    ));
    if let Some(dir) = &args.from_dir {
        // Drop the write handle before reopening through the normal
        // partition-resolution path.
        drop(file);
        populate(&args, dir, fs_name)?;
    } else if !args.label_only {
        log_stderr(format!(
            "  populate it with: rb-cli import {} <dir>   (or put ...@1 host/file /file)",
            args.image.display(),
        ));
    }
    log_stderr(
        "  note: the header is validated against IRIX 6.5.22 itself (prtvtoc and \
         fx 6.5 both read it); the volume directory is empty, so this is a data \
         disk, not a bootable one.",
    );
    Ok(())
}

/// Import `dir` into the freshly formatted disk's root partition (`fs_name` names it in errors).
fn populate(args: &NewSgiHddArgs, dir: &std::path::Path, fs_name: &str) -> Result<()> {
    use crate::cli::resolve::resolve_partition_rw_forced;
    use crate::fs::dir_import::import_dir;

    if !dir.is_dir() {
        anyhow::bail!("--from-dir: not a directory: {}", dir.display());
    }
    let (file, ctx, commit) = resolve_partition_rw_forced(&args.image, Some(1u32.into()), None)?;
    let mut fs = ctx
        .open_editable(file)
        .map_err(|e| anyhow::anyhow!("opening the new {fs_name} filesystem for writing: {e}"))?;
    let dest = disk_core::filesystem::Filesystem::root(fs.as_filesystem_mut())
        .map_err(|e| anyhow::anyhow!("resolving volume root: {e}"))?;

    let opts = import_options(args);
    let imported = import_dir(&mut *fs, &dest, dir, &opts, &super::import::progress_cb)
        .map_err(|e| anyhow::anyhow!("importing {}: {e}", dir.display()));
    // Flushed even after a failure, so the volume's tables describe what landed (LWR-012).
    let synced = fs.sync_metadata();
    let stats = imported?;
    synced.map_err(|e| anyhow::anyhow!("sync_metadata: {e}"))?;
    commit.commit()?;

    super::import::summarize(dir, "/", &stats, args.expand_archives);
    Ok(())
}

/// The import settings, shared by `--size auto` and the import so the disk fits what lands.
fn import_options(args: &NewSgiHddArgs) -> crate::fs::dir_import::DirImportOptions {
    crate::fs::dir_import::DirImportOptions {
        shared: super::import::shared_options(
            args.force,
            false,
            args.no_permissions,
            args.include_appledouble,
            args.flatten_folders,
            args.line_endings,
        ),
        expand_archives: args.expand_archives,
        flatten_archives: args.flatten_folders,
        expand_gunzip: args.expand_gunzip,
        expand_disk_images: args.expand_images,
        ignore_appledouble: args.exclude_appledouble,
    }
}
