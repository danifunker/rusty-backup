//! `rb-cli optical new {mac-hfs|mac-hfsplus} IMG.iso --size 600M [--name LABEL]`
//! — Build a classic-Mac CD-ROM image: an Apple Partition Map at block 0 with
//! one `Apple_HFS` partition holding a blank HFS or HFS+ volume. That is what a
//! Mac CD-ROM is on the wire — the Apple CD-ROM driver presents 512-byte
//! logical blocks to the ROM, so the map uses 512-byte blocks even though the
//! medium's sectors are 2048 bytes.
//!
//! No ISO 9660 volume descriptor is written, so the disc is Mac-only (a hybrid
//! HFS / ISO 9660 disc needs an ISO 9660 mastering engine, which this tool
//! doesn't have). HFS+ discs are readable by Mac OS 8.1 and later; pick
//! `mac-hfs` for anything older.
//!
//! Same shape as `optical new sgi-efs`: `--from-dir` formats and populates in
//! one step, `--size auto` then sizes the disc to the tree, and the image is
//! streamed to the file so a full CD never materializes in RAM. Without
//! `--from-dir` the disc comes out blank and `rb-cli import` / `put` fill it.

use anyhow::Result;
use clap::Args;
use std::path::PathBuf;

use crate::partition::mac_cd_builder::MacCdFs;

#[derive(Debug, Args)]
pub struct NewMacCdromArgs {
    /// Image file to create (conventionally `.iso`).
    pub image: PathBuf,

    /// Replace the image if it already exists.
    #[arg(long)]
    pub overwrite: bool,

    /// Disc size (plain bytes or `K`/`M`/`G` suffixes, e.g. `600M`), or `auto`
    /// to size it to `--from-dir` plus filesystem overhead and headroom.
    /// Defaults to 600M (a CD-R); keep an explicit size at or below your target
    /// media (~650-700 MiB for a CD), and use `auto` for an image you intend to
    /// mount rather than burn.
    #[arg(long, default_value = "600M")]
    pub size: String,

    /// Populate the disc from this host directory after formatting it. The
    /// directory's *contents* land at the volume root.
    #[arg(long = "from-dir")]
    pub from_dir: Option<PathBuf>,

    /// With `--from-dir`: unpack archives found in the tree into a directory
    /// named after each, instead of copying them in verbatim. Classic Mac
    /// archives (`.sit`, `.sea`, `.cpt`, `.hqx`, `.mar`, Mac `.zip`) land with both forks
    /// and their Finder type/creator intact - a disc the target Mac can run
    /// straight off, rather than one it has to unstuff first. Tar archives are
    /// unpacked too. `--size auto` measures what they unpack to.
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

    /// With `--from-dir`: overwrite entries that already exist rather than
    /// failing on the collision.
    #[arg(long, requires = "from_dir")]
    pub force: bool,

    /// With `--from-dir`: import macOS AppleDouble sidecars (`._*`) too. Off by
    /// default because the resource fork they carry is imported into the Mac
    /// volume's own resource fork instead.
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

    /// Volume name, as it appears on the Mac desktop. HFS truncates at 27 Mac
    /// Roman bytes. Defaults to `rusty-backup`.
    #[arg(long, default_value = "rusty-backup")]
    pub name: String,

    /// Allocation block size in bytes. HFS wants a multiple of 512 and auto-
    /// picks the smallest that keeps the volume inside its 65535-block ceiling;
    /// HFS+ wants a power of two in [512, 4096] and defaults to 4096.
    #[arg(long = "block-size")]
    pub block_size: Option<u32>,
}

pub fn run(fs: MacCdFs, args: NewMacCdromArgs) -> Result<()> {
    // The model's builder, shared with Build Disk: a refused size or a failed write leaves an
    // existing output untouched, which the verb's own create-then-write did not (LWR-014).
    let mut req = request(&args, fs);
    req.mac_block_size = args.block_size;
    crate::cli::verbs::import::build_cd_verb(&args.image, req, &args.size, args.overwrite)
}

/// The shared disc request these flags describe; HFS keeps no Unix permissions.
fn request(args: &NewMacCdromArgs, fs: MacCdFs) -> crate::model::cd_build::CdRequest {
    use crate::model::cd_build::{CdImport, CdLayout, CdRequest};
    let layout = match fs {
        MacCdFs::Hfs => CdLayout::MacHfs,
        MacCdFs::HfsPlus => CdLayout::MacHfsPlus,
    };
    CdRequest {
        size: None,
        name: args.name.clone(),
        from_dir: args.from_dir.clone(),
        import: CdImport {
            expand_archives: args.expand_archives,
            expand_gunzip: args.expand_gunzip,
            expand_images: args.expand_images,
            force: args.force,
            include_appledouble: args.include_appledouble,
            ignore_appledouble: args.exclude_appledouble,
            ..CdImport::default()
        },
        mac_block_size: args.block_size,
        ..CdRequest::new(layout)
    }
}
