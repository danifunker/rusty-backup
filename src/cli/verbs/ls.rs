//! `rb-cli ls IMG[@N] [PATH]` — list a directory inside a filesystem.
//!
//! Generic across every read-only filesystem the engine layer
//! supports — FAT12/16/32, NTFS, exFAT, HFS, HFS+, ext2/3/4, btrfs,
//! XFS, ProDOS, ISO9660, AFFS, PFS3, SFS, EFS, and any superfloppy
//! the magic-byte sniffer recognizes.

use crate::fs::entry::FileEntryTypeDisplay as _;
use anyhow::{anyhow, bail, Result};
use clap::Args;
use serde::Serialize;

use crate::cli::glob::{collect_matches, compile_patterns};
use crate::cli::img_at::ImageRef;
use crate::cli::logging::{log_stderr, out_stdout};
use crate::cli::output::{emit_csv_or_tsv, emit_envelope, Envelope, OutputFormat};
use crate::cli::resolve::{resolve_partition_streaming_forced_inside, FsDispatchOverride};
use disk_core::filesystem::Filesystem;

#[derive(Debug, Args)]
pub struct LsArgs {
    /// Image reference (`path` or `path@N` for the 1-based partition index).
    pub image: ImageRef,

    /// Path or glob pattern inside the filesystem (use `/` as the
    /// separator). A plain path lists that directory's contents;
    /// patterns containing `*`, `?`, `[`, or `{` walk the volume and
    /// emit one line per match. Pass `--literal` to address a path
    /// verbatim when its name contains those characters.
    ///
    /// A literal `/` inside a name (classic-Mac volumes allow it) is written
    /// `\/` (and a literal `\` as `\\`). On HFS / HFS+ you may instead use `:`
    /// as the separator — the native Mac convention — so `/` is just data:
    /// `:System Folder:Oxyd b/w`.
    #[arg(default_value = "/")]
    pub path: String,

    /// Exclude paths matching this glob. Repeatable.
    /// Exclude always wins over `--include` / a positional path.
    #[arg(long = "exclude")]
    pub exclude: Vec<String>,

    /// Treat the path as an exact, literal path: never interpret `*`, `?`,
    /// `[`, `]`, `{`, `}` as glob metacharacters. Use for names that contain
    /// those characters. Conflicts with `--exclude`.
    #[arg(
        short = 'L',
        long = "literal",
        alias = "no-glob",
        conflicts_with = "exclude"
    )]
    pub literal: bool,

    /// Treat case-insensitively, regardless of the target's native rule.
    #[arg(long, conflicts_with = "case_sensitive")]
    pub ignore_case: bool,

    /// Treat case-sensitively, regardless of the target's native rule.
    #[arg(long, conflicts_with = "ignore_case")]
    pub case_sensitive: bool,

    /// Show each entry's Unix permissions and owner. On a Linux/Unix image the
    /// owner ids are resolved to names via the image's own `/etc/passwd` and
    /// `/etc/group` (falling back to the raw numbers where there's no entry).
    #[arg(short = 'o', long = "owner")]
    pub owner: bool,

    /// Show each entry's modification date, as the filesystem displays it.
    #[arg(short = 't', long = "time")]
    pub time: bool,

    /// Also list deleted entries the filesystem can still read (QNX 2). They
    /// are named `NAME [deleted]` and can be extracted with `get --deleted`.
    #[arg(long)]
    pub deleted: bool,

    /// Password for encrypted containers (WinImage IMZ, password-protected
    /// `.zip` disks) or an encrypted filesystem (APFS FileVault — the volume
    /// password or personal recovery key).
    #[arg(long)]
    pub password: Option<String>,

    /// For a `.zip` holding more than one disk image, the archive entry to
    /// open (e.g. `--inside backup.img`). Matched by exact name, then case-
    /// insensitively, then by basename. Ignored for non-zip sources.
    #[arg(long = "inside", value_name = "NAME")]
    pub inside: Option<String>,

    /// Output format. `ls` is flat-tabular, so csv and tsv are in scope
    /// alongside json and yaml.
    #[arg(long, value_enum, default_value_t = OutputFormat::Text, global = false)]
    pub format: OutputFormat,

    #[command(flatten)]
    pub fs_override: FsDispatchOverride,
}

/// One listing row. Every field is always present so the CSV header is stable
/// across volumes; a filesystem that carries none of a column leaves it null.
#[derive(Debug, Serialize)]
struct LsRow {
    kind: &'static str,
    name: String,
    size: u64,
    type_code: Option<String>,
    creator_code: Option<String>,
    mode: Option<String>,
    uid: Option<u32>,
    gid: Option<u32>,
    owner: Option<String>,
    modified: Option<String>,
}

impl LsRow {
    fn from_entry(
        entry: &disk_core::entry::FileEntry,
        display_name: &str,
        id_names: Option<&disk_core::id_names::IdNameMap>,
    ) -> Self {
        Self {
            kind: kind_of(entry).trim_end(),
            name: display_name.to_string(),
            size: entry.size,
            type_code: entry.type_code_display(),
            creator_code: entry.creator_code_display(),
            mode: entry.mode_string(),
            uid: entry.uid,
            gid: entry.gid,
            // Resolving ids to names needs the image's own passwd/group, which
            // is only read under `--owner`.
            owner: match (id_names, entry.uid, entry.gid) {
                (Some(_), _, _) if entry.owner_label.is_some() => entry.owner_label.clone(),
                (Some(names), Some(u), Some(g)) => Some(names.format_owner(u, g)),
                _ => None,
            },
            modified: entry.modified.clone(),
        }
    }
}

/// Emit collected rows in a structured format. Text never reaches here — it
/// stays on [`print_entry`] so its column layout is untouched.
fn emit_rows(format: OutputFormat, rows: &[LsRow]) -> Result<()> {
    match format {
        OutputFormat::Json | OutputFormat::Yaml => emit_envelope(format, &Envelope::ok(rows)),
        OutputFormat::Csv | OutputFormat::Tsv => emit_csv_or_tsv(format, rows),
        OutputFormat::Text => unreachable!("text is printed as it goes"),
    }
}

pub fn run(args: LsArgs) -> Result<()> {
    // Remote source: `rb-cli ls rb://host:port/img@N /path`. The daemon parses
    // the filesystem and returns the listing; we never pull raw blocks.
    #[cfg(feature = "remote")]
    if let Some(rref) = crate::remote::RemoteRef::parse(&args.image.path.to_string_lossy()) {
        return remote_ls(&rref, args.image.partition, &args.path, args.format);
    }

    let pw_bytes = args.password.as_deref().map(|s| s.as_bytes());
    let (reader, mut ctx) = resolve_partition_streaming_forced_inside(
        &args.image.path,
        args.image.partition,
        pw_bytes,
        args.fs_override.fs_type.as_deref(),
        args.inside.as_deref(),
    )
    .map_err(|e| crate::cli::optical_hint::with_optical_hint(e, &args.image.path))?;
    args.fs_override.apply(&mut ctx);
    log_stderr(&ctx.label);
    let mut fs = ctx.open_ro(reader, args.password.as_deref()).map_err(|e| {
        crate::cli::optical_hint::with_optical_hint(
            anyhow!("opening filesystem: {e}"),
            &args.image.path,
        )
    })?;
    if args.deleted && !fs.set_show_deleted(true) {
        bail!("{} volumes keep no readable deleted entries", fs.fs_type());
    }

    // Volume-level advisory: surface the blessed System Folder (HFS / HFS+)
    // so users see what's currently bootable without a separate `bless show`.
    // Goes to stderr to keep stdout parse-clean. No-op on filesystems that
    // don't support blessing or volumes with none set.
    if let Some(info) = super::bless::blessed_info(&mut *fs) {
        log_stderr(format!(
            "Blessed System Folder: {}",
            super::bless::format_blessed(&info)
        ));
    }

    // With neither flag, match the way the filesystem looks names up (LFI-005).
    let case_insensitive = crate::cli::glob::case_insensitive(
        args.ignore_case,
        args.case_sensitive,
        fs.case_insensitive_lookup(),
    );

    // `--owner`: build the uid/gid → name map once from the image's own account
    // files. Cheap and best-effort; an image with no `/etc/passwd` yields an
    // empty map and we fall back to raw numbers.
    let id_names = if args.owner {
        disk_core::id_names::IdNameMap::from_filesystem(&mut *fs)
    } else {
        disk_core::id_names::IdNameMap::default()
    };

    // `--literal` forces the exact-path branch even when the name contains
    // glob metacharacters. A colon-grammar path (HFS / HFS+ with `:`) is always
    // an exact path — it addresses a literal `/`-bearing name — so it never globs.
    let use_glob = !args.literal
        && !colon_mode(&*fs, &args.path)
        && (has_glob_chars(&args.path) || !args.exclude.is_empty());

    if use_glob {
        // Glob path — walk the volume.
        let includes = compile_patterns(&args.path, case_insensitive)?;
        let mut excludes = Vec::new();
        for ex in &args.exclude {
            excludes.extend(compile_patterns(ex, case_insensitive)?);
        }
        let matches = collect_matches(&mut *fs, &includes, &excludes)?;
        if args.format == OutputFormat::Text {
            for (_, entry, full) in matches {
                let shown = terminal_safe(&full);
                print_entry(&entry, &shown, args.owner.then_some(&id_names), args.time);
            }
            return Ok(());
        }
        let rows: Vec<LsRow> = matches
            .iter()
            .map(|(_, entry, full)| LsRow::from_entry(entry, full, args.owner.then_some(&id_names)))
            .collect();
        return emit_rows(args.format, &rows);
    }

    // Literal path: directory listing.
    let entry = resolve_path(&mut *fs, &args.path)?;
    if !entry.is_directory() {
        bail!("not a directory: {}", args.path);
    }
    let children = fs
        .list_directory(&entry)
        .map_err(|e| anyhow!("list_directory: {e}"))?;
    if args.format == OutputFormat::Text {
        for c in children {
            // A NeXTSTEP / EUC name's raw bytes print as `\xNN` rather than as placeholder glyphs.
            let shown = terminal_safe(&c.name);
            print_entry(&c, &shown, args.owner.then_some(&id_names), args.time);
        }
        return Ok(());
    }
    let rows: Vec<LsRow> = children
        .iter()
        .map(|c| LsRow::from_entry(c, &c.name, args.owner.then_some(&id_names)))
        .collect();
    emit_rows(args.format, &rows)
}

/// Remote directory listing over an `rb://` reference. Lists either the
/// daemon's host filesystem (`rb://host/` or a host directory) or the contents
/// of an image on it (`rb://host/img@N`), auto-detected. Literal paths only —
/// globbing would need server-side volume walking, deferred.
#[cfg(feature = "remote")]
fn remote_ls(
    rref: &crate::remote::RemoteRef,
    partition: Option<crate::cli::img_at::PartSelector>,
    path: &str,
    format: OutputFormat,
) -> Result<()> {
    if has_glob_chars(path) {
        bail!("glob patterns aren't supported over rb:// yet (literal paths only)");
    }
    let mut session = crate::remote::RemoteSession::connect(&rref.addr())?;

    // With no `@N` the rb:// path could be a host directory to browse or a
    // (superfloppy) image file to open — ask the daemon which it is.
    if partition.is_none() {
        let (exists, is_dir) = session.host_stat(&rref.path)?;
        if !exists {
            bail!("no such path on the remote: {}", rref.path);
        }
        if is_dir {
            return emit_wire_entries(format, &session.list_host_dir(&rref.path)?);
        }
    }

    let opened = session.open_image(&rref.path, partition)?;
    log_stderr(opened.label);
    let entries = session.list_dir(opened.handle, path)?;
    emit_wire_entries(format, &entries)
}

/// Emit a remote listing in the requested format, matching the local shapes.
#[cfg(feature = "remote")]
fn emit_wire_entries(
    format: OutputFormat,
    entries: &[crate::remote::protocol::WireEntry],
) -> Result<()> {
    if format == OutputFormat::Text {
        for entry in entries {
            print_wire_entry(entry);
        }
        return Ok(());
    }
    let rows: Vec<LsRow> = entries.iter().map(wire_row).collect();
    emit_rows(format, &rows)
}

#[cfg(feature = "remote")]
fn wire_row(entry: &crate::remote::protocol::WireEntry) -> LsRow {
    LsRow {
        kind: if entry.is_dir() { "DIR" } else { "FILE" },
        name: entry.name.clone(),
        size: entry.size,
        type_code: crate::fs::entry::display_file_type(
            entry.type_code.as_ref(),
            entry.prodos_file_type,
        ),
        creator_code: entry
            .creator_code
            .as_ref()
            .map(fs_mac::hfs_common::decode_ostype),
        // The wire protocol carries no mode / ownership / date today.
        mode: None,
        uid: None,
        gid: None,
        owner: None,
        modified: None,
    }
}

/// Mirror of [`print_entry`] for a [`crate::remote::protocol::WireEntry`].
#[cfg(feature = "remote")]
fn print_wire_entry(entry: &crate::remote::protocol::WireEntry) {
    let kind = if entry.is_dir() { "DIR " } else { "FILE" };
    let t = crate::fs::entry::display_file_type(entry.type_code.as_ref(), entry.prodos_file_type);
    let cr = entry
        .creator_code
        .as_ref()
        .map(fs_mac::hfs_common::decode_ostype);
    let t = t.as_deref().unwrap_or("    ");
    let cr = cr.as_deref().unwrap_or("    ");
    out_stdout(format!(
        "{kind}  {:>10}  {t} {cr}  {}",
        entry.size,
        terminal_safe(&entry.name)
    ));
}

fn print_entry(
    entry: &disk_core::entry::FileEntry,
    display_name: &str,
    id_names: Option<&disk_core::id_names::IdNameMap>,
    time: bool,
) {
    let kind = kind_of(entry);
    // A symlink's target follows its name, as `ls -l` shows it.
    let display_name = match (&entry.entry_type, &entry.symlink_target) {
        (disk_core::entry::EntryType::Symlink, Some(t)) => {
            format!("{display_name} -> {}", terminal_safe(t))
        }
        _ => display_name.to_string(),
    };
    let date = if time {
        format!("{:<19}  ", entry.modified.as_deref().unwrap_or("-"))
    } else {
        String::new()
    };
    // `--owner`: lead with permissions + resolved owner instead of the
    // Mac type/creator columns, which are empty on a Unix image anyway.
    if let Some(names) = id_names {
        let perms = entry.mode_string().unwrap_or_else(|| "---------".into());
        let owner = match (&entry.owner_label, entry.uid, entry.gid) {
            (Some(label), _, _) => label.clone(),
            (None, Some(u), Some(g)) => names.format_owner(u, g),
            _ => "-".into(),
        };
        let attrs = entry
            .native_attrs
            .as_deref()
            .map(|a| format!("  ({a})"))
            .unwrap_or_default();
        out_stdout(format!(
            "{kind}  {perms}  {:>18}  {:>10}  {date}{display_name}{attrs}",
            owner, entry.size
        ));
        return;
    }
    let t = entry.type_code_display();
    let cr = entry.creator_code_display();
    let t = t.as_deref().unwrap_or("    ");
    let cr = cr.as_deref().unwrap_or("    ");
    out_stdout(format!(
        "{kind}  {:>10}  {t} {cr}  {date}{display_name}",
        entry.size
    ));
}

/// The listing's kind column: `DIR `, `LINK` or `FILE` (devices and other specials list as files).
fn kind_of(entry: &disk_core::entry::FileEntry) -> &'static str {
    match entry.entry_type {
        disk_core::entry::EntryType::Directory => "DIR ",
        disk_core::entry::EntryType::Symlink => "LINK",
        _ => "FILE",
    }
}

fn has_glob_chars(s: &str) -> bool {
    s.chars().any(|c| matches!(c, '*' | '?' | '[' | '{'))
}

/// True when `path` should be parsed with the colon grammar: only on a
/// filesystem that reserves `:` (HFS / HFS+) and only when the path actually
/// uses a `:` (so a plain `/`-path on HFS keeps working, with `\/` available
/// for a slash inside a name).
pub fn colon_mode(fs: &dyn Filesystem, path: &str) -> bool {
    fs.uses_colon_paths() && path.contains(':')
}

/// A name for the terminal: raw bytes as `\xNN`, and control characters too, so a hostile name
/// carrying ESC cannot drive the terminal (LFI-022).
fn terminal_safe(name: &str) -> String {
    let shown = disk_core::raw_name::display(name);
    if !shown.chars().any(char::is_control) {
        return shown.into_owned();
    }
    shown
        .chars()
        .map(|c| match c.is_control() {
            true => format!("\\x{:02X}", c as u32),
            false => c.to_string(),
        })
        .collect()
}

/// Walk `path` inside a generic filesystem, one component at a time.
///
/// The path is tokenised with [`crate::cli::parse::split_image_path`], so a
/// literal `/` inside a name can be addressed as `\/` (slash grammar) or by
/// using `:` separators on HFS / HFS+ (colon grammar). See that function.
pub fn resolve_path(fs: &mut dyn Filesystem, path: &str) -> Result<disk_core::entry::FileEntry> {
    let colon = colon_mode(fs, path);
    let components = crate::cli::parse::split_image_path(path, colon);
    resolve_components(fs, &components)
}

/// Walk a path given as already-decoded components (no further splitting).
pub fn resolve_components(
    fs: &mut dyn Filesystem,
    components: &[String],
) -> Result<disk_core::entry::FileEntry> {
    match resolve_components_strict(fs, components) {
        Ok(entry) => Ok(entry),
        Err(strict_err) => {
            // An unescaped path (Commander's remote apply) may split a slash-bearing name.
            let parts: Vec<&str> = components.iter().map(String::as_str).collect();
            match disk_core::filesystem::resolve_components_joined(fs, &parts, false) {
                Ok(Some(entry)) => Ok(entry),
                _ => Err(strict_err),
            }
        }
    }
}

fn resolve_components_strict(
    fs: &mut dyn Filesystem,
    components: &[String],
) -> Result<disk_core::entry::FileEntry> {
    let fold_case = fs.case_insensitive_lookup();
    let mut current = fs.root().map_err(|e| anyhow!("root: {e}"))?;
    for component in components {
        // A name under a file is not there, like any other missing path.
        if !current.is_directory() {
            return Err(crate::cli::exit::not_found(format!(
                "path component not found: {component} ({} is a file)",
                current.name
            )));
        }
        let children = fs
            .list_directory(&current)
            .map_err(|e| anyhow!("list_directory: {e}"))?;
        // Exact case first; fall back to the filesystem's native folding.
        let mut idx = children.iter().position(|c| &c.name == component);
        if idx.is_none() && fold_case {
            idx = children
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(component));
        }
        let next = idx
            .map(|i| children.into_iter().nth(i).expect("index within listing"))
            .ok_or_else(|| {
                crate::cli::exit::not_found(format!("path component not found: {component}"))
            })?;
        current = next;
    }
    Ok(current)
}

/// Resolve the parent directory of `path` and return `(parent_entry, basename)`,
/// decoding with the same escape / colon rules as [`resolve_path`]. Used by the
/// write verbs (`put`, `mkdir`, `rm`) so the leaf name they create / delete is
/// the decoded component (e.g. a literal `Oxyd b/w`).
pub fn resolve_parent(
    fs: &mut dyn Filesystem,
    path: &str,
) -> Result<(disk_core::entry::FileEntry, String)> {
    let colon = colon_mode(fs, path);
    // A write verb names its target last; `/Apps/Old/..` would make it `/Apps` (rm -r deleted
    // the parent), so `.` and `..` there are refused as POSIX rm does.
    let last = path.trim_end_matches('/').rsplit('/').next().unwrap_or("");
    if !colon && matches!(last, "." | "..") {
        anyhow::bail!("{path:?} ends in {last:?}; name the entry itself");
    }
    let (parent_components, name) = crate::cli::parse::split_image_parent(path, colon);
    let parent = resolve_components(fs, &parent_components)?;
    Ok((parent, name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_with_control_bytes_print_escaped() {
        assert_eq!(terminal_safe("a\u{1b}[2Jb"), "a\\x1B[2Jb");
        assert_eq!(terminal_safe("plain"), "plain");
    }
    use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions, EditableFilesystem};
    use fs_mac::hfs::{create_blank_hfs, HfsFilesystem};
    use std::io::Cursor;

    /// Build a blank HFS volume holding `/Oxyd 3.6/Oxyd b/w` — a folder with a
    /// child file whose name contains a literal `/` (legal on classic-Mac
    /// volumes). Returns the opened filesystem.
    fn hfs_with_slash_named_file() -> HfsFilesystem<Cursor<Vec<u8>>> {
        let img = create_blank_hfs(8 * 1024 * 1024, 4096, "Test").unwrap();
        let mut fs = HfsFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let folder = fs
            .create_directory(&root, "Oxyd 3.6", &CreateDirectoryOptions::default())
            .unwrap();
        let data = b"app";
        let mut reader: &[u8] = data;
        fs.create_file(
            &folder,
            "Oxyd b/w",
            &mut reader,
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        fs.sync_metadata().unwrap();
        fs
    }

    #[test]
    fn resolve_slash_name_via_backslash_escape() {
        let mut fs = hfs_with_slash_named_file();
        let entry = resolve_path(&mut fs, r"/Oxyd 3.6/Oxyd b\/w").unwrap();
        assert_eq!(entry.name, "Oxyd b/w");
        assert!(!entry.is_directory());
    }

    #[test]
    fn resolve_slash_name_via_colon_grammar() {
        let mut fs = hfs_with_slash_named_file();
        let entry = resolve_path(&mut fs, ":Oxyd 3.6:Oxyd b/w").unwrap();
        assert_eq!(entry.name, "Oxyd b/w");
        assert!(!entry.is_directory());
    }

    #[test]
    fn unescaped_slash_name_resolves_by_rejoining_components() {
        // No folder `Oxyd b` exists, so the fallback rejoins `Oxyd b` + `w` into the real name.
        let mut fs = hfs_with_slash_named_file();
        let entry = resolve_path(&mut fs, "/Oxyd 3.6/Oxyd b/w").unwrap();
        assert_eq!(entry.name, "Oxyd b/w");
        assert!(resolve_path(&mut fs, "/Oxyd 3.6/Nope/w").is_err());
    }

    #[test]
    fn resolve_parent_returns_decoded_slash_basename() {
        let mut fs = hfs_with_slash_named_file();
        let (parent, name) = resolve_parent(&mut fs, r"/Oxyd 3.6/Oxyd b\/w").unwrap();
        assert!(parent.is_directory());
        assert_eq!(parent.name, "Oxyd 3.6");
        assert_eq!(name, "Oxyd b/w");
    }

    #[test]
    fn ntfs_path_lookup_folds_case() {
        use fs_pc::ntfs::NtfsFilesystem;
        use fs_pc::ntfs_format::{create_ntfs, NtfsFormatParams, NtfsGeometry};
        use std::io::{Seek, SeekFrom};

        let mut cur = Cursor::new(Vec::new());
        create_ntfs(
            &mut cur,
            &NtfsFormatParams {
                total_size: 16 * 1024 * 1024,
                geometry: NtfsGeometry::with_cluster_size(4096, 512).unwrap(),
                mft_records_hint: 64,
                label: None,
            },
        )
        .unwrap();
        cur.seek(SeekFrom::Start(0)).unwrap();
        let mut fs = NtfsFilesystem::open(cur, 0).unwrap();
        let root = fs.root().unwrap();
        let dir = fs
            .create_directory(&root, "MyDir", &CreateDirectoryOptions::default())
            .unwrap();
        let data = b"payload";
        let mut reader: &[u8] = data;
        fs.create_file(
            &dir,
            "KernelBase.dll",
            &mut reader,
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        // NTFS is case-insensitive: any casing must resolve to the one file.
        for p in [
            "/MyDir/KernelBase.dll",
            "/mydir/KERNELBASE.DLL",
            "/MYDIR/kernelbase.dll",
        ] {
            let entry = resolve_path(&mut fs, p).unwrap_or_else(|e| panic!("{p}: {e}"));
            assert_eq!(entry.name, "KernelBase.dll");
        }
        assert!(resolve_path(&mut fs, "/MyDir/NoSuchFile.dll").is_err());
    }
}
