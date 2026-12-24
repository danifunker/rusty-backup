//! Single source of truth for the disk-image file extensions Rusty Backup
//! recognizes.
//!
//! Both the GUI file-dialog filters and the OS file-association registration
//! consume these lists, so adding support for a new container format means
//! editing exactly one place. Previously each `add_filter` call site carried
//! its own hand-maintained list and they had drifted (the restore tab was
//! missing `hda`/`hdv`/`dmg`/`chd` that inspect/backup listed).
//!
//! On Windows the association registrar (see `os::windows`) reads
//! [`association_exts`] at runtime, so a self-update that extends this list
//! re-registers the new extensions on next launch without a reinstaller.
//! On macOS/Linux the equivalent metadata (`Info.plist` `CFBundleDocumentTypes`,
//! `.desktop` `MimeType=`) is generated from these same lists at build time.
//!
//! [`association_exts`] is per-target: [`NON_ASSOCIATED_EXTS`] is subtracted
//! everywhere (picker-only formats like `.zip`), and [`OS_EXCLUDED_ASSOC_EXTS`]
//! is subtracted on macOS only (Apple owns `.dmg`), so the Windows/Linux builds
//! register `.dmg` while the macOS build does not.

/// Disk-image extensions for rfd file pickers — the canonical set plus
/// uppercase variants of the case-sensitive container formats (rfd matches
/// extensions case-sensitively on some platforms, so `.GHO` / `.HFV` need
/// explicit entries to be selectable).
pub const DISK_IMAGE_EXTS: &[&str] = &[
    "vhd",
    "img",
    "raw",
    // A bare SquashFS root (Buildroot and other appliance images ship one
    // alongside the disk image); opens as a superfloppy via its `hsqs` magic.
    "squashfs",
    // An AppImage is an ELF stub with a SquashFS appended; the payload opens
    // in place. Listed in both cases because the tooling ships them
    // capitalised and the picker matches literally.
    "appimage",
    "AppImage",
    "bin",
    "iso",
    "dd",
    "hda",
    "hdv",
    "2mg",
    "dmg",
    "po",
    "do",
    "dsk",
    "dc42",
    "woz",
    "moof",
    "chd",
    "adf",
    // Atari ST: MSA archives (decoded by `image_prep`) and the raw `.st` they produce (MJB-016).
    "msa",
    "st",
    "hdf",
    "adz",
    "hdz",
    "imz",
    "vmdk",
    "qcow2",
    "qcow",
    // VirtualBox, Hyper-V, Parallels (`hds` is below) and QED, read-only.
    "vdi",
    "vhdx",
    "hdd",
    "qed",
    // PC-98 emulators (`hdd` is above), and EnCase forensic images.
    "hdi",
    "nhd",
    "fdi",
    "e01",
    "aff",
    "s01",
    "gho",
    "ghs",
    "GHO",
    "GHS",
    "hfv",
    "HFV",
    "d88",
    "xdf",
    "hdm",
    "dim",
    "hds",
    "ima",
    // Plain sector floppies under the names WinImage, Virtual PC and the size-named dumps use.
    "vfd",
    "flp",
    "360",
    "720",
    "12",
    "144",
    "288",
    "d64",
    "d71",
    "d81",
    "g64",
    "g71",
    "scp",
    "hfe",
    "a2r",
    "imd",
    // TeleDisk and CopyQM archives, and Apple II nibble dumps.
    "td0",
    "cqm",
    "nib",
    "nb2",
    // TRS-80 and SAM Coupe floppies.
    "jv1",
    "jv3",
    "dmk",
    "mgt",
    "sad",
    // ZX Spectrum, Adam, Thomson, VZ and BK disks.
    "mdr",
    "scl",
    "opd",
    "opu",
    "ddp",
    "fd",
    "dvz",
    "bkd",
    "emu",
    "d80",
    "d82",
    "atr",
    "xfd",
    "jvc",
    "vdk",
    "ssd",
    "dsd",
    "trd",
    "pdi",
    "bfs",
    "copydisk",
    "altodisk",
    "zdisk",
    "zdelta",
    "dsk80",
    "dsk300",
    "dsk44",
    "zip",
    "gz",
    // `.img.xz`, the Raspberry Pi / usbode release shape.
    "xz",
    "cbk",
    "dart",
    "sparseimage",
    "smi",
    // NeXT magneto-optical media, ECC-coded sectors and all.
    "od",
    // Sun QIC tape images (SUN2TAPE), browsed as a filesystem.
    "qic",
    "tap",
    // MAME's Apollo Winchester: 1056-byte blocks, a 32-byte header in front of each.
    "awd",
];

/// Extensions that appear in the GUI file-picker dropdown (so a user can
/// browse to one) but are intentionally NOT registered as OS file
/// associations. `.zip` is the canonical case: Rusty Backup can open a
/// `.zip` holding a RAW disk image, but it must not become the system
/// handler for *every* `.zip` the user double-clicks. Filtered out of
/// [`association_exts`].
// `.iso` and `.bin` belong to the OS disc mounter and to every firmware dump (MJB-018).
pub const NON_ASSOCIATED_EXTS: &[&str] = &["zip", "gz", "xz", "st", "iso", "bin"];

/// Extensions excluded from OS file-association registration **on macOS only**,
/// because macOS itself owns the format. `.dmg` is Apple's disk-image type
/// (`com.apple.disk-image`, handled by the system DiskImageMounter), so on a
/// Mac we must not seize its default association — we still open `.dmg` from the
/// in-app picker, we just leave the OS handler alone. On non-Apple systems
/// (Windows / Linux) `.dmg` has no native owner, so we DO register for it there
/// (this list is empty off macOS). Subtracted at the [`association_exts`]
/// choke-point, so the split is automatic per build target.
#[cfg(target_os = "macos")]
pub const OS_EXCLUDED_ASSOC_EXTS: &[&str] = &["dmg", "sparseimage"];
#[cfg(not(target_os = "macos"))]
pub const OS_EXCLUDED_ASSOC_EXTS: &[&str] = &[];

/// Optical disc-image extensions (CD/DVD images), a distinct picker group.
///
/// Includes the video-game console containers the `opticaldiscs` crate opens
/// (Dreamcast `.gdi` and the Nintendo GameCube/Wii family), so the Optical tab
/// picker shows them. Keep this in sync with
/// `opticaldiscs::formats::supported_extensions()` — the crate is optional
/// (behind the `optical` feature) so we can't reference it from this always-on
/// module; the regression test `optical_game_disc_exts_present` guards drift.
pub const OPTICAL_EXTS: &[&str] = &[
    "iso", "bin", "cue", "chd", "toast", "img", // Dreamcast GD-ROM track descriptor.
    "gdi", // Nintendo GameCube / Wii containers (nod crate).
    "gcm", "rvz", "wbfs", "ciso", "gcz", "wia", "tgc", "nfs",
];

/// Macintosh archive / encoding extensions (StuffIt + Compact Pro + BinHex), a
/// picker group for the Archives tab. Includes uppercase variants for
/// case-sensitive pickers; new entries are lowercase-only (`cpt`).
pub const MAC_ARCHIVE_EXTS: &[&str] = &["sit", "hqx", "sea", "cpt", "mar", "SIT", "HQX", "SEA"];

/// Extra extensions shown in the Archives-tab Browse picker for MacBinary
/// files, *in addition to* [`MAC_ARCHIVE_EXTS`]. Deliberately kept out of
/// `MAC_ARCHIVE_EXTS` (which drives content-routing / the source-picker
/// redirect): `.bin` is overwhelmingly a raw disk/optical image, so it stays a
/// disk image by default and is only treated as a Mac archive when
/// `macarchive::detect::detect_mac_archive` confirms MacBinary on the actual
/// bytes. This list only widens the *picker filter* so a user can select a
/// `.bin` to inspect in the Archives tab; the content sniff is still the gate.
pub const MACBINARY_PICKER_EXTS: &[&str] = &["bin", "macbin"];

/// Extra extensions shown in the Archives-tab Browse picker for MacZip
/// archives. `.zip` is content-overloaded (a MacZip archive of Mac files vs. a
/// plain disk-image-in-a-zip — distinguished by `detect_mac_archive` finding a
/// `Mac3` extra field, not by extension), so like [`MACBINARY_PICKER_EXTS`] it
/// stays OUT of [`MAC_ARCHIVE_EXTS`] and [`DISK_IMAGE_EXTS`] keeps `.zip` as a
/// disk image by default.
pub const MACZIP_PICKER_EXTS: &[&str] = &["zip"];

/// Every extension the **Archives tab** Browse picker should surface, so a user
/// can select any archive format the engine knows how to open. This is the
/// single source of truth for that picker and is kept in parity with
/// `macarchive::detect::detect_mac_archive`'s coverage: the canonical Mac
/// archive set ([`MAC_ARCHIVE_EXTS`]) plus the content-overloaded extensions
/// ([`MACBINARY_PICKER_EXTS`], [`MACZIP_PICKER_EXTS`]) that can't live in the
/// routing list. Detection stays content-driven; this only controls which
/// files the dialog shows.
pub fn archives_picker_exts() -> Vec<&'static str> {
    let mut out: Vec<&'static str> = Vec::new();
    for ext in MAC_ARCHIVE_EXTS
        .iter()
        .chain(MACBINARY_PICKER_EXTS)
        .chain(MACZIP_PICKER_EXTS)
    {
        if !out.contains(ext) {
            out.push(ext);
        }
    }
    out
}

/// Lowercased, de-duplicated extensions for OS file-association registration.
/// Registry keys are case-insensitive, so the uppercase picker variants
/// collapse away here.
pub fn association_exts() -> Vec<String> {
    let mut out: Vec<String> = Vec::with_capacity(DISK_IMAGE_EXTS.len());
    for ext in DISK_IMAGE_EXTS {
        let lower = ext.to_ascii_lowercase();
        if NON_ASSOCIATED_EXTS.contains(&lower.as_str())
            || OS_EXCLUDED_ASSOC_EXTS.contains(&lower.as_str())
        {
            continue;
        }
        if !out.contains(&lower) {
            out.push(lower);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn association_exts_are_lowercase_and_unique() {
        let exts = association_exts();
        // Uppercase duplicates collapse: GHO/gho -> gho, etc.
        assert!(exts.contains(&"gho".to_string()));
        assert!(exts.contains(&"hfv".to_string()));
        assert!(exts.contains(&"scp".to_string()) && exts.contains(&"hfe".to_string()));
        assert!(exts.contains(&"emu".to_string()));
        // MOOF (Applesauce Macintosh 3.5" bitstream) is a picker-visible,
        // openable container — guard it against a future extension-list trim.
        assert!(DISK_IMAGE_EXTS.contains(&"moof"));
        assert!(exts.contains(&"moof".to_string()));
        assert!(!exts
            .iter()
            .any(|e| e.chars().any(|c| c.is_ascii_uppercase())));
        // No dupes.
        let mut sorted = exts.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), exts.len());
    }

    #[test]
    fn acorn_dfs_extensions_present() {
        // Single-sided `.ssd` and double-sided `.dsd` Acorn DFS discs are both
        // picker-visible, openable containers — guard the pair against a future
        // extension-list trim (the `.dsd` de-interleave path depends on it).
        assert!(DISK_IMAGE_EXTS.contains(&"ssd"));
        assert!(DISK_IMAGE_EXTS.contains(&"dsd"));
        assert!(association_exts().contains(&"dsd".to_string()));
    }

    #[test]
    fn raw_pc_floppy_extensions_present() {
        for ext in ["vfd", "flp", "360", "720", "12", "144", "288"] {
            assert!(DISK_IMAGE_EXTS.contains(&ext), "{ext}");
            assert!(association_exts().contains(&ext.to_string()), "{ext}");
        }
    }

    #[test]
    fn atari_st_extensions_present() {
        assert!(DISK_IMAGE_EXTS.contains(&"msa") && DISK_IMAGE_EXTS.contains(&"st"));
    }

    #[test]
    fn sun_qic_tape_extension_present() {
        // A `.qic` tape opens in Inspect and Commander as a filesystem (`dsk_tape::sun2tape`).
        assert!(DISK_IMAGE_EXTS.contains(&"qic"));
        assert!(DISK_IMAGE_EXTS.contains(&"tap"));
        assert!(association_exts().contains(&"qic".to_string()));
    }

    #[test]
    fn apollo_awd_extension_present() {
        // MAME's Apollo disk opens as a Domain/OS volume, headers and all.
        assert!(DISK_IMAGE_EXTS.contains(&"awd"));
        assert!(association_exts().contains(&"awd".to_string()));
    }

    #[test]
    fn next_mo_extension_present() {
        // A NeXT MO image is a picker-visible, openable container (its 1296-byte
        // sectors are decoded by `rbformats::next_mo`) — guard it against a
        // future extension-list trim.
        assert!(DISK_IMAGE_EXTS.contains(&"od"));
        assert!(association_exts().contains(&"od".to_string()));
    }

    #[test]
    fn zip_is_picker_only_not_associated() {
        // `.zip` is openable (a RAW disk image inside a zip), so it must
        // appear in the picker dropdown — but Rusty Backup must NOT register
        // as the OS handler for every .zip the user double-clicks. So it
        // lives in DISK_IMAGE_EXTS yet is filtered out of association_exts().
        assert!(
            DISK_IMAGE_EXTS.contains(&"zip"),
            "zip must be in the picker list"
        );
        assert!(
            !association_exts().contains(&"zip".to_string()),
            "zip must NOT be registered as an OS file association"
        );
    }

    #[test]
    fn gz_is_picker_only_not_associated() {
        // `.gz` is openable (a gzip-wrapped disk image, e.g. a `.pdi.gz` Alto /
        // Pilot pack or a gzipped raw image), so it must appear in the picker
        // dropdown — but, exactly like `.zip`, Rusty Backup must NOT become the
        // OS handler for every `.gz` (which is overwhelmingly `.tar.gz` etc.).
        assert!(
            DISK_IMAGE_EXTS.contains(&"gz"),
            "gz must be in the picker list so .pdi.gz is selectable"
        );
        assert!(
            !association_exts().contains(&"gz".to_string()),
            "gz must NOT be registered as an OS file association"
        );
    }

    #[test]
    fn xz_is_picker_only_not_associated() {
        // `.img.xz` flashes and browses, but most `.xz` files are `.tar.xz`: no OS association.
        assert!(DISK_IMAGE_EXTS.contains(&"xz"));
        assert!(!association_exts().contains(&"xz".to_string()));
    }

    #[test]
    fn dmg_associated_except_on_macos() {
        // `.dmg` is a first-class disk image in the picker on every platform.
        assert!(
            DISK_IMAGE_EXTS.contains(&"dmg"),
            "dmg must be in the picker list on all platforms"
        );
        // OS association: registered on non-Apple systems (no native owner),
        // but NOT on macOS, where Apple's DiskImageMounter owns the format.
        let associated = association_exts().contains(&"dmg".to_string());
        #[cfg(target_os = "macos")]
        assert!(
            !associated,
            "dmg must NOT be OS-associated on macOS (Apple owns .dmg)"
        );
        #[cfg(not(target_os = "macos"))]
        assert!(associated, "dmg must be OS-associated on non-Apple systems");
    }

    #[test]
    fn sparseimage_associated_except_on_macos() {
        // `.sparseimage` (Apple UDSP sparse image) is a picker-visible disk
        // image on every platform, but like `.dmg` it's Apple-owned on macOS
        // (DiskImageMounter), so we don't seize its association there.
        assert!(
            DISK_IMAGE_EXTS.contains(&"sparseimage"),
            "sparseimage must be in the picker list on all platforms"
        );
        let associated = association_exts().contains(&"sparseimage".to_string());
        #[cfg(target_os = "macos")]
        assert!(
            !associated,
            "sparseimage must NOT be OS-associated on macOS (Apple owns it)"
        );
        #[cfg(not(target_os = "macos"))]
        assert!(
            associated,
            "sparseimage must be OS-associated on non-Apple systems"
        );
    }

    #[test]
    fn cbk_is_picker_and_associated() {
        // `.cbk` is the cb-dos backup container; the app opens it as a native
        // disk image (inspect/browse/restore), so it belongs in the picker AND,
        // unlike `.zip`/`.gz`, should own its file association (a `.cbk` is
        // always ours — there's no foreign `.cbk` to clobber).
        assert!(
            DISK_IMAGE_EXTS.contains(&"cbk"),
            "cbk must be in the picker list so a .cbk is selectable"
        );
        assert!(
            association_exts().contains(&"cbk".to_string()),
            "cbk should be registered as an OS file association"
        );
    }

    #[test]
    fn os_association_families_present() {
        // Regression pin: each row is a family of extensions that MUST stay in
        // association_exts() so the OS file picker / double-click routing keeps
        // surfacing that format. Dropping one has to be a deliberate table edit.
        let families: &[(&str, &[&str])] = &[
            // Common disk / backup formats. (`.dmg` is asserted separately in
            // `dmg_associated_except_on_macos` because it is macOS-excluded.)
            ("common", &["img", "raw", "vhd", "chd", "adf", "hdf", "hda"]),
            // Sharp X68000 SASI/SCSI HDD images (Human68k engine).
            ("x68000 hdd", &["hda", "hdf", "hds"]),
            // Xerox Alto / Pilot disk packs (BrowseSession Alto branch).
            (
                "alto/pilot pack",
                &[
                    "pdi", "bfs", "copydisk", "altodisk", "zdisk", "zdelta", "dsk300", "dsk80",
                    "dsk44",
                ],
            ),
            // X68000 / PC-98 / FM-7 floppy containers (d88/xdf/hdm/dim).
            ("floppy container", &["d88", "xdf", "hdm", "dim"]),
            // Flux captures and ImageDisk sector dumps (ICON / QNX 2 diskettes among them).
            ("flux / imd", &["scp", "hfe", "a2r", "imd"]),
            ("floppy archive", &["td0", "cqm", "nib", "nb2"]),
            ("trs-80 / sam floppy", &["jv1", "jv3", "dmk", "mgt", "sad"]),
            ("spectrum media", &["mdr", "scl", "opd", "opu"]),
            ("other 8-bit media", &["ddp", "fd", "dvz", "bkd"]),
            // Commodore CBM DOS floppy images (C64/C128/C16/VIC-20/PET cores).
            (
                "cbm disk",
                &["d64", "d71", "d81", "g64", "g71", "d80", "d82"],
            ),
            // Atari 8-bit ATR/XFD (Atari800 core).
            ("atari disk", &["atr", "xfd"]),
            // Acorn DFS single-sided (BBCMicro/AcornElectron cores).
            ("acorn dfs", &["ssd"]),
            // CoCo Disk BASIC / RS-DOS (CoCo2/CoCo3 cores).
            ("coco disk", &["dsk", "jvc", "vdk"]),
            // TR-DOS (ZX Spectrum Beta Disk) flat .trd (ZX-Spectrum core).
            ("trdos disk", &["trd"]),
            // VM disk containers — read, edit in place, and write as backup.
            // `.qcow` is the extensionless-era alias qemu still accepts; UTM
            // writes `.qcow2` for its classic-Mac disks.
            (
                "vm container",
                &[
                    "qcow2", "qcow", "vmdk", "vdi", "vhdx", "hdd", "hds", "qed", "hdi", "nhd",
                    "fdi", "e01", "s01", "aff",
                ],
            ),
        ];
        let exts = association_exts();
        for (family, must) in families {
            for e in *must {
                assert!(
                    exts.contains(&e.to_string()),
                    "{family}: missing extension {e}"
                );
            }
        }
    }

    #[test]
    fn dart_container_present() {
        // DART (compressed Apple/Lisa disk image, `src/rbformats/dart.rs`) must
        // stay a picker-visible disk image. `.image` is deliberately absent (too
        // generic — Lisa/DiskCopy `.image` files are content-detected instead).
        assert!(
            DISK_IMAGE_EXTS.contains(&"dart"),
            "dart disk-image extension dropped"
        );
        assert!(!DISK_IMAGE_EXTS.contains(&"image"), "image is too generic");
    }

    #[test]
    fn optical_game_disc_exts_present() {
        // The video-game console containers opticaldiscs 0.8 added must stay in
        // the Optical-tab picker group. A future cleanup that drops one has to
        // do it deliberately. Mirrors opticaldiscs::formats::supported_extensions().
        for must in [
            "gdi", "gcm", "rvz", "wbfs", "ciso", "gcz", "wia", "tgc", "nfs",
        ] {
            assert!(
                OPTICAL_EXTS.contains(&must),
                "OPTICAL_EXTS missing game-disc extension {must}"
            );
        }
    }

    #[test]
    fn macbinary_picker_is_separate_from_routing_list() {
        // `.bin` must be selectable in the Archives picker but must NOT join
        // MAC_ARCHIVE_EXTS — otherwise every raw `.bin` disk image would be
        // routed to the Mac-archive path by extension. Content detection
        // (detect_mac_archive) is the real gate.
        assert!(MACBINARY_PICKER_EXTS.contains(&"bin"));
        assert!(
            !MAC_ARCHIVE_EXTS.contains(&"bin"),
            "bin must stay out of the content-routing list"
        );
        // And it stays a disk image by default.
        assert!(DISK_IMAGE_EXTS.contains(&"bin"));
    }

    #[test]
    fn maczip_picker_is_separate_from_routing_list() {
        // `.zip` is selectable in the Archives picker but must NOT join
        // MAC_ARCHIVE_EXTS (extension routing) — a plain disk-image-in-a-zip
        // would otherwise be force-routed to the Mac-archive path. It stays a
        // disk image by default; detect_mac_archive (Mac3 field) is the gate.
        assert!(MACZIP_PICKER_EXTS.contains(&"zip"));
        assert!(!MAC_ARCHIVE_EXTS.contains(&"zip"));
        assert!(DISK_IMAGE_EXTS.contains(&"zip"));
    }

    #[test]
    fn archives_picker_covers_every_supported_format() {
        // The Archives-tab Browse picker must surface every archive format the
        // engine can open (detect_mac_archive's coverage): StuffIt (.sit), SEA
        // (.sea), BinHex (.hqx), Compact Pro (.cpt), MAR (.mar), MacBinary
        // (.bin/.macbin), and MacZip (.zip). If a new format is added to the
        // classifier, add its picker extension here too.
        let picker = archives_picker_exts();
        for must in ["sit", "hqx", "sea", "cpt", "mar", "bin", "macbin", "zip"] {
            assert!(
                picker.contains(&must),
                "Archives picker is missing supported format .{must}"
            );
        }
        // Superset of the routing list, and de-duplicated.
        for ext in MAC_ARCHIVE_EXTS {
            assert!(picker.contains(ext), "picker dropped routing ext {ext}");
        }
        let mut sorted = picker.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), picker.len(), "picker has duplicates");
    }

    #[test]
    fn squashfs_extension_present() {
        // A standalone SquashFS root has to stay pickable: the engine reads it
        // (src/fs/squashfs.rs), so dropping the extension would make a
        // supported filesystem unopenable from the GUI for no reason.
        assert!(
            DISK_IMAGE_EXTS.contains(&"squashfs"),
            "missing squashfs disk-image extension"
        );
        // An AppImage's payload is a SquashFS the engine opens in place
        // (src/rbformats/appimage.rs). Both cases, because the tooling ships
        // them capitalised and the picker matches literally.
        for ext in ["appimage", "AppImage"] {
            assert!(
                DISK_IMAGE_EXTS.contains(&ext),
                "missing {ext} disk-image extension"
            );
        }
    }

    #[test]
    fn mac_archive_family_present() {
        // StuffIt (.sit/.sea), BinHex (.hqx), Compact Pro (.cpt), and MAR
        // (.mar) all flow through `macarchive` detection + the Archives tab.
        // Pin them so a picker-list cleanup can't silently drop a format.
        for must in ["sit", "hqx", "sea", "cpt", "mar"] {
            assert!(
                MAC_ARCHIVE_EXTS.contains(&must),
                "missing Mac archive extension {must}"
            );
        }
    }
}
