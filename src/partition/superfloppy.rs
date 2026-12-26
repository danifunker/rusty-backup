//! Telling a partitionless volume (a "superfloppy") from a disk with a table: by size, then
//! by each filesystem's own signature (PAR-017 split this out of `partition/mod.rs`).

use super::*;

/// NOTE: keep this list NARROW. It is the escape hatch that turns an
/// unrecognised floppy-sized image into a superfloppy instead of an MBR error,
/// which also means any size listed here can be opened as an unidentified
/// volume. Adding 180K (184320) made the signatureless Amstrad CP/M fixture
/// open as a carve view, breaking `cli_cpm_floppy::ls_without_fs_type_still_
/// errors_clearly` — which exists precisely to keep such a disc failing rather
/// than being silently mis-opened. Widen only with that test in mind.
pub(super) fn is_floppy_size(size: u64) -> bool {
    matches!(
        size,
        143_360     // 5.25" 140K (35 tracks x 16 sectors x 256 bytes)
        | 255_488   // 8" SSSD CP/M data area (Altair `altair_8in` DPB: 2 reserved trk + 243 x 1024 B blocks)
        | 256_256   // 8" SSSD 256K (77 trk x 26 spt x 128 B) - MITS Altair / IBM 3740 CP/M (raw)
        | 409_600   // 3.5" 400K single-sided GCR
        | 819_200   // 3.5" 800K double-sided GCR
        | 737_280   // 3.5" 720K MFM (PC double-density)
        | 901_120   // 3.5" 880K Amiga DD (.adf)
        | 1_474_560 // 3.5" 1.44MB MFM (PC/Mac high-density)
        | 1_802_240 // 3.5" 1.76MB Amiga HD (.adf)
    )
}

/// Is there a real AmigaDOS root block on this volume?
///
/// Distinguishes a genuine AFFS/OFS/FFS floppy from a custom bootblock disk
/// that merely carries the `DOS\x` magic. We do a deliberately lightweight
/// *structural* check — the root block must be a `T_HEADER` (type long == 2)
/// with `ST_ROOT` (secondary type long == 1). Full validation (checksum,
/// hash-table size) stays in the AFFS parser; here we only need to tell
/// "has a filesystem (maybe corrupt)" apart from "no filesystem at all".
///
/// Two candidate locations are probed: the boot block's root-block pointer
/// (big-endian u32 at offset 8), and the conventional middle-of-volume block
/// (`total_blocks / 2`), which is where AmigaDOS places the root on a standard
/// floppy. The reader's position is restored before returning.
fn amiga_root_block_present(first_sector: &[u8; 512], reader: &mut (impl Read + Seek)) -> bool {
    const T_HEADER: u32 = 2;
    const ST_ROOT: u32 = 1;

    let resume = reader.stream_position().ok();
    let result = (|| -> Option<bool> {
        let end = reader.seek(SeekFrom::End(0)).ok()?;
        let total_blocks = end / 512;

        let boot_ptr = u32::from_be_bytes([
            first_sector[8],
            first_sector[9],
            first_sector[10],
            first_sector[11],
        ]) as u64;
        let mid = total_blocks / 2;

        for &block in [boot_ptr, mid].iter() {
            if block == 0 || block >= total_blocks {
                continue;
            }
            if reader.seek(SeekFrom::Start(block * 512)).is_err() {
                continue;
            }
            let mut buf = [0u8; 512];
            if reader.read_exact(&mut buf).is_err() {
                continue;
            }
            let type_long = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
            let sec_type = u32::from_be_bytes([buf[508], buf[509], buf[510], buf[511]]);
            if type_long == T_HEADER && sec_type == ST_ROOT {
                return Some(true);
            }
        }
        Some(false)
    })()
    .unwrap_or(false);

    if let Some(pos) = resume {
        let _ = reader.seek(SeekFrom::Start(pos));
    }
    result
}

/// Probe for an APM whose block 0 (Driver Descriptor Record) is zeroed or
/// garbage by looking for a `PM` partition-map entry (big-endian signature
/// `0x504D`) at the three APM block sizes 512 / 1024 / 2048. Returns the parsed
/// map on the first hit, `None` otherwise. The offset a `PM` is found at is the
/// APM block size (the map's block 1). See [`Apm::parse_no_ddr`].
pub(super) fn probe_apm_without_ddr(reader: &mut (impl Read + Seek)) -> Option<Apm> {
    for &block_size in &[512u32, 1024, 2048] {
        if reader.seek(SeekFrom::Start(block_size as u64)).is_err() {
            continue;
        }
        let mut sig = [0u8; 2];
        if reader.read_exact(&mut sig).is_err() {
            continue;
        }
        if u16::from_be_bytes(sig) != 0x504D {
            // `PM` — Apple Partition Map entry signature.
            continue;
        }
        if reader.seek(SeekFrom::Start(0)).is_err() {
            continue;
        }
        if let Ok(apm) = Apm::parse_no_ddr(reader, block_size) {
            return Some(apm);
        }
    }
    None
}

/// QNX 2 starts are often 1-based: an ICON disk's 07-09 entries follow its roots' convention,
/// other type-07 entries move back when the root sits a sector early. See `docs/PLAN-qnx.md`.
pub(super) fn qnx2_one_based_starts(
    reader: &mut (impl Read + Seek),
    mbr: &mut Mbr,
    sector0: &[u8],
) {
    let icon = crate::rbformats::icon_hd::is_icon_header(sector0);
    mbr.icon_qnx2 = icon;
    // One convention per disk, read from its formatted partitions; 1-based unless they say 0.
    let zero_based = icon
        && crate::rbformats::icon_hd::start_base(reader)
            == Some(crate::rbformats::icon_hd::StartBase::Zero);
    for (i, e) in mbr.entries.iter_mut().enumerate() {
        if icon && matches!(e.partition_type, 0x07..=0x09) && e.start_lba >= 1 {
            if !zero_based {
                e.start_lba -= 1;
            }
            let mut head = [0u8; 1024];
            let blank = reader
                .seek(SeekFrom::Start(u64::from(e.start_lba) * 512))
                .and_then(|_| reader.read_exact(&mut head))
                .is_ok_and(|_| crate::rbformats::icon_hd::looks_unformatted(&head));
            if blank {
                mbr.icon_blank |= 1 << i;
            }
            continue;
        }
        if e.partition_type != 0x07 || e.start_lba < 2 {
            continue;
        }
        let at = u64::from(e.start_lba) * 512;
        if crate::fs::detect_0x07_type(reader, at) != "unknown"
            || crate::fs::qnx2::looks_like_qnx2(reader, at)
        {
            continue;
        }
        if crate::fs::qnx2::looks_like_qnx2(reader, at - 512) {
            e.start_lba -= 1;
        }
    }
    let _ = reader.seek(SeekFrom::Start(0));
}

/// Whether a disk image is a superfloppy (no table, a filesystem at sector 0): `Some(fs_hint)`
/// naming what is there (`"FAT"`, `"HFS"`, `"HFS+"` and the rest), else `None`.
pub(super) fn detect_superfloppy(
    first_sector: &[u8; 512],
    reader: &mut (impl Read + Seek),
) -> Option<String> {
    // A Sun QIC tape image: one volume whose files browse as a tree.
    if dsk_tape::sun2tape::looks_like_tape(first_sector) {
        return Some("Sun QIC tape".to_string());
    }
    // SquashFS: "hsqs" at offset 0. Appliance and live images ship a bare
    // SquashFS root with no partition table (Buildroot, Raspberry Pi OS,
    // `casper/filesystem.squashfs` carved out of a live CD). Probed first: the
    // 4-byte magic is unambiguous, and `detect` additionally parses the whole
    // superblock, so a chance match is never reported as a filesystem.
    if first_sector[0..4] == *b"hsqs"
        && fs_squashfs::squashfs::SquashfsFilesystem::detect(reader, 0)
    {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("squashfs".to_string());
    }
    let _ = reader.seek(SeekFrom::Start(0));
    // cramfs (initrds, router firmware): magic + "Compressed ROMFS" at byte 0 or 512.
    if fs_squashfs::cramfs::looks_like_cramfs(reader, 0) {
        return Some("cramfs".to_string());
    }
    // SIMH tape image: records with their length before and after.
    if dsk_tape::simh::looks_like_simh(reader, 0) {
        return Some("SIMH tape".to_string());
    }
    // Intel ISIS-II: a directory whose first entry is itself.
    if fs_8bit::isis::looks_like_isis(reader, 0) {
        return Some("ISIS-II".to_string());
    }
    // VTech Laser / VZ: raw tracks with their own sector marks.
    if fs_8bit::vzdos::looks_like_vzdos(reader, 0) {
        return Some("VZ-DOS".to_string());
    }
    // Sharp MZ Disk BASIC: volume information in block 15, inverted or not.
    if fs_8bit::sharpmz::looks_like_sharpmz(reader, 0) {
        return Some("Sharp MZ".to_string());
    }
    // Elektronika BK MicroDOS family: the mark at byte 100h.
    if fs_8bit::bkdos::looks_like_bkdos(reader, 0) {
        return Some("BK MicroDOS".to_string());
    }
    // Thomson TO / MO: an allocation table on track 20 that reserves its own blocks.
    if fs_8bit::thomson::looks_like_thomson(reader, 0) {
        return Some("Thomson DOS".to_string());
    }
    // Opus Discovery: a boot sector and catalogue that agree on the disk size.
    if fs_8bit::opus::looks_like_opus(reader, 0) {
        return Some("Opus Discovery".to_string());
    }
    // TR-DOS .scl archives: a signature and headers that add up to the size.
    if fs_8bit::scl::looks_like_scl(reader, 0) {
        return Some("TR-DOS SCL".to_string());
    }
    // ZX Microdrive cartridges: 543-byte records with sound checksums.
    if fs_8bit::microdrive::looks_like_microdrive(reader, 0) {
        return Some("ZX Microdrive".to_string());
    }
    // Coleco Adam: a directory that starts with its volume, BOOT and itself.
    if fs_8bit::adam::looks_like_adam(reader, 0) {
        return Some("Adam EOS".to_string());
    }
    // ZFS: a pool label with a name and a device tree, 16 KiB in.
    if fs_squashfs::zfs::looks_like_zfs(reader, 0) {
        return Some("ZFS".to_string());
    }
    // OMFS (Rio Karma, ReplayTV): a superblock at byte 256.
    if fs_unix::omfs::looks_like_omfs(reader, 0) {
        return Some("omfs".to_string());
    }
    // OCFS2: an inode-shaped superblock in block 2, whatever the block size.
    if fs_unix::ocfs2::looks_like_ocfs2(reader, 0) {
        return Some("ocfs2".to_string());
    }
    // TRS-80 DOSes: a directory whose names all match its hash table.
    if fs_8bit::trsdos::looks_like_trsdos(reader, 0) {
        return Some("TRSDOS".to_string());
    }
    // SAM Coupe / +D: an 800 KiB disk whose files' sector chains can be followed.
    if fs_8bit::samdos::looks_like_samdos(reader, 0) {
        return Some("SAMDOS".to_string());
    }
    // Oric Sedoric: a bitmap on track 20 that matches the image size.
    if fs_8bit::sedoric::looks_like_sedoric(reader, 0) {
        return Some("Sedoric".to_string());
    }
    // NEC N88-BASIC: three equal allocation tables on the directory track.
    if fs_8bit::n88::looks_like_n88(reader, 0) {
        return Some("N88-BASIC".to_string());
    }
    // Atari SpartaDOS: a boot sector that leads to a root directory.
    if fs_8bit::sparta::looks_like_sparta(reader, 0) {
        return Some("SpartaDOS".to_string());
    }
    // MyDOS and double-density DOS 2: a VTOC, and file chains that hold together.
    if fs_8bit::sparta::looks_like_mydos(reader, 0) {
        return Some("MyDOS".to_string());
    }
    // UnixWare / SCO boot filesystem: magic 1BADFACEh at byte 0.
    if fs_unix::uwbfs::looks_like_uwbfs(reader, 0) {
        return Some("uwbfs".to_string());
    }
    // dump(8) tape of a Unix filesystem: a checksummed 1 KiB header.
    if dsk_tape::dump::looks_like_dump(reader, 0) {
        return Some("dump".to_string());
    }
    // F2FS: magic 0xF2F52010 at 1 KiB (Android phones, SD cards).
    if fs_unix::f2fs::looks_like_f2fs(reader, 0) {
        return Some("f2fs".to_string());
    }
    // NILFS2: magic 0x3434 at byte 1030, with a checksum.
    if fs_unix::nilfs2::looks_like_nilfs2(reader, 0) {
        return Some("nilfs2".to_string());
    }
    // GFS2 cluster filesystem: metadata magic 0x01161970 at 64 KiB.
    if fs_unix::gfs2::looks_like_gfs2(reader, 0) {
        return Some("gfs2".to_string());
    }
    // UBI flash image ("UBI#") or a bare UBIFS volume (node magic 0x06101831).
    if fs_squashfs::ubifs::looks_like_ubi_or_ubifs(reader, 0) {
        return Some("ubifs".to_string());
    }
    // Linux xiafs (1993): magic 0x012FD16D at byte 572.
    if fs_unix::early_linux::looks_like_xiafs(reader, 0) {
        return Some("xiafs".to_string());
    }
    // Original Linux extfs (1992): 0x137D where ext2 later put 0xEF53.
    if fs_unix::early_linux::looks_like_extfs(reader, 0) {
        return Some("extfs".to_string());
    }
    // Xbox / Xbox 360 FATX partition dump: "FATX" or "XTAF" at byte 0.
    if fs_pc::fatx::looks_like_fatx(reader, 0) {
        return Some("fatx".to_string());
    }
    // EROFS (Android system images, container layers): magic 0xE0F5E1E2 at byte 1024.
    if fs_squashfs::erofs::looks_like_erofs(reader, 0) {
        return Some("erofs".to_string());
    }
    // JFFS2 flash dump: a node with magic 0x1985 and a good header CRC at byte 0.
    if fs_squashfs::jffs2::looks_like_jffs2(reader, 0) {
        return Some("jffs2".to_string());
    }
    // Linux romfs: "-rom1fs-" at byte 0 (boot ROMs, tiny initrds).
    if fs_unix::romfs::looks_like_romfs(reader, 0) {
        return Some("romfs".to_string());
    }

    // Xerox Alto disk packs are label-bearing disks held in one of two
    // whole-file containers, neither of which is a flat sector image: a PARC
    // Disk Image (magic "PARCDISK") or a CopyDisk stream (which opens with a
    // 7-word params block: length=7, type=3 "hereAreDiskParams", diskType=10
    // "AltoDiablo" -> bytes 00 07 00 03 00 0a). They route through the
    // BrowseSession Alto branch, which reads the whole file and opens a BFS.
    if &first_sector[0..8] == b"PARCDISK" {
        // PDI header: fsFamily is a big-endian word at byte 10
        // (0 = Alto/Diablo, 1 = Alto/Trident, 2 = Pilot/Cedar).
        let fs_family = u16::from_be_bytes([first_sector[10], first_sector[11]]);
        return Some(if fs_family == 2 {
            "Pilot/Cedar".to_string()
        } else {
            "Alto BFS".to_string()
        });
    }
    if first_sector[0..6] == [0x00, 0x07, 0x00, 0x03, 0x00, 0x0a] {
        return Some("Alto BFS".to_string());
    }
    // Dwarf Draco 6085 ".zdisk"/".zdelta": a zlib stream (magic byte 0x78) that
    // inflates to the 0xDAAD signature. A Pilot/Cedar pack; routes through the
    // BrowseSession Alto branch (which reads the whole file and opens Pilot).
    if first_sector[0] == 0x78 && fs_xerox::alto::zdisk::is_zdisk(first_sector) {
        return Some("Pilot/Cedar".to_string());
    }
    // Lisa disk (tagged DiskCopy 4.2, DART, raw ProFile): the tags are a sideband a flat sector
    // stream can't carry, so the Lisa driver parses the whole container through the "lisafs" hint.
    if fs_mac::lisa::looks_like_lisa(reader) {
        return Some("lisafs".to_string());
    }
    // Any other raw ProFile image (Xenix, UniPlus, MacWorks): opened whole, its volume found inside.
    if dsk_apple::profile::detect_raw_profile(reader).is_some() {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("profile".to_string());
    }
    // Salto Alto-emulator cooked `.dsk`: no magic, recognized by the exact
    // Diablo-31 image size plus a page-number prefix on record 1 that reads as
    // its VDA (1 big-endian, or 0x0100 little-endian — Salto images come in
    // both byte orders). open_pack does the full validation.
    if let Ok(end) = reader.seek(SeekFrom::End(0)) {
        if end as usize == fs_xerox::alto::salto::IMAGE_BYTES {
            let rec1 = fs_xerox::alto::salto::RECORD_BYTES as u64;
            // Salto: record 1's leading word is its VDA (1 big-endian / 0x0100 LE).
            let mut p = [0u8; 2];
            let salto_ok = reader.seek(SeekFrom::Start(rec1)).is_ok()
                && reader.read_exact(&mut p).is_ok()
                && matches!(u16::from_be_bytes(p), 1 | 0x0100);
            // ContrAlto2 Diablo .dsk (same size): record 1's 2-word header (after
            // a zero dummy word) is the packed disk address; the SysDir leader's
            // is the Diablo-31 DA of VDA 1 (0x1000).
            let mut h = [0u8; 2];
            let contralto_ok = reader.seek(SeekFrom::Start(rec1 + 4)).is_ok()
                && reader.read_exact(&mut h).is_ok()
                && u16::from_le_bytes(h) == 0x1000;
            let _ = reader.seek(SeekFrom::Start(0));
            if salto_ok || contralto_ok {
                return Some("Alto BFS".to_string());
            }
        }
        // Trident (TFS) pack image (ContrAlto2/dorado layout): no magic,
        // recognized by the exact T-80 / T-300 size. Browses as an Alto file
        // system (the same logical FS on Trident hardware). open_pack validates.
        if end as usize == fs_xerox::alto::trident::T80_BYTES
            || end as usize == fs_xerox::alto::trident::T300_BYTES
        {
            let _ = reader.seek(SeekFrom::Start(0));
            return Some("Alto BFS".to_string());
        }
        let _ = reader.seek(SeekFrom::Start(0));
    }

    // Check for FAT VBR: JMP instruction + valid BPB fields.
    // We validate multiple BPB fields to reliably distinguish a FAT boot sector
    // from an MBR. The partition table area (offsets 446-509) of a FAT VBR
    // contains bootstrap code which often has non-zero bytes that would look
    // like partition entries, so we do NOT check that area.
    // NTFS / exFAT: detect via the 8-byte OEM ID at offset 3. Like FAT VBRs,
    // these boot sectors carry the 0xAA55 signature at bytes 510-511 and
    // would otherwise be misparsed as an MBR with junk partition entries
    // sourced from the bootstrap code.
    if first_sector[0] == 0xEB || first_sector[0] == 0xE9 {
        let oem_id = &first_sector[3..11];
        if oem_id == b"NTFS    " {
            return Some("NTFS".to_string());
        }
        if oem_id == b"EXFAT   " {
            return Some("exFAT".to_string());
        }
    }

    // HPFS, the third filesystem behind MBR type 0x07. Its boot sector is an
    // x86 VBR with a BPB and an 0xAA55 signature, but `num_fats` is 0 and
    // `reserved_sectors` is 0, so the FAT probe below rejects it and it used to
    // fall through to the MBR parse — which claimed it, found no partition
    // entries, and reported "MBR, no partitions". `backup` then backed up
    // nothing at all and exited 0 (R-022). `looks_like_hpfs` wants both the
    // superblock magic at sector 16 and the spareblock magic at sector 17, so a
    // chance match needs 64 bits to line up.
    if fs_hpfs::hpfs::looks_like_hpfs(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("HPFS".to_string());
    }
    // A Symbolics FEP disk (XL1200 / Ivory): the whole disk is one FEP file system.
    if fs_fep::fep::looks_like_fep(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("FEP".to_string());
    }
    // A bare System V / Xenix volume (superblock at byte 512).
    if fs_unix::sysv::looks_like_sysv(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("SysV".to_string());
    }
    // OpenVMS system and data disks are one Files-11 volume from LBN 0, no partition table.
    if fs_dec::ods::looks_like_ods(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("ODS".to_string());
    }
    let _ = reader.seek(SeekFrom::Start(0));

    // QDOS Microdrive cartridge. Sector 0 is a cartridge header, not a VBR:
    // ten zero bytes, an `ff ff ff` sync at 0x0A, then the ASCII name. Nothing
    // there resembles a partition table, but the MBR parse read the sync as a
    // bad 0xAA55 and refused the whole cartridge — before the probe that
    // already recognises it could run (R-033). Same shape as R-022: the driver
    // and the detection both existed; nothing consulted them on this path.
    // Gated on the exact cartridge length as well as the header, so it cannot
    // claim anything else.
    if let Ok(end) = reader.seek(SeekFrom::End(0)) {
        let _ = reader.seek(SeekFrom::Start(0));
        if end == fs_8bit::qdos_mdv::MDV_CART_BYTES as u64
            && fs_8bit::qdos_mdv::looks_like_mdv_sector_zero(first_sector)
        {
            return Some("qdos_mdv".to_string());
        }
    }
    let _ = reader.seek(SeekFrom::Start(0));

    // QNX 4's boot block has an x86 jump and a FAT-like BPB (OEM "QNX4FS"); its root entry decides first.
    if fs_qnx::qnx4::looks_like_qnx4(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("QNX4".to_string());
    }
    let _ = reader.seek(SeekFrom::Start(0));

    if first_sector[0] == 0xEB || first_sector[0] == 0xE9 {
        let bytes_per_sector = u16::from_le_bytes([first_sector[11], first_sector[12]]);
        let sectors_per_cluster = first_sector[13];
        let reserved_sectors = u16::from_le_bytes([first_sector[14], first_sector[15]]);
        let num_fats = first_sector[16];
        let media_descriptor = first_sector[21];

        let valid_bps = matches!(bytes_per_sector, 512 | 1024 | 2048 | 4096);
        let valid_spc = sectors_per_cluster.is_power_of_two() && sectors_per_cluster > 0;
        let valid_reserved = reserved_sectors >= 1;
        let valid_fats = num_fats == 1 || num_fats == 2;
        let valid_media = media_descriptor == 0xF0 || media_descriptor >= 0xF8;

        if valid_bps && valid_spc && valid_reserved && valid_fats && valid_media {
            // The combined probability of a non-FAT sector having all five
            // valid BPB fields by coincidence is ~10^-9, so this is a very
            // strong detection signal. We intentionally do NOT check the
            // partition table area (bytes 446-509) because on FAT VBRs that
            // area contains bootstrap code which often has bytes that look
            // like valid MBR partition entries.
            return Some("FAT".to_string());
        }
    }

    // A QDOS (Unisys ICON) `.ph` / `.pf` DOS disk: a FAT BPB with zeroed jump bytes, claimed only at its exact length.
    if first_sector[0..3] == [0, 0, 0] && fs_pc::fat::has_fat_boot_start(first_sector) {
        let bps = u64::from(u16::from_le_bytes([first_sector[11], first_sector[12]]));
        let total = u64::from(u16::from_le_bytes([first_sector[19], first_sector[20]]));
        let end = reader.seek(SeekFrom::End(0)).ok();
        let _ = reader.seek(SeekFrom::Start(0));
        if total != 0 && end == Some(total * bps) {
            return Some("FAT".to_string());
        }
    }

    // X68000 Human68k floppy. The IPL boot sector starts with a 68000 BRA.S
    // (0x60) rather than an x86 JMP (0xEB / 0xE9), so the FAT check above
    // skips it. The BPB is either a standard little-endian one at offset 11
    // ("X68IPL30" disks) or the Sharp/KG big-endian layout at offset 0x12
    // ("Hudson soft" game disks); Human68kBpb::parse handles both and
    // validates bytes-per-sector / sectors-per-cluster / FAT count, so a
    // successful parse together with the 0x60 opcode is a strong signal.
    // These floppies (.d88 / .xdf / .hdm / .dim, decoded upstream) carry no
    // partition table — they're a bare Human68k FAT volume rooted at byte 0.
    if first_sector[0] == 0x60 {
        if let Ok(bpb) = fs_pc::human68k::Human68kBpb::parse(first_sector) {
            if bpb.total_sectors > 0 {
                return Some("human68k".to_string());
            }
        }
    }

    // XFS superblock magic "XFSB" at byte 0 of the partition. v4 and v5/CRC
    // share the magic; the XfsFilesystem parser handles version routing.
    if &first_sector[0..4] == b"XFSB" {
        return Some("XFS".to_string());
    }

    // APFS container superblock (NXSB) magic at offset 32 of block 0. A raw
    // APFS container image (dd of a GPT `Apple_APFS` partition, or a
    // partition-less container) is a flat superfloppy rooted at byte 0.
    if fs_apfs::apfs::detect_apfs(first_sector) {
        return Some("APFS".to_string());
    }

    // Sinclair QL QXL.WIN container: 4-byte "QLWA" signature at byte 0.
    // Raw .win images carry no partition table — they're a single QDOS
    // volume rooted at byte 0 — so the superfloppy path is the right
    // route for them.
    if &first_sector[0..4] == b"QLWA" {
        return Some("QDOS".to_string());
    }

    // Soviet BK0011M ANDOS: signature "ANDOS" at one of several
    // well-known boot-block slots in sector 0. See src/fs/andos.rs.
    for &cand in &[0x1F8usize, 0x1B0, 0xE0, 0x00] {
        if first_sector.len() >= cand + 5 && &first_sector[cand..cand + 5] == b"ANDOS" {
            return Some("ANDOS".to_string());
        }
    }

    // AmigaDOS boot block: "DOS\x?" at offset 0 (variants 0..7 = OFS/FFS,
    // Intl, DirCache, Long Names). PFS / SFS use the same shape for their
    // RDB DosType but never appear on bare ADFs — those are RDB-partitioned
    // hard-disk images instead. Returning the DosType string here lets the
    // dispatcher route to the AFFS driver — but ONLY when a real AmigaDOS
    // root block exists. Custom bootblock disks (demos, intros, diagnostics)
    // carry the `DOS\x` magic so the Kickstart ROM checksums and runs their
    // boot code, yet have no filesystem at all (the boot code reads/writes raw
    // sectors directly). Routing those to AFFS face-plants in the root-block
    // parser; classify them as `Amiga-NDOS` instead so they reach the carve
    // view. AmigaDOS itself labels such disks "NDOS" (Not a DOS disk).
    if &first_sector[0..3] == b"DOS" && first_sector[3] <= 7 {
        if amiga_root_block_present(first_sector, reader) {
            return Some(format!("DOS\\{}", first_sector[3]));
        }
        return Some("Amiga-NDOS".to_string());
    }

    // Smart File System volume dumped bare (no RDB). The root block sits at
    // block 0 with the `SFS\0` id, so `looks_like_sfs` validates id + ownblock
    // + checksum. `detect_filesystem_type` deliberately does not know SFS —
    // like AmigaDOS above, the DosType goes out through `partition_type_string`
    // so the string dispatcher reaches the SFS driver. Both DosTypes share this
    // on-disk format, and the root block always carries `SFS\0` regardless, so
    // that is the tag we report.
    if &first_sector[0..3] == b"SFS" && fs_amiga::sfs::looks_like_sfs(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("SFS\\0".to_string());
    }
    let _ = reader.seek(SeekFrom::Start(0));

    // PFS dumped bare, same shape as SFS above. The boot magic is `PFS\x01` /
    // `PDS\x01` / the muFS pair, where the last byte is a version rather than a
    // character — so the tag on disk is NOT the `PFS\3` DosType the dispatcher
    // matches on, and `looks_like_pfs3` reports the latter after validating the
    // root block. Without this a `new volume pfs3` image fell through to the
    // MBR parse and reported "invalid boot signature", which is how the gap was
    // found: exposing the builder made it reachable.
    if matches!(
        &first_sector[0..3],
        b"PFS" | b"PDS" | b"muA" | b"muP" | b"AFS"
    ) && fs_amiga::pfs3::looks_like_pfs3(reader, 0)
    {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("PFS\\3".to_string());
    }
    let _ = reader.seek(SeekFrom::Start(0));

    // Check for HFS / HFS+ / HFSX / ext / ProDOS at offset 1024.
    // Read a full 512-byte sector for raw device compatibility (macOS /dev/rdiskN
    // requires sector-aligned reads).
    if reader.seek(SeekFrom::Start(1024)).is_ok() {
        let mut buf = [0u8; 512];
        if reader.read_exact(&mut buf).is_ok() {
            // ext first and the HFS arms validated: the same order as
            // `fs::detect_filesystem_type`, so both probes name the same volume.
            if crate::fs::ext_superblock_plausible(&buf) {
                return Some("ext".to_string());
            }
            let sig = u16::from_be_bytes([buf[0], buf[1]]);
            match sig {
                0x4244 if crate::fs::hfs_mdb_plausible(&buf) => return Some("HFS".to_string()),
                0x482B | 0x4858 if crate::fs::hfsplus_header_plausible(&buf) => {
                    return Some("HFS+".to_string())
                }
                // MFS: pre-HFS, used by Mac 128K/512K and Mac Plus on 400 KB
                // single-sided floppies. Same byte-1024 MDB convention as HFS.
                0xD2D7 => return Some("MFS".to_string()),
                _ => {}
            }
            // ProDOS volume directory key block: prev_block==0, storage_type nibble==0xF,
            // entry_length==39, entries_per_block==13.
            // The directory header entry starts at offset 4 (after the 4-byte
            // prev/next block pointers), so entry_length (offset 31) and
            // entries_per_block (offset 32) within the entry land at block
            // bytes 35 and 36.
            if buf[0] == 0
                && buf[1] == 0
                && (buf[4] >> 4) == 0xF
                && (buf[4] & 0xF) >= 1
                && buf[35] == 39
                && buf[36] == 13
            {
                return Some("ProDOS".to_string());
            }
            // Minix superblock magic at +16 (V1/V2: 0x137F/0x138F/0x2468/0x2478)
            // or +24 (V3: 0x4D5A) of this 1024-offset block. Raw Minix floppies
            // and hard-disk images are flat superfloppies.
            if fs_unix::minix::detect_magic(&buf).is_some() {
                return Some("minix".to_string());
            }
            // UCSD p-System volume label at block 2 (this offset-1024 read).
            // No magic — a structural signature — so checked after Minix.
            if fs_apple2::ucsd::looks_like_ucsd(&buf) {
                return Some("ucsd".to_string());
            }
        }
    }
    // QNX 2: structural root entry at byte 68 of block 1 (FAT and friends were ruled out above).
    if crate::fs::qnx2::looks_like_qnx2(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("QNX2".to_string());
    }
    if fs_qnx::qnx4::looks_like_qnx4(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("QNX4".to_string());
    }
    if fs_qnx::qnx6::looks_like_qnx6(reader, 0) {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("QNX6".to_string());
    }

    // btrfs and ReiserFS both keep a superblock at byte 0x10000 (64 KiB):
    // btrfs magic "_BHRfS_M" at +0x40, ReiserFS magic at +52. One
    // sector-aligned read disambiguates them. UFS2's FreeBSD-default
    // superblock is at the same 0x10000 but its magic lands at +1372, past
    // this 512-byte window, so it is probed separately below.
    if reader.seek(SeekFrom::Start(0x10000)).is_ok() {
        let mut buf = [0u8; 512];
        if reader.read_exact(&mut buf).is_ok() {
            if &buf[0x40..0x48] == b"_BHRfS_M" {
                return Some("btrfs".to_string());
            }
            // v3.5 = "ReIsErFs", v3.6 = "ReIsEr2Fs", reiser4 = "ReIsEr4"
            // (claimed here, then rejected with a clear message at open).
            let rmagic = &buf[52..62];
            if rmagic.starts_with(b"ReIsErFs")
                || rmagic.starts_with(b"ReIsEr2Fs")
                || rmagic.starts_with(b"ReIsEr4")
            {
                return Some("ReiserFS".to_string());
            }
        }
    }

    // UFS1 lives at byte 8192 (SBLOCK_UFS1); UFS2 at 8192 (NetBSD makefs on
    // small images) or 65536 (FreeBSD newfs). The magic is at +1372 in both,
    // and both byte orders occur, so probe each candidate in both.
    for &cand in &[8192u64, 65536u64] {
        if reader.seek(SeekFrom::Start(cand + 1372)).is_ok() {
            let mut m = [0u8; 4];
            if reader.read_exact(&mut m).is_ok() && fs_unix::ufs::is_ufs_magic(m, cand == 8192) {
                return Some("UFS".to_string());
            }
        }
    }
    if fs_unix::vxfs::detect(reader, 0).is_some() {
        return Some("VxFS".to_string());
    }
    if fs_unix::jfs1::detect(reader, 0) {
        return Some("AIX JFS".to_string());
    }

    // JFS2 aggregate superblock at byte 32768, ASCII magic "JFS1". (AIX JFS1
    // is an unrelated on-disk format and is excluded by this same magic.)
    if reader.seek(SeekFrom::Start(0x8000)).is_ok() {
        let mut m = [0u8; 4];
        if reader.read_exact(&mut m).is_ok() && &m == b"JFS1" {
            return Some("JFS".to_string());
        }
    }

    // EFS (IRIX) superblock at sector 1: 4-byte big-endian magic
    // 0x00072959 (legacy) or 0x0007295A (new) at offset 28 of the sector.
    if reader.seek(SeekFrom::Start(512)).is_ok() {
        let mut buf = [0u8; 512];
        if reader.read_exact(&mut buf).is_ok() {
            let magic = u32::from_be_bytes([buf[28], buf[29], buf[30], buf[31]]);
            if magic == 0x0007_2959 || magic == 0x0007_295A {
                return Some("EFS".to_string());
            }
            if fs_unix::bfs::BfsSuperBlock::parse(&buf).is_ok() {
                return Some("BFS".to_string());
            }
        }
    }

    // BeOS BFS on a bare volume with no PC boot block (the BeOS/PPC layout),
    // and the pre-BFS OFS, whose table of contents also lives at sector 0.
    // OFS has no magic number, so its geometry check is what keeps it honest.
    if fs_unix::bfs::BfsSuperBlock::parse(first_sector).is_ok() {
        return Some("BFS".to_string());
    }
    if fs_unix::ofs::OfsToc::parse(first_sector).is_ok() {
        return Some("BeOS OFS".to_string());
    }

    // SGI EFS v1: a different magic at a different offset, so it cannot collide
    // with the IRIX probe above. `efs_v1::detect` tries both word orders.
    let _ = reader.seek(SeekFrom::Start(0));
    if fs_unix::efs_v1::detect(reader, 0).is_some() {
        let _ = reader.seek(SeekFrom::Start(0));
        return Some("SGI EFS v1".to_string());
    }
    let _ = reader.seek(SeekFrom::Start(0));

    // Acorn ADFS / FileCore Disc Record. Two probe sites match the
    // Linux kernel paths:
    //   * byte 0xDC0 (= 0xC00 + 0x1C0) — boot block, used by HD discs
    //     and legacy floppy boot-block layouts (kernel
    //     `adfs_validate_bblk`). CROS42 / ICEBIRD use this.
    //   * byte 0x04 — DR embedded inside zone 0 after the 4-byte zone
    //     header, used by single-zone E-format floppies (kernel
    //     `adfs_validate_dr0`). 8bs.com arc-04 / arc-05 use this.
    // FileCore's spec: byte 0 = log2 sector size (8..11 → 256..2048 B),
    // byte 1 = secs/track (>= 1), byte 2 = heads (>= 1; up to 9+ on
    // emulator-side HDDs — CROS42 / ICEBIRD report heads=9, real
    // hardware tops out lower but the field is u8 and FileCore HDs
    // don't constrain it the way floppies do), byte 9 = nzones (>= 1).
    // A coincidental match in random bytes is very unlikely given these
    // constraints combined.
    for cand in [0xDC0u64, 0x004u64] {
        if reader.seek(SeekFrom::Start(cand)).is_ok() {
            let mut dr = [0u8; 60];
            if reader.read_exact(&mut dr).is_ok() {
                let log2_sec = dr[0];
                let secs_per_track = dr[1];
                let heads = dr[2];
                let idlen = dr[4];
                let nzones = dr[9];
                // Bytes 52..60 (`unused52` in the kernel struct) must
                // be zero per `adfs_checkdiscrecord` — this is the
                // strongest single false-positive guard.
                let reserved_zero = dr[52..60].iter().all(|&b| b == 0);
                if (8..=11).contains(&log2_sec)
                    && secs_per_track >= 1
                    && heads >= 1
                    && nzones >= 1
                    && idlen >= log2_sec + 3
                    && reserved_zero
                {
                    return Some("ADFS".to_string());
                }
            }
        }
    }

    // Old-map ADFS (D-format / S/M/L): no Disc Record, detected via the
    // checksum-valid old free-space map + Hugo root directory at byte 1024.
    if fs_adfs::adfs::detect_old_map_dformat(reader, 0) {
        return Some("ADFS".to_string());
    }

    // Acorn DFS catalog at sectors 0-1 (the small flat catalog FS used
    // by BBC Micro / AcornElectron 5.25" disks). Title bytes 0..8 at
    // sector 0 are ASCII, byte 0x105 holds nsectors-low, byte 0x106 the
    // catalog cycle/version. We don't ship a DFS engine yet — this stub
    // would return "DFS" once src/fs/dfs.rs lands.

    // Apple DOS 3.3 VTOC at byte 0x11000 (track 17, sector 0). The same
    // byte offset is a fixed point of the .do/.po sector interleave, so a
    // PO-ordered .dsk would also surface here — by the time bytes reach
    // this function the source_reader has already converted PO to DO.
    // Skip the lookup unless the disk is exactly 140 KB (the only Apple-II
    // floppy geometry); otherwise the offset might be inside a different
    // filesystem and false-positive.
    if let Ok(size) = reader.seek(SeekFrom::End(0)) {
        if size == 143_360 && reader.seek(SeekFrom::Start(0x11000)).is_ok() {
            let mut vtoc = [0u8; 256];
            if reader.read_exact(&mut vtoc).is_ok()
                && vtoc[0x01] == 17
                && vtoc[0x02] == 15
                && (1..=4).contains(&vtoc[0x03])
                && vtoc[0x27] == 122
                && vtoc[0x34] == 35
                && vtoc[0x35] == 16
                && vtoc[0x36] == 0x00
                && vtoc[0x37] == 0x01
            {
                return Some("DOS 3.3".to_string());
            }
        }
    }

    // Commodore CBM DOS (1541/1571/1581 .d64/.d71/.d81). Flat sector
    // dumps with no partition table; `looks_like_cbm` gates on the exact
    // geometry length AND the header-sector signature, so the same-size
    // false-positive risk is negligible.
    if fs_8bit::cbm::looks_like_cbm(reader, 0).is_some() {
        return Some("CBM DOS".to_string());
    }

    // Atari DOS 2 (.atr body / headerless .xfd). Gated on exact geometry
    // size + a plausible VTOC at sector 360.
    if fs_8bit::atari_dos::looks_like_atari_dos(reader, 0).is_some() {
        return Some("Atari DOS".to_string());
    }

    // DragonDOS (flat .dsk). Same byte size as a 40-track RS-DOS disk, but the
    // directory track carries a one's-complement geometry signature, so probe
    // it first among the CoCo family.
    if fs_8bit::dragondos::looks_like_dragondos(reader, 0).is_some() {
        return Some("DragonDOS".to_string());
    }

    // OS-9 / NitrOS-9 RBF (flat .dsk/.vdk). Same byte size as a 35-track
    // RS-DOS disk, so probe it first: the LSN-0 identification sector plus a
    // directory root FD discriminate it cleanly.
    if fs_8bit::os9::looks_like_os9(reader, 0).is_some() {
        return Some("OS-9".to_string());
    }

    // RS-DOS / CoCo Disk BASIC (flat .dsk/.jvc). No magic; gated on exact
    // geometry + a structurally consistent granule table + directory.
    if fs_8bit::rsdos::looks_like_rsdos(reader, 0).is_some() {
        return Some("RS-DOS".to_string());
    }

    // Acorn DFS (flat single-sided .ssd, 40-/80-track). Gated on exact
    // single-sided geometry and a catalogue whose declared sector count
    // matches the disk size (separates a real .ssd from a flat .dsd).
    if fs_8bit::dfs::looks_like_dfs(reader, 0).is_some() {
        return Some("Acorn DFS".to_string());
    }

    // TR-DOS (ZX Spectrum Beta Disk, flat .trd). No magic; gated on the
    // disk-info sector's id byte (0x10) + a valid disk-type byte at fixed
    // offsets, plus a size/geometry sanity check.
    if fs_8bit::trdos::looks_like_trdos(reader, 0).is_some() {
        return Some("TR-DOS".to_string());
    }

    // TI-99/4A (flat V9T9 .dsk). Gated on the VIB "DSK" marker at offset 0x0D
    // plus a self-consistent geometry.
    if fs_8bit::ti99::looks_like_ti99(reader, 0).is_some() {
        return Some("TI-99".to_string());
    }

    // Oric Jasmin (flat 256-byte-sector .dsk). Exact SS/DS size + free-map
    // format markers at block 340.
    if fs_8bit::oric::looks_like_oric_jasmin(reader, 0) {
        return Some("Oric Jasmin".to_string());
    }

    // A FAT floppy with no BPB (DOS 1.x, Victor 9000, Acorn DOS); last, as it has no magic of its own.
    if fs_pc::fat_nobpb::infer_bpb(reader, 0).is_some() {
        return Some("FAT".to_string());
    }
    // RT-11 (PDP-11, UKNC): no magic, so after every probe that has one.
    if fs_dec::rt11::looks_like_rt11(reader, 0) {
        return Some("rt11".to_string());
    }

    None
}
