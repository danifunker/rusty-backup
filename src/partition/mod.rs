pub mod alignment;
use part_tables::apm;
use part_tables::atari;
use part_tables::bsd;
pub mod editor;
use part_tables::gpt;
use part_tables::lvm;
pub mod mac_cd_builder;
use part_tables::mbr;
use part_tables::next;
pub mod next_cd_builder;
pub(crate) mod overlay;
pub mod provision;
use part_tables::rdb;
pub mod resize;
pub mod restore_patch;
use part_tables::sgi;
use part_tables::sgi_dklabel;
pub mod sgi_hdd_builder;
use part_tables::solaris_x86;
use part_tables::sun;
pub mod type_catalog;
use part_tables::x68k;
pub mod x68k_hdd_builder;
pub mod x68k_ipl;

use std::io::{Read, Seek, SeekFrom};

use crate::error::RustyBackupError;
use apm::{Apm, TsMap};
use atari::{looks_like_ahdi_root, AhdiPartitionKind, AhdiTable, AHDI_NUM_SLOTS};
use bsd::BsdDiskLabel;
use gpt::Gpt;
use lvm::aix::AixLvm;
use lvm::hpux::HpuxLvm;
use mbr::Mbr;
use next::NextDiskLabel;
use rdb::{Rdb, RDSK_SIGNATURE};
use sgi::{SgiVolumeHeader, SGI_TYPE_BYTE_EFS, SGI_TYPE_BYTE_XFS, SGI_VOLHDR_MAGIC};
use sgi_dklabel::SgiDiskLabel;
use solaris_x86::SolarisX86Label;
use sun::SunDiskLabel;
use x68k::X68kPartitionTable;

pub use alignment::{detect_alignment, AlignmentType, PartitionAlignment};

/// The byte offset of the MBR entry for the extended container starting at `start_lba`.
pub(crate) fn extended_entry_offset(mbr: &[u8; 512], start_lba: u64) -> Option<usize> {
    (0..4).map(|i| 446 + i * 16).find(|&off| {
        let entry_start =
            u32::from_le_bytes([mbr[off + 8], mbr[off + 9], mbr[off + 10], mbr[off + 11]]);
        matches!(mbr[off + 4], 0x05 | 0x0F | 0x85) && entry_start as u64 == start_lba
    })
}

/// Set the sector count of the extended container at `start_lba`; `false` when the MBR has none
/// there. The restore, raw export and VHD export each patched it with their own copy (RST-023).
pub(crate) fn set_extended_total_sectors(mbr: &mut [u8; 512], start_lba: u64, total: u32) -> bool {
    let Some(off) = extended_entry_offset(mbr, start_lba) else {
        return false;
    };
    mbr[off + 12..off + 16].copy_from_slice(&total.to_le_bytes());
    true
}

/// Detected partition table type with parsed data.
#[derive(Debug, Clone)]
pub enum PartitionTable {
    Mbr(Mbr),
    Gpt {
        protective_mbr: Mbr,
        gpt: Gpt,
    },
    Apm(Apm),
    /// The pre-1986 Apple SCSI map: `ER` DDR at block 0, `TS` entry list at block 1.
    /// Read-only; backed up whole through the single-file CHD. See `docs/backup_partition_schemes.md`.
    ApmTs(TsMap),
    /// Amiga Rigid Disk Block — `RDSK` table in the first 16 sectors of a
    /// hard-disk image, used by AmigaDOS, PFS, SFS. See `src/partition/rdb.rs`.
    Rdb(Rdb),
    /// SGI Volume Header (IRIX disks). Has 16 fixed-position partition slots
    /// plus a volume directory of standalone executables (`sash`, `ide`,
    /// `/unix`); see `src/partition/sgi.rs`.
    Sgi(SgiVolumeHeader),
    /// SGI disk label — IRIS 2000 / 3000 series disks (the pre-IRIX scheme).
    /// One `struct disk_label` at block 0 with geometry plus 8 `{base, size}`
    /// slots; may be byte-swapped. See `src/partition/sgi_dklabel.rs`.
    SgiDkLabel(SgiDiskLabel),
    /// Sun disk label (SMI VTOC) — SPARC Solaris / SunOS disks. 8 slices,
    /// big-endian, magic `0xDABE` at byte 508; see `src/partition/sun.rs`.
    Sun(SunDiskLabel),
    /// NeXT disk label — NeXTSTEP / OPENSTEP disks on m68k *and* Intel. Up to
    /// 8 partitions, big-endian, counted in `d_secsize` (1024-byte) sectors
    /// past a front porch; see `src/partition/next.rs`.
    Next(NextDiskLabel),
    /// BSD `struct disklabel` on a dedicated disk (NetBSD/hp300 behind a LIF boot
    /// volume, others at sector 1); read-only, see `src/partition/bsd.rs`.
    Bsd(BsdDiskLabel),
    /// HP-UX LVM physical volume (HP-UX 10.x / 11.x), single-disk groups only;
    /// see `src/partition/lvm/hpux.rs`.
    HpuxLvm(HpuxLvm),
    /// AIX LVM physical volume (every AIX disk), single-disk groups only;
    /// see `src/partition/lvm/aix.rs`.
    AixLvm(AixLvm),
    /// Solaris x86 — an ordinary MBR whose Solaris partition (type `0x82` /
    /// `0xBF`) nests a 16-slice VTOC in its second sector. Slice offsets are
    /// partition-relative; see `src/partition/solaris_x86.rs`.
    SolarisX86 {
        mbr: Mbr,
        label: SolarisX86Label,
    },
    /// Atari HD File System Driver — MBR-equivalent for Atari ST / TT / Falcon
    /// hard-disk images. 4 primary slots + XGM extended chains, big-endian,
    /// no boot signature; see `src/partition/atari.rs`.
    Ahdi(AhdiTable),
    /// Sharp X68000 SASI/SCSI HDD partition table — Human68k's native scheme.
    /// 16-byte header + 8 × 16-byte partition entries at byte 2048, big-endian,
    /// no boot signature; see `src/partition/x68k.rs`.
    X68k {
        table: X68kPartitionTable,
        /// Total disk size in bytes (the in-table `size` field is in an
        /// undefined unit and unreliable; this comes from the source
        /// reader directly).
        size_bytes: u64,
        /// Logical sector size in bytes, derived from the Sharp boot
        /// signature (`X68SCSI1` -> 1024, `\x82w68000W` -> 256, else 512).
        /// The table's `start_sector` / `length_sectors` are counted in
        /// these sectors; partition byte offsets are `start_sector *
        /// sector_size`. See [`x68k::detect_sector_size`].
        sector_size: u64,
    },
    /// Superfloppy / floppy: no partition table, filesystem at sector 0.
    None {
        /// Total disk size in bytes (needed to synthesize partition info).
        size_bytes: u64,
        /// Detected filesystem hint: "FAT", "HFS", "HFS+", or "Unknown".
        fs_hint: String,
    },
    /// Double-sided Acorn DFS (`.dsd`): two independent single-sided DFS
    /// volumes. The source reader has already de-interleaved the two
    /// track-interleaved sides into a flat `side0 ‖ side1` buffer, so this
    /// yields **two** "Acorn DFS" partitions — side 0 at byte 0, side 1 at
    /// `size_bytes / 2`. See `src/fs/dfs.rs` and
    /// `crate::rbformats::interleave::deinterleave_dsd`.
    Dsd {
        /// Total de-interleaved size in bytes (204800 or 409600); each side is
        /// half.
        size_bytes: u64,
    },
}

/// Unified partition info for display purposes.
#[derive(Debug, Clone)]
pub struct PartitionInfo {
    pub index: usize,
    pub type_name: String,
    /// Raw partition type byte (MBR type ID; 0 for GPT).
    pub partition_type_byte: u8,
    pub start_lba: u64,
    /// Authoritative partition start in bytes. `None` for the overwhelming
    /// majority of tables, where the start is exactly `start_lba * 512`.
    /// Set explicitly only when that identity does not hold — X68000 SASI
    /// disks use 256-byte logical sectors, so a partition can begin on a
    /// byte that is not 512-aligned (e.g. sector 33 -> byte 8448). Read
    /// the start through [`PartitionInfo::byte_offset`], never by
    /// recomputing `start_lba * 512`.
    pub start_byte: Option<u64>,
    pub size_bytes: u64,
    pub bootable: bool,
    /// True for logical partitions inside an extended container.
    pub is_logical: bool,
    /// True for the extended container entry itself (not backed up individually).
    pub is_extended_container: bool,
    /// APM partition type string (e.g. "Apple_HFS"). None for MBR/GPT.
    pub partition_type_string: Option<String>,
    /// Allocation block size in bytes for HFS / HFS+ partitions. `None` for
    /// non-HFS partitions or when the volume header could not be probed.
    pub hfs_block_size: Option<u32>,
    /// 512-byte sector number of the PART block on disk, for RDB partitions
    /// only. Used by GUI actions that need to mutate the partition entry
    /// in place (e.g. toggling the bootable flag). `None` for all other
    /// partition table types.
    pub rdb_part_block: Option<u64>,
    /// AmigaDOS drive name (e.g. "DH0") from the RDB PART block. Distinct
    /// from the volume label, which is the disk name in the AFFS/PFS3/SFS
    /// root block. `None` for non-RDB partitions.
    pub drv_name: Option<String>,
}

impl PartitionInfo {
    /// Byte offset of the partition's first sector. Use this everywhere an
    /// absolute partition offset is needed (filesystem open, backup,
    /// export) instead of recomputing `start_lba * 512` — it honors the
    /// `start_byte` override that X68000 SASI (256-byte-sector) disks set.
    pub fn byte_offset(&self) -> u64 {
        self.start_byte.unwrap_or(self.start_lba * 512)
    }

    /// Type byte for the capability gates. A superfloppy carries byte 0 and no
    /// type string, so its detected filesystem (kept in `type_name`) stands in.
    pub fn gate_type_byte(&self) -> u8 {
        if self.partition_type_byte == 0 && self.partition_type_string.is_none() {
            crate::fs::gate_type_byte_for_hint(&self.type_name)
        } else {
            self.partition_type_byte
        }
    }
}

/// True when any two of `parts` claim the same byte, ignoring the extended
/// container (which contains its logicals by definition).
///
/// SGI volume headers describe several alternative layouts at once — an `fx`
/// disk's slots overlap by design — so a whole-disk backup cannot split such a
/// table into per-partition bodies. See `docs/backup_partition_schemes.md`.
pub fn partitions_overlap(parts: &[PartitionInfo]) -> bool {
    let mut extents: Vec<(u64, u64)> = parts
        .iter()
        .filter(|p| !p.is_extended_container && p.size_bytes > 0)
        .map(|p| (p.byte_offset(), p.byte_offset() + p.size_bytes))
        .collect();
    extents.sort_unstable();
    extents.windows(2).any(|w| w[1].0 < w[0].1)
}

/// Why a table cannot be split into per-partition bodies for a whole-disk
/// backup, or `None` when it can. The text is shown to the user.
///
/// Two shapes cannot: slots that overlap (an SGI `fx` disk describes several
/// alternative layouts at once), and an AHDI XGM chain, whose follow-up
/// sectors sit in the gaps between logicals with no writer to rebuild them —
/// MBR gets away with the same shape only because `build_ebr_chain` exists.
pub fn whole_disk_body_reason(
    table: &PartitionTable,
    parts: &[PartitionInfo],
) -> Option<&'static str> {
    if partitions_overlap(parts) {
        return Some("its slots overlap");
    }
    if matches!(table, PartitionTable::Ahdi(_)) && parts.iter().any(|p| p.is_logical) {
        return Some("its XGM extended chain has no writer");
    }
    None
}

/// One synthetic partition covering the whole drive, for a table that
/// [`whole_disk_body_reason`] rejects. Its body carries the table, so a
/// restore puts that back too.
pub fn whole_disk_partition(table: &PartitionTable, size_bytes: u64) -> PartitionInfo {
    PartitionInfo {
        index: 0,
        type_name: format!("{} whole disk", table.type_name()),
        partition_type_byte: 0,
        start_lba: 0,
        start_byte: Some(0),
        size_bytes,
        bootable: false,
        is_logical: false,
        is_extended_container: false,
        partition_type_string: None,
        hfs_block_size: None,
        rdb_part_block: None,
        drv_name: None,
    }
}

/// Read sector 0, retrying a transient device error before giving up.
///
/// Removable media — USB floppy drives especially — commonly fail the first
/// read after the medium is inserted or the drive has spun down, and surface it
/// as `EIO`. One retry costs nothing on a healthy device and turns an inspect
/// that failed outright into one that succeeds.
fn read_first_sector<R: Read + Seek>(
    reader: &mut R,
    buf: &mut [u8; 512],
) -> Result<(), RustyBackupError> {
    let mut last: Option<std::io::Error> = None;
    for attempt in 0..3 {
        if attempt > 0 {
            let _ = reader.seek(SeekFrom::Start(0));
            std::thread::sleep(std::time::Duration::from_millis(150));
        }
        match reader.read_exact(buf) {
            Ok(()) => return Ok(()),
            Err(e) => last = Some(e),
        }
    }
    let e = last.expect("loop runs at least once");
    Err(RustyBackupError::DeviceRead(format!(
        "cannot read the first sector after 3 attempts: {e}. \
         The medium or drive refused the read - this is not a partition-table \
         problem. Check the disk is inserted, readable and not still mounted."
    )))
}

/// Say what was actually tried when nothing identified the medium.
///
/// Every probe above has already declined, so the MBR is the last one standing
/// and its "invalid boot signature" was being surfaced as the whole diagnosis.
/// That reads as a corrupt partition table, which sends the reader hunting a
/// detection regression; for a signatureless format (CP/M, several 8-bit
/// floppies) there was never a table to be wrong. Name the situation and the
/// way out — `--fs-type` — and keep the probe detail for anyone who wants it.
fn unrecognized_media(size_bytes: u64, mbr_err: &RustyBackupError) -> RustyBackupError {
    RustyBackupError::UnrecognizedMedia(format!(
        "no partition table, and no filesystem signature at offset 0 ({size_bytes} bytes). \
         Some formats carry no signature at all (CP/M and several 8-bit floppies) - \
         open those with `--fs-type <fs>`. Probe detail: {mbr_err}"
    ))
}

/// NOTE: keep this list NARROW. It is the escape hatch that turns an
/// unrecognised floppy-sized image into a superfloppy instead of an MBR error,
/// which also means any size listed here can be opened as an unidentified
/// volume. Adding 180K (184320) made the signatureless Amstrad CP/M fixture
/// open as a carve view, breaking `cli_cpm_floppy::ls_without_fs_type_still_
/// errors_clearly` — which exists precisely to keep such a disc failing rather
/// than being silently mis-opened. Widen only with that test in mind.
fn is_floppy_size(size: u64) -> bool {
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
fn probe_apm_without_ddr(reader: &mut (impl Read + Seek)) -> Option<Apm> {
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

/// Detect whether a disk image is a superfloppy (no partition table, filesystem at sector 0).
///
/// Checks the first sector for a valid FAT BPB, and offset 1024 for HFS/HFS+.
/// Returns `Some(fs_hint)` where `fs_hint` is `"FAT"`, `"HFS"`, `"HFS+"`,
/// or `None` if not a superfloppy.
/// QNX 2 hard disks store each partition's start 1-based. On an ICON / LEXICON disk (its header
/// says so) every type 07 / 08 / 09 entry moves back one sector; elsewhere only a type-07 entry
/// whose QNX 2 root sits one sector early does. See `docs/PLAN-qnx.md`.
fn qnx2_one_based_starts(reader: &mut (impl Read + Seek), mbr: &mut Mbr, sector0: &[u8]) {
    let icon = crate::rbformats::icon_hd::is_icon_header(sector0);
    mbr.icon_qnx2 = icon;
    for (i, e) in mbr.entries.iter_mut().enumerate() {
        if icon && matches!(e.partition_type, 0x07..=0x09) && e.start_lba >= 1 {
            e.start_lba -= 1;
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

fn detect_superfloppy(first_sector: &[u8; 512], reader: &mut (impl Read + Seek)) -> Option<String> {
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
    // Apple Lisa disk: a DiskCopy 4.2 image that still carries its 12-byte
    // sector tags (or a DART image re-wrapped as one). The tags are a sideband a
    // flat sector stream can't carry, so the Lisa filesystem parses the whole
    // DC42 container itself — route it through the "lisafs" hint. `looks_like_lisa`
    // returns quickly for anything that isn't a tag-bearing DC42.
    if fs_mac::lisa::looks_like_lisa(reader) {
        return Some("lisafs".to_string());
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

    None
}

/// Lowercase, alphanumerics only — so `X68k`, `x68k` and `X-68K` agree.
fn normalise_layout(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Whether `expected` names a layout at all, so a typo is a usage error rather
/// than a silent assertion failure. Returns the accepted vocabulary for the
/// error message.
pub fn layout_vocabulary() -> Vec<String> {
    let mut v: Vec<String> = PartitionTable::ALL_TYPE_NAMES
        .iter()
        .map(|s| s.to_string())
        .collect();
    v.extend(
        PartitionTable::LAYOUT_ALIASES
            .iter()
            .map(|(a, _)| a.to_string()),
    );
    v
}

/// True when `expected` is a scheme name or a known alias.
pub fn is_known_layout(expected: &str) -> bool {
    let want = normalise_layout(expected);
    !want.is_empty()
        && (PartitionTable::ALL_TYPE_NAMES
            .iter()
            .any(|n| normalise_layout(n) == want)
            || PartitionTable::LAYOUT_ALIASES
                .iter()
                .any(|(a, _)| normalise_layout(a) == want))
}

/// HP-UX LVs by number, after the LIF boot volume (row 0) when the disk has one.
fn hpux_lvm_partitions(lvm: &HpuxLvm) -> Vec<PartitionInfo> {
    let mut lead = Vec::new();
    if lvm.has_lif {
        lead.push(lvm_row(
            0,
            "LIF boot area".into(),
            0,
            lvm.lif_end,
            Some("LIF".into()),
        ));
    }
    lvm_rows("HP-UX LVM", &lvm.volumes, lvm.pe_start, lead)
}

fn lvm_row(
    index: usize,
    type_name: String,
    start: u64,
    size: u64,
    ts: Option<String>,
) -> PartitionInfo {
    PartitionInfo {
        index,
        type_name,
        partition_type_byte: 0,
        start_lba: start / 512,
        start_byte: Some(start),
        size_bytes: size,
        bootable: false,
        is_logical: false,
        is_extended_container: false,
        partition_type_string: ts,
        hfs_block_size: None,
        rdb_part_block: None,
        drv_name: None,
    }
}

/// One row per LV: contiguous ones open in place, split ones through their runs, and
/// ones with extents on another disk carry the reason they cannot open.
fn lvm_rows(
    scheme: &str,
    volumes: &[(u32, lvm::LogicalVolume)],
    data_start: u64,
    mut out: Vec<PartitionInfo>,
) -> Vec<PartitionInfo> {
    for (n, lv) in volumes {
        let start = lv.runs.first().map(|r| r.0).unwrap_or(data_start);
        let type_string = if !lv.complete {
            Some(format!(
                "{LVM_UNAVAILABLE}{} has extents on another disk; only single-disk volume groups are supported",
                lv.name
            ))
        } else if lv.contiguous_start().is_some() {
            None
        } else {
            Some(lvm::encode_runs(&lv.runs))
        };
        out.push(lvm_row(
            *n as usize,
            format!("{scheme} {}", lv.name),
            start,
            lv.size_bytes,
            type_string,
        ));
    }
    out
}

/// Type-string prefix for an LV row that cannot be opened; the reason follows the colon.
pub const LVM_UNAVAILABLE: &str = "LVM-UNAVAILABLE:";

/// First index of an LV row, clear of every table's own slot numbers.
pub const LVM2_INDEX_BASE: usize = 1000;

/// Type-name prefix of a Linux LVM2 LV row, which views a PV partition and is never backed up.
pub const LVM2_ROW: &str = "LVM2 ";

fn is_lvm_type(ts: &str) -> bool {
    ts.starts_with(LVM_UNAVAILABLE) || ts.starts_with(lvm::LVM_RUNS)
}

/// True for a row [`partitions_with_volumes`] added: an LV inside another row's PV.
pub fn is_volume_view(p: &PartitionInfo) -> bool {
    p.type_name.starts_with(LVM2_ROW)
}

/// The table's rows, then one per Linux LVM2 LV found in a PV partition. Browse and the CLI
/// list these; backup, restore, resize and the editor use [`PartitionTable::partitions`].
pub fn partitions_with_volumes<R: Read + Seek>(
    reader: &mut R,
    table: &PartitionTable,
) -> Vec<PartitionInfo> {
    let mut rows = table.partitions();
    let extra = volume_rows(reader, &rows);
    rows.extend(extra);
    rows
}

/// The LVM2 LV rows for the PVs among `rows`, numbered after them.
pub fn volume_rows<R: Read + Seek>(reader: &mut R, rows: &[PartitionInfo]) -> Vec<PartitionInfo> {
    let mut out = Vec::new();
    let mut next = rows
        .iter()
        .map(|p| p.index + 1)
        .max()
        .unwrap_or(0)
        .max(LVM2_INDEX_BASE);
    let pvs: Vec<(u64, u64)> = rows
        .iter()
        .filter(|p| {
            !p.is_extended_container && !p.partition_type_string.as_deref().is_some_and(is_lvm_type)
        })
        .map(|p| (p.byte_offset(), p.size_bytes))
        .collect();
    for (start, len) in pvs {
        let Some(found) = lvm::linux::detect(reader, start, len) else {
            continue;
        };
        let vg = match found {
            Ok(vg) => vg,
            Err(e) => {
                let ts = Some(format!("{LVM_UNAVAILABLE}{e}"));
                out.push(lvm_row(next, format!("{LVM2_ROW}PV"), start, len, ts));
                next += 1;
                continue;
            }
        };
        for lv in vg.volumes {
            let v = &lv.volume;
            let type_string = match (&lv.unsupported, v.contiguous_start()) {
                (Some(why), _) => Some(format!("{LVM_UNAVAILABLE}{why}")),
                (None, Some(_)) => None,
                (None, None) => Some(lvm::encode_runs(&v.runs)),
            };
            let at = v.runs.first().map(|r| r.0).unwrap_or(vg.pe_start);
            let name = format!("{LVM2_ROW}{}/{}", vg.vg_name, v.name);
            out.push(lvm_row(next, name, at, v.size_bytes, type_string));
            next += 1;
        }
    }
    out
}

/// Slot index given to the LIF boot-area row, past any real BSD slot letter.
pub const BSD_LIF_ROW_INDEX: usize = 26;

/// BSD label slots, then the LIF boot volume ahead of them when the disk has one.
fn bsd_partitions(label: &BsdDiskLabel) -> Vec<PartitionInfo> {
    let row = |index: usize, type_name: String, start: u64, size: u64, ts: Option<String>| {
        PartitionInfo {
            index,
            type_name,
            partition_type_byte: 0,
            start_lba: start / 512,
            start_byte: Some(start),
            size_bytes: size,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: ts,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        }
    };
    let mut out: Vec<PartitionInfo> = label
        .browsable_partitions()
        .map(|(i, p)| {
            // Type byte 0: the UFS superblock is found by content, so swap simply won't open.
            let name = format!("BSD {} ({})", p.letter, p.fstype_name());
            row(i, name, label.start_byte(p), label.size_bytes(p), None)
        })
        .collect();
    if label.has_lif {
        out.push(row(
            BSD_LIF_ROW_INDEX,
            "LIF boot area".to_string(),
            0,
            label.head_bytes(),
            Some("LIF".to_string()),
        ));
    }
    out
}

/// Old `TS` map rows; `TFS1` reads as `Apple_HFS` so every HFS path opens it.
fn ts_map_partitions(map: &TsMap) -> Vec<PartitionInfo> {
    map.entries
        .iter()
        .enumerate()
        .map(|(i, e)| {
            let type_string = if e.is_hfs() {
                "Apple_HFS".to_string()
            } else {
                e.fs_id.clone()
            };
            PartitionInfo {
                index: i,
                type_name: format!("{} ({})", type_string, e.fs_id),
                partition_type_byte: 0,
                start_lba: e.start_block as u64,
                start_byte: None,
                size_bytes: e.size_bytes(),
                bootable: false,
                is_logical: false,
                is_extended_container: false,
                partition_type_string: Some(type_string),
                hfs_block_size: None,
                rdb_part_block: None,
                drv_name: None,
            }
        })
        .collect()
}

/// The MBR's own entries: primaries at their slot (0-3), EBR logicals from 4.
fn mbr_partitions(mbr: &Mbr) -> Vec<PartitionInfo> {
    let mut result: Vec<PartitionInfo> = mbr
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| !e.is_empty())
        .map(|(i, e)| PartitionInfo {
            index: i,
            type_name: if mbr.icon_qnx2 && mbr.icon_blank & (1 << i) != 0 {
                "QNX 2 (not formatted)".to_string()
            } else if mbr.icon_qnx2 && matches!(e.partition_type, 0x07..=0x09) {
                "QNX 2".to_string()
            } else {
                e.partition_type_name().to_string()
            },
            partition_type_byte: e.partition_type,
            start_lba: e.start_lba as u64,
            start_byte: None,
            size_bytes: e.size_bytes(),
            bootable: e.bootable,
            is_logical: false,
            is_extended_container: e.is_extended(),
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        })
        .collect();

    // Append logical partitions from EBR chain (index 4+)
    for (j, e) in mbr.logical_partitions.iter().enumerate() {
        result.push(PartitionInfo {
            index: 4 + j,
            type_name: e.partition_type_name().to_string(),
            partition_type_byte: e.partition_type,
            start_lba: e.start_lba as u64,
            start_byte: None,
            size_bytes: e.size_bytes(),
            bootable: e.bootable,
            is_logical: true,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        });
    }

    result
}

/// Where the non-Solaris MBR entries index on a Solaris x86 disk (slices own 0-15).
pub const SOLARIS_MBR_INDEX_BASE: usize = 16;

/// The VTOC slices as partitions; `index` is the slice number.
fn solaris_slice_partitions(label: &SolarisX86Label) -> Vec<PartitionInfo> {
    label
        .browsable_slices()
        .map(|(i, s)| PartitionInfo {
            index: i,
            // Solaris slices are UFS; leave the type byte at 0 so
            // `open_filesystem` finds the superblock itself.
            type_name: format!("Solaris s{i} ({})", s.tag_name()),
            partition_type_byte: 0,
            start_lba: s.start_sector,
            start_byte: None,
            size_bytes: s.size_bytes(),
            bootable: s.tag == 2,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        })
        .collect()
}

impl PartitionTable {
    /// Detect and parse the partition table from a readable+seekable source.
    pub fn detect(reader: &mut (impl Read + Seek)) -> Result<Self, RustyBackupError> {
        // Read first 512 bytes (MBR / protective MBR / DDR)
        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;
        let mut mbr_data = [0u8; 512];
        // A failure here is the medium refusing to be read, not a bad table.
        // Reporting it as "Invalid MBR" sent a user hunting a partition-table
        // regression when the drive had returned EIO. Retry first: slow USB
        // floppies routinely fail the first access after a spin-up.
        read_first_sector(reader, &mut mbr_data)?;

        // Check for SGI Volume Header (IRIX) before MBR / APM. The 32-bit
        // big-endian magic 0x0BE5A941 at offset 0 is unambiguous — no MBR,
        // GPT-protective-MBR, or APM Driver Descriptor Record starts with
        // those bytes.
        let sgi_sig = u32::from_be_bytes([mbr_data[0], mbr_data[1], mbr_data[2], mbr_data[3]]);
        if sgi_sig == SGI_VOLHDR_MAGIC {
            if let Ok(vh) = SgiVolumeHeader::parse(&mbr_data) {
                return Ok(PartitionTable::Sgi(vh));
            }
            // Magic matched but parsing failed — fall through to surface
            // the InvalidSgi error path. Re-parsing here rather than caching
            // the prior error keeps the control flow obvious.
            return Err(SgiVolumeHeader::parse(&mbr_data).unwrap_err().into());
        }

        // SGI disk label (IRIS 2000 / 3000, pre-IRIX). `D_MAGIC` 0x00072959 at
        // byte 0, in either byte order — images off the period disk
        // controllers come out swapped within every 16-bit word.
        if let Some(order) = sgi_dklabel::detect(&mbr_data) {
            return Ok(PartitionTable::SgiDkLabel(SgiDiskLabel::parse_with_order(
                &mbr_data, order,
            )?));
        }

        // NeXT label ahead of MBR (NeXTSTEP/Intel also has an empty 0xAA55 sector) and of Sun
        // (a multi-architecture OPENSTEP CD keeps a Sun label at block 0 for SPARC boot).
        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;
        if let Some(label) = next::detect(reader) {
            return Ok(PartitionTable::Next(label));
        }
        if let Some(lvm) = HpuxLvm::detect(reader) {
            return Ok(PartitionTable::HpuxLvm(lvm));
        }
        // AIX: an IPL record (and often a PReP MBR) at 0, the LVM record at sector 7.
        if let Some(lvm) = AixLvm::detect(reader) {
            return Ok(PartitionTable::AixLvm(lvm));
        }
        if let Some(label) = BsdDiskLabel::detect(reader) {
            return Ok(PartitionTable::Bsd(label));
        }
        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;

        // Sun disk label (SPARC Solaris / SunOS): magic 0xDABE at byte 508 plus
        // a valid XOR checksum. Checked before MBR — the magic sits at a
        // different offset than the MBR 0xAA55 (byte 510) and the checksum
        // makes a false positive on a real MBR effectively impossible.
        if SunDiskLabel::detect(&mbr_data) {
            return Ok(PartitionTable::Sun(SunDiskLabel::parse(&mbr_data)?));
        }

        // Check for APM (Driver Descriptor Record signature 0x4552 at offset 0)
        let ddr_sig = u16::from_be_bytes([mbr_data[0], mbr_data[1]]);
        if ddr_sig == 0x4552 {
            reader
                .seek(SeekFrom::Start(0))
                .map_err(RustyBackupError::Io)?;
            if let Ok(apm) = Apm::parse(reader) {
                return Ok(PartitionTable::Apm(apm));
            }
            if let Ok(map) = TsMap::parse(reader) {
                return Ok(PartitionTable::ApmTs(map));
            }
            // Fall through to MBR/GPT parsing on failure
            reader
                .seek(SeekFrom::Start(0))
                .map_err(RustyBackupError::Io)?;
        }

        // Check for an Amiga Rigid Disk Block. RDSK can be at any of the
        // first 16 sectors (in practice it sits at sector 0). The signature
        // 'RDSK' doesn't clash with MBR/GPT/APM/SGI signatures, so we can
        // probe before falling through to MBR parsing.
        let rdsk_present = {
            let mut scan = [0u8; 4];
            let mut found = false;
            for block in 0..rdb::RDB_SCAN_BLOCKS {
                if reader.seek(SeekFrom::Start(block * 512)).is_err() {
                    break;
                }
                if reader.read_exact(&mut scan).is_err() {
                    continue;
                }
                if &scan == RDSK_SIGNATURE {
                    found = true;
                    break;
                }
            }
            found
        };
        if rdsk_present {
            reader.seek(SeekFrom::Start(0))?;
            if let Ok(parsed) = Rdb::parse(reader) {
                return Ok(PartitionTable::Rdb(parsed));
            }
            // Fall through if parsing failed (bad checksum etc.) — surface
            // the lower-level error from MBR/superfloppy paths instead.
            reader.seek(SeekFrom::Start(0))?;
        }

        // Check for AHDI (Atari ST/TT/Falcon hard disks). AHDI has no magic
        // number; the probe runs only on sectors that lack the 0xAA55 MBR
        // signature and have at least one validly-shaped partition entry
        // whose geometry fits the disk size. This must come BEFORE the
        // superfloppy probe because AHDI disks are HDD-shaped (start at
        // sector > 0) — superfloppy would not match them anyway, but the
        // ordering keeps the intent clear.
        let disk_size_bytes = reader
            .seek(SeekFrom::End(0))
            .map_err(RustyBackupError::Io)?;
        if looks_like_ahdi_root(&mbr_data, disk_size_bytes) {
            reader
                .seek(SeekFrom::Start(0))
                .map_err(RustyBackupError::Io)?;
            if let Ok(table) = AhdiTable::detect_and_walk(reader, disk_size_bytes) {
                return Ok(PartitionTable::Ahdi(table));
            }
            // Fall through if walking failed (XGM cycle, etc.) — the
            // superfloppy / MBR paths still get a chance below.
            reader
                .seek(SeekFrom::Start(0))
                .map_err(RustyBackupError::Io)?;
        } else {
            // Restore reader position for the superfloppy probe.
            reader
                .seek(SeekFrom::Start(0))
                .map_err(RustyBackupError::Io)?;
        }

        // Check for X68000 / Human68k partition table. Magic "X68K" lives
        // at byte 2048 (sector 4 with 512-B sectors, sector 2 with 1024-B
        // sectors). No boot signature in sector 0, so this MUST run
        // before the superfloppy probe — a FAT BPB at byte 0 would
        // otherwise short-circuit detection on a multi-partition HDD.
        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;
        match X68kPartitionTable::detect_with_geometry(reader) {
            Ok(Some((table, _table_offset, sector_size))) => {
                let size_bytes = reader
                    .seek(SeekFrom::End(0))
                    .map_err(RustyBackupError::Io)?;
                return Ok(PartitionTable::X68k {
                    table,
                    size_bytes,
                    sector_size,
                });
            }
            Ok(None) | Err(_) => {
                // Restore reader for the superfloppy / MBR paths below.
                reader
                    .seek(SeekFrom::Start(0))
                    .map_err(RustyBackupError::Io)?;
            }
        }

        // Double-sided Acorn DFS (`.dsd`, already de-interleaved by the source
        // reader into `side0 ‖ side1`): a valid DFS catalogue at BOTH byte 0 and
        // the midpoint. Requiring catalogues on both sides is the discriminator
        // that keeps a plain single-sided `.ssd` (whose midpoint is file data,
        // not a catalogue) on the superfloppy path below.
        {
            let total = reader
                .seek(SeekFrom::End(0))
                .map_err(RustyBackupError::Io)?;
            if total == 204_800 || total == 409_600 {
                let side_len = total / 2;
                let side0 = fs_8bit::dfs::looks_like_dfs_within(reader, 0, side_len).is_some();
                let side1 =
                    fs_8bit::dfs::looks_like_dfs_within(reader, side_len, side_len).is_some();
                reader
                    .seek(SeekFrom::Start(0))
                    .map_err(RustyBackupError::Io)?;
                if side0 && side1 {
                    return Ok(PartitionTable::Dsd { size_bytes: total });
                }
            }
        }

        // A whole-disk LVM2 PV (`pvcreate /dev/sdb`): no table, its LVs list after it.
        let size_bytes = reader
            .seek(SeekFrom::End(0))
            .map_err(RustyBackupError::Io)?;
        if lvm::linux::detect(reader, 0, size_bytes).is_some() {
            return Ok(PartitionTable::None {
                size_bytes,
                fs_hint: "Linux LVM".to_string(),
            });
        }
        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;

        // Check for superfloppy (no partition table) before MBR parsing
        if let Some(fs_hint) = detect_superfloppy(&mbr_data, reader) {
            // Get disk size via seek to end
            let size_bytes = reader
                .seek(SeekFrom::End(0))
                .map_err(RustyBackupError::Io)?;
            return Ok(PartitionTable::None {
                size_bytes,
                fs_hint,
            });
        }

        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;

        // Classic-Mac CD-ROMs are frequently mastered with an APM whose block 0
        // (Driver Descriptor Record) is all zeros — a CD needs no SCSI driver
        // block. Block 0 isn't `ER`, so the APM branch above was skipped. Probe
        // for a `PM` partition-map entry at the APM block sizes (512 / 1024 /
        // 2048); a hit means a valid APM with a missing DDR. This runs before
        // MBR parsing so those discs stop erroring with "invalid boot
        // signature". A bare superfloppy has no `PM` at those offsets, so it was
        // already claimed by `detect_superfloppy` above.
        if let Some(apm) = probe_apm_without_ddr(reader) {
            return Ok(PartitionTable::Apm(apm));
        }
        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;

        // Try MBR parsing.  If it fails and the image is a standard floppy
        // size, treat it as a superfloppy with an unrecognized filesystem
        // (e.g. Apple DOS 3.3) rather than surfacing a confusing MBR error.
        let mut mbr = match Mbr::parse(&mbr_data) {
            Ok(m) => m,
            Err(e) => {
                let size_bytes = reader
                    .seek(SeekFrom::End(0))
                    .map_err(RustyBackupError::Io)?;
                if is_floppy_size(size_bytes) {
                    return Ok(PartitionTable::None {
                        size_bytes,
                        fs_hint: "Unknown".to_string(),
                    });
                }
                return Err(unrecognized_media(size_bytes, &e.into()));
            }
        };

        if mbr.is_protective_gpt() {
            // Try parsing GPT
            match Gpt::parse(reader) {
                Ok(gpt) => Ok(PartitionTable::Gpt {
                    protective_mbr: mbr,
                    gpt,
                }),
                Err(e) => {
                    // A protective 0xEE MBR means this IS a GPT disk.
                    // If GPT parsing fails, surface the error instead of
                    // falling back to MBR (which would expose a fake 0xEE
                    // partition spanning the entire disk).
                    Err(e.into())
                }
            }
        } else {
            // Parse EBR chain for any extended partition entries
            for entry in &mbr.entries {
                if entry.is_extended() && !entry.is_empty() {
                    match mbr::parse_ebr_chain(reader, entry.start_lba) {
                        Ok(logicals) => {
                            mbr.logical_partitions = logicals;
                        }
                        Err(_) => {
                            // EBR parsing failure is non-fatal; just skip logical partitions
                        }
                    }
                    break; // Only one extended partition is valid per MBR
                }
            }

            qnx2_one_based_starts(reader, &mut mbr, &mbr_data);

            // Solaris x86 nests a VTOC inside an MBR partition (0x82 is also swap,
            // so its sanity word decides); the EBR walk ran first to keep logicals.
            if let Some(label) = solaris_x86::detect(reader, &mbr) {
                return Ok(PartitionTable::SolarisX86 { mbr, label });
            }
            Ok(PartitionTable::Mbr(mbr))
        }
    }

    /// Slot number this table's platform gives `info`; `None` when it has none.
    /// GPT is `None` because the parser drops unused entries. See `@sN` docs.
    pub fn native_slot(&self, info: &PartitionInfo) -> Option<u32> {
        if is_volume_view(info) {
            return None;
        }
        let raw = info.index as u32;
        match self {
            // fdisk: primaries 1-4, logicals from 5; `index` is 0-3 then 4+j.
            PartitionTable::Mbr(_) | PartitionTable::Ahdi(_) => Some(raw + 1),
            // diskutil's `sN` counts map entries from 1.
            PartitionTable::Apm(_) | PartitionTable::ApmTs(_) => Some(raw + 1),
            // IRIX `fx` and Sun `format(1M)` both number from 0.
            PartitionTable::Sgi(_) | PartitionTable::SgiDkLabel(_) | PartitionTable::Sun(_) => {
                Some(raw)
            }
            // No platform convention; `@DH0` is the identity users know.
            PartitionTable::Rdb(_) => Some(raw),
            // NeXTSTEP names slots by letter; the number behind `a` is 0.
            PartitionTable::Next(_)
            | PartitionTable::Bsd(_)
            | PartitionTable::HpuxLvm(_)
            | PartitionTable::AixLvm(_) => Some(raw),
            // Solaris `format(1M)` numbers slices from 0 and `index` keeps the
            // VTOC position; the MBR entries listed after them have no `sN`.
            PartitionTable::SolarisX86 { .. } => {
                (raw < SOLARIS_MBR_INDEX_BASE as u32).then_some(raw)
            }
            _ => None,
        }
    }

    /// Whether `@sN` means anything here; the negative needs its own error.
    pub fn has_native_slots(&self) -> bool {
        matches!(
            self,
            PartitionTable::Mbr(_)
                | PartitionTable::Ahdi(_)
                | PartitionTable::Apm(_)
                | PartitionTable::ApmTs(_)
                | PartitionTable::Sgi(_)
                | PartitionTable::SgiDkLabel(_)
                | PartitionTable::Sun(_)
                | PartitionTable::Next(_)
                | PartitionTable::Bsd(_)
                | PartitionTable::HpuxLvm(_)
                | PartitionTable::AixLvm(_)
                | PartitionTable::SolarisX86 { .. }
                | PartitionTable::Rdb(_)
        )
    }

    /// Get a unified list of partition info for display.
    pub fn partitions(&self) -> Vec<PartitionInfo> {
        match self {
            PartitionTable::Mbr(mbr) => mbr_partitions(mbr),
            PartitionTable::Gpt { gpt, .. } => gpt
                .entries
                .iter()
                .enumerate()
                .map(|(i, e)| PartitionInfo {
                    index: i,
                    type_name: format!("{} ({})", e.type_name(), e.name),
                    partition_type_byte: 0,
                    start_lba: e.first_lba,
                    start_byte: None,
                    size_bytes: e.size_bytes(),
                    bootable: false,
                    is_logical: false,
                    is_extended_container: false,
                    partition_type_string: Some(e.type_guid.to_string_formatted()),
                    hfs_block_size: None,
                    rdb_part_block: None,
                    drv_name: None,
                })
                .collect(),
            PartitionTable::Apm(apm) => {
                let block_size = apm.ddr.block_size;
                apm.entries
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| e.is_data_partition())
                    .map(|(i, e)| PartitionInfo {
                        index: i,
                        type_name: format!("{} ({})", e.partition_type, e.name),
                        partition_type_byte: 0,
                        start_lba: e.start_block as u64 * block_size as u64 / 512,
                        start_byte: None,
                        size_bytes: e.size_bytes(block_size),
                        bootable: e.is_bootable(),
                        is_logical: false,
                        is_extended_container: false,
                        partition_type_string: Some(e.partition_type.clone()),
                        hfs_block_size: None,
                        rdb_part_block: None,
                        drv_name: None,
                    })
                    .collect()
            }
            PartitionTable::ApmTs(map) => ts_map_partitions(map),
            PartitionTable::Sgi(vh) => {
                vh.partitions
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| !e.is_empty())
                    .filter_map(|(i, e)| {
                        let ptype = e.partition_type();
                        // Per the plan, skip VOLHDR, VOLUME, XFSLOG, XLV,
                        // XVM, and RAW — none are browseable filesystems and
                        // the disk-wide wrappers (VOLHDR, VOLUME) overlap
                        // real partitions, which would confuse the list.
                        if ptype.is_skipped_from_browse() {
                            return None;
                        }
                        // The type -> filesystem rule is sgi-disk's; SYSV (EFS CD-ROMs) shows as EFS.
                        let (partition_type_byte, type_name) = match sgi_disk::SgiFsKind::of(ptype)
                        {
                            Some(sgi_disk::SgiFsKind::Efs) => {
                                (SGI_TYPE_BYTE_EFS, "SGI EFS".to_string())
                            }
                            Some(sgi_disk::SgiFsKind::Xfs) => {
                                (SGI_TYPE_BYTE_XFS, "SGI XFS".to_string())
                            }
                            None => (0, format!("SGI {}", ptype.display_name())),
                        };
                        Some(PartitionInfo {
                            index: i,
                            type_name,
                            partition_type_byte,
                            start_lba: e.first as u64,
                            start_byte: None,
                            size_bytes: e.size_bytes(),
                            bootable: false,
                            is_logical: false,
                            is_extended_container: false,
                            // SGI partitions route by synthetic byte
                            // (0xA0 / 0xA1) per the plan; setting a type
                            // string here would short-circuit
                            // `open_filesystem` into the APM string router.
                            partition_type_string: None,
                            hfs_block_size: None,
                            rdb_part_block: None,
                            drv_name: None,
                        })
                    })
                    .collect()
            }
            PartitionTable::SgiDkLabel(label) => label
                .browsable_slots()
                .map(|(i, m)| {
                    let role = label.slot_role(i);
                    // The label carries no filesystem type, only roles. Swap
                    // holds no filesystem, so leave its byte at 0; every other
                    // slot routes to the EFS v1 driver, which reports honestly
                    // if the slot turns out to hold something else.
                    let is_swap = role == "swap";
                    PartitionInfo {
                        index: i,
                        type_name: if is_swap {
                            "SGI swap".to_string()
                        } else {
                            format!("SGI {role} (EFS v1)")
                        },
                        partition_type_byte: if is_swap {
                            0
                        } else {
                            sgi_dklabel::SGI_TYPE_BYTE_EFS_V1
                        },
                        start_lba: m.base as u64,
                        start_byte: None,
                        size_bytes: m.size_bytes(),
                        bootable: i as u8 == label.bootfs,
                        is_logical: false,
                        is_extended_container: false,
                        partition_type_string: None,
                        hfs_block_size: None,
                        rdb_part_block: None,
                        drv_name: None,
                    }
                })
                .collect(),
            PartitionTable::Sun(label) => label
                .browsable_slices()
                .map(|(i, s)| PartitionInfo {
                    index: i,
                    // Slices are UFS on Solaris/SunOS; leave the type byte at 0
                    // so `open_filesystem` auto-detects (finds the UFS super
                    // block, big-endian SPARC variant included). Swap / other
                    // slices simply won't resolve to a browsable filesystem.
                    type_name: format!("Sun {} (UFS?)", label.slice_type_name(i)),
                    partition_type_byte: 0,
                    start_lba: s.start_sector,
                    start_byte: None,
                    size_bytes: s.size_bytes(),
                    bootable: false,
                    is_logical: false,
                    is_extended_container: false,
                    partition_type_string: None,
                    hfs_block_size: None,
                    rdb_part_block: None,
                    drv_name: None,
                })
                .collect(),
            PartitionTable::Next(label) => label
                .browsable_partitions()
                .map(|(i, p)| PartitionInfo {
                    index: i,
                    // NeXTSTEP partitions are 4.3BSD FFS; leave the type byte
                    // at 0 so `open_filesystem` finds the big-endian UFS super
                    // block itself. Swap slots simply won't resolve.
                    type_name: format!(
                        "NeXT {} ({})",
                        next::NextPartition::letter(i),
                        if p.fs_type.is_empty() {
                            "unknown".to_string()
                        } else {
                            p.fs_type.clone()
                        }
                    ),
                    partition_type_byte: 0,
                    start_lba: p.start_byte / 512,
                    // Partitions are counted in 1024-byte sectors, so the
                    // start is not `start_lba * 512` in general.
                    start_byte: Some(p.start_byte),
                    size_bytes: p.size_bytes,
                    bootable: next::NextPartition::letter(i) == label.root_partition,
                    is_logical: false,
                    is_extended_container: false,
                    partition_type_string: None,
                    hfs_block_size: None,
                    rdb_part_block: None,
                    drv_name: None,
                })
                .collect(),
            PartitionTable::Bsd(label) => bsd_partitions(label),
            PartitionTable::HpuxLvm(lvm) => hpux_lvm_partitions(lvm),
            PartitionTable::AixLvm(lvm) => {
                lvm_rows("AIX LVM", &lvm.volumes, lvm.pp_start, Vec::new())
            }
            PartitionTable::SolarisX86 { mbr, label } => {
                let mut result: Vec<PartitionInfo> = solaris_slice_partitions(label);
                // The rest of the MBR is still a disk; its entries list after
                // the slices, and the Solaris slot is its slices.
                for mut p in mbr_partitions(mbr) {
                    if !p.is_logical && p.index == label.mbr_slot {
                        continue;
                    }
                    p.index += SOLARIS_MBR_INDEX_BASE;
                    result.push(p);
                }
                result
            }
            PartitionTable::Rdb(rdb) => rdb
                .partitions
                .iter()
                .enumerate()
                .map(|(i, p)| PartitionInfo {
                    index: i,
                    // Show both the human name and the device name, e.g.
                    // "AmigaDOS FFS-Intl (DH0)" or "SFS (Amiga) (DH1)".
                    type_name: match &p.content_type {
                        Some(found) => format!(
                            "{} ({}, declared {})",
                            if found == "Apple_HFS" { "HFS" } else { "HFS+" },
                            p.drv_name,
                            p.dos_type_string(),
                        ),
                        None => format!(
                            "{} ({})",
                            rdb::dos_type_display_name(p.dos_type),
                            p.drv_name,
                        ),
                    },
                    partition_type_byte: 0,
                    start_lba: p.start_lba_512(),
                    start_byte: None,
                    size_bytes: p.size_bytes(),
                    bootable: p.is_bootable(),
                    is_logical: false,
                    is_extended_container: false,
                    partition_type_string: Some(p.routing_type_string()),
                    hfs_block_size: None,
                    rdb_part_block: Some(p.block_num),
                    drv_name: Some(p.drv_name.clone()),
                })
                .collect(),
            PartitionTable::Ahdi(table) => {
                let mut out: Vec<PartitionInfo> = Vec::new();
                for (i, e) in table.primary.iter().enumerate() {
                    if e.is_empty() || !e.exists() {
                        continue;
                    }
                    // XGM is a container, not a filesystem — surface it so the
                    // user sees the table shape but don't emit a separate row
                    // when its logical children are about to follow.
                    out.push(PartitionInfo {
                        index: i,
                        type_name: format!("AHDI {}", e.kind.display_name()),
                        partition_type_byte: e.kind.synthetic_type_byte(),
                        start_lba: e.start_sector as u64,
                        start_byte: None,
                        size_bytes: e.size_bytes(),
                        bootable: e.bootable(),
                        is_logical: false,
                        is_extended_container: matches!(e.kind, AhdiPartitionKind::Xgm),
                        partition_type_string: None,
                        hfs_block_size: None,
                        rdb_part_block: None,
                        drv_name: None,
                    });
                }
                for (j, e) in table.logical.iter().enumerate() {
                    out.push(PartitionInfo {
                        index: AHDI_NUM_SLOTS + j,
                        type_name: format!("AHDI {}", e.kind.display_name()),
                        partition_type_byte: e.kind.synthetic_type_byte(),
                        start_lba: e.start_sector as u64,
                        start_byte: None,
                        size_bytes: e.size_bytes(),
                        bootable: e.bootable(),
                        is_logical: true,
                        is_extended_container: false,
                        partition_type_string: None,
                        hfs_block_size: None,
                        rdb_part_block: None,
                        drv_name: None,
                    });
                }
                out
            }
            PartitionTable::X68k {
                table, sector_size, ..
            } => {
                // The table counts in logical sectors of `sector_size`
                // (1024 B for SCSI, 256 B for SASI, 512 B for the synthetic
                // test convention). The true partition offset is
                // `start_sector * sector_size`; carry it in `start_byte`
                // (read via `byte_offset()`) because 256-byte SASI disks can
                // start on a non-512-aligned byte that `start_lba * 512`
                // cannot express. `start_lba` keeps the floored 512-LBA
                // value for the inspect display and legacy consumers.
                table
                    .entries
                    .iter()
                    .enumerate()
                    .map(|(i, e)| {
                        let start_byte = e.start_sector as u64 * *sector_size;
                        let is_human = e.is_human68k();
                        let type_name = if is_human {
                            format!("X68k Human68k ({})", e.name_display)
                        } else {
                            format!("X68k {}", e.name_display)
                        };
                        PartitionInfo {
                            index: i,
                            type_name,
                            // Reuse the FAT12 byte (0x01) for Human68k so the
                            // existing FAT auto-detect arm finds the
                            // partition_type_string-less fallback. Human68k's
                            // BPB is FAT-compatible so the read path Just
                            // Works once the offset is right.
                            partition_type_byte: if is_human { 0x01 } else { 0 },
                            start_lba: start_byte / 512,
                            start_byte: Some(start_byte),
                            size_bytes: e.length_sectors as u64 * *sector_size,
                            bootable: false,
                            is_logical: false,
                            is_extended_container: false,
                            // String dispatch into the Human68k engine for
                            // accurate filesystem reporting (18.3 names +
                            // Shift-JIS lossy display).
                            partition_type_string: if is_human {
                                Some("human68k".to_string())
                            } else {
                                None
                            },
                            hfs_block_size: None,
                            rdb_part_block: None,
                            drv_name: None,
                        }
                    })
                    .collect()
            }
            PartitionTable::None {
                size_bytes,
                fs_hint,
            } => {
                // AmigaDOS superfloppies report their DosType as the fs_hint
                // (e.g. "DOS\\1"); route that through `partition_type_string`
                // so the AFFS driver gets dispatched. X68000 Human68k floppies
                // report "human68k" and route the same way so the Human68k
                // driver is dispatched (the FAT byte alone can't distinguish
                // the big-endian Sharp/KG variant). Other hints (FAT, HFS,
                // ext, etc.) keep `partition_type_string: None` so dispatch
                // falls back to MBR type-byte detection.
                let is_amiga_dos = fs_hint.starts_with("DOS\\") && fs_hint.len() == 5;
                // A bare SFS volume reports its DosType too, and routes the
                // same way — `detect_filesystem_type` has no SFS probe, so the
                // string dispatcher is the only path to the driver.
                let is_amiga_sfs = fs_hint == "SFS\\0";
                // PFS3 the same again (F-003). Its boot magic is not its
                // DosType, so `detect_superfloppy` already translated one to
                // the other; here the string just has to survive to dispatch.
                let is_amiga_pfs3 = fs_hint == "PFS\\3";
                let is_human68k = fs_hint == "human68k";
                // A custom bootblock Amiga disk with no filesystem. Route the
                // hint through `partition_type_string` so the dispatcher opens
                // the carve view instead of the AFFS parser.
                let is_amiga_ndos = fs_hint == "Amiga-NDOS";
                // Apple Lisa: the tag-bearing DC42/DART container is opened as a
                // whole by the Lisa driver, so route the hint through the string.
                let is_lisa = fs_hint == "lisafs";
                let display_name = if is_amiga_dos || is_amiga_sfs || is_amiga_pfs3 {
                    let b = fs_hint.as_bytes();
                    let raw = u32::from_be_bytes([b[0], b[1], b[2], b[4] - b'0']);
                    rdb::dos_type_display_name(raw)
                } else if is_human68k {
                    "Human68k (FAT)".to_string()
                } else if is_amiga_ndos {
                    "Amiga NDOS (no filesystem)".to_string()
                } else if is_lisa {
                    "Apple Lisa File System".to_string()
                } else {
                    fs_hint.clone()
                };
                vec![PartitionInfo {
                    index: 0,
                    type_name: display_name,
                    partition_type_byte: 0,
                    start_lba: 0,
                    start_byte: None,
                    size_bytes: *size_bytes,
                    bootable: false,
                    is_logical: false,
                    is_extended_container: false,
                    partition_type_string: if is_amiga_dos
                        || is_amiga_sfs
                        || is_amiga_pfs3
                        || is_human68k
                        || is_amiga_ndos
                        || is_lisa
                    {
                        Some(fs_hint.clone())
                    } else {
                        None
                    },
                    hfs_block_size: None,
                    rdb_part_block: None,
                    drv_name: None,
                }]
            }
            PartitionTable::Dsd { size_bytes } => {
                // Two single-sided DFS volumes in a de-interleaved
                // `side0 ‖ side1` buffer. Side 0 at byte 0, side 1 at the
                // midpoint. `partition_type_string = "acorndfs"` routes the
                // string dispatcher to the side-bounded DFS open (which derives
                // each side's length from its own catalogue, not the stream).
                let side_len = size_bytes / 2;
                (0..2)
                    .map(|s| PartitionInfo {
                        index: s + 1,
                        type_name: "Acorn DFS".to_string(),
                        partition_type_byte: 0,
                        start_lba: (s as u64 * side_len) / 512,
                        start_byte: Some(s as u64 * side_len),
                        size_bytes: side_len,
                        bootable: false,
                        is_logical: false,
                        is_extended_container: false,
                        partition_type_string: Some("acorndfs".to_string()),
                        hfs_block_size: None,
                        rdb_part_block: None,
                        drv_name: None,
                    })
                    .collect()
            }
        }
    }

    /// Every value [`PartitionTable::type_name`] can return, in variant order.
    ///
    /// Exists so `tests/doc_parity.rs` can require a README row per scheme;
    /// the `#[cfg(test)]` guard below keeps it honest when a variant is added.
    pub const ALL_TYPE_NAMES: &'static [&'static str] = &[
        "MBR",
        "GPT",
        "APM",
        "APM-TS",
        "RDB",
        "SGI",
        "SGI-DkLabel",
        "Sun",
        "NeXT",
        "Solaris-x86",
        "AHDI",
        "X68k",
        "None",
        "DSD",
    ];

    /// Whether this disk carries a partition table at all.
    ///
    /// `None` is a superfloppy — a filesystem starting at sector 0 with no
    /// table. `Dsd` is the odd one: no table exists on the disk either, but the
    /// reader de-interleaves the two sides into two addressable volumes, so it
    /// answers like a partitioned disk for every purpose a caller has.
    pub fn is_partitioned(&self) -> bool {
        !matches!(self, PartitionTable::None { .. })
    }

    /// Layout words a caller may ask for beyond the scheme names themselves.
    pub const LAYOUT_ALIASES: &'static [(&'static str, &'static str)] = &[
        (
            "superfloppy",
            "a filesystem at sector 0, no partition table",
        ),
        ("flat", "alias for superfloppy"),
        ("partitioned", "any partition table"),
        ("hd", "alias for partitioned"),
    ];

    /// Does this disk's layout satisfy `expected`?
    ///
    /// Accepts a scheme name from [`Self::ALL_TYPE_NAMES`] (`mbr`, `gpt`,
    /// `rdb`, …) or one of [`Self::LAYOUT_ALIASES`]. Case and punctuation are
    /// ignored, matching `--expect-fs`.
    pub fn layout_matches(&self, expected: &str) -> bool {
        let want = normalise_layout(expected);
        match want.as_str() {
            "superfloppy" | "flat" => !self.is_partitioned(),
            "partitioned" | "hd" => self.is_partitioned(),
            other => normalise_layout(self.type_name()) == other,
        }
    }

    /// Get a human-readable name for the partition table type.
    pub fn type_name(&self) -> &'static str {
        match self {
            PartitionTable::Mbr(_) => "MBR",
            PartitionTable::Gpt { .. } => "GPT",
            PartitionTable::Apm(_) => "APM",
            PartitionTable::ApmTs(_) => "APM-TS",
            PartitionTable::Rdb(_) => "RDB",
            PartitionTable::Sgi(_) => "SGI",
            PartitionTable::SgiDkLabel(_) => "SGI-DkLabel",
            PartitionTable::Sun(_) => "Sun",
            PartitionTable::Next(_) => "NeXT",
            PartitionTable::Bsd(_) => "BSD",
            PartitionTable::HpuxLvm(_) => "HP-UX LVM",
            PartitionTable::AixLvm(_) => "AIX LVM",
            PartitionTable::SolarisX86 { .. } => "Solaris-x86",
            PartitionTable::Ahdi(_) => "AHDI",
            PartitionTable::X68k { .. } => "X68k",
            PartitionTable::None { .. } => "None",
            PartitionTable::Dsd { .. } => "DSD",
        }
    }

    /// Word orientation of the medium, for the table types that have one.
    /// Only the SGI disk label does today; everything else reads one way round.
    pub fn byte_order_name(&self) -> Option<&'static str> {
        match self {
            PartitionTable::SgiDkLabel(label) => Some(label.byte_order.display_name()),
            _ => None,
        }
    }

    /// Get the MBR disk signature (available for both MBR and GPT via protective MBR).
    /// APM, SGI, and superfloppy have no disk signature, returns 0.
    pub fn disk_signature(&self) -> u32 {
        match self {
            PartitionTable::Mbr(mbr) => mbr.disk_signature,
            PartitionTable::Gpt { protective_mbr, .. } => protective_mbr.disk_signature,
            PartitionTable::Apm(_)
            | PartitionTable::ApmTs(_)
            | PartitionTable::Rdb(_)
            | PartitionTable::Sgi(_)
            | PartitionTable::SgiDkLabel(_)
            | PartitionTable::Sun(_)
            | PartitionTable::Next(_)
            | PartitionTable::Bsd(_)
            | PartitionTable::HpuxLvm(_)
            | PartitionTable::AixLvm(_)
            | PartitionTable::SolarisX86 { .. }
            | PartitionTable::Ahdi(_)
            | PartitionTable::X68k { .. }
            | PartitionTable::None { .. }
            | PartitionTable::Dsd { .. } => 0,
        }
    }
}

/// Parse a human-friendly size string — the inverse of [`format_size`].
/// Accepts plain bytes plus `B`/`K`/`KiB`/`M`/`MiB`/`G`/`GiB` suffixes.
pub fn parse_size(s: &str) -> anyhow::Result<u64> {
    let s = s.trim();
    if s.is_empty() {
        anyhow::bail!("empty size");
    }
    let (num_part, mult): (&str, u64) =
        if let Some(rest) = s.strip_suffix("KiB").or_else(|| s.strip_suffix('K')) {
            (rest, 1024)
        } else if let Some(rest) = s.strip_suffix("MiB").or_else(|| s.strip_suffix('M')) {
            (rest, 1024 * 1024)
        } else if let Some(rest) = s.strip_suffix("GiB").or_else(|| s.strip_suffix('G')) {
            (rest, 1024 * 1024 * 1024)
        } else if let Some(rest) = s.strip_suffix('B') {
            (rest, 1)
        } else {
            (s, 1)
        };
    let n: u64 = num_part
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid size {s:?}"))?;
    n.checked_mul(mult)
        .ok_or_else(|| anyhow::anyhow!("size {s:?} overflows u64"))
}

/// An unallocated byte range between (or after) partitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreeRegion {
    pub start_lba: u64,
    pub size_bytes: u64,
}

impl FreeRegion {
    pub fn start_byte(&self) -> u64 {
        self.start_lba * 512
    }
}

/// Every unallocated gap on a `disk_size_bytes` disk, in disk order.
///
/// Extended containers are skipped so their logical children account for the
/// space instead of double-counting it. Overlapping entries collapse into the
/// running high-water mark rather than producing negative gaps.
pub fn free_regions(partitions: &[PartitionInfo], disk_size_bytes: u64) -> Vec<FreeRegion> {
    free_regions_from_ranges(
        partitions
            .iter()
            .filter(|p| !p.is_extended_container && p.size_bytes > 0)
            .map(|p| {
                let start = p.start_lba.saturating_mul(512);
                (start, start.saturating_add(p.size_bytes))
            }),
        disk_size_bytes,
    )
}

/// [`free_regions`] over raw `(start_byte, end_byte)` ranges, for callers
/// holding a pending layout rather than a parsed partition list.
pub fn free_regions_from_ranges(
    used: impl IntoIterator<Item = (u64, u64)>,
    disk_size_bytes: u64,
) -> Vec<FreeRegion> {
    let mut used: Vec<(u64, u64)> = used.into_iter().collect();
    used.sort_unstable();

    let mut regions = Vec::new();
    let mut cursor = 0u64;
    for (start, end) in used {
        if start > cursor {
            regions.push(FreeRegion {
                start_lba: cursor / 512,
                size_bytes: start - cursor,
            });
        }
        cursor = cursor.max(end);
    }
    if disk_size_bytes > cursor {
        regions.push(FreeRegion {
            start_lba: cursor / 512,
            size_bytes: disk_size_bytes - cursor,
        });
    }
    regions
}

/// The largest gap a new partition could occupy, or `None` when the disk is
/// full. Gaps reaching below `min_start_lba` are clamped up to it, so the
/// caller can fence off the partition-table / boot area at the head of the
/// disk instead of being offered a start LBA that would overwrite it.
pub fn largest_free_region(
    partitions: &[PartitionInfo],
    disk_size_bytes: u64,
    min_start_lba: u64,
) -> Option<FreeRegion> {
    free_regions(partitions, disk_size_bytes)
        .into_iter()
        .filter_map(|r| {
            if r.start_lba >= min_start_lba {
                return Some(r);
            }
            let shift = (min_start_lba - r.start_lba) * 512;
            r.size_bytes
                .checked_sub(shift)
                .filter(|s| *s > 0)
                .map(|s| FreeRegion {
                    start_lba: min_start_lba,
                    size_bytes: s,
                })
        })
        .max_by_key(|r| r.size_bytes)
}

use part_tables::PartitionSizeOverride;

#[cfg(test)]
mod tests {
    use super::*;
    use disk_core::display::format_size;
    use std::io::Cursor;

    #[test]
    fn only_the_extended_entry_at_that_start_is_resized() {
        let mut mbr = [0u8; 512];
        let entry = |mbr: &mut [u8; 512], i: usize, ty: u8, start: u32| {
            let off = 446 + i * 16;
            mbr[off + 4] = ty;
            mbr[off + 8..off + 12].copy_from_slice(&start.to_le_bytes());
        };
        entry(&mut mbr, 0, 0x06, 2048);
        entry(&mut mbr, 1, 0x0F, 4096);
        assert!(
            !set_extended_total_sectors(&mut mbr, 2048, 9),
            "a FAT entry is not extended"
        );
        assert!(!set_extended_total_sectors(&mut mbr, 8192, 9));
        assert!(set_extended_total_sectors(&mut mbr, 4096, 777));
        assert_eq!(&mbr[446 + 16 + 12..446 + 32], &777u32.to_le_bytes());
        assert_eq!(&mbr[446 + 12..446 + 16], &[0; 4]);
    }

    fn part(index: usize, start_lba: u64, size_bytes: u64) -> PartitionInfo {
        PartitionInfo {
            index,
            type_name: "t".into(),
            partition_type_byte: 0,
            start_lba,
            start_byte: None,
            size_bytes,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        }
    }

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn free_regions_finds_leading_middle_and_trailing_gaps() {
        // 100 MiB disk: table area, 10 MiB part, 10 MiB hole, 10 MiB part, rest free.
        let parts = vec![
            part(0, 2048, 10 * MIB),
            part(1, 2048 + (20 * MIB / 512), 10 * MIB),
        ];
        let regions = free_regions(&parts, 100 * MIB);
        assert_eq!(
            regions,
            vec![
                FreeRegion {
                    start_lba: 0,
                    size_bytes: 2048 * 512
                },
                FreeRegion {
                    start_lba: 2048 + (10 * MIB / 512),
                    size_bytes: 10 * MIB
                },
                FreeRegion {
                    start_lba: 2048 + (30 * MIB / 512),
                    size_bytes: 70 * MIB - 2048 * 512
                },
            ],
        );
    }

    #[test]
    fn free_regions_ignores_extended_container_and_full_disk() {
        let mut container = part(0, 2048, 90 * MIB);
        container.is_extended_container = true;
        let parts = vec![container, part(1, 2048 + 2048, 90 * MIB - MIB)];
        // The container is skipped, so the trailing gap is measured off the
        // logical partition's end, not the container's.
        let regions = free_regions(&parts, 100 * MIB);
        assert_eq!(regions.len(), 2);
        assert_eq!(regions[0].start_lba, 0);

        // A disk with no room left reports nothing.
        assert!(free_regions(&[part(0, 0, 100 * MIB)], 100 * MIB).is_empty());
    }

    #[test]
    fn largest_free_region_clamps_below_min_start() {
        // Only gap is the head-of-disk table area plus a 40 MiB tail.
        let parts = vec![part(0, 2048, 50 * MIB)];
        let biggest = largest_free_region(&parts, 100 * MIB, 2048).unwrap();
        assert_eq!(biggest.start_lba, 2048 + (50 * MIB / 512));
        assert_eq!(biggest.size_bytes, 50 * MIB - 2048 * 512);

        // With no partitions the whole disk is one gap, clamped past the table.
        let whole = largest_free_region(&[], 100 * MIB, 2048).unwrap();
        assert_eq!(whole.start_lba, 2048);
        assert_eq!(whole.size_bytes, 100 * MIB - 2048 * 512);
    }

    #[test]
    fn largest_free_region_prefers_a_middle_gap_over_a_smaller_tail() {
        let parts = vec![
            part(0, 2048, 10 * MIB),
            part(1, 2048 + (60 * MIB / 512), 35 * MIB),
        ];
        let biggest = largest_free_region(&parts, 100 * MIB, 2048).unwrap();
        assert_eq!(biggest.start_lba, 2048 + (10 * MIB / 512));
        assert_eq!(biggest.size_bytes, 50 * MIB);
    }

    #[test]
    fn byte_offset_honors_start_byte_override() {
        let mut p = PartitionInfo {
            index: 0,
            type_name: "t".into(),
            partition_type_byte: 0,
            start_lba: 64,
            start_byte: None,
            size_bytes: 0,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        };
        // No override -> start_lba * 512.
        assert_eq!(p.byte_offset(), 64 * 512);
        // Override -> the exact (possibly non-512-aligned) byte.
        p.start_byte = Some(8448);
        assert_eq!(p.byte_offset(), 8448);
    }

    #[test]
    fn x68k_sasi_partition_info_carries_non_aligned_byte_offset() {
        // SASI table at byte 0x400, 256-byte sectors, partition at sector 33.
        let table = X68kPartitionTable {
            disk_size_field: 0,
            entries: vec![x68k::X68kEntry {
                name_raw: *b"Human68k",
                name_display: "Human68k".into(),
                start_sector: 33,
                length_sectors: 40750,
            }],
        };
        let pt = PartitionTable::X68k {
            table,
            size_bytes: 10_441_728,
            sector_size: 256,
        };
        let infos = pt.partitions();
        assert_eq!(infos.len(), 1);
        // byte_offset() must be the exact 256-byte-sector offset, which is
        // NOT recoverable from start_lba * 512.
        assert_eq!(infos[0].byte_offset(), 33 * 256);
        assert_eq!(infos[0].size_bytes, 40750 * 256);
        assert_ne!(infos[0].start_lba * 512, infos[0].byte_offset());
    }

    /// (type, start_lba, sectors, start_head, start_sec, start_cyl,
    /// end_head, end_sec, end_cyl) — test-only MBR entry tuple.
    type MbrChsEntry = (u8, u32, u32, u8, u8, u16, u8, u8, u16);

    /// Build MBR bytes with specific partition start LBAs and CHS values.
    fn make_mbr_with_chs(entries: &[MbrChsEntry]) -> [u8; 512] {
        let mut data = [0u8; 512];
        data[440..444].copy_from_slice(&0x12345678u32.to_le_bytes());

        for (i, &(ptype, start_lba, sectors, sh, ss, sc, eh, es, ec)) in entries.iter().enumerate()
        {
            let offset = 446 + i * 16;
            data[offset] = 0x80; // bootable
            data[offset + 1] = sh;
            data[offset + 2] = (ss & 0x3F) | ((sc >> 2) as u8 & 0xC0);
            data[offset + 3] = sc as u8;
            data[offset + 4] = ptype;
            data[offset + 5] = eh;
            data[offset + 6] = (es & 0x3F) | ((ec >> 2) as u8 & 0xC0);
            data[offset + 7] = ec as u8;
            data[offset + 8..offset + 12].copy_from_slice(&start_lba.to_le_bytes());
            data[offset + 12..offset + 16].copy_from_slice(&sectors.to_le_bytes());
        }

        data[510] = 0x55;
        data[511] = 0xAA;
        data
    }

    #[test]
    fn test_detect_mbr_from_reader() {
        let mbr_data = make_mbr_with_chs(&[(0x0C, 2048, 1048576, 0, 1, 0, 254, 63, 100)]);
        let mut cursor = Cursor::new(mbr_data.to_vec());
        let table = PartitionTable::detect(&mut cursor).unwrap();

        assert_eq!(table.type_name(), "MBR");
        assert_eq!(table.partitions().len(), 1);
        assert_eq!(table.partitions()[0].type_name, "FAT32 (LBA)");
    }

    /// An `ER` DDR + `TS` map disk with a blank HFS volume at block 6 (The Manhole's layout).
    fn ts_map_hfs_disk(name: &str) -> Vec<u8> {
        use part_tables::apm::TsEntry;
        let hfs = fs_mac::hfs::create_blank_hfs(4 * 1024 * 1024, 512, name).unwrap();
        let blocks = (hfs.len() / 512) as u32;
        let entry = TsEntry {
            start_block: 6,
            block_count: blocks,
            fs_id: "TFS1".into(),
        };
        let mut disk = TsMap::build_blocks(6 + blocks, &[entry]);
        disk.resize(6 * 512, 0);
        disk.extend_from_slice(&hfs);
        disk
    }

    #[test]
    fn ts_map_disk_opens_its_hfs_volume_through_the_source_path() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("manhole.img");
        std::fs::write(&path, ts_map_hfs_disk("Manhole CD-ROM")).unwrap();
        let mut src = crate::model::source_reader::open_read(&path).unwrap();
        let table = PartitionTable::detect(&mut src).unwrap();
        assert_eq!(table.type_name(), "APM-TS");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].partition_type_string.as_deref(), Some("Apple_HFS"));
        assert_eq!(parts[0].byte_offset(), 6 * 512);
        assert_eq!(table.native_slot(&parts[0]), Some(1));
        let fs = crate::fs::open_filesystem(
            crate::model::source_reader::open_read(&path).unwrap(),
            parts[0].byte_offset(),
            parts[0].partition_type_byte,
            parts[0].partition_type_string.as_deref(),
        )
        .unwrap();
        assert_eq!(fs.volume_label(), Some("Manhole CD-ROM"));
    }

    #[test]
    fn detect_zeroed_ddr_apm_cd() {
        // A classic-Mac CD with a valid APM but an all-zero block 0 (a CD needs
        // no SCSI driver block) and its PM map at byte 1024 must detect as APM,
        // not error out with "invalid boot signature".
        let block_size = 1024usize;
        let entries: &[(&str, u32, u32)] = &[
            ("Apple_partition_map", 1, 3),
            ("Apple_HFS", 64, 200),
            ("Apple_Free", 264, 100),
        ];
        let total_blocks = 1 + entries.len();
        let mut data = vec![0u8; total_blocks * block_size]; // block 0 stays zero
        for (i, (ptype, start, count)) in entries.iter().enumerate() {
            let off = (1 + i) * block_size;
            data[off..off + 2].copy_from_slice(&0x504Du16.to_be_bytes()); // "PM"
            data[off + 4..off + 8].copy_from_slice(&(entries.len() as u32).to_be_bytes());
            data[off + 8..off + 12].copy_from_slice(&start.to_be_bytes());
            data[off + 12..off + 16].copy_from_slice(&count.to_be_bytes());
            let pt = ptype.as_bytes();
            data[off + 48..off + 48 + pt.len()].copy_from_slice(pt); // partition_type
            data[off + 88..off + 92].copy_from_slice(&0x33u32.to_be_bytes()); // status
        }

        let mut cursor = Cursor::new(data);
        let table = PartitionTable::detect(&mut cursor).expect("zeroed-DDR APM must detect");
        match &table {
            PartitionTable::Apm(apm) => {
                assert!(
                    !apm.ddr_present,
                    "ddr_present should be false for a zeroed DDR"
                );
                assert_eq!(apm.entries.len(), 3);
                assert_eq!(apm.entries[1].partition_type, "Apple_HFS");
                assert_eq!(apm.entries[1].start_block, 64);
            }
            other => panic!("expected APM, got {}", other.type_name()),
        }
    }

    #[test]
    fn test_format_size() {
        assert_eq!(format_size(0), "0 B");
        assert_eq!(format_size(512), "512 B");
        assert_eq!(format_size(1024), "1.0 KiB");
        assert_eq!(format_size(1048576), "1.0 MiB");
        assert_eq!(format_size(1073741824), "1.0 GiB");
        assert_eq!(format_size(1099511627776), "1.0 TiB");
        assert_eq!(format_size(536870912), "512.0 MiB");
    }

    #[test]
    fn test_detect_superfloppy_fat12() {
        // Build a realistic FAT12 VBR with non-zero boot code in partition table area
        let mut data = vec![0u8; 1474560]; // 1.44 MB floppy
        data[0] = 0xEB; // JMP short
        data[1] = 0x3C;
        data[2] = 0x90; // NOP
                        // OEM ID
        data[3..11].copy_from_slice(b"MSDOS5.0");
        // bytes_per_sector = 512
        data[11] = 0x00;
        data[12] = 0x02;
        // sectors_per_cluster = 1
        data[13] = 0x01;
        // reserved_sectors = 1
        data[14] = 0x01;
        data[15] = 0x00;
        // num_fats = 2
        data[16] = 0x02;
        // media descriptor = 0xF0 (floppy)
        data[21] = 0xF0;
        // Boot signature
        data[510] = 0x55;
        data[511] = 0xAA;
        // Simulate non-zero bootstrap code in the partition table area (bytes 446-509)
        // This is common in real floppy VBRs and should NOT prevent superfloppy detection
        for (i, slot) in data[446..510].iter_mut().enumerate() {
            *slot = 0xCD + ((446 + i) as u8 % 17); // arbitrary non-zero boot code
        }

        let mut cursor = Cursor::new(data);
        let table = PartitionTable::detect(&mut cursor).unwrap();
        assert_eq!(table.type_name(), "None");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].start_lba, 0);
        assert_eq!(parts[0].size_bytes, 1474560);
        assert_eq!(parts[0].type_name, "FAT");
    }

    /// A `.mdv` cartridge header, as it appears on a real MiSTer cartridge:
    /// ten zero bytes, an `ff ff ff` sync, then the ASCII name.
    fn mdv_sector_zero() -> [u8; 512] {
        let mut s = [0u8; 512];
        s[0x0A] = 0xFF;
        s[0x0B] = 0xFF;
        s[0x0C] = 0xFF;
        s[0x0E..0x18].copy_from_slice(b"Test      ");
        s
    }

    #[test]
    fn an_mdv_cartridge_is_a_superfloppy_not_a_bad_mbr() {
        let sector0 = mdv_sector_zero();
        let mut img = vec![0u8; fs_8bit::qdos_mdv::MDV_CART_BYTES];
        img[..512].copy_from_slice(&sector0);
        let mut cur = std::io::Cursor::new(img);
        assert_eq!(
            detect_superfloppy(&sector0, &mut cur).as_deref(),
            Some("qdos_mdv"),
            "R-033: the MBR parse used to claim this and refuse the cartridge"
        );
    }

    /// The control in the other direction, which is what R-022 taught: a probe
    /// that fires too eagerly is worse than one that never fires. Both halves
    /// of the gate have to be required.
    #[test]
    fn the_mdv_probe_needs_both_the_size_and_the_header() {
        // Right header, wrong length.
        let sector0 = mdv_sector_zero();
        let mut short = std::io::Cursor::new(vec![0u8; 4096]);
        assert_ne!(
            detect_superfloppy(&sector0, &mut short).as_deref(),
            Some("qdos_mdv"),
            "a cartridge header at the wrong length must not be claimed"
        );

        // Right length, wrong header — an all-zero cartridge-sized file.
        let blank = [0u8; 512];
        let mut sized = std::io::Cursor::new(vec![0u8; fs_8bit::qdos_mdv::MDV_CART_BYTES]);
        assert_ne!(
            detect_superfloppy(&blank, &mut sized).as_deref(),
            Some("qdos_mdv"),
            "cartridge-sized bytes without the header must not be claimed"
        );
    }

    #[test]
    fn qnx2_hard_disk_one_based_start_is_corrected() {
        // LEXICON layout: type 0x07 entry says sector 30, the QNX 2 volume's block 1 is sector 29.
        let mut img = vec![0u8; 64 * 512];
        img[0x1BE + 4] = 0x07;
        img[0x1BE + 8..0x1BE + 12].copy_from_slice(&30u32.to_le_bytes());
        img[0x1BE + 12..0x1BE + 16].copy_from_slice(&34u32.to_le_bytes());
        img[510] = 0x55;
        img[511] = 0xAA;
        let b1 = 29 * 512;
        img[b1 + 68] = 0x40;
        img[b1 + 68 + 1..b1 + 68 + 5].copy_from_slice(&3u32.to_le_bytes());
        img[b1 + 68 + 26] = 0x25;
        // Block 3 (sector 31): the root's extent header, 4 data bytes.
        img[31 * 512 + 8..31 * 512 + 12].copy_from_slice(&4u32.to_le_bytes());
        let mut first = [0u8; 512];
        first.copy_from_slice(&img[..512]);
        let mut mbr = Mbr::parse(&first).unwrap();
        qnx2_one_based_starts(&mut std::io::Cursor::new(img), &mut mbr, &first);
        assert_eq!(mbr.entries[0].start_lba, 29);
        // An NTFS-style 0x07 entry with nothing QNX-like before it is left alone.
        let mut plain = Mbr::parse(&first).unwrap();
        qnx2_one_based_starts(
            &mut std::io::Cursor::new(vec![0u8; 64 * 512]),
            &mut plain,
            &first,
        );
        assert_eq!(plain.entries[0].start_lba, 30);
    }

    #[test]
    fn detect_superfloppy_qdos_fat_without_jump_bytes() {
        // The QDOS `work.ph` boot sector: "IBM  2.0", 202 x 512-byte sectors, media F8, no jump.
        let mut img = vec![0u8; 202 * 512];
        img[3..11].copy_from_slice(b"IBM  2.0");
        img[11..24].copy_from_slice(&[0, 2, 1, 1, 0, 2, 0x40, 0, 0xCA, 0, 0xF8, 1, 0]);
        let mut first = [0u8; 512];
        first.copy_from_slice(&img[..512]);
        let got = detect_superfloppy(&first, &mut std::io::Cursor::new(img.clone()));
        assert_eq!(got.as_deref(), Some("FAT"));
        img.extend_from_slice(&[0u8; 512]);
        let got = detect_superfloppy(&first, &mut std::io::Cursor::new(img));
        assert_ne!(
            got.as_deref(),
            Some("FAT"),
            "only claimed at its exact length"
        );
    }

    #[test]
    fn detect_superfloppy_by_fs_signature() {
        // Each FS signature planted at its magic offset must be detected as a
        // bare (partition-table = None) volume of that type — the bare-FS probe
        // fires before the MBR parse. FAT12's fuller BPB + geometry asserts stay
        // in test_detect_superfloppy_fat12. `build` returns a fresh image so the
        // per-FS buffer size (btrfs needs 0x10000+, HFS is an 800K floppy) can
        // differ.
        // (expected fs type, builder that returns a fresh synthetic image).
        type Case = (&'static str, fn() -> Vec<u8>);
        let cases: &[Case] = &[
            ("NTFS", || {
                // OEM ID "NTFS    " at offset 3 discriminates from a junk MBR.
                let mut d = vec![0u8; 1024 * 1024];
                d[0] = 0xEB;
                d[1] = 0x52;
                d[2] = 0x90;
                d[3..11].copy_from_slice(b"NTFS    ");
                for (i, s) in d[446..510].iter_mut().enumerate() {
                    *s = 0x4E + ((446 + i) as u8 % 13);
                }
                d[510] = 0x55;
                d[511] = 0xAA;
                d
            }),
            ("exFAT", || {
                let mut d = vec![0u8; 1024 * 1024];
                d[0] = 0xEB;
                d[1] = 0x76;
                d[2] = 0x90;
                d[3..11].copy_from_slice(b"EXFAT   ");
                for (i, s) in d[446..510].iter_mut().enumerate() {
                    *s = 0x4E + ((446 + i) as u8 % 13);
                }
                d[510] = 0x55;
                d[511] = 0xAA;
                d
            }),
            ("XFS", || {
                // "XFSB" at byte 0; no 0xAA55 signature.
                let mut d = vec![0u8; 1024 * 1024];
                d[0..4].copy_from_slice(b"XFSB");
                d
            }),
            ("ext", || {
                // ext2/3/4 magic 0xEF53 (LE) at 0x38 of the superblock at 1024,
                // with the inode and block counts a real volume never has at zero.
                let mut d = vec![0u8; 1024 * 1024];
                d[1024..1028].copy_from_slice(&128u32.to_le_bytes());
                d[1028..1032].copy_from_slice(&1024u32.to_le_bytes());
                d[1024 + 0x38] = 0x53;
                d[1024 + 0x39] = 0xEF;
                d
            }),
            ("btrfs", || {
                // "_BHRfS_M" at 0x40 of the superblock at 0x10000.
                let mut d = vec![0u8; 0x10000 + 4096];
                d[0x10000 + 0x40..0x10000 + 0x48].copy_from_slice(b"_BHRfS_M");
                d
            }),
            ("HFS", || {
                // MDB signature 0x4244 at offset 1024 with a real block count
                // and size; no JMP / MBR signature.
                let mut d = vec![0u8; 819200];
                d[1024] = 0x42;
                d[1025] = 0x44;
                d[1024 + 18..1024 + 20].copy_from_slice(&1594u16.to_be_bytes());
                d[1024 + 20..1024 + 24].copy_from_slice(&512u32.to_be_bytes());
                d
            }),
        ];
        for (expected, build) in cases {
            let mut cursor = Cursor::new(build());
            let table = PartitionTable::detect(&mut cursor).unwrap();
            assert_eq!(table.type_name(), "None", "{expected}: expected bare FS");
            let parts = table.partitions();
            assert_eq!(parts.len(), 1, "{expected}: one synthetic partition");
            assert_eq!(&parts[0].type_name, expected, "{expected}: wrong fs type");
        }
    }

    #[test]
    fn detect_superfloppy_unix_fs_from_real_images() {
        // R-009: JFS, UFS1, UFS2 and ReiserFS drivers all worked, but
        // `detect_superfloppy` had no probe for them, so a bare partition dump
        // died with "invalid boot signature" before reaching the driver. Real
        // fixtures, not planted magic — the deep superblock offsets are exactly
        // what a synthetic image would get wrong in the same way twice.
        for (fixture, expected) in [
            ("test_jfs.img.zst", "JFS"),
            ("test_ufs1.img.zst", "UFS"),
            ("test_ufs2.img.zst", "UFS"),
            ("test_reiserfs_v3_6.img.zst", "ReiserFS"),
        ] {
            let path = format!("tests/fixtures/{fixture}");
            let compressed = std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
            let mut decoder = crate::rbformats::zstd_compat::decoder(Cursor::new(compressed))
                .unwrap_or_else(|e| panic!("zstd decoder for {path}: {e}"));
            let mut img = Vec::new();
            std::io::Read::read_to_end(&mut decoder, &mut img).expect("decompress");

            let table = PartitionTable::detect(&mut Cursor::new(img))
                .unwrap_or_else(|e| panic!("{fixture}: detect failed: {e}"));
            assert_eq!(table.type_name(), "None", "{fixture}: expected bare FS");
            let parts = table.partitions();
            assert_eq!(parts.len(), 1, "{fixture}");
            assert_eq!(parts[0].type_name, expected, "{fixture}: wrong fs type");
            assert_eq!(parts[0].start_lba, 0, "{fixture}");
            // Auto-detect at open time, so no dispatch string is needed.
            assert!(parts[0].partition_type_string.is_none(), "{fixture}");
        }
    }

    #[test]
    fn detect_superfloppy_bare_sfs_routes_by_dostype() {
        // R-017: same omission as R-009, but SFS resolves differently.
        // `detect_filesystem_type` has no SFS probe, so the hint must travel as
        // a DosType in `partition_type_string` — the AmigaDOS route — or the
        // volume is detected and then fails to open.
        let img = fs_amiga::sfs::create_blank_sfs(8192, "Test").expect("format SFS");
        let table = PartitionTable::detect(&mut Cursor::new(img)).expect("detect");
        assert_eq!(table.type_name(), "None");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].partition_type_string.as_deref(), Some("SFS\\0"));
        assert_eq!(parts[0].type_name, "SFS (Amiga)");
    }

    #[test]
    fn detect_superfloppy_bare_pfs3_routes_by_dostype() {
        // F-003: the same omission as R-017, found by exposing the builder on
        // `new volume` — a bare PFS3 image fell through to the MBR parse and
        // reported "invalid boot signature". The boot magic on disk is
        // `PFS\x01` (last byte a version), while the dispatcher matches the
        // `PFS\3` DosType, so the probe has to translate.
        let img = fs_amiga::pfs3::create_blank_pfs3(16384, "Test").expect("format PFS3");
        let table = PartitionTable::detect(&mut Cursor::new(img)).expect("detect");
        assert_eq!(table.type_name(), "None");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].partition_type_string.as_deref(), Some("PFS\\3"));
    }

    #[test]
    fn detect_superfloppy_pfs3_probe_rejects_bare_magic() {
        // Four bytes of boot magic with nothing behind them is a bootblock, not
        // a volume; the rootblock gate must reject it.
        let mut d = vec![0u8; 1024 * 1024];
        d[0..4].copy_from_slice(b"PFS\x01");
        assert!(!fs_amiga::pfs3::looks_like_pfs3(&mut Cursor::new(&d), 0));
    }

    #[test]
    fn detect_superfloppy_sfs_probe_rejects_bare_magic() {
        // `SFS\0` at byte 0 with nothing behind it is a custom bootblock, not a
        // volume. The ownblock + checksum gate must reject it rather than hand
        // the SFS driver a face-plant.
        let mut d = vec![0u8; 1024 * 1024];
        d[0..4].copy_from_slice(b"SFS\0");
        d[52..56].copy_from_slice(&512u32.to_be_bytes());
        assert!(!fs_amiga::sfs::looks_like_sfs(&mut Cursor::new(&d), 0));
    }

    #[test]
    fn test_amiga_ndos_classification() {
        // A custom bootblock Amiga disk: valid `DOS\0` boot-block magic, a
        // root-block pointer of 880 (standard 880K floppy), but the root
        // block itself is all zeros — no AmigaDOS filesystem. Must classify
        // as Amiga-NDOS, not DOS\0 (which would face-plant in the AFFS parser).
        let mut data = vec![0u8; 901_120]; // 1760 blocks
        data[0..4].copy_from_slice(b"DOS\0");
        // boot-block root pointer (big-endian u32 at offset 8) = block 880
        data[8..12].copy_from_slice(&880u32.to_be_bytes());
        // block 880 left zero -> no T_HEADER/ST_ROOT.

        let mut cursor = Cursor::new(data);
        let table = PartitionTable::detect(&mut cursor).unwrap();
        assert_eq!(table.type_name(), "None");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].type_name, "Amiga NDOS (no filesystem)");
        assert_eq!(
            parts[0].partition_type_string.as_deref(),
            Some("Amiga-NDOS")
        );
    }

    #[test]
    fn test_amiga_dos_with_valid_root_block_is_affs() {
        // Same boot-block magic, but this time block 880 carries a real
        // root block (T_HEADER + ST_ROOT). Must classify as DOS\0 so the
        // AFFS driver gets dispatched — i.e. the NDOS path must NOT swallow
        // genuine AmigaDOS floppies.
        let mut data = vec![0u8; 901_120];
        data[0..4].copy_from_slice(b"DOS\0");
        data[8..12].copy_from_slice(&880u32.to_be_bytes());
        let root = 880 * 512;
        data[root..root + 4].copy_from_slice(&2u32.to_be_bytes()); // T_HEADER
        data[root + 508..root + 512].copy_from_slice(&1u32.to_be_bytes()); // ST_ROOT

        let mut cursor = Cursor::new(data);
        let table = PartitionTable::detect(&mut cursor).unwrap();
        assert_eq!(table.type_name(), "None");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].partition_type_string.as_deref(), Some("DOS\\0"));
    }

    #[test]
    fn test_hfs_superfloppy_backup_flow() {
        use std::io::BufReader;

        // Simulate the EXACT backup flow for an HFS floppy using a real
        // temp file (not Cursor) to catch File+BufReader interaction bugs.
        let mut data = vec![0xAAu8; 819200]; // 800K floppy, filled with 0xAA
                                             // HFS MDB signature at offset 1024
        data[1024] = 0x42;
        data[1025] = 0x44;

        // Write to a real temp file
        let tmp_dir = std::env::temp_dir();
        let tmp_path = tmp_dir.join("rusty_backup_test_hfs_floppy.img");
        std::fs::write(&tmp_path, &data).unwrap();

        let file = std::fs::File::open(&tmp_path).unwrap();
        let mut source = BufReader::new(file);

        // Step 1: Read first 512 bytes for MBR export (same as backup)
        let mut mbr_bytes = [0u8; 512];
        source.read_exact(&mut mbr_bytes).unwrap();
        source.seek(SeekFrom::Start(0)).unwrap();

        // Step 2: Detect partition table
        let table = PartitionTable::detect(&mut source).unwrap();
        assert_eq!(table.type_name(), "None");
        let partitions = table.partitions();
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].start_lba, 0);
        let image_size = partitions[0].size_bytes;
        assert_eq!(image_size, 819200);

        // Step 3: Simulate get_file_size bypassing BufReader
        // (In real code: get_file_size(source.get_ref(), ...) seeks the
        // underlying File directly via &File impl Seek)
        {
            let inner: &std::fs::File = source.get_ref();
            let mut file_ref = inner;
            let _sz = std::io::Seek::seek(&mut file_ref, SeekFrom::End(0)).unwrap();
            std::io::Seek::seek(&mut file_ref, SeekFrom::Start(0)).unwrap();
        }

        // Step 4: Seek back and read data (trim-based path)
        let part_offset = partitions[0].start_lba * 512; // 0
        source.seek(SeekFrom::Start(part_offset)).unwrap();
        let part_reader = (&mut source).take(image_size);

        let mut output = Vec::new();
        let mut buf = [0u8; 65536]; // 64K chunks
        let mut limited = part_reader;
        loop {
            let n = limited.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            output.extend_from_slice(&buf[..n]);
        }

        // Cleanup
        let _ = std::fs::remove_file(&tmp_path);

        // Verify we read the full floppy
        assert_eq!(
            output.len(),
            819200,
            "Expected 819200 bytes but got {}",
            output.len()
        );
        assert_eq!(&output, &data);
    }

    #[test]
    fn test_real_mbr_not_superfloppy() {
        // A real MBR with valid partition entries should NOT be detected as superfloppy
        let mbr_data = make_mbr_with_chs(&[(0x0C, 2048, 1048576, 0, 1, 0, 254, 63, 100)]);
        let mut cursor = Cursor::new(mbr_data.to_vec());
        let table = PartitionTable::detect(&mut cursor).unwrap();
        assert_eq!(table.type_name(), "MBR");
    }

    /// Build a minimal GPT disk image with a protective MBR + GPT header + entries.
    fn make_gpt_disk_image(entries: &[(gpt::Guid, u64, u64, &str)]) -> Vec<u8> {
        let num_entries = 128u32;
        let entry_size = 128u32;
        let total_sectors: u64 = 34 + 1024;
        let mut image = vec![0u8; total_sectors as usize * 512];

        // Protective MBR at LBA 0
        image[446] = 0x00;
        image[450] = 0xEE; // GPT protective type
        image[454..458].copy_from_slice(&1u32.to_le_bytes());
        image[458..462].copy_from_slice(&0xFFFFFFFFu32.to_le_bytes());
        image[510] = 0x55;
        image[511] = 0xAA;

        // GPT header at LBA 1
        let hdr = 512usize;
        image[hdr..hdr + 8].copy_from_slice(&0x5452415020494645u64.to_le_bytes());
        image[hdr + 8..hdr + 12].copy_from_slice(&0x00010000u32.to_le_bytes());
        image[hdr + 12..hdr + 16].copy_from_slice(&92u32.to_le_bytes());
        image[hdr + 24..hdr + 32].copy_from_slice(&1u64.to_le_bytes());
        image[hdr + 32..hdr + 40].copy_from_slice(&(total_sectors - 1).to_le_bytes());
        image[hdr + 40..hdr + 48].copy_from_slice(&34u64.to_le_bytes());
        image[hdr + 48..hdr + 56].copy_from_slice(&(total_sectors - 34).to_le_bytes());
        image[hdr + 56..hdr + 72].copy_from_slice(&[0xAAu8; 16]);
        image[hdr + 72..hdr + 80].copy_from_slice(&2u64.to_le_bytes());
        image[hdr + 80..hdr + 84].copy_from_slice(&num_entries.to_le_bytes());
        image[hdr + 84..hdr + 88].copy_from_slice(&entry_size.to_le_bytes());

        // Partition entries at LBA 2
        for (i, (type_guid, first_lba, last_lba, name)) in entries.iter().enumerate() {
            let off = 1024 + i * entry_size as usize;
            image[off..off + 16].copy_from_slice(type_guid.as_bytes());
            // unique GUID
            image[off + 16..off + 32].copy_from_slice(&[
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
                9,
                10,
                11,
                12,
                13,
                14,
                15,
                (i as u8) + 1,
            ]);
            image[off + 32..off + 40].copy_from_slice(&first_lba.to_le_bytes());
            image[off + 40..off + 48].copy_from_slice(&last_lba.to_le_bytes());
            let name_off = off + 56;
            for (j, ch) in name.encode_utf16().enumerate() {
                let o = name_off + j * 2;
                if o + 2 <= off + entry_size as usize {
                    image[o..o + 2].copy_from_slice(&ch.to_le_bytes());
                }
            }
        }

        image
    }

    #[test]
    fn test_detect_valid_gpt_disk() {
        let ms_basic = gpt::Guid::from_string("EBD0A0A2-B9E5-4433-87C0-68B6B72699C7").unwrap();
        let image = make_gpt_disk_image(&[(ms_basic, 2048, 1050623, "DATA")]);
        let mut cursor = Cursor::new(image);
        let table = PartitionTable::detect(&mut cursor).unwrap();

        assert_eq!(table.type_name(), "GPT");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].start_lba, 2048);
        assert_eq!(parts[0].size_bytes, (1050623 - 2048 + 1) * 512);
        // GPT entries should have partition_type_string set
        assert!(parts[0].partition_type_string.is_some());
        assert_eq!(
            parts[0].partition_type_string.as_deref().unwrap(),
            "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7"
        );
    }

    #[test]
    fn test_protective_mbr_with_corrupt_gpt_returns_error() {
        // Build a disk with protective 0xEE MBR but no valid GPT header
        let mut image = vec![0u8; 34 * 512];
        // Protective MBR
        image[450] = 0xEE;
        image[454..458].copy_from_slice(&1u32.to_le_bytes());
        image[458..462].copy_from_slice(&0xFFFFFFFFu32.to_le_bytes());
        image[510] = 0x55;
        image[511] = 0xAA;
        // LBA 1 is all zeros — invalid GPT signature

        let mut cursor = Cursor::new(image);
        let result = PartitionTable::detect(&mut cursor);
        assert!(
            result.is_err(),
            "Expected error when GPT header is corrupt, not a fallback to MBR"
        );
    }

    #[test]
    fn test_detect_sgi_volhdr_fixture() {
        // The fixture is just 4 KiB; detect() expects a seekable source it
        // can also probe for size, so pad to a plausible disk image size.
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/sgi/irix_volhdr.bin");
        let mut buf = std::fs::read(&path).expect("fixture present");
        buf.resize(1 << 20, 0); // 1 MiB padding - the partition list math
                                // doesn't need real data past the header.

        let mut cursor = Cursor::new(buf);
        let table = PartitionTable::detect(&mut cursor).expect("SGI detected");
        assert_eq!(table.type_name(), "SGI");

        let parts = table.partitions();
        // Disk-wide wrappers (VOLHDR, VOLUME) are filtered out of the
        // surfaced list; the IRIX 6.5 fixture has exactly one real
        // partition (XFS at index 0).
        assert_eq!(parts.len(), 1, "expected one displayed partition");
        let xfs = &parts[0];
        assert_eq!(xfs.type_name, "SGI XFS");
        assert_eq!(xfs.partition_type_byte, sgi::SGI_TYPE_BYTE_XFS);
        assert_eq!(xfs.start_lba, 0x0004_1000);
        assert_eq!(xfs.size_bytes, 0x0BB3_F000u64 * 512);
        assert_eq!(table.disk_signature(), 0);
        // SGI partitions must NOT set `partition_type_string` — that field
        // is the APM/GPT string-route channel and would short-circuit
        // `open_filesystem` past the synthetic type-byte dispatch.
        assert!(
            xfs.partition_type_string.is_none(),
            "SGI partitions must route by type byte, not string"
        );
    }

    #[test]
    fn test_detect_ahdi_two_partitions() {
        use byteorder::{BigEndian, ByteOrder};
        // Build a synthetic AHDI disk: 32 MiB, with GEM @ sector 2 (8 MiB)
        // and BGM @ sector 16386 (8 MiB). No 0xAA55 trailing signature.
        let disk_sectors: usize = 65_536;
        let mut disk = vec![0u8; disk_sectors * 512];

        // GEM at slot 0
        let s0 = 0x1C6;
        disk[s0] = 0x01;
        disk[s0 + 1..s0 + 4].copy_from_slice(b"GEM");
        BigEndian::write_u32(&mut disk[s0 + 4..s0 + 8], 2);
        BigEndian::write_u32(&mut disk[s0 + 8..s0 + 12], 16_384);

        // BGM at slot 1
        let s1 = 0x1C6 + 12;
        disk[s1] = 0x01;
        disk[s1 + 1..s1 + 4].copy_from_slice(b"BGM");
        BigEndian::write_u32(&mut disk[s1 + 4..s1 + 8], 16_386);
        BigEndian::write_u32(&mut disk[s1 + 8..s1 + 12], 16_384);

        // Disk size field
        BigEndian::write_u32(&mut disk[0x1F6..0x1FA], disk_sectors as u32);

        // Stamp the AHDI checksum so checksum_valid is true.
        let mut sum: u32 = 0;
        for chunk in disk[..512].chunks_exact(2) {
            sum = sum.wrapping_add(u16::from_be_bytes([chunk[0], chunk[1]]) as u32);
        }
        let cksum = ((0x1234u32.wrapping_sub(sum)) & 0xFFFF) as u16;
        BigEndian::write_u16(&mut disk[0x1FE..0x200], cksum);

        let mut cursor = Cursor::new(disk);
        let table = PartitionTable::detect(&mut cursor).expect("AHDI detected");
        assert_eq!(table.type_name(), "AHDI");
        let parts = table.partitions();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].type_name, "AHDI GEM");
        assert_eq!(parts[0].start_lba, 2);
        assert_eq!(parts[0].size_bytes, 16_384u64 * 512);
        assert_eq!(parts[0].partition_type_byte, 0x01); // FAT12
        assert_eq!(parts[1].type_name, "AHDI BGM");
        assert_eq!(parts[1].partition_type_byte, 0x06); // FAT16
        assert!(!parts[0].is_logical);
        assert!(!parts[0].is_extended_container);
    }

    #[test]
    fn test_detect_ahdi_does_not_fire_on_fat_superfloppy() {
        // A FAT12 floppy must still resolve to PartitionTable::None — the
        // AHDI probe should reject when the BPB is valid (`0xEB` JMP + valid
        // BPB fields) and there is no clean AHDI partition entry shape at
        // 0x1C6+.
        let mut data = vec![0u8; 1_474_560];
        data[0] = 0xEB;
        data[1] = 0x3C;
        data[2] = 0x90;
        data[3..11].copy_from_slice(b"MSDOS5.0");
        data[11] = 0x00; // 512 bps
        data[12] = 0x02;
        data[13] = 0x01;
        data[14] = 0x01;
        data[15] = 0x00;
        data[16] = 0x02;
        data[21] = 0xF0;
        // Leave bytes 446..510 zero so the AHDI entries at 0x1C6 are all
        // empty. AHDI would reject — no exists() entry.
        data[510] = 0x55;
        data[511] = 0xAA;

        let mut cursor = Cursor::new(data);
        let table = PartitionTable::detect(&mut cursor).unwrap();
        assert_eq!(table.type_name(), "None");
        assert_eq!(table.partitions()[0].type_name, "FAT");
    }

    #[test]
    fn test_sgi_magic_routed_to_sgi_not_mbr() {
        // Build a 1 MiB cursor whose sector 0 has the SGI magic and a
        // 0xAA55 trailing signature too. Detection must pick SGI, not
        // misparse as a borked MBR.
        let mut buf = vec![0u8; 1 << 20];
        buf[0..4].copy_from_slice(&sgi::SGI_VOLHDR_MAGIC.to_be_bytes());
        // Put a single XFS partition entry so partitions() yields a row.
        let off = 0x138;
        let blocks: u32 = 16 * 1024 * 2; // 16 MiB
        let first: u32 = 64;
        buf[off..off + 4].copy_from_slice(&blocks.to_be_bytes());
        buf[off + 4..off + 8].copy_from_slice(&first.to_be_bytes());
        buf[off + 8..off + 12].copy_from_slice(&sgi::SgiPartitionType::Xfs.as_u32().to_be_bytes());
        // Boot-signature bytes are deliberately left as 0 — but even if a
        // disk's bytes happened to look like a valid MBR signature, the SGI
        // magic check runs first.
        buf[510] = 0x55;
        buf[511] = 0xAA;

        let mut cursor = Cursor::new(buf);
        let table = PartitionTable::detect(&mut cursor).expect("SGI detected");
        assert_eq!(table.type_name(), "SGI");
        assert_eq!(table.partitions().len(), 1);
    }

    /// X68000 Human68k floppy with the standard little-endian BPB at offset
    /// 11 ("X68IPL30" disks) and a 68000 BRA.S (0x60) boot opcode. Must be
    /// detected as a `human68k` superfloppy, not misparsed as an MBR — the
    /// regression behind "invalid boot signature: expected 0xAA55".
    #[test]
    fn human68k_floppy_le_bpb_detected_as_superfloppy() {
        // 1232 sectors x 1024 B = 1,261,568 B (X68000 2HD), matching the
        // real MasterDisk_V2.xdf geometry.
        let total = 1232usize * 1024;
        let mut buf = vec![0u8; total];
        buf[0] = 0x60; // BRA.S (68000), not x86 JMP
        buf[1] = 0x3c;
        buf[3..11].copy_from_slice(b"X68IPL30");
        buf[11] = 0x00; // bytes/sector LE = 1024
        buf[12] = 0x04;
        buf[13] = 0x01; // sectors/cluster
        buf[14] = 0x01; // reserved sectors LE = 1
        buf[15] = 0x00;
        buf[16] = 0x02; // num FATs
        buf[17] = 0xc0; // root entries LE = 192
        buf[18] = 0x00;
        buf[19] = 0xd0; // total sectors (16-bit) LE = 1232
        buf[20] = 0x04;
        buf[21] = 0xfe; // media descriptor
        buf[22] = 0x02; // sectors/FAT LE = 2
        buf[23] = 0x00;
        // No 0xAA55 signature — Human68k floppies don't carry one.

        let mut cursor = Cursor::new(buf);
        let table = PartitionTable::detect(&mut cursor).expect("human68k detected");
        assert_eq!(table.type_name(), "None");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].type_name, "Human68k (FAT)");
        assert_eq!(parts[0].partition_type_string.as_deref(), Some("human68k"));
        assert_eq!(parts[0].size_bytes, total as u64);
    }

    /// Same, but with the Sharp/KG big-endian BPB at offset 0x12 ("Hudson
    /// soft" game disks). Human68kBpb::parse handles both layouts.
    #[test]
    fn human68k_floppy_be_bpb_detected_as_superfloppy() {
        let total = 1232usize * 1024;
        let mut buf = vec![0u8; total];
        buf[0] = 0x60; // BRA.S
        buf[1] = 0x1c;
        buf[2..16].copy_from_slice(b"Hudson soft 2.");
        // Big-endian BPB at 0x12.
        buf[0x12] = 0x04; // bytes/sector BE = 1024
        buf[0x13] = 0x00;
        buf[0x14] = 0x01; // sectors/cluster
        buf[0x15] = 0x02; // num FATs
        buf[0x16] = 0x00; // reserved sectors BE = 1
        buf[0x17] = 0x01;
        buf[0x18] = 0x00; // root entries BE = 192
        buf[0x19] = 0xc0;
        buf[0x1a] = 0x04; // total sectors (16-bit) BE = 1232
        buf[0x1b] = 0xd0;
        buf[0x1c] = 0xfe; // media descriptor
        buf[0x1d] = 0x02; // sectors/FAT

        let mut cursor = Cursor::new(buf);
        let table = PartitionTable::detect(&mut cursor).expect("human68k detected");
        assert_eq!(table.type_name(), "None");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].type_name, "Human68k (FAT)");
        assert_eq!(parts[0].partition_type_string.as_deref(), Some("human68k"));
    }
}

#[cfg(test)]
mod native_slot_tests {
    use super::*;

    /// The `slot` column and `@sN` must agree with the platform's own tools:
    /// `diskutil` counts APM map entries from 1, so the third entry is `s3`.
    #[test]
    fn apm_slots_match_diskutil_numbering() {
        let apm = apm::build_minimal_apm(
            &[
                ("Apple_Driver43".to_string(), 64, 32),
                ("Apple_HFS".to_string(), 96, 1000),
                ("Apple_HFS".to_string(), 1096, 1000),
            ],
            512,
            4000,
        );
        let table = PartitionTable::Apm(apm);
        assert!(table.has_native_slots());

        // The map and driver entries are filtered out, so position and slot
        // diverge — which is the whole reason both are shown.
        let parts = table.partitions();
        assert_eq!(parts.len(), 2, "map + driver are not data partitions");
        assert_eq!(table.native_slot(&parts[0]), Some(3));
        assert_eq!(table.native_slot(&parts[1]), Some(4));
    }
}

#[cfg(test)]
mod type_name_parity {
    use super::*;

    /// Never called — it exists so that adding a `PartitionTable` variant is a
    /// compile error here, which is the cue to extend `ALL_TYPE_NAMES` too.
    #[allow(dead_code)]
    fn every_variant_has_an_index(t: &PartitionTable) -> usize {
        match t {
            PartitionTable::Mbr(_) => 0,
            PartitionTable::Gpt { .. } => 1,
            PartitionTable::Apm(_) => 2,
            PartitionTable::Rdb(_) => 3,
            PartitionTable::Sgi(_) => 4,
            PartitionTable::SgiDkLabel(_) => 5,
            PartitionTable::Sun(_) => 6,
            PartitionTable::Next(_) => 7,
            PartitionTable::SolarisX86 { .. } => 8,
            PartitionTable::Ahdi(_) => 9,
            PartitionTable::X68k { .. } => 10,
            PartitionTable::None { .. } => 11,
            PartitionTable::Dsd { .. } => 12,
            PartitionTable::Bsd(_) => 13,
            PartitionTable::HpuxLvm(_) => 14,
            PartitionTable::AixLvm(_) => 15,
            PartitionTable::ApmTs(_) => 16,
        }
    }

    #[test]
    fn all_type_names_covers_every_variant() {
        assert_eq!(
            PartitionTable::ALL_TYPE_NAMES.len(),
            14,
            "a PartitionTable variant was added or removed: update ALL_TYPE_NAMES, \
             every_variant_has_an_index, and the README table tests/doc_parity.rs checks"
        );
    }
}

#[cfg(test)]
mod layout_expectation_tests {
    use super::*;

    fn superfloppy() -> PartitionTable {
        PartitionTable::None {
            size_bytes: 1_474_560,
            fs_hint: "FAT".into(),
        }
    }

    #[test]
    fn superfloppy_is_not_partitioned() {
        let pt = superfloppy();
        assert!(!pt.is_partitioned());
        assert!(pt.layout_matches("superfloppy"));
        assert!(pt.layout_matches("FLAT"));
        assert!(pt.layout_matches("none"));
        assert!(!pt.layout_matches("partitioned"));
        assert!(!pt.layout_matches("mbr"));
    }

    #[test]
    fn a_scheme_name_matches_only_itself() {
        let pt = PartitionTable::Dsd {
            size_bytes: 409_600,
        };
        assert!(pt.layout_matches("dsd"));
        assert!(!pt.layout_matches("mbr"));
        // Dsd has no on-disk table but yields two addressable volumes, so it
        // answers "partitioned" — that is what a caller is actually asking.
        assert!(pt.layout_matches("partitioned"));
        assert!(!pt.layout_matches("superfloppy"));
    }

    #[test]
    fn punctuation_and_case_are_ignored() {
        let pt = PartitionTable::Dsd {
            size_bytes: 409_600,
        };
        assert!(pt.layout_matches("D-S-D"));
        assert!(pt.layout_matches("dsd "));
    }

    #[test]
    fn the_vocabulary_covers_every_scheme_and_alias() {
        // A new PartitionTable variant must become askable, not silently
        // unaskable; ALL_TYPE_NAMES is pinned against the variant count by
        // type_name_parity, so this inherits that guard.
        for n in PartitionTable::ALL_TYPE_NAMES {
            assert!(is_known_layout(n), "{n} should be askable");
        }
        for (a, _) in PartitionTable::LAYOUT_ALIASES {
            assert!(is_known_layout(a), "{a} should be askable");
        }
        assert!(!is_known_layout("mbrr"));
        assert!(!is_known_layout(""));
    }
}

#[cfg(test)]
mod overlap_tests {
    use super::*;

    fn part(index: usize, start_lba: u64, size_bytes: u64) -> PartitionInfo {
        PartitionInfo {
            index,
            type_name: "test".into(),
            partition_type_byte: 0,
            start_lba,
            start_byte: None,
            size_bytes,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        }
    }

    #[test]
    fn adjacent_partitions_do_not_overlap() {
        // 119..17969, 17969..35700, 35700..115430 — the SGI-DkLabel fixture.
        let parts = [
            part(0, 119, 17_850 * 512),
            part(1, 17_969, 17_731 * 512),
            part(2, 35_700, 79_730 * 512),
        ];
        assert!(!partitions_overlap(&parts));
    }

    /// An `fx` disk describes several alternative layouts at once, so two of
    /// its slots really do claim the same sectors.
    #[test]
    fn sgi_alternative_layouts_overlap() {
        let parts = [
            part(0, 2_520, 39_480 * 512),
            part(1, 1_533_000, 39_480 * 512),
            part(2, 2_520, 1_569_960 * 512),
        ];
        assert!(partitions_overlap(&parts));
    }

    /// Order of the input must not matter — the SGI slot list is not sorted.
    #[test]
    fn overlap_is_found_whatever_the_slot_order() {
        let parts = [part(0, 1_000, 512), part(1, 0, 2_000 * 512)];
        assert!(partitions_overlap(&parts));
    }

    #[test]
    fn a_zero_length_slot_cannot_overlap_anything() {
        let parts = [part(0, 2_520, 0), part(1, 2_520, 512)];
        assert!(!partitions_overlap(&parts));
    }

    /// MBR gets away with the same shape because `build_ebr_chain` rebuilds
    /// its EBRs on restore; nothing rebuilds an AHDI XGM chain, so those disks
    /// have to be imaged whole.
    #[test]
    fn an_ahdi_xgm_chain_forces_a_whole_disk_body() {
        let mut logical = part(1, 2_048, 1024);
        logical.is_logical = true;
        let parts = [part(0, 2, 1024), logical];
        let ahdi = ahdi_table();
        assert_eq!(
            whole_disk_body_reason(&ahdi, &parts),
            Some("its XGM extended chain has no writer")
        );
        // Primaries only: the per-partition split is fine.
        assert_eq!(whole_disk_body_reason(&ahdi, &parts[..1]), None);
    }

    /// A real two-primary AHDI root sector, built by the provisioner.
    fn ahdi_table() -> PartitionTable {
        use crate::partition::provision::{self, Geometry, PartSpec};
        use crate::partition::type_catalog::TableKind;
        const TOTAL: u64 = 8 * 1024 * 1024;
        let geometry = Geometry::default();
        let specs = vec![PartSpec {
            size: Some(2 * 1024 * 1024),
            type_text: Some("GEM".to_string()),
            name: None,
        }];
        let align = provision::default_align(TableKind::Atari, geometry);
        let placed =
            provision::place(&specs, TableKind::Atari, TOTAL, align, geometry).expect("place");
        let mut img = std::io::Cursor::new(vec![0u8; TOTAL as usize]);
        provision::write_table(&mut img, TableKind::Atari, &placed, TOTAL, geometry)
            .expect("write an AHDI root sector");
        img.set_position(0);
        PartitionTable::detect(&mut img).expect("detect AHDI")
    }

    #[test]
    fn the_whole_disk_stand_in_starts_at_zero_and_spans_the_drive() {
        let table = PartitionTable::None {
            size_bytes: 4096,
            fs_hint: "Unknown".into(),
        };
        let p = whole_disk_partition(&table, 4096);
        assert_eq!(p.byte_offset(), 0, "its body has to carry the label");
        assert_eq!(p.size_bytes, 4096);
    }
}

#[cfg(test)]
mod unrecognized_media_tests {
    use super::*;
    use std::io::Cursor;

    /// Nothing identified the medium, so the diagnosis must say that — not
    /// blame the MBR, which for a signatureless format was never there to be
    /// wrong. Regression guard for the message that sent a user hunting a
    /// detection regression that did not exist.
    #[test]
    fn unidentified_media_names_itself_and_offers_a_way_out() {
        let mut img = vec![0x5Au8; 600 * 1024];
        img[510] = 0x12;
        img[511] = 0x34;
        let err = PartitionTable::detect(&mut Cursor::new(img)).unwrap_err();
        assert!(
            matches!(err, RustyBackupError::UnrecognizedMedia(_)),
            "expected UnrecognizedMedia, got {err:?}"
        );
        let text = err.to_string();
        assert!(text.contains("no partition table"), "got: {text}");
        assert!(text.contains("--fs-type"), "must offer the way out: {text}");
    }

    /// A whitelisted floppy size keeps its superfloppy fallback. Signatureless
    /// discs of other sizes must still fail — `cli_cpm_floppy::
    /// ls_without_fs_type_still_errors_clearly` depends on it.
    #[test]
    fn a_whitelisted_floppy_size_still_falls_back_to_superfloppy() {
        let mut img = vec![0x5Au8; 1_474_560];
        img[510] = 0x12;
        img[511] = 0x34;
        let table = PartitionTable::detect(&mut Cursor::new(img)).unwrap();
        assert!(matches!(table, PartitionTable::None { .. }));
    }
}

#[cfg(test)]
mod moved_tests;
