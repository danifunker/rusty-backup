pub mod alignment;
mod free;
mod rows;
mod superfloppy;
use part_tables::apm;
use part_tables::apollo::ApolloDiskLabel;
use part_tables::ddo::DriveOverlay;
use part_tables::pc98::Pc98Table;
use part_tables::xbox::XboxDiskLayout;
/// `partition_type_string` of a Domain/OS logical volume.
pub const APOLLO_LV_TYPE: &str = "apollo-lv";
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
pub use free::{
    free_regions, free_regions_from_ranges, largest_free_region, parse_size, FreeRegion,
};
pub(crate) use rows::is_lvm_type;
use rows::{
    apollo_partitions, bsd_partitions, hpux_lvm_partitions, lvm_rows, mbr_partitions,
    pc98_partitions, solaris_slice_partitions, ts_map_partitions, xbox_partitions,
};
pub use rows::{
    is_volume_view, partitions_with_volumes, volume_rows, APOLLO_RESERVED_ROW_INDEX,
    BSD_LIF_ROW_INDEX, LVM2_INDEX_BASE, LVM2_ROW, LVM_UNAVAILABLE, MD_ROW, SOLARIS_MBR_INDEX_BASE,
};
use superfloppy::{
    detect_superfloppy, is_floppy_size, probe_apm_without_ddr, qnx2_one_based_starts,
};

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
    /// Apollo Domain/OS physical-volume label listing the disk's logical volumes; read-only,
    /// see `part_tables::apollo`.
    Apollo(ApolloDiskLabel),
    /// Xbox / Xbox 360 drive or 360 memory unit: fixed offsets, no table on disk; read-only,
    /// see `part_tables::xbox`.
    Xbox(XboxDiskLayout),
    /// OnTrack Disk Manager or EZ-Drive disk: the table behind the overlay's decoy; read-only,
    /// see `part_tables::ddo`.
    Overlay(DriveOverlay),
    /// NEC PC-98 hard disk; read-only table, see `part_tables::pc98`.
    Pc98(Pc98Table),
    /// ZX Spectrum +3e IDEDOS disk; see `part_tables::idedos`. +3DOS partitions grow in place.
    Idedos(part_tables::idedos::IdedosTable),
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

/// Whether sector 0 starts an MBR or GPT whose partitions all lie on the disk.
fn has_sound_table(sector0: &[u8; 512], reader: &mut (impl Read + Seek), size: u64) -> bool {
    let Ok(mbr) = Mbr::parse(sector0) else {
        return false;
    };
    if mbr.is_protective_gpt() {
        return Gpt::parse(reader).is_ok();
    }
    let entries = mbr.active_entries();
    !entries.is_empty()
        && (0..4).all(|i| sector0[446 + i * 16] & 0x7F == 0)
        && entries.iter().all(|e| {
            let end = u64::from(e.start_lba) + u64::from(e.total_sectors);
            e.start_lba > 0 && e.total_sectors > 0 && end <= size / 512
        })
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
        if let Some(label) = ApolloDiskLabel::detect(reader) {
            return Ok(PartitionTable::Apollo(label));
        }
        if let Some(layout) = XboxDiskLayout::detect(reader) {
            return Ok(PartitionTable::Xbox(layout));
        }
        if let Some(overlay) = DriveOverlay::detect(reader) {
            return Ok(PartitionTable::Overlay(overlay));
        }
        if let Some(table) = Pc98Table::detect(reader) {
            return Ok(PartitionTable::Pc98(table));
        }
        if let Some(table) = part_tables::idedos::IdedosTable::detect(reader) {
            return Ok(PartitionTable::Idedos(table));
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
        // A sound table wins: the label before its first partition is left from an earlier use.
        let has_table = has_sound_table(&mbr_data, reader, size_bytes);
        if !has_table && lvm::linux::detect(reader, 0, size_bytes).is_some() {
            return Ok(PartitionTable::None {
                size_bytes,
                fs_hint: "Linux LVM".to_string(),
            });
        }
        reader
            .seek(SeekFrom::Start(0))
            .map_err(RustyBackupError::Io)?;

        // A whole-disk RAID member whose superblock comes first: its volume lists after it.
        if !has_table
            && part_tables::md::detect(reader, 0, size_bytes).is_some_and(|m| m.data_offset > 0)
        {
            return Ok(PartitionTable::None {
                size_bytes,
                fs_hint: "Linux RAID".to_string(),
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
            PartitionTable::Mbr(_) | PartitionTable::Ahdi(_) | PartitionTable::Overlay(_) => {
                Some(raw + 1)
            }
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
            | PartitionTable::Apollo(_)
            | PartitionTable::Xbox(_)
            | PartitionTable::Pc98(_)
            | PartitionTable::Idedos(_)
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
                | PartitionTable::Apollo(_)
                | PartitionTable::Xbox(_)
                | PartitionTable::Overlay(_)
                | PartitionTable::Pc98(_)
                | PartitionTable::Idedos(_)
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
            PartitionTable::Apollo(label) => apollo_partitions(label),
            PartitionTable::Xbox(layout) => xbox_partitions(layout),
            PartitionTable::Overlay(overlay) => mbr_partitions(&overlay.mbr),
            PartitionTable::Pc98(table) => pc98_partitions(table),
            PartitionTable::Idedos(table) => rows::idedos_partitions(table),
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
                // Any other raw ProFile image: opened whole, its volume located inside.
                let is_profile = fs_hint == "profile";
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
                } else if is_profile {
                    "Lisa ProFile".to_string()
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
                        || is_profile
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
            PartitionTable::Apollo(_) => "Apollo",
            PartitionTable::Xbox(_) => "Xbox",
            PartitionTable::Overlay(o) => o.kind.name(),
            PartitionTable::Pc98(_) => "PC-98",
            PartitionTable::Idedos(_) => "IDEDOS",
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
            PartitionTable::Overlay(o) => o.mbr.disk_signature,
            PartitionTable::Gpt { protective_mbr, .. } => protective_mbr.disk_signature,
            PartitionTable::Apm(_)
            | PartitionTable::ApmTs(_)
            | PartitionTable::Rdb(_)
            | PartitionTable::Sgi(_)
            | PartitionTable::SgiDkLabel(_)
            | PartitionTable::Sun(_)
            | PartitionTable::Next(_)
            | PartitionTable::Bsd(_)
            | PartitionTable::Apollo(_)
            | PartitionTable::Xbox(_)
            | PartitionTable::Pc98(_)
            | PartitionTable::Idedos(_)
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

#[cfg(test)]
mod tests;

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
            PartitionTable::Apollo(_) => 17,
            PartitionTable::Xbox(_) => 18,
            PartitionTable::Overlay(_) => 19,
            PartitionTable::Pc98(_) => 20,
            PartitionTable::Idedos(_) => 21,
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
mod detection_snapshot;
#[cfg(test)]
mod moved_tests;
#[cfg(test)]
mod relabel_tests;
