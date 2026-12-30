//! Which filesystem is at an offset: the probe order the app has always used, every family
//! checked in turn. Each check is the family crate's own (`fs_unix::vxfs::detect`, ...).

use std::io::{Read, Seek, SeekFrom};

use dsk_tape::sun2tape;
use fs_8bit::{andos, atari_dos, cbm, dfs, dragondos, oric, os9, qdos_mdv, rsdos, ti99, trdos};
use fs_apfs::apfs;
use fs_apple2::ucsd;
use fs_dec::ods;
use fs_pc::{fat, human68k};
use fs_qnx::{qnx4, qnx6};
use fs_unix::{bfs, efs_v1, jfs1, minix, ofs, ufs, vxfs};

/// ext2/3/4 superblock: the 0xEF53 magic plus the fields no real volume has at
/// zero, so a stray magic inside another filesystem's block is not enough.
pub fn ext_superblock_plausible(sb: &[u8; 512]) -> bool {
    let inodes = u32::from_le_bytes([sb[0], sb[1], sb[2], sb[3]]);
    let blocks = u32::from_le_bytes([sb[4], sb[5], sb[6], sb[7]]);
    let log_block_size = u32::from_le_bytes([sb[0x18], sb[0x19], sb[0x1A], sb[0x1B]]);
    sb[0x38] == 0x53 && sb[0x39] == 0xEF && inodes != 0 && blocks != 0 && log_block_size <= 6
}

/// Classic HFS MDB: a non-zero block count and a 512-multiple block size.
pub fn hfs_mdb_plausible(sb: &[u8; 512]) -> bool {
    let nm_al_blks = u16::from_be_bytes([sb[18], sb[19]]);
    let al_blk_siz = u32::from_be_bytes([sb[20], sb[21], sb[22], sb[23]]);
    nm_al_blks != 0 && al_blk_siz != 0 && al_blk_siz & 511 == 0
}

/// HFS+/HFSX volume header: version 4 or 5 and a power-of-two block size >= 512.
pub fn hfsplus_header_plausible(sb: &[u8; 512]) -> bool {
    let version = u16::from_be_bytes([sb[2], sb[3]]);
    let block_size = u32::from_be_bytes([sb[40], sb[41], sb[42], sb[43]]);
    (4..=5).contains(&version) && block_size >= 512 && block_size.is_power_of_two()
}

/// Auto-detect the filesystem type at a given offset by probing magic bytes.
/// Returns a string hint: "fat", "ntfs", "exfat", "hfs", "hfsplus", "ext", or "unknown".
///
/// All reads are done at 512-byte-aligned offsets with 512-byte buffers so this
/// function works on both regular files and raw character devices (e.g. /dev/rdiskN
/// on macOS, which requires sector-aligned I/O).
pub fn detect_filesystem_type<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> &'static str {
    // Sector 0: FAT/NTFS/exFAT detection (boot sector, OEM ID at bytes 3-10).
    // Read a full 512-byte sector so the underlying raw-device read is aligned.
    if reader.seek(SeekFrom::Start(partition_offset)).is_err() {
        return "unknown";
    }
    let mut sector0 = [0u8; 512];
    if reader.read_exact(&mut sector0).is_err() {
        return "unknown";
    }
    if sun2tape::looks_like_tape(&sector0) {
        return "sun2tape";
    }
    if &sector0[3..11] == b"NTFS    " {
        return "ntfs";
    }
    if &sector0[3..11] == b"EXFAT   " {
        return "exfat";
    }
    // SquashFS: "hsqs" at offset 0. Probed early because the magic is
    // distinctive and sits where a boot sector's JMP would be, so leaving it
    // until after the FAT heuristics risks a misclassification.
    if &sector0[0..4] == b"hsqs" {
        return "squashfs";
    }
    // cramfs: magic 0x28CD3D45 + "Compressed ROMFS" at byte 0, or at 512 behind a boot pad.
    if fs_squashfs::cramfs::looks_like_cramfs(reader, partition_offset) {
        return "cramfs";
    }
    // SIMH tape image: records with their length before and after.
    if dsk_tape::simh::looks_like_simh(reader, partition_offset) {
        return "SIMH tape";
    }
    // Intel ISIS-II: a directory whose first entry is itself.
    if fs_8bit::isis::looks_like_isis(reader, partition_offset) {
        return "ISIS-II";
    }
    // VTech Laser / VZ: raw tracks with their own sector marks.
    if fs_8bit::vzdos::looks_like_vzdos(reader, partition_offset) {
        return "VZ-DOS";
    }
    // Sharp MZ Disk BASIC: volume information in block 15, inverted or not.
    if fs_8bit::sharpmz::looks_like_sharpmz(reader, partition_offset) {
        return "Sharp MZ";
    }
    // Elektronika BK MicroDOS family: the mark at byte 100h.
    if fs_8bit::bkdos::looks_like_bkdos(reader, partition_offset) {
        return "BK MicroDOS";
    }
    // Thomson TO / MO: an allocation table on track 20 that reserves its own blocks.
    if fs_8bit::thomson::looks_like_thomson(reader, partition_offset) {
        return "Thomson DOS";
    }
    // Opus Discovery: a boot sector and catalogue that agree on the disk size.
    if fs_8bit::opus::looks_like_opus(reader, partition_offset) {
        return "Opus Discovery";
    }
    // TR-DOS .scl archives: a signature and headers that add up to the size.
    if fs_8bit::scl::looks_like_scl(reader, partition_offset) {
        return "TR-DOS SCL";
    }
    // ZX Microdrive cartridges: 543-byte records with sound checksums.
    if fs_8bit::microdrive::looks_like_microdrive(reader, partition_offset) {
        return "ZX Microdrive";
    }
    // Coleco Adam: a directory that starts with its volume, BOOT and itself.
    if fs_8bit::adam::looks_like_adam(reader, partition_offset) {
        return "Adam EOS";
    }
    // OMFS (Rio Karma, ReplayTV): a superblock at byte 256.
    if fs_unix::omfs::looks_like_omfs(reader, partition_offset) {
        return "omfs";
    }
    // OCFS2: an inode-shaped superblock in block 2, whatever the block size.
    if fs_unix::ocfs2::looks_like_ocfs2(reader, partition_offset) {
        return "ocfs2";
    }
    // TRS-80 DOSes: a directory whose names all match its hash table.
    if fs_8bit::trsdos::looks_like_trsdos(reader, partition_offset) {
        return "TRSDOS";
    }
    // SAM Coupe / +D: an 800 KiB disk whose files' sector chains can be followed.
    if fs_8bit::samdos::looks_like_samdos(reader, partition_offset) {
        return "SAMDOS";
    }
    // Oric Sedoric: a bitmap on track 20 that matches the image size.
    if fs_8bit::sedoric::looks_like_sedoric(reader, partition_offset) {
        return "Sedoric";
    }
    // NEC N88-BASIC: three equal allocation tables on the directory track.
    if fs_8bit::n88::looks_like_n88(reader, partition_offset) {
        return "N88-BASIC";
    }
    // Atari SpartaDOS: a boot sector that leads to a root directory.
    if fs_8bit::sparta::looks_like_sparta(reader, partition_offset) {
        return "SpartaDOS";
    }
    // MyDOS and double-density DOS 2: a VTOC, and file chains that hold together.
    if fs_8bit::sparta::looks_like_mydos(reader, partition_offset) {
        return "MyDOS";
    }
    // UnixWare / SCO boot filesystem: magic 1BADFACEh at byte 0.
    if fs_unix::uwbfs::looks_like_uwbfs(reader, partition_offset) {
        return "uwbfs";
    }
    // dump(8) tape of a Unix filesystem: a checksummed 1 KiB header.
    if dsk_tape::dump::looks_like_dump(reader, partition_offset) {
        return "dump";
    }
    // F2FS: magic 0xF2F52010 at 1 KiB (Android phones, SD cards).
    if fs_unix::f2fs::looks_like_f2fs(reader, partition_offset) {
        return "f2fs";
    }
    // NILFS2: magic 0x3434 at byte 1030, with a checksum.
    if fs_unix::nilfs2::looks_like_nilfs2(reader, partition_offset) {
        return "nilfs2";
    }
    // GFS2 cluster filesystem: metadata magic 0x01161970 at 64 KiB.
    if fs_unix::gfs2::looks_like_gfs2(reader, partition_offset) {
        return "gfs2";
    }
    // UBI flash image ("UBI#") or a bare UBIFS volume (node magic 0x06101831).
    if fs_squashfs::ubifs::looks_like_ubi_or_ubifs(reader, partition_offset) {
        return "ubifs";
    }
    // Linux xiafs (1993): magic 0x012FD16D at byte 572.
    if fs_unix::early_linux::looks_like_xiafs(reader, partition_offset) {
        return "xiafs";
    }
    // Original Linux extfs (1992): 0x137D where ext2 later put 0xEF53.
    if fs_unix::early_linux::looks_like_extfs(reader, partition_offset) {
        return "extfs";
    }
    // Xbox / Xbox 360 FATX partition dump: "FATX" or "XTAF" at byte 0.
    if fs_pc::fatx::looks_like_fatx(reader, partition_offset) {
        return "fatx";
    }
    // EROFS (Android system images, container layers): magic 0xE0F5E1E2 at byte 1024.
    if fs_squashfs::erofs::looks_like_erofs(reader, partition_offset) {
        return "erofs";
    }
    // JFFS2 flash dump: a node with magic 0x1985 and a good header CRC at byte 0.
    if fs_squashfs::jffs2::looks_like_jffs2(reader, partition_offset) {
        return "jffs2";
    }
    // Linux romfs: "-rom1fs-" at byte 0 (boot ROMs, tiny initrds).
    if fs_unix::romfs::looks_like_romfs(reader, partition_offset) {
        return "romfs";
    }
    // OS/2 HPFS: its boot block also begins with a JMP and a plausible 512/1
    // BPB, so it would be misclassified by the FAT heuristic below. Detect it
    // first via the super block (sector 16) + spare block (sector 17) magics.
    if fs_pc::hpfs_probe::looks_like_hpfs(reader, partition_offset) {
        return "hpfs";
    }
    // Symbolics FEP: a `LABL` label in block 0 and its copy one block on.
    if fs_fep::fep::looks_like_fep(reader, partition_offset) {
        return "fep";
    }
    // Tru64 AdvFS: magic 0x11081953 in the fake superblock at block 16, metadata page at block 32.
    if fs_dec::advfs::looks_like_advfs(reader, partition_offset) {
        return "advfs";
    }
    // OpenVMS Files-11: a checksummed home block at LBN 1 (`DECFILE11B`).
    if ods::looks_like_ods(reader, partition_offset) {
        return "ods";
    }
    // System V / Xenix: a superblock at byte 512 whose magic sits at 504 or 496.
    if fs_unix::sysv::looks_like_sysv(reader, partition_offset) {
        return "sysv";
    }
    // Oric Jasmin: exact 178432/356864-byte flat 256-byte-sector image with the
    // free-map format markers at block 340. Very specific, so probe early.
    if oric::looks_like_oric_jasmin(reader, partition_offset) {
        return "oric_jasmin";
    }
    // X68000 Human68k HDD: BRA.S at byte 0 and a big-endian BPB, which the FAT
    // heuristic below cannot read; the resizer and min-size paths key off it.
    if human68k::looks_like_human68k_hdd(&sector0) {
        return "human68k";
    }
    // FAT boot sectors begin with a JMP (0xEB short or 0xE9 near). But a JMP
    // opcode alone is a weak signal: syslinux/extlinux install their boot code
    // into the reserved first 1024 bytes of an ext2/3/4 volume, and that code
    // also begins `EB 58 90`. Only treat this as FAT when the BPB is plausible
    // — a nonzero bytes-per-sector within range and a nonzero
    // sectors-per-cluster — so an ext partition with a boot loader falls
    // through to the ext2 superblock-magic check below. The gate mirrors
    // `fat::FatFilesystem::open`, which rejects bytes_per_sector 0 / >4096 and
    // sectors_per_cluster 0.
    // QNX 4's boot block carries an x86 jump and a FAT-like BPB; its root entry at block 1 decides.
    if qnx4::looks_like_qnx4(reader, partition_offset) {
        return "qnx4";
    }
    if sector0[0] == 0xEB || sector0[0] == 0xE9 {
        let bytes_per_sector = u16::from_le_bytes([sector0[11], sector0[12]]);
        let sectors_per_cluster = sector0[13];
        if bytes_per_sector != 0 && bytes_per_sector <= 4096 && sectors_per_cluster != 0 {
            return "fat";
        }
        // Otherwise the JMP is a boot loader, not a FAT BPB — fall through.
    } else if fat::has_fat_boot_start(&sector0) {
        // Atari TOS: no x86 JMP, but a BPB strict enough to rule out stray bytes.
        return "fat";
    }
    // XFS superblock magic ("XFSB") at byte 0 of the partition. Both v4
    // (IRIX-compatible) and v5/CRC superblocks share this magic and are
    // fully supported for read + edit + fsck (§2.1 hole (E)).
    if &sector0[0..4] == b"XFSB" {
        return "xfs";
    }
    // APFS container superblock (NXSB) magic at offset 32 of block 0. The full
    // checksum-validated checkpoint scan happens in ApfsFilesystem::open; here
    // we only sniff the magic + a plausible block size on the single probe read.
    if apfs::detect_apfs(&sector0) {
        return "apfs";
    }

    // Sectors 2-3 (offset 1024): HFS/HFS+ volume header / MDB and ext superblock.
    //   HFS/HFS+ signature is at byte 0 of this block.
    //   ext superblock magic (0xEF53 LE) is at byte 0x38 = 56 of this block.
    //   All in one sector-aligned, sector-sized read.
    if reader
        .seek(SeekFrom::Start(partition_offset + 1024))
        .is_ok()
    {
        let mut sb_buf = [0u8; 512];
        if reader.read_exact(&mut sb_buf).is_ok() {
            // ext goes first: its magic sits at +0x38 where an MDB keeps the
            // volume name, while an ext inode count can forge an HFS signature.
            if ext_superblock_plausible(&sb_buf) {
                return "ext";
            }
            let sig = u16::from_be_bytes([sb_buf[0], sb_buf[1]]);
            match sig {
                // HFS MDB; drEmbedSigWord at 124 marks a wrapped HFS+ volume.
                0x4244 if hfs_mdb_plausible(&sb_buf) => {
                    let embed_sig = u16::from_be_bytes([sb_buf[124], sb_buf[125]]);
                    // HFSX can be embedded as well, which the resize guard already knew (FSG-019).
                    if embed_sig == 0x482B || embed_sig == 0x4858 {
                        return "hfsplus";
                    }
                    return "hfs";
                }
                0x482B | 0x4858 if hfsplus_header_plausible(&sb_buf) => return "hfsplus",
                // MFS: pre-HFS, used by Mac 128K/512K and Mac Plus on 400 KB
                // single-sided floppies. Same byte-1024 MDB convention as HFS.
                0xD2D7 => return "mfs",
                _ => {}
            }
            // ProDOS volume directory key block: prev_block==0, storage_type nibble==0xF,
            // entry_length==39, entries_per_block==13.
            // The directory header entry starts at offset 4 (after the 4-byte
            // prev/next block pointers), so entry_length and entries_per_block
            // (offsets 31 and 32 within the 39-byte header entry) land at
            // block bytes 35 and 36.
            if sb_buf[0] == 0
                && sb_buf[1] == 0
                && (sb_buf[4] >> 4) == 0xF
                && (sb_buf[4] & 0xF) >= 1
                && sb_buf[35] == 39
                && sb_buf[36] == 13
            {
                return "prodos";
            }
            // Minix superblock: block 1 (this offset-1024 sector). Magic at
            // +16 (V1/V2: 0x137F/0x138F/0x2468/0x2478) or +24 (V3: 0x4D5A).
            if let Some(name) = minix::detect_magic(&sb_buf) {
                return name;
            }
            // UCSD p-System volume label at block 2 (this offset-1024 read).
            // No magic — a structural signature — so it is checked last here.
            if ucsd::looks_like_ucsd(&sb_buf) {
                return "ucsd";
            }
        }
    }
    // QNX 2: a root directory entry at byte 68 of block 1 whose extent checks out.
    if qnx2fs::looks_like_qnx2(reader, partition_offset) {
        return "qnx2";
    }
    // QNX 4 was probed ahead of FAT (FSG-021); QNX 6: its superblock magic after the 8 KiB boot area.
    if qnx6::looks_like_qnx6(reader, partition_offset) {
        return "qnx6";
    }

    // Sector 1 (offset 512): EFS superblock. EFS magic is at offset 28
    // of the sector (0x00072959 / 0x0007295A, big-endian). BeOS BFS puts its
    // superblock in the same sector with `BFS1` at offset 32, in either order.
    if reader.seek(SeekFrom::Start(partition_offset + 512)).is_ok() {
        let mut efs_buf = [0u8; 512];
        if reader.read_exact(&mut efs_buf).is_ok() {
            let magic = u32::from_be_bytes([efs_buf[28], efs_buf[29], efs_buf[30], efs_buf[31]]);
            if magic == 0x0007_2959 || magic == 0x0007_295A {
                return "efs";
            }
            if bfs::BfsSuperBlock::parse(&efs_buf).is_ok() {
                return "bfs";
            }
            // BeOS/PPC has no boot block, so its superblock starts at byte 0.
            if reader.seek(SeekFrom::Start(partition_offset)).is_ok() {
                let mut head = [0u8; 512];
                if reader.read_exact(&mut head).is_ok() && bfs::BfsSuperBlock::parse(&head).is_ok()
                {
                    return "bfs";
                }
            }
        }
    }

    // Same sector, different filesystem: the original SGI EFS (IRIS 2000 /
    // 3000) puts `fs_magic` 0x041755 at offset 0x26 instead, and the image
    // may be byte-swapped, so the probe tries both orders.
    if efs_v1::detect(reader, partition_offset).is_some() {
        return "efs_v1";
    }

    // Sector 0 again: AmigaDOS "DOS\x" boot block (variants 0..7).
    if &sector0[0..3] == b"DOS" && sector0[3] <= 7 {
        return "affs";
    }

    // BeOS OFS (pre-BFS, DR1..DR8): a table of contents at sector 0 whose
    // bitmap geometry has to cover the volume it claims. No magic number, so
    // this runs after every format that has one.
    if ofs::OfsToc::parse(&sector0).is_ok() {
        return "ofs";
    }

    // Sector 128 (offset 65536 = 0x10000): btrfs superblock AND ReiserFS
    // superblock share this offset. btrfs magic "_BHRfS_M" sits at offset
    // 0x40 within the superblock; ReiserFS magic sits at offset 52
    // (0x34) of the same superblock. One sector-aligned 512-byte read
    // disambiguates both. UFS2's modern superblock lives at the same
    // offset; its magic lands at +1372 (= byte 66908 absolute) so the
    // sector-aligned 512-byte read at 66560 covers it too.
    if reader
        .seek(SeekFrom::Start(partition_offset + 0x10000))
        .is_ok()
    {
        let mut sb64k = [0u8; 512];
        if reader.read_exact(&mut sb64k).is_ok() {
            if &sb64k[0x40..0x48] == b"_BHRfS_M" {
                return "btrfs";
            }
            // ReiserFS magics live at offset 52. v3.5 = "ReIsErFs",
            // v3.6 = "ReIsEr2Fs", reiser4 = "ReIsEr4" (rejected at open).
            let rmagic = &sb64k[52..62];
            if rmagic.starts_with(b"ReIsErFs")
                || rmagic.starts_with(b"ReIsEr2Fs")
                || rmagic.starts_with(b"ReIsEr4")
            {
                return "reiserfs";
            }
        }
    }

    // UFS magic probes. UFS1 lives at byte 8192 (SBLOCK_UFS1) with magic
    // 0x00011954 at +1372 → absolute byte 9564; UFS2 may live at byte
    // 8192 (NetBSD makefs default for small images) OR byte 65536
    // (FreeBSD newfs default) with magic 0x19540119 at the same offset.
    // We probe both candidate locations with one 4-byte read each.
    let mut ufs_magic = [0u8; 4];
    for &cand in &[8192u64, 65536u64] {
        if reader
            .seek(SeekFrom::Start(partition_offset + cand + 1372))
            .is_err()
        {
            continue;
        }
        if reader.read_exact(&mut ufs_magic).is_err() {
            continue;
        }
        if ufs::is_ufs_magic(ufs_magic, cand == 8192) {
            return "ufs";
        }
    }
    // Veritas VxFS: magic 0xA501FCF5 at 8192 big-endian (HP-UX) or 1024 little-endian.
    if vxfs::detect(reader, partition_offset).is_some() {
        return "vxfs";
    }
    // AIX JFS (JFS1): magic 0x43218765 / 0x65872143 at byte 4096, after the LV control block.
    if jfs1::detect(reader, partition_offset) {
        return "jfs1";
    }

    // JFS2 magic probe. The primary aggregate superblock lives at byte
    // 32768 (`SUPER1_OFF`) and starts with the 4-byte ASCII magic
    // "JFS1" (Linux JFS2; AIX JFS1 is a different on-disk format with
    // different magic — rejected implicitly).
    if reader
        .seek(SeekFrom::Start(partition_offset + 0x8000))
        .is_ok()
    {
        let mut jfs_magic = [0u8; 4];
        if reader.read_exact(&mut jfs_magic).is_ok() && &jfs_magic == b"JFS1" {
            return "jfs";
        }
    }

    // ZFS blanks everything above, so any of those is newer than a pool label that is still there.
    if fs_squashfs::zfs::looks_like_zfs(reader, partition_offset) {
        return "ZFS";
    }

    // Apple DOS 3.3 VTOC at byte 0x11000 (track 17, sector 0). Same gate
    // as `partition::detect_superfloppy`: only fire on the exact 140 KB
    // Apple-II floppy geometry, since the VTOC offset would otherwise be
    // mid-stream on a different filesystem.
    let partition_size = reader
        .seek(SeekFrom::End(0))
        .ok()
        .and_then(|end| end.checked_sub(partition_offset))
        .unwrap_or(0);
    if partition_size == 143_360
        && reader
            .seek(SeekFrom::Start(partition_offset + 0x11000))
            .is_ok()
    {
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
            return "applesdos33";
        }
    }

    // Commodore CBM DOS (1541/1571/1581 .d64/.d71/.d81). Flat sector
    // dumps with no partition table; `looks_like_cbm` gates on the exact
    // geometry length AND the header-sector signature so we don't
    // false-positive on a same-sized blob.
    if cbm::looks_like_cbm(reader, partition_offset).is_some() {
        return "cbmdos";
    }

    // Atari DOS 2 (.atr stripped to its body, or headerless .xfd). Gated on
    // the exact disk geometry + a plausible VTOC at sector 360.
    if atari_dos::looks_like_atari_dos(reader, partition_offset).is_some() {
        return "ataridos";
    }

    // DragonDOS (flat .dsk, 40-track single- or double-sided). Same byte size
    // as a 40-track RS-DOS disk, but its directory track carries a
    // one's-complement geometry signature, so probe it first among the CoCo
    // family — the signature is a confident discriminator.
    if dragondos::looks_like_dragondos(reader, partition_offset).is_some() {
        return "dragondos";
    }

    // Acorn DFS (flat single-sided .ssd, 40- or 80-track). No magic; gated on
    // exact single-sided geometry AND a catalogue whose declared sector count
    // matches the disk size, which separates a real .ssd from a flat .dsd.
    if dfs::looks_like_dfs(reader, partition_offset).is_some() {
        return "acorndfs";
    }

    // OS-9 / NitrOS-9 RBF (flat .dsk/.vdk). Same byte size as a 35-track
    // RS-DOS disk, so it must be probed first: `looks_like_os9` validates the
    // LSN-0 identification sector against the image length and confirms the
    // root FD is a directory, which RS-DOS disks never satisfy.
    if os9::looks_like_os9(reader, partition_offset).is_some() {
        return "os9";
    }

    // RS-DOS / CoCo Disk BASIC (flat .dsk/.jvc, 35- or 40-track). No magic
    // number; `looks_like_rsdos` gates on exact geometry AND a structurally
    // consistent granule table + directory so OS-9 (same byte size) and
    // random blobs are rejected.
    if rsdos::looks_like_rsdos(reader, partition_offset).is_some() {
        return "rsdos";
    }

    // TR-DOS (ZX Spectrum Beta Disk, flat .trd). No partition table; gated on
    // the disk-info sector's id byte (0x10) + a valid disk-type byte at fixed
    // offsets, plus a size/geometry sanity check — a confident signature that
    // random same-sized blobs won't satisfy.
    if trdos::looks_like_trdos(reader, partition_offset).is_some() {
        return "trdos";
    }

    // TI-99/4A disk (flat V9T9 `.dsk`). The ASCII "DSK" marker at VIB offset
    // 0x0D plus a self-consistent geometry is a confident signature; distinct
    // from the CoCo/Dragon `.dsk` families even at a shared byte size.
    if ti99::looks_like_ti99(reader, partition_offset).is_some() {
        return "ti99";
    }

    // Sinclair QL QXL.WIN container: signature "QLWA" at byte 0.
    // Re-read sector 0 (sector0 is already on hand from the top of
    // this function but we re-seek for clarity / safety).
    if &sector0[0..4] == b"QLWA" {
        return "qdos";
    }

    // Acorn ADFS — Disc Record at byte 0xC00 + 0x1C0 = 0xDC0 (HD /
    // legacy floppy bblk path) or byte 0x04 (single-zone E-format
    // floppy dr0 path). Probe just enough to discriminate from random
    // data: log2(sec_size) in 8..=11, heads >= 1 (HD discs report up
    // to 9+; the field is u8), nzones >= 1. Density is a data-rate code
    // (F-format is 4, G-format 8) and is not a validity test. Matches the
    // superfloppy probe in `partition::detect_superfloppy` — every disc
    // that surfaces as "ADFS" there must also route here.
    for cand in [0xDC0u64, 0x004u64] {
        if reader
            .seek(SeekFrom::Start(partition_offset + cand))
            .is_ok()
        {
            let mut dr = [0u8; 60];
            if reader.read_exact(&mut dr).is_ok() {
                let log2_sz = dr[0];
                let secs_per_track = dr[1];
                let heads = dr[2];
                let idlen = dr[4];
                let nzones = dr[9];
                // Bytes 52..60 (`unused52` in the kernel struct) must
                // be zero per `adfs_checkdiscrecord`.
                let reserved_zero = dr[52..60].iter().all(|&b| b == 0);
                if (8..=11).contains(&log2_sz)
                    && secs_per_track >= 1
                    && heads >= 1
                    && nzones >= 1
                    && idlen >= log2_sz + 3
                    && reserved_zero
                {
                    return "adfs";
                }
            }
        }
    }

    // Old-map ADFS (D-format, and S/M/L): no Disc Record, so the probe above
    // can't find it. Detect via the checksum-valid old free-space map + a Hugo
    // root directory at byte 1024.
    if fs_8bit::adfs_oldmap::detect_old_map_dformat(reader, partition_offset) {
        return "adfs";
    }

    // BK0011M ANDOS: signature "ANDOS" at one of several boot-block
    // offsets per src/fs/andos.rs. Restrict to sector 0 to keep this
    // cheap.
    if andos::detect_andos_signature(&sector0).is_some() {
        return "andos";
    }

    // QDOS Microdrive cartridge: exact file size 174,930 bytes
    // (255 × 686) AND a recognisable sector-0 cartridge header. The
    // exact-size constraint keeps this from false-positiving on other
    // formats — every real MiSTer-distributed `.mdv` we've seen lands
    // exactly there.
    if let Ok(end) = reader.seek(SeekFrom::End(0)) {
        if end == qdos_mdv::MDV_CART_BYTES as u64 && qdos_mdv::looks_like_mdv_sector_zero(&sector0)
        {
            return "qdos_mdv";
        }
    }

    // Last resort: a FAT floppy with no BPB (DOS 1.x, Victor 9000, Acorn DOS), gated on exact size + FAT heads.
    if fs_pc::fat_nobpb::infer_bpb(reader, partition_offset).is_some() {
        return "fat";
    }
    // RT-11 has no magic: a sane directory segment chain at the home block's directory start.
    if fs_dec::rt11::looks_like_rt11(reader, partition_offset) {
        return "rt11";
    }

    "unknown"
}

/// Detect whether a type-0x07 partition is NTFS or exFAT by reading the OEM ID.
/// Returns `"ntfs"`, `"exfat"`, or `"unknown"`.
///
/// Reads a full 512-byte sector for compatibility with raw character devices.
pub fn detect_0x07_type<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> &'static str {
    if reader.seek(SeekFrom::Start(partition_offset)).is_err() {
        return "unknown";
    }
    let mut sector0 = [0u8; 512];
    if reader.read_exact(&mut sector0).is_err() {
        return "unknown";
    }
    if &sector0[3..11] == b"NTFS    " {
        "ntfs"
    } else if &sector0[3..11] == b"EXFAT   " {
        "exfat"
    } else if fs_pc::hpfs_probe::looks_like_hpfs(reader, partition_offset) {
        // OS/2 HPFS: type 0x07 shares NTFS/exFAT; confirmed by the super block
        // (sector 16) + spare block (sector 17) magics.
        "hpfs"
    } else {
        "unknown"
    }
}

/// The MBR type byte whose gates match a superfloppy's detected filesystem, so
/// a bare volume is graded like the same filesystem inside a partition table.
pub fn gate_type_byte_for_hint(fs_hint: &str) -> u8 {
    match fs_hint {
        "HFS" | "HFS+" | "HFSX" => 0xAF,
        "ext" | "btrfs" | "XFS" | "ReiserFS" | "UFS" | "JFS" | "squashfs" | "cramfs" | "ZFS"
        | "omfs" | "ocfs2" | "f2fs" | "nilfs2" | "gfs2" | "ubifs" | "xiafs" | "extfs" | "erofs"
        | "jffs2" | "romfs" => 0x83,
        "ProDOS" => 0xA8,
        "FAT" => 0x0C,
        "NTFS" | "exFAT" | "HPFS" => 0x07,
        "minix" => 0x81,
        "BFS" => 0xEB,
        "BeOS OFS" => 0xEC,
        "EFS" => 0xA1,
        "SGI EFS v1" => 0xA2,
        _ => 0,
    }
}
