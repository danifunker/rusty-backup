//! One call that answers "what is on this disk": the table, then every volume with where it is,
//! what role it plays and the filesystem in it. Built from [`crate::table`], [`crate::fs`] and
//! [`crate::lv`]; it adds no detection of its own.

use std::io::{Read, Seek, SeekFrom};

use part_tables::lvm;

use crate::fs::detect_filesystem_type;
use crate::kind::FsKind;
use crate::lv::{logical_volumes, LvContent};
use crate::table::{is_volume_view, partitions_with_volumes, PartitionInfo, PartitionTable};
use crate::Error;

/// What is on a disk image.
#[derive(Debug, Clone)]
pub struct Disk {
    /// The image's length in bytes.
    pub size: u64,
    pub table: PartitionTable,
    pub volumes: Vec<Volume>,
}

/// What a volume is to the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// A partition, slice or boot area of the table.
    Partition,
    /// The whole disk: no table, one volume.
    WholeDisk,
    /// An MBR extended partition, which only holds logical partitions.
    Container,
    /// A logical volume: AIX, HP-UX, Linux LVM2, or a Linux RAID member's data.
    LogicalVolume,
    /// Paging (AIX) or swap and dump (HP-UX): a logical volume with no filesystem.
    Swap,
}

/// Where a volume's bytes are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    /// One contiguous range.
    Bytes { offset: u64, len: u64 },
    /// `(offset, length)` runs in logical order, for a logical volume split across the disk.
    Runs(Vec<(u64, u64)>),
}

/// A filesystem and, where the format has one that matters, its version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FsId {
    pub kind: FsKind,
    /// VxFS disk layout (3 on HP-UX 10.20, 4 on 11.x); `None` for the others.
    pub version: Option<u32>,
}

/// One volume of a disk.
#[derive(Debug, Clone)]
pub struct Volume {
    /// The index `rb-cli inspect` shows, stable for a given disk.
    pub index: usize,
    /// The table's name for it: an LV name, a slice label, a partition type.
    pub name: Option<String>,
    /// The mount point its filesystem records (AIX JFS, HP-UX HFS), when it records one.
    pub mount: Option<String>,
    pub role: Role,
    pub place: Place,
    pub size: u64,
    /// `None` for a container or swap; [`FsKind::Unknown`] where nothing was recognised.
    pub fs: Option<FsId>,
    /// The table's row, for callers that need every field it carries.
    pub row: PartitionInfo,
}

/// Identify everything on the disk `r` holds. Reads only; never writes.
pub fn identify<R: Read + Seek>(r: &mut R) -> Result<Disk, Error> {
    let size = r.seek(SeekFrom::End(0))?;
    let table = PartitionTable::detect(r)?;
    let lvs = logical_volumes(&table, r);
    let whole = matches!(table, PartitionTable::None { .. });
    let mut volumes = Vec::new();
    for row in partitions_with_volumes(r, &table) {
        let lv = lvs
            .iter()
            .find(|l| l.number as usize == row.index && is_lv_row(&table, &row));
        let place = match lv {
            Some(l) if l.runs.len() > 1 => Place::Runs(l.runs.clone()),
            _ => match row
                .partition_type_string
                .as_deref()
                .and_then(lvm::decode_runs)
            {
                Some(runs) if runs.len() > 1 => Place::Runs(runs),
                _ => Place::Bytes {
                    offset: row.byte_offset(),
                    len: row.size_bytes,
                },
            },
        };
        let (role, mount, fs) = match lv.map(|l| &l.content) {
            Some(LvContent::Paging | LvContent::Swap) => (Role::Swap, None, None),
            Some(c) => {
                let mount = match c {
                    LvContent::Jfs { mount } | LvContent::Hfs { mount } => mount.clone(),
                    _ => None,
                };
                let fs = match c {
                    LvContent::Vxfs { layout } => Some(FsId {
                        kind: FsKind::Vxfs,
                        version: Some(*layout),
                    }),
                    _ => Some(fs_at(r, row.byte_offset())),
                };
                (Role::LogicalVolume, mount, fs)
            }
            None if row.is_extended_container => (Role::Container, None, None),
            None => {
                let role = if whole {
                    Role::WholeDisk
                } else if is_volume_view(&row) {
                    Role::LogicalVolume
                } else {
                    Role::Partition
                };
                (role, None, Some(fs_of(r, row.byte_offset(), Some(&row))))
            }
        };
        volumes.push(Volume {
            index: row.index,
            name: lv
                .map(|l| l.name.clone())
                .or_else(|| Some(row.type_name.clone())),
            mount,
            role,
            place,
            size: row.size_bytes,
            fs,
            row,
        });
    }
    Ok(Disk {
        size,
        table,
        volumes,
    })
}

fn is_lv_row(table: &PartitionTable, row: &PartitionInfo) -> bool {
    match table {
        PartitionTable::AixLvm(_) => row.type_name.starts_with("AIX LVM "),
        PartitionTable::HpuxLvm(_) => row.type_name.starts_with("HP-UX LVM "),
        _ => false,
    }
}

/// The filesystem at `offset`, with the VxFS layout where it is VxFS.
pub fn fs_at<R: Read + Seek>(r: &mut R, offset: u64) -> FsId {
    fs_of(r, offset, None)
}

/// [`fs_at`], falling back to the RDB DosType the row carries, which names PFS3 and SFS volumes.
fn fs_of<R: Read + Seek>(r: &mut R, offset: u64, row: Option<&PartitionInfo>) -> FsId {
    let found = fs_found(r, offset);
    match row.and_then(|p| p.partition_type_string.as_deref()) {
        Some(ts) if found.kind == FsKind::Unknown => {
            FsKind::from_amiga_dos_type(ts).map_or(found, |kind| FsId {
                kind,
                version: None,
            })
        }
        _ => found,
    }
}

fn fs_found<R: Read + Seek>(r: &mut R, offset: u64) -> FsId {
    let kind = FsKind::from_token(detect_filesystem_type(r, offset));
    let version = match kind {
        FsKind::Vxfs => vxfs_layout(r, offset),
        _ => None,
    };
    FsId { kind, version }
}

fn vxfs_layout<R: Read + Seek>(r: &mut R, offset: u64) -> Option<u32> {
    let (at, big) = fs_unix::vxfs::detect(r, offset)?;
    let mut b = [0u8; 4];
    r.seek(SeekFrom::Start(offset + at + 4)).ok()?;
    r.read_exact(&mut b).ok()?;
    Some(if big {
        u32::from_be_bytes(b)
    } else {
        u32::from_le_bytes(b)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    const MIB: u64 = 1024 * 1024;

    fn fat() -> Vec<u8> {
        fs_pc::fat::create_blank_fat(8 * MIB, Some("RBTEST")).unwrap()
    }

    #[test]
    fn a_bare_fat_volume_is_the_whole_disk() {
        let d = identify(&mut Cursor::new(fat())).unwrap();
        assert_eq!(d.volumes.len(), 1);
        let v = &d.volumes[0];
        assert_eq!(v.role, Role::WholeDisk);
        assert_eq!(v.fs.map(|f| f.kind), Some(FsKind::Fat));
        assert_eq!(
            v.place,
            Place::Bytes {
                offset: 0,
                len: 8 * MIB
            }
        );
    }

    #[test]
    fn an_mbr_partition_is_found_where_its_entry_says() {
        let vol = fat();
        let mut img = vec![0u8; MIB as usize];
        let e = 446;
        img[e + 4] = 0x06;
        img[e + 8..e + 12].copy_from_slice(&2048u32.to_le_bytes());
        img[e + 12..e + 16].copy_from_slice(&((vol.len() as u32) / 512).to_le_bytes());
        img[510] = 0x55;
        img[511] = 0xAA;
        img.extend_from_slice(&vol);
        let d = identify(&mut Cursor::new(img)).unwrap();
        assert_eq!(d.table.type_name(), "MBR");
        let v = &d.volumes[0];
        assert_eq!(v.role, Role::Partition);
        assert_eq!(
            v.place,
            Place::Bytes {
                offset: MIB,
                len: 8 * MIB
            }
        );
        assert_eq!(v.fs.map(|f| f.kind), Some(FsKind::Fat));
        assert_eq!(
            v.fs.and_then(|f| f.kind.family()),
            Some(crate::kind::Family::Pc)
        );
    }

    #[test]
    fn noise_is_an_error_not_a_guess() {
        let noise: Vec<u8> = (0..4 * MIB)
            .map(|i| (i * 2_654_435_761 >> 13) as u8)
            .collect();
        assert!(identify(&mut Cursor::new(noise)).is_err());
    }
}
