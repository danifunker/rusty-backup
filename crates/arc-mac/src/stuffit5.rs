// SPDX-License-Identifier: LGPL-2.1-or-later
// Derived from XADMaster, Copyright (c) 2017-present MacPaw Way Ltd.; see THIRD_PARTY_NOTICES.md.
//! StuffIt 5 (`.sit` v5, magic "StuffIt (c)1997…") container reader.
//!
//! A different container from classic `SIT!`, but it reuses the same fork
//! compression methods (0 none, 13 LZ+Huffman, 15 Arsenic), so once parsed the
//! forks flow through [`super::stuffit::decompress_fork`]. Ported from XADMaster
//! `XADStuffIt5Parser.m`.
//!
//! Common in the wild (e.g. Apple's own Mac OS 7.1 800K disk set). Encrypted
//! archives are detected and rejected.

use anyhow::{bail, Result};

use crate::data::ArchiveBytes;
use std::collections::HashMap;

use super::stuffit::{ForkCodec, ForkInfo, StuffItArchive, StuffItEntry};

const SIT5_MAGIC: &[u8] = b"StuffIt (c)1997";
const SIT5_ID: u32 = 0xA5A5_A5A5;

const FLAG_DIRECTORY: u8 = 0x40;
const FLAG_CRYPTED: u8 = 0x20;

/// True if `data` begins with the StuffIt 5 signature.
pub fn is_stuffit5(data: &[u8]) -> bool {
    data.len() >= SIT5_MAGIC.len() && &data[..SIT5_MAGIC.len()] == SIT5_MAGIC
}

/// [`crate::stuffit::damage_hint`], falling back to naming the header's own line-ending damage.
fn line_ending_hint<B: ArchiveBytes + ?Sized>(data: &B) -> &'static str {
    match crate::stuffit::damage_hint(data) {
        "" => {
            " - the file went through a text-mode (line-ending) conversion that rewrote the \
             compressed data; it cannot be repaired, fetch a copy transferred in binary mode"
        }
        h => h,
    }
}

/// How much a [`Cursor`] reads ahead, so a walk of small headers is few reads.
const READ_AHEAD: u64 = 64 * 1024;

/// A minimal big-endian cursor over the archive, reading ahead in blocks.
struct Cursor<'a, B: ArchiveBytes + ?Sized> {
    data: &'a B,
    pos: u64,
    buf: Vec<u8>,
    buf_at: u64,
}

impl<'a, B: ArchiveBytes + ?Sized> Cursor<'a, B> {
    fn new(data: &'a B, pos: u64) -> Self {
        Cursor {
            data,
            pos,
            buf: Vec::new(),
            buf_at: 0,
        }
    }
    fn take(&mut self, n: usize) -> Result<&[u8]> {
        // Sizes come from the archive, so the end is checked before anything is read.
        let end = self.pos.checked_add(n as u64);
        if !matches!(end, Some(end) if end <= self.data.total()) {
            bail!("StuffIt 5: unexpected end of archive at {}", self.pos);
        }
        let held =
            self.pos >= self.buf_at && self.pos + n as u64 <= self.buf_at + self.buf.len() as u64;
        if !held {
            let want = (n as u64).max(READ_AHEAD).min(self.data.total() - self.pos);
            self.buf = self.data.bytes_at(self.pos, want as usize)?.into_owned();
            self.buf_at = self.pos;
        }
        let from = (self.pos - self.buf_at) as usize;
        self.pos += n as u64;
        Ok(&self.buf[from..from + n])
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }
    fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn bytes(&mut self, n: usize) -> Result<Vec<u8>> {
        Ok(self.take(n)?.to_vec())
    }
    fn four(&mut self) -> Result<[u8; 4]> {
        let b = self.take(4)?;
        Ok([b[0], b[1], b[2], b[3]])
    }
    fn skip(&mut self, n: usize) -> Result<()> {
        let end = self.pos.checked_add(n as u64);
        if !matches!(end, Some(end) if end <= self.data.total()) {
            bail!("StuffIt 5: unexpected end of archive at {}", self.pos);
        }
        self.pos += n as u64;
        Ok(())
    }
    fn seek(&mut self, abs: u64) {
        self.pos = abs;
    }
}

/// Parse a StuffIt 5 archive into the shared [`StuffItArchive`] representation.
pub fn parse<B: ArchiveBytes + ?Sized>(data: &B) -> Result<StuffItArchive> {
    let magic = data.bytes_at(0, SIT5_MAGIC.len().min(data.total() as usize))?;
    if !is_stuffit5(&magic) {
        bail!("not a StuffIt 5 archive");
    }
    if data.total() < 100 {
        bail!("StuffIt 5: truncated header");
    }
    let head = data.bytes_at(0, 100)?;
    // The signature text ends in CR LF at 78; a text-mode transfer collapses it (#102).
    if &head[78..80] != b"\r\n" {
        bail!(
            "StuffIt 5: damaged archive header - the CR LF at offset 78 reads {:02x} {:02x}{}",
            head[78],
            head[79],
            line_ending_hint(data)
        );
    }
    let version = head[82];
    if version != 5 {
        bail!("StuffIt 5: unexpected archive version {version}");
    }
    // numfiles @ 92 (u16 BE), firstoffs @ 94 (u32 BE). firstoffs is the
    // authoritative offset of the first top-level entry, so we don't need to
    // walk the optional comment/hash header sections.
    let numfiles = u16::from_be_bytes([head[92], head[93]]) as usize;
    let firstoffs = u32::from_be_bytes([head[94], head[95], head[96], head[97]]) as u64;

    let mut cur = Cursor::new(data, firstoffs);
    let mut entries = Vec::new();
    let mut dirs: HashMap<u32, Vec<String>> = HashMap::new();

    let mut total = numfiles;
    let mut done = 0usize;
    // Safety bound: never iterate more times than there are possible entries.
    let max_iters = (data.total() / 48) as usize + numfiles + 16;
    let mut iters = 0usize;
    // The furthest byte the entries need, to report an archive cut short.
    let mut needed = 0u64;

    while done < total {
        iters += 1;
        if iters > max_iters {
            bail!("StuffIt 5: entry walk did not terminate");
        }
        if cur.pos.saturating_add(48) > data.total() {
            needed = needed.max(cur.pos + 48);
            break;
        }
        let offs = cur.pos as u32;

        let headid = cur.u32()?;
        if headid != SIT5_ID {
            bail!(
                "StuffIt 5: bad entry id {headid:#x} at {offs}{}",
                crate::stuffit::damage_hint(data)
            );
        }
        let entry_version = cur.u8()?;
        cur.skip(1)?;
        let headersize = cur.u16()? as usize;
        let headerend = (offs as u64)
            .checked_add(headersize as u64)
            .ok_or_else(|| anyhow::anyhow!("StuffIt 5: header size overflows"))?;
        cur.skip(1)?;
        let flags = cur.u8()?;
        let creation_date = cur.u32()?;
        let modification_date = cur.u32()?;
        let _prevoffs = cur.u32()?;
        let _nextoffs = cur.u32()?;
        let diroffs = cur.u32()?;
        let namelength = cur.u16()? as usize;
        let _headercrc = cur.u16()?;
        let datalength = cur.u32()?;
        let datacomplen = cur.u32()?;
        let datacrc = cur.u16()?;
        cur.skip(2)?;

        let is_dir = flags & FLAG_DIRECTORY != 0;
        let crypted = flags & FLAG_CRYPTED != 0;

        let mut dir_numfiles = 0usize;
        let mut datamethod = 0u8;
        if is_dir {
            dir_numfiles = cur.u16()? as usize;
            if datalength == 0xffff_ffff {
                // Phantom marker entry that follows each directory; skip it.
                // (Header is exactly 48 bytes; cursor is already positioned.)
                total += 1;
                done += 1;
                continue;
            }
        } else {
            datamethod = cur.u8()?;
            let passlen = cur.u8()? as usize;
            if crypted && datalength != 0 {
                bail!("StuffIt 5: encrypted archives are not supported");
            } else if passlen != 0 {
                bail!("StuffIt 5: unexpected password data");
            }
        }

        let namedata = cur.bytes(namelength)?;

        if cur.pos < headerend {
            let commentsize = cur.u16()? as usize;
            cur.skip(2)?;
            cur.skip(commentsize)?;
        }

        // Second block (present for both files and directories).
        let something = cur.u16()?;
        cur.skip(2)?;
        let filetype = cur.four()?;
        let filecreator = cur.four()?;
        let finder_flags = cur.u16()?;
        if entry_version == 1 {
            cur.skip(22)?;
        } else {
            cur.skip(18)?;
        }

        let has_resource = something & 0x01 != 0;
        let mut resourcecomplen = 0u32;
        let mut resourcelength = 0u32;
        let mut resourcecrc = 0u16;
        let mut resourcemethod = 0u8;
        if has_resource {
            resourcelength = cur.u32()?;
            resourcecomplen = cur.u32()?;
            resourcecrc = cur.u16()?;
            cur.skip(2)?;
            resourcemethod = cur.u8()?;
            let passlen = cur.u8()? as usize;
            if crypted && resourcelength != 0 {
                bail!("StuffIt 5: encrypted archives are not supported");
            } else if passlen != 0 {
                bail!("StuffIt 5: unexpected password data");
            }
        }

        let datastart = cur.pos;

        let name = fs_mac::mac_roman::decode_mac_filename(&namedata);
        let parent = dirs.get(&diroffs).cloned().unwrap_or_default();
        let mut path = parent.clone();
        path.push(name.clone());

        if is_dir {
            dirs.insert(offs, path.clone());
            entries.push(StuffItEntry {
                path,
                name,
                is_dir: true,
                type_code: [0; 4],
                creator_code: [0; 4],
                finder_flags,
                create_date: creation_date,
                mod_date: modification_date,
                data: None,
                rsrc: None,
            });
            cur.seek(datastart);
            total += dir_numfiles;
        } else {
            let rsrc = if has_resource && (resourcelength > 0 || resourcecomplen > 0) {
                Some(ForkInfo {
                    method: resourcemethod,
                    codec: ForkCodec::StuffIt,
                    encrypted: false,
                    uncompressed_len: resourcelength,
                    compressed_len: resourcecomplen,
                    crc: resourcecrc,
                    crc32: 0,
                    offset: datastart,
                })
            } else {
                None
            };
            let data_fork = Some(ForkInfo {
                method: datamethod,
                codec: ForkCodec::StuffIt,
                encrypted: false,
                uncompressed_len: datalength,
                compressed_len: datacomplen,
                crc: datacrc,
                crc32: 0,
                offset: datastart + resourcecomplen as u64,
            });
            entries.push(StuffItEntry {
                path,
                name,
                is_dir: false,
                type_code: filetype,
                creator_code: filecreator,
                finder_flags,
                create_date: creation_date,
                mod_date: modification_date,
                data: data_fork,
                rsrc,
            });
            let next = datastart
                .checked_add(resourcecomplen as u64)
                .and_then(|p| p.checked_add(datacomplen as u64))
                .ok_or_else(|| anyhow::anyhow!("StuffIt 5: fork sizes overflow"))?;
            needed = needed.max(next);
            cur.seek(next);
        }
        done += 1;
    }

    let truncated = (needed > data.total()).then_some(crate::stuffit::SitTruncation {
        declared: needed,
        available: data.total(),
    });
    Ok(StuffItArchive {
        entries,
        truncated,
        damage: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The 100-byte archive header plus 14 reserved bytes; the first entry goes at 114.
    fn sit5_header() -> Vec<u8> {
        let mut h =
            b"StuffIt (c)1997-1998 Aladdin Systems, Inc., http://www.aladdinsys.com/StuffIt/\r\n"
                .to_vec();
        assert_eq!(h.len(), 80);
        h.extend_from_slice(&[0x1a, 0x00, 5, 0x10]);
        h.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0x72, 0, 1, 0, 0, 0, 0x72, 0, 0]);
        h.extend_from_slice(b"\xa5\xa5Reserved\xa5\xa5\x00\xa5");
        assert_eq!(h.len(), 114);
        h
    }

    /// Filler that has every byte value except the ones in `missing`.
    fn filler_without(missing: &[u8], len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| (i % 256) as u8)
            .filter(|b| !missing.contains(b))
            .collect()
    }

    #[test]
    fn line_ending_conversion_is_named() {
        // Issue #102: CR LF -> LF at offset 78 shifts the flags byte (0x10) into the version slot.
        let mut data = sit5_header();
        data.remove(78);
        data.extend(filler_without(&[0x0d], 8000));
        let err = parse(&data).unwrap_err().to_string();
        assert!(!err.contains("version 16"), "{err}");
        assert!(err.contains("offset 78 reads 0a 1a"), "{err}");
        assert!(err.contains("line-ending"), "{err}");
    }

    #[test]
    fn utf8_conversion_is_named() {
        // Issue #103: a UTF-8 round trip drops C0, C1 and F5-FF, so the A5A5A5A5 entry id is lost.
        let mut data = sit5_header();
        data.extend_from_slice(&[0x00, 0x01, 0x00, 0x00, 0x38, 0x00, 0x40, 0x14, 0x50, 0x00]);
        let mut missing = vec![0xc0, 0xc1];
        missing.extend(0xf5..=0xff);
        data.extend(filler_without(&missing, 8000));
        let err = parse(&data).unwrap_err().to_string();
        assert!(err.contains("bad entry id"), "{err}");
        assert!(err.contains("UTF-8"), "{err}");
    }

    #[test]
    fn rejects_non_sit5() {
        assert!(!is_stuffit5(b"SIT!......rLau"));
        assert!(parse(&b"nope"[..]).is_err());
    }

    /// End-to-end against a real StuffIt 5 archive if present (decoded from its
    /// `.sit.hqx` on the fly). Validates the container parser + Arsenic codec +
    /// per-fork CRCs (decompress_fork verifies CRCs internally).
    #[test]
    fn extract_real_sit5_if_present() {
        let path = std::path::Path::new("/Users/dani/Downloads/Apple_Mac_OS_7.1_800k.sit__0.hqx");
        if !path.is_file() {
            return;
        }
        let raw = std::fs::read(path).unwrap();
        let bh = fs_mac::binhex::parse_binhex(&raw).expect("binhex decode");
        let archive = parse(&bh.data_fork).expect("sit5 parse");
        let files: Vec<_> = archive.entries.iter().filter(|e| !e.is_dir).collect();
        assert!(!files.is_empty());

        let mut decompressed = 0;
        for e in &files {
            if let Some(f) = e.data.as_ref() {
                if f.uncompressed_len == 0 {
                    continue;
                }
                let out = crate::stuffit::decompress_fork(&bh.data_fork, f)
                    .unwrap_or_else(|err| panic!("{}: {err}", e.name));
                assert_eq!(out.len(), f.uncompressed_len as usize);
                decompressed += 1;
            }
        }
        eprintln!("SIT5: decompressed + CRC-verified {decompressed} data forks");
        assert!(decompressed > 0);
    }
}
