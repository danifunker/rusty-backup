//! Disk images of the PC-98 emulators: a short header, then the plain sectors.
//!
//! | Name | Header | Used by |
//! |---|---|---|
//! | Anex86 `.hdi`, `.fdi` | eight little-endian words, usually padded to 4096 bytes; no magic | Anex86, Neko Project, DOSBox-X |
//! | T98-Next `.nhd` | `T98HDDIMAGE.R0`, then sizes from byte 272 | T98-Next, Neko Project |
//! | Virtual98 `.hdd` | `VHD1.`, 220 bytes | Virtual98, Neko Project |
//!
//! An Anex86 header is accepted only when its geometry, its size field and the file's length all
//! agree. [`payload`] says where the sectors are; reading and writing them needs nothing more.

/// The sectors inside an image file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Payload {
    pub name: &'static str,
    pub offset: u64,
    pub len: u64,
}

const T98_MAGIC: &[u8] = b"T98HDDIMAGE.R0\0";
const V98_MAGIC: &[u8] = b"VHD1.";
const V98_HEADER: u64 = 220;
/// Bytes of the file [`payload`] needs to see.
pub const HEADER_LEN: usize = 512;

/// Recognise an image from its first [`HEADER_LEN`] bytes and its length.
pub fn payload(head: &[u8], file_len: u64) -> Option<Payload> {
    if head.len() < HEADER_LEN {
        return None;
    }
    let le16 = |o: usize| u64::from(u16::from_le_bytes([head[o], head[o + 1]]));
    let le32 = |o: usize| le16(o) | le16(o + 2) << 16;
    let (name, offset, geometry) = if head.starts_with(T98_MAGIC) {
        let geometry = [le16(284), le16(282), le16(280), le32(276)];
        ("T98-Next hard disk", le32(272), geometry)
    } else if head.starts_with(V98_MAGIC) {
        let geometry = [le16(142), head[144].into(), head[145].into(), le16(146)];
        ("Virtual98 hard disk", V98_HEADER, geometry)
    } else if le32(0) == 0 {
        let geometry = [le32(16), le32(20), le32(24), le32(28)];
        let (offset, size) = (le32(8), le32(12));
        if offset < 32 || size != product(geometry)? || file_len != offset + size {
            return None;
        }
        let floppy = size <= 3 << 20;
        let name = if floppy {
            "Anex86 floppy"
        } else {
            "Anex86 hard disk"
        };
        (name, offset, geometry)
    } else {
        return None;
    };
    let len = product(geometry)?;
    let sane = matches!(geometry[0], 128 | 256 | 512 | 1024 | 2048) && len > 0;
    // A cut-off file keeps what it has.
    let len = len.min(file_len.checked_sub(offset)?);
    (sane && offset > 0 && len > 0).then_some(Payload { name, offset, len })
}

fn product(terms: [u64; 4]) -> Option<u64> {
    terms.into_iter().try_fold(1u64, u64::checked_mul)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head(fields: &[(usize, &[u8])]) -> Vec<u8> {
        let mut h = vec![0u8; HEADER_LEN];
        for (at, bytes) in fields {
            h[*at..at + bytes.len()].copy_from_slice(bytes);
        }
        h
    }

    fn words(w: &[u32]) -> Vec<u8> {
        w.iter().flat_map(|w| w.to_le_bytes()).collect()
    }

    #[test]
    fn each_header_gives_its_sectors() {
        // 153 cylinders of 4 x 33 sectors of 256 bytes, and a 2HD floppy.
        let size = 153 * 4 * 33 * 256;
        let hdi = head(&[(0, &words(&[0, 0, 4096, size, 256, 33, 4, 153]))]);
        let p = payload(&hdi, 4096 + u64::from(size)).unwrap();
        assert_eq!((p.name, p.offset), ("Anex86 hard disk", 4096));
        assert_eq!(p.len, size.into());
        let fdi = head(&[(0, &words(&[0, 0x90, 4096, 1_261_568, 1024, 8, 2, 77]))]);
        let p = payload(&fdi, 4096 + 1_261_568).unwrap();
        assert_eq!((p.name, p.len), ("Anex86 floppy", 1_261_568));

        let nhd = [
            (0, T98_MAGIC),
            (272, &words(&[512, 100, 17 << 16 | 8, 512])[..]),
        ];
        let len = 100 * 8 * 17 * 512;
        let p = payload(&head(&nhd), 512 + len).unwrap();
        assert_eq!((p.name, p.offset, p.len), ("T98-Next hard disk", 512, len));

        let v98: [(usize, &[u8]); 2] = [(0, b"VHD1.00\0"), (142, &[0, 1, 33, 4, 153, 0])];
        let p = payload(&head(&v98), 220 + u64::from(size)).unwrap();
        assert_eq!((p.offset, p.len), (220, u64::from(size)));
        // A cut-off file gives the sectors it has.
        assert_eq!(payload(&head(&v98), 1244).unwrap().len, 1024);
    }

    #[test]
    fn an_anex86_header_must_add_up() {
        assert!(payload(&vec![0; HEADER_LEN], 1 << 20).is_none());
        let size = 153 * 4 * 33 * 256;
        let good = head(&[(0, &words(&[0, 0, 4096, size, 256, 33, 4, 153]))]);
        assert!(payload(&good, u64::from(size)).is_none());
        let bad = head(&[(0, &words(&[0, 0, 4096, size, 256, 33, 4, 152]))]);
        assert!(payload(&bad, 4096 + u64::from(size)).is_none());
    }
}
