// SPDX-License-Identifier: MIT
//! The Mac Roman character set, shared by every crate that reads classic Mac names (HFS,
//! DiskCopy, StuffIt and the rest). `fs_mac::mac_roman` builds its name helpers on it.

/// Mac Roman to Unicode lookup table for bytes 0x80-0xFF.
pub static MAC_ROMAN_TABLE: [char; 128] = [
    '\u{00C4}', '\u{00C5}', '\u{00C7}', '\u{00C9}', '\u{00D1}', '\u{00D6}', '\u{00DC}', '\u{00E1}',
    '\u{00E0}', '\u{00E2}', '\u{00E4}', '\u{00E3}', '\u{00E5}', '\u{00E7}', '\u{00E9}', '\u{00E8}',
    '\u{00EA}', '\u{00EB}', '\u{00ED}', '\u{00EC}', '\u{00EE}', '\u{00EF}', '\u{00F1}', '\u{00F3}',
    '\u{00F2}', '\u{00F4}', '\u{00F6}', '\u{00F5}', '\u{00FA}', '\u{00F9}', '\u{00FB}', '\u{00FC}',
    '\u{2020}', '\u{00B0}', '\u{00A2}', '\u{00A3}', '\u{00A7}', '\u{2022}', '\u{00B6}', '\u{00DF}',
    '\u{00AE}', '\u{00A9}', '\u{2122}', '\u{00B4}', '\u{00A8}', '\u{2260}', '\u{00C6}', '\u{00D8}',
    '\u{221E}', '\u{00B1}', '\u{2264}', '\u{2265}', '\u{00A5}', '\u{00B5}', '\u{2202}', '\u{2211}',
    '\u{220F}', '\u{03C0}', '\u{222B}', '\u{00AA}', '\u{00BA}', '\u{03A9}', '\u{00E6}', '\u{00F8}',
    '\u{00BF}', '\u{00A1}', '\u{00AC}', '\u{221A}', '\u{0192}', '\u{2248}', '\u{2206}', '\u{00AB}',
    '\u{00BB}', '\u{2026}', '\u{00A0}', '\u{00C0}', '\u{00C3}', '\u{00D5}', '\u{0152}', '\u{0153}',
    '\u{2013}', '\u{2014}', '\u{201C}', '\u{201D}', '\u{2018}', '\u{2019}', '\u{00F7}', '\u{25CA}',
    '\u{00FF}', '\u{0178}', '\u{2044}', '\u{20AC}', '\u{2039}', '\u{203A}', '\u{FB01}', '\u{FB02}',
    '\u{2021}', '\u{00B7}', '\u{201A}', '\u{201E}', '\u{2030}', '\u{00C2}', '\u{00CA}', '\u{00C1}',
    '\u{00CB}', '\u{00C8}', '\u{00CD}', '\u{00CE}', '\u{00CF}', '\u{00CC}', '\u{00D3}', '\u{00D4}',
    '\u{F8FF}', '\u{00D2}', '\u{00DA}', '\u{00DB}', '\u{00D9}', '\u{0131}', '\u{02C6}', '\u{02DC}',
    '\u{00AF}', '\u{02D8}', '\u{02D9}', '\u{02DA}', '\u{00B8}', '\u{02DD}', '\u{02DB}', '\u{02C7}',
];

/// MacRoman's precomposed letters as `(base, combining mark, letter)`, from Unicode's canonical
/// decompositions of the table: HFS+, APFS and a macOS host hand names over decomposed.
const COMPOSE: [(char, char, char); 53] = [
    ('A', '\u{0308}', 'Ä'),
    ('A', '\u{030A}', 'Å'),
    ('C', '\u{0327}', 'Ç'),
    ('E', '\u{0301}', 'É'),
    ('N', '\u{0303}', 'Ñ'),
    ('O', '\u{0308}', 'Ö'),
    ('U', '\u{0308}', 'Ü'),
    ('a', '\u{0301}', 'á'),
    ('a', '\u{0300}', 'à'),
    ('a', '\u{0302}', 'â'),
    ('a', '\u{0308}', 'ä'),
    ('a', '\u{0303}', 'ã'),
    ('a', '\u{030A}', 'å'),
    ('c', '\u{0327}', 'ç'),
    ('e', '\u{0301}', 'é'),
    ('e', '\u{0300}', 'è'),
    ('e', '\u{0302}', 'ê'),
    ('e', '\u{0308}', 'ë'),
    ('i', '\u{0301}', 'í'),
    ('i', '\u{0300}', 'ì'),
    ('i', '\u{0302}', 'î'),
    ('i', '\u{0308}', 'ï'),
    ('n', '\u{0303}', 'ñ'),
    ('o', '\u{0301}', 'ó'),
    ('o', '\u{0300}', 'ò'),
    ('o', '\u{0302}', 'ô'),
    ('o', '\u{0308}', 'ö'),
    ('o', '\u{0303}', 'õ'),
    ('u', '\u{0301}', 'ú'),
    ('u', '\u{0300}', 'ù'),
    ('u', '\u{0302}', 'û'),
    ('u', '\u{0308}', 'ü'),
    ('=', '\u{0338}', '≠'),
    ('A', '\u{0300}', 'À'),
    ('A', '\u{0303}', 'Ã'),
    ('O', '\u{0303}', 'Õ'),
    ('y', '\u{0308}', 'ÿ'),
    ('Y', '\u{0308}', 'Ÿ'),
    ('A', '\u{0302}', 'Â'),
    ('E', '\u{0302}', 'Ê'),
    ('A', '\u{0301}', 'Á'),
    ('E', '\u{0308}', 'Ë'),
    ('E', '\u{0300}', 'È'),
    ('I', '\u{0301}', 'Í'),
    ('I', '\u{0302}', 'Î'),
    ('I', '\u{0308}', 'Ï'),
    ('I', '\u{0300}', 'Ì'),
    ('O', '\u{0301}', 'Ó'),
    ('O', '\u{0302}', 'Ô'),
    ('O', '\u{0300}', 'Ò'),
    ('U', '\u{0301}', 'Ú'),
    ('U', '\u{0302}', 'Û'),
    ('U', '\u{0300}', 'Ù'),
];

/// `s` with each base letter and combining mark MacRoman holds as one letter put back together,
/// so a decomposed `o` + U+0308 encodes as MacRoman `ö` instead of failing.
pub fn compose(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        let next = chars.peek().copied();
        match next.and_then(|m| COMPOSE.iter().find(|(b, mk, _)| *b == c && *mk == m)) {
            Some((_, _, letter)) => {
                out.push(*letter);
                chars.next();
            }
            None => out.push(c),
        }
    }
    out
}

/// Mac Roman bytes for `s`, or `None` if a character has no Mac Roman form.
pub fn encode(s: &str) -> Option<Vec<u8>> {
    compose(s)
        .chars()
        .map(|ch| {
            if (ch as u32) < 0x80 {
                Some(ch as u8)
            } else {
                MAC_ROMAN_TABLE
                    .iter()
                    .position(|&c| c == ch)
                    .map(|i| i as u8 + 0x80)
            }
        })
        .collect()
}

/// Decode Mac Roman bytes; every byte has a character.
pub fn decode(data: &[u8]) -> String {
    data.iter()
        .map(|&b| {
            if b < 0x80 {
                b as char
            } else {
                MAC_ROMAN_TABLE[(b - 0x80) as usize]
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn round_trips_the_high_half() {
        let all: Vec<u8> = (0x20..=0xFFu8).filter(|&b| b != 0x7F).collect();
        assert_eq!(super::encode(&super::decode(&all)).unwrap(), all);
        assert!(super::encode("\u{4E00}").is_none());
    }

    #[test]
    fn a_decomposed_name_encodes_as_its_precomposed_letters() {
        // As HFS+ stores `Blödelhaus`: o + U+0308.
        assert_eq!(
            super::encode("Blo\u{308}delhaus").unwrap(),
            b"Bl\x9Adelhaus"
        );
        assert_eq!(super::encode("E\u{301}cole").unwrap()[0], 0x83);
        // A mark MacRoman has no letter for still fails, as before.
        assert!(super::encode("q\u{308}").is_none());
    }
}
