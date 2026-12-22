//! LZO1X decompression, written from the stream description in the Linux kernel's
//! `Documentation/staging/lzo.rst`. Decode only; UBIFS, JFFS2 and SquashFS images use it.
//!
//! A stream is a run of instructions. Each copies a match from the output so far and then 0-3
//! literals; `state` remembers how many (4 after a long literal run) because it changes what the
//! instructions below 16 mean. A match at distance 16384 ends the stream.

use std::io;

struct Input<'a> {
    data: &'a [u8],
    at: usize,
}

fn bad(what: &str) -> io::Error {
    disk_core::io_other(format!("LZO data: {what}"))
}

impl Input<'_> {
    fn byte(&mut self) -> io::Result<usize> {
        let b = self.data.get(self.at).ok_or_else(|| bad("truncated"))?;
        self.at += 1;
        Ok(usize::from(*b))
    }

    fn word(&mut self) -> io::Result<usize> {
        Ok(self.byte()? | self.byte()? << 8)
    }

    /// A length field: `short` unless it is 0, then `base` plus 255 per zero byte plus the next byte.
    fn length(&mut self, short: usize, base: usize) -> io::Result<usize> {
        if short != 0 {
            return Ok(short);
        }
        let mut n = base;
        loop {
            match self.byte()? {
                0 => n += 255,
                b => return Ok(n + b),
            }
        }
    }

    fn literals(&mut self, n: usize, out: &mut Vec<u8>, max: usize) -> io::Result<()> {
        let run = self
            .data
            .get(self.at..self.at + n)
            .ok_or_else(|| bad("truncated literals"))?;
        if out.len() + n > max {
            return Err(bad("output is longer than declared"));
        }
        out.extend_from_slice(run);
        self.at += n;
        Ok(())
    }
}

/// Decompress one LZO1X stream into at most `max` bytes.
pub(crate) fn decompress(data: &[u8], max: usize) -> io::Result<Vec<u8>> {
    let mut input = Input { data, at: 0 };
    let mut out = Vec::with_capacity(max.min(1 << 20));
    let mut state = 0usize;
    // Only the first byte may be a literal count of its own (18 and up).
    if let Some(&first) = data.first() {
        if first >= 18 {
            let n = usize::from(first) - 17;
            input.at = 1;
            input.literals(n, &mut out, max)?;
            state = n.min(4);
        }
    }
    loop {
        let op = input.byte()?;
        let (len, dist, next) = match op {
            0..=15 if state == 0 => {
                let n = 3 + input.length(op, 15)?;
                input.literals(n, &mut out, max)?;
                state = 4;
                continue;
            }
            0..=15 => {
                let near = (input.byte()? << 2) + (op >> 2);
                match state {
                    4 => (3, near + 2049, op & 3),
                    _ => (2, near + 1, op & 3),
                }
            }
            16..=31 => {
                let len = 2 + input.length(op & 7, 7)?;
                let w = input.word()?;
                let dist = 16384 + ((op & 8) << 11) + (w >> 2);
                if dist == 16384 {
                    return Ok(out);
                }
                (len, dist, w & 3)
            }
            32..=63 => {
                let len = 2 + input.length(op & 31, 31)?;
                let w = input.word()?;
                (len, (w >> 2) + 1, w & 3)
            }
            64..=127 => {
                let dist = (input.byte()? << 3) + ((op >> 2) & 7) + 1;
                (3 + ((op >> 5) & 1), dist, op & 3)
            }
            _ => {
                let dist = (input.byte()? << 3) + ((op >> 2) & 7) + 1;
                (5 + ((op >> 5) & 3), dist, op & 3)
            }
        };
        if dist > out.len() {
            return Err(bad("a match reaches back past the start"));
        }
        if out.len() + len > max {
            return Err(bad("output is longer than declared"));
        }
        // Byte by byte: a match may overlap what it is writing.
        for _ in 0..len {
            out.push(out[out.len() - dist]);
        }
        input.literals(next, &mut out, max)?;
        state = next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const END: [u8; 3] = [0x11, 0, 0];

    fn run(body: &[u8], max: usize) -> io::Result<Vec<u8>> {
        decompress(&[body, &END[..]].concat(), max)
    }

    #[test]
    fn literals_and_overlapping_matches() {
        // 4 literals, then a 3-byte match at distance 1 (op 64 | 0 << 2) with 1 trailing literal.
        assert_eq!(run(b"\x15abcd\x41\x00Z", 64).unwrap(), b"abcddddZ");
        // The long form: op 32 with a zero length field means 31 + the next byte.
        let out = run(b"\x15abcd\x20\x05\x0c\x00", 64).unwrap();
        assert_eq!(out, b"abcd".repeat(11)[..4 + 38].to_vec());
    }

    #[test]
    fn corrupt_streams_are_errors() {
        assert!(run(b"\x15abcd\x41\x00Z", 6).is_err());
        assert!(run(b"\x12a\x40\x01", 64).is_err());
        assert!(decompress(b"\x15ab", 64).is_err());
        assert!(decompress(b"", 64).is_err());
    }
}
