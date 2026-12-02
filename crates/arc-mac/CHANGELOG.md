# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.4.0

### Changed (breaking)
- An archive's bytes are now an `ArchiveData`: in memory, or an open file read a
  range at a time. `extract::open` keeps a MacZip or MAR on disk and reads each fork
  only when it is extracted, so memory is bounded by the largest fork rather than
  the archive. `extract::open` / `open_bytes` return `(ArchiveData, StuffItArchive)`,
  `extract_all` / `extract_filtered` take `&ArchiveData`, and `maczip::parse` /
  `mar::parse` take `&ArchiveData` and return the directory alone.
- MacZip members are no longer inflated at parse time; each is a `ForkCodec::Zip`
  fork, inflated and CRC-checked when read. MAR forks are `ForkCodec::Mar`, CRC-checked
  when read.

### Added
- `data::ArchiveData` with `decompress(&ForkInfo)`, `bytes_at` and `as_slice`.

## 0.3.2

### Added
- `maczip::is_maczip_from`, a probe that reads only a zip's head, end record and
  central directory.
