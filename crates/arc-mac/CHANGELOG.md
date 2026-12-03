# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.5.1

### Added
- `stuffit::SitWriter` and `mar::MarWriter`: write an archive as entries arrive, each fork
  streamed from a `writer::ForkSource` (bytes, a host file via `PathSource`, a window of an
  `ArchiveData`, or a closure via `FnSource`), so creating an archive holds no fork whole.
  `build_archive_tree` and `mar::build_archive` are now built on them and give byte-identical
  output.

## 0.5.0

### Changed (breaking)
- Every format is now read from disk. The StuffIt (classic and 5), Compact Pro and
  Installer Tome parsers read through the new `data::ArchiveBytes` trait (a byte
  slice, or an `ArchiveData` that may be a file): only headers and directories are
  read, and each fork's compressed bytes when it is extracted. A MacBinary's data
  fork is opened as a window of the same file, and BinHex is decoded into a temp
  file (`binhex_file`) rather than in memory. `ArchiveData::File` carries a start
  offset and an optional temp file.
- `extract::open` and `open_bytes` share one routing, `extract::open_data`.

### Added
- `extract::detect_data` / `detect_path`: archive detection that reads only what it
  needs. `binhex_file::decode`, a streaming BinHex decoder. `ArchiveData::sub`,
  `window`, `reader`. `macbinary::layout` and `is_macbinary_sized`,
  `compactpro::is_compactpro_in`, `tome::is_tome_in`, `maczip::is_maczip_in`,
  `stuffit::find_sea_archive_in`.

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
