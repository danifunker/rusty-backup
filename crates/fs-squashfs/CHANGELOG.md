# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.3.0

### Changed
- `SquashfsEditor` no longer holds the image's file contents in RAM. Unchanged
  files are `FileContent::Source` references read from the image block by block as
  the rebuild reaches them, added files over 1 MiB are spooled to a temp file, and
  the rebuild goes to a temp file rather than a buffer. Editing a 200 MB image
  peaks at about 8 MB instead of about 430 MB. After each commit the tree reloads
  from the image just written.
- `SquashfsEditor` and its trait impls now require `RW: Send + 'static`.

### Added
- `FileContent::Source`, the `SourceFile` trait and `SharedSource`, for content read
  lazily from another image (breaking for exhaustive matches on `FileContent`).
- `SquashfsFilesystem::read_file_at` (a positioned read of a regular file) and
  `read_build_tree_lazy`.
