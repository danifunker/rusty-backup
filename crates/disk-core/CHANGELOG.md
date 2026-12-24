# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.3.7

### Added
- `EditableFilesystem::child_by_name`: look one name up without listing the folder. The default
  still lists it; a driver with a directory index can override it.
- `EditableFilesystem::edit_status` and `EditStatus`: whether a volume that opened takes edits, needs
  a repair first or takes neither, so a front end can say so before anything is staged.

## 0.3.6

### Fixed
- `Capabilities::infer` knows that SGI EFS v1, Minix, BFS and SquashFS hold a Unix mode, owner
  and symlinks; copies onto them dropped all three.

## 0.3.5

### Fixed
- `mac_roman::encode` composes a base letter and its combining mark into the
  precomposed letter MacRoman holds (53 pairs, from Unicode's canonical
  decompositions of the table), so a decomposed name (HFS+, APFS, a macOS host)
  encodes instead of failing. `mac_roman::compose` exposes the step.
