# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.2.5

### Added
- `Host::special` reports an entry that is left out because it is special: a device, or a file its reader lists
  but can't read. Such an entry no longer takes its name from a real file in a case-collision check.

## 0.2.4

### Added
- `count_for(fs, entry, opts)`: `count` as `extract` walks with those options
  (subfolders only when `recursive`, symlinks only when created), so a progress
  bar built from it reaches its end.

### Fixed
- An existing sidecar (`._name`, `name.rsrc`) whose data file is gone now counts
  as an existing output under `Existing::Skip` / `Existing::Fail`, instead of
  being overwritten unreported.

## 0.2.3

### Fixed
- Case collisions are judged on the files an entry writes (`a.bin` for a
  MacBinary export, `._a` for AppleDouble), not on its name alone, so an entry
  `a` exported as `a.bin` no longer overwrites a real file `a.bin` beside it.

### Added
- `claim_outputs` and `free_name`, the collision bookkeeping the extractor uses,
  for a caller with its own walker (`rb-cli get`).

## 0.2.2

### Fixed
- On macOS, case-collision detection keys on HFS+ decomposition and case folding
  (via `fs-mac-unicode`), so NFC and NFD spellings of one name collide as they do
  on APFS and HFS+. Other hosts keep the lowercase key.

## 0.2.1

### Fixed
- An extraction no longer writes through a symlink: one the same extraction
  made (an image's `._x -> ~/.zshrc` beside a file `x` with Finder info), or a
  case-folded `X` link beside a folder `x`. Under `Existing::Overwrite` the
  link is replaced; otherwise the entry fails.
- Folder modes are applied after the folder's contents, so a read-only
  (Rock Ridge 0555) folder no longer refuses its children.
- File modes go on the file actually written (`name.bin`, `name.hqx`), never
  follow a symlink, and drop setuid / setgid.
- `count` and the walk refuse folders nested deeper than `MAX_DEPTH`, and sum
  sizes with saturation.
- A case-collision rename goes before the extension (`Read Me~1.txt`).

### Added
- `folds_case(dir)`: whether a host folder folds case, for `case_collision`.
- `Options::case_folds` (default `true`, the old behaviour): `false` compares
  names exactly, so on a case-sensitive host only names that sanitize to the
  same host name collide.

## 0.2.0

### Changed
- Built on `disk-core` 0.3 (its `Filesystem` types are in this crate's API), so
  a minor bump rather than 0.1.4.
- Depends on `fs-mac` 0.2 with its new `fork-export` feature (the
  AppleDouble / MacBinary / BinHex writers, no HFS), so a build no longer pulls
  in `fs-mac-unicode` (GPL-2.0-only before its 0.2.0).

## 0.1.3

### Fixed
- `existing_outputs` in AppleDouble mode names the `._name` sidecar of a file
  with a type or creator code and no resource fork, which `extract` writes and
  so replaces. It was left out, so an overwrite review missed it.

## 0.1.1

### Added
- `Host::on_error(entry, err) -> Option<ErrorChoice>`: a host can decide each
  entry that fails below the starting point, as a prompt to the user would.
  `ErrorChoice::Skip` skips it and asks again at the next failure, `SkipAll`
  skips it and every later failure of the run without asking, `Stop` ends the
  run with the error (what was written stays, and the error passes up through
  every folder without asking again). The answer overrides `Options::on_error`.
- The default implementation returns `None`, which follows `Options::on_error`
  exactly as 0.1.0 did, so existing hosts compile and behave unchanged.

### Notes
- The change is additive only. `OnError` gains no variant and `Options` and
  `Summary` gain no field: either would break code that matches `OnError`
  exhaustively or builds those structs with a literal, which 0.1.x promises
  not to do. Skipped entries reach the host through `Host::failed` (as in
  0.1.0, now also for `Skip` / `SkipAll` answers), so the host keeps the list
  for its summary; a `Stop` returns an error, which a list in `Summary` could
  not survive.
- `Options::finder_info_sidecar` keeps its default (`true`). rusty-backup now
  uses that default for every caller.

## 0.1.0

- First release: `extract`, `extract_contents`, `count`, `existing_outputs`,
  `Options`, `Host`, `Summary`.
