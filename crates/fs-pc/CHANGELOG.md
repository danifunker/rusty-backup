# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.2.2

### Added
- `fat::recount_fat32_free` (rewrite a resized FAT32's FSInfo free count from
  the FAT) and `fat::fat_declared_bytes` (the size a FAT boot sector declares).
- `exfat_clone::grow_exfat_past_its_fat`: rebuild an exFAT whose FAT caps an
  in-place grow at the new size by cloning its files, writing only the used
  clusters, and putting the old volume back if the write fails.

These moved here from rusty-backup's app glue, which keeps calling them.
