# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.3.1

### Changed
- Browsing no longer reads the whole catalog and object maps into memory on the
  first listing. Each listing or read descends the object map and the catalog
  B-tree for just the records it needs, through a bounded node cache. Listing one
  folder of a 120,000-file volume peaks at about a third of the memory it did,
  and the cost no longer grows with the volume's file count.
- The PBKDF2 iteration cap is compiled only with the `crypto` feature.
