# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.3.5

### Fixed
- `mac_roman::encode` composes a base letter and its combining mark into the
  precomposed letter MacRoman holds (53 pairs, from Unicode's canonical
  decompositions of the table), so a decomposed name (HFS+, APFS, a macOS host)
  encodes instead of failing. `mac_roman::compose` exposes the step.
