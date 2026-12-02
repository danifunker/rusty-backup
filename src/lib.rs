// `is_multiple_of` & co. come from the rust173 polyfill on 1.73; a 1.73 build is the real check.
#![allow(clippy::incompatible_msrv)]

pub mod backup;
pub mod cli;
// Always-compiled std-API shims that differ between the modern toolchain and the
// Rust 1.73 vintage (macOS 10.7) build. Keeps lint-discouraged fallbacks out of
// the desktop tree — see src/compat.rs.
pub mod compat;
pub mod device;
pub mod error;
pub mod fs;
pub mod model;
#[cfg(feature = "optical")]
pub mod optical;
pub mod os;
pub mod partition;
pub mod rbformats;
// Network daemon + client (`rb-cli serve`, `rb://` refs). std::net + serde
// only — gated so the slim build can drop it, but cheap enough to keep on.
#[cfg(feature = "remote")]
pub mod remote;
pub mod restore;
// Std-API polyfills for the Rust 1.73 vintage build, now in the `disk-core` crate.
#[cfg(feature = "rust173-polyfill")]
pub use disk_core::rust173 as rust173_compat;
pub mod controller;
// Config and recent files for every shell; the network check inside is gated on `gui` / `tui-update`.
#[cfg(any(feature = "gui", feature = "tui-update", feature = "tui"))]
pub mod update;
