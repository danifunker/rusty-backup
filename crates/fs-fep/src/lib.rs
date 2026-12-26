//! The Symbolics FEP file system, in the [`fep`] module: read, edit, create, check and resize.

// `is_multiple_of` & co. come from disk-core's rust173 polyfill on 1.73; the real floor check is a 1.73 build.
#![allow(clippy::incompatible_msrv)]

pub mod fep;
