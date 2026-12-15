//! Digital Equipment Corporation filesystems: OpenVMS Files-11 ODS-2 / ODS-5 in [`ods`].

// `is_multiple_of` & co. come from disk-core's rust173 polyfill on 1.73; the real floor check is a 1.73 build.
#![allow(clippy::incompatible_msrv)]

pub mod ods;
