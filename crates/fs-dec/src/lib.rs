//! Digital Equipment Corporation filesystems: OpenVMS Files-11 ODS-2 / ODS-5 in [`ods`], Tru64 /
//! Digital UNIX AdvFS in [`advfs`].

// `is_multiple_of` & co. come from disk-core's rust173 polyfill on 1.73; the real floor check is a 1.73 build.
#![allow(clippy::incompatible_msrv)]

pub mod advfs;
pub mod ods;
