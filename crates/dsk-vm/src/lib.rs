//! Virtual-machine disk images: [`vhd`] (Microsoft VHD), [`vmdk`] / [`vmdk_sparse`] (VMware)
//! and [`qcow2`] (QEMU), and [`mapped`], read-only VDI, VHDX, Parallels and QED.
//! [`ewf`] reads EnCase forensic images and [`pc98`] finds the disk inside a PC-98 emulator's image.
//! [`sparse`] is the allocate-on-demand bookkeeping the sparse writers share.

// `is_multiple_of` & co. come from disk-core's rust173 polyfill on 1.73; the real floor check is a 1.73 build.
#![allow(clippy::incompatible_msrv)]

pub mod aff;
pub mod ewf;
pub mod mapped;
pub mod pc98;
pub mod qcow2;
pub mod sparse;
pub mod vhd;
pub mod vmdk;
pub mod vmdk_sparse;

#[cfg(test)]
mod qemu_img_test;

use std::io::Write;

use anyhow::{Context, Result};

/// Streaming I/O buffer size.
pub(crate) const CHUNK_SIZE: usize = 256 * 1024;

/// Whether every byte of `data` is zero.
pub(crate) use disk_core::zeros::is_all_zeros;

/// Write `count` zero bytes to `writer`.
pub(crate) fn write_zeros(writer: &mut impl Write, count: u64) -> Result<()> {
    disk_core::zeros::write_zeros(writer, count).context("failed to write zeros")
}
