//! What is on a disk image: its partition table, its volumes and logical volumes, and the
//! filesystem in each.
//!
//! [`identify`] answers the whole question in one call; the modules are its parts.
//!
//! | Module | What |
//! |---|---|
//! | [`table`] | [`table::PartitionTable`]: detect and parse the table (or a tableless disk), list its rows |
//! | [`fs`] | [`fs::detect_filesystem_type`]: which filesystem is at an offset, in a fixed probe order |
//! | [`icon`] | ICON / LEXICON hard disks: the header block and the QNX 2 start convention |
//! | [`kind`] | [`kind::FsKind`] and [`kind::Family`]: typed names for the filesystem tokens |
//! | [`lv`] | what each AIX / HP-UX logical volume holds |
//!
//! Every check reads through `Read + Seek` and never writes. Memory does not grow with the
//! size of the disk.

pub mod error;
pub mod fs;
pub mod icon;
pub mod identify;
pub mod kind;
pub mod lv;
pub mod table;

pub use error::Error;
pub use identify::{identify, Disk, FsId, Place, Role, Volume};
