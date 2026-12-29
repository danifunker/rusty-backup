//! Why detection could not read or make sense of a disk.

use thiserror::Error;

#[derive(Error, Debug)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Invalid MBR: {0}")]
    InvalidMbr(String),

    /// The medium could not be read at all. Distinct from `InvalidMbr`, which
    /// means bytes arrived and did not parse.
    #[error("Cannot read the device: {0}")]
    DeviceRead(String),

    /// Bytes arrived, but they are neither a partition table we know nor a
    /// filesystem we can identify. Distinct from `InvalidMbr`: blaming the MBR
    /// for a signatureless disc sends the reader after the wrong thing.
    #[error("Unrecognized media: {0}")]
    UnrecognizedMedia(String),

    #[error("Invalid GPT: {0}")]
    InvalidGpt(String),

    #[error("Invalid APM: {0}")]
    InvalidApm(String),

    #[error("Invalid SGI Volume Header: {0}")]
    InvalidSgi(String),

    #[error("Invalid RDB: {0}")]
    InvalidRdb(String),

    #[error("Invalid AHDI: {0}")]
    InvalidAhdi(String),

    #[error("Invalid X68k partition table: {0}")]
    InvalidX68k(String),

    #[error("{0}")]
    Layout(String),
}

impl From<part_tables::PartitionError> for Error {
    fn from(e: part_tables::PartitionError) -> Self {
        use part_tables::PartitionError as P;
        match e {
            P::Io(e) => Self::Io(e),
            P::InvalidMbr(m) => Self::InvalidMbr(m),
            P::InvalidGpt(m) => Self::InvalidGpt(m),
            P::InvalidApm(m) => Self::InvalidApm(m),
            P::InvalidSgi(m) => Self::InvalidSgi(m),
            P::InvalidRdb(m) => Self::InvalidRdb(m),
            P::InvalidAhdi(m) => Self::InvalidAhdi(m),
            P::InvalidX68k(m) => Self::InvalidX68k(m),
            P::Layout(m) => Self::Layout(m),
        }
    }
}
