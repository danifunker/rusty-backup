//! The file browser pane: one controller, configured by a [`PaneProfile`], behind every file view.
//!
//! [`pane::BrowserPaneController`] holds one pane's state (source, listing, staged-edit queue,
//! wrapper tree, selection, cursor) and takes [`pane::BrowserPaneAction`]s; [`rows`] turns it
//! into the rows a shell draws. Each use configures it with a [`PaneProfile`]: each Commander
//! pane (`PaneProfile::commander`), the TUI Explorer and the Inspect browse view. A capability
//! the profile turns off refuses its action with a message instead of acting. See
//! docs/phase2_commander_plan.md § "Slice 10: one browser pane".

/// The browse view's Close: it closes the browser, not the image or disc it came from.
pub const CLOSE_LABEL: &str = "Close Browser";

/// What every shell calls each control (D8).
pub mod labels {
    use super::ids;
    pub const EXTRACT_ALL: &str = "Extract All...";
    pub const EDIT_MODE: &str = "Edit Mode";
    pub const NEW_FOLDER: &str = "New Folder...";
    pub const EDIT_TEXT: &str = "Edit as text...";
    pub const APPLY: &str = "Apply Edits";
    pub const CLOSE: &str = super::CLOSE_LABEL;

    pub const TABLE: &[(&str, &str)] = &[
        (ids::EXTRACT_ALL, EXTRACT_ALL),
        (ids::EDIT_MODE, EDIT_MODE),
        (ids::NEW_FOLDER, NEW_FOLDER),
        (ids::EDIT_TEXT, EDIT_TEXT),
        (ids::APPLY, APPLY),
        (ids::CLOSE, CLOSE),
    ];
}

pub mod ids;
pub mod metadata;
pub mod pane;
pub mod profile;
pub mod rows;

pub use pane::{
    format_mac_date, import_prompt, journal_block_class, journal_status, journal_summary,
    journal_txn_blocks, journal_txn_classes, journal_txn_rows, parse_mac_date, purpose,
    validate_entry_name, ApplyPreflight, ApplyReport, ArchiveRead, ArchiveRow, ArchiveSave,
    ArchiveUse, ArchiveViewer, BrowserPaneAction, BrowserPaneController, CheckSummary,
    CursorDetail, DiscSource, FailedEdit, ForkFormat, ImportChoice, ImportPrompt, JournalDetail,
    JournalTone, LineEnding, MacArchiveKind, MetadataFields, MetadataForm, NoRecent, OnConflict,
    PaneServices, RecentStore, RepairSummary, RowLabel, RowTone, SortColumn, SourceKind,
    StageOutcome, TarChoice, TarPreview, TextDoc, TextEncoding, TextShape, ToolReport, TreeNode,
    TreeText, VolumeInfo, MAX_CONSECUTIVE_FAILURES, MAX_TEXT_EDIT,
};
pub use profile::{DetailPlacement, ListingStyle, PaneProfile, Sources};
pub use rows::{DisplayRow, LabelParts, RowKind};

#[cfg(test)]
mod archive_tests;
#[cfg(test)]
pub(crate) mod explorer_tests;
#[cfg(test)]
mod inspect_tests;
