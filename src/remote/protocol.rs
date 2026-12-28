//! Wire protocol for the rusty-backup network daemon (`rb-cli serve`).
//!
//! **Phase 0 — Family F, read-only.** This is the make-or-break spike from
//! `docs/remote_transfer_plan.md` §15: a `serve` daemon that opens a disk image
//! it holds and lets a remote `rb-cli` browse and read files *inside* it, at the
//! operation level (the daemon parses the filesystem; the client never pulls raw
//! blocks). Only the read path is here — `OpenImage` / `ListDir` / `ReadFile`.
//!
//! ## Framing
//! Two interleaved layers over one TCP stream:
//!   * **Control frames** — `[u32 le len][len bytes JSON]`, a [`Request`] from the
//!     client or a [`Response`] from the server. Small; `serde_json` (always-on).
//!   * **Chunk stream** — after a [`Response::FileBegin`], the file body follows
//!     as `[u32 le n][n bytes]` frames terminated by a single `[u32 0]`. Bulk
//!     bytes are raw, never base64-in-JSON.
//!
//! ## Forward-compat note (Family B / cb-dos)
//! The umbrella plan calls for a **binary** `Hello` so the JSON-free DOS client
//! (cb-dos) can reach Family B without a JSON parser. Phase 0 is Family F only,
//! so the handshake here is JSON like every other control frame; it carries a
//! `magic` + `version` so the binary form can be introduced additively in
//! Phase 4a without breaking detection. See the plan §2.3 / §5.0.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::io::{self, Read, Write};

/// Magic in the `Hello` request — lets the daemon reject a non-rusty-backup
/// peer immediately ("RBK0" as a u32).
pub const RB_HELLO_MAGIC: u32 = 0x5242_4B30;

/// The magic as on-the-wire bytes (`b"RBK0"`, network/big-endian order). The
/// **binary** Family-B handshake (cb-dos) leads with these four bytes; the
/// daemon peeks them to tell a JSON-free DOS client from a JSON Family-F frame
/// (whose first four bytes are a little-endian length prefix, always a small
/// number — never the magic). See [`read_handshake`].
pub const RB_HELLO_MAGIC_BYTES: [u8; 4] = RB_HELLO_MAGIC.to_be_bytes();

/// Current wire-protocol version. Bump on a breaking change; keep additions
/// additive so a newer client still talks to an older daemon where possible.
///
/// v2 added the block-reader tier (`OpenBlock` / `ReadBlock` / `CloseBlock`,
/// later `OpenBlockRw` / `WriteBlock` / `FlushBlock` for in-place editing).
///
/// v3 typed the partition selector (`@N` / `@sN` / `@DH0`). Not additive: a v2
/// peer reads it as a bare integer and would act on the wrong partition, so both
/// ends now require an exact match and say which side to update.
/// Bumped to 4 for the resource fork on `StageUpload`: a fork-bearing upload
/// puts a second chunk stream on the wire, and a v3 daemon would read it as
/// control frames. The handshake compares versions for equality, so the
/// mismatch is refused with a clear message instead of desyncing.
pub const PROTOCOL_VERSION: u16 = 4;

/// Oldest Family-B (binary, cb-dos) version this daemon still speaks. The v4
/// bump changed only JSON `StageUpload`, so the binary wire format is v3's.
pub const FAMILY_B_MIN_VERSION: u16 = 3;

/// Default daemon port (mrext owns 8182; we take 7341). Configurable on both
/// ends via `--bind` / an explicit `rb://host:PORT/...`.
pub const DEFAULT_PORT: u16 = 7341;

// Capability bits advertised in the `Hello` response.
/// Family F — file transfer (browse / read; the only family in Phase 0).
pub const CAP_FAMILY_F: u16 = 1 << 0;
/// Family B — backup stream. The binary **handshake** is implemented (phase
/// 7a — [`read_handshake`] / [`write_binary_hello`]); the chunk/`.cbk` data
/// protocol is not, so this bit is advertised only once that lands (7b).
pub const CAP_FAMILY_B: u16 = 1 << 1;
/// Family O — optical-drive proxy: rip a remote CD/DVD where the daemon issues
/// the SCSI reads and the desktop does all the encoding (see
/// `docs/remote_ripping.md`). Advertised only when the daemon was built with the
/// `optical` feature.
pub const CAP_FAMILY_O: u16 = 1 << 2;

/// Resize Image on the daemon: it resizes an image under its root with its own engine.
/// A writable daemon advertises it; a client hides remote resize when it is missing.
pub const CAP_RESIZE: u16 = 1 << 3;

/// Entry metadata ([`WireMeta`]) on uploads, new folders and listings. Additive: a peer without
/// it ignores the field, so the copy still works and the client says what was not kept.
pub const CAP_METADATA: u16 = 1 << 4;

/// [`Request::StageDelete`]. A client checks this before staging anything: an older daemon
/// cannot read the request and would drop the connection.
pub const CAP_DELETE: u16 = 1 << 5;

/// Largest control-frame body we'll accept — guards against a hostile or
/// corrupt length prefix. Control frames are small JSON; 8 MiB is generous.
const MAX_CONTROL_FRAME: usize = 8 * 1024 * 1024;

/// Largest single chunk on the bulk path (the fs layer already streams in
/// 64 KiB–1 MiB blocks, so this only bounds a pathological single `write`).
const MAX_CHUNK: usize = 4 * 1024 * 1024;

/// One Resize Image step the daemon runs on its copy of the image.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireResizeOp {
    DiskSize,
    Probe { indices: Vec<usize> },
    Check { index: usize },
    Repair { index: usize },
    Plan(WireResizeJob),
    Run(WireResizeJob),
}

/// What the wizard chose. The daemon reads the table itself; `expect` is the client's view of
/// it, `(index, start LBA, size)`, so a changed image is refused rather than resized wrongly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireResizeJob {
    pub disk_size: u64,
    pub sizes: Vec<(usize, u64)>,
    pub check_after: bool,
    pub rebuild: Vec<(usize, u32)>,
    pub expect: Vec<(usize, u64, u64)>,
    /// `(index, errors)` the check before found and the user went on past; an older client sends none.
    #[serde(default)]
    pub known_errors: Vec<(usize, usize)>,
    /// A volume group's logical volumes that change, `(LV, bytes)`; an older client sends none.
    #[serde(default)]
    pub lv_sizes: Vec<(u32, u64)>,
}

/// Client → server control messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Request {
    /// Handshake. `magic` / `version` let the daemon sanity-check the peer.
    Hello { magic: u32, version: u16 },
    /// Open a disk image on the daemon (path relative to the serve root) with
    /// an optional 1-based partition selector, mirroring the CLI's `IMG@N`.
    OpenImage {
        path: String,
        partition: Option<crate::cli::img_at::PartSelector>,
    },
    /// List a directory inside a previously-opened image.
    ListDir { handle: u64, path: String },
    /// Stream one file's bytes (reply: `FileBegin`, then a chunk stream).
    ReadFile { handle: u64, path: String },
    /// Stream one file's **resource fork** bytes (reply: `FileBegin` with the
    /// resource-fork size, then a chunk stream). Empty stream for a file with no
    /// resource fork. Lets a remote export preserve Mac forks.
    ReadResourceFork { handle: u64, path: String },
    /// Drop an opened-image handle.
    Close { handle: u64 },

    // --- Family F write path (Phase 1: stage -> apply) ---
    /// Open a write session bound to a destination image. The image is opened
    /// editable only at `Apply`; staged edits accumulate until then.
    OpenSession {
        image_path: String,
        partition: Option<crate::cli::img_at::PartSelector>,
    },
    /// Stage a host file into the session's queue. The file body follows
    /// **immediately** as a chunk stream (client -> server) after this frame,
    /// then the daemon replies `Ok`.
    StageUpload {
        session: u64,
        dest_parent: String,
        name: String,
        size: u64,
        force: bool,
        type_code: Option<String>,
        creator_code: Option<String>,
        /// Byte length of a Mac resource fork following the data fork, or
        /// `None` for a data-only file.
        ///
        /// When set, **two** chunk streams follow this frame back to back: the
        /// data fork, then the resource fork. Both are always terminated, so a
        /// reader that knows about this field stays in sync either way — but a
        /// reader that does *not* would stop after the first stream and take
        /// the second for control frames, which is why v4 exists.
        #[serde(default)]
        resource_fork_size: Option<u64>,
        /// What the file keeps of its source ([`CAP_METADATA`]); its raw type / creator win over
        /// the text ones above.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<Box<WireMeta>>,
    },
    /// Stage a directory creation.
    StageMkdir {
        session: u64,
        parent: String,
        name: String,
        /// What the folder keeps of its source ([`CAP_METADATA`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<Box<WireMeta>>,
    },
    /// Stage the delete of `name` in folder `parent` (needs [`CAP_DELETE`]); a folder goes with
    /// its contents and needs `recursive`. One already gone when applied is not an error.
    StageDelete {
        session: u64,
        parent: String,
        /// The entry's own name, not a path: a Mac name may hold a `/`.
        name: String,
        recursive: bool,
    },
    /// Replay the session's staged edits onto the image: open editable once,
    /// mutate, `sync_metadata`, commit. If one fails, those before it are kept.
    Apply { session: u64 },
    /// Discard a session and its staging blobs (also serves as abort).
    CloseSession { session: u64 },

    // --- host-FS browse + on-device copy (Phase 2) ---
    /// List a directory on the daemon's host filesystem (sandboxed to root).
    ListHostDir { path: String },
    /// Classify a host path — does it exist, and is it a directory? Lets the
    /// client distinguish a host directory to browse from an image file to
    /// open when no `@N` partition was given.
    HostStat { path: String },
    /// Stream a host file's raw bytes (reply: `FileBegin`, then a chunk stream).
    /// The host-FS analog of `ReadFile` — for copying a file off the remote, or
    /// the file browser's preview.
    ReadHostFile { path: String },
    /// Create a directory on the daemon's host filesystem (sandboxed to root).
    /// The write analog of `ListHostDir` — for copying a folder tree *onto* the
    /// remote. Idempotent (an existing directory is fine). Refused with an error
    /// when the daemon runs read-only. Reply: `Ok` or `Error`.
    MkdirHost { path: String },
    /// Write a file to the daemon's host filesystem (sandboxed to root). The file
    /// body follows **immediately** as a chunk stream (client -> server) after
    /// this frame, exactly like `StageUpload`, then the daemon replies `Ok`. The
    /// write analog of `ReadHostFile` — for copying a file *onto* the remote.
    /// `force` overwrites an existing file (without it, an existing target is an
    /// error). Refused when the daemon runs read-only. Reply: `Ok` or `Error`.
    WriteHostFile {
        path: String,
        size: u64,
        force: bool,
    },

    // --- block tier (v2): a host image file kept OPEN on the daemon for ---
    // --- seekable ranged reads, so the desktop engine parses partitions / ---
    // --- filesystems (and inspects) without downloading the whole disk. ---
    /// Open a host file as a raw block device and keep it open on the daemon
    /// (reply: `BlockOpened{handle, size}`). The handle lives until `CloseBlock`
    /// or the connection drops — so the user works against one open image.
    OpenBlock { path: String },
    /// Read a byte range from an open block handle (reply: `FileBegin{size:
    /// actual}`, then a chunk stream of that many bytes). `len` is capped
    /// server-side; a read past EOF returns the short tail.
    ReadBlock { handle: u64, offset: u64, len: u32 },
    /// Close an open block handle.
    CloseBlock { handle: u64 },

    // --- block tier writes (remote editing): open a host image file ---
    // --- read-WRITE and patch byte ranges in place, so the desktop engine ---
    // --- edits a remote image's filesystem over the wire (add/delete file, ---
    // --- mkdir, fsck repair, resize) exactly as for a local file. ---
    /// Open a host file as a read-WRITE block device kept open on the daemon
    /// (reply: `BlockOpened{handle, size}`). The write-side sibling of
    /// [`Request::OpenBlock`]; the handle accepts `WriteBlock`. Physical devices
    /// (`OpenDevice`) stay read-only — restore-to-device is a separate path.
    OpenBlockRw { path: String },
    /// Write a byte range to a read-write block handle: this control frame is
    /// followed **immediately** by a chunk stream of `len` bytes (client ->
    /// server), then the daemon replies `Ok`. The write must lie within the
    /// image (`offset + len <= size`) — a block-tier edit never grows the file.
    WriteBlock { handle: u64, offset: u64, len: u32 },
    /// Flush a read-write block handle to stable storage (`sync_all`); reply
    /// `Ok`. The engine's `sync_metadata` calls `flush()` once at the end of an
    /// edit, which maps to this — so a finished edit is durable on the daemon.
    FlushBlock { handle: u64 },

    /// Open a **write target** for restore: a destination the desktop pushes a
    /// finished disk image to via `WriteBlock` (reply: `BlockOpened{handle,
    /// size}`). When `is_device` is true the target is one of the daemon's
    /// **enumerated** physical devices (validated against `ListDevices`, opened
    /// read-write, elevated) and `size` is advisory — the reply carries the
    /// device's real capacity. When false it is a host **image file** under the
    /// serve root, created/truncated to `size` bytes and opened read-write.
    /// Destructive by nature (restore overwrites the target). The handle is a
    /// writable block handle, so it accepts `WriteBlock` / `FlushBlock`.
    OpenWriteTarget {
        path: String,
        is_device: bool,
        size: u64,
        /// Overwrite an image file that already exists (v3 clients send none: false).
        #[serde(default)]
        force: bool,
    },

    // --- physical-device backup (v2): the daemon enumerates its own disks ---
    // --- and serves a raw device over the same block-handle machinery, so ---
    // --- the desktop can back up a remote drive without moving the media. ---
    /// List the daemon machine's physical disk devices (reply: `Devices`).
    ListDevices,
    /// Open one of the **enumerated** physical devices (validated against the
    /// live `ListDevices` set) as a raw block handle kept open on the daemon
    /// (reply: `BlockOpened{handle, size}`). Unlike `OpenBlock` the path is NOT
    /// joined under the serve root — it must match an enumerated device path
    /// exactly, so this can't be used to read arbitrary files. Read-only.
    OpenDevice { path: String },
    /// Stage an **on-device** copy: the daemon reads `src_path` from `src_image`
    /// (relative to the serve root, partition `src_partition`) and queues it as
    /// an AddFile into the session's destination image — no desktop round-trip.
    StageCopyLocal {
        session: u64,
        src_image: String,
        src_partition: Option<crate::cli::img_at::PartSelector>,
        src_path: String,
        dest_parent: String,
        name: String,
        force: bool,
        /// `cp --preserve-times`.
        #[serde(default)]
        keep_times: bool,
        /// `cp --attrs skip`.
        #[serde(default)]
        skip_attrs: bool,
    },

    // --- optical tier (Family O): proxy a physical CD/DVD drive so the ---
    // --- desktop rips + encodes while the daemon only issues SCSI reads. ---
    /// List the daemon machine's physical optical drives (reply:
    /// `OpticalDrives`). The remote arm of the unified rip-device picker.
    ListOpticalDrives,
    /// Open one of the daemon's optical drives for ripping (reply:
    /// `OpticalOpened{handle}`). `retry` is applied daemon-side, next to the
    /// (often flaky) drive. The daemon serves ONE optical session at a time — a
    /// second open returns `Error` ("optical drive busy") because `cd-da-reader`
    /// holds a process-global drive handle.
    OpenOptical {
        path: String,
        retry: WireRetryConfig,
    },
    /// Read the open disc's table of contents (reply: `Toc`).
    ReadToc { handle: u64 },
    /// Read `count` sectors from `lba` in `mode` (reply: `FileBegin{size:
    /// count * sector_size}`, then a chunk stream of that many bytes). Retry /
    /// backoff is applied daemon-side per the `OpenOptical` policy.
    ReadOpticalSectors {
        handle: u64,
        lba: u32,
        count: u32,
        mode: WireSectorMode,
    },
    /// Eject the disc from the open optical drive (reply: `Ok`).
    EjectOptical { handle: u64 },
    /// Close an open optical handle, freeing the drive for the next session.
    CloseOptical { handle: u64 },

    /// Resize Image, run by the daemon on an image under its root (needs [`CAP_RESIZE`]).
    /// `Run` streams `ResizeProgress` frames, then `ResizeDone` or `Error`.
    ResizeImage { path: String, op: WireResizeOp },

    /// Polite disconnect.
    Bye,
}

/// Server → client control messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Response {
    /// Handshake reply with the negotiated capability flags.
    Hello {
        version: u16,
        capabilities: u16,
        platform: String,
    },
    /// Image opened. `label` mirrors the CLI's partition line; the rest is the
    /// opened filesystem's metadata, for a remote pane's display.
    Opened {
        handle: u64,
        label: String,
        fs_type: String,
        volume_label: Option<String>,
        total_size: u64,
        used_size: u64,
    },
    /// Directory listing.
    Dir {
        entries: Vec<WireEntry>,
    },
    /// A file is about to stream as a chunk sequence (see [`read_chunks`]).
    FileBegin {
        size: u64,
    },
    /// A write session was opened.
    SessionOpened {
        session: u64,
    },
    /// `Apply` finished; `count` staged edits were replayed.
    Applied {
        count: u64,
    },
    /// `HostStat` result: whether the path exists and is a directory.
    HostKind {
        exists: bool,
        is_dir: bool,
    },
    /// `OpenBlock` result: the block handle + the image's length in bytes.
    BlockOpened {
        handle: u64,
        size: u64,
    },
    /// `ListDevices` result: the daemon machine's physical disks.
    Devices {
        devices: Vec<WireDevice>,
    },
    /// `OpenOptical` result: the optical session handle.
    OpticalOpened {
        handle: u64,
    },
    /// `ReadToc` result: the disc's table of contents.
    Toc {
        toc: WireToc,
    },
    /// `ListOpticalDrives` result: the daemon machine's optical drives.
    OpticalDrives {
        drives: Vec<WireOpticalDrive>,
    },
    /// Generic success (e.g. `Close`).
    Ok,
    /// Resize Image replies, one per [`WireResizeOp`].
    ResizeDiskSize {
        size: u64,
        vhd: bool,
    },
    ResizeProbes {
        probes: Vec<crate::model::resize_image::PartProbe>,
    },
    ResizeVerdict {
        verdict: crate::model::resize_image::Verdict,
    },
    ResizeLayout {
        layout: crate::model::resize_image::Layout,
    },
    ResizeProgress {
        progress: crate::model::resize_image::Progress,
    },
    ResizeDone,
    /// Operation failed with a human-readable message.
    Error {
        message: String,
    },
}

/// Serde-friendly mirror of [`disk_core::entry::FileEntry`] carrying only what
/// the read path (`ls` / `get`) needs. The daemon owns the real `FileEntry`;
/// the client only displays metadata and re-requests files by path, so a thin
/// DTO avoids deriving serde across the whole engine type.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireEntry {
    pub name: String,
    pub path: String,
    pub kind: WireKind,
    pub size: u64,
    /// Raw 4-byte Mac OSType type/creator (byte-exact, like `FileEntry`), so a
    /// remote browse renders high-bit codes correctly and a remote copy
    /// preserves them. `None` on non-Mac entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub type_code: Option<[u8; 4]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_code: Option<[u8; 4]>,
    /// ProDOS 1-byte file type (ProDOS has no OSType). `None` elsewhere.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prodos_file_type: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
    /// Resource-fork size in bytes, so a remote browse shows the RSRC column.
    /// `#[serde(default)]` keeps older peers (which never send it) parseable.
    /// `None`/`Some(0)` means no resource fork.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_fork_size: Option<u64>,
    /// Dates, permissions and attributes ([`CAP_METADATA`]). Type, creator and ProDOS type stay in
    /// the fields above, which older peers read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Box<WireMeta>>,
}

/// A [`FileEntry`](disk_core::entry::FileEntry)'s metadata over the wire. Absent fields are not
/// sent: a listing has one of these per entry and must fit a control frame.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WireMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub type_code: Option<[u8; 4]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creator_code: Option<[u8; 4]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finder_flags: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prodos_file_type: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aux_type: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dos_attributes: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amiga_protection: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amiga_comment: Option<String>,
    /// How the source shows its owner and attributes (listings only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub native_attrs: Option<String>,
    /// The date as the source shows it (listings only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified_unix: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mac_dates: Option<(u32, u32, u32)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amiga_date: Option<(i32, i32, i32)>,
    /// QNX 2 `[attr, group perms, other perms, member, group]` and its date words.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qnx2: Option<([u8; 5], [u16; 2])>,
}

impl WireMeta {
    /// Everything `e` carries for a listing, or `None` when that is nothing.
    pub fn of_entry(e: &disk_core::entry::FileEntry) -> Option<Box<Self>> {
        let m = Self {
            // `WireEntry` has its own fields for these.
            type_code: None,
            creator_code: None,
            prodos_file_type: None,
            owner_label: e.owner_label.clone(),
            native_attrs: e.native_attrs.clone(),
            modified: e.modified.clone(),
            ..Self::all(e)
        };
        (m != Self::default()).then(|| Box::new(m))
    }

    /// What a copy of `source` keeps: its attributes, and the dates in `dates` rather than its own.
    pub fn for_copy(
        source: Option<&disk_core::entry::FileEntry>,
        dates: Option<&crate::model::edit_queue::PreservedDates>,
    ) -> Option<Box<Self>> {
        let m = Self {
            modified_unix: dates.and_then(|d| d.unix_mtime),
            mac_dates: dates.and_then(|d| d.mac),
            amiga_date: dates.and_then(|d| d.amiga),
            qnx2: dates.and_then(|d| d.qnx2).map(qnx2_to_wire),
            ..source.map(Self::all).unwrap_or_default()
        };
        (m != Self::default()).then(|| Box::new(m))
    }

    fn all(e: &disk_core::entry::FileEntry) -> Self {
        Self {
            type_code: e.type_code,
            creator_code: e.creator_code,
            finder_flags: e.finder_flags,
            prodos_file_type: e.prodos_file_type,
            aux_type: e.aux_type,
            mode: e.mode,
            uid: e.uid,
            gid: e.gid,
            dos_attributes: e.dos_attributes,
            amiga_protection: e.amiga_protection,
            amiga_comment: e.amiga_comment.clone(),
            modified_unix: e.modified_unix,
            mac_dates: e.mac_dates,
            amiga_date: e.amiga_date,
            qnx2: e.qnx2_attrs.map(qnx2_to_wire),
            ..Default::default()
        }
    }

    /// Put these fields on `e`; type, creator and ProDOS type only when sent.
    pub fn onto(self, e: &mut disk_core::entry::FileEntry) {
        e.type_code = self.type_code.or(e.type_code);
        e.creator_code = self.creator_code.or(e.creator_code);
        e.prodos_file_type = self.prodos_file_type.or(e.prodos_file_type);
        e.finder_flags = self.finder_flags;
        e.aux_type = self.aux_type;
        e.mode = self.mode;
        e.uid = self.uid;
        e.gid = self.gid;
        e.dos_attributes = self.dos_attributes;
        e.amiga_protection = self.amiga_protection;
        e.amiga_comment = self.amiga_comment;
        e.owner_label = self.owner_label;
        e.native_attrs = self.native_attrs;
        e.modified = self.modified;
        e.modified_unix = self.modified_unix;
        e.mac_dates = self.mac_dates;
        e.amiga_date = self.amiga_date;
        e.qnx2_attrs =
            self.qnx2.map(
                |([attr, gp, op, member, group], date)| disk_core::entry::Qnx2Attrs {
                    attr,
                    group_perms: gp,
                    other_perms: op,
                    member,
                    group,
                    date,
                },
            );
    }
}

fn qnx2_to_wire(a: disk_core::entry::Qnx2Attrs) -> ([u8; 5], [u16; 2]) {
    let bytes = [a.attr, a.group_perms, a.other_perms, a.member, a.group];
    (bytes, a.date)
}

/// Entry kind over the wire — mirrors [`disk_core::entry::EntryType`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireKind {
    Dir,
    File,
    Symlink,
    Special,
}

impl WireEntry {
    /// Project an engine `FileEntry` down to the wire shape.
    pub fn from_entry(e: &disk_core::entry::FileEntry) -> Self {
        use disk_core::entry::EntryType;
        let kind = match e.entry_type {
            EntryType::Directory => WireKind::Dir,
            EntryType::File => WireKind::File,
            EntryType::Symlink => WireKind::Symlink,
            EntryType::Special => WireKind::Special,
        };
        Self {
            name: e.name.clone(),
            path: e.path.clone(),
            kind,
            size: e.size,
            type_code: e.type_code,
            creator_code: e.creator_code,
            prodos_file_type: e.prodos_file_type,
            symlink_target: e.symlink_target.clone(),
            resource_fork_size: e.resource_fork_size,
            meta: WireMeta::of_entry(e),
        }
    }

    pub fn is_dir(&self) -> bool {
        self.kind == WireKind::Dir
    }
}

/// Serde-friendly mirror of [`crate::device::DiskDevice`] for `ListDevices`,
/// carrying only what the desktop's remote-device picker needs to display and
/// then re-open (by `path`). The mount/partition detail in the engine struct is
/// dropped — the desktop parses the partition table itself over the block tier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireDevice {
    /// Device path on the daemon machine (e.g. `/dev/sda`); the value the
    /// desktop passes back to `OpenDevice`.
    pub path: String,
    /// Short device name (e.g. `sda`).
    pub name: String,
    pub size_bytes: u64,
    pub is_removable: bool,
    pub is_read_only: bool,
    pub is_system: bool,
    /// Bus/protocol label (e.g. `USB`, `SATA`).
    pub bus: String,
    /// Human-readable media/model name.
    pub media: String,
}

impl WireDevice {
    /// Project an engine [`crate::device::DiskDevice`] down to the wire shape.
    pub fn from_device(d: &crate::device::DiskDevice) -> Self {
        Self {
            path: d.path.to_string_lossy().into_owned(),
            name: d.name.clone(),
            size_bytes: d.size_bytes,
            is_removable: d.is_removable,
            is_read_only: d.is_read_only,
            is_system: d.is_system,
            bus: d.bus_protocol.clone(),
            media: d.media_name.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// Optical tier DTOs (serde mirrors of the `cd-da-reader` types)
//
// Defined unconditionally under the `remote` feature so the protocol enums
// always compile; the `From`/`Into` conversions to the real `cd-da-reader`
// types are gated behind `optical` (only the desktop client and an
// optical-built daemon link that crate).
// ---------------------------------------------------------------------------

/// Sector read format — serde mirror of `cd_da_reader::SectorReadFormat`.
///
/// Only the three formats the rip pipeline uses have a wire encoding: audio,
/// cooked Mode 1 (`DataCooked` == `Mode1Cooked`), and raw Mode 1 (`DataRaw` ==
/// `Mode1Raw`). The variant names are kept stable so the on-wire JSON does not
/// change across the 1.0 upgrade. `SectorReadFormat::Mode2Raw` has no wire
/// encoding — rusty-backup's rip never emits it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireSectorMode {
    Audio,
    DataCooked,
    DataRaw,
}

impl WireSectorMode {
    /// Bytes per sector (2048 cooked, 2352 raw/audio).
    pub fn sector_size(self) -> u32 {
        match self {
            WireSectorMode::DataCooked => 2048,
            WireSectorMode::Audio | WireSectorMode::DataRaw => 2352,
        }
    }
}

/// One TOC track — serde mirror of `cd_da_reader::Track`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireTrack {
    pub number: u8,
    pub start_lba: u32,
    pub start_msf: (u8, u8, u8),
    pub is_audio: bool,
}

/// Disc table of contents — serde mirror of `cd_da_reader::Toc`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireToc {
    pub first_track: u8,
    pub last_track: u8,
    pub tracks: Vec<WireTrack>,
    pub leadout_lba: u32,
}

/// Read-retry policy sent at `OpenOptical` and applied daemon-side — serde
/// mirror of `cd_da_reader::RetryConfig`.
///
/// The crate's own `RetryConfig` fields became private (builder-only) in the
/// 1.0 API, so this DTO is now the owner of the wire representation: the daemon
/// rebuilds a `RetryConfig` from it via the `From` impl below, and the client
/// sends [`WireRetryConfig::default`] (which mirrors `RetryConfig::default`)
/// since that is the only policy the rip pipeline uses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireRetryConfig {
    pub max_attempts: u8,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub reduce_chunk_on_retry: bool,
    pub min_sectors_per_read: u32,
}

impl Default for WireRetryConfig {
    /// Mirrors `cd_da_reader::RetryConfig::default()` (4 attempts, 20 ms initial
    /// backoff, 300 ms max backoff, adaptive chunk reduction, 1-sector floor).
    fn default() -> Self {
        Self {
            max_attempts: 4,
            initial_backoff_ms: 20,
            max_backoff_ms: 300,
            reduce_chunk_on_retry: true,
            min_sectors_per_read: 1,
        }
    }
}

/// A physical optical drive on the daemon machine — the remote arm of the
/// unified rip-device picker (`ListOpticalDrives`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireOpticalDrive {
    pub device_path: String,
    pub display_name: String,
    pub has_audio_cd: bool,
}

#[cfg(feature = "cd-audio")]
mod optical_conv {
    use super::{WireOpticalDrive, WireRetryConfig, WireSectorMode, WireToc, WireTrack};

    impl From<&cd_da_reader::Track> for WireTrack {
        fn from(t: &cd_da_reader::Track) -> Self {
            Self {
                number: t.number,
                start_lba: t.start_lba,
                start_msf: t.start_msf,
                is_audio: t.is_audio,
            }
        }
    }

    impl From<&WireTrack> for cd_da_reader::Track {
        fn from(t: &WireTrack) -> Self {
            cd_da_reader::Track {
                number: t.number,
                start_lba: t.start_lba,
                start_msf: t.start_msf,
                is_audio: t.is_audio,
            }
        }
    }

    impl From<&cd_da_reader::Toc> for WireToc {
        fn from(toc: &cd_da_reader::Toc) -> Self {
            Self {
                first_track: toc.first_track,
                last_track: toc.last_track,
                tracks: toc.tracks.iter().map(WireTrack::from).collect(),
                leadout_lba: toc.leadout_lba,
            }
        }
    }

    impl From<&WireToc> for cd_da_reader::Toc {
        fn from(toc: &WireToc) -> Self {
            cd_da_reader::Toc {
                first_track: toc.first_track,
                last_track: toc.last_track,
                tracks: toc.tracks.iter().map(cd_da_reader::Track::from).collect(),
                leadout_lba: toc.leadout_lba,
            }
        }
    }

    impl From<cd_da_reader::SectorReadFormat> for WireSectorMode {
        fn from(m: cd_da_reader::SectorReadFormat) -> Self {
            match m {
                cd_da_reader::SectorReadFormat::Audio => WireSectorMode::Audio,
                cd_da_reader::SectorReadFormat::Mode1Cooked => WireSectorMode::DataCooked,
                // The rip pipeline only ever reads raw Mode 1 for data tracks;
                // Mode 2 raw has no wire encoding, so fold it into DataRaw (both
                // are 2352-byte raw reads) to keep the conversion total.
                cd_da_reader::SectorReadFormat::Mode1Raw
                | cd_da_reader::SectorReadFormat::Mode2Raw => WireSectorMode::DataRaw,
            }
        }
    }

    impl From<WireSectorMode> for cd_da_reader::SectorReadFormat {
        fn from(m: WireSectorMode) -> Self {
            match m {
                WireSectorMode::Audio => cd_da_reader::SectorReadFormat::Audio,
                WireSectorMode::DataCooked => cd_da_reader::SectorReadFormat::Mode1Cooked,
                WireSectorMode::DataRaw => cd_da_reader::SectorReadFormat::Mode1Raw,
            }
        }
    }

    impl From<&WireRetryConfig> for cd_da_reader::RetryConfig {
        fn from(c: &WireRetryConfig) -> Self {
            // RetryConfig's fields are private in 1.0; rebuild it through the
            // builder API instead of a struct literal.
            use std::time::Duration;
            cd_da_reader::RetryConfig::default()
                .with_max_attempts(c.max_attempts)
                .with_initial_backoff(Duration::from_millis(c.initial_backoff_ms))
                .with_max_backoff(Duration::from_millis(c.max_backoff_ms))
                .with_chunk_reduction(c.reduce_chunk_on_retry)
                .with_min_sectors_per_read(c.min_sectors_per_read)
        }
    }

    impl From<&cd_da_reader::DriveInfo> for WireOpticalDrive {
        fn from(d: &cd_da_reader::DriveInfo) -> Self {
            Self {
                device_path: d.path.clone(),
                // DriveInfo no longer carries a display name in 1.0; use the path.
                display_name: d.path.clone(),
                has_audio_cd: d.has_audio_cd,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Framing — control frames
// ---------------------------------------------------------------------------

/// Write one length-prefixed JSON control frame and flush it.
pub fn write_control<W: Write, T: Serialize>(w: &mut W, msg: &T) -> io::Result<()> {
    let body = serde_json::to_vec(msg).map_err(json_err)?;
    let len = u32::try_from(body.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "control frame too large"))?;
    w.write_all(&len.to_le_bytes())?;
    w.write_all(&body)?;
    w.flush()
}

/// Read one length-prefixed JSON control frame.
///
/// Surfaces `UnexpectedEof` verbatim so the daemon's accept loop can treat a
/// peer hangup as a clean disconnect rather than an error.
pub fn read_control<R: Read, T: DeserializeOwned>(r: &mut R) -> io::Result<T> {
    let mut len_bytes = [0u8; 4];
    r.read_exact(&mut len_bytes)?;
    let len = u32::from_le_bytes(len_bytes) as usize;
    if len > MAX_CONTROL_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control frame exceeds limit",
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    serde_json::from_slice(&buf).map_err(json_err)
}

fn json_err(e: serde_json::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

// ---------------------------------------------------------------------------
// Handshake — dual binary (Family B / cb-dos) vs JSON (Family F / desktop)
// ---------------------------------------------------------------------------

/// The first thing a connection sends, disambiguated by its leading 4 bytes.
///
/// A JSON-free DOS client (cb-dos) leads with [`RB_HELLO_MAGIC_BYTES`]; a
/// desktop client leads with a JSON control frame (its 4-byte little-endian
/// length prefix). The two are unambiguous because a real JSON frame length is
/// always far below the magic's numeric value.
#[derive(Debug)]
pub enum Handshake {
    /// Binary Family-B handshake: the client's `(version, capabilities)`.
    Binary { version: u16, capabilities: u16 },
    /// A JSON Family-F connection: the first deserialized [`Request`] (its
    /// length prefix was already consumed while peeking).
    Json(Request),
}

/// Read the opening handshake. Peeks the leading 4 bytes: the binary-magic path
/// reads the rest of the binary `Hello` (`version: u16, capabilities: u16`, both
/// big-endian); otherwise the 4 bytes are a JSON frame length and the first
/// [`Request`] is deserialized. Surfaces `UnexpectedEof` verbatim so a peer that
/// connects and hangs up is a clean disconnect.
pub fn read_handshake<R: Read>(r: &mut R) -> io::Result<Handshake> {
    let mut first = [0u8; 4];
    r.read_exact(&mut first)?;
    if first == RB_HELLO_MAGIC_BYTES {
        let mut rest = [0u8; 4];
        r.read_exact(&mut rest)?;
        Ok(Handshake::Binary {
            version: u16::from_be_bytes([rest[0], rest[1]]),
            capabilities: u16::from_be_bytes([rest[2], rest[3]]),
        })
    } else {
        let len = u32::from_le_bytes(first) as usize;
        if len > MAX_CONTROL_FRAME {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "control frame exceeds limit",
            ));
        }
        let mut buf = vec![0u8; len];
        r.read_exact(&mut buf)?;
        serde_json::from_slice(&buf)
            .map(Handshake::Json)
            .map_err(json_err)
    }
}

/// Write the binary `Hello` reply a cb-dos client expects: the 4 magic bytes
/// (echoed as an ack), then `version: u16` and `capabilities: u16`, both
/// big-endian. 8 bytes total; flushed. The mirror of the binary arm of
/// [`read_handshake`].
pub fn write_binary_hello<W: Write>(w: &mut W, version: u16, capabilities: u16) -> io::Result<()> {
    let mut buf = [0u8; 8];
    buf[0..4].copy_from_slice(&RB_HELLO_MAGIC_BYTES);
    buf[4..6].copy_from_slice(&version.to_be_bytes());
    buf[6..8].copy_from_slice(&capabilities.to_be_bytes());
    w.write_all(&buf)?;
    w.flush()
}

// ---------------------------------------------------------------------------
// Family-B chunk PUT (cb-dos backup → host `.cbk`) — phase 7b
// ---------------------------------------------------------------------------
//
// After the binary handshake a Family-B client either disconnects (a bare
// hello-and-quit probe like `NETHELLO` → EOF) or streams a **chunk PUT**: an
// ordered sequence of logical members (`metadata.json`, `mbr.bin`,
// `partition-N.gz`, …), each a run of chunks, that the daemon assembles into a
// frozen `.cbk` container (`docs/cb_dos_network_and_state.md` §2). The on-wire
// chunk shape mirrors §2a/§2d: a member is one or more spans, each span a
// payload (a verbatim gzip member, or a raw file the host gzip-wraps when
// packing) with a CRC32 the daemon re-checks. Stop-and-go: the daemon acks each
// chunk after the bytes are durable, so the client never outruns the assembler.

/// Magic leading a chunk-PUT request (`b"RBKP"`). Sent after the handshake; it
/// lets the daemon tell a real PUT from a hello-only client (EOF) or a future
/// op, mirroring how the handshake magic disambiguates the connection itself.
pub const PUT_MAGIC: u32 = 0x5242_4B50; // "RBKP"

/// Magic leading a **GET** request (`b"RBKG"`) — restore over the wire (7e). The
/// client pulls a `.cbk`'s members back to rebuild a disk; the daemon serves each
/// member's bytes from the container it holds.
pub const GET_MAGIC: u32 = 0x5242_4B47; // "RBKG"

/// Magic leading each member descriptor inside a PUT (`b"RBKM"`).
pub const MEMBER_MAGIC: u32 = 0x5242_4B4D; // "RBKM"

/// Per-chunk stop-and-go acknowledgement bytes (daemon → client).
pub const PUT_ACK: u8 = 0x06; // ASCII ACK — chunk durable, send the next
pub const PUT_NAK: u8 = 0x15; // ASCII NAK — CRC/format error, abort

/// Largest single PUT chunk payload the daemon buffers/streams. A member is one
/// or more chunks of at most this (the §2c span granularity); 4 MiB matches the
/// bulk-stream cap.
pub const MAX_PUT_CHUNK: u32 = MAX_CHUNK as u32;

/// Cap on a wire string (container / member name). Folder-relative file names
/// are short; this just bounds a hostile length prefix.
const MAX_PUT_NAME: usize = 1024;

/// A chunk-PUT request header: the container base name (→ `<name>.cbk` on the
/// daemon), a cheap **source fingerprint** (§4 — geometry + ptable + allocation
/// CRC; the daemon uses it to decide whether a reconnect may *resume* a prior
/// partial transfer for the same `name`, or must start fresh), and how many
/// logical members follow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutHeader {
    pub name: String,
    pub fingerprint: u32,
    pub member_count: u16,
    /// The client requested an **incremental** backup (`/INCREMENTAL`): if the
    /// daemon holds a prior `NAME.cbk` whose recorded fingerprint equals this
    /// one, it may tell the client to skip the whole transfer (§5b whole-disk
    /// identity gate; the skip bit in the resume-map reply). Opt-in, so a
    /// fingerprint false-negative (§4c) never silently drops a real change.
    pub incremental: bool,
}

/// PUT-header flag bits (the trailing flags byte). Bit 0 = incremental requested.
pub const PUT_FLAG_INCREMENTAL: u8 = 0x01;
/// Resume-map reply flag bits (the byte after `RBKR`). Bit 0 = skip the whole
/// transfer — the prior `NAME.cbk` is unchanged and stands.
pub const RESUME_FLAG_SKIP: u8 = 0x01;

/// Magic leading the daemon's resume-map reply (`b"RBKR"`), sent right after the
/// PUT header. It tells the client, per member it already holds bytes for, how
/// many chunks are durably committed — so the client skips those and resumes at
/// the source offset for the next chunk (§3). An empty map means a fresh start.
pub const RESUME_MAGIC: u32 = 0x5242_4B52; // "RBKR"

/// One entry in the resume map: a member's folder-relative name and how many of
/// its chunks the daemon has durably committed (the client resumes at chunk
/// `committed_chunks`, source offset `committed_chunks · span`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeEntry {
    pub name: String,
    pub committed_chunks: u32,
}

/// One member descriptor inside a PUT: its folder-relative file name, its kind
/// (0 = a verbatim gzip member like `partition-N.gz`; 1 = a raw file the host
/// gzip-wraps when packing, like `metadata.json`/`mbr.bin`), and the chunk
/// count. `kind` is advisory — the daemon re-derives the real `.cbk` member kind
/// from the file name when packing (matching the desktop packer) — but it's
/// carried so a future streaming receiver can frame chunks without a directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberHeader {
    pub kind: u8,
    pub name: String,
    pub chunk_count: u32,
}

/// One chunk header inside a member: the uncompressed span offset, the payload
/// byte length, and the CRC32 of the payload (the daemon re-checks it — §2c's
/// "each member self-verifies"). The §2a/§2d magic + version + logical_id are
/// implied by the enclosing member framing, so they're omitted on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkHeader {
    pub src_offset: u64,
    pub len: u32,
    pub crc32: u32,
}

fn read_u16_be<R: Read>(r: &mut R) -> io::Result<u16> {
    let mut b = [0u8; 2];
    r.read_exact(&mut b)?;
    Ok(u16::from_be_bytes(b))
}
fn read_u32_be<R: Read>(r: &mut R) -> io::Result<u32> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_be_bytes(b))
}
fn read_u64_be<R: Read>(r: &mut R) -> io::Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok(u64::from_be_bytes(b))
}

/// Read a `u16`-length-prefixed UTF-8 string (the wire form for names).
fn read_short_string<R: Read>(r: &mut R) -> io::Result<String> {
    let len = read_u16_be(r)? as usize;
    if len > MAX_PUT_NAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PUT string exceeds length limit",
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    String::from_utf8(buf)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "PUT name not UTF-8"))
}

/// Write a `u16`-length-prefixed UTF-8 string.
fn write_short_string<W: Write>(w: &mut W, s: &str) -> io::Result<()> {
    let bytes = s.as_bytes();
    let len = u16::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "PUT name too long"))?;
    w.write_all(&len.to_be_bytes())?;
    w.write_all(bytes)
}

/// A Family-B operation following the handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FamilyBOp {
    /// `RBKP` — a chunk PUT (backup over the wire).
    Put(PutHeader),
    /// `RBKG` — a GET (restore over the wire): pull container `name`'s members.
    Get { name: String },
}

/// Read the opening frame of a Family-B session after the handshake. Returns
/// `Ok(None)` when the peer hung up first (a bare hello-then-disconnect, e.g.
/// `NETHELLO`), `Ok(Some(op))` for a PUT or GET, or an error for an unknown
/// leading magic.
pub fn read_family_b_op<R: Read>(r: &mut R) -> io::Result<Option<FamilyBOp>> {
    let mut magic = [0u8; 4];
    match r.read_exact(&mut magic) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    match u32::from_be_bytes(magic) {
        PUT_MAGIC => {
            let name = read_short_string(r)?;
            let fingerprint = read_u32_be(r)?;
            let member_count = read_u16_be(r)?;
            let mut flags = [0u8; 1];
            r.read_exact(&mut flags)?;
            Ok(Some(FamilyBOp::Put(PutHeader {
                name,
                fingerprint,
                member_count,
                incremental: (flags[0] & PUT_FLAG_INCREMENTAL) != 0,
            })))
        }
        GET_MAGIC => {
            let name = read_short_string(r)?;
            Ok(Some(FamilyBOp::Get { name }))
        }
        m => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected Family-B op magic {m:#010x}"),
        )),
    }
}

/// Write a GET request (client side): the `RBKG` magic + container base name.
pub fn write_get_request<W: Write>(w: &mut W, name: &str) -> io::Result<()> {
    w.write_all(&GET_MAGIC.to_be_bytes())?;
    write_short_string(w, name)?;
    w.flush()
}

/// Write the GET-open reply (daemon side): a status byte (0 = the container
/// opened) then, on success, the member-name list so the client can confirm what
/// it'll pull. Flushed.
pub fn write_get_open_reply<W: Write>(w: &mut W, names: Option<&[String]>) -> io::Result<()> {
    match names {
        None => w.write_all(&[1u8])?, // error: no such container / unreadable
        Some(names) => {
            w.write_all(&[0u8])?;
            let count = u16::try_from(names.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "too many members"))?;
            w.write_all(&count.to_be_bytes())?;
            for n in names {
                write_short_string(w, n)?;
            }
        }
    }
    w.flush()
}

/// Read the GET-open reply (client side): `Ok(None)` on an error status, else the
/// member-name list.
pub fn read_get_open_reply<R: Read>(r: &mut R) -> io::Result<Option<Vec<String>>> {
    let mut status = [0u8; 1];
    r.read_exact(&mut status)?;
    if status[0] != 0 {
        return Ok(None);
    }
    let count = read_u16_be(r)? as usize;
    let mut names = Vec::with_capacity(count);
    for _ in 0..count {
        names.push(read_short_string(r)?);
    }
    Ok(Some(names))
}

/// Write a member-fetch request inside a GET (client side): the member name, or
/// an empty name to signal "done, close".
pub fn write_member_request<W: Write>(w: &mut W, name: &str) -> io::Result<()> {
    write_short_string(w, name)?;
    w.flush()
}

/// Read a member-fetch request (daemon side): `Ok(None)` when the client sent the
/// empty-name "done" marker.
pub fn read_member_request<R: Read>(r: &mut R) -> io::Result<Option<String>> {
    let name = read_short_string(r)?;
    Ok(if name.is_empty() { None } else { Some(name) })
}

/// Stream a member's bytes (daemon side): a status byte (0 = found), then — on
/// success — the bytes as big-endian length-delimited frames `[u32 n][n bytes]…`
/// terminated by `[u32 0]`. Mirrors the PUT chunk framing's byte order so the DOS
/// client reads everything big-endian.
pub fn write_member_stream<W: Write, R: Read>(
    w: &mut W,
    found: bool,
    mut src: R,
) -> io::Result<()> {
    if !found {
        w.write_all(&[1u8])?;
        return w.flush();
    }
    w.write_all(&[0u8])?;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = src.read(&mut buf)?;
        if n == 0 {
            break;
        }
        w.write_all(&(n as u32).to_be_bytes())?;
        w.write_all(&buf[..n])?;
    }
    w.write_all(&0u32.to_be_bytes())?;
    w.flush()
}

/// Read a member stream's status byte (client side); `Ok(true)` if the member was
/// found and its frames follow.
pub fn read_member_status<R: Read>(r: &mut R) -> io::Result<bool> {
    let mut status = [0u8; 1];
    r.read_exact(&mut status)?;
    Ok(status[0] == 0)
}

/// Write a chunk-PUT request header (client side).
pub fn write_put_header<W: Write>(
    w: &mut W,
    name: &str,
    fingerprint: u32,
    member_count: u16,
    incremental: bool,
) -> io::Result<()> {
    w.write_all(&PUT_MAGIC.to_be_bytes())?;
    write_short_string(w, name)?;
    w.write_all(&fingerprint.to_be_bytes())?;
    w.write_all(&member_count.to_be_bytes())?;
    let flags = if incremental { PUT_FLAG_INCREMENTAL } else { 0 };
    w.write_all(&[flags])?;
    Ok(())
}

/// The daemon's resume-map reply: a `skip` flag (the whole transfer may be
/// elided — the prior `NAME.cbk` is unchanged) plus the per-member resume
/// entries (empty on a fresh start).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResumeReply {
    pub skip: bool,
    pub entries: Vec<ResumeEntry>,
}

/// Write the resume-map reply (daemon side): the `RBKR` magic, a flags byte
/// (`skip`), an entry count, then each `{name, committed_chunks}`. Flushed.
pub fn write_resume_map<W: Write>(
    w: &mut W,
    skip: bool,
    entries: &[ResumeEntry],
) -> io::Result<()> {
    w.write_all(&RESUME_MAGIC.to_be_bytes())?;
    let flags = if skip { RESUME_FLAG_SKIP } else { 0 };
    w.write_all(&[flags])?;
    let count = u16::try_from(entries.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "too many resume entries"))?;
    w.write_all(&count.to_be_bytes())?;
    for e in entries {
        write_short_string(w, &e.name)?;
        w.write_all(&e.committed_chunks.to_be_bytes())?;
    }
    w.flush()
}

/// Read the resume-map reply (client side).
pub fn read_resume_map<R: Read>(r: &mut R) -> io::Result<ResumeReply> {
    let magic = read_u32_be(r)?;
    if magic != RESUME_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("bad resume-map magic {magic:#010x} (expected {RESUME_MAGIC:#010x})"),
        ));
    }
    let mut flags = [0u8; 1];
    r.read_exact(&mut flags)?;
    let count = read_u16_be(r)? as usize;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let name = read_short_string(r)?;
        let committed_chunks = read_u32_be(r)?;
        entries.push(ResumeEntry {
            name,
            committed_chunks,
        });
    }
    Ok(ResumeReply {
        skip: (flags[0] & RESUME_FLAG_SKIP) != 0,
        entries,
    })
}

/// Read one member descriptor (the `RBKM` magic + kind + name + chunk count).
pub fn read_member_header<R: Read>(r: &mut R) -> io::Result<MemberHeader> {
    let magic = read_u32_be(r)?;
    if magic != MEMBER_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("bad member magic {magic:#010x} (expected {MEMBER_MAGIC:#010x})"),
        ));
    }
    let mut kind = [0u8; 1];
    r.read_exact(&mut kind)?;
    let name = read_short_string(r)?;
    let chunk_count = read_u32_be(r)?;
    Ok(MemberHeader {
        kind: kind[0],
        name,
        chunk_count,
    })
}

/// Write one member descriptor (client side).
pub fn write_member_header<W: Write>(
    w: &mut W,
    kind: u8,
    name: &str,
    chunk_count: u32,
) -> io::Result<()> {
    w.write_all(&MEMBER_MAGIC.to_be_bytes())?;
    w.write_all(&[kind])?;
    write_short_string(w, name)?;
    w.write_all(&chunk_count.to_be_bytes())?;
    Ok(())
}

/// Read one chunk header (`src_offset` + `len` + `crc32`). The payload follows
/// immediately as `len` raw bytes.
pub fn read_chunk_header<R: Read>(r: &mut R) -> io::Result<ChunkHeader> {
    let src_offset = read_u64_be(r)?;
    let len = read_u32_be(r)?;
    let crc32 = read_u32_be(r)?;
    Ok(ChunkHeader {
        src_offset,
        len,
        crc32,
    })
}

/// Write one chunk header (client side). The caller streams the `len`-byte
/// payload right after.
pub fn write_chunk_header<W: Write>(w: &mut W, hdr: &ChunkHeader) -> io::Result<()> {
    w.write_all(&hdr.src_offset.to_be_bytes())?;
    w.write_all(&hdr.len.to_be_bytes())?;
    w.write_all(&hdr.crc32.to_be_bytes())?;
    Ok(())
}

/// Send the per-chunk acknowledgement (daemon side); `true` → [`PUT_ACK`].
pub fn write_put_ack<W: Write>(w: &mut W, ok: bool) -> io::Result<()> {
    w.write_all(&[if ok { PUT_ACK } else { PUT_NAK }])?;
    w.flush()
}

/// Read a per-chunk acknowledgement (client side); `Ok(true)` on [`PUT_ACK`].
pub fn read_put_ack<R: Read>(r: &mut R) -> io::Result<bool> {
    let mut b = [0u8; 1];
    r.read_exact(&mut b)?;
    Ok(b[0] == PUT_ACK)
}

/// Send the final PUT result (daemon side): a status byte (0 = ok) and the
/// written container's byte size.
pub fn write_put_result<W: Write>(w: &mut W, status: u8, cbk_size: u64) -> io::Result<()> {
    w.write_all(&[status])?;
    w.write_all(&cbk_size.to_be_bytes())?;
    w.flush()
}

/// Read the final PUT result (client side): `(status, cbk_size)`.
pub fn read_put_result<R: Read>(r: &mut R) -> io::Result<(u8, u64)> {
    let mut status = [0u8; 1];
    r.read_exact(&mut status)?;
    let cbk_size = read_u64_be(r)?;
    Ok((status[0], cbk_size))
}

// ---------------------------------------------------------------------------
// Framing — bulk chunk stream
// ---------------------------------------------------------------------------

/// Adapts a writer into a length-delimited chunk stream. Each `write` becomes
/// one `[u32 le len][bytes]` frame; [`ChunkWriter::finish`] writes the
/// terminating `[u32 0]`. Used to stream a file body after `FileBegin`.
pub struct ChunkWriter<'a, W: Write> {
    inner: &'a mut W,
}

impl<'a, W: Write> ChunkWriter<'a, W> {
    pub fn new(inner: &'a mut W) -> Self {
        Self { inner }
    }

    /// Emit the zero-length terminator and flush.
    pub fn finish(self) -> io::Result<()> {
        self.inner.write_all(&0u32.to_le_bytes())?;
        self.inner.flush()
    }
}

impl<W: Write> Write for ChunkWriter<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        // Cap one frame; `write_all` loops on the short return for the rest.
        let n = buf.len().min(MAX_CHUNK);
        self.inner.write_all(&(n as u32).to_le_bytes())?;
        self.inner.write_all(&buf[..n])?;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// A sink that keeps the first `cap` bytes and counts the rest, so a stream
/// that must be drained for framing cannot grow memory without bound.
pub struct CappedSink {
    pub buf: Vec<u8>,
    cap: usize,
    pub dropped: u64,
}

impl CappedSink {
    pub fn new(cap: usize) -> Self {
        Self {
            buf: Vec::new(),
            cap,
            dropped: 0,
        }
    }
}

impl Write for CappedSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let room = self.cap.saturating_sub(self.buf.len());
        let keep = data.len().min(room);
        self.buf.extend_from_slice(&data[..keep]);
        self.dropped += (data.len() - keep) as u64;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Read a chunk stream (written by [`ChunkWriter`]) into `sink` until the
/// zero-length terminator. Returns the total byte count.
pub fn read_chunks<R: Read, W: Write + ?Sized>(r: &mut R, sink: &mut W) -> io::Result<u64> {
    let mut total = 0u64;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let mut len_bytes = [0u8; 4];
        r.read_exact(&mut len_bytes)?;
        let n = u32::from_le_bytes(len_bytes) as usize;
        if n == 0 {
            break;
        }
        if n > MAX_CHUNK {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "chunk exceeds limit",
            ));
        }
        if n > buf.len() {
            buf.resize(n, 0);
        }
        r.read_exact(&mut buf[..n])?;
        sink.write_all(&buf[..n])?;
        total += n as u64;
    }
    Ok(total)
}

// ---------------------------------------------------------------------------
// rb:// reference parsing (client side)
// ---------------------------------------------------------------------------

/// A parsed `rb://host[:port]/path` reference (the image path on the daemon,
/// relative to its serve root). The `IMG@N` partition selector is parsed
/// separately by [`crate::cli::img_at::ImageRef`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRef {
    pub host: String,
    pub port: u16,
    /// Image path on the daemon, leading `/` retained (relative to serve root).
    pub path: String,
}

impl RemoteRef {
    /// Parse `rb://host[:port]/path`. Returns `None` when `s` is not an
    /// `rb://` reference, so callers fall through to the local path.
    ///
    /// Tolerates a collapsed `rb:/` (a single slash) in case a `PathBuf`
    /// round-trip ate one — clap parses the ref into an `ImageRef { path:
    /// PathBuf, .. }` before we see it.
    pub fn parse(s: &str) -> Option<RemoteRef> {
        let rest = s.strip_prefix("rb://").or_else(|| s.strip_prefix("rb:/"))?;
        // Authority runs up to the first '/'; the rest (with that '/') is the path.
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, "/"),
        };
        if authority.is_empty() {
            return None;
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) => (h, p.parse().ok()?),
            None => (authority, DEFAULT_PORT),
        };
        if host.is_empty() {
            return None;
        }
        Some(RemoteRef {
            host: host.to_string(),
            port,
            path: path.to_string(),
        })
    }

    /// `host:port`, ready for [`std::net::TcpStream::connect`].
    pub fn addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Metadata is additive: a peer from before [`CAP_METADATA`] still reads every frame, and
    /// its own frames read here as carrying none.
    #[test]
    fn metadata_frames_read_across_versions() {
        #[derive(Deserialize)]
        struct OldEntry {
            name: String,
            type_code: Option<[u8; 4]>,
            symlink_target: Option<String>,
            #[serde(default)]
            resource_fork_size: Option<u64>,
        }
        let mut e = disk_core::entry::FileEntry::new_file("A".into(), "/A".into(), 1, 0);
        e.mode = Some(0o100755);
        e.mac_dates = Some((1, 2, 3));
        let json = serde_json::to_string(&WireEntry::from_entry(&e)).unwrap();
        assert!(!json.contains("null"), "{json}");
        let old: OldEntry = serde_json::from_str(&json).unwrap();
        assert_eq!(old.name, "A");
        assert!(old.type_code.is_none() && old.symlink_target.is_none());
        assert!(old.resource_fork_size.is_none());

        #[derive(Deserialize)]
        enum OldRequest {
            StageMkdir {
                session: u64,
                parent: String,
                name: String,
            },
        }
        let mkdir = Request::StageMkdir {
            session: 7,
            parent: "/".into(),
            name: "D".into(),
            meta: WireMeta::for_copy(Some(&e), None),
        };
        let json = serde_json::to_string(&mkdir).unwrap();
        let OldRequest::StageMkdir {
            session,
            parent,
            name,
        } = serde_json::from_str(&json).unwrap();
        assert_eq!((session, parent.as_str(), name.as_str()), (7, "/", "D"));

        let from_old = r#"{"StageUpload":{"session":1,"dest_parent":"/","name":"A","size":1,
            "force":false,"type_code":null,"creator_code":null}}"#;
        let req: Request = serde_json::from_str(from_old).unwrap();
        assert!(matches!(req, Request::StageUpload { meta: None, .. }));
    }

    /// The PUT header's incremental flag round-trips (7h): write → read_family_b_op.
    #[test]
    fn put_header_incremental_flag_round_trips() {
        for incremental in [false, true] {
            let mut buf = Vec::new();
            write_put_header(&mut buf, "MYDISK", 0xDEAD_BEEF, 3, incremental).unwrap();
            let op = read_family_b_op(&mut &buf[..]).unwrap().unwrap();
            match op {
                FamilyBOp::Put(h) => {
                    assert_eq!(h.name, "MYDISK");
                    assert_eq!(h.fingerprint, 0xDEAD_BEEF);
                    assert_eq!(h.member_count, 3);
                    assert_eq!(h.incremental, incremental);
                }
                _ => panic!("expected a PUT op"),
            }
        }
    }

    fn sample_toc() -> WireToc {
        WireToc {
            first_track: 1,
            last_track: 2,
            tracks: vec![
                WireTrack {
                    number: 1,
                    start_lba: 0,
                    start_msf: (0, 2, 0),
                    is_audio: false,
                },
                WireTrack {
                    number: 2,
                    start_lba: 15000,
                    start_msf: (3, 22, 0),
                    is_audio: true,
                },
            ],
            leadout_lba: 45000,
        }
    }

    /// Optical-tier requests/responses + DTOs round-trip through serde_json.
    /// (`Request`/`Response` don't derive `PartialEq`, so compare Debug strings.)
    #[test]
    fn optical_protocol_round_trips() {
        let reqs = vec![
            Request::ListOpticalDrives,
            Request::OpenOptical {
                path: "/dev/sr0".into(),
                retry: WireRetryConfig {
                    max_attempts: 4,
                    initial_backoff_ms: 20,
                    max_backoff_ms: 300,
                    reduce_chunk_on_retry: true,
                    min_sectors_per_read: 1,
                },
            },
            Request::ReadToc { handle: 7 },
            Request::ReadOpticalSectors {
                handle: 7,
                lba: 16,
                count: 128,
                mode: WireSectorMode::DataRaw,
            },
            Request::EjectOptical { handle: 7 },
            Request::CloseOptical { handle: 7 },
        ];
        for r in &reqs {
            let s = serde_json::to_string(r).unwrap();
            let back: Request = serde_json::from_str(&s).unwrap();
            assert_eq!(format!("{r:?}"), format!("{back:?}"));
        }

        let resps = vec![
            Response::OpticalOpened { handle: 7 },
            Response::Toc { toc: sample_toc() },
            Response::OpticalDrives {
                drives: vec![WireOpticalDrive {
                    device_path: "/dev/sr0".into(),
                    display_name: "TSSTcorp CD/DVDW".into(),
                    has_audio_cd: false,
                }],
            },
        ];
        for r in &resps {
            let s = serde_json::to_string(r).unwrap();
            let back: Response = serde_json::from_str(&s).unwrap();
            assert_eq!(format!("{r:?}"), format!("{back:?}"));
        }

        assert_eq!(WireSectorMode::DataCooked.sector_size(), 2048);
        assert_eq!(WireSectorMode::DataRaw.sector_size(), 2352);
        assert_eq!(WireSectorMode::Audio.sector_size(), 2352);
    }

    /// The DTOs convert to the real `cd-da-reader` types and back losslessly.
    #[cfg(feature = "optical")]
    #[test]
    fn optical_dtos_convert_to_cd_da_reader() {
        let wire = sample_toc();
        let native: cd_da_reader::Toc = (&wire).into();
        let back: WireToc = (&native).into();
        assert_eq!(format!("{wire:?}"), format!("{back:?}"));

        for m in [
            WireSectorMode::Audio,
            WireSectorMode::DataCooked,
            WireSectorMode::DataRaw,
        ] {
            let native: cd_da_reader::SectorReadFormat = m.into();
            let back: WireSectorMode = native.into();
            assert_eq!(m, back);
        }

        // RetryConfig is one-way now (its fields are private in 1.0, so there is
        // no read-back conversion). Verify the wire values land in the rebuilt
        // native config via its Debug output.
        let retry = WireRetryConfig {
            max_attempts: 3,
            initial_backoff_ms: 10,
            max_backoff_ms: 200,
            reduce_chunk_on_retry: false,
            min_sectors_per_read: 2,
        };
        let native: cd_da_reader::RetryConfig = (&retry).into();
        let dbg = format!("{native:?}");
        assert!(dbg.contains("max_attempts: 3"), "{dbg}");
        assert!(dbg.contains("10ms"), "{dbg}");
        assert!(dbg.contains("200ms"), "{dbg}");
        assert!(dbg.contains("reduce_chunk_on_retry: false"), "{dbg}");
        assert!(dbg.contains("min_sectors_per_read: 2"), "{dbg}");
    }

    /// The resume-map reply's skip flag + entries round-trip (7h).
    #[test]
    fn resume_map_skip_flag_round_trips() {
        // skip set, no entries (the whole-disk skip reply).
        let mut buf = Vec::new();
        write_resume_map(&mut buf, true, &[]).unwrap();
        let reply = read_resume_map(&mut &buf[..]).unwrap();
        assert!(reply.skip);
        assert!(reply.entries.is_empty());

        // skip clear, with entries (the normal resume reply).
        let entries = vec![ResumeEntry {
            name: "partition-0.gz".into(),
            committed_chunks: 2,
        }];
        let mut buf = Vec::new();
        write_resume_map(&mut buf, false, &entries).unwrap();
        let reply = read_resume_map(&mut &buf[..]).unwrap();
        assert!(!reply.skip);
        assert_eq!(reply.entries, entries);
    }

    #[test]
    fn parses_host_port_path() {
        let r = RemoteRef::parse("rb://mister:7341/games/dos.img").unwrap();
        assert_eq!(r.host, "mister");
        assert_eq!(r.port, 7341);
        assert_eq!(r.path, "/games/dos.img");
        assert_eq!(r.addr(), "mister:7341");
    }

    #[test]
    fn default_port_when_omitted() {
        let r = RemoteRef::parse("rb://192.168.1.5/d.img").unwrap();
        assert_eq!(r.host, "192.168.1.5");
        assert_eq!(r.port, DEFAULT_PORT);
        assert_eq!(r.path, "/d.img");
    }

    #[test]
    fn bare_host_lists_root() {
        let r = RemoteRef::parse("rb://host").unwrap();
        assert_eq!(r.path, "/");
    }

    #[test]
    fn tolerates_collapsed_double_slash() {
        // A PathBuf round-trip *shouldn't* collapse `//`, but be defensive.
        let r = RemoteRef::parse("rb:/host:9/x.img").unwrap();
        assert_eq!(r.host, "host");
        assert_eq!(r.port, 9);
        assert_eq!(r.path, "/x.img");
    }

    #[test]
    fn non_remote_is_none() {
        assert!(RemoteRef::parse("/local/disk.img").is_none());
        assert!(RemoteRef::parse("disk.img").is_none());
        assert!(RemoteRef::parse(r"C:\disk.img").is_none());
    }

    #[test]
    fn image_ref_preserves_rb_url() {
        // The whole client wiring relies on clap's ImageRef keeping the rb://
        // string intact through its PathBuf (and on `@N` still splitting).
        let r = crate::cli::img_at::ImageRef::parse("rb://mister:7341/d.img@2").unwrap();
        assert_eq!(r.partition, Some(2u32.into()));
        let s = r.path.to_string_lossy();
        assert_eq!(s, "rb://mister:7341/d.img");
        assert_eq!(RemoteRef::parse(&s).unwrap().path, "/d.img");
    }
}
