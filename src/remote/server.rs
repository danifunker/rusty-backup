//! The `rb-cli serve` daemon — Family F (Phase 0 read + Phase 1 write).
//!
//! Blocking, thread-per-connection (`std::net`, no async runtime — matches the
//! repo's `std::thread` idiom and keeps the slim build lean). Each connection
//! owns its own handle + session tables, so no shared state / locking is needed.
//!
//! The daemon runs **the exact same pipeline the local CLI runs** — for reads
//! `resolve_partition_streaming_forced_inside` → `open_filesystem` →
//! `list_directory` / `write_file_to`; for writes `resolve_partition_rw_forced`
//! → `open_editable_filesystem` → `create_file` / `create_directory` →
//! `sync_metadata` → commit — so a remote operation behaves identically to a
//! local one. The client never sees raw blocks; it browses, reads, and stages
//! edits at the operation level (plan §2.2 / §2.4).
//!
//! **Phase 1 stage→apply.** A write session (bound to a destination image)
//! accumulates staged edits — uploaded host files land in a per-session staging
//! dir, directory creations queue as records — and `Apply` opens the image
//! editable **once** and replays them, mirroring Commander's `EditQueue` (plan
//! §2.4 / §6). Staging blobs and the queue live for the session's lifetime and
//! are dropped on `CloseSession` / disconnect. (Phase-1 caveat: `Apply` writes
//! to the live image like the local CLI does — a true atomic batch / recoverable
//! queue is a later refinement.)

use anyhow::{anyhow, bail, Context, Result};
use std::collections::HashMap;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::cli::verbs::ls::resolve_path;
use crate::model::copy_meta;
use crate::model::edit_queue::PreservedDates;
use crate::remote::protocol::{
    read_chunk_header, read_chunks, read_control, read_family_b_op, read_handshake,
    read_member_header, read_member_request, write_binary_hello, write_control,
    write_get_open_reply, write_member_stream, write_put_ack, write_put_result, write_resume_map,
    ChunkWriter, FamilyBOp, Handshake, PutHeader, Request, Response, ResumeEntry, WireEntry,
    WireKind, WireMeta, CAP_FAMILY_B, CAP_FAMILY_F, FAMILY_B_MIN_VERSION, MAX_PUT_CHUNK,
    PROTOCOL_VERSION, RB_HELLO_MAGIC,
};
use disk_core::entry::FileEntry;
use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};

/// A block-tier handle: a host image file (or raw device) kept open for ranged
/// reads — and, when `writable`, in-place ranged writes (remote editing). The
/// stored `size` is the byte length captured at open: `metadata().len()` for a
/// regular file, the ioctl size for a device (whose `metadata().len()` is 0).
struct BlockHandle {
    file: std::fs::File,
    size: u64,
    writable: bool,
    /// A device target's unmount claim and volume locks, held as long as the handle (RMT-011).
    _locks: Option<crate::os::DeviceWriteHandle>,
    /// A writable handle's hold on its target, so another connection can't write it (RMT-013).
    _claim: Option<Claim>,
}

/// Each connection's (and each PUT's) id, for [`Claim`]; `usize`, as 32-bit PowerPC has no 64-bit atomics.
static NEXT_HOLDER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);

/// Targets held daemon-wide: (key, holder, count). Keepalive drops a vanished peer's
/// connection, so its holds go with it in about two minutes (RMT-006).
static CLAIMS: std::sync::Mutex<Vec<(String, u64, usize)>> = std::sync::Mutex::new(Vec::new());

/// A hold on one key; the same holder may take it again (a reopen), anyone else is refused.
struct Claim {
    key: String,
}

impl Claim {
    fn take(key: String, holder: u64) -> Option<Claim> {
        let mut held = CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        match held.iter_mut().find(|(k, _, _)| *k == key) {
            Some((_, h, n)) if *h == holder => *n += 1,
            Some(_) => return None,
            None => held.push((key.clone(), holder, 1)),
        }
        Some(Claim { key })
    }

    /// [`Claim::take`], waiting up to `patience` for another holder to let go.
    fn take_waiting(key: String, holder: u64, patience: std::time::Duration) -> Option<Claim> {
        let until = std::time::Instant::now() + patience;
        loop {
            if let Some(claim) = Claim::take(key.clone(), holder) {
                return Some(claim);
            }
            if std::time::Instant::now() >= until {
                return None;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}

/// How long a PUT waits for an earlier one of the same name, whose connection was just dropped
/// and is still winding down, before it is refused.
const PUT_CLAIM_PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);

impl Drop for Claim {
    fn drop(&mut self) {
        let mut held = CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(at) = held.iter().position(|(k, _, _)| *k == self.key) {
            held[at].2 -= 1;
            if held[at].2 == 0 {
                held.remove(at);
            }
        }
    }
}

/// Hold `target` for writing by `holder`, or say who has it.
fn claim_write(target: &Path, holder: u64) -> Result<Claim> {
    // The real path when it exists, so `DISK.IMG` and `disk.img` agree on a case-folding host.
    let real = std::fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf());
    Claim::take(format!("write:{}", real.display()), holder).ok_or_else(|| {
        anyhow!(
            "{} is open for writing by another connection; a dropped one lets go within a few \
             minutes",
            target.display()
        )
    })
}

/// Open handles and sessions one connection may hold at once (RMT-016); generous, as a
/// client's skipped closes (a busy shared connection at drop) count until it disconnects.
const MAX_OPEN_PER_CONNECTION: usize = 1024;

/// Daemon configuration (from the `serve` verb).
pub struct ServeConfig {
    /// Bind address, e.g. `0.0.0.0:7341`.
    pub bind: String,
    /// Root directory images are served from; every opened path is sandboxed
    /// under it.
    pub root: PathBuf,
    /// Where per-session upload staging blobs live. `None` uses the system temp
    /// dir. On a MiSTer this should point at a roomy writable mount, never tmpfs
    /// (plan §6) — multi-hundred-MB uploads would OOM `/tmp`.
    pub staging_dir: Option<PathBuf>,
    /// When false the daemon serves reads only: every write entry point
    /// (`OpenSession`, `OpenBlockRw`, `OpenWriteTarget`, `MkdirHost`,
    /// `WriteHostFile`) is refused with an error, so a client can browse and copy
    /// *out* but never modify the host. Defaults to true (`rb-cli serve
    /// --read-only` flips it).
    pub writable: bool,
}

/// One staged edit awaiting `Apply` (the relocated `StagedEdit`, plan §2.4).
enum StagedEdit {
    AddFile {
        dest_parent: String,
        name: String,
        blob: PathBuf,
        size: u64,
        force: bool,
        /// Raw 4-byte Mac OSType type/creator written verbatim on apply, so a
        /// remote copy preserves high-bit codes. A host `StageUpload`'s text
        /// `--type` is encoded to bytes when staged.
        type_code: Option<[u8; 4]>,
        creator_code: Option<[u8; 4]>,
        /// Staged Mac resource fork, written after the data fork on apply.
        /// `None` for a data-only file.
        fork_blob: Option<PathBuf>,
        /// The copied entry's metadata; a date it lacks is not kept.
        source: Option<Box<FileEntry>>,
    },
    Mkdir {
        parent: String,
        name: String,
        source: Option<Box<FileEntry>>,
    },
    Delete {
        parent: String,
        name: String,
        recursive: bool,
    },
}

/// The source entry an upload or new folder describes, as a local copy would have it.
fn wire_source(name: &str, meta: Option<Box<WireMeta>>) -> Option<Box<FileEntry>> {
    meta.map(|m| {
        let mut e = FileEntry::new_file(name.to_string(), String::new(), 0, 0);
        m.onto(&mut e);
        Box::new(e)
    })
}

/// A write session: the destination image + a queue of staged edits + the
/// staging dir holding uploaded blobs (cleaned when the session is dropped).
struct Session {
    image_path: PathBuf,
    partition: Option<crate::cli::img_at::PartSelector>,
    staging: tempfile::TempDir,
    edits: Vec<StagedEdit>,
    blob_seq: u64,
}

/// Bind and run the accept loop forever (until the process is killed).
pub fn serve(cfg: ServeConfig) -> Result<()> {
    let root = cfg
        .root
        .canonicalize()
        .with_context(|| format!("serve root {:?}", cfg.root))?;
    let listener = TcpListener::bind(&cfg.bind).with_context(|| format!("binding {}", cfg.bind))?;
    let bound = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| cfg.bind.clone());
    // Status to stderr; keeps stdout clean for anything scripted.
    eprintln!(
        "rb-cli serve: listening on {bound} (root {})",
        root.display()
    );
    eprintln!(
        "rb-cli serve: Family F {} (stage->apply). Ctrl-C to stop.",
        if cfg.writable {
            "read+write"
        } else {
            "read-only"
        }
    );
    serve_on(listener, root, cfg.staging_dir, cfg.writable)
}

/// Run the accept loop on an already-bound listener. `root` must already be
/// canonicalized (the sandbox check compares paths against it). `writable` gates
/// every write entry point (see [`ServeConfig::writable`]). Blocks until the
/// process exits. Exposed so integration tests can bind a port-0 listener and
/// drive the daemon without guessing a port.
pub fn serve_on(
    listener: TcpListener,
    root: PathBuf,
    staging_dir: Option<PathBuf>,
    writable: bool,
) -> Result<()> {
    // A peer that connects and stalls holds a thread; past this many the daemon turns new ones away (RMT-006).
    const MAX_CONNECTIONS: usize = 32;
    let live = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                use std::sync::atomic::Ordering;
                // A client that vanished is noticed and its thread freed (RMT-006).
                crate::remote::keepalive::enable(&stream);
                if live.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
                    live.fetch_sub(1, Ordering::SeqCst);
                    eprintln!("rb-cli serve: {MAX_CONNECTIONS} connections open; refusing another");
                    continue;
                }
                let live = std::sync::Arc::clone(&live);
                let root = root.clone();
                let staging_dir = staging_dir.clone();
                std::thread::spawn(move || {
                    struct Release(std::sync::Arc<std::sync::atomic::AtomicUsize>);
                    impl Drop for Release {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                    let _release = Release(live);
                    let peer = stream
                        .peer_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_else(|_| "?".into());
                    eprintln!("rb-cli serve: {peer} connected");
                    match handle_conn(stream, &root, staging_dir.as_deref(), writable) {
                        Ok(()) => eprintln!("rb-cli serve: {peer} disconnected"),
                        Err(e) => eprintln!("rb-cli serve: {peer} ended: {e:#}"),
                    }
                });
            }
            Err(e) => eprintln!("rb-cli serve: accept error: {e}"),
        }
    }
    Ok(())
}

/// Handle a binary Family-B client (cb-dos / `CRUSTYBK.EXE`).
///
/// **Phases 7b–7e.** The opening binary `Hello` has already been read; we reply
/// with our version + capabilities, then read the next frame: the peer hangs up
/// (a bare hello-and-quit probe like `NETHELLO` → EOF, a clean close), streams a
/// chunk **PUT** (`backup rb://…` → a `.cbk` on the host, [`receive_put`]), or
/// issues a **GET** (`restore rb://…` → pull a `.cbk`'s members back to rebuild a
/// disk, [`serve_get`]).
fn handle_family_b(
    mut reader: BufReader<TcpStream>,
    mut writer: BufWriter<TcpStream>,
    client_version: u16,
    client_caps: u16,
    root: &Path,
    staging_dir: Option<&Path>,
    writable: bool,
) -> Result<()> {
    eprintln!(
        "rb-cli serve: Family-B client connected (version {client_version}, caps {client_caps:#06x})"
    );
    // The chunk PUT protocol (7b) exists now, so advertise Family B alongside F.
    write_binary_hello(&mut writer, PROTOCOL_VERSION, CAP_FAMILY_F | CAP_FAMILY_B)
        .context("writing Family-B hello reply")?;

    match read_family_b_op(&mut reader).context("reading Family-B op")? {
        // Hello-only client (e.g. NETHELLO): clean disconnect, nothing to do.
        None => Ok(()),
        // A PUT writes a .cbk into the root, so a read-only daemon drops it (RMT-002).
        Some(FamilyBOp::Put(_)) if !writable => {
            eprintln!("rb-cli serve: refusing a Family-B PUT; this daemon is read-only");
            Ok(())
        }
        Some(FamilyBOp::Put(hdr)) => receive_put(&mut reader, &mut writer, root, staging_dir, hdr),
        Some(FamilyBOp::Get { name }) => serve_get(&mut reader, &mut writer, root, &name),
    }
}

/// Serve a GET (restore over the wire): open `<root>/<name>.cbk`, advertise its
/// members, then stream whichever member the client asks for until it sends the
/// done marker. A `partition-N.gz` member is served as its **raw gzip bytes** (the
/// client inflates); a Raw member (`metadata.json`/`mbr.bin`) is served
/// **decompressed** (its original file bytes). Read-only — no resume state.
fn serve_get(
    reader: &mut BufReader<TcpStream>,
    writer: &mut BufWriter<TcpStream>,
    root: &Path,
    name: &str,
) -> Result<()> {
    let cbk = cbk_dest_path(root, name)?;
    let members = match crate::rbformats::cbk::read_cbk_index(&cbk) {
        Ok(m) => m,
        Err(e) => {
            eprintln!(
                "rb-cli serve: GET {name:?} -> cannot open {}: {e:#}",
                cbk.display()
            );
            write_get_open_reply(writer, None)?;
            return Ok(());
        }
    };
    let names: Vec<String> = members.iter().map(|m| m.name.clone()).collect();
    eprintln!(
        "rb-cli serve: GET {name:?} -> serving {} member(s) from {}",
        names.len(),
        cbk.display()
    );
    write_get_open_reply(writer, Some(&names))?;

    while let Some(want) = read_member_request(reader)? {
        match members.iter().find(|m| m.name == want) {
            None => {
                eprintln!("rb-cli serve: GET {name:?} member {want:?} not found");
                write_member_stream(writer, false, std::io::empty())?;
            }
            Some(member) => {
                // A `*.gz` member is sent verbatim (its chunk payloads ARE the gz);
                // any other member is gunzipped to its original file bytes.
                if want.to_ascii_lowercase().ends_with(".gz") {
                    let src = crate::rbformats::cbk::CbkPayloadReader::open(&cbk, member)
                        .with_context(|| format!("opening member {want}"))?;
                    write_member_stream(writer, true, src)?;
                } else {
                    let src = crate::rbformats::cbk::cbk_member_content_reader(&cbk, member)
                        .with_context(|| format!("opening member {want}"))?;
                    write_member_stream(writer, true, src)?;
                }
            }
        }
    }
    Ok(())
}

/// Durable resume state for an in-progress PUT (the ddrescue-mapfile analog,
/// §3). Lives as `journal.json` in the persistent staging dir; rewritten
/// atomically after each chunk's bytes are fsynced (fsync-data-then-record), so
/// a crash can never mark a chunk committed that isn't on disk. Only **Gz**
/// members (partitions) are tracked — Raw members (`mbr.bin`/`metadata.json`)
/// are tiny and re-sent fresh on every (re)connect.
#[derive(Serialize, Deserialize, Default)]
struct ResumeJournal {
    /// The §4 source fingerprint this staging belongs to. A reconnect with a
    /// different fingerprint means a swapped/edited card → discard and restart.
    fingerprint: u32,
    members: Vec<MemberProgress>,
}

#[derive(Serialize, Deserialize, Clone)]
struct MemberProgress {
    name: String,
    total_chunks: u32,
    committed_chunks: u32,
    committed_bytes: u64,
}

impl ResumeJournal {
    fn get(&self, name: &str) -> Option<&MemberProgress> {
        self.members.iter().find(|m| m.name == name)
    }
    fn upsert(&mut self, name: &str, total: u32, committed: u32, bytes: u64) {
        if let Some(m) = self.members.iter_mut().find(|m| m.name == name) {
            m.total_chunks = total;
            m.committed_chunks = committed;
            m.committed_bytes = bytes;
        } else {
            self.members.push(MemberProgress {
                name: name.to_string(),
                total_chunks: total,
                committed_chunks: committed,
                committed_bytes: bytes,
            });
        }
    }
}

fn journal_path(staging: &Path) -> PathBuf {
    staging.join("journal.json")
}

fn load_journal(staging: &Path) -> Option<ResumeJournal> {
    let data = std::fs::read(journal_path(staging)).ok()?;
    serde_json::from_slice(&data).ok()
}

/// Write the journal atomically (write `.tmp`, fsync, rename) so a crash leaves
/// either the old or the new map, never a torn one.
fn save_journal(staging: &Path, j: &ResumeJournal) -> Result<()> {
    let p = journal_path(staging);
    let tmp = staging.join("journal.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec(j)?).context("writing resume journal")?;
    if let Ok(f) = std::fs::File::open(&tmp) {
        f.sync_all().ok();
    }
    std::fs::rename(&tmp, &p).context("committing resume journal")?;
    Ok(())
}

/// The stable, persistent staging dir for a container `name` (so a reconnect
/// finds the partial transfer). The name is already validated as a flat base.
fn staging_path_for(staging_dir: Option<&Path>, name: &str) -> PathBuf {
    let base = staging_dir
        .map(|p| p.to_path_buf())
        .unwrap_or_else(std::env::temp_dir);
    base.join(format!("rb-cbk-{name}"))
}

/// Open a staging member for append, first truncating to `committed_bytes` — so
/// a half-written trailing chunk from a crash (bytes fsynced but the journal not
/// yet updated) is discarded and the client re-sends it. Returns the file seeked
/// to the (new) end.
fn open_staging_for_append(path: &Path, committed_bytes: u64) -> Result<std::fs::File> {
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("opening staging member {}", path.display()))?;
    f.set_len(committed_bytes).with_context(|| {
        format!(
            "truncating staging member {} to last commit",
            path.display()
        )
    })?;
    f.seek(SeekFrom::Start(committed_bytes))?;
    Ok(f)
}

/// Receive a chunk PUT and assemble it into a frozen `.cbk` under the serve root,
/// resumably (§3). A persistent per-container staging dir + `journal.json` is the
/// durable assembly point: each Gz chunk's bytes are fsynced **before** the
/// journal records it committed, and a reconnect (same `name` + fingerprint)
/// truncates each member to its last committed chunk and tells the client where
/// to resume. At finalize the daemon fills each partition's real checksum (it
/// owns the bytes — the rebooted client can't recompute a CRC across a resume),
/// packs with the frozen `pack_folder_to_cbk`, and drops the staging.
fn receive_put(
    reader: &mut BufReader<TcpStream>,
    writer: &mut BufWriter<TcpStream>,
    root: &Path,
    staging_dir: Option<&Path>,
    hdr: PutHeader,
) -> Result<()> {
    let dest = cbk_dest_path(root, &hdr.name)?;
    let staging = staging_path_for(staging_dir, &hdr.name);
    // One PUT per name at a time: two would append into one staging dir (RMT-012).
    let holder = NEXT_HOLDER.fetch_add(1, std::sync::atomic::Ordering::SeqCst) as u64;
    // Case-folded: `FOO` and `foo` share a staging dir on a case-insensitive host.
    let key = format!("put:{}", dest.display()).to_lowercase();
    // A client that reconnects at once after a crash can arrive before the old connection ends.
    let _put = Claim::take_waiting(key, holder, PUT_CLAIM_PATIENCE).ok_or_else(|| {
        anyhow!(
            "a PUT of {:?} is already running; an interrupted one lets go within a few minutes",
            hdr.name
        )
    })?;

    // Incremental whole-disk skip (Phase 7h, §5b): an opt-in client (`/INCREMENTAL`)
    // whose §4 fingerprint equals the prior completed backup's is unchanged — tell
    // it to skip the whole transfer; the prior `.cbk` stands. Opt-in, so a §4c
    // fingerprint false-negative can never silently drop a real change. A partial
    // staging in flight (a crash mid-transfer) blocks the skip — finish it first.
    if hdr.incremental
        && dest.exists()
        && !staging.exists()
        && read_prior_fingerprint(root, &hdr.name) == Some(hdr.fingerprint)
    {
        let cbk_size = std::fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);
        eprintln!(
            "rb-cli serve: PUT {:?} incremental - source unchanged (fingerprint {:#010x}); skipping, prior {} stands ({cbk_size} bytes)",
            hdr.name,
            hdr.fingerprint,
            dest.display()
        );
        write_resume_map(writer, true, &[]).context("writing skip reply")?;
        write_put_result(writer, 0, cbk_size)?;
        return Ok(());
    }

    // Load durable state, or discard it on a fingerprint mismatch (the source
    // disk changed since the partial transfer — splicing would corrupt §4b).
    let mut journal = match load_journal(&staging) {
        Some(j) if j.fingerprint == hdr.fingerprint => {
            eprintln!(
                "rb-cli serve: PUT {:?} resuming (fingerprint {:#010x} matches, {} member(s) in progress)",
                hdr.name,
                hdr.fingerprint,
                j.members.len()
            );
            j
        }
        Some(_) => {
            eprintln!(
                "rb-cli serve: PUT {:?} fingerprint changed - discarding stale staging, starting fresh",
                hdr.name
            );
            std::fs::remove_dir_all(&staging).ok();
            ResumeJournal {
                fingerprint: hdr.fingerprint,
                members: Vec::new(),
            }
        }
        None => ResumeJournal {
            fingerprint: hdr.fingerprint,
            members: Vec::new(),
        },
    };
    std::fs::create_dir_all(&staging)
        .with_context(|| format!("creating PUT staging dir {}", staging.display()))?;

    // Tell the client what's already committed (Gz members only).
    let entries: Vec<ResumeEntry> = journal
        .members
        .iter()
        .map(|m| ResumeEntry {
            name: m.name.clone(),
            committed_chunks: m.committed_chunks,
        })
        .collect();
    write_resume_map(writer, false, &entries).context("writing resume map")?;

    eprintln!(
        "rb-cli serve: PUT {:?} ({} member{}) -> {}",
        hdr.name,
        hdr.member_count,
        if hdr.member_count == 1 { "" } else { "s" },
        dest.display()
    );

    // Test-only fault injection: drop the connection after N Gz chunks are
    // durably committed, to exercise the resume path deterministically. Set
    // `RB_SERVE_TEST_DROP_AFTER_CHUNKS=N`. Never set in production.
    let drop_after: Option<u64> = std::env::var("RB_SERVE_TEST_DROP_AFTER_CHUNKS")
        .ok()
        .and_then(|s| s.parse().ok());
    let mut gz_committed: u64 = 0;

    for mi in 0..hdr.member_count {
        let m =
            read_member_header(reader).with_context(|| format!("reading member {mi} header"))?;
        validate_member_name(&m.name)?;
        let path = staging.join(&m.name);
        let is_gz = m.kind == 0;

        // Resume applies to Gz (partition) members only; Raw members are re-sent
        // fresh each session (cheap), so they always start from chunk 0.
        let prior = if is_gz { journal.get(&m.name) } else { None };
        let committed = prior.map(|p| p.committed_chunks).unwrap_or(0);
        let committed_bytes = prior.map(|p| p.committed_bytes).unwrap_or(0);

        let mut f = open_staging_for_append(&path, committed_bytes)?;
        let mut written = committed_bytes;

        for ci in committed..m.chunk_count {
            let ch = read_chunk_header(reader)
                .with_context(|| format!("reading {} chunk {ci} header", m.name))?;
            if ch.len > MAX_PUT_CHUNK {
                write_put_ack(writer, false).ok();
                bail!(
                    "PUT chunk on {} is {} bytes (over the {MAX_PUT_CHUNK}-byte limit)",
                    m.name,
                    ch.len
                );
            }
            // Stream the payload into the staging file, hashing as we go.
            let mut hasher = crc32fast::Hasher::new();
            let mut remaining = ch.len as usize;
            let mut buf = vec![0u8; 256 * 1024];
            while remaining > 0 {
                let want = remaining.min(buf.len());
                reader
                    .read_exact(&mut buf[..want])
                    .with_context(|| format!("reading {} chunk payload", m.name))?;
                hasher.update(&buf[..want]);
                f.write_all(&buf[..want])
                    .with_context(|| format!("writing staging member {}", m.name))?;
                remaining -= want;
            }
            let got = hasher.finalize();
            if got != ch.crc32 {
                write_put_ack(writer, false).ok();
                bail!(
                    "PUT chunk CRC mismatch on {} (wire {:#010x} != computed {got:#010x})",
                    m.name,
                    ch.crc32
                );
            }
            written += ch.len as u64;
            // fsync the staged bytes, THEN record the commit, THEN ack — so the
            // ack (and the resume cursor) only ever advance past durable data.
            f.flush().ok();
            f.sync_all()
                .with_context(|| format!("fsync staging member {}", m.name))?;
            if is_gz {
                journal.upsert(&m.name, m.chunk_count, ci + 1, written);
                save_journal(&staging, &journal)?;
            }
            write_put_ack(writer, true)?;
            if is_gz {
                gz_committed += 1;
                if drop_after == Some(gz_committed) {
                    eprintln!(
                        "rb-cli serve: TEST drop after {gz_committed} committed chunk(s) - resume to continue"
                    );
                    bail!("test-induced drop after {gz_committed} committed chunks");
                }
            }
        }
    }

    // All members complete. Fill the partition checksums (the daemon owns the
    // bytes — authoritative across a resume), drop the journal so it isn't
    // packed, then pack atomically and clear the staging.
    fill_partition_checksums(&staging)?;

    // Incremental change detection (§5b/§5d): if a prior NAME.cbk exists, diff
    // the staged manifests against it and log what changed. Read it now, before
    // the pack below renames over it. Best-effort — never fails the PUT.
    if dest.exists() {
        if let Err(e) = report_incremental(&staging, &dest, &hdr.name) {
            eprintln!("rb-cli serve: incremental compare skipped ({e:#})");
        }
    }

    std::fs::remove_file(journal_path(&staging)).ok();
    std::fs::remove_file(staging.join("journal.json.tmp")).ok();

    let tmp = dest.with_file_name(format!(
        "{}.tmp",
        dest.file_name().unwrap_or_default().to_string_lossy()
    ));
    crate::rbformats::cbk::pack_folder_to_cbk(&staging, &tmp)
        .with_context(|| format!("packing PUT into {}", tmp.display()))?;
    if let Ok(f) = std::fs::File::open(&tmp) {
        f.sync_all().ok();
    }
    std::fs::rename(&tmp, &dest)
        .with_context(|| format!("renaming {} -> {}", tmp.display(), dest.display()))?;
    std::fs::remove_dir_all(&staging).ok();
    let cbk_size = std::fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);

    // Record this completed backup's fingerprint so a later `/INCREMENTAL` PUT of
    // an unchanged disk can skip (§5b). Best-effort — a missing/stale sidecar just
    // costs a full backup, never correctness (the skip also requires `.cbk` to
    // exist and is opt-in). Written after the `.cbk` so the two stay consistent.
    write_fingerprint(root, &hdr.name, hdr.fingerprint);

    eprintln!(
        "rb-cli serve: PUT complete -> {} ({cbk_size} bytes)",
        dest.display()
    );
    write_put_result(writer, 0, cbk_size)?;
    Ok(())
}

/// The per-container fingerprint sidecar path (`<root>/<name>.fp`), next to the
/// `.cbk`. Reuses `cbk_dest_path`'s name sanitization.
fn fingerprint_sidecar_path(root: &Path, name: &str) -> Option<PathBuf> {
    let cbk = cbk_dest_path(root, name).ok()?;
    Some(cbk.with_extension("fp"))
}

/// The fingerprint of the last completed backup for `name`, if recorded.
fn read_prior_fingerprint(root: &Path, name: &str) -> Option<u32> {
    let path = fingerprint_sidecar_path(root, name)?;
    let bytes = std::fs::read(&path).ok()?;
    (bytes.len() == 4).then(|| u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

/// Record the just-completed backup's fingerprint (best-effort, atomic).
fn write_fingerprint(root: &Path, name: &str, fingerprint: u32) {
    let Some(path) = fingerprint_sidecar_path(root, name) else {
        return;
    };
    let tmp = path.with_extension("fp.tmp");
    if std::fs::write(&tmp, fingerprint.to_be_bytes()).is_ok() {
        std::fs::rename(&tmp, &path).ok();
    }
}

/// `partition-N.gz` → `Some(N)`; anything else (`.gz.crc32`, `.idx`, `mbr.bin`,
/// `metadata.json`) → `None`.
fn partition_gz_index(name: &str) -> Option<usize> {
    let stem = name.strip_prefix("partition-")?.strip_suffix(".gz")?;
    stem.parse().ok()
}

/// CRC32 of a file's bytes, streamed.
fn crc32_of_file(path: &Path) -> Result<u32> {
    let mut f = std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut hasher = crc32fast::Hasher::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize())
}

/// Fill each `partition-N.gz` member's real checksum into the staged
/// `metadata.json`. The networked producer ships a placeholder (it can't compute
/// the gz CRC across a resume — it never holds the whole compressed member), so
/// the daemon, which does hold every byte, computes it here. Best-effort: a
/// `metadata.json` that isn't a parseable backup manifest is left untouched (the
/// checksum is informational — restore doesn't re-verify it).
fn fill_partition_checksums(staging: &Path) -> Result<()> {
    let meta_path = staging.join("metadata.json");
    if std::fs::metadata(&meta_path).map_or(true, |m| m.len() > 16 << 20) {
        return Ok(());
    }
    let Ok(data) = std::fs::read_to_string(&meta_path) else {
        return Ok(());
    };
    let mut metadata: crate::backup::metadata::BackupMetadata = match serde_json::from_str(&data) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("rb-cli serve: metadata.json not a fillable manifest ({e}); leaving checksums as-is");
            return Ok(());
        }
    };
    let mut changed = false;
    for entry in
        std::fs::read_dir(staging).with_context(|| format!("reading {}", staging.display()))?
    {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(idx) = partition_gz_index(&name) {
            let crc = crc32_of_file(&entry.path())?;
            if let Some(p) = metadata.partitions.iter_mut().find(|p| p.index == idx) {
                p.checksum = format!("{crc:08x}");
                changed = true;
            }
        }
    }
    if changed {
        std::fs::write(&meta_path, serde_json::to_vec_pretty(&metadata)?)
            .with_context(|| format!("rewriting {}", meta_path.display()))?;
    }
    Ok(())
}

/// `manifest-N.json` → `Some(N)`.
fn manifest_partition_index(name: &str) -> Option<usize> {
    name.strip_prefix("manifest-")?
        .strip_suffix(".json")?
        .parse()
        .ok()
}

/// Compare the freshly staged `manifest-N.json` files against the same-named
/// members in a prior `NAME.cbk`, returning the per-partition diff for every
/// comparable partition (ascending index). The testable core of the §5b/§5d
/// incremental detection; `report_incremental` formats + logs the result. Swap
/// files (`volatile`) are excluded from the change counter (§6b).
pub(crate) fn compare_to_prior_cbk(
    staging: &Path,
    prior_cbk: &Path,
) -> Result<Vec<(usize, crate::remote::manifest::PartitionDiff)>> {
    use crate::remote::manifest::{diff_partition, PartitionManifest};

    let members = crate::rbformats::cbk::read_cbk_index(prior_cbk)?;

    let mut staged: Vec<(usize, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(staging)? {
        let entry = entry?;
        let fname = entry.file_name().to_string_lossy().into_owned();
        if let Some(idx) = manifest_partition_index(&fname) {
            staged.push((idx, entry.path()));
        }
    }
    staged.sort_by_key(|(i, _)| *i);

    let mut out = Vec::new();
    for (idx, path) in &staged {
        let member_name = format!("manifest-{idx}.json");
        let Some(member) = members.iter().find(|m| m.name == member_name) else {
            continue; // prior backup had no manifest for this partition
        };
        // A client sends these; one sized like a partition would fill the daemon's RAM (RMT-009).
        const MANIFEST_MAX: u64 = 16 << 20;
        if std::fs::metadata(path)?.len() > MANIFEST_MAX {
            continue;
        }
        let new_bytes = std::fs::read(path)?;
        let mut prior_bytes = Vec::new();
        crate::rbformats::cbk::cbk_member_content_reader(prior_cbk, member)?
            .take(MANIFEST_MAX)
            .read_to_end(&mut prior_bytes)?;

        let (Ok(new_m), Ok(prior_m)) = (
            PartitionManifest::parse(&new_bytes),
            PartitionManifest::parse(&prior_bytes),
        ) else {
            continue;
        };

        let d = diff_partition(&prior_m, &new_m);
        if d.comparable {
            out.push((*idx, d));
        }
    }
    Ok(out)
}

/// Incremental change detection (Phase 7h, §5b/§5d): log which partitions are
/// unchanged + whether the boot chain changed, vs. a prior `NAME.cbk`.
/// Best-effort and **log-only** — the new backup is always written in full; this
/// surfaces what an eventual streaming-skip optimization could elide, plus the
/// §5d bootability warning.
fn report_incremental(staging: &Path, prior_cbk: &Path, name: &str) -> Result<()> {
    let diffs = compare_to_prior_cbk(staging, prior_cbk)?;
    if diffs.is_empty() {
        return Ok(());
    }
    eprintln!("rb-cli serve: incremental vs prior {name}.cbk:");
    let mut all_unchanged = true;
    for (idx, d) in &diffs {
        if d.is_unchanged() {
            eprintln!("  partition {idx}: unchanged");
        } else {
            all_unchanged = false;
            let mut what = Vec::new();
            if d.bootability_changed {
                what.push("BOOTABILITY CHANGED (system block differs)".to_string());
            }
            if d.files_changed > 0 {
                what.push(format!("{} file(s) changed", d.files_changed));
            }
            eprintln!("  partition {idx}: {}", what.join(", "));
        }
    }
    if all_unchanged {
        eprintln!("  => identical to prior backup (nothing changed)");
    }
    Ok(())
}

/// The destination `.cbk` path for a PUT, under the serve root. The container
/// name is a flat base (a `.cbk` suffix is optional); anything with a path
/// separator or traversal is refused so a client can't escape the root.
fn cbk_dest_path(root: &Path, name: &str) -> Result<PathBuf> {
    if name.is_empty() {
        bail!("PUT container name is empty");
    }
    // A ':' makes `C:x` a drive-relative path that replaces the root on Windows (RMT-005).
    if name.contains(['/', '\\', ':', '\0']) || name.contains("..") {
        bail!("PUT container name {name:?} is not a flat base name");
    }
    let file = if name.to_ascii_lowercase().ends_with(".cbk") {
        name.to_string()
    } else {
        format!("{name}.cbk")
    };
    Ok(root.join(file))
}

/// Reject an unsafe member name (path separators / traversal / NUL) before it's
/// used as a staging file name — mirrors the guard `materialize_cbk_to_folder`
/// applies on the way out.
fn validate_member_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.contains('/')
        || name.contains('\\')
        || name.contains(':')
        || name.contains("..")
        || name.contains('\0')
    {
        bail!("PUT member name {name:?} is unsafe");
    }
    Ok(())
}

/// Serve one connection until the peer says `Bye` or hangs up.
fn handle_conn(
    stream: TcpStream,
    root: &Path,
    staging_dir: Option<&Path>,
    writable: bool,
) -> Result<()> {
    stream.set_nodelay(true).ok();
    // A reply blocked this long has a client that stopped reading: end it and free what it held.
    stream
        .set_write_timeout(Some(std::time::Duration::from_secs(300)))
        .ok();
    let holder = NEXT_HOLDER.fetch_add(1, std::sync::atomic::Ordering::SeqCst) as u64;
    let mut reader = BufReader::new(stream.try_clone().context("cloning socket")?);
    let mut writer = BufWriter::new(stream);
    let mut handles: HashMap<u64, Box<dyn Filesystem>> = HashMap::new();
    let mut next_handle: u64 = 1;
    // Block tier: host image files (and raw physical devices) kept open for
    // ranged reads (and in-place writes when opened read-write). Shares the
    // `next_handle` counter so handles are unique across both tables.
    let mut block_handles: HashMap<u64, BlockHandle> = HashMap::new();
    let mut sessions: HashMap<u64, Session> = HashMap::new();
    let mut next_session: u64 = 1;
    // Optical tier: at most one drive session per connection (and, via a
    // process-global guard inside `optical_server`, one per daemon — cd-da-reader
    // keeps a global drive handle).
    #[cfg(feature = "cd-audio")]
    let mut optical = optical_server::OpticalState::default();

    // The opening frame disambiguates a JSON-free Family-B client (cb-dos —
    // leads with the binary magic) from a JSON Family-F client (desktop). A
    // binary client diverges entirely into the Family-B handler; a JSON client
    // seeds the first request into the existing operation loop.
    let mut pending: Option<Request> = match read_handshake(&mut reader) {
        Ok(Handshake::Binary {
            version,
            capabilities,
        }) => {
            // The v4 bump was JSON-only, and refusing v3 here silenced every
            // networked cb-dos operation without a reply it could show.
            if !(FAMILY_B_MIN_VERSION..=PROTOCOL_VERSION).contains(&version) {
                // No JSON error path to a binary client; log and drop.
                eprintln!(
                    "rb-cli serve: rejecting Family-B client speaking v{version}; this daemon \
                     speaks v{FAMILY_B_MIN_VERSION}..v{PROTOCOL_VERSION}. Update cb-dos \
                     (RB_PROTO_VER in cbnet.c)."
                );
                return Ok(());
            }
            return handle_family_b(
                reader,
                writer,
                version,
                capabilities,
                root,
                staging_dir,
                writable,
            );
        }
        // Peer hung up before sending anything — a clean end, not an error.
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
        Err(e) => return Err(e).context("reading handshake"),
        Ok(Handshake::Json(req)) => Some(req),
    };

    loop {
        let req: Request = match pending.take() {
            Some(r) => r,
            None => match read_control(&mut reader) {
                Ok(r) => r,
                // Peer hung up between requests — a clean end, not an error.
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(e) => return Err(e).context("reading request"),
            },
        };

        let opens = matches!(
            req,
            Request::OpenImage { .. }
                | Request::OpenBlock { .. }
                | Request::OpenBlockRw { .. }
                | Request::OpenDevice { .. }
                | Request::OpenWriteTarget { .. }
                | Request::OpenSession { .. }
                | Request::OpenOptical { .. }
        );
        if opens && handles.len() + block_handles.len() + sessions.len() >= MAX_OPEN_PER_CONNECTION
        {
            reply_err(
                &mut writer,
                format!(
                    "too many open handles (at most {MAX_OPEN_PER_CONNECTION}); close some first"
                ),
            )?;
            continue;
        }
        match req {
            Request::Hello { magic, version } => {
                if magic != RB_HELLO_MAGIC {
                    reply_err(
                        &mut writer,
                        format!("not an rb-cli client (magic {magic:#x})"),
                    )?;
                    return Ok(());
                }
                if version != PROTOCOL_VERSION {
                    reply_err(
                        &mut writer,
                        format!(
                            "this daemon speaks protocol v{PROTOCOL_VERSION}, the client \
                             speaks v{version} - update rb-cli on the client"
                        ),
                    )?;
                    return Ok(());
                }
                #[cfg(feature = "cd-audio")]
                let capabilities = CAP_FAMILY_F | crate::remote::protocol::CAP_FAMILY_O;
                #[cfg(not(feature = "cd-audio"))]
                let capabilities = CAP_FAMILY_F;
                let capabilities = capabilities
                    | crate::remote::protocol::CAP_METADATA
                    | crate::remote::protocol::CAP_DELETE;
                let capabilities = match writable {
                    true => capabilities | crate::remote::protocol::CAP_RESIZE,
                    false => capabilities,
                };
                write_control(
                    &mut writer,
                    &Response::Hello {
                        version: PROTOCOL_VERSION,
                        capabilities,
                        platform: std::env::consts::OS.to_string(),
                    },
                )?;
            }

            Request::OpenImage { path, partition } => match open_image(root, &path, partition) {
                Ok(o) => {
                    let handle = next_handle;
                    next_handle += 1;
                    handles.insert(handle, o.fs);
                    write_control(
                        &mut writer,
                        &Response::Opened {
                            handle,
                            label: o.label,
                            fs_type: o.fs_type,
                            volume_label: o.volume_label,
                            total_size: o.total_size,
                            used_size: o.used_size,
                        },
                    )?;
                }
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
            },

            Request::ListDir { handle, path } => match handles.get_mut(&handle) {
                Some(fs) => match list_dir(&mut **fs, &path) {
                    Ok(entries) => write_control(&mut writer, &Response::Dir { entries })?,
                    Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                },
                None => reply_err(&mut writer, format!("no such handle {handle}"))?,
            },

            Request::ReadFile { handle, path } => match handles.get_mut(&handle) {
                None => reply_err(&mut writer, format!("no such handle {handle}"))?,
                Some(fs) => match resolve_path(&mut **fs, &path) {
                    Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                    Ok(entry) if entry.is_directory() => {
                        reply_err(&mut writer, format!("{path} is a directory"))?
                    }
                    Ok(entry) => {
                        // Commit to the chunk stream. Once FileBegin is on the
                        // wire the client is in chunk-read mode, so a mid-stream
                        // engine error can't be reported as a control frame —
                        // we drop the connection instead (the client sees a
                        // truncated read, never bad data).
                        write_control(&mut writer, &Response::FileBegin { size: entry.size })?;
                        let mut cw = ChunkWriter::new(&mut writer);
                        if let Err(e) = fs.write_file_to(&entry, &mut cw) {
                            return Err(anyhow!("write_file_to({path}): {e}"));
                        }
                        cw.finish()?;
                    }
                },
            },

            Request::ReadResourceFork { handle, path } => match handles.get_mut(&handle) {
                None => reply_err(&mut writer, format!("no such handle {handle}"))?,
                Some(fs) => match resolve_path(&mut **fs, &path) {
                    Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                    Ok(entry) if entry.is_directory() => {
                        reply_err(&mut writer, format!("{path} is a directory"))?
                    }
                    Ok(entry) => {
                        // Same commit-to-the-stream contract as ReadFile. Size is
                        // the resource-fork size (0 = no fork → an empty stream).
                        let size = entry.resource_fork_size.unwrap_or(0);
                        write_control(&mut writer, &Response::FileBegin { size })?;
                        let mut cw = ChunkWriter::new(&mut writer);
                        if let Err(e) = fs.write_resource_fork_to(&entry, &mut cw) {
                            return Err(anyhow!("write_resource_fork_to({path}): {e}"));
                        }
                        cw.finish()?;
                    }
                },
            },

            Request::Close { handle } => {
                handles.remove(&handle);
                write_control(&mut writer, &Response::Ok)?;
            }

            // --- write path (Phase 1) ---
            // Read-only daemon: refuse the no-body write entry points up front.
            // (WriteHostFile carries a body and is refused in its own arm, which
            // must still drain that body to keep the stream framed.)
            Request::OpenSession { .. }
            | Request::OpenBlockRw { .. }
            | Request::OpenWriteTarget { .. }
            | Request::MkdirHost { .. }
            | Request::ResizeImage { .. }
                if !writable =>
            {
                reply_err(&mut writer, READ_ONLY_MSG.to_string())?;
            }

            Request::OpenSession {
                image_path,
                partition,
            } => match open_session(root, &image_path, partition, staging_dir) {
                Ok(session) => {
                    let id = next_session;
                    next_session += 1;
                    sessions.insert(id, session);
                    write_control(&mut writer, &Response::SessionOpened { session: id })?;
                }
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
            },

            Request::StageUpload {
                session,
                dest_parent,
                name,
                size,
                force,
                type_code,
                creator_code,
                resource_fork_size,
                meta,
            } => {
                // The file body follows as a chunk stream and MUST be consumed
                // regardless of session validity, or the framing desyncs.
                match sessions.get_mut(&session) {
                    Some(sess) => {
                        let blob = sess.staging.path().join(format!("blob-{}", sess.blob_seq));
                        sess.blob_seq += 1;
                        // A fork-bearing upload puts a SECOND chunk stream on
                        // the wire straight after the first. Read it whatever
                        // happens to the data fork, or the framing desyncs.
                        let fork_blob = if resource_fork_size.is_some() {
                            let f = sess.staging.path().join(format!("fork-{}", sess.blob_seq));
                            sess.blob_seq += 1;
                            Some(f)
                        } else {
                            None
                        };
                        let data_res = stage_blob(&mut reader, &blob)
                            .and_then(|got| check_staged_len("data fork", size, got));
                        let fork_res = match (&fork_blob, resource_fork_size) {
                            (Some(f), Some(want)) => stage_blob(&mut reader, f)
                                .and_then(|got| check_staged_len("resource fork", want, got)),
                            _ => Ok(()),
                        };
                        match data_res.and(fork_res) {
                            Ok(()) => {
                                let source = wire_source(&name, meta);
                                let raw = |f: fn(&FileEntry) -> Option<[u8; 4]>| {
                                    source.as_deref().and_then(f)
                                };
                                let (raw_type, raw_creator) =
                                    (raw(|e| e.type_code), raw(|e| e.creator_code));
                                sess.edits.push(StagedEdit::AddFile {
                                    dest_parent,
                                    name,
                                    blob,
                                    size,
                                    force,
                                    // Host upload: encode the user-typed ASCII
                                    // `--type`/`--creator` text to raw OSType bytes.
                                    type_code: raw_type.or_else(|| {
                                        type_code.as_deref().map(fs_mac::hfs_common::encode_fourcc)
                                    }),
                                    creator_code: raw_creator.or_else(|| {
                                        creator_code
                                            .as_deref()
                                            .map(fs_mac::hfs_common::encode_fourcc)
                                    }),
                                    fork_blob,
                                    source,
                                });
                                write_control(&mut writer, &Response::Ok)?;
                            }
                            Err(e) => reply_err(&mut writer, format!("staging upload: {e:#}"))?,
                        }
                    }
                    None => {
                        // Drain the body to keep the stream aligned, then report.
                        // Both streams, when a fork was announced.
                        let _ = read_chunks(&mut reader, &mut std::io::sink());
                        if resource_fork_size.is_some() {
                            let _ = read_chunks(&mut reader, &mut std::io::sink());
                        }
                        reply_err(&mut writer, format!("no such session {session}"))?;
                    }
                }
            }

            Request::StageMkdir {
                session,
                parent,
                name,
                meta,
            } => match sessions.get_mut(&session) {
                Some(sess) => {
                    let source = wire_source(&name, meta);
                    sess.edits.push(StagedEdit::Mkdir {
                        parent,
                        name,
                        source,
                    });
                    write_control(&mut writer, &Response::Ok)?;
                }
                None => reply_err(&mut writer, format!("no such session {session}"))?,
            },

            Request::StageDelete {
                session,
                parent,
                name,
                recursive,
            } => match sessions.get_mut(&session) {
                Some(_) if matches!(name.as_str(), "" | "/" | "." | "..") => {
                    reply_err(&mut writer, format!("cannot delete {name:?}"))?
                }
                Some(sess) => {
                    sess.edits.push(StagedEdit::Delete {
                        parent,
                        name,
                        recursive,
                    });
                    write_control(&mut writer, &Response::Ok)?;
                }
                None => reply_err(&mut writer, format!("no such session {session}"))?,
            },

            // The image is held while the staged edits land (RMT-013).
            Request::Apply { session } => match sessions.get(&session) {
                Some(sess) => match claim_write(&sess.image_path, holder)
                    .and_then(|_claim| apply_session(sess))
                {
                    Ok(count) => write_control(&mut writer, &Response::Applied { count })?,
                    Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                },
                None => reply_err(&mut writer, format!("no such session {session}"))?,
            },

            Request::CloseSession { session } => {
                // Dropping the Session drops its TempDir → staging cleaned up.
                sessions.remove(&session);
                write_control(&mut writer, &Response::Ok)?;
            }

            // --- host-FS browse + on-device copy (Phase 2) ---
            Request::ListHostDir { path } => match list_host_dir(root, &path) {
                Ok(entries) => write_control(&mut writer, &Response::Dir { entries })?,
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
            },

            Request::HostStat { path } => match host_stat(root, &path) {
                Ok((exists, is_dir)) => {
                    write_control(&mut writer, &Response::HostKind { exists, is_dir })?
                }
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
            },

            Request::ReadHostFile { path } => match sandbox_join(root, &path) {
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                Ok(full) if full.is_dir() => {
                    reply_err(&mut writer, format!("{path} is a directory"))?
                }
                // A FIFO or device node would block the daemon on open or read.
                Ok(full)
                    if !std::fs::metadata(&full)
                        .map(|m| m.is_file())
                        .unwrap_or(false) =>
                {
                    reply_err(&mut writer, format!("{path} is not a regular file"))?
                }
                Ok(full) => match std::fs::File::open(&full) {
                    Err(e) => reply_err(&mut writer, format!("opening {path}: {e}"))?,
                    Ok(mut f) => {
                        let size = f.metadata().map(|m| m.len()).unwrap_or(0);
                        // Same commit-to-the-stream contract as ReadFile: once
                        // FileBegin is on the wire a mid-stream error drops the
                        // connection rather than corrupting the chunk stream.
                        write_control(&mut writer, &Response::FileBegin { size })?;
                        let mut cw = ChunkWriter::new(&mut writer);
                        if let Err(e) = std::io::copy(&mut f, &mut cw) {
                            return Err(anyhow!("reading host file {path}: {e}"));
                        }
                        cw.finish()?;
                    }
                },
            },

            // Read-only refusal for MkdirHost is handled by the grouped guard
            // arm above; this is the writable path.
            Request::MkdirHost { path } => match mkdir_host(root, &path) {
                Ok(()) => write_control(&mut writer, &Response::Ok)?,
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
            },

            Request::WriteHostFile { path, force, size } => {
                // The body follows as a chunk stream and MUST be consumed on
                // every path (read-only refusal, sandbox error, or success) or
                // the framing desyncs. `host_write_target` resolves + opens the
                // destination before the body; on that failure we drain to sink
                // and reply an error. Once the target is open we commit to the
                // stream (a mid-body error drops the connection, matching
                // ReadHostFile's contract).
                // Not over an image another connection is writing (RMT-013).
                let target = if !writable {
                    Err(anyhow!("{READ_ONLY_MSG}"))
                } else {
                    sandbox_join_create(root, &path)
                        .and_then(|full| claim_write(&full, holder))
                        .and_then(|claim| host_write_target(root, &path, force).map(|t| (t, claim)))
                };
                match target {
                    // Written beside the target and renamed over it only when whole: truncating
                    // first lost the original to an aborted or short upload (RMT-010).
                    Ok(((mut f, part, full), _claim)) => {
                        let got = read_chunks(&mut reader, &mut f).map_err(|e| {
                            let _ = std::fs::remove_file(&part);
                            anyhow!("writing host file {path}: {e}")
                        })?;
                        let done = f.flush().map_err(|e| anyhow!("{e}")).and_then(|_| {
                            if got != size {
                                bail!("{path}: {size} byte(s) announced, {got} arrived");
                            }
                            drop(f);
                            // A replaced file keeps its permissions (an executable stays one).
                            if let Ok(meta) = std::fs::metadata(&full) {
                                let _ = std::fs::set_permissions(&part, meta.permissions());
                            }
                            std::fs::rename(&part, &full).context("moving the upload into place")
                        });
                        match done {
                            Ok(()) => write_control(&mut writer, &Response::Ok)?,
                            Err(e) => {
                                let _ = std::fs::remove_file(&part);
                                reply_err(&mut writer, format!("{e:#}"))?;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = read_chunks(&mut reader, &mut std::io::sink());
                        reply_err(&mut writer, format!("{e:#}"))?;
                    }
                }
            }

            Request::OpenBlock { path } => match open_block(root, &path) {
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                Ok((file, size)) => {
                    let handle = next_handle;
                    next_handle += 1;
                    block_handles.insert(
                        handle,
                        BlockHandle {
                            file,
                            size,
                            writable: false,
                            _locks: None,
                            _claim: None,
                        },
                    );
                    write_control(&mut writer, &Response::BlockOpened { handle, size })?;
                }
            },

            Request::ResizeImage { path, op } => {
                // Run and Repair rewrite the image, so they hold it; the read-only steps don't (RMT-013).
                let writes = matches!(
                    op,
                    crate::remote::protocol::WireResizeOp::Run(_)
                        | crate::remote::protocol::WireResizeOp::Repair { .. }
                );
                let held = match writes {
                    true => sandbox_join(root, &path)
                        .and_then(|full| claim_write(&full, holder))
                        .map(Some),
                    false => Ok(None),
                };
                if let Err(e) = held.and_then(|_claim| resize_image(root, &path, op, &mut writer)) {
                    reply_err(&mut writer, format!("{e:#}"))?;
                }
            }

            Request::OpenBlockRw { path } => match sandbox_join(root, &path)
                .and_then(|full| claim_write(&full, holder))
                .and_then(|claim| open_block_rw(root, &path).map(|(f, n)| (f, n, claim)))
            {
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                Ok((file, size, claim)) => {
                    let handle = next_handle;
                    next_handle += 1;
                    block_handles.insert(
                        handle,
                        BlockHandle {
                            file,
                            size,
                            writable: true,
                            _locks: None,
                            _claim: Some(claim),
                        },
                    );
                    write_control(&mut writer, &Response::BlockOpened { handle, size })?;
                }
            },

            Request::ListDevices => {
                let devices = crate::os::enumerate_devices()
                    .iter()
                    .map(crate::remote::protocol::WireDevice::from_device)
                    .collect();
                write_control(&mut writer, &Response::Devices { devices })?;
            }

            Request::OpenDevice { path } => match open_device(&path) {
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                Ok((file, size)) => {
                    let handle = next_handle;
                    next_handle += 1;
                    // Devices are served read-only — restore-to-remote-device is
                    // a separate, deliberate path, not implied by a backup open.
                    block_handles.insert(
                        handle,
                        BlockHandle {
                            file,
                            size,
                            writable: false,
                            _locks: None,
                            _claim: None,
                        },
                    );
                    write_control(&mut writer, &Response::BlockOpened { handle, size })?;
                }
            },

            Request::ReadBlock {
                handle,
                offset,
                len,
            } => match block_handles.get_mut(&handle) {
                None => reply_err(&mut writer, format!("no such block handle {handle}"))?,
                Some(bh) => match read_block(&mut bh.file, bh.size, offset, len) {
                    Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                    Ok(buf) => {
                        // Commit to the stream: FileBegin{actual len}, then the
                        // bytes as one chunk frame (len is capped, so it fits).
                        write_control(
                            &mut writer,
                            &Response::FileBegin {
                                size: buf.len() as u64,
                            },
                        )?;
                        let mut cw = ChunkWriter::new(&mut writer);
                        if let Err(e) = cw.write_all(&buf) {
                            return Err(anyhow!("sending block of handle {handle}: {e}"));
                        }
                        cw.finish()?;
                    }
                },
            },

            Request::WriteBlock {
                handle,
                offset,
                len,
            } => {
                // The payload follows as a chunk stream and MUST be drained whatever
                // happens, or the framing desyncs; only a legal write's worth is kept.
                let mut sink = crate::remote::protocol::CappedSink::new(MAX_RANGE_WRITE as usize);
                let drained = read_chunks(&mut reader, &mut sink);
                let payload = sink.buf;
                match drained {
                    Err(e) => return Err(anyhow!("reading WriteBlock payload: {e}")),
                    Ok(_) if sink.dropped > 0 || len > MAX_RANGE_WRITE => reply_err(
                        &mut writer,
                        format!(
                            "WriteBlock of {} byte(s) exceeds the {} byte limit",
                            (payload.len() as u64)
                                .saturating_add(sink.dropped)
                                .max(len as u64),
                            MAX_RANGE_WRITE
                        ),
                    )?,
                    Ok(_) => match block_handles.get_mut(&handle) {
                        None => reply_err(&mut writer, format!("no such block handle {handle}"))?,
                        Some(bh) if !bh.writable => {
                            reply_err(&mut writer, format!("block handle {handle} is read-only"))?
                        }
                        Some(bh) => match write_block(&mut bh.file, bh.size, offset, len, &payload)
                        {
                            Ok(()) => write_control(&mut writer, &Response::Ok)?,
                            Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                        },
                    },
                }
            }

            Request::FlushBlock { handle } => match block_handles.get(&handle) {
                None => reply_err(&mut writer, format!("no such block handle {handle}"))?,
                Some(bh) if !bh.writable => {
                    reply_err(&mut writer, format!("block handle {handle} is read-only"))?
                }
                Some(bh) => match bh.file.sync_all() {
                    Ok(()) => write_control(&mut writer, &Response::Ok)?,
                    Err(e) => reply_err(&mut writer, format!("flushing block {handle}: {e}"))?,
                },
            },

            Request::CloseBlock { handle } => {
                // Sync a writable handle to disk on close as a safety net, so a
                // finished edit is durable even if the client never flushed.
                if let Some(bh) = block_handles.remove(&handle) {
                    if bh.writable {
                        bh.file.sync_all().ok();
                    }
                }
                write_control(&mut writer, &Response::Ok)?;
            }

            Request::OpenWriteTarget {
                path,
                is_device,
                size,
                force,
            } => match match is_device {
                // A device is opened only by its exact enumerated path, so that is its key.
                true => Ok(PathBuf::from(&path)),
                false => sandbox_join_create(root, &path),
            }
            .and_then(|target| claim_write(&target, holder))
            .and_then(|claim| {
                open_write_target(root, &path, is_device, size, force)
                    .map(|(f, n, locks)| (f, n, locks, claim))
            }) {
                Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                Ok((file, actual_size, locks, claim)) => {
                    let handle = next_handle;
                    next_handle += 1;
                    block_handles.insert(
                        handle,
                        BlockHandle {
                            file,
                            size: actual_size,
                            writable: true,
                            _locks: locks,
                            _claim: Some(claim),
                        },
                    );
                    write_control(
                        &mut writer,
                        &Response::BlockOpened {
                            handle,
                            size: actual_size,
                        },
                    )?;
                }
            },

            Request::StageCopyLocal {
                session,
                src_image,
                src_partition,
                src_path,
                dest_parent,
                name,
                force,
                keep_times,
                skip_attrs,
            } => match sessions.get_mut(&session) {
                Some(sess) => {
                    match stage_copy_local(root, &src_image, src_partition, &src_path, sess) {
                        Ok((blob, entry, fork_blob)) => {
                            let size = entry.size;
                            let source = local_copy_source(entry, keep_times, skip_attrs);
                            let type_code = source.type_code;
                            let creator_code = source.creator_code;
                            sess.edits.push(StagedEdit::AddFile {
                                dest_parent,
                                name,
                                blob,
                                size,
                                force,
                                type_code,
                                creator_code,
                                fork_blob,
                                source: Some(source),
                            });
                            write_control(&mut writer, &Response::Ok)?;
                        }
                        Err(e) => reply_err(&mut writer, format!("{e:#}"))?,
                    }
                }
                None => reply_err(&mut writer, format!("no such session {session}"))?,
            },

            // --- optical tier (Family O): proxy a physical CD/DVD drive ---
            Request::ListOpticalDrives => {
                #[cfg(feature = "cd-audio")]
                optical.list_drives(&mut writer)?;
                #[cfg(not(feature = "cd-audio"))]
                reply_err(
                    &mut writer,
                    "daemon built without the optical feature".to_string(),
                )?;
            }
            Request::OpenOptical { path, retry } => {
                #[cfg(feature = "cd-audio")]
                optical.open(&path, &retry, &mut next_handle, &mut writer)?;
                #[cfg(not(feature = "cd-audio"))]
                {
                    let _ = (&path, &retry);
                    reply_err(
                        &mut writer,
                        "daemon built without the optical feature".to_string(),
                    )?;
                }
            }
            Request::ReadToc { handle } => {
                #[cfg(feature = "cd-audio")]
                optical.read_toc(handle, &mut writer)?;
                #[cfg(not(feature = "cd-audio"))]
                {
                    let _ = handle;
                    reply_err(
                        &mut writer,
                        "daemon built without the optical feature".to_string(),
                    )?;
                }
            }
            Request::ReadOpticalSectors {
                handle,
                lba,
                count,
                mode,
            } => {
                #[cfg(feature = "cd-audio")]
                optical.read_sectors(handle, lba, count, mode, &mut writer)?;
                #[cfg(not(feature = "cd-audio"))]
                {
                    let _ = (handle, lba, count, mode);
                    reply_err(
                        &mut writer,
                        "daemon built without the optical feature".to_string(),
                    )?;
                }
            }
            Request::EjectOptical { handle } => {
                #[cfg(feature = "cd-audio")]
                optical.eject(handle, &mut writer)?;
                #[cfg(not(feature = "cd-audio"))]
                {
                    let _ = handle;
                    reply_err(
                        &mut writer,
                        "daemon built without the optical feature".to_string(),
                    )?;
                }
            }
            Request::CloseOptical { handle } => {
                #[cfg(feature = "cd-audio")]
                optical.close(handle, &mut writer)?;
                #[cfg(not(feature = "cd-audio"))]
                {
                    let _ = handle;
                    reply_err(
                        &mut writer,
                        "daemon built without the optical feature".to_string(),
                    )?;
                }
            }

            Request::Bye => return Ok(()),
        }
    }
}

/// Run `f` as a job on this thread's behalf and wait for it (the engine wants a `JobCtx`).
fn in_job<R: Send + 'static>(
    what: &str,
    f: impl FnOnce(&crate::model::job::JobCtx) -> Result<R> + Send + 'static,
) -> Result<R> {
    use crate::model::job::{Job, NoNotify, Status};
    let job = Job::spawn(what.to_string(), std::sync::Arc::new(NoNotify), f);
    match job.wait().status {
        Status::Done => job
            .take_result()
            .ok_or_else(|| anyhow!("{what}: no result")),
        Status::Failed(e) => bail!("{e}"),
        _ => bail!("{what} was cancelled"),
    }
}

/// One Resize Image step on an image under the root; errors go back as `Error`.
fn resize_image<W: std::io::Write>(
    root: &Path,
    rel: &str,
    op: crate::remote::protocol::WireResizeOp,
    writer: &mut W,
) -> Result<()> {
    use crate::model::resize_image::{self as engine, daemon};
    use crate::remote::protocol::WireResizeOp as Op;
    let full = sandbox_join(root, rel)?;
    if !full.is_file() {
        bail!("{rel} is not an image file");
    }
    let reply = match op {
        Op::DiskSize => {
            let (size, vhd) = engine::disk_size_of(&full)?;
            Response::ResizeDiskSize { size, vhd }
        }
        Op::Probe { indices } => {
            let parts = daemon::partitions(&full, &indices)?;
            let probes = in_job("Probing the partitions", move |ctx| {
                engine::probe(&full, &parts, ctx)
            })?;
            Response::ResizeProbes { probes }
        }
        Op::Check { index } | Op::Repair { index } => {
            let repair = matches!(op, Op::Repair { .. });
            let part = daemon::partitions(&full, &[index])?.remove(0);
            let verdict = match repair {
                true => engine::repair_partition(&full, part.byte_offset(), &part),
                false => engine::check_partition(&full, part.byte_offset(), &part),
            };
            Response::ResizeVerdict { verdict }
        }
        Op::Plan(job) => Response::ResizeLayout {
            layout: engine::plan(&daemon::request(&full, &job)?)?,
        },
        Op::Run(job) => {
            let req = daemon::request(&full, &job)?;
            let shared: engine::SharedProgress = Default::default();
            let progress = std::sync::Arc::clone(&shared);
            let work = crate::model::job::Job::spawn(
                "Resizing the image".to_string(),
                std::sync::Arc::new(crate::model::job::NoNotify),
                move |ctx| engine::run(&req, ctx, &progress),
            );
            // Progress frames until the engine ends, then its outcome.
            loop {
                let running = work.is_running();
                let now = crate::model::worker::lock_status(&*shared).clone();
                write_control(writer, &Response::ResizeProgress { progress: now })?;
                if !running {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(300));
            }
            match work.snapshot().status {
                crate::model::job::Status::Done => Response::ResizeDone,
                crate::model::job::Status::Failed(e) => Response::Error { message: e },
                _ => Response::Error {
                    message: "the resize was cancelled".to_string(),
                },
            }
        }
    };
    write_control(writer, &reply)?;
    Ok(())
}

/// Send an `Error` control frame.
fn reply_err<W: std::io::Write>(writer: &mut W, message: String) -> Result<()> {
    write_control(writer, &Response::Error { message })?;
    Ok(())
}

/// Optical-drive proxy (Family O). Wraps a [`crate::optical::source::LocalCdReader`]
/// on the daemon so a desktop client rips a remote drive while the daemon only
/// issues SCSI reads — all encoding stays on the desktop. See
/// `docs/remote_ripping.md`.
#[cfg(feature = "cd-audio")]
mod optical_server {
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, Ordering};

    use anyhow::Result;

    use super::reply_err;
    use crate::optical::source::{LocalCdReader, OpticalSource};
    use crate::remote::protocol::{
        write_control, ChunkWriter, Response, WireOpticalDrive, WireRetryConfig, WireSectorMode,
        WireToc,
    };

    /// At most one optical session exists per process: `cd-da-reader` keeps a
    /// global drive handle, so a second open (even on another connection) would
    /// clobber the first. The guard is released on drop — including connection
    /// teardown, since the per-connection `OpticalState` owns the session.
    static BUSY: AtomicBool = AtomicBool::new(false);

    struct OpticalSession {
        reader: LocalCdReader,
        handle: u64,
    }

    impl Drop for OpticalSession {
        fn drop(&mut self) {
            BUSY.store(false, Ordering::SeqCst);
        }
    }

    /// Per-connection optical state: at most one open session.
    #[derive(Default)]
    pub struct OpticalState {
        session: Option<OpticalSession>,
    }

    impl OpticalState {
        pub fn list_drives<W: std::io::Write>(&self, writer: &mut W) -> Result<()> {
            if !crate::os::PHYSICAL_DEVICES_ENABLED {
                let drives = Vec::new();
                write_control(writer, &Response::OpticalDrives { drives })?;
                return Ok(());
            }
            match cd_da_reader::CdReader::list_drives() {
                Ok(drives) => {
                    let drives = drives.iter().map(WireOpticalDrive::from).collect();
                    write_control(writer, &Response::OpticalDrives { drives })?;
                }
                Err(e) => reply_err(writer, format!("list optical drives: {e}"))?,
            }
            Ok(())
        }

        pub fn open<W: std::io::Write>(
            &mut self,
            path: &str,
            retry: &WireRetryConfig,
            next_handle: &mut u64,
            writer: &mut W,
        ) -> Result<()> {
            // Acquire the process-global slot before touching the drive.
            if BUSY
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                return reply_err(
                    writer,
                    "optical drive busy (another rip is in progress)".to_string(),
                );
            }
            match LocalCdReader::with_retry(path, retry.into()) {
                Ok(reader) => {
                    let handle = *next_handle;
                    *next_handle += 1;
                    self.session = Some(OpticalSession { reader, handle });
                    write_control(writer, &Response::OpticalOpened { handle })?;
                }
                Err(e) => {
                    BUSY.store(false, Ordering::SeqCst);
                    reply_err(writer, format!("open optical drive {path}: {e:#}"))?;
                }
            }
            Ok(())
        }

        fn session(&self, handle: u64) -> Option<&OpticalSession> {
            self.session.as_ref().filter(|s| s.handle == handle)
        }

        pub fn read_toc<W: std::io::Write>(&self, handle: u64, writer: &mut W) -> Result<()> {
            let Some(s) = self.session(handle) else {
                return reply_err(writer, format!("no such optical handle {handle}"));
            };
            match s.reader.read_toc() {
                Ok(toc) => write_control(
                    writer,
                    &Response::Toc {
                        toc: WireToc::from(&toc),
                    },
                )?,
                Err(e) => reply_err(writer, format!("read TOC: {e:#}"))?,
            }
            Ok(())
        }

        pub fn read_sectors<W: std::io::Write>(
            &self,
            handle: u64,
            lba: u32,
            count: u32,
            mode: WireSectorMode,
            writer: &mut W,
        ) -> Result<()> {
            let Some(s) = self.session(handle) else {
                return reply_err(writer, format!("no such optical handle {handle}"));
            };
            if count > super::MAX_OPTICAL_SECTORS {
                return reply_err(
                    writer,
                    format!(
                        "{count} sectors asked at once; the limit is {}",
                        super::MAX_OPTICAL_SECTORS
                    ),
                );
            }
            match s.reader.read_data_sectors(lba, count, mode.into()) {
                Ok(data) => {
                    // Commit to the stream: FileBegin{actual len} then the bytes.
                    write_control(
                        writer,
                        &Response::FileBegin {
                            size: data.len() as u64,
                        },
                    )?;
                    let mut cw = ChunkWriter::new(&mut *writer);
                    cw.write_all(&data)?;
                    cw.finish()?;
                }
                Err(e) => reply_err(writer, format!("read sectors at LBA {lba}: {e:#}"))?,
            }
            Ok(())
        }

        pub fn eject<W: std::io::Write>(&self, handle: u64, writer: &mut W) -> Result<()> {
            let Some(s) = self.session(handle) else {
                return reply_err(writer, format!("no such optical handle {handle}"));
            };
            match s.reader.eject() {
                Ok(()) => write_control(writer, &Response::Ok)?,
                Err(e) => reply_err(writer, format!("eject: {e:#}"))?,
            }
            Ok(())
        }

        pub fn close<W: std::io::Write>(&mut self, handle: u64, writer: &mut W) -> Result<()> {
            if self.session.as_ref().map(|s| s.handle) == Some(handle) {
                self.session = None; // drops the session -> releases the global slot
                write_control(writer, &Response::Ok)?;
            } else {
                reply_err(writer, format!("no such optical handle {handle}"))?;
            }
            Ok(())
        }
    }
}

/// Read a chunk stream from the client into a staging blob file.
fn stage_blob<R: std::io::Read>(reader: &mut R, blob: &Path) -> Result<u64> {
    // Whatever goes wrong with the file, the chunk stream is read to its end:
    // a body left on the wire desyncs every request after it.
    let (file, create_err) = match std::fs::File::create(blob) {
        Ok(f) => (Some(f), None),
        Err(e) => (None, Some(e)),
    };
    let mut sink = StagingSink {
        file,
        failure: None,
    };
    let received = read_chunks(reader, &mut sink).context("reading the upload body")?;
    if let Some(e) = create_err {
        return Err(e).with_context(|| format!("creating staging blob {}", blob.display()));
    }
    if let Some(e) = sink.failure {
        return Err(e).with_context(|| format!("writing staging blob {}", blob.display()));
    }
    Ok(received)
}

/// A body shorter or longer than the client declared is a broken transfer,
/// not a file to stage.
fn check_staged_len(what: &str, declared: u64, received: u64) -> Result<()> {
    if declared != received {
        bail!("{what}: client declared {declared} byte(s) but {received} arrived");
    }
    Ok(())
}

/// Writes an upload body to its blob until the first error, then keeps
/// accepting (and dropping) bytes so the chunk stream can still be drained.
struct StagingSink {
    file: Option<std::fs::File>,
    failure: Option<std::io::Error>,
}

impl std::io::Write for StagingSink {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if let Some(f) = self.file.as_mut() {
            if let Err(e) = f.write_all(data) {
                self.failure = Some(e);
                self.file = None;
            }
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// An opened filesystem plus the metadata a remote pane displays.
struct OpenedFs {
    fs: Box<dyn Filesystem>,
    label: String,
    fs_type: String,
    volume_label: Option<String>,
    total_size: u64,
    used_size: u64,
}

/// Open `rel` (relative to `root`, partition `partition`) for reading exactly
/// as the local CLI would, returning the live filesystem + display metadata.
fn open_image(
    root: &Path,
    rel: &str,
    partition: Option<crate::cli::img_at::PartSelector>,
) -> Result<OpenedFs> {
    let full = sandbox_join(root, rel)?;
    let (reader, ctx) = crate::cli::resolve::resolve_partition_streaming_forced_inside(
        &full, partition, None, None, None,
    )?;
    let fs = crate::fs::open_filesystem(
        reader,
        ctx.offset,
        ctx.type_byte,
        ctx.type_string.as_deref(),
    )
    .map_err(|e| anyhow!("opening filesystem: {e}"))?;
    Ok(OpenedFs {
        fs_type: fs.fs_type().to_string(),
        volume_label: fs.volume_label().map(|s| s.to_string()),
        total_size: fs.total_size(),
        used_size: fs.used_size(),
        fs,
        label: ctx.label,
    })
}

/// Open a write session: sandbox + verify the target image exists; the editable
/// open is deferred to `Apply`.
fn open_session(
    root: &Path,
    rel: &str,
    partition: Option<crate::cli::img_at::PartSelector>,
    staging_dir: Option<&Path>,
) -> Result<Session> {
    let image_path = sandbox_join(root, rel)?;
    let mut builder = tempfile::Builder::new();
    builder.prefix("rb-stage-");
    let staging = match staging_dir {
        Some(d) => builder
            .tempdir_in(d)
            .with_context(|| format!("creating staging dir under {}", d.display()))?,
        None => builder.tempdir().context("creating staging dir")?,
    };
    Ok(Session {
        image_path,
        partition,
        staging,
        edits: Vec::new(),
        blob_seq: 0,
    })
}

/// Replay a session's staged edits onto its image (open editable once, mutate, sync, commit).
/// A failure keeps the edits before it: a raw image is written in place, so it cannot undo them.
fn apply_session(sess: &Session) -> Result<u64> {
    let (file, ctx, commit) = crate::cli::resolve::resolve_partition_rw_forced(
        &sess.image_path,
        sess.partition.clone(),
        None,
    )?;
    // Through the context, which tells the driver where the partition ends.
    let mut fs = ctx
        .open_editable(file)
        .map_err(|e| crate::cli::resolve::write_open_error("opening filesystem for write", e))?;

    let mut count = 0u64;
    let mut new_folders: Vec<(FileEntry, PreservedDates)> = Vec::new();
    let replayed = replay_edits(&mut *fs, &sess.edits, &mut count, &mut new_folders);
    if count > 0 {
        // Last, as each child written into a folder changes its dates.
        for (folder, dates) in &new_folders {
            copy_meta::stamp_mac_dates(&mut *fs, folder, Some(dates));
        }
    }
    let sync = move || {
        let synced = fs
            .sync_metadata()
            .map_err(|e| format!("sync_metadata: {e}"));
        drop(fs);
        synced
    };
    if let Err(e) = replayed {
        let commit = || commit.commit();
        return Err(crate::cli::verbs::keep_partial(
            e, count, "edit(s)", sync, commit,
        ));
    }
    sync().map_err(|e| anyhow!("{e}"))?;
    commit.commit()?;
    Ok(count)
}

/// Apply `edits` in order, counting those that changed the volume, until one fails.
fn replay_edits(
    fs: &mut dyn EditableFilesystem,
    edits: &[StagedEdit],
    count: &mut u64,
    new_folders: &mut Vec<(FileEntry, PreservedDates)>,
) -> Result<()> {
    for edit in edits {
        match edit {
            StagedEdit::AddFile {
                dest_parent,
                name,
                blob,
                size,
                force,
                type_code,
                creator_code,
                fork_blob,
                source,
            } => {
                let parent = resolve_path(fs.as_filesystem_mut(), dest_parent)?;
                if !parent.is_directory() {
                    bail!("parent is not a directory: {dest_parent}");
                }
                if let Some(existing) = fs
                    .list_directory(&parent)
                    .map_err(|e| anyhow!("list_directory: {e}"))?
                    .into_iter()
                    .find(|e| &e.name == name)
                {
                    if !*force {
                        bail!("{} already exists (use --force)", disp(dest_parent, name));
                    }
                    fs.delete_entry(&parent, &existing)
                        .map_err(|e| anyhow!("delete existing {name}: {e}"))?;
                }
                let source = source.as_deref();
                let dates = source.and_then(PreservedDates::from_entry);
                let options = CreateFileOptions {
                    os_type: *type_code,
                    os_creator: *creator_code,
                    ..copy_meta::file_options(fs.fs_type(), source, dates.as_ref())
                };
                let mut blobf = std::fs::File::open(blob)
                    .with_context(|| format!("opening staging blob {}", blob.display()))?;
                let created = fs
                    .create_file(&parent, name, &mut blobf, *size, &options)
                    .map_err(|e| anyhow!("create_file {name}: {e}"))?;
                // The resource fork is written after the entry exists, the same
                // order the local editor uses. A filesystem without forks
                // reports Unsupported, which is only an error if a fork was
                // actually sent — copying a Mac file onto FAT should say so
                // rather than silently drop half the file.
                if let Some(fork) = fork_blob {
                    let len = std::fs::metadata(fork).map(|m| m.len()).unwrap_or(0);
                    if len > 0 {
                        let mut ff = std::fs::File::open(fork).with_context(|| {
                            format!("opening staged resource fork {}", fork.display())
                        })?;
                        fs.write_resource_fork(&created, &mut ff, len)
                            .map_err(|e| anyhow!("write_resource_fork {name}: {e}"))?;
                    }
                }
                copy_meta::finish_file(fs, &created, &options, source, dates.as_ref());
                *count += 1;
            }
            StagedEdit::Mkdir {
                parent,
                name,
                source,
            } => {
                let parent_entry = resolve_path(fs.as_filesystem_mut(), parent)?;
                if !parent_entry.is_directory() {
                    bail!("parent is not a directory: {parent}");
                }
                if let Some(existing) = fs
                    .list_directory(&parent_entry)
                    .map_err(|e| anyhow!("list_directory: {e}"))?
                    .iter()
                    .find(|e| &e.name == name)
                {
                    // A folder already there is what was asked for, as in a local apply.
                    if existing.is_directory() {
                        continue;
                    }
                    bail!("{} already exists", disp(parent, name));
                }
                let source = source.as_deref();
                let dates = source.and_then(PreservedDates::from_entry);
                let options = copy_meta::folder_options(fs.fs_type(), source, dates.as_ref());
                let created = fs
                    .create_directory(&parent_entry, name, &options)
                    .map_err(|e| anyhow!("create_directory {name}: {e}"))?;
                copy_meta::finish_folder(fs, &created, source);
                new_folders.extend(dates.map(|d| (created, d)));
                *count += 1;
            }
            StagedEdit::Delete {
                parent,
                name,
                recursive,
            } => {
                let parent_entry = resolve_path(fs.as_filesystem_mut(), parent)?;
                let found = disk_core::filesystem::lookup_child(
                    fs.as_filesystem_mut(),
                    &parent_entry,
                    name,
                )
                .map_err(|e| anyhow!("list_directory: {e}"))?;
                // Already gone: the outcome asked for, and what lets a stopped batch be retried.
                let Some(entry) = found else {
                    continue;
                };
                let deleted = if !entry.is_directory() {
                    fs.delete_entry(&parent_entry, &entry)
                } else if *recursive {
                    fs.delete_recursive(&parent_entry, &entry)
                } else {
                    bail!("{} is a directory", disp(parent, name));
                };
                deleted.map_err(|e| anyhow!("delete {name}: {e}"))?;
                *count += 1;
            }
        }
    }
    Ok(())
}

/// What [`stage_copy_local`] hands back: `(data blob, source entry, resource-fork blob)`. The fork
/// is `None` when the source has none, which a 0-byte fork also means.
type StagedCopy = (PathBuf, Box<FileEntry>, Option<PathBuf>);

/// What an on-device copy keeps of `entry`, by `cp`'s own flags.
fn local_copy_source(
    mut entry: Box<FileEntry>,
    keep_times: bool,
    skip_attrs: bool,
) -> Box<FileEntry> {
    if skip_attrs {
        let bare = FileEntry::new_file(entry.name.clone(), entry.path.clone(), entry.size, 0);
        let dated = std::mem::replace(&mut *entry, bare);
        entry.modified_unix = dated.modified_unix;
        entry.mac_dates = dated.mac_dates;
    }
    if !keep_times {
        entry.modified_unix = None;
        entry.mac_dates = None;
    }
    entry
}

/// Stage an on-device copy: extract `src_path` from the source image into a
/// staging blob in the session's staging dir, returning the blob + the source
/// file's size and type/creator (preserved for HFS-style filesystems). The blob
/// lives on the daemon, so nothing round-trips through the desktop.
fn stage_copy_local(
    root: &Path,
    src_rel: &str,
    src_partition: Option<crate::cli::img_at::PartSelector>,
    src_path: &str,
    sess: &mut Session,
) -> Result<StagedCopy> {
    let mut opened = open_image(root, src_rel, src_partition)?;
    let entry = resolve_path(&mut *opened.fs, src_path)?;
    if entry.is_directory() {
        bail!("{src_path} is a directory (recursive copy over rb:// isn't supported yet)");
    }
    let blob = sess.staging.path().join(format!("blob-{}", sess.blob_seq));
    sess.blob_seq += 1;
    let mut f = std::fs::File::create(&blob)
        .with_context(|| format!("creating staging blob {}", blob.display()))?;
    opened
        .fs
        .write_file_to(&entry, &mut f)
        .map_err(|e| anyhow!("reading {src_path}: {e}"))?;
    // A Mac source keeps most of the file in its resource fork, so an
    // image-to-image copy on the daemon has to carry it too — not just the
    // host-upload path.
    let fork_blob = if opened.fs.resource_fork_size(&entry) > 0 {
        let fork = sess.staging.path().join(format!("fork-{}", sess.blob_seq));
        sess.blob_seq += 1;
        let mut ff = std::fs::File::create(&fork)
            .with_context(|| format!("creating staging fork {}", fork.display()))?;
        opened
            .fs
            .write_resource_fork_to(&entry, &mut ff)
            .map_err(|e| anyhow!("reading resource fork of {src_path}: {e}"))?;
        Some(fork)
    } else {
        None
    };
    Ok((blob, Box::new(entry), fork_blob))
}

/// Largest single `ReadBlock` we honour — bounds one block-reader fetch so a
/// hostile `len` can't make us allocate unbounded. The reader fetches in windows
/// well under this; a larger ask is simply clamped.
const MAX_RANGE_READ: u32 = 4 * 1024 * 1024;

/// Most sectors one `ReadOpticalSectors` may ask for: the daemon reads them
/// into memory before streaming, and a client batches far below this.
#[cfg(feature = "cd-audio")]
const MAX_OPTICAL_SECTORS: u32 = 16 * 1024;

/// Largest single `WriteBlock` payload we honour. The block writer splits big
/// writes into frames well under this; a larger `len` is rejected rather than
/// silently truncated, so a desync can't corrupt the image.
const MAX_RANGE_WRITE: u32 = 4 * 1024 * 1024;

/// Open a host file as a raw block device (sandboxed): returns the open handle
/// plus its length, kept open by the caller for the session's ranged reads.
fn open_block(root: &Path, rel: &str) -> Result<(std::fs::File, u64)> {
    let full = sandbox_join(root, rel)?;
    if full.is_dir() {
        bail!("{rel} is a directory");
    }
    let f = std::fs::File::open(&full).with_context(|| format!("opening {}", full.display()))?;
    let size = f.metadata().map(|m| m.len()).unwrap_or(0);
    Ok((f, size))
}

/// Open a host file as a read-WRITE block device (sandboxed): returns the open
/// handle plus its length, kept open by the caller for in-place ranged writes
/// (remote editing). The file is opened read+write so the engine can both read
/// the existing on-disk structures and patch them; the size is fixed at open
/// (a block-tier edit never grows the file).
fn open_block_rw(root: &Path, rel: &str) -> Result<(std::fs::File, u64)> {
    let full = sandbox_join(root, rel)?;
    if full.is_dir() {
        bail!("{rel} is a directory");
    }
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&full)
        .with_context(|| format!("opening {} read-write", full.display()))?;
    let size = f.metadata().map(|m| m.len()).unwrap_or(0);
    Ok((f, size))
}

/// Open a **restore write target**: where the desktop pushes a finished disk
/// image via `WriteBlock`. For a device (`is_device`), validate against the
/// enumerated set and open it read-write (the daemon must run elevated); the
/// requested `size` is advisory and the device's real capacity is returned. For
/// an image file, create/truncate it under the serve root to exactly `size`
/// bytes and open it read-write. Destructive — restore overwrites the target.
fn open_write_target(
    root: &Path,
    path: &str,
    is_device: bool,
    size: u64,
    force: bool,
) -> Result<(std::fs::File, u64, Option<crate::os::DeviceWriteHandle>)> {
    if is_device {
        // Same validation as the read-side `open_device`: the path must match a
        // live enumerated device exactly, so this can't write an arbitrary file.
        let devices = crate::os::enumerate_devices();
        let dev = devices
            .iter()
            .find(|d| d.path.to_string_lossy() == path)
            .ok_or_else(|| anyhow!("{path:?} is not an enumerated device on this machine"))?;
        let dev_path = dev.path.clone();
        // The disk the daemon boots from is never a restore target; a peer on
        // the LAN could otherwise overwrite a MiSTer's SD card unprompted.
        if dev.is_system {
            bail!(
                "{} is the system disk of the machine running the daemon; refusing to write it",
                dev_path.display()
            );
        }
        // `open_target_for_writing` unmounts and locks; the handle goes back whole to keep that.
        let handle = crate::os::open_target_for_writing(&dev_path).with_context(|| {
            format!(
                "opening device {} for writing (the daemon may need to run as root)",
                dev_path.display()
            )
        })?;
        let dev_size = if dev.size_bytes > 0 {
            dev.size_bytes
        } else {
            crate::os::get_file_size(&handle.file, &dev_path).unwrap_or(0)
        };
        if dev_size == 0 {
            bail!("device {} reports zero size", dev_path.display());
        }
        if size > dev_size {
            bail!(
                "restore image ({size} bytes) is larger than device {} ({dev_size} bytes)",
                dev_path.display()
            );
        }
        let file = handle
            .file
            .try_clone()
            .context("duplicating the device handle")?;
        Ok((file, dev_size, Some(handle)))
    } else {
        let full = sandbox_join_create(root, path)?;
        // A restore truncates its target; an image that is already there is
        // only replaced when the client said so.
        if !force && full.exists() {
            bail!(
                "{path} already exists on the daemon; confirm the overwrite (--yes) to replace it"
            );
        }
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&full)
            .with_context(|| format!("creating image target {}", full.display()))?;
        f.set_len(size)
            .with_context(|| format!("sizing image target {} to {size} bytes", full.display()))?;
        Ok((f, size, None))
    }
}

/// Write `payload` at `offset` into an open read-write block handle. The write
/// must lie wholly within the image (`offset + payload.len() <= size`) — a
/// block-tier edit patches existing bytes and never extends the file. `len` is
/// the client's declared length; it must match the bytes actually streamed and
/// stay under [`MAX_RANGE_WRITE`].
fn write_block(
    file: &mut std::fs::File,
    size: u64,
    offset: u64,
    len: u32,
    payload: &[u8],
) -> Result<()> {
    if len > MAX_RANGE_WRITE {
        bail!("write of {len} bytes exceeds the {MAX_RANGE_WRITE}-byte limit");
    }
    if payload.len() as u64 != len as u64 {
        bail!(
            "write payload ({} bytes) does not match declared length ({len})",
            payload.len()
        );
    }
    let end = offset
        .checked_add(payload.len() as u64)
        .ok_or_else(|| anyhow!("write offset {offset} + length overflows"))?;
    if end > size {
        bail!(
            "write [{offset}, {end}) extends past the image end ({size}) - \
             block-tier edits never grow the file"
        );
    }
    file.seek(SeekFrom::Start(offset))
        .with_context(|| format!("seeking block handle to {offset} for write"))?;
    file.write_all(payload)
        .with_context(|| format!("writing {} bytes at {offset}", payload.len()))?;
    Ok(())
}

/// Open a raw physical device for read-only ranged access.
///
/// The path is **not** sandbox-joined under the serve root — a device lives at
/// `/dev/...`, outside it. Instead the path must match one of the live
/// `enumerate_devices()` entries exactly, so this verb can only ever open a real
/// disk the daemon already advertises (it can't be turned into an arbitrary-file
/// read oracle that bypasses `--root`). The device's byte length comes from the
/// platform ioctl (`os::get_file_size`) because a block device reports
/// `metadata().len() == 0`. Read-only; opening fails cleanly if the daemon lacks
/// privilege (e.g. not running as root).
fn open_device(path: &str) -> Result<(std::fs::File, u64)> {
    let devices = crate::os::enumerate_devices();
    let dev = devices
        .iter()
        .find(|d| d.path.to_string_lossy() == path)
        .ok_or_else(|| anyhow!("{path:?} is not an enumerated device on this machine"))?;
    let dev_path = dev.path.clone();
    let f = std::fs::OpenOptions::new()
        .read(true)
        .open(&dev_path)
        .with_context(|| {
            format!(
                "opening device {} (the daemon may need to run as root)",
                dev_path.display()
            )
        })?;
    // Prefer the enumerated size; fall back to the ioctl probe if it's 0.
    let size = if dev.size_bytes > 0 {
        dev.size_bytes
    } else {
        crate::os::get_file_size(&f, &dev_path).unwrap_or(0)
    };
    if size == 0 {
        bail!("device {} reports zero size", dev_path.display());
    }
    Ok((f, size))
}

/// Read up to `len` bytes from an open block handle at `offset`. A read at/after
/// EOF returns an empty/short buffer rather than erroring — the block reader
/// treats that as EOF.
fn read_block(file: &mut std::fs::File, size: u64, offset: u64, len: u32) -> Result<Vec<u8>> {
    if offset >= size {
        return Ok(Vec::new());
    }
    let want = len.min(MAX_RANGE_READ) as u64;
    let avail = (size - offset).min(want) as usize;
    file.seek(SeekFrom::Start(offset))
        .with_context(|| format!("seeking block handle to {offset}"))?;
    let mut buf = vec![0u8; avail];
    file.read_exact(&mut buf)
        .with_context(|| format!("reading {avail} bytes at {offset}"))?;
    Ok(buf)
}

/// List a directory on the host filesystem (sandboxed to the serve root).
fn list_host_dir(root: &Path, rel: &str) -> Result<Vec<WireEntry>> {
    let dir = sandbox_dir(root, rel)?;
    if !dir.is_dir() {
        bail!("{rel} is not a directory");
    }
    let rel_disp = rel.trim_end_matches('/');
    let mut out = Vec::new();
    for ent in
        std::fs::read_dir(&dir).with_context(|| format!("reading host dir {}", dir.display()))?
    {
        let ent = ent?;
        let name = ent.file_name().to_string_lossy().to_string();
        let ft = ent.file_type()?;
        let kind = if ft.is_dir() {
            WireKind::Dir
        } else if ft.is_symlink() {
            WireKind::Symlink
        } else {
            WireKind::File
        };
        let size = ent.metadata().map(|m| m.len()).unwrap_or(0);
        let path = if rel_disp.is_empty() {
            format!("/{name}")
        } else {
            format!("{rel_disp}/{name}")
        };
        out.push(WireEntry {
            name,
            path,
            kind,
            size,
            type_code: None,
            creator_code: None,
            prodos_file_type: None,
            symlink_target: None,
            resource_fork_size: None,
            meta: None,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// Classify a host path: `(exists, is_dir)`. A path that escapes the serve root
/// is an error; a missing path is `(false, false)`.
fn host_stat(root: &Path, rel: &str) -> Result<(bool, bool)> {
    let rel = rel.trim_start_matches('/');
    // Refused by its spelling, before the disk is asked, so the answer says nothing (RMT-018).
    if rel.split(['/', '\\']).any(|c| c == "..") || (cfg!(windows) && rel.contains(':')) {
        bail!("path {rel:?} escapes the serve root");
    }
    let joined = if rel.is_empty() {
        root.to_path_buf()
    } else {
        root.join(rel)
    };
    match joined.canonicalize() {
        // A link out of the root reads as absent, whether or not its target exists.
        Ok(canon) if canon.starts_with(root) => Ok((true, canon.is_dir())),
        _ => Ok((false, false)),
    }
}

/// Message returned when a write is attempted on a read-only daemon.
const READ_ONLY_MSG: &str = "daemon is read-only; restart it without --read-only to allow writes";

/// Create a directory on the host FS under the serve root (the `MkdirHost`
/// handler). Idempotent — an existing directory is success. The parent must
/// already exist, which the copy engine guarantees by creating a tree top-down
/// (and which `sandbox_join_create` requires anyway).
fn mkdir_host(root: &Path, rel: &str) -> Result<()> {
    let full = sandbox_join_create(root, rel)?;
    match std::fs::create_dir(&full) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && full.is_dir() => Ok(()),
        Err(e) => Err(anyhow!("creating directory {rel:?}: {e}")),
    }
}

/// Resolve and open a host-FS write target under the serve root, ready to
/// receive a `WriteHostFile` body. Fails **before any body is read** when the
/// path escapes the sandbox, its parent is missing, it is an existing directory,
/// or it already exists and `force` is false — the caller drains the body on
/// that failure to keep the stream framed.
fn host_write_target(
    root: &Path,
    rel: &str,
    force: bool,
) -> Result<(std::fs::File, PathBuf, PathBuf)> {
    let full = sandbox_join_create(root, rel)?;
    if full.is_dir() {
        bail!("{rel} is a directory");
    }
    if full.exists() && !force {
        bail!("{rel} already exists");
    }
    let name = full
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let part = full.with_file_name(format!(".{name}.rb-part"));
    if std::fs::symlink_metadata(&part).is_ok_and(|m| m.file_type().is_symlink()) {
        bail!("{rel}: a symlink sits where the upload is staged");
    }
    let f = std::fs::File::create(&part).with_context(|| format!("creating host file {rel}"))?;
    Ok((f, part, full))
}

/// Like `sandbox_join` but allows the root itself (empty `rel`) — for browsing
/// host directories rather than opening an image file.
fn sandbox_dir(root: &Path, rel: &str) -> Result<PathBuf> {
    let rel = rel.trim_start_matches('/');
    let joined = if rel.is_empty() {
        root.to_path_buf()
    } else {
        root.join(rel)
    };
    let canon = joined
        .canonicalize()
        .with_context(|| format!("resolving host path {rel:?} under serve root"))?;
    if !canon.starts_with(root) {
        bail!("path {rel:?} escapes the serve root");
    }
    Ok(canon)
}

/// Resolve a wire path under the serve root and refuse anything that escapes
/// it (`..`, absolute paths, symlinks out). The wire path is slash-separated
/// with a leading `/`; we treat it as relative to `root`.
fn sandbox_join(root: &Path, rel: &str) -> Result<PathBuf> {
    let rel = rel.trim_start_matches('/');
    if rel.is_empty() {
        bail!("no image path given");
    }
    let joined = root.join(rel);
    let canon = joined
        .canonicalize()
        .with_context(|| format!("resolving {rel:?} under serve root"))?;
    if !canon.starts_with(root) {
        bail!("path {rel:?} escapes the serve root");
    }
    Ok(canon)
}

/// Resolve a wire path under the serve root for a file that may **not exist
/// yet** (a restore target). Canonicalizes the parent directory (which must
/// exist and stay under the root) and appends the final component, so the
/// not-yet-created target still can't escape the sandbox via `..` or a symlink.
fn sandbox_join_create(root: &Path, rel: &str) -> Result<PathBuf> {
    let rel = rel.trim_start_matches('/');
    if rel.is_empty() {
        bail!("no target path given");
    }
    let joined = root.join(rel);
    let parent = joined
        .parent()
        .ok_or_else(|| anyhow!("target path {rel:?} has no parent directory"))?;
    let file_name = joined
        .file_name()
        .ok_or_else(|| anyhow!("target path {rel:?} has no file name"))?;
    let canon_parent = parent
        .canonicalize()
        .with_context(|| format!("resolving parent of {rel:?} under serve root"))?;
    if !canon_parent.starts_with(root) {
        bail!("target path {rel:?} escapes the serve root");
    }
    let target = canon_parent.join(file_name);
    // Create and truncate follow a final symlink, which can point anywhere (RMT-004).
    if std::fs::symlink_metadata(&target).is_ok_and(|m| m.file_type().is_symlink()) {
        bail!("target path {rel:?} is a symlink; write to the file it names instead");
    }
    Ok(target)
}

/// Join a parent dir + name for display, avoiding a doubled slash at root.
fn disp(parent: &str, name: &str) -> String {
    if parent.ends_with('/') {
        format!("{parent}{name}")
    } else {
        format!("{parent}/{name}")
    }
}

/// List a directory inside an opened image, projected to wire entries.
fn list_dir(fs: &mut dyn Filesystem, path: &str) -> Result<Vec<WireEntry>> {
    let entry = resolve_path(fs, path)?;
    if !entry.is_directory() {
        bail!("{path} is not a directory");
    }
    let children = fs
        .list_directory(&entry)
        .map_err(|e| anyhow!("list_directory: {e}"))?;
    Ok(children.iter().map(WireEntry::from_entry).collect())
}

#[cfg(test)]
mod incremental_tests {
    use super::*;

    const MANIFEST: &str = r#"{
  "manifest_version": 1,
  "filesystem": "fat16",
  "system": {
    "mbr_boot_code_crc": "aed2dfe7",
    "boot_sectors_crc": "4b0f3e71",
    "sysfiles": [
      {"name": "IO.SYS", "size": 8192, "mtime": "2026-06-25T16:24:30", "attr": 32, "first_cluster": 2, "contiguous": true, "hash": "beac2c52"}
    ]
  },
  "files": [
    {"path": "\\IO.SYS", "size": 8192, "mtime": "2026-06-25T16:24:30", "attr": 32, "start_cluster": 2},
    {"path": "\\REPORT.TXT", "size": 4096, "mtime": "2026-06-25T16:24:30", "attr": 32, "start_cluster": 40}
  ]
}
"#;

    /// Pack a one-partition manifest into a prior `.cbk`, then diff a staging dir
    /// against it — identical staged manifest reads back "unchanged"; a modified
    /// one is counted. Exercises the .cbk read + manifest-member matching glue.
    #[test]
    fn compare_to_prior_cbk_detects_unchanged_and_changed() {
        let prior_folder = tempfile::tempdir().unwrap();
        std::fs::write(prior_folder.path().join("manifest-0.json"), MANIFEST).unwrap();
        // pack_folder_to_cbk requires a metadata.json to exist (packed as a member).
        std::fs::write(prior_folder.path().join("metadata.json"), b"{}").unwrap();
        std::fs::write(prior_folder.path().join("mbr.bin"), [0u8; 512]).unwrap();
        let cbk = tempfile::NamedTempFile::new().unwrap().into_temp_path();
        crate::rbformats::cbk::pack_folder_to_cbk(prior_folder.path(), &cbk).unwrap();

        // Unchanged: staged manifest identical to the prior's.
        let same = tempfile::tempdir().unwrap();
        std::fs::write(same.path().join("manifest-0.json"), MANIFEST).unwrap();
        let diffs = compare_to_prior_cbk(same.path(), &cbk).unwrap();
        assert_eq!(diffs.len(), 1);
        assert_eq!(diffs[0].0, 0);
        assert!(diffs[0].1.is_unchanged(), "{:?}", diffs[0].1);

        // Changed: REPORT.TXT grows.
        let changed = tempfile::tempdir().unwrap();
        let modified = MANIFEST.replace(
            r#""path": "\\REPORT.TXT", "size": 4096"#,
            r#""path": "\\REPORT.TXT", "size": 9000"#,
        );
        std::fs::write(changed.path().join("manifest-0.json"), modified).unwrap();
        let diffs = compare_to_prior_cbk(changed.path(), &cbk).unwrap();
        assert_eq!(diffs.len(), 1);
        assert!(!diffs[0].1.is_unchanged());
        assert_eq!(diffs[0].1.files_changed, 1);
        assert!(!diffs[0].1.bootability_changed);
    }
}
