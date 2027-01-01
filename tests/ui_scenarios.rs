//! Tier A UI tests: replay TOML scenarios from `tests/ui_scenarios/` against view-models.
//!
//! An integration test, so it builds against the library alone: `rb-cli-vintage`
//! runs it on Rust 1.73 too, where the library's own unit tests don't build.
//!
//! A scenario names a view-model (`vm`) and a list of steps. Each step may
//! send an `action` (with an optional `arg`), check the effects it returned
//! (`effects`, by kind: `CopyToClipboard`, `PickFile`, ...), wait for running
//! jobs to end (`settle = true`), and check state (`expect`, a table of probe
//! names to values; a string starting with `~` matches as a substring).
//! Probes and actions are each view-model's own vocabulary,
//! listed on its `Target` impl below. Scenarios use widget-level intents only,
//! never toolkit details, so the same files can later drive real shells (§6).

use std::path::{Path, PathBuf};

use serde::Deserialize;
use toml::Value;

use rusty_backup::controller::app::{AppAction, AppController, AppTab, DropTargets};
use rusty_backup::controller::{Controller, Effect};
use rusty_backup::model::job::{Job, JobCtx, Status};

#[derive(Debug, Deserialize)]
struct Scenario {
    name: String,
    vm: String,
    /// Cargo features the view-model needs; a build without one skips the scenario.
    #[serde(default)]
    requires: Vec<String>,
    #[serde(default)]
    step: Vec<Step>,
}

/// Whether this build has a feature a scenario `requires`.
fn has_feature(name: &str) -> bool {
    name == "optical" && cfg!(all(feature = "optical", feature = "native-zstd"))
}

#[derive(Debug, Deserialize)]
struct Step {
    action: Option<String>,
    arg: Option<Value>,
    effects: Option<Vec<String>>,
    #[serde(default)]
    settle: bool,
    expect: Option<toml::value::Table>,
}

/// A view-model as the scenario runner drives it.
trait Target {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String>;
    fn probe(&self, name: &str) -> Result<Value, String>;
    /// Block until no job this view-model started is running, then tick.
    fn settle(&mut self) -> Vec<Effect>;
}

fn effect_kind(e: &Effect) -> &'static str {
    match e {
        Effect::PickFile(_) => "PickFile",
        Effect::PickFolder(_) => "PickFolder",
        Effect::Confirm(_) => "Confirm",
        Effect::AskPassword(_) => "AskPassword",
        Effect::AskText(_) => "AskText",
        Effect::Choose(_) => "Choose",
        Effect::Message(_) => "Message",
        Effect::OpenUrl(_) => "OpenUrl",
        Effect::CopyToClipboard(_) => "CopyToClipboard",
        Effect::CloseScreen => "CloseScreen",
        Effect::Quit => "Quit",
    }
}

fn arg_str(arg: Option<&Value>) -> Result<&str, String> {
    arg.and_then(Value::as_str)
        .ok_or_else(|| "this action needs a string `arg`".to_string())
}

/// `AppController`. Actions: `CopyLog`, `ClearLog`, `SetLogAutoScroll` (bool arg), `SelectTab`
/// (`backup`, `restore`, `inspect`, `optical`, `archives`), `Drop` (a path, with no tab busy),
/// `ShareBackup` (a folder a tab opened) / `AdoptBackup` (an empty tab asks), `CloseBackup`, and
/// the test-only `LogInfo` / `LogWarn` / `LogError` (string arg). Probes: `log_lines`,
/// `log_text`, `log_auto_scroll`, `jobs_running`, `active_tab`, `last_route`, `shared_backup`.
impl Target for AppController {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        let a = match action {
            "CopyLog" => AppAction::CopyLog,
            "ClearLog" => AppAction::ClearLog,
            "SetLogAutoScroll" => AppAction::SetLogAutoScroll(
                arg.and_then(Value::as_bool)
                    .ok_or("SetLogAutoScroll needs a bool `arg`")?,
            ),
            "SelectTab" => AppAction::SelectTab(match arg_str(arg)? {
                "backup" => AppTab::Backup,
                "restore" => AppTab::Restore,
                "build" => AppTab::Build,
                "inspect" => AppTab::Inspect,
                "convert" => AppTab::Convert,
                "optical" => AppTab::Optical,
                "archives" => AppTab::Archives,
                other => return Err(format!("no tab {other:?}")),
            }),
            "Drop" => {
                let route = self.route_drop(PathBuf::from(arg_str(arg)?), DropTargets::default());
                self.log.info(format!("route: {route:?}"));
                return Ok(Vec::new());
            }
            "ShareBackup" | "AdoptBackup" => {
                let loaded =
                    (action == "ShareBackup").then(|| PathBuf::from(arg_str(arg).unwrap_or("")));
                let step = self.share_backup(loaded, action == "AdoptBackup");
                self.log.info(format!("share: {step:?}"));
                return Ok(Vec::new());
            }
            "CloseBackup" => {
                self.close_shared_backup();
                return Ok(Vec::new());
            }
            "LogInfo" => {
                self.log.info(arg_str(arg)?);
                return Ok(Vec::new());
            }
            "LogWarn" => {
                self.log.warn(arg_str(arg)?);
                return Ok(Vec::new());
            }
            "LogError" => {
                self.log.error(arg_str(arg)?);
                return Ok(Vec::new());
            }
            other => return Err(format!("AppController has no action {other:?}")),
        };
        Ok(self.apply(a))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "log_lines" => Value::Integer(self.log.entries().len() as i64),
            "log_text" => Value::String(self.log.to_text()),
            "log_auto_scroll" => Value::Boolean(self.log_auto_scroll()),
            "jobs_running" => Value::Integer(self.jobs().running().len() as i64),
            "active_tab" => Value::String(format!("{:?}", self.active_tab())),
            "shared_backup" => Value::String(
                self.shared_backup()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default(),
            ),
            other => return Err(format!("AppController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        while !self.jobs().is_idle() {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        self.tick()
    }
}

/// A test-only view-model over one job, for the job lifecycle scenarios.
/// Actions: `Start` (arg: `ok`, `error`, `panic` or `wait_for_cancel`), `Cancel`.
/// Probes: `status` (`idle`, `running`, `done`, `failed`, `cancelled`), `error`, `result`.
struct JobProbeController {
    app: AppController,
    job: Option<Job<String>>,
}

impl Target for JobProbeController {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        match action {
            "Start" => {
                let kind = arg_str(arg)?.to_string();
                let body = move |ctx: &JobCtx| -> anyhow::Result<String> {
                    ctx.set_phase("Working");
                    match kind.as_str() {
                        "ok" => Ok("finished".to_string()),
                        "error" => anyhow::bail!("the disk is full"),
                        "panic" => panic!("index out of bounds"),
                        "wait_for_cancel" => loop {
                            ctx.check_cancel()?;
                            std::thread::sleep(std::time::Duration::from_millis(1));
                        },
                        other => anyhow::bail!("unknown Start kind {other:?}"),
                    }
                };
                let job = self
                    .app
                    .jobs()
                    .spawn("Probe", Vec::new(), self.app.notify(), body)
                    .map_err(|e| e.to_string())?;
                self.job = Some(job);
                Ok(Vec::new())
            }
            "Cancel" => {
                self.job.as_ref().ok_or("no job to cancel")?.cancel();
                Ok(Vec::new())
            }
            other => Err(format!("JobProbeController has no action {other:?}")),
        }
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        let snap = self.job.as_ref().map(Job::snapshot);
        Ok(match name {
            "status" => Value::String(
                match snap.as_ref().map(|s| &s.status) {
                    None => "idle",
                    Some(Status::Running) => "running",
                    Some(Status::Done) => "done",
                    Some(Status::Failed(_)) => "failed",
                    Some(Status::Cancelled) => "cancelled",
                }
                .to_string(),
            ),
            "error" => Value::String(match snap.map(|s| s.status) {
                Some(Status::Failed(msg)) => msg,
                _ => String::new(),
            }),
            "result" => Value::String(
                self.job
                    .as_ref()
                    .and_then(|j| j.take_result())
                    .unwrap_or_default(),
            ),
            other => return Err(format!("JobProbeController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        if let Some(job) = &self.job {
            job.wait();
        }
        self.app.settle()
    }
}

/// `InspectController`. Actions: `OpenImage` (arg: a path, or `$blank_fat` for a fresh 2 MiB FAT
/// image), `Close`, `Reinspect`, `Check` (arg: row number from 0), `SetBrowseDirty` (bool), `Confirm`
/// (bool, answers the pending question), `OpenExport`, `ExportFormat` (a label from the window's
/// list), `ExportWholeDisk` (bool), `ExportSizeMode` / `ExportCustomMib` (the first row). Probes:
/// `source`, `source_label`, `can_close`, `partitions`, `superfloppy`, `error`, `check_clean`,
/// `export_format`, `export_whole_disk`, `export_modes`, `export_size_mib`, `log`.
/// The table editor: `OpenImage` also takes `$mbr_gap` (16 MiB, one 4 MiB FAT16 partition, the
/// rest free); actions `EditTable`, `AddPartition`, `CloseEditor`, `TableMode` (row 0: `Original`,
/// `Custom`), `TableDelete` / `TableUndo` (a row), `TableAdd`, `TableValidate`, `ApplyTable`;
/// probes `can_add_partition`, `editor_open`, `table_rows`, `table_modes` (row 0's choices),
/// `table_can_delete` (row 0), `table_can_apply`, `table_errors`, `convert_source`, `alto_source`.
/// The source and the list: `ChooseImage`, `ChooseBackupFolder`, `Select` (a partition index);
/// probes `selected` (-1 for none), `row_number`, `row_volume` (row 0), `layout_segments`.
/// `$lvm2` is tests/fixtures/test_lvm2.img.zst, `$md` tests/fixtures/md/parts.img.zst; probes `rows` and `last_row_number` read the list.
/// `$isohybrid` is an MBR stick whose 0x17 partition is ISO 9660; probes `row_type` (row 0's
/// type) and `browse_root` (the root of the last browse the shell was asked to open).
/// The browse view's partition switcher: `OpenImage` `$two_fat` (two FAT16 partitions),
/// `Browse` / `SwitchBrowse` (a row); probes `browse_choices`, `browsing` (a row, -1 for none),
/// `requests` (the host requests of the last action: `close`, `open`, comma-separated).
struct InspectTarget {
    ctl: rusty_backup::controller::inspect::InspectController,
    dir: tempfile::TempDir,
    asked: Option<&'static str>,
    log: Vec<String>,
    can_add: bool,
    layout_segments: usize,
    requests: Vec<&'static str>,
    /// The root of the last browse the controller asked the shell to open, or its error.
    browse_root: String,
}

impl InspectTarget {
    fn new() -> Self {
        use rusty_backup::controller::inspect::{
            InspectController, InspectServices, JobRegistry, NoNotify,
        };
        InspectTarget {
            ctl: InspectController::new(InspectServices {
                jobs: JobRegistry::new(),
                notify: std::sync::Arc::new(NoNotify),
            }),
            dir: tempfile::tempdir().expect("temp dir"),
            asked: None,
            log: Vec::new(),
            can_add: false,
            layout_segments: 0,
            requests: Vec::new(),
            browse_root: String::new(),
        }
    }

    fn first_row(&self) -> Result<rusty_backup::controller::inspect::PartitionRow, String> {
        self.ctl.rows().into_iter().next().ok_or("no rows".into())
    }

    fn note(&mut self, fx: Vec<Effect>) -> Vec<Effect> {
        for e in &fx {
            if let Effect::Confirm(c) = e {
                self.asked = Some(c.purpose);
            }
        }
        self.log
            .extend(self.ctl.take_log().into_iter().map(|(_, m)| m));
        self.can_add = self.ctl.can_add_partition();
        self.layout_segments = self.ctl.layout().len();
        use rusty_backup::controller::inspect::HostRequest;
        let reqs = self.ctl.take_requests().into_iter();
        let mut root = None;
        self.requests = reqs
            .filter_map(|r| match r {
                HostRequest::CloseBrowse => Some("close"),
                HostRequest::OpenBrowse(open) => {
                    root = Some(list_session_root(&open.session));
                    Some("open")
                }
                _ => None,
            })
            .collect();
        if let Some(root) = root {
            self.browse_root = root;
        }
        fx
    }

    /// An isohybrid stick: one 0x17 partition at LBA 64 holding ISO 9660 (HELLO.TXT, DOCS), with
    /// a decoy whole-disk descriptor set at its sector 0, as xorriso writes one.
    fn isohybrid(&self) -> Result<PathBuf, String> {
        const S: usize = 2048;
        let record = |name: &[u8], lba: u32, size: u32, dir: bool| {
            let len = 33 + name.len() + (1 - name.len() % 2);
            let mut r = vec![0u8; len];
            r[0] = len as u8;
            r[2..6].copy_from_slice(&lba.to_le_bytes());
            r[6..10].copy_from_slice(&lba.to_be_bytes());
            r[10..14].copy_from_slice(&size.to_le_bytes());
            r[14..18].copy_from_slice(&size.to_be_bytes());
            r[25] = if dir { 2 } else { 0 };
            r[32] = name.len() as u8;
            r[33..].copy_from_slice(&[name, &[0u8][..1 - name.len() % 2]].concat());
            r
        };
        let pvd = |id: &[u8], root: u32, space: u32| {
            let mut v = vec![0u8; S];
            v[0] = 1;
            v[1..7].copy_from_slice(b"CD001\x01");
            v[40..72].fill(b' ');
            v[40..40 + id.len()].copy_from_slice(id);
            v[80..84].copy_from_slice(&space.to_le_bytes());
            v[84..88].copy_from_slice(&space.to_be_bytes());
            v[128..130].copy_from_slice(&(S as u16).to_le_bytes());
            v[130..132].copy_from_slice(&(S as u16).to_be_bytes());
            v[156..190].copy_from_slice(&record(&[0], root, S as u32, true));
            v
        };
        let hello = b"hello\n";
        let mut vol = vec![0u8; 21 * S];
        vol[..S].copy_from_slice(&pvd(b"WHOLEDISK", 99, 9999));
        vol[16 * S..17 * S].copy_from_slice(&pvd(b"ISOPART", 18, 21));
        vol[17 * S..17 * S + 7].copy_from_slice(b"\xFFCD001\x01");
        let root = [
            record(&[0], 18, S as u32, true),
            record(&[1], 18, S as u32, true),
            record(b"DOCS", 20, S as u32, true),
            record(b"HELLO.TXT;1", 19, hello.len() as u32, false),
        ]
        .concat();
        vol[18 * S..18 * S + root.len()].copy_from_slice(&root);
        vol[19 * S..19 * S + hello.len()].copy_from_slice(hello);
        let docs = [
            record(&[0], 20, S as u32, true),
            record(&[1], 18, S as u32, true),
        ]
        .concat();
        vol[20 * S..20 * S + docs.len()].copy_from_slice(&docs);
        let mut bytes = vec![0u8; 64 * 512];
        bytes[0x1BE] = 0x80;
        bytes[0x1BE + 4] = 0x17;
        bytes[0x1BE + 8..0x1BE + 12].copy_from_slice(&64u32.to_le_bytes());
        bytes[0x1BE + 12..0x1BE + 16].copy_from_slice(&((vol.len() / 512) as u32).to_le_bytes());
        bytes[510] = 0x55;
        bytes[511] = 0xAA;
        bytes.extend_from_slice(&vol);
        let p = self.dir.path().join("isohybrid.img");
        std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
        Ok(p)
    }

    /// A 16 MiB MBR disk with two 6 MiB FAT16 partitions, ONE and TWO.
    fn two_fat(&self) -> Result<PathBuf, String> {
        let mut bytes = vec![0u8; 16 << 20];
        for (i, label) in ["ONE", "TWO"].into_iter().enumerate() {
            let vol =
                fs_pc::fat::create_blank_fat(6 << 20, Some(label)).map_err(|e| e.to_string())?;
            let lba = 2048 + i * (6 << 20) / 512;
            bytes[lba * 512..lba * 512 + vol.len()].copy_from_slice(&vol);
            let e = 0x1BE + i * 16;
            bytes[e + 4] = 0x06;
            bytes[e + 8..e + 12].copy_from_slice(&(lba as u32).to_le_bytes());
            bytes[e + 12..e + 16].copy_from_slice(&((vol.len() / 512) as u32).to_le_bytes());
        }
        bytes[510] = 0x55;
        bytes[511] = 0xAA;
        let p = self.dir.path().join("two.img");
        std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
        Ok(p)
    }

    /// The partition index of list row `arg`.
    fn row_index(&self, arg: Option<&Value>) -> Result<usize, String> {
        let row = arg.and_then(Value::as_integer).ok_or("needs a row")? as usize;
        Ok(self.ctl.listed().nth(row).ok_or("no such row")?.index)
    }

    /// A 16 MiB MBR disk: one 4 MiB FAT16 partition at LBA 2048, the rest free.
    fn mbr_gap(&self) -> Result<PathBuf, String> {
        let vol = fs_pc::fat::create_blank_fat(4 << 20, Some("GAP")).map_err(|e| e.to_string())?;
        let mut bytes = vec![0u8; 16 << 20];
        bytes[2048 * 512..2048 * 512 + vol.len()].copy_from_slice(&vol);
        bytes[0x1BE + 4] = 0x06;
        bytes[0x1BE + 8..0x1BE + 12].copy_from_slice(&2048u32.to_le_bytes());
        bytes[0x1BE + 12..0x1BE + 16].copy_from_slice(&((vol.len() / 512) as u32).to_le_bytes());
        bytes[510] = 0x55;
        bytes[511] = 0xAA;
        let p = self.dir.path().join("gap.img");
        std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
        Ok(p)
    }

    /// The table editor's actions.
    fn table_act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::inspect::InspectAction;
        use rusty_backup::controller::partition_edit::{SizeMode, TableEditAction};
        let row = || arg.and_then(Value::as_integer).map(|n| n as usize);
        let a = match action {
            "EditTable" => InspectAction::EditTable,
            "AddPartition" => InspectAction::AddPartition,
            "CloseEditor" => InspectAction::CloseEditor,
            "TableMode" => InspectAction::Table(TableEditAction::SetSizeMode {
                row: 0,
                mode: match arg_str(arg)? {
                    "Original" => SizeMode::Original,
                    "Custom" => SizeMode::Custom,
                    other => return Err(format!("no table size mode {other:?}")),
                },
            }),
            "TableDelete" => InspectAction::Table(TableEditAction::Delete(row().ok_or("a row")?)),
            "TableUndo" => InspectAction::Table(TableEditAction::Undo(row().ok_or("a row")?)),
            "TableAdd" => InspectAction::Table(TableEditAction::Add),
            "TableValidate" => InspectAction::Table(TableEditAction::Validate),
            _ => InspectAction::ApplyTableEdits,
        };
        let fx = self.ctl.apply(a);
        Ok(self.note(fx))
    }

    fn table_probe(&self, name: &str) -> Result<Value, String> {
        let view = self.ctl.table_editor();
        let first = view.as_ref().and_then(|v| v.rows.first().cloned());
        Ok(match name {
            "can_add_partition" => Value::Boolean(self.can_add),
            "editor_open" => Value::Boolean(view.is_some()),
            "table_rows" => Value::Integer(view.as_ref().map_or(0, |v| v.rows.len() as i64)),
            "table_modes" => Value::String(
                first
                    .map(|r| {
                        r.mode_choices()
                            .iter()
                            .map(|m| m.label())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
                    .join(","),
            ),
            "table_can_delete" => Value::Boolean(first.is_some_and(|r| r.can_delete())),
            "table_can_apply" => Value::Boolean(view.as_ref().is_some_and(|v| v.can_apply)),
            "table_errors" => Value::String(view.map(|v| v.errors.join("; ")).unwrap_or_default()),
            "convert_source" => Value::Boolean(self.ctl.convert_source().is_some()),
            _ => Value::Boolean(self.ctl.alto_resize_source().is_ok()),
        })
    }
}

impl InspectTarget {
    /// The Export window's settings as a shell edits them.
    fn export_edit(&mut self, action: &str, arg: Option<&Value>) -> Result<(), String> {
        use rusty_backup::controller::inspect::{SizeMode, EXPORT_FORMATS};
        let s = self.ctl.export_settings_mut();
        match action {
            "ExportFormat" => {
                let label = arg_str(arg)?;
                let c = EXPORT_FORMATS
                    .iter()
                    .find(|c| c.label == label)
                    .ok_or_else(|| format!("no format {label:?}"))?;
                s.format = c.format;
            }
            "ExportWholeDisk" => s.set_whole_disk(arg.and_then(Value::as_bool).ok_or("bool")?),
            "ExportSizeMode" => {
                let mode = match arg_str(arg)? {
                    "Original" => SizeMode::Original,
                    "Minimum" => SizeMode::Minimum,
                    "Custom" => SizeMode::Custom,
                    other => return Err(format!("no size mode {other:?}")),
                };
                s.configs.first_mut().ok_or("no rows")?.set_choice(mode);
            }
            _ => {
                let mib = arg.and_then(Value::as_integer).ok_or("needs a number")?;
                s.configs.first_mut().ok_or("no rows")?.custom_size_mib = mib as u32;
            }
        }
        Ok(())
    }

    fn export_probe(&self, name: &str) -> Result<Value, String> {
        use rusty_backup::controller::inspect::EXPORT_FORMATS;
        let s = self.ctl.export_settings();
        Ok(match name {
            "export_format" => Value::String(
                EXPORT_FORMATS
                    .iter()
                    .find(|c| c.format == s.format)
                    .map_or("", |c| c.label)
                    .to_string(),
            ),
            "export_whole_disk" => Value::Boolean(s.whole_disk),
            "export_modes" => {
                let cfg = s.configs.first().ok_or("no rows")?;
                let modes: Vec<String> = cfg
                    .mode_choices()
                    .iter()
                    .map(|m| format!("{m:?}"))
                    .collect();
                Value::String(modes.join(","))
            }
            _ => {
                let cfg = s.configs.first().ok_or("no rows")?;
                Value::Integer((cfg.effective_size() / (1024 * 1024)) as i64)
            }
        })
    }
}

impl Target for InspectTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::inspect::{InspectAction, InspectSource};
        let a = match action {
            "OpenImage" => {
                let arg = arg_str(arg)?;
                let path = if arg == "$blank_fat" {
                    let p = self.dir.path().join("vol.img");
                    let bytes = fs_pc::fat::create_blank_fat(2 * 1024 * 1024, Some("T"))
                        .map_err(|e| e.to_string())?;
                    std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                    p
                } else if arg == "$ntfs" {
                    let p = self.dir.path().join("ntfs.img");
                    let mut f = std::fs::File::create(&p).map_err(|e| e.to_string())?;
                    fs_pc::ntfs_format::create_blank_ntfs(&mut f, 16 << 20, 64, None)
                        .map_err(|e| e.to_string())?;
                    p
                } else if arg == "$mbr_gap" {
                    self.mbr_gap()?
                } else if arg == "$two_fat" {
                    self.two_fat()?
                } else if arg == "$isohybrid" {
                    self.isohybrid()?
                } else if arg == "$lvm2" || arg == "$md" {
                    let file = match arg {
                        "$md" => "../fixtures/md/parts.img.zst",
                        _ => "../fixtures/test_lvm2.img.zst",
                    };
                    let fixture = scenario_dir().join(file);
                    let packed = std::fs::read(fixture).map_err(|e| e.to_string())?;
                    let p = self.dir.path().join("volumes.img");
                    let raw = zstd::decode_all(&packed[..]).map_err(|e| e.to_string())?;
                    std::fs::write(&p, raw).map_err(|e| e.to_string())?;
                    p
                } else {
                    PathBuf::from(arg)
                };
                InspectAction::Open(InspectSource::Image { path, temp: None })
            }
            "Close" => InspectAction::Close,
            "Reinspect" => InspectAction::Reinspect,
            "ChooseImage" => InspectAction::ChooseImage,
            "ChooseBackupFolder" => InspectAction::ChooseBackupFolder,
            "Select" => {
                let index = arg
                    .and_then(Value::as_integer)
                    .ok_or("Select needs an index")?;
                InspectAction::SelectPartition(Some(index as usize))
            }
            "Check" => {
                let row = arg.and_then(Value::as_integer).ok_or("Check needs a row")? as usize;
                let index = self.ctl.partitions().get(row).ok_or("no such row")?.index;
                InspectAction::Check(index)
            }
            "NtfsVersion" => InspectAction::NtfsVersion(self.row_index(arg)?),
            "Choose" => InspectAction::Chose {
                purpose: rusty_backup::controller::inspect::purpose::NTFS_VERSION,
                choice: arg.and_then(Value::as_integer).ok_or("needs a number")? as usize,
            },
            "Browse" => InspectAction::Browse(self.row_index(arg)?),
            "SwitchBrowse" => InspectAction::SwitchBrowse(self.row_index(arg)?),
            "SetBrowseDirty" => {
                self.ctl
                    .set_browse_dirty(arg.and_then(Value::as_bool).ok_or("needs a bool")?);
                return Ok(Vec::new());
            }
            "Confirm" => InspectAction::Confirmed {
                purpose: self.asked.take().ok_or("nothing was asked")?,
                yes: arg.and_then(Value::as_bool).ok_or("needs a bool")?,
            },
            "OpenExport" => InspectAction::OpenExport,
            "ExportFormat" | "ExportWholeDisk" | "ExportSizeMode" | "ExportCustomMib" => {
                return self.export_edit(action, arg).map(|_| Vec::new());
            }
            "EditTable" | "AddPartition" | "CloseEditor" | "TableMode" | "TableDelete"
            | "TableUndo" | "TableAdd" | "TableValidate" | "ApplyTable" => {
                return self.table_act(action, arg);
            }
            other => return Err(format!("InspectController has no action {other:?}")),
        };
        let fx = self.ctl.apply(a);
        Ok(self.note(fx))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "source" => Value::String(
                if self.ctl.image_path().is_some() {
                    "image"
                } else if self.ctl.has_source() {
                    "other"
                } else {
                    "none"
                }
                .to_string(),
            ),
            "partitions" => Value::Integer(self.ctl.partitions().len() as i64),
            "superfloppy" => {
                Value::Boolean(self.ctl.table_summary().is_some_and(|t| t.superfloppy))
            }
            "error" => Value::String(self.ctl.last_error().unwrap_or("").to_string()),
            "source_label" => Value::String(self.ctl.source_label(&[])),
            "selected" => Value::Integer(self.ctl.selected_partition().map_or(-1, |i| i as i64)),
            "row_number" => Value::String(self.first_row()?.number),
            "row_volume" => Value::String(self.first_row()?.volume),
            "row_type" => Value::String(self.first_row()?.type_name),
            "browse_root" => Value::String(self.browse_root.clone()),
            "layout_segments" => Value::Integer(self.layout_segments as i64),
            "can_close" => Value::Boolean(self.ctl.can_close()),
            "export_format" | "export_whole_disk" | "export_modes" | "export_size_mib" => {
                self.export_probe(name)?
            }
            "check_clean" => {
                Value::Boolean(self.ctl.fsck_view().is_some_and(|v| v.result.is_clean()))
            }
            "log" => Value::String(self.log.join("\n")),
            "can_change_ntfs_version" => Value::Boolean(
                self.ctl
                    .rows()
                    .first()
                    .is_some_and(|r| r.actions.ntfs_version),
            ),
            "browse_choices" => Value::Integer(self.ctl.browse_choices().len() as i64),
            "rows" => Value::Integer(self.ctl.rows().len() as i64),
            "last_row_number" => {
                Value::String(self.ctl.rows().last().ok_or("no rows")?.number.clone())
            }
            "browsing" => {
                let at = self.ctl.browsing();
                let row = at.and_then(|i| self.ctl.listed().position(|p| p.index == i));
                Value::Integer(row.map_or(-1, |r| r as i64))
            }
            "requests" => Value::String(self.requests.join(",")),
            "can_add_partition" | "editor_open" | "table_rows" | "table_modes"
            | "table_can_delete" | "table_can_apply" | "table_errors" | "convert_source"
            | "alto_source" => self.table_probe(name)?,
            other => return Err(format!("InspectController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        let mut fx = Vec::new();
        loop {
            fx.extend(self.ctl.tick());
            if self.ctl.loading().is_none()
                && self.ctl.tool_jobs().is_empty()
                && !self.ctl.probing()
            {
                fx.extend(self.ctl.tick());
                return self.note(fx);
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }
}

/// The Backup tab's controller. Actions: `OpenImage` (arg: a path, or `$blank_fat` for a fresh
/// FAT image), `SetDestination` (a path, or `$out` for a temp folder), `SetName`, `SetFormat`
/// (`zstd`, `vhd`, `chd`, `raw`), `SelectAll`, `SelectNone`, `SetSectorBySector` / `SetResize` /
/// `SetSplit` (bool), `SetSplitMib` (int), `Start`, `VhdClose`, `VhdWholeDisk` (bool), `VhdSize`
/// (`original`, `minimum` or a Custom MiB int, on the first row), `VhdStart`, `RemoteOpen`,
/// `Close`. Probes: `source`, `partitions`, `selected`, `error` (why Start is refused, empty when
/// it is not), `vhd_open`, `vhd_mode`, `vhd_custom_mib`, `vhd_at_minimum` (the Custom size is the
/// row's lowest), `split_size` (0 for none), `resize`, `remote_open`, `result` (`ok`, the failure,
/// or empty), `output` (the backup folder holds a `metadata.json`), `log` (every line so far).
struct BackupTarget {
    ctl: rusty_backup::controller::backup::BackupController,
    dir: tempfile::TempDir,
    log: Vec<String>,
}

impl BackupTarget {
    fn new() -> Self {
        use rusty_backup::controller::backup::{
            BackupController, BackupServices, JobRegistry, NoNotify,
        };
        BackupTarget {
            ctl: BackupController::new(BackupServices {
                jobs: JobRegistry::new(),
                notify: std::sync::Arc::new(NoNotify),
            }),
            dir: tempfile::tempdir().expect("temp dir"),
            log: Vec::new(),
        }
    }

    fn note(&mut self, fx: Vec<Effect>) -> Vec<Effect> {
        self.log
            .extend(self.ctl.take_log().into_iter().map(|(_, m)| m));
        fx
    }
}

impl Target for BackupTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::backup::{BackupAction, CompressionType};
        let a = match action {
            "OpenImage" => {
                let arg = arg_str(arg)?;
                let path = if arg == "$blank_fat" {
                    let p = self.dir.path().join("vol.img");
                    let bytes = fs_pc::fat::create_blank_fat(2 * 1024 * 1024, Some("T"))
                        .map_err(|e| e.to_string())?;
                    std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                    p
                } else {
                    PathBuf::from(arg)
                };
                BackupAction::OpenImage { path, rename: true }
            }
            "SetDestination" => {
                let arg = arg_str(arg)?;
                let path = if arg == "$out" {
                    let p = self.dir.path().join("out");
                    std::fs::create_dir_all(&p).map_err(|e| e.to_string())?;
                    p
                } else {
                    PathBuf::from(arg)
                };
                BackupAction::SetDestination(Some(path))
            }
            "SetName" => BackupAction::SetName(arg_str(arg)?.to_string()),
            "SetFormat" => BackupAction::SetFormat(match arg_str(arg)? {
                "zstd" => CompressionType::Zstd,
                "vhd" => CompressionType::Vhd,
                "chd" => CompressionType::Chd,
                "raw" => CompressionType::None,
                other => return Err(format!("unknown format {other:?}")),
            }),
            "SelectAll" => BackupAction::SelectAll,
            "SelectNone" => BackupAction::SelectNone,
            "SetSectorBySector" => {
                BackupAction::SetSectorBySector(arg.and_then(Value::as_bool).ok_or("needs a bool")?)
            }
            "SetResize" => {
                BackupAction::SetResize(arg.and_then(Value::as_bool).ok_or("needs a bool")?)
            }
            "SetSplit" => {
                BackupAction::SetSplit(arg.and_then(Value::as_bool).ok_or("needs a bool")?)
            }
            "SetSplitMib" => BackupAction::SetSplitMib(
                arg.and_then(Value::as_integer).ok_or("needs an int")? as u32,
            ),
            "Start" => BackupAction::Start(None),
            "VhdClose" => BackupAction::VhdClose,
            "VhdWholeDisk" => {
                BackupAction::VhdWholeDisk(arg.and_then(Value::as_bool).ok_or("needs a bool")?)
            }
            "VhdSize" => {
                use rusty_backup::controller::backup::SizeMode;
                let row = self.ctl.vhd_rows().first().cloned().ok_or("no VHD row")?;
                let (mode, custom_mib) = match arg {
                    Some(Value::String(m)) if m == "original" => {
                        (SizeMode::Original, row.custom_mib)
                    }
                    Some(Value::String(m)) if m == "minimum" => (SizeMode::Minimum, row.custom_mib),
                    Some(Value::Integer(n)) => (SizeMode::Custom, *n as u32),
                    _ => return Err("VhdSize needs original, minimum or a MiB int".into()),
                };
                BackupAction::VhdSize {
                    index: row.index,
                    mode,
                    custom_mib,
                }
            }
            "VhdStart" => BackupAction::VhdStart,
            "RemoteOpen" => BackupAction::RemoteOpen,
            "Close" => BackupAction::CloseSource,
            other => return Err(format!("BackupController has no action {other:?}")),
        };
        let fx = self.ctl.apply(a);
        Ok(self.note(fx))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "source" => Value::String(
                if self.ctl.image_path().is_some() {
                    "image"
                } else if self.ctl.has_source() {
                    "other"
                } else {
                    "none"
                }
                .to_string(),
            ),
            "partitions" => Value::Integer(self.ctl.partition_count() as i64),
            "selected" => Value::Integer(self.ctl.selected_count() as i64),
            "error" => Value::String(self.ctl.validate().err().unwrap_or_default()),
            "vhd_open" => Value::Boolean(self.ctl.vhd_open()),
            "vhd_mode" => Value::String(
                self.ctl
                    .vhd_rows()
                    .first()
                    .map(|r| format!("{:?}", r.mode))
                    .unwrap_or_default(),
            ),
            "vhd_custom_mib" => Value::Integer(
                self.ctl
                    .vhd_rows()
                    .first()
                    .map(|r| r.custom_mib as i64)
                    .unwrap_or(-1),
            ),
            "vhd_at_minimum" => Value::Boolean(
                self.ctl
                    .vhd_rows()
                    .first()
                    .is_some_and(|r| r.custom_mib == r.custom_bounds_mib().0),
            ),
            "split_size" => Value::Integer(self.ctl.options().split_size().unwrap_or(0) as i64),
            "resize" => Value::Boolean(self.ctl.options().resize),
            "remote_open" => Value::Boolean(self.ctl.remote_dialog_open()),
            "result" => Value::String(match self.ctl.last_result() {
                Some(Ok(())) => "ok".to_string(),
                Some(Err(e)) => e.clone(),
                None => String::new(),
            }),
            "output" => Value::Boolean(
                self.dir
                    .path()
                    .join("out")
                    .join(self.ctl.name())
                    .join("metadata.json")
                    .exists(),
            ),
            "log" => Value::String(self.log.join("\n")),
            other => return Err(format!("BackupController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        self.ctl.wait_finished();
        let fx = self.ctl.tick();
        self.note(fx)
    }
}

/// The Restore tab's controller. Actions: `OpenBackup` (a path, `$backup` for a fresh zstd backup
/// of a blank FAT image, or `$empty` for an empty folder), `SetMode` (`full`, `single`, `new`,
/// `write`), `SetTargetIsDevice` (bool), `SetTargetImage` (a path, or `$out`), `SetSize`
/// (`original` or `minimum`, for every partition), `Start`, `Confirm`, `ClearBackup`,
/// `SetCustomSize` / `SetCustomAlignment` / `SetExpandMib` (integers), `OpenWriteImage`
/// (`$superfloppy`), `WriteImageTarget`.
/// Probes: `backup` (one is loaded), `partitions`, `error` (why Start is refused, empty when it is
/// not), `load_error`, `result` (`ok`, the failure, or empty), `output` (the restored image equals
/// the image backed up), `log` (every line so far), `modes`, `custom_mib`, `alignment`,
/// `expand_mib`, `expand_cap`, `caveats`, `write_superfloppy`, `write_request`.
struct RestoreTarget {
    ctl: rusty_backup::controller::restore::RestoreController,
    dir: tempfile::TempDir,
    log: Vec<String>,
    requests: Vec<rusty_backup::controller::restore::HostRequest>,
}

impl RestoreTarget {
    fn new() -> Self {
        use rusty_backup::controller::restore::{
            JobRegistry, NoNotify, RestoreController, RestoreServices,
        };
        RestoreTarget {
            ctl: RestoreController::new(RestoreServices {
                jobs: JobRegistry::new(),
                notify: std::sync::Arc::new(NoNotify),
            }),
            dir: tempfile::tempdir().expect("temp dir"),
            log: Vec::new(),
            requests: Vec::new(),
        }
    }

    fn note(&mut self, fx: Vec<Effect>) -> Vec<Effect> {
        self.log
            .extend(self.ctl.take_log().into_iter().map(|(_, m)| m));
        self.requests.extend(self.ctl.take_requests());
        fx
    }

    /// A zstd backup of a blank FAT image, made by the Backup controller.
    /// A 32 MiB MBR card image with a 24 MiB FAT16 at 1 MiB, the shape a flash-with-resize takes.
    fn make_card(&self) -> Result<PathBuf, String> {
        use rusty_backup::model::format::{format_into, FsKind, Window};
        use std::io::Write;
        const MIB: u64 = 1024 * 1024;
        let path = self.dir.path().join("card.img");
        let mut f = std::fs::File::create(&path).map_err(|e| e.to_string())?;
        f.set_len(32 * MIB).map_err(|e| e.to_string())?;
        let mut mbr = [0u8; 512];
        mbr[446 + 4] = 0x06;
        mbr[446 + 8..446 + 12].copy_from_slice(&2048u32.to_le_bytes());
        mbr[446 + 12..446 + 16].copy_from_slice(&((24 * MIB / 512) as u32).to_le_bytes());
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        f.write_all(&mbr).map_err(|e| e.to_string())?;
        let opts = rusty_backup::model::disk_builder::RowFormat::new(FsKind::Fat).opts;
        format_into(
            &mut Window::new(&mut f, MIB, 24 * MIB),
            24 * MIB,
            FsKind::Fat,
            &opts,
        )
        .map_err(|e| e.to_string())?;
        Ok(path)
    }

    fn make_backup(&self) -> Result<PathBuf, String> {
        let bytes =
            fs_pc::fat::create_blank_fat(2 * 1024 * 1024, Some("T")).map_err(|e| e.to_string())?;
        self.backup_of(bytes)
    }

    /// A backup of a 16 MiB MBR disk with one 4 MiB FAT16 partition, which can change size.
    fn make_mbr_backup(&self) -> Result<PathBuf, String> {
        let vol = fs_pc::fat::create_blank_fat(4 << 20, Some("T")).map_err(|e| e.to_string())?;
        let mut bytes = vec![0u8; 16 << 20];
        bytes[2048 * 512..2048 * 512 + vol.len()].copy_from_slice(&vol);
        bytes[0x1BE + 4] = 0x06;
        bytes[0x1BE + 8..0x1BE + 12].copy_from_slice(&2048u32.to_le_bytes());
        bytes[0x1BE + 12..0x1BE + 16].copy_from_slice(&((vol.len() / 512) as u32).to_le_bytes());
        bytes[510] = 0x55;
        bytes[511] = 0xAA;
        self.backup_of(bytes)
    }

    fn backup_of(&self, bytes: Vec<u8>) -> Result<PathBuf, String> {
        use rusty_backup::controller::backup::{
            BackupAction, BackupController, BackupServices, JobRegistry, NoNotify,
        };
        let img = self.dir.path().join("vol.img");
        std::fs::write(&img, bytes).map_err(|e| e.to_string())?;
        let mut b = BackupController::new(BackupServices {
            jobs: JobRegistry::new(),
            notify: std::sync::Arc::new(NoNotify),
        });
        b.apply(BackupAction::OpenImage {
            path: img,
            rename: false,
        });
        b.wait_idle();
        b.apply(BackupAction::SetDestination(Some(
            self.dir.path().to_path_buf(),
        )));
        b.apply(BackupAction::SetName("bk".into()));
        b.apply(BackupAction::Start(None));
        b.wait_finished();
        match b.last_result() {
            Some(Ok(())) => Ok(self.dir.path().join("bk")),
            other => Err(format!("the fixture backup failed: {other:?}")),
        }
    }
}

impl Target for RestoreTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::restore::{
            purpose, RestoreAction, RestoreMode, SizeMode, TargetSlot,
        };
        let a = match action {
            "OpenBackup" => {
                let path = match arg_str(arg)? {
                    "$backup" => self.make_backup()?,
                    "$mbr_backup" => self.make_mbr_backup()?,
                    "$empty" => {
                        let p = self.dir.path().join("empty");
                        std::fs::create_dir_all(&p).map_err(|e| e.to_string())?;
                        p
                    }
                    other => PathBuf::from(other),
                };
                RestoreAction::OpenBackup(path)
            }
            "SetMode" => RestoreAction::SetMode(match arg_str(arg)? {
                "full" => RestoreMode::FullDisk,
                "single" => RestoreMode::SinglePartition,
                "new" => RestoreMode::NewDisk,
                "write" => RestoreMode::WriteImage,
                other => return Err(format!("unknown mode {other:?}")),
            }),
            "SetTargetIsDevice" => RestoreAction::SetTargetIsDevice(
                TargetSlot::FullDisk,
                arg.and_then(Value::as_bool)
                    .ok_or_else(|| "SetTargetIsDevice needs a bool `arg`".to_string())?,
            ),
            "SetTargetImage" => {
                let path = match arg_str(arg)? {
                    "$out" => self.dir.path().join("restored.img"),
                    other => PathBuf::from(other),
                };
                RestoreAction::SetTargetImage(TargetSlot::FullDisk, Some(path))
            }
            "SetSize" => {
                let mode = match arg_str(arg)? {
                    "original" => SizeMode::Original,
                    "minimum" => SizeMode::Minimum,
                    other => return Err(format!("unknown size {other:?}")),
                };
                let rows: Vec<(usize, u32)> = self
                    .ctl
                    .size_rows()
                    .iter()
                    .map(|r| (r.index, r.custom_mib))
                    .collect();
                for (index, custom_mib) in rows {
                    self.ctl.apply(RestoreAction::SetPartitionSize {
                        index,
                        mode,
                        custom_mib,
                    });
                }
                return Ok(Vec::new());
            }
            "SetCustomSize" => {
                let mib = arg
                    .and_then(Value::as_integer)
                    .ok_or_else(|| "SetCustomSize needs an integer `arg`".to_string())?;
                let index = self.ctl.size_rows().first().ok_or("no size rows")?.index;
                RestoreAction::SetPartitionSize {
                    index,
                    mode: SizeMode::Custom,
                    custom_mib: mib as u32,
                }
            }
            "CustomAlignment" => RestoreAction::SetAlignment(
                rusty_backup::controller::restore::AlignmentChoice::Custom,
            ),
            "SetCustomAlignment" => RestoreAction::SetCustomAlignment(
                arg.and_then(Value::as_integer)
                    .ok_or_else(|| "SetCustomAlignment needs an integer `arg`".to_string())?
                    as u32,
            ),
            "SetExpandMib" => RestoreAction::SetExpandMib(
                arg.and_then(Value::as_integer)
                    .ok_or_else(|| "SetExpandMib needs an integer `arg`".to_string())?
                    as u32,
            ),
            "OpenWriteImage" => {
                let path = match arg_str(arg)? {
                    "$superfloppy" => {
                        let p = self.dir.path().join("vol.img");
                        let bytes = fs_pc::fat::create_blank_fat(2 * 1024 * 1024, Some("T"))
                            .map_err(|e| e.to_string())?;
                        std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                        p
                    }
                    "$card" => self.make_card()?,
                    other => PathBuf::from(other),
                };
                RestoreAction::OpenWriteImage(path)
            }
            "WriteImageTarget" => RestoreAction::WriteImageTarget,
            "AdjustWriteImage" => RestoreAction::AdjustWriteImage,
            "Start" => RestoreAction::Start,
            "Confirm" => RestoreAction::Confirmed {
                purpose: purpose::RESTORE,
                yes: true,
            },
            "ClearBackup" => RestoreAction::ClearBackup,
            other => return Err(format!("RestoreController has no action {other:?}")),
        };
        let fx = self.ctl.apply(a);
        Ok(self.note(fx))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "backup" => Value::Boolean(self.ctl.has_backup()),
            "mode" => Value::String(format!("{:?}", self.ctl.mode())),
            // The restored disk's first partition opens as a filesystem.
            "restored_opens" => {
                let path = self.dir.path().join("restored.img");
                let opens = std::fs::File::open(&path).ok().and_then(|mut f| {
                    let mut r = std::io::BufReader::new(&mut f);
                    let t = rusty_backup::partition::PartitionTable::detect(&mut r).ok()?;
                    let lba = t.partitions().first()?.start_lba;
                    rusty_backup::fs::open_filesystem(f, lba * 512, 0, None).ok()
                });
                Value::Boolean(opens.is_some())
            }
            "partitions" => Value::Integer(self.ctl.size_rows().len() as i64),
            "error" => Value::String(self.ctl.validate().err().unwrap_or_default()),
            "load_error" => Value::String(self.ctl.load_error().unwrap_or("").to_string()),
            "result" => Value::String(match self.ctl.last_result() {
                Some(Ok(())) => "ok".to_string(),
                Some(Err(e)) => e.clone(),
                None => String::new(),
            }),
            "output" => {
                let read = |n: &str| std::fs::read(self.dir.path().join(n)).ok();
                Value::Boolean(
                    read("restored.img").is_some() && read("restored.img") == read("vol.img"),
                )
            }
            "log" => Value::String(self.log.join("\n")),
            "modes" => Value::String(match self.ctl.size_rows().first() {
                Some(r) => self
                    .ctl
                    .size_mode_choices(r.index)
                    .iter()
                    .map(|m| format!("{m:?}"))
                    .collect::<Vec<_>>()
                    .join(","),
                None => String::new(),
            }),
            "custom_mib" => Value::Integer(
                self.ctl
                    .size_rows()
                    .first()
                    .map_or(-1, |r| r.custom_mib_effective() as i64),
            ),
            "alignment" => Value::Integer(self.ctl.alignment().1 as i64),
            "why" => Value::String(self.ctl.validate().err().unwrap_or_default()),
            "expand_mib" => Value::Integer(self.ctl.expand().free_mib as i64),
            "expand_cap" => Value::Integer(self.ctl.expand_cap_mib() as i64),
            "caveats" => Value::String(
                self.ctl
                    .size_caveats()
                    .iter()
                    .map(|c| c.line())
                    .collect::<Vec<_>>()
                    .join("; "),
            ),
            "write_superfloppy" => {
                Value::String(self.ctl.write_image_superfloppy().unwrap_or("").to_string())
            }
            "write_request" => Value::String(
                match self.requests.iter().find_map(|r| match r {
                    rusty_backup::controller::restore::HostRequest::WriteImage(o) => Some(o),
                    _ => None,
                }) {
                    Some(o) => format!(
                        "{}:{}:{}",
                        o.size_bytes.unwrap_or(0),
                        o.superfloppy,
                        o.synthesize
                    ),
                    None => String::new(),
                },
            ),
            other => return Err(format!("RestoreController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        self.ctl.wait_finished();
        let fx = self.ctl.tick();
        self.note(fx)
    }
}

/// The Build Disk wizard. Actions: `Next`, `Back`, `SetKind` (`easy`, `partitioned`, `volume`),
/// `System` (an easy target's index in `PresetKind::ALL`),
/// `OutputImage` (`$out`), `OutputDevice` (a size such as `32M`: a file of that size standing in
/// for a device, pre-filled with 0xA5), `SetSize`, `SetTable` (a table label such as `MBR`),
/// `RowSize` (`row:size`), `AddRow`, `RowFs` (`row:fs-id` or `row:empty`), `VolumeFs` (an fs id),
/// `Label` (the first formatted target's label), `TypeDevicePath` (types the path asked for),
/// `SetMacDriver` (`bundled` or `none`), `SgiFormat` (`efs` or `label-only`).
/// Probes: `step`, `steps` (comma list), `blocked` (why Next is refused, empty when it is not),
/// `rows`, `layout` (`ok` or why), `row_type` (row 0's type), `result` (`ok`, the failure, or
/// empty), `opens` (how many volumes of the output open: the bare volume or each partition),
/// `tail_zero` (the output's last 64 KiB were written as zeros, so no old data shows), `mac_driver`,
/// `summary` (every Review line), `sgi_label_only`, `sgi_header` (the output starts with an SGI
/// label), `root_efs` (the first partition opens as EFS).
struct BuildDiskTarget {
    ctl: rusty_backup::controller::build_disk::BuildDiskController,
    dir: tempfile::TempDir,
    out: Option<PathBuf>,
}

impl BuildDiskTarget {
    fn new() -> Self {
        BuildDiskTarget {
            ctl: rusty_backup::controller::build_disk::BuildDiskController::new(
                std::sync::Arc::new(rusty_backup::model::job::NoNotify),
            ),
            dir: tempfile::tempdir().expect("temp dir"),
            out: None,
        }
    }

    fn opens(&self) -> i64 {
        let Some(path) = &self.out else { return 0 };
        let open = |off: u64| {
            std::fs::File::open(path)
                .ok()
                .and_then(|f| rusty_backup::fs::open_filesystem(f, off, 0, None).ok())
                .is_some()
        };
        let parts = std::fs::File::open(path).ok().and_then(|f| {
            let mut r = std::io::BufReader::new(f);
            rusty_backup::partition::PartitionTable::detect(&mut r).ok()
        });
        match parts.map(|t| t.partitions()) {
            Some(p) if !p.is_empty() => p.iter().filter(|p| open(p.start_lba * 512)).count() as i64,
            _ => i64::from(open(0)),
        }
    }
}

impl BuildDiskTarget {
    /// The first partition opens as EFS (an unformatted one only opens as a raw carve).
    fn root_efs(&self) -> bool {
        let Some(path) = &self.out else { return false };
        let parts = std::fs::File::open(path).ok().and_then(|f| {
            let mut r = std::io::BufReader::new(f);
            rusty_backup::partition::PartitionTable::detect(&mut r).ok()
        });
        let Some(first) = parts.and_then(|t| t.partitions().into_iter().next()) else {
            return false;
        };
        std::fs::File::open(path)
            .ok()
            .and_then(|f| rusty_backup::fs::open_filesystem(f, first.start_lba * 512, 0, None).ok())
            .is_some_and(|fs| fs.fs_type().contains("EFS"))
    }

    fn copied(&self) -> i64 {
        let Some(path) = &self.out else { return 0 };
        let parts = std::fs::File::open(path).ok().and_then(|f| {
            let mut r = std::io::BufReader::new(f);
            rusty_backup::partition::PartitionTable::detect(&mut r).ok()
        });
        let has_readme = |off: u64| -> bool {
            let Some(f) = std::fs::File::open(path).ok() else {
                return false;
            };
            let Ok(mut fs) = rusty_backup::fs::open_filesystem(f, off, 0, None) else {
                return false;
            };
            let Ok(root) = fs.root() else { return false };
            let kids = fs.list_directory(&root).unwrap_or_default();
            kids.iter().any(|e| e.name == "README")
        };
        parts
            .map(|t| t.partitions())
            .unwrap_or_default()
            .iter()
            .filter(|p| has_readme(p.start_lba * 512))
            .count() as i64
    }
}

impl Target for BuildDiskTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::build_disk::{
            purpose, BuildDiskAction as A, DiskDevice, DiskKind, FsChoice, FsKind, TableKind,
        };
        use rusty_backup::controller::partition_edit::BuildAction;
        // A filesystem id, or `ntfs:1.2` for one NTFS entry of the list.
        let fs_choice = |id: &str| -> Result<FsChoice, String> {
            let (kind, version) = match id.split_once(':') {
                Some((k, v)) => (k, Some(v)),
                None => (id, None),
            };
            let kind = FsKind::from_id(kind).ok_or_else(|| format!("no fs {kind:?}"))?;
            let all = FsChoice::all();
            match version {
                None => Ok(kind.into()),
                Some(v) => all
                    .into_iter()
                    .find(|c| c.kind == kind && c.ntfs.is_some_and(|n| n.label() == v))
                    .ok_or_else(|| format!("no {id:?} in the list")),
            }
        };
        let row_arg = |arg: Option<&Value>| -> Result<(usize, String), String> {
            let (r, t) = arg_str(arg)?.split_once(':').ok_or("wants `row:value`")?;
            Ok((r.parse().map_err(|_| "bad row".to_string())?, t.to_string()))
        };
        let a = match action {
            "Next" => A::Next,
            "Back" => A::Back,
            "System" => {
                let at = arg.and_then(Value::as_integer).ok_or("needs an index")? as usize;
                let mut p = self.ctl.preset().clone();
                p.kind = *rusty_backup::controller::build_disk::PresetKind::ALL
                    .get(at)
                    .ok_or("no such system")?;
                A::SetPreset(p)
            }
            "SetKind" => A::SetKind(match arg_str(arg)? {
                "easy" => DiskKind::Preset,
                "partitioned" => DiskKind::Partitioned,
                "volume" => DiskKind::Volume,
                "cd" => DiskKind::Cd,
                other => return Err(format!("unknown kind {other:?}")),
            }),
            "OutputImage" => {
                let path = self.dir.path().join("built.img");
                self.out = Some(path.clone());
                self.ctl.apply(A::SetOutputIsDevice(false));
                A::Picked {
                    purpose: purpose::OUTPUT_IMAGE,
                    path: Some(path),
                }
            }
            "OutputDevice" => {
                let size = rusty_backup::partition::parse_size(arg_str(arg)?)
                    .map_err(|e| e.to_string())?;
                let path = self.dir.path().join("card.bin");
                std::fs::write(&path, vec![0xA5u8; size as usize]).map_err(|e| e.to_string())?;
                self.out = Some(path.clone());
                self.ctl.apply(A::SetOutputIsDevice(true));
                A::SelectDevice {
                    row: 0,
                    device: DiskDevice {
                        name: "card".into(),
                        path,
                        size_bytes: size,
                        is_removable: true,
                        is_read_only: false,
                        is_system: false,
                        bus_protocol: "USB".into(),
                        media_name: "Scenario card".into(),
                        partitions: Vec::new(),
                    },
                }
            }
            "SetSize" => A::SetSize(arg_str(arg)?.to_string()),
            "SgiFormat" => {
                let mut p = self.ctl.preset().clone();
                p.sgi_label_only = match arg_str(arg)? {
                    "label-only" => true,
                    "efs" => false,
                    other => return Err(format!("unknown SGI format {other:?}")),
                };
                A::SetPreset(p)
            }
            "SetMacDriver" => A::SetMacDriver(match arg_str(arg)? {
                "none" => rusty_backup::controller::build_disk::MacDriver::Off,
                _ => rusty_backup::controller::build_disk::MacDriver::Bundled,
            }),
            "SetTable" => {
                let want = arg_str(arg)?;
                let kind = self
                    .ctl
                    .table_view()
                    .kinds
                    .iter()
                    .copied()
                    .find(|k: &TableKind| k.label() == want)
                    .ok_or_else(|| format!("no table {want:?}"))?;
                A::Table(BuildAction::SetKind(kind))
            }
            "RowSize" => {
                let (row, text) = row_arg(arg)?;
                A::Table(BuildAction::SetRowSize { row, text })
            }
            "AddRow" => A::Table(BuildAction::AddRow),
            "BuildAnother" => A::BuildAnother,
            "RowFs" => {
                let (row, id) = row_arg(arg)?;
                let fs = match id.as_str() {
                    "empty" => None,
                    id => Some(fs_choice(id)?),
                };
                A::SetRowFs { row, fs }
            }
            "VolumeFs" => A::SetVolumeFs(fs_choice(arg_str(arg)?)?),
            "Label" => {
                let t = self
                    .ctl
                    .format_targets()
                    .into_iter()
                    .next()
                    .ok_or("nothing formats")?;
                let mut opts = t.opts.clone();
                opts.label = arg_str(arg)?.to_string();
                match t.row {
                    Some(row) => A::SetRowOptions { row, opts },
                    None => A::SetVolumeOptions(opts),
                }
            }
            "CdLayout" => {
                use rusty_backup::controller::build_disk::CdLayout;
                let want = arg_str(arg)?;
                let layout = match want {
                    "sgi-efs" => CdLayout::SgiEfs,
                    "mac-hfs" => CdLayout::MacHfs,
                    "mac-hfsplus" => CdLayout::MacHfsPlus,
                    "next-ufs" => CdLayout::NextUfs,
                    other => return Err(format!("no CD layout {other:?}")),
                };
                let mut cd = self.ctl.cd().clone();
                cd.layout = layout;
                A::SetCd(cd)
            }
            // A folder with README and sub/data to fill the disc from.
            "CdFill" => {
                let src = self.dir.path().join("cd-src");
                std::fs::create_dir_all(src.join("sub")).map_err(|e| e.to_string())?;
                std::fs::write(src.join("README"), b"hello disc\n").map_err(|e| e.to_string())?;
                std::fs::write(src.join("sub/data"), vec![7u8; 5000]).map_err(|e| e.to_string())?;
                A::Picked {
                    purpose: purpose::CD_FOLDER,
                    path: Some(src),
                }
            }
            // "Copy folder..." on row N, answered with a folder holding README and sub/data.
            "RowFolder" => {
                let row = arg.and_then(Value::as_integer).ok_or("needs a row")? as usize;
                let src = self.dir.path().join(format!("row-{row}"));
                std::fs::create_dir_all(src.join("sub")).map_err(|e| e.to_string())?;
                std::fs::write(src.join("README"), b"hello card\n").map_err(|e| e.to_string())?;
                std::fs::write(src.join("sub/data"), vec![7u8; 5000]).map_err(|e| e.to_string())?;
                self.ctl.apply(A::PickRowFolder(row));
                A::Picked {
                    purpose: purpose::ROW_FOLDER,
                    path: Some(src),
                }
            }
            "ClearRowFolder" => {
                let row = arg.and_then(Value::as_integer).ok_or("needs a row")? as usize;
                A::ClearRowFolder(row)
            }
            "TypeDevicePath" => A::SetConfirmText(self.ctl.confirm_expected().unwrap_or_default()),
            other => return Err(format!("BuildDiskController has no action {other:?}")),
        };
        Ok(self.ctl.apply(a))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "step" => Value::String(self.ctl.step().label().to_string()),
            "steps" => Value::String(
                self.ctl
                    .steps()
                    .iter()
                    .map(|s| s.label())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            "blocked" => Value::String(self.ctl.next_blocked().unwrap_or_default()),
            "mac_driver" if self.ctl.takes_mac_driver() => {
                Value::String(self.ctl.mac_driver().label())
            }
            "mac_driver" => Value::String(String::new()),
            "rows" => Value::Integer(self.ctl.table_view().rows.len() as i64),
            "layout" => Value::String(match self.ctl.table_view().layout {
                Ok(_) => "ok".to_string(),
                Err(e) => e,
            }),
            "row_type" => Value::String(
                self.ctl
                    .table_view()
                    .rows
                    .first()
                    .map(|r| r.type_text.clone())
                    .unwrap_or_default(),
            ),
            "result" => Value::String(match self.ctl.outcome() {
                Some(Ok(())) => "ok".to_string(),
                Some(Err(e)) => e.clone(),
                None => String::new(),
            }),
            "opens" => Value::Integer(self.opens()),
            "summary" => Value::String(self.ctl.review_lines().join("\n")),
            "sgi_label_only" => Value::Boolean(self.ctl.preset().sgi_label_only),
            "root_efs" => Value::Boolean(self.root_efs()),
            "sgi_header" => Value::Boolean(
                self.out
                    .as_ref()
                    .and_then(|p| std::fs::read(p).ok())
                    .is_some_and(|d| d.len() >= 4 && d[..4] == 0x0BE5_A941u32.to_be_bytes()),
            ),
            // Partitions whose root holds the README a `RowFolder` copied in.
            "copied" => Value::Integer(self.copied()),
            "row_folder" => Value::Boolean(
                self.ctl
                    .table_view()
                    .rows
                    .first()
                    .is_some_and(|r| r.folder.is_some()),
            ),
            // The Review line naming the volume or the first partition's contents.
            "review" => Value::String(
                self.ctl
                    .review_lines()
                    .into_iter()
                    .find(|l| l.starts_with("One ") || l.starts_with("Partition 1:"))
                    .unwrap_or_default(),
            ),
            // The first formatted target's NTFS version, "" when it is not NTFS.
            "ntfs_version" => Value::String(
                self.ctl
                    .format_targets()
                    .into_iter()
                    .find(|t| t.fs == rusty_backup::controller::build_disk::FsKind::Ntfs)
                    .map(|t| t.opts.ntfs_version.unwrap_or_default().label().to_string())
                    .unwrap_or_default(),
            ),
            "tail_zero" => Value::Boolean(
                self.out
                    .as_ref()
                    .and_then(|p| std::fs::read(p).ok())
                    .is_some_and(|d| {
                        d.len() >= 65536 && d[d.len() - 65536..].iter().all(|&b| b == 0)
                    }),
            ),
            other => return Err(format!("BuildDiskController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait();
        self.ctl.tick()
    }
}

/// The disk writer (Physical Disk Export, Write Image File). Actions: `Open` (`$image` for a
/// patterned 1 MiB image, `$superfloppy` for the same as a table-less FAT16 volume),
/// `SelectDevice` (`$disk` for an 8 MiB disk-image file standing in for a device, `$table` for one
/// with an MBR partition at LBA 2048), `SetTargetImage` (`$out`), `CyclePartition`,
/// `SetSynthesize` (bool), `Write`, `AnswerName` (a string, or `$name` for the device's own),
/// `Confirm`, `Close`. Probes: `open`, `size`, `synthesize`, `partitions`, `partition` (the
/// chosen index, -1 for the whole disk), `can_write`, `error`, `result` (`ok`, the failure or
/// empty), `written` (the source landed where the write was aimed, the table intact), `log`.
struct DiskWriteTarget {
    ctl: rusty_backup::controller::disk_write::DiskWriteController,
    dir: tempfile::TempDir,
    log: Vec<String>,
}

impl DiskWriteTarget {
    fn new() -> Self {
        use rusty_backup::controller::disk_write::{
            DiskWriteController, DiskWriteServices, JobRegistry, NoNotify,
        };
        DiskWriteTarget {
            ctl: DiskWriteController::new(DiskWriteServices {
                jobs: JobRegistry::new(),
                notify: std::sync::Arc::new(NoNotify),
            }),
            dir: tempfile::tempdir().expect("temp dir"),
            log: Vec::new(),
        }
    }

    fn note(&mut self, fx: Vec<Effect>) -> Vec<Effect> {
        self.log
            .extend(self.ctl.take_log().into_iter().map(|(_, m)| m));
        fx
    }

    fn source_bytes() -> Vec<u8> {
        (0..(1usize << 20)).map(|i| (i % 247) as u8).collect()
    }

    /// An 8 MiB disk-image file standing in for a device; tests never touch a real disk.
    fn fake_disk(&self, table: bool) -> Result<rusty_backup::device::DiskDevice, String> {
        let path = self.dir.path().join("disk.img");
        let mut d = vec![0u8; 8 << 20];
        if table {
            d[0x1BE + 4] = 0x06;
            d[0x1BE + 8..0x1BE + 12].copy_from_slice(&2048u32.to_le_bytes());
            d[0x1BE + 12..0x1BE + 16].copy_from_slice(&4096u32.to_le_bytes());
            d[510] = 0x55;
            d[511] = 0xAA;
        }
        std::fs::write(&path, &d).map_err(|e| e.to_string())?;
        std::fs::write(self.dir.path().join("disk.before"), &d).map_err(|e| e.to_string())?;
        Ok(rusty_backup::device::DiskDevice {
            name: "fake".into(),
            path,
            size_bytes: 8 << 20,
            is_removable: true,
            is_read_only: false,
            is_system: false,
            bus_protocol: "USB".into(),
            media_name: "Fake".into(),
            partitions: Vec::new(),
        })
    }

    /// Whether the source sits where the last write aimed it, and nothing else moved.
    fn written(&self) -> bool {
        let src = Self::source_bytes();
        let read = |n: &str| std::fs::read(self.dir.path().join(n)).ok();
        if let Some(out) = read("out.img") {
            return out == src;
        }
        let (Some(disk), Some(before)) = (read("disk.img"), read("disk.before")) else {
            return false;
        };
        let at = 1usize << 20;
        let body = disk[at..at + src.len()] == src[..];
        let wrapped = disk[510..512] == [0x55, 0xAA];
        // A partition write keeps the table; a synthesized one writes a fresh MBR.
        let head = if before[510] == 0x55 {
            disk[..512] == before[..512]
        } else {
            wrapped
        };
        body && head
    }
}

impl Target for DiskWriteTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::disk_write::{purpose, DiskWriteAction, WriteOpen};
        let a = match action {
            "Open" => {
                let path = self.dir.path().join("src.img");
                std::fs::write(&path, Self::source_bytes()).map_err(|e| e.to_string())?;
                DiskWriteAction::Open(match arg_str(arg)? {
                    "$image" => WriteOpen::image(path, 1 << 20),
                    "$superfloppy" => WriteOpen {
                        path,
                        size_bytes: None,
                        fs_hint: "FAT16".into(),
                        has_partition_table: false,
                        superfloppy: true,
                        synthesize: true,
                    },
                    other => return Err(format!("unknown source {other:?}")),
                })
            }
            "SelectDevice" => {
                let device = match arg_str(arg)? {
                    "$disk" => self.fake_disk(false)?,
                    "$table" => self.fake_disk(true)?,
                    other => return Err(format!("unknown device {other:?}")),
                };
                DiskWriteAction::SelectDevice { row: 0, device }
            }
            "SetTargetImage" => DiskWriteAction::SetTargetImage(match arg_str(arg)? {
                "$out" => self.dir.path().join("out.img"),
                other => PathBuf::from(other),
            }),
            "CyclePartition" => DiskWriteAction::CycleTargetPartition,
            "SetSynthesize" => DiskWriteAction::SetSynthesize(
                arg.and_then(Value::as_bool)
                    .ok_or_else(|| "SetSynthesize needs a bool `arg`".to_string())?,
            ),
            "Write" => DiskWriteAction::Write,
            "AnswerName" => {
                let text = match arg_str(arg)? {
                    "$name" => self.ctl.device_name().unwrap_or_default(),
                    other => other.to_string(),
                };
                DiskWriteAction::Answered {
                    purpose: purpose::DEVICE_NAME,
                    text: Some(text),
                }
            }
            "Confirm" => DiskWriteAction::Confirmed {
                purpose: purpose::OVERWRITE_FILE,
                yes: arg.and_then(Value::as_bool).unwrap_or(true),
            },
            "PickTargetImage" => DiskWriteAction::PickTargetImage,
            "Picked" => DiskWriteAction::Picked {
                purpose: purpose::TARGET_IMAGE,
                path: Some(self.dir.path().join(arg_str(arg)?)),
            },
            "Close" => DiskWriteAction::Close,
            other => return Err(format!("DiskWriteController has no action {other:?}")),
        };
        let fx = self.ctl.apply(a);
        Ok(self.note(fx))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "open" => Value::Boolean(self.ctl.is_open()),
            "size" => Value::Integer(self.ctl.source().map_or(0, |s| s.size_bytes) as i64),
            "synthesize" => Value::Boolean(self.ctl.form().synthesize),
            "partitions" => Value::Integer(self.ctl.target_partitions().len() as i64),
            "partition" => Value::Integer(self.ctl.target_partition().map_or(-1, |i| i as i64)),
            "can_write" => Value::Boolean(self.ctl.can_write()),
            "error" => Value::String(self.ctl.error().unwrap_or("").to_string()),
            "result" => Value::String(match self.ctl.result() {
                Some(Ok(_)) => "ok".to_string(),
                Some(Err(e)) => e.clone(),
                None => String::new(),
            }),
            "written" => Value::Boolean(self.written()),
            "writing" => Value::Boolean(self.ctl.is_writing()),
            "target" => Value::String(
                self.ctl
                    .write_target_name()
                    .map(|t| {
                        let dir = self.dir.path().display().to_string();
                        // Forward slashes, so one expectation holds on Windows too.
                        t.replace(dir.as_str(), "$dir").replace('\\', "/")
                    })
                    .unwrap_or_default(),
            ),
            "log" => Value::String(self.log.join("\n")),
            other => return Err(format!("DiskWriteController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        self.ctl.wait_finished();
        let fx = self.ctl.tick();
        self.note(fx)
    }
}

/// `AltoResizeController`. Actions: `Open` (arg: `$diablo31` writes a blank Diablo 31 pack, or a
/// path), `SetTarget` (`31` or `44`), `SaveAs`, `Pick` (the output, `$out`), `Close`. Probes: `open`,
/// `summary`, `target`, `fit_warning`, `result`, `out_model` (the written pack's Diablo model).
struct AltoResizeTarget {
    ctl: rusty_backup::controller::alto_resize::AltoResizeController,
    dir: tempfile::TempDir,
}

impl AltoResizeTarget {
    fn new() -> Self {
        AltoResizeTarget {
            ctl: rusty_backup::controller::alto_resize::AltoResizeController::new(
                std::sync::Arc::new(rusty_backup::model::job::NoNotify),
            ),
            dir: tempfile::tempdir().expect("temp dir"),
        }
    }
}

impl Target for AltoResizeTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::alto_resize::{purpose, AltoResizeAction, AltoTarget};
        let a = match action {
            "Open" => AltoResizeAction::Open(match arg_str(arg)? {
                "$diablo31" => {
                    let p = self.dir.path().join("src.pdi");
                    let disk = fs_xerox::alto::write::create_blank(AltoTarget::Diablo31.geometry())
                        .map_err(|e| e.to_string())?;
                    std::fs::write(&p, fs_xerox::alto::pdi::write(&disk))
                        .map_err(|e| e.to_string())?;
                    p
                }
                other => PathBuf::from(other),
            }),
            "SetTarget" => AltoResizeAction::SetTarget(match arg.and_then(Value::as_integer) {
                Some(31) => AltoTarget::Diablo31,
                Some(44) => AltoTarget::Diablo44,
                _ => return Err("SetTarget needs 31 or 44".into()),
            }),
            "SaveAs" => AltoResizeAction::SaveAs,
            "Pick" => AltoResizeAction::Picked {
                purpose: purpose::OUTPUT,
                path: Some(self.dir.path().join("out.pdi")),
            },
            "Close" => AltoResizeAction::Close,
            other => return Err(format!("AltoResizeController has no action {other:?}")),
        };
        Ok(self.ctl.apply(a))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        use rusty_backup::controller::alto_resize::AltoTarget;
        Ok(match name {
            "open" => Value::Boolean(self.ctl.is_open()),
            "summary" => Value::String(self.ctl.summary_line().unwrap_or("").to_string()),
            "target" => Value::Integer(match self.ctl.target() {
                AltoTarget::Diablo31 => 31,
                AltoTarget::Diablo44 => 44,
            }),
            "fit_warning" => Value::String(self.ctl.fit_warning().unwrap_or_default()),
            "result" => Value::String(match self.ctl.result() {
                Some(Ok(m)) => m.clone(),
                Some(Err(e)) => format!("error: {e}"),
                None => String::new(),
            }),
            "out_model" => {
                let bytes = std::fs::read(self.dir.path().join("out.pdi")).unwrap_or_default();
                Value::Integer(
                    fs_xerox::alto::open_pack(&bytes)
                        .map(|d| d.geometry.disk_model as i64)
                        .unwrap_or(0),
                )
            }
            other => return Err(format!("AltoResizeController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        self.ctl.tick()
    }
}

/// `ExpandHfsController`. Actions: `Open` (arg: `$hfv` writes and summarises a blank 4 MiB HFS
/// volume), `SetFlatHfv` (bool), `SetSizeMib` (int), `PickOutput`, `Pick` (the output, in the temp
/// folder), `Start`, `Close`. Probes: `open`, `flat_hfv`, `size_mib`, `can_start`, `outcome`
/// (`ok`, an error, or empty), `out_mib` (the output's size in whole MiB, rounded up).
struct ExpandHfsTarget {
    ctl: rusty_backup::controller::expand_hfs::ExpandHfsController,
    dir: tempfile::TempDir,
}

impl ExpandHfsTarget {
    fn new() -> Self {
        ExpandHfsTarget {
            ctl: rusty_backup::controller::expand_hfs::ExpandHfsController::new(
                std::sync::Arc::new(rusty_backup::model::job::NoNotify),
            ),
            dir: tempfile::tempdir().expect("temp dir"),
        }
    }
}

impl Target for ExpandHfsTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::expand_hfs::{purpose, ExpandHfsAction};
        let a = match action {
            "Open" => {
                if arg_str(arg)? != "$hfv" {
                    return Err("Open takes $hfv".into());
                }
                let p = self.dir.path().join("vol.hfv");
                let bytes = fs_mac::hfs::create_blank_hfs(4 << 20, 4096, "Scenario")
                    .map_err(|e| e.to_string())?;
                std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                let src = rusty_backup::model::hfs_expand_runner::summarize_source(&p, 0, 4 << 20)
                    .map_err(|e| e.to_string())?;
                ExpandHfsAction::Open(src)
            }
            "SetFlatHfv" => ExpandHfsAction::SetFlatHfv(
                arg.and_then(Value::as_bool)
                    .ok_or("SetFlatHfv needs a bool")?,
            ),
            "SetSizeMib" => ExpandHfsAction::SetSizeMib(
                arg.and_then(Value::as_integer)
                    .ok_or("SetSizeMib needs an int")? as u32,
            ),
            "PickOutput" => ExpandHfsAction::PickOutput,
            "Pick" => ExpandHfsAction::Picked {
                purpose: purpose::OUTPUT,
                path: Some(self.dir.path().join("out.img")),
            },
            "Start" => ExpandHfsAction::Start,
            "Close" => ExpandHfsAction::Close,
            other => return Err(format!("ExpandHfsController has no action {other:?}")),
        };
        Ok(self.ctl.apply(a))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "open" => Value::Boolean(self.ctl.is_open()),
            "flat_hfv" => Value::Boolean(self.ctl.flat_hfv()),
            "size_mib" => Value::Integer(self.ctl.size_mib() as i64),
            "can_start" => Value::Boolean(self.ctl.can_start()),
            "outcome" => Value::String(match self.ctl.outcome() {
                Some(Ok(())) => "ok".to_string(),
                Some(Err(e)) => e.clone(),
                None => String::new(),
            }),
            "out_mib" => Value::Integer(
                std::fs::metadata(self.dir.path().join("out.img"))
                    .map(|m| m.len().div_ceil(1 << 20) as i64)
                    .unwrap_or(0),
            ),
            other => return Err(format!("ExpandHfsController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        self.ctl.tick()
    }
}

/// `ConvertController`. Actions: `SetSource` (`$folder`: two 1.44 MB FAT floppies, one in a
/// subfolder; `$floppy`: one), `SetRecursive` (bool), `SetFormat` (`kind:id`, e.g. `floppy:dc42`),
/// `SetFloppySize` (`same`, `720k`, ...), `SetSizing` (`keep`, `minimum`, `minimum+10%`),
/// `SetVerify` (bool), `PickOutput`, `AnswerOutput` (the temp output folder), `SelectNone`,
/// `SelectAll`, `Start`, `Skip` / `Overwrite` / `Back` (the conflict answer), `Clear`.
/// Probes: `files`, `kinds` (comma-joined), `row0` (the first row's result), `output`
/// (`set` / empty), `can_start`, `problem`, `running`, `result`, `outputs` (relative paths
/// below the output folder, comma-joined), `log`.
struct ConvertTarget {
    ctl: rusty_backup::controller::convert::ConvertController,
    src: tempfile::TempDir,
    out: tempfile::TempDir,
    log: Vec<String>,
}

impl ConvertTarget {
    fn new() -> Self {
        ConvertTarget {
            ctl: rusty_backup::controller::convert::ConvertController::new(std::sync::Arc::new(
                rusty_backup::model::job::NoNotify,
            )),
            src: tempfile::tempdir().expect("temp dir"),
            out: tempfile::tempdir().expect("temp dir"),
            log: Vec::new(),
        }
    }

    fn floppy(&self, rel: &str) -> Result<PathBuf, String> {
        let p = self.src.path().join(rel);
        if let Some(dir) = p.parent() {
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        }
        let img = fs_pc::fat::create_dos_floppy(1_474_560, Some("SCENARIO"))
            .map_err(|e| e.to_string())?;
        std::fs::write(&p, img).map_err(|e| e.to_string())?;
        Ok(p)
    }

    fn walk(dir: &Path, root: &Path, out: &mut Vec<String>) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                Self::walk(&p, root, out);
            } else if let Ok(rel) = p.strip_prefix(root) {
                out.push(rel.display().to_string().replace('\\', "/"));
            }
        }
    }
}

impl Target for ConvertTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::convert::{
            purpose, ChdChoices, ConvertAction as A, FloppySize, Format, ImageKind, SizeChoice,
        };
        let a = match action {
            "SetSource" => match arg_str(arg)? {
                "$folder" => {
                    self.floppy("a.img")?;
                    self.floppy("sub/b.img")?;
                    A::SetSource(self.src.path().to_path_buf())
                }
                "$floppy" => A::SetSource(self.floppy("one.img")?),
                other => return Err(format!("SetSource takes $folder or $floppy, not {other}")),
            },
            "SetRecursive" => A::SetRecursive(arg.and_then(Value::as_bool).ok_or("needs a bool")?),
            "SetVerify" => A::SetVerify(arg.and_then(Value::as_bool).ok_or("needs a bool")?),
            "SetFormat" => {
                let (kind, id) = arg_str(arg)?.split_once(':').ok_or("kind:id")?;
                let kind = match kind {
                    "hard_disk" => ImageKind::HardDisk,
                    "floppy" => ImageKind::Floppy,
                    "disc" => ImageKind::Disc,
                    other => return Err(format!("no kind {other}")),
                };
                A::SetFormat(kind, Format::from_id(id).ok_or("no such format")?)
            }
            "SetFloppySize" => A::SetFloppySize(FloppySize::parse(arg_str(arg)?)?),
            "SetSizing" => A::SetSizing(match arg_str(arg)? {
                "keep" => SizeChoice::Keep,
                "minimum" => SizeChoice::Minimum,
                _ => SizeChoice::Extra,
            }),
            "PickOutput" => A::PickOutput,
            "AnswerOutput" => A::Picked {
                purpose: purpose::OUTPUT_FOLDER,
                path: Some(self.out.path().to_path_buf()),
            },
            "SelectNone" => A::SelectNone,
            "SelectAll" => A::SelectAll,
            "Start" => A::Start(ChdChoices::default()),
            "Skip" | "Overwrite" | "Back" => A::Chose {
                purpose: purpose::CONFLICTS,
                index: ["Skip", "Overwrite", "Back"]
                    .iter()
                    .position(|n| *n == action)
                    .unwrap_or(2),
            },
            "Clear" => A::Clear,
            other => return Err(format!("ConvertController has no action {other:?}")),
        };
        Ok(self.ctl.apply(a))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "files" => Value::Integer(self.ctl.items().len() as i64),
            "kinds" => Value::String(
                self.ctl
                    .shown_kinds()
                    .iter()
                    .map(|k| k.label())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            "row0" => Value::String(
                self.ctl
                    .rows()
                    .first()
                    .map(|r| r.outcome.clone())
                    .unwrap_or_default(),
            ),
            "output" => Value::String(
                if self.ctl.output().is_some() {
                    "set"
                } else {
                    ""
                }
                .into(),
            ),
            "can_start" => Value::Boolean(self.ctl.can_start()),
            "problem" => Value::String(self.ctl.start_problem().unwrap_or_default()),
            "running" => Value::Boolean(self.ctl.is_running()),
            "result" => Value::String(match self.ctl.last_result() {
                Some(Ok(r)) => format!(
                    "{} ok, {} failed, {} skipped",
                    r.succeeded, r.failed, r.skipped
                ),
                Some(Err(e)) => format!("error: {e}"),
                None => String::new(),
            }),
            "outputs" => {
                let mut names = Vec::new();
                Self::walk(self.out.path(), self.out.path(), &mut names);
                names.sort();
                Value::String(names.join(","))
            }
            "log" => Value::String(self.log.join("\n")),
            other => return Err(format!("ConvertController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        let fx = self.ctl.tick();
        self.log
            .extend(self.ctl.take_log().into_iter().map(|(_, line)| line));
        fx
    }
}

/// `ArchivesController`. Actions: `Open` (arg: `$sit` writes a two-file StuffIt archive, or a
/// path), `Untick` (an entry index), `SetFormat` (`raw`, `binhex`, `macbinary`, `appledouble`),
/// `ExtractSelected`, `ExtractAll`, `Pick` (answers the folder picker with `out/`), `Close`.
/// Probes: `loaded`, `files`, `selected`, `error`, `extracted`, `log`, `outputs`, `mountable`,
/// `mounted` (the file name handed to Inspect).
struct ArchivesTarget {
    ctl: rusty_backup::controller::archives::ArchivesController,
    dir: tempfile::TempDir,
    asked: Option<&'static str>,
    log: Vec<String>,
    mounted: Option<(PathBuf, tempfile::TempDir)>,
}

impl ArchivesTarget {
    fn new() -> Self {
        ArchivesTarget {
            ctl: rusty_backup::controller::archives::ArchivesController::new(std::sync::Arc::new(
                rusty_backup::controller::archives::NoNotify,
            )),
            dir: tempfile::tempdir().expect("temp dir"),
            asked: None,
            log: Vec::new(),
            mounted: None,
        }
    }

    fn take_requests(&mut self) {
        use rusty_backup::controller::archives::HostRequest;
        for req in self.ctl.take_requests() {
            match req {
                HostRequest::RememberRecent(_) => {}
                HostRequest::OpenInInspect { path, guard } => self.mounted = Some((path, guard)),
            }
        }
    }
}

impl Target for ArchivesTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::archives::{ArchivesAction as A, ForkFormat};
        let a = match action {
            "Open" => A::Open(match arg_str(arg)? {
                "$sit" => {
                    use arc_mac::stuffit::{build_archive, StuffItInput, WriteMethod};
                    let file = |name: &str, data: &[u8]| StuffItInput {
                        name: name.into(),
                        type_code: *b"TEXT",
                        creator_code: *b"ttxt",
                        finder_flags: 0,
                        create_date: 0,
                        mod_date: 0,
                        data_fork: data.to_vec(),
                        resource_fork: b"rsrc".to_vec(),
                    };
                    let bytes = build_archive(
                        &[file("one", b"first"), file("two", b"second")],
                        WriteMethod::Store,
                    )
                    .map_err(|e| e.to_string())?;
                    let p = self.dir.path().join("a.sit");
                    std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                    p
                }
                "$tome" => {
                    // An Installer Tome with stored forks, named as on a disc: no extension.
                    let mut t = vec![0u8; 0x24 + 2 * 0x80];
                    t[0..4].copy_from_slice(&arc_mac::tome::TOME_MAGIC);
                    t[0x1b] = 2;
                    let files: [(&str, &[u8], &[u8]); 2] =
                        [("Read Me", b"hello", b""), ("Beep", b"", b"snd!")];
                    for (i, (name, data, rsrc)) in files.into_iter().enumerate() {
                        let r = 0x24 + i * 0x80;
                        t[r + 6] = name.len() as u8;
                        t[r + 7..r + 7 + name.len()].copy_from_slice(name.as_bytes());
                        t[r + 0x26..r + 0x2e].copy_from_slice(b"TEXTttxt");
                        for (at, fork) in [(0x3c, data), (0x4c, rsrc)] {
                            if fork.is_empty() {
                                continue;
                            }
                            let rec = [fork.len() as u32, t.len() as u32, fork.len() as u32 + 4];
                            for (k, v) in rec.iter().enumerate() {
                                t[r + at + 4 * k..r + at + 4 * k + 4]
                                    .copy_from_slice(&v.to_be_bytes());
                            }
                            t.extend_from_slice(&[1, 0, 0, 0]);
                            t.extend_from_slice(fork);
                        }
                    }
                    let p = self.dir.path().join("Installation Tome");
                    std::fs::write(&p, t).map_err(|e| e.to_string())?;
                    p
                }
                "$sit_hfs" => {
                    use arc_mac::stuffit::{build_archive, StuffItInput, WriteMethod};
                    let disk = fs_mac::hfs::create_blank_hfs(1024 * 1024, 512, "Disk")
                        .map_err(|e| e.to_string())?;
                    let entry = StuffItInput {
                        name: "Disk.image".into(),
                        type_code: *b"rohd",
                        creator_code: *b"ddsk",
                        finder_flags: 0,
                        create_date: 0,
                        mod_date: 0,
                        data_fork: disk,
                        resource_fork: Vec::new(),
                    };
                    let bytes =
                        build_archive(&[entry], WriteMethod::Store).map_err(|e| e.to_string())?;
                    let p = self.dir.path().join("disk.sit");
                    std::fs::write(&p, bytes).map_err(|e| e.to_string())?;
                    p
                }
                other => PathBuf::from(other),
            }),
            "Untick" => A::SetSelected(
                arg.and_then(Value::as_integer)
                    .ok_or("Untick needs an index")? as usize,
                false,
            ),
            "SetFormat" => A::SetFormat(match arg_str(arg)? {
                "raw" => ForkFormat::Raw,
                "binhex" => ForkFormat::BinHex,
                "macbinary" => ForkFormat::MacBinary,
                "appledouble" => ForkFormat::AppleDouble,
                _ => return Err("SetFormat takes raw, binhex, macbinary or appledouble".into()),
            }),
            "ExtractSelected" => A::ExtractSelected,
            "ExtractAll" => A::ExtractAll,
            "Pick" => A::Picked {
                purpose: self.asked.take().ok_or("no folder picker is open")?,
                path: Some(self.dir.path().join("out")),
            },
            "Close" => A::Close,
            "Mount" => A::Mount,
            other => return Err(format!("ArchivesController has no action {other:?}")),
        };
        let fx = self.ctl.apply(a);
        self.take_requests();
        for e in &fx {
            if let Effect::PickFolder(spec) = e {
                self.asked = Some(spec.purpose);
            }
        }
        Ok(fx)
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "loaded" => Value::Boolean(self.ctl.is_loaded()),
            "files" => Value::Integer(self.ctl.file_count() as i64),
            "selected" => Value::Integer(self.ctl.selected_file_count() as i64),
            "error" => Value::String(
                self.ctl
                    .load_error()
                    .map(|e| e.message.clone())
                    .unwrap_or_default(),
            ),
            "extracted" => Value::Integer(match self.ctl.last_extract() {
                Some(Ok((stats, _))) => stats.files as i64,
                _ => -1,
            }),
            "log" => Value::String(self.log.join("\n")),
            "outputs" => {
                let mut names: Vec<String> = std::fs::read_dir(self.dir.path().join("out"))
                    .map(|rd| {
                        rd.filter_map(|e| e.ok())
                            .map(|e| e.file_name().to_string_lossy().into_owned())
                            .collect()
                    })
                    .unwrap_or_default();
                names.sort();
                Value::String(names.join(","))
            }
            "mountable" => Value::String(
                self.ctl
                    .mountable()
                    .map(|k| k.label().to_string())
                    .unwrap_or_default(),
            ),
            "mounted" => Value::String(
                self.mounted
                    .as_ref()
                    .and_then(|(p, _)| p.file_name())
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default(),
            ),
            other => return Err(format!("ArchivesController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        let fx = self.ctl.tick();
        self.log
            .extend(self.ctl.take_log().into_iter().map(|(_, line)| line));
        self.take_requests();
        fx
    }
}

/// `SettingsController` over an in-memory config with two recent files. Actions: `Open`,
/// `SetUpdateCheck` (bool), `SetRepoUrl`, `ClearRecent`, `Save`, `Close`. Probes: `open`,
/// `update_check`, `repo_url`, `recent_count`, `status`, `clear_label`.
struct SettingsTarget(rusty_backup::controller::settings::SettingsController);

impl SettingsTarget {
    fn new() -> Self {
        use rusty_backup::controller::app::{ConfigStore, MemoryConfig};
        let mut store = MemoryConfig::default();
        let mut cfg = store.load();
        cfg.remember_file(rusty_backup::update::RecentMode::Inspect, "/a.img");
        cfg.remember_file(rusty_backup::update::RecentMode::Archives, "/b.sit");
        store.save(&cfg);
        SettingsTarget(
            rusty_backup::controller::settings::SettingsController::with_store(Box::new(store)),
        )
    }
}

impl Target for SettingsTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::settings::SettingsAction as A;
        let a = match action {
            "Open" => A::Open,
            "SetUpdateCheck" => A::SetUpdateCheck(
                arg.and_then(Value::as_bool)
                    .ok_or("SetUpdateCheck needs a bool")?,
            ),
            "SetRepoUrl" => A::SetRepoUrl(arg_str(arg)?.to_string()),
            "ClearRecent" => A::ClearRecent,
            "Save" => A::Save,
            "Close" => A::Close,
            other => return Err(format!("SettingsController has no action {other:?}")),
        };
        Ok(self.0.apply(a))
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "open" => Value::Boolean(self.0.is_open()),
            "update_check" => Value::Boolean(self.0.update_check()),
            "repo_url" => Value::String(self.0.repo_url().to_string()),
            "recent_count" => Value::Integer(self.0.recent_count() as i64),
            "status" => Value::String(self.0.status().unwrap_or("").to_string()),
            "clear_label" => Value::String(self.0.clear_recent_label()),
            other => return Err(format!("SettingsController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.0.tick()
    }
}

/// `ResizeController`, opened from Inspect's plan. Actions: `Open` (arg: `$sgi` writes a 64 MiB
/// SGI volume header + EFS disk image and inspects it), `Custom` / `Original` (the EFS row's
/// mode), `SetSize` (MiB as a string), `Preview`, `Apply`, `Close`. Probes: `open`, `rows`,
/// `plan_error`, `preview`, `can_apply`, `changed` (a write ended), `log`, `file_mib`.
struct ResizeTarget {
    ctl: rusty_backup::controller::resize::ResizeController,
    dir: tempfile::TempDir,
    efs: usize,
    changed: bool,
    log: Vec<String>,
}

impl ResizeTarget {
    fn new() -> Self {
        ResizeTarget {
            ctl: rusty_backup::controller::resize::ResizeController::new(std::sync::Arc::new(
                rusty_backup::model::job::NoNotify,
            )),
            dir: tempfile::tempdir().expect("temp dir"),
            efs: 0,
            changed: false,
            log: Vec::new(),
        }
    }

    fn note(&mut self) {
        self.changed |= self.ctl.take_disk_changed();
        self.log
            .extend(self.ctl.take_log().into_iter().map(|(_, m)| m));
    }

    /// The IRIX disk's resize plan; `measure` runs Calc Min on its EFS partition first.
    fn open_sgi(
        &mut self,
        measure: bool,
    ) -> Result<rusty_backup::controller::resize::ResizePlan, String> {
        use rusty_backup::controller::inspect::{
            InspectAction, InspectController, InspectServices, InspectSource, JobRegistry, NoNotify,
        };
        use rusty_backup::partition::sgi_hdd_builder::{build_sgi_disk, SgiHddOptions};
        let (img, _) =
            build_sgi_disk(&SgiHddOptions::new(64 << 20, "scenario")).map_err(|e| e.to_string())?;
        let path = self.dir.path().join("irix.img");
        std::fs::write(&path, img).map_err(|e| e.to_string())?;
        let mut inspect = InspectController::new(InspectServices {
            jobs: JobRegistry::new(),
            notify: std::sync::Arc::new(NoNotify),
        });
        inspect.apply(InspectAction::Open(InspectSource::Image {
            path,
            temp: None,
        }));
        while inspect.loading().is_some() {
            std::thread::sleep(std::time::Duration::from_millis(2));
            inspect.tick();
        }
        let plan = inspect.resize_plan().ok_or("no table to resize")?;
        self.efs = plan
            .partitions
            .iter()
            .find(|p| p.partition_type_byte == 0xA1)
            .map(|p| p.index)
            .ok_or("no EFS partition")?;
        if !measure {
            return Ok(plan);
        }
        inspect.apply(InspectAction::CalcMin(self.efs));
        for _ in 0..6000 {
            inspect.tick();
            if inspect
                .resize_plan()
                .is_some_and(|p| p.min_sizes.contains_key(&self.efs))
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        inspect
            .resize_plan()
            .ok_or_else(|| "no table to resize".into())
    }
}

impl Target for ResizeTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::resize::{ResizeAction, SizeMode};
        let index = self.efs;
        let a = match action {
            "Open" => {
                let measure = match arg_str(arg)? {
                    "$sgi" => true,
                    "$sgi-unmeasured" => false,
                    _ => return Err("Open takes $sgi or $sgi-unmeasured".into()),
                };
                ResizeAction::Open(Box::new(self.open_sgi(measure)?))
            }
            "Custom" => ResizeAction::SetMode {
                index,
                mode: SizeMode::Custom,
            },
            "Original" => ResizeAction::SetMode {
                index,
                mode: SizeMode::Original,
            },
            "SetSize" => ResizeAction::SetSizeText {
                index,
                text: arg_str(arg)?.to_string(),
            },
            "Preview" => ResizeAction::Preview,
            "Apply" => ResizeAction::Apply,
            "Confirm" => ResizeAction::Confirmed {
                purpose: rusty_backup::controller::resize::purpose::APPLY,
                yes: arg.and_then(Value::as_bool).ok_or("Confirm needs a bool")?,
            },
            "Close" => ResizeAction::Close,
            other => return Err(format!("ResizeController has no action {other:?}")),
        };
        let fx = self.ctl.apply(a);
        self.note();
        Ok(fx)
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        Ok(match name {
            "open" => Value::Boolean(self.ctl.is_open()),
            "rows" => Value::Integer(self.ctl.rows().len() as i64),
            "plan_error" => Value::String(self.ctl.plan_error().unwrap_or("").to_string()),
            "preview" => Value::String(
                self.ctl
                    .preview()
                    .unwrap_or(&[])
                    .iter()
                    .map(|r| format!("{} {}", r.new_size, r.action))
                    .collect::<Vec<_>>()
                    .join("; "),
            ),
            "can_apply" => Value::Boolean(self.ctl.can_apply()),
            "running" => Value::Boolean(self.ctl.is_running()),
            "target" => Value::String(self.ctl.write_target().unwrap_or_default()),
            "changed" => Value::Boolean(self.changed),
            "log" => Value::String(self.log.join("\n")),
            "file_mib" => Value::Integer(
                std::fs::metadata(self.dir.path().join("irix.img"))
                    .map(|m| (m.len() >> 20) as i64)
                    .unwrap_or(0),
            ),
            other => return Err(format!("ResizeController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        let fx = self.ctl.tick();
        self.note();
        fx
    }
}

/// `OpticalController` on an image file, hosting the disc browser (`disc_browser`, the browser
/// pane under `PaneProfile::optical`) the way a shell does on `HostRequest::OpenBrowser`.
/// Actions: `OpenImage` (arg `$hybrid`: the committed hybrid ISO 9660 + HFS+ disc),
/// `SetOutputFormat` (`iso`, `bincue`, `chd`), `PickOutput`, `Pick` (the output, `out.<ext>`),
/// `Start`, `BrowseContents`, `SelectFs` (a label substring), `Expand` / `Select` (a path),
/// `Extract`, `PickExtract`, `Tree`, `CloseDisc`. Probes: `format`, `can_start`, `refusal`, `label`, `result`,
/// `bin_bytes`, `browsing`, `choices`, `error`, `content`, `extract_result`, `extracted`, `tree`,
/// `source`.
#[cfg(all(feature = "optical", feature = "native-zstd"))]
struct OpticalTarget {
    ctl: rusty_backup::controller::optical::OpticalController,
    browser: Option<rusty_backup::controller::commander::CommanderController>,
    tree: String,
    dir: tempfile::TempDir,
}

#[cfg(all(feature = "optical", feature = "native-zstd"))]
impl OpticalTarget {
    fn new() -> Self {
        OpticalTarget {
            ctl: rusty_backup::controller::optical::OpticalController::new(std::sync::Arc::new(
                rusty_backup::controller::optical::NoNotify,
            )),
            browser: None,
            tree: String::new(),
            dir: tempfile::tempdir().expect("temp dir"),
        }
    }

    fn out(&self) -> PathBuf {
        self.dir
            .path()
            .join(format!("out.{}", self.ctl.output_format().extension()))
    }

    fn extract_dir(&self) -> PathBuf {
        self.dir.path().join("extract")
    }

    /// Open or close the disc browser as the controller asks, as a shell does.
    fn host(&mut self) {
        use rusty_backup::controller::optical::HostRequest;
        for req in self.ctl.take_requests() {
            match req {
                HostRequest::RememberRecent(_) => {}
                HostRequest::OpenBrowser(src) => {
                    let mut b = rusty_backup::controller::optical::disc_browser(
                        rusty_backup::controller::browser::PaneServices::headless(),
                        rusty_backup::controller::keys::KeyMap::for_this_platform(),
                    );
                    b.open_disc(src);
                    self.browser = Some(b);
                }
                HostRequest::CloseBrowser => self.browser = None,
            }
        }
    }

    fn browser(
        &mut self,
    ) -> Result<&mut rusty_backup::controller::commander::CommanderController, String> {
        self.browser
            .as_mut()
            .ok_or_else(|| "the disc browser is not open".to_string())
    }

    fn pane(&self) -> Option<&rusty_backup::controller::browser::BrowserPaneController> {
        let b = self.browser.as_ref()?;
        Some(b.pane(rusty_backup::controller::commander::Side::Left))
    }

    /// The node id of the browser row showing `path`.
    fn node(&self, path: &str) -> Result<String, String> {
        let p = self.pane().ok_or("the disc browser is not open")?;
        let row = p
            .rows()
            .iter()
            .find(|r| p.row_entry(r).is_some_and(|e| e.path == path));
        row.map(|r| r.node_id.clone())
            .ok_or_else(|| format!("no row {path}"))
    }

    fn pane_act(
        &mut self,
        a: rusty_backup::controller::browser::BrowserPaneAction,
    ) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::commander::{CommanderAction, Side};
        Ok(self.browser()?.apply(CommanderAction::Pane(Side::Left, a)))
    }
}

#[cfg(all(feature = "optical", feature = "native-zstd"))]
impl Target for OpticalTarget {
    fn act(&mut self, action: &str, arg: Option<&Value>) -> Result<Vec<Effect>, String> {
        use rusty_backup::controller::browser::BrowserPaneAction as P;
        use rusty_backup::controller::commander::screen::purpose as spurpose;
        use rusty_backup::controller::commander::{CommanderAction, ExtractOptions, Side};
        use rusty_backup::controller::optical::{purpose, OpticalAction, OutputFormat};
        let a = match action {
            "OpenImage" => OpticalAction::OpenImage(match arg_str(arg)? {
                "$hybrid" => {
                    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
                    let packed =
                        std::fs::read(root.join("tests/fixtures/optical/hybrid_rsrc.iso.zst"))
                            .map_err(|e| e.to_string())?;
                    let iso = zstd::stream::decode_all(std::io::Cursor::new(packed))
                        .map_err(|e| e.to_string())?;
                    let p = self.dir.path().join("disc.iso");
                    std::fs::write(&p, iso).map_err(|e| e.to_string())?;
                    p
                }
                other => PathBuf::from(other),
            }),
            "SetOutputFormat" => OpticalAction::SetOutputFormat(match arg_str(arg)? {
                "iso" => OutputFormat::Iso,
                "bincue" => OutputFormat::BinCue,
                "chd" => OutputFormat::Chd,
                other => return Err(format!("no output format {other:?}")),
            }),
            "PickOutput" => OpticalAction::PickOutput,
            "Pick" => OpticalAction::Picked {
                purpose: purpose::OUTPUT,
                path: Some(self.out()),
            },
            "Start" => OpticalAction::Start(None),
            "Touch" => {
                let target = self.out().with_extension(arg_str(arg)?);
                std::fs::write(target, b"keep").map_err(|e| e.to_string())?;
                return Ok(Vec::new());
            }
            "Confirm" | "Deny" => OpticalAction::Confirmed {
                purpose: purpose::OVERWRITE,
                yes: action == "Confirm",
            },
            "BrowseContents" => OpticalAction::BrowseContents,
            "SelectFs" => {
                let want = arg_str(arg)?;
                let labels = self
                    .pane()
                    .map(|p| p.partition_labels())
                    .unwrap_or_default();
                let idx = labels
                    .iter()
                    .position(|l| l.contains(want))
                    .ok_or_else(|| format!("no filesystem choice like {want:?}"))?;
                return self.pane_act(P::SelectPartition(idx));
            }
            "Expand" => {
                let id = self.node(arg_str(arg)?)?;
                return self.pane_act(P::ToggleExpand(id));
            }
            "Select" => {
                let id = self.node(arg_str(arg)?)?;
                return self.pane_act(P::CursorTo(id));
            }
            "Extract" => {
                let p = self.pane().ok_or("the disc browser is not open")?;
                let path = p
                    .cursor_index()
                    .and_then(|i| p.row_entry(&p.rows()[i]))
                    .map(|e| e.path)
                    .ok_or("no cursor row")?;
                return Ok(self.browser()?.apply(CommanderAction::Extract {
                    from: Side::Left,
                    path,
                    options: ExtractOptions::default(),
                    dest: None,
                }));
            }
            "PickExtract" => {
                let dir = self.extract_dir();
                std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                return Ok(self.browser()?.apply(CommanderAction::Picked {
                    purpose: spurpose::EXTRACT,
                    path: Some(dir),
                }));
            }
            "Tree" => return self.pane_act(P::ListTree { ids: false }),
            "Block" => {
                let blocker = self.extract_dir().join(arg_str(arg)?);
                std::fs::create_dir_all(blocker).map_err(|e| e.to_string())?;
                return Ok(Vec::new());
            }
            "Overwrite" => {
                use rusty_backup::controller::commander::OnConflict;
                return Ok(self
                    .browser()?
                    .apply(CommanderAction::HostConflict(OnConflict::Replace)));
            }
            "Chose" => {
                let choice = arg.and_then(Value::as_integer).ok_or("an index `arg`")? as usize;
                return Ok(self.browser()?.apply(CommanderAction::Chose {
                    purpose: spurpose::ENTRY_FAILED,
                    choice,
                }));
            }
            "SkippedReportOk" => {
                return Ok(self.browser()?.apply(CommanderAction::SkippedReportOk));
            }
            "CloseDisc" => OpticalAction::CloseDisc,
            other => return Err(format!("OpticalController has no action {other:?}")),
        };
        let fx = self.ctl.apply(a);
        self.host();
        Ok(fx)
    }

    fn probe(&self, name: &str) -> Result<Value, String> {
        use rusty_backup::controller::commander::Side;
        let detail = self
            .browser
            .as_ref()
            .and_then(|b| b.side_detail(Side::Left));
        Ok(match name {
            "format" => Value::String(self.ctl.disc().map(|d| d.format).unwrap_or_default()),
            "source" => Value::String(
                self.ctl
                    .image()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default(),
            ),
            "can_start" => Value::Boolean(self.ctl.can_start()),
            "refusal" => Value::String(self.ctl.start_refusal().unwrap_or_default()),
            "label" => Value::String(self.ctl.start_label().to_string()),
            "result" => Value::String(match self.ctl.last_result() {
                Some(Ok(())) => "ok".to_string(),
                Some(Err(e)) => format!("error: {e}"),
                None => String::new(),
            }),
            "bin_bytes" => Value::Integer(
                std::fs::metadata(self.out().with_extension("bin"))
                    .map(|m| m.len() as i64)
                    .unwrap_or(0),
            ),
            "browsing" => Value::Boolean(self.ctl.is_browsing() && self.browser.is_some()),
            "choices" => Value::Integer(
                self.pane()
                    .map(|p| p.partition_labels().len() as i64)
                    .unwrap_or(0),
            ),
            "error" => Value::String(
                self.pane()
                    .and_then(|p| p.source_error())
                    .unwrap_or("")
                    .to_string(),
            ),
            "content" => Value::String(
                detail
                    .and_then(|d| d.preview.as_ref())
                    .map(|b| String::from_utf8_lossy(b.as_slice()).into_owned())
                    .unwrap_or_default(),
            ),
            "extract_result" => Value::String(
                self.browser
                    .as_ref()
                    .map(|b| b.status().to_string())
                    .unwrap_or_default(),
            ),
            "extracted" => Value::String({
                let mut names: Vec<String> = std::fs::read_dir(self.extract_dir())
                    .map(|rd| {
                        rd.filter_map(|e| e.ok())
                            .map(|e| e.file_name().to_string_lossy().into_owned())
                            .collect()
                    })
                    .unwrap_or_default();
                names.sort();
                names.join(",")
            }),
            "tree" => Value::String(self.tree.clone()),
            "skipped" => Value::Integer(
                self.browser
                    .as_ref()
                    .and_then(|b| b.skipped_report())
                    .map(|r| r.skipped.len() as i64)
                    .unwrap_or(0),
            ),
            "skipped_report" => Value::Boolean(
                self.browser
                    .as_ref()
                    .is_some_and(|b| b.skipped_report().is_some()),
            ),
            other => return Err(format!("OpticalController has no probe {other:?}")),
        })
    }

    fn settle(&mut self) -> Vec<Effect> {
        self.ctl.wait_idle();
        let mut fx = self.ctl.tick();
        self.host();
        if let Some(b) = self.browser.as_mut() {
            let start = std::time::Instant::now();
            fx.extend(b.tick());
            // A job waiting on a question settles there: the step answers it.
            let asking = |fx: &[Effect]| fx.iter().any(|e| matches!(e, Effect::Choose(_)));
            while b.is_working() && !asking(&fx) && start.elapsed().as_secs() < 60 {
                std::thread::sleep(std::time::Duration::from_millis(5));
                fx.extend(b.tick());
            }
            if let Some(t) = b.host_pane().take_tree_text() {
                self.tree = t.text;
            }
        }
        fx
    }
}

fn target_for(vm: &str) -> Result<Box<dyn Target>, String> {
    match vm {
        "app" => Ok(Box::new(AppController::headless())),
        "backup" => Ok(Box::new(BackupTarget::new())),
        "inspect" => Ok(Box::new(InspectTarget::new())),
        "restore" => Ok(Box::new(RestoreTarget::new())),
        "build_disk" => Ok(Box::new(BuildDiskTarget::new())),
        "disk_write" => Ok(Box::new(DiskWriteTarget::new())),
        "alto_resize" => Ok(Box::new(AltoResizeTarget::new())),
        "expand_hfs" => Ok(Box::new(ExpandHfsTarget::new())),
        "convert" => Ok(Box::new(ConvertTarget::new())),
        "archives" => Ok(Box::new(ArchivesTarget::new())),
        "settings" => Ok(Box::new(SettingsTarget::new())),
        "resize" => Ok(Box::new(ResizeTarget::new())),
        #[cfg(all(feature = "optical", feature = "native-zstd"))]
        "optical" => Ok(Box::new(OpticalTarget::new())),
        "job_probe" => Ok(Box::new(JobProbeController {
            app: AppController::headless(),
            job: None,
        })),
        other => Err(format!("unknown vm {other:?}")),
    }
}

fn run(path: &Path) -> Result<(), String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let sc: Scenario = toml::from_str(&text).map_err(|e| e.to_string())?;
    if !sc.requires.iter().all(|f| has_feature(f.as_str())) {
        return Ok(());
    }
    let mut target = target_for(&sc.vm)?;
    for (i, step) in sc.step.iter().enumerate() {
        let at = |msg: String| format!("{} step {}: {msg}", sc.name, i + 1);
        let mut effects = Vec::new();
        if let Some(action) = &step.action {
            effects = target.act(action, step.arg.as_ref()).map_err(at)?;
        }
        if step.settle {
            effects.extend(target.settle());
        }
        if let Some(want) = &step.effects {
            let got: Vec<&str> = effects.iter().map(effect_kind).collect();
            if got != *want {
                return Err(at(format!("effects {got:?}, expected {want:?}")));
            }
        }
        for (name, want) in step.expect.iter().flatten() {
            let got = target.probe(name).map_err(at)?;
            let ok = match (&got, want) {
                (Value::String(g), Value::String(w)) if w.starts_with("~") => g.contains(&w[1..]),
                _ => &got == want,
            };
            if !ok {
                return Err(at(format!("{name} = {got}, expected {want}")));
            }
        }
    }
    Ok(())
}

/// `tests/ui_scenarios`, from the root manifest or from `rb-cli-vintage/`.
fn scenario_dir() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let here = root.join("tests/ui_scenarios");
    if here.is_dir() {
        here
    } else {
        root.join("../tests/ui_scenarios")
    }
}

#[test]
fn every_ui_scenario_passes() {
    let dir = scenario_dir();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "toml"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no scenarios in {}", dir.display());
    let failures: Vec<String> = files
        .iter()
        .filter_map(|p| run(p).err().map(|e| format!("{}: {e}", p.display())))
        .collect();
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// The names in the root of a browse session, sorted and comma-joined, or the open's error.
fn list_session_root(session: &rusty_backup::model::browse_session::BrowseSession) -> String {
    let listed = session.open().and_then(|mut fs| {
        let root = fs.root()?;
        fs.list_directory(&root)
    });
    match listed {
        Ok(entries) => {
            let mut names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
            names.sort();
            names.join(",")
        }
        Err(e) => format!("error: {e}"),
    }
}
