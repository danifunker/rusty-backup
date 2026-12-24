//! Update checking functionality

use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct UpdateConfig {
    /// Defaulted when missing, so a hand-edited file still loads its other settings (RT-003).
    #[serde(default)]
    pub update_check: UpdateCheckConfig,
    /// Last-used CHD codec spec (chdman-style, e.g. `"lzma,zlib,huff,flac"`).
    /// `None` = use the profile default.
    #[serde(default)]
    pub last_chd_codecs: Option<String>,
    /// Last-used CHD hunk size in bytes. `None` = use the profile default.
    #[serde(default)]
    pub last_chd_hunk_size: Option<u32>,
    /// Windows only: whether disk-image file associations are registered for
    /// this user. Set by the installer (`--register-file-associations`) or the
    /// Settings toggle; drives the launch-time re-registration that picks up
    /// newly supported extensions after a self-update.
    #[serde(default)]
    pub file_associations_enabled: bool,
    /// `APP_VERSION` the associations were last registered for. When this no
    /// longer matches the running build, associations are refreshed on launch
    /// so a self-update that adds an extension registers it without a reinstall.
    #[serde(default)]
    pub assoc_registered_version: Option<String>,
    /// Most-recently-used rb-daemon addresses (`host:port`), newest first. Drives
    /// the GUI Optical tab's "Add remote daemon" quick-pick list. Capped to a
    /// handful of entries.
    #[serde(default)]
    pub recent_daemon_addrs: Vec<String>,
    /// Per-mode recent-files history for the GUI "Recent" quick-pick lists
    /// (Inspect, Restore, Optical, Archives, Commander). Each list is
    /// newest-first, deduped, and capped; see [`RecentFiles`].
    #[serde(default)]
    pub recent_files: RecentFiles,
    /// The listing style last chosen per file view (`commander-left`, `explorer`, ...).
    #[serde(default)]
    pub listing_styles: std::collections::BTreeMap<String, String>,
}

/// Per-mode most-recently-used file/folder history for the GUI's "Recent"
/// pickers. Each mode keeps its own list so, e.g., disc images opened on the
/// Optical tab don't clutter the Inspect tab's history. Lists are newest-first,
/// deduped, and capped to [`RecentFiles::CAP`]; paths are stored as display
/// strings. Every field is `#[serde(default)]` so a config.json written by an
/// older build (no `recent_files` key, or missing a mode) still parses.
#[derive(Debug, Default, Deserialize, Serialize, Clone)]
pub struct RecentFiles {
    #[serde(default)]
    pub inspect: Vec<String>,
    #[serde(default)]
    pub restore: Vec<String>,
    #[serde(default)]
    pub optical: Vec<String>,
    #[serde(default)]
    pub archives: Vec<String>,
    #[serde(default)]
    pub commander: Vec<String>,
    #[serde(default)]
    pub backup: Vec<String>,
}

impl RecentFiles {
    /// Maximum entries retained per mode.
    pub const CAP: usize = 10;

    /// The (newest-first) recent list for `mode`.
    pub fn list(&self, mode: RecentMode) -> &[String] {
        match mode {
            RecentMode::Inspect => &self.inspect,
            RecentMode::Restore => &self.restore,
            RecentMode::Optical => &self.optical,
            RecentMode::Archives => &self.archives,
            RecentMode::Commander => &self.commander,
            RecentMode::Backup => &self.backup,
        }
    }

    fn list_mut(&mut self, mode: RecentMode) -> &mut Vec<String> {
        match mode {
            RecentMode::Inspect => &mut self.inspect,
            RecentMode::Restore => &mut self.restore,
            RecentMode::Optical => &mut self.optical,
            RecentMode::Archives => &mut self.archives,
            RecentMode::Commander => &mut self.commander,
            RecentMode::Backup => &mut self.backup,
        }
    }

    /// Total remembered entries across every mode. Drives the Settings "Clear
    /// Recent Files" affordance (count shown, button disabled when zero).
    pub fn total(&self) -> usize {
        self.inspect.len()
            + self.restore.len()
            + self.optical.len()
            + self.archives.len()
            + self.commander.len()
            + self.backup.len()
    }

    /// Forget every mode's recent list.
    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

/// Which GUI mode a recent-files list belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecentMode {
    Inspect,
    Restore,
    Optical,
    Archives,
    Commander,
    Backup,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(default)]
pub struct UpdateCheckConfig {
    pub enabled: bool,
    pub repository_url: String,
}

impl UpdateCheckConfig {
    /// Get the API URL for checking releases
    pub fn api_url(&self) -> String {
        // Convert https://github.com/owner/repo to https://api.github.com/repos/owner/repo/releases/latest
        // Only a GitHub repository: any other URL would name the host the updater trusts (RT-001).
        let default = UpdateCheckConfig::default_repository();
        let path = self
            .repository_url
            .strip_prefix("https://github.com/")
            .or_else(|| default.strip_prefix("https://github.com/"))
            .unwrap_or_default();
        format!(
            "https://api.github.com/repos/{}/releases/latest",
            path.trim_end_matches('/')
        )
    }

    /// The project's own repository, what a missing or foreign `repository_url` falls back to.
    pub fn default_repository() -> &'static str {
        "https://github.com/danifunker/rusty-backup"
    }

    /// Get the releases page URL, on GitHub as `api_url` is.
    pub fn releases_url(&self) -> String {
        let repo = match self.repository_url.starts_with("https://github.com/") {
            true => self.repository_url.as_str(),
            false => Self::default_repository(),
        };
        format!("{}/releases", repo.trim_end_matches('/'))
    }
}

#[cfg(any(feature = "gui", feature = "tui-update"))]
#[derive(Debug, Deserialize)]
struct GithubRelease {
    tag_name: String,
    #[serde(default)]
    assets: Vec<GithubAsset>,
}

#[cfg(any(feature = "gui", feature = "tui-update"))]
#[derive(Debug, Deserialize)]
struct GithubAsset {
    name: String,
    browser_download_url: String,
}

impl Default for UpdateCheckConfig {
    fn default() -> Self {
        UpdateCheckConfig {
            enabled: true,
            repository_url: Self::default_repository().to_string(),
        }
    }
}

impl UpdateConfig {
    /// Get the user config directory path.
    ///
    /// On Linux, uses `real_user_home()` to resolve the correct config directory
    /// even when running elevated via pkexec (where `dirs::config_dir()` would
    /// return `/root/.config`).
    pub fn user_config_dir() -> Option<PathBuf> {
        // Unit tests must never write the real user's config.json (recent lists, CHD choice).
        if cfg!(test) {
            return Some(std::env::temp_dir().join("rusty-backup-test-config"));
        }
        // Flows point every shell at a scratch config; `dirs` ignores HOME and APPDATA on Windows.
        if let Some(dir) = std::env::var_os("RUSTY_BACKUP_CONFIG_DIR").filter(|d| !d.is_empty()) {
            return Some(PathBuf::from(dir));
        }
        #[cfg(target_os = "linux")]
        let config_dir = crate::os::linux::real_user_home().map(|h| h.join(".config"));
        #[cfg(not(target_os = "linux"))]
        let config_dir = dirs::config_dir();

        config_dir.map(|d| d.join("rusty-backup"))
    }

    /// Get the user config file path
    pub fn user_config_path() -> Option<PathBuf> {
        Self::user_config_dir().map(|dir| dir.join("config.json"))
    }

    /// Load configuration from config.json
    pub fn load() -> Self {
        // Try to load from user config directory first (highest priority)
        if let Some(user_config) = Self::user_config_path() {
            if let Ok(config) = Self::load_from_path(&user_config) {
                return config;
            }
        }

        // Not the current folder: a config.json there could point the updater anywhere (RT-001).
        // Try to load from executable directory
        if let Ok(exe_path) = std::env::current_exe() {
            if let Some(exe_dir) = exe_path.parent() {
                let config_path = exe_dir.join("config.json");
                if let Ok(config) = Self::load_from_path(&config_path) {
                    return config;
                }
            }
        }

        // Return default if no config found
        Self::default()
    }

    /// Save configuration to user config directory
    pub fn save(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(config_dir) = Self::user_config_dir() {
            // Create directory if it doesn't exist
            fs::create_dir_all(&config_dir)?;

            let config_path = config_dir.join("config.json");
            // A file that is there but doesn't parse is kept beside it, not lost (RT-003).
            if config_path.exists() && Self::load_from_path(&config_path).is_err() {
                let _ = fs::rename(&config_path, config_dir.join("config.json.bad"));
            }
            let json = serde_json::to_string_pretty(self)?;
            // Written beside it and renamed over it, so a cut-short write leaves the old file.
            let tmp = config_dir.join(format!(".config.json.{}.tmp", std::process::id()));
            fs::write(&tmp, json)?;
            if let Err(e) = fs::rename(&tmp, &config_path) {
                let _ = fs::remove_file(&tmp);
                return Err(e.into());
            }
            Ok(())
        } else {
            Err("Could not determine user config directory".into())
        }
    }

    fn load_from_path(path: impl Into<PathBuf>) -> Result<Self, Box<dyn std::error::Error>> {
        let content = fs::read_to_string(path.into())?;
        let config: UpdateConfig = serde_json::from_str(&content)?;
        Ok(config)
    }

    /// Record a successfully-used rb-daemon address in the MRU list (dedup,
    /// newest first, capped). No-op for a blank address.
    pub fn remember_daemon(&mut self, addr: &str) {
        let addr = addr.trim();
        if addr.is_empty() {
            return;
        }
        self.recent_daemon_addrs.retain(|a| a != addr);
        self.recent_daemon_addrs.insert(0, addr.to_string());
        self.recent_daemon_addrs.truncate(8);
    }

    /// Record a successfully-opened path in the per-mode recent-files MRU
    /// (dedup, newest first, capped to [`RecentFiles::CAP`]). No-op for a blank
    /// path.
    pub fn remember_file(&mut self, mode: RecentMode, path: &str) {
        let path = path.trim();
        if path.is_empty() {
            return;
        }
        let list = self.recent_files.list_mut(mode);
        list.retain(|p| p != path);
        list.insert(0, path.to_string());
        list.truncate(RecentFiles::CAP);
    }
}

/// Load the persisted recent-files list for `mode` (newest-first). A thin
/// convenience over `UpdateConfig::load` shared by every front-end (GUI, TUI).
pub fn load_recent(mode: RecentMode) -> Vec<String> {
    UpdateConfig::load().recent_files.list(mode).to_vec()
}

/// Record `path` as the most-recently-opened entry for `mode` (move-to-front,
/// deduped, capped), persist it, and return the updated newest-first list.
/// The single place any front-end should call on a successful open, so the MRU
/// always reflects the *most* recently opened, not a static order.
pub fn push_recent(mode: RecentMode, path: &str) -> Vec<String> {
    let mut cfg = UpdateConfig::load();
    cfg.remember_file(mode, path);
    let list = cfg.recent_files.list(mode).to_vec();
    let _ = cfg.save();
    list
}

/// Commander's merged recent list: the newest 3 of each mode, deduped, Inspect first.
pub fn merged_recent(cfg: &UpdateConfig) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for mode in [
        RecentMode::Inspect,
        RecentMode::Restore,
        RecentMode::Optical,
        RecentMode::Archives,
        RecentMode::Commander,
        RecentMode::Backup,
    ] {
        for p in cfg.recent_files.list(mode).iter().take(3) {
            if !out.contains(p) {
                out.push(p.clone());
            }
        }
    }
    out
}

#[derive(Debug, Clone)]
pub struct UpdateInfo {
    pub current_version: String,
    pub latest_version: String,
    pub releases_url: String,
    pub is_outdated: bool,
    /// Download URL of the GUI ZIP asset matching this platform/arch, if the
    /// release published one. `None` on platforms/arches we don't self-update
    /// (or if the asset is missing). Drives the in-app "Download & Install
    /// Update" flow on Windows.
    pub asset_url: Option<String>,
    /// Download URL of the standalone `rb-cli` asset for this arch, if present.
    /// Updated best-effort alongside the GUI.
    pub cli_asset_url: Option<String>,
}

/// Whether `latest` (a release tag) is newer than `current` (this build); a
/// `-dev` build is never outdated, so `update --apply` cannot downgrade it.
pub fn release_is_newer(latest: &str, current: &str) -> bool {
    let latest = latest.trim_start_matches('v');
    let current = current.trim_start_matches('v');
    if latest == current {
        return false;
    }
    // A development build is ahead of every release by definition.
    if current.ends_with("-dev") {
        return false;
    }
    // Date tags come as `YYYYMMDDHHMM` or `YYYY-MM-DD-HH-MM`; dotted versions split on dots.
    let numeric = |s: &str| -> Option<Vec<u64>> {
        s.split(['.', '-'])
            .map(|part| part.parse::<u64>().ok())
            .collect::<Option<Vec<u64>>>()
    };
    match (numeric(latest), numeric(current)) {
        // Date tags (`YYYYMMDDHHMM`) and dotted versions both order numerically.
        (Some(l), Some(c)) => l > c,
        // A version we can't order is not offered: it could be a downgrade (RT-004).
        _ => false,
    }
}

/// Check for updates from GitHub releases.
///
/// Uses reqwest, so it's gated on `gui` / `tui-update`. A plain-`tui` build
/// (e.g. the vintage macOS 10.7 CLI) compiles the MRU/config parts of this
/// module but not this network check.
#[cfg(any(feature = "gui", feature = "tui-update"))]
pub fn check_for_updates(
    config: &UpdateCheckConfig,
    current_version: &str,
) -> Result<UpdateInfo, Box<dyn std::error::Error>> {
    let client = reqwest::blocking::Client::builder()
        .user_agent("Rusty-Backup")
        .build()?;

    let api_url = config.api_url();
    // A 403 / 404 (rate limit, renamed repo) says so, not "missing field tag_name" (RT-009).
    let response = client.get(&api_url).send()?.error_for_status()?;
    let release: GithubRelease = response.json()?;

    // Remove 'v' prefix if present
    let latest_version = release.tag_name.trim_start_matches('v').to_string();
    let current = current_version.trim_start_matches('v');

    let is_outdated = release_is_newer(&latest_version, current);

    // Match this GUI's package + CLI asset for this arch so the GUI can offer an
    // in-app update. Naming is set by .github/workflows/release.yml:
    //   Rusty-Backup-windows-<arch>-<version>.zip        (egui)
    //   Rusty-Backup-Win32-windows-<arch>-<version>.zip  (the Win32 shell)
    //   Rusty-Backup-macos-<arch>-<version>.dmg          (egui; the AppKit shell's own prefix)
    //   rb-cli-{windows,macos}-<arch>-<version>.zip, rb-cli-linux[-musl]-<arch>-<version>.tar.gz
    let (asset_url, cli_asset_url) = match_assets(&release.assets, gui_asset(), cli_asset_prefix());

    Ok(UpdateInfo {
        current_version: current.to_string(),
        latest_version,
        releases_url: config.releases_url(),
        is_outdated,
        asset_url,
        cli_asset_url,
    })
}

/// The GUI package (prefix, extension) and the CLI archive (prefix) among `assets`.
#[cfg(any(feature = "gui", feature = "tui-update"))]
fn match_assets(
    assets: &[GithubAsset],
    gui: Option<(String, &str)>,
    cli: Option<String>,
) -> (Option<String>, Option<String>) {
    let find = |prefix: &str, exts: &[&str]| {
        assets
            .iter()
            .find(|a| {
                let name = a.name.to_ascii_lowercase();
                a.name.starts_with(prefix) && exts.iter().any(|e| name.ends_with(e))
            })
            .map(|a| a.browser_download_url.clone())
    };
    (
        gui.and_then(|(prefix, ext)| find(&prefix, &[ext])),
        cli.and_then(|prefix| find(&prefix, &[".zip", ".tar.gz"])),
    )
}

/// The running GUI's package in a release: its prefix and extension. Linux updates its AppImage.
#[cfg(any(feature = "gui", feature = "tui-update"))]
fn gui_asset() -> Option<(String, &'static str)> {
    #[cfg(target_os = "macos")]
    let found = Some((
        format!("{}-macos-{}-", mac::dmg_prefix(), mac::arch_tag()),
        ".dmg",
    ));
    #[cfg(windows)]
    let found = cli_arch_tag("windows", std::env::consts::ARCH, false).map(|arch| {
        let gui = crate::os::windows_gui::WindowsGui::current();
        (format!("{}-{arch}-", gui.zip_prefix()), ".zip")
    });
    #[cfg(not(any(windows, target_os = "macos")))]
    let found = None;
    found
}

/// This build's rb-cli archive in a release, up to the version; `None` where CI ships none.
#[cfg(any(feature = "gui", feature = "tui-update"))]
fn cli_asset_prefix() -> Option<String> {
    // CI's ppc64 build is big-endian; the arch name alone can't tell ppc64le apart.
    if cfg!(all(target_arch = "powerpc64", target_endian = "little")) {
        return None;
    }
    let musl = cfg!(target_env = "musl");
    let os = match (std::env::consts::OS, musl) {
        ("linux", true) => "linux-musl",
        (os, _) => os,
    };
    let arch = cli_arch_tag(os, std::env::consts::ARCH, cfg!(target_feature = "sse2"))?;
    Some(format!("rb-cli-{os}-{arch}-"))
}

/// The arch part of a release name for `os` (as the names spell it) and Rust's `arch`.
#[cfg(any(feature = "gui", feature = "tui-update"))]
fn cli_arch_tag(os: &str, arch: &str, sse2: bool) -> Option<&'static str> {
    Some(match (os, arch) {
        ("windows", "x86") => "x86",
        ("windows" | "macos" | "linux" | "linux-musl", "x86_64") => "x64",
        ("windows" | "macos" | "linux" | "linux-musl", "aarch64") => "arm64",
        ("linux-musl", "x86") if sse2 => "i686",
        ("linux-musl", "x86") => "i586",
        ("linux", "riscv64") => "riscv64",
        ("linux" | "linux-musl", "powerpc") => "ppc32",
        ("linux" | "linux-musl", "powerpc64") => "ppc64",
        _ => return None,
    })
}

/// No release asset is this big; a larger one is refused rather than held in memory (RT-002).
#[cfg(any(feature = "gui", feature = "tui-update"))]
const MAX_ASSET_BYTES: u64 = 1 << 30;

/// An HTTPS URL on github.com or GitHub's asset download hosts.
#[cfg(any(feature = "gui", feature = "tui-update"))]
fn trusted_download_url(url: &str) -> bool {
    // Parsed as reqwest will connect, so a backslash, userinfo or port can't hide another host.
    let Ok(u) = reqwest::Url::parse(url) else {
        return false;
    };
    let host = u.host_str().unwrap_or("");
    u.scheme() == "https"
        && u.port().is_none()
        && (host == "github.com"
            || host == "api.github.com"
            || host.ends_with(".githubusercontent.com"))
}

/// Download a release asset into memory, reporting progress as
/// `(downloaded_bytes, total_bytes_if_known)`. reqwest-backed, so gated with the
/// rest of the network updater.
#[cfg(any(feature = "gui", feature = "tui-update"))]
fn download_bytes(
    url: &str,
    progress: &dyn Fn(u64, Option<u64>),
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    use std::io::Read;

    // Release assets come from GitHub and its download hosts only, redirects included (RT-001).
    if !trusted_download_url(url) {
        return Err(format!("refusing to download from {url}: not a GitHub release asset").into());
    }
    let policy = reqwest::redirect::Policy::custom(|attempt| {
        match trusted_download_url(attempt.url().as_str()) && attempt.previous().len() < 10 {
            true => attempt.follow(),
            false => attempt.error("redirect to an untrusted host"),
        }
    });
    let client = reqwest::blocking::Client::builder()
        .user_agent("Rusty-Backup")
        .redirect(policy)
        .build()?;
    let mut resp = client.get(url).send()?.error_for_status()?;
    let total = resp.content_length();
    if total.is_some_and(|t| t > MAX_ASSET_BYTES) {
        return Err("the release asset is larger than any rusty-backup build".into());
    }
    let reserve = total.unwrap_or(0).min(64 << 20) as usize;
    let mut buf: Vec<u8> = Vec::with_capacity(reserve);
    let mut chunk = [0u8; 65536];
    let mut downloaded: u64 = 0;
    loop {
        let n = resp.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        downloaded += n as u64;
        if downloaded > MAX_ASSET_BYTES {
            return Err("the release asset is larger than any rusty-backup build".into());
        }
        progress(downloaded, total);
    }
    Ok(buf)
}

/// Extract every file in a ZIP (flattened to basenames) into `dest`.
#[cfg(not(target_os = "macos"))]
fn extract_zip_flat(
    bytes: &[u8],
    dest: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let reader = std::io::Cursor::new(bytes);
    let mut archive = zip::ZipArchive::new(reader)?;
    for i in 0..archive.len() {
        let mut entry = archive.by_index(i)?;
        if entry.is_dir() {
            continue;
        }
        let name = entry
            .enclosed_name()
            .and_then(|p| p.file_name().map(|n| n.to_owned()))
            .ok_or("zip entry has no usable file name")?;
        let out_path = dest.join(name);
        let mut out = fs::File::create(&out_path)?;
        std::io::copy(&mut entry, &mut out)?;
    }
    Ok(())
}

/// Download the matched release package and replace the running app with it. On success the
/// caller should prompt the user and then call [`restart_app`] to relaunch into the new version.
///
/// Windows: the ZIP's exe replaces the running one (`self_replace`). macOS: the signed DMG's
/// bundle replaces the running one ([`mac::install`]); a [`ManualInstall`] error means the DMG
/// was opened for the user instead. Linux updates through its AppImage.
#[cfg(any(feature = "gui", feature = "tui-update"))]
pub fn download_and_apply_update(
    info: &UpdateInfo,
    progress: &dyn Fn(u64, Option<u64>),
) -> Result<(), Box<dyn std::error::Error>> {
    let asset_url = info
        .asset_url
        .as_ref()
        .ok_or("No downloadable update asset for this platform/arch")?;
    #[cfg(target_os = "macos")]
    {
        mac::install(asset_url, progress)
    }
    #[cfg(not(target_os = "macos"))]
    {
        apply_zip_update(info, asset_url, progress)
    }
}

/// The Windows path: the GUI's ZIP, its exe swapped for the running one, rb-cli beside it.
#[cfg(all(not(target_os = "macos"), any(feature = "gui", feature = "tui-update")))]
fn apply_zip_update(
    info: &UpdateInfo,
    asset_url: &str,
    progress: &dyn Fn(u64, Option<u64>),
) -> Result<(), Box<dyn std::error::Error>> {
    let zip_bytes = download_bytes(asset_url, progress)?;
    let staging = tempfile::Builder::new().prefix("rb-update-").tempdir()?;
    extract_zip_flat(&zip_bytes, staging.path())?;

    // Each GUI ships in its own ZIP, which the check above matched to the running one.
    let name = crate::os::windows_gui::WindowsGui::current().exe_name();
    let new_exe = staging.path().join(name);
    if !new_exe.exists() {
        return Err(format!("update archive did not contain {name}").into());
    }

    replace_running_exe(&new_exe)?;

    // Best-effort: refresh a side-by-side rb-cli.exe if the release shipped one
    // and we have a writable install dir. rb-cli is not running, so a plain
    // copy is safe. Failures here never abort the GUI update.
    if let Some(cli_url) = info.cli_asset_url.as_ref() {
        if let Err(e) = update_sidecar_cli(cli_url) {
            log::warn!("rb-cli beside the app was not updated: {e}");
        }
    }

    Ok(())
}

/// Replace the running `rb-cli` with the release's: download its archive, take the executable out
/// and swap it in. Returns the path replaced; anything but a valid rb-cli leaves it alone.
#[cfg(all(any(unix, windows), any(feature = "tui-update", feature = "gui")))]
pub fn download_and_apply_cli_update(
    info: &UpdateInfo,
    progress: &dyn Fn(u64, Option<u64>),
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let asset_url = info
        .cli_asset_url
        .as_ref()
        .ok_or("No downloadable rb-cli asset for this platform/arch")?;
    let exe = std::env::current_exe()?;
    let bytes = download_bytes(asset_url, progress)?;
    let new_bytes = extract_cli_binary(asset_url, &bytes)?;
    swap_running_cli(&exe, &new_bytes)?;
    Ok(exe)
}

/// Windows can't overwrite a running exe, so `self_replace` moves it aside first.
#[cfg(all(windows, any(feature = "tui-update", feature = "gui")))]
fn swap_running_cli(
    _exe: &std::path::Path,
    new_bytes: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    let staging = tempfile::Builder::new().prefix("rb-update-").tempdir()?;
    let new_exe = staging.path().join("rb-cli.exe");
    fs::write(&new_exe, new_bytes)?;
    replace_running_exe(&new_exe)
}

/// Unix: a temp file beside the binary, renamed over it (the running program keeps its inode).
#[cfg(all(unix, any(feature = "tui-update", feature = "gui")))]
fn swap_running_cli(
    exe: &std::path::Path,
    new_bytes: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;

    let exe_name = exe
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("rb-cli")
        .to_string();
    let install_dir = exe
        .parent()
        .ok_or("cannot determine the install directory")?
        .to_path_buf();

    // Stage into the install dir (same filesystem) so the final rename is atomic.
    let tmp = install_dir.join(format!(".{exe_name}.update.tmp"));
    let _ = fs::remove_file(&tmp);
    {
        let mut f = fs::File::create(&tmp)?;
        use std::io::Write;
        f.write_all(new_bytes)?;
        f.flush()?;
        f.sync_all()?;
        let mut perms = f.metadata()?.permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&tmp, perms)?;
    }
    // A signed rb-cli only gives way to one signed by the same team, as the app does (RT-001).
    #[cfg(target_os = "macos")]
    if let Some(team) = mac::team_id(exe) {
        if mac::team_id(&tmp).as_deref() != Some(team.as_str()) {
            let _ = fs::remove_file(&tmp);
            return Err("the downloaded rb-cli is not signed by the same developer".into());
        }
    }
    // Atomic replace of the running binary's directory entry.
    if let Err(e) = fs::rename(&tmp, exe) {
        let _ = fs::remove_file(&tmp);
        return Err(format!("could not replace {}: {e}", exe.display()).into());
    }
    Ok(())
}

/// The `rb-cli` executable inside a downloaded asset: a `.zip`, a `.tar.gz`, or the bare binary.
#[cfg(all(any(unix, windows), any(feature = "tui-update", feature = "gui")))]
fn extract_cli_binary(url: &str, bytes: &[u8]) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let found = cli_binary_in(url, bytes)?;
    match looks_like_executable(&found) {
        true => Ok(found),
        false => Err("downloaded asset did not contain a valid rb-cli executable".into()),
    }
}

#[cfg(all(any(unix, windows), any(feature = "tui-update", feature = "gui")))]
fn cli_binary_in(url: &str, bytes: &[u8]) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let lower = url.to_ascii_lowercase();
    let matches_name = |name: &str| {
        let leaf = name.rsplit('/').next().unwrap_or(name);
        leaf == "rb-cli" || leaf == "rb-cli.exe"
    };
    if lower.ends_with(".zip") {
        use crate::compat::ZipEntryName as _;
        let reader = std::io::Cursor::new(bytes);
        let mut zip = zip::ZipArchive::new(reader)?;
        for i in 0..zip.len() {
            let entry = zip.by_index(i)?;
            if entry.is_file() && matches_name(&entry.entry_name()) {
                use std::io::Read;
                let mut out = Vec::new();
                // No bigger than the asset cap, whatever the archive claims (RT-002).
                entry.take(MAX_ASSET_BYTES).read_to_end(&mut out)?;
                return Ok(out);
            }
        }
        Err("rb-cli not found inside the .zip asset".into())
    } else if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
        let gz = flate2::read::GzDecoder::new(std::io::Cursor::new(bytes));
        let mut tar = tar::Archive::new(gz);
        for entry in tar.entries()? {
            let entry = entry?;
            let path = entry.path()?.to_string_lossy().into_owned();
            if matches_name(&path) {
                use std::io::Read;
                let mut out = Vec::new();
                // No bigger than the asset cap, whatever the archive claims (RT-002).
                entry.take(MAX_ASSET_BYTES).read_to_end(&mut out)?;
                return Ok(out);
            }
        }
        Err("rb-cli not found inside the .tar.gz asset".into())
    } else if looks_like_executable(bytes) {
        // A bare binary asset.
        Ok(bytes.to_vec())
    } else {
        Err("unrecognized rb-cli asset format (expected .zip, .tar.gz, or a raw binary)".into())
    }
}

/// True when `bytes` begins with a PE (Windows) magic number.
#[cfg(all(windows, any(feature = "tui-update", feature = "gui")))]
fn looks_like_executable(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes.starts_with(b"MZ")
}

/// True when `bytes` begins with an ELF (Linux) or Mach-O (macOS) magic number.
#[cfg(all(unix, any(feature = "tui-update", feature = "gui")))]
fn looks_like_executable(bytes: &[u8]) -> bool {
    if bytes.len() < 4 {
        return false;
    }
    let m = &bytes[..4];
    // ELF: 0x7F 'E' 'L' 'F'. Mach-O (thin/fat, LE/BE): feedface / feedfacf /
    // cafebabe / cffaedfe / cefaedfe.
    m == [0x7f, b'E', b'L', b'F']
        || matches!(
            u32::from_be_bytes([m[0], m[1], m[2], m[3]]),
            0xFEED_FACE | 0xFEED_FACF | 0xCAFE_BABE | 0xCFFA_EDFE | 0xCEFA_EDFE
        )
}

/// Replace the currently running executable's image with `new_exe`.
#[cfg(windows)]
fn replace_running_exe(new_exe: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    // self_replace handles the Windows "can't overwrite a running .exe" lock
    // by moving the running image aside and dropping the new one in place.
    self_replace::self_replace(new_exe)?;
    Ok(())
}

#[cfg(all(not(windows), not(target_os = "macos")))]
fn replace_running_exe(_new_exe: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    Err("in-app self-update is only supported on Windows".into())
}

/// Download a fresh `rb-cli.exe` next to the installed one. Best-effort.
/// reqwest-backed (via download_bytes), so gated with the rest of the updater —
/// the vintage Win7 build (no gui / tui-update) uses the stub below.
#[cfg(all(windows, any(feature = "gui", feature = "tui-update")))]
fn update_sidecar_cli(cli_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    let exe = std::env::current_exe()?;
    let install_dir = exe.parent().ok_or("cannot determine install directory")?;
    // Installer places rb-cli.exe under bin\; portable ZIP keeps it alongside.
    let candidates = [
        install_dir.join("bin").join("rb-cli.exe"),
        install_dir.join("rb-cli.exe"),
    ];
    let Some(target) = candidates.into_iter().find(|p| p.exists()) else {
        return Ok(());
    };
    let bytes = download_bytes(cli_url, &|_, _| {})?;
    let new_cli = extract_cli_binary(cli_url, &bytes)?;
    // Staged beside it, so a failed write never leaves half an rb-cli.
    let staged = target.with_extension("exe.new");
    let swapped = fs::write(&staged, new_cli).and_then(|()| fs::rename(&staged, &target));
    if swapped.is_err() {
        let _ = fs::remove_file(&staged);
    }
    Ok(swapped?)
}

#[cfg(all(
    not(windows),
    not(target_os = "macos"),
    any(feature = "gui", feature = "tui-update")
))]
fn update_sidecar_cli(_cli_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    Ok(())
}

/// Relaunch the (now-updated) executable and exit the current process.
/// Call after [`download_and_apply_update`] succeeds and the user confirms.
#[cfg(windows)]
pub fn restart_app() -> ! {
    if let Ok(exe) = std::env::current_exe() {
        let _ = std::process::Command::new(exe).spawn();
    }
    std::process::exit(0);
}

/// The update could not replace the app in place, so it opened the DMG for the user instead.
#[derive(Debug)]
pub struct ManualInstall(pub String);

impl std::fmt::Display for ManualInstall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ManualInstall {}

/// Relaunch the updated bundle and exit; a bare binary (a dev run) just exits.
#[cfg(all(target_os = "macos", any(feature = "gui", feature = "tui-update")))]
pub fn restart_app() -> ! {
    if let Some(bundle) = mac::INSTALLED.get().cloned().or_else(mac::running_bundle) {
        let _ = std::process::Command::new("/usr/bin/open")
            .arg("-n")
            .arg(&bundle)
            .spawn();
    }
    std::process::exit(0);
}

/// The macOS in-app update: the signed DMG's bundle replaces the running one (docs/appkit_shell_plan.md).
#[cfg(all(target_os = "macos", any(feature = "gui", feature = "tui-update")))]
pub(crate) mod mac {
    use super::ManualInstall;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    type Res<T> = Result<T, Box<dyn std::error::Error>>;

    /// The DMG name prefix of the running GUI: the AppKit shell or egui.
    pub fn dmg_prefix() -> &'static str {
        let exe = std::env::current_exe().ok();
        let name = exe
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .unwrap_or("");
        if name == "rusty-backup-appkit" {
            "Rusty-Backup-AppKit"
        } else {
            "Rusty-Backup"
        }
    }

    pub fn arch_tag() -> &'static str {
        if cfg!(target_arch = "aarch64") {
            "arm64"
        } else {
            "x64"
        }
    }

    /// The `.app` this process runs from (`X.app/Contents/MacOS/exe`), if any.
    pub fn running_bundle() -> Option<PathBuf> {
        let exe = std::env::current_exe().ok()?.canonicalize().ok()?;
        let bundle = exe.parent()?.parent()?.parent()?.to_path_buf();
        let is_app = bundle.extension().is_some_and(|e| e == "app");
        is_app.then_some(bundle)
    }

    /// Where the replaced bundle goes for the swap: `.X.app.old` beside it.
    fn old_path(bundle: &Path) -> Option<PathBuf> {
        let name = bundle.file_name()?.to_str()?;
        Some(bundle.with_file_name(format!(".{name}.old")))
    }

    fn run(cmd: &mut Command) -> Res<std::process::Output> {
        let out = cmd.output()?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(format!("{:?} failed: {}", cmd.get_program(), err).into());
        }
        Ok(out)
    }

    /// The bundle's (or binary's) signing Team ID, if it is signed by a developer.
    pub(super) fn team_id(app: &Path) -> Option<String> {
        let out = Command::new("/usr/bin/codesign")
            .args(["-dv", "--verbose=2"])
            .arg(app)
            .output()
            .ok()?;
        let text = String::from_utf8_lossy(&out.stderr).into_owned();
        text.lines()
            .find_map(|l| l.strip_prefix("TeamIdentifier="))
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty() && t != "not set")
    }

    /// A mounted DMG, detached when dropped.
    struct Mount(PathBuf);

    impl Drop for Mount {
        fn drop(&mut self) {
            let _ = Command::new("/usr/bin/hdiutil")
                .args(["detach", "-quiet", "-force"])
                .arg(&self.0)
                .output();
        }
    }

    /// Open the downloaded DMG in Finder and say why the user installs it.
    fn hand_over(dmg: &Path, keep: tempfile::TempDir, why: &str) -> Res<()> {
        // The DMG must outlive this call: Finder mounts it after we return.
        std::mem::forget(keep);
        run(Command::new("/usr/bin/open").arg(dmg))?;
        Err(Box::new(ManualInstall(format!(
            "{why}; the new version's disk image is open: drag the app into Applications"
        ))))
    }

    pub fn install(url: &str, progress: &dyn Fn(u64, Option<u64>)) -> Res<()> {
        let bundle = running_bundle().ok_or("this copy is not running from an app bundle")?;
        let work = tempfile::Builder::new().prefix("rb-update-").tempdir()?;
        let dmg = work.path().join("update.dmg");
        std::fs::write(&dmg, super::download_bytes(url, progress)?)?;
        let Some(team) = team_id(&bundle) else {
            return hand_over(
                &dmg,
                work,
                "this build is not signed, so it cannot check the update",
            );
        };
        let parent = bundle.parent().ok_or("the app has no parent folder")?;
        let probe = parent.join(format!(".rb-update-probe-{}", std::process::id()));
        if std::fs::write(&probe, b"").is_err() {
            return hand_over(
                &dmg,
                work,
                "the app's folder is not writable by this account",
            );
        }
        let _ = std::fs::remove_file(&probe);

        let mnt = work.path().join("mnt");
        std::fs::create_dir(&mnt)?;
        run(Command::new("/usr/bin/hdiutil")
            .args([
                "attach",
                "-nobrowse",
                "-readonly",
                "-noautoopen",
                "-mountpoint",
            ])
            .arg(&mnt)
            .arg(&dmg))?;
        let mount = Mount(mnt);
        let name = bundle.file_name().ok_or("the app has no name")?;
        let mut found = mount.0.join(name);
        if !found.exists() {
            let apps: Vec<PathBuf> = std::fs::read_dir(&mount.0)?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|e| e == "app"))
                .collect();
            if apps.len() != 1 {
                return Err("the disk image does not hold exactly one app".into());
            }
            found = apps[0].clone();
        }
        run(Command::new("/usr/bin/codesign")
            .args(["--verify", "--deep", "--strict"])
            .arg(&found))
        .map_err(|e| format!("the downloaded app's signature does not check out: {e}"))?;
        if team_id(&found).as_deref() != Some(team.as_str()) {
            return Err("the downloaded app is not signed by this app's developer".into());
        }

        let target = install_target(&bundle, found.file_name());
        let target_name = target.file_name().ok_or("the app has no name")?.to_owned();
        let fresh = target.with_file_name(format!(".{}.new", target_name.to_string_lossy()));
        let old = old_path(&bundle).ok_or("the app has no name")?;
        let _ = std::fs::remove_dir_all(&fresh);
        let _ = std::fs::remove_dir_all(&old);
        run(Command::new("/usr/bin/ditto").arg(&found).arg(&fresh))?;
        drop(mount);
        std::fs::rename(&bundle, &old)?;
        if let Err(e) = std::fs::rename(&fresh, &target) {
            let _ = std::fs::rename(&old, &bundle);
            let _ = std::fs::remove_dir_all(&fresh);
            return Err(e.into());
        }
        // The running process keeps its open files; the relaunch goes to the new bundle.
        let _ = std::fs::remove_dir_all(&old);
        let _ = INSTALLED.set(target);
        Ok(())
    }

    /// Where an update's bundle goes: under the DMG's name when the app was renamed (Rusty Backup
    /// AppKit.app became Rusty Backup.app in 2026-12) and nothing else holds that name, else in place.
    pub(super) fn install_target(bundle: &Path, new_name: Option<&std::ffi::OsStr>) -> PathBuf {
        match new_name {
            Some(n) if Some(n) != bundle.file_name() && !bundle.with_file_name(n).exists() => {
                bundle.with_file_name(n)
            }
            _ => bundle.to_path_buf(),
        }
    }

    /// The bundle an update just installed, for the relaunch (it may have a new name).
    pub static INSTALLED: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
}

/// Tests for the Unix CLI self-replace extraction (the `--apply` core). Gated
/// to the same cfg as the code under test so `cargo test` (default features
/// include `gui`) compiles and runs them.
#[cfg(all(
    test,
    target_os = "macos",
    any(feature = "tui-update", feature = "gui")
))]
mod mac_update_tests {
    use super::{cli_asset_prefix, gui_asset, match_assets, GithubAsset};

    fn asset(name: &str) -> GithubAsset {
        GithubAsset {
            name: name.to_string(),
            browser_download_url: format!("https://example.invalid/{name}"),
        }
    }

    #[test]
    fn a_renamed_app_moves_to_its_new_name_unless_taken() {
        use super::mac::install_target;
        use std::ffi::OsStr;
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("Rusty Backup AppKit.app");
        std::fs::create_dir(&old).unwrap();
        let new = OsStr::new("Rusty Backup.app");
        assert_eq!(
            install_target(&old, Some(new)),
            dir.path().join("Rusty Backup.app")
        );
        // Same name: in place.
        assert_eq!(
            install_target(&old, Some(OsStr::new("Rusty Backup AppKit.app"))),
            old
        );
        // Something else already holds the new name: keep the old one rather than clobber it.
        std::fs::create_dir(dir.path().join("Rusty Backup.app")).unwrap();
        assert_eq!(install_target(&old, Some(new)), old);
    }

    #[test]
    fn egui_takes_its_own_dmg_and_the_mac_cli() {
        let arch = if cfg!(target_arch = "aarch64") {
            "arm64"
        } else {
            "x64"
        };
        let other = if arch == "arm64" { "x64" } else { "arm64" };
        let assets = vec![
            asset("Rusty-Backup-windows-x64-1.zip"),
            asset(&format!("Rusty-Backup-AppKit-macos-{arch}-1.dmg")),
            asset(&format!("Rusty-Backup-macos-{other}-1.dmg")),
            asset(&format!("Rusty-Backup-macos-{arch}-1.dmg")),
            asset(&format!("rb-cli-macos-{arch}-1.zip")),
        ];
        // A test binary is not rusty-backup-appkit, so it counts as egui.
        let (gui, cli) = match_assets(&assets, gui_asset(), cli_asset_prefix());
        assert_eq!(
            gui.as_deref(),
            Some(format!("https://example.invalid/Rusty-Backup-macos-{arch}-1.dmg").as_str())
        );
        assert_eq!(
            cli.as_deref(),
            Some(format!("https://example.invalid/rb-cli-macos-{arch}-1.zip").as_str())
        );
    }
}

#[cfg(all(test, any(unix, windows), any(feature = "tui-update", feature = "gui")))]
mod cli_update_tests {
    use super::extract_cli_binary;
    use std::io::Write;

    /// This platform's executable magic + filler.
    fn fake_exe() -> Vec<u8> {
        let magic: &[u8] = if cfg!(windows) {
            b"MZ\x90\0"
        } else {
            b"\x7fELF"
        };
        let mut v = magic.to_vec();
        v.extend_from_slice(&[0u8; 60]);
        v
    }

    #[test]
    #[cfg(unix)]
    fn detects_elf_and_macho_magic() {
        use super::looks_like_executable;
        assert!(looks_like_executable(&fake_exe()));
        assert!(looks_like_executable(&[0xfe, 0xed, 0xfa, 0xcf, 0, 0])); // Mach-O 64
        assert!(!looks_like_executable(b"PK\x03\x04")); // a zip header
        assert!(!looks_like_executable(&[0u8; 2]));
    }

    #[test]
    fn extracts_rb_cli_from_zip() {
        let elf = fake_exe();
        let mut buf = Vec::new();
        {
            let mut zip = zip::ZipWriter::new(std::io::Cursor::new(&mut buf));
            let opts: zip::write::SimpleFileOptions = zip::write::SimpleFileOptions::default();
            zip.start_file("noise.txt", opts).unwrap();
            zip.write_all(b"ignore me").unwrap();
            zip.start_file("rb-cli", opts).unwrap();
            zip.write_all(&elf).unwrap();
            zip.finish().unwrap();
        }
        let got = extract_cli_binary("https://x/Rusty-Backup-linux.zip", &buf).unwrap();
        assert_eq!(got, elf);
    }

    #[test]
    fn extracts_rb_cli_from_tar_gz() {
        let elf = fake_exe();
        let mut gz = Vec::new();
        {
            let enc = flate2::write::GzEncoder::new(&mut gz, flate2::Compression::default());
            let mut tar = tar::Builder::new(enc);
            let mut header = tar::Header::new_gnu();
            header.set_size(elf.len() as u64);
            header.set_mode(0o755);
            header.set_cksum();
            tar.append_data(&mut header, "rb-cli", elf.as_slice())
                .unwrap();
            tar.into_inner().unwrap().finish().unwrap();
        }
        let got = extract_cli_binary("https://x/rb-cli.tar.gz", &gz).unwrap();
        assert_eq!(got, elf);
    }

    #[test]
    fn raw_binary_asset_passes_through() {
        let elf = fake_exe();
        let got = extract_cli_binary("https://x/rb-cli", &elf).unwrap();
        assert_eq!(got, elf);
    }

    #[test]
    fn rejects_zip_without_rb_cli() {
        let mut buf = Vec::new();
        {
            let mut zip = zip::ZipWriter::new(std::io::Cursor::new(&mut buf));
            let opts: zip::write::SimpleFileOptions = zip::write::SimpleFileOptions::default();
            zip.start_file("rusty-backup.exe", opts).unwrap();
            zip.write_all(b"not the cli").unwrap();
            zip.finish().unwrap();
        }
        assert!(extract_cli_binary("https://x/win.zip", &buf).is_err());
    }

    #[test]
    fn an_rb_cli_that_is_no_executable_is_refused() {
        let mut buf = Vec::new();
        {
            let mut zip = zip::ZipWriter::new(std::io::Cursor::new(&mut buf));
            let opts: zip::write::SimpleFileOptions = zip::write::SimpleFileOptions::default();
            zip.start_file("rb-cli.exe", opts).unwrap();
            zip.write_all(b"PK not an executable").unwrap();
            zip.finish().unwrap();
        }
        assert!(extract_cli_binary("https://x/win.zip", &buf).is_err());
    }
}

/// Asset matching against the names `.github/workflows/release.yml` publishes (LCO-005).
#[cfg(all(test, any(feature = "gui", feature = "tui-update")))]
mod asset_name_tests {
    use super::{cli_arch_tag, cli_asset_prefix, gui_asset, match_assets, GithubAsset};

    /// Every asset of release v2026-12-09-00-35 whose name starts like an app or rb-cli package.
    const RELEASE: &[&str] = &[
        "rb-cli-linux-arm64-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-musl-arm64-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-musl-i586-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-musl-i686-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-musl-ppc32-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-musl-ppc64-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-musl-x64-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-ppc32-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-ppc64-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-riscv64-2026-12-09-00-35.tar.gz",
        "rb-cli-linux-x64-2026-12-09-00-35.tar.gz",
        "rb-cli-macos-arm64-2026-12-09-00-35.zip",
        "rb-cli-macos-vintage-x64-2026-12-09-00-35.zip",
        "rb-cli-macos-x64-2026-12-09-00-35.zip",
        "rb-cli-mini-armv7",
        "rb-cli-mini-armv7-linux-2026-12-09-00-35.tar.gz",
        "rb-cli-solaris9-sparc64-2026-12-09-00-35.tar.gz",
        "rb-cli-win7-x64-2026-12-09-00-35.zip",
        "rb-cli-win7-x86-2026-12-09-00-35.zip",
        "rb-cli-windows-arm64-2026-12-09-00-35.zip",
        "rb-cli-windows-x64-2026-12-09-00-35.zip",
        "rb-cli-windows-x86-2026-12-09-00-35.zip",
        "Rusty-Backup-AppKit-macos-arm64-2026-12-09-00-35.dmg",
        "Rusty-Backup-AppKit-macos-x64-2026-12-09-00-35.dmg",
        "Rusty-Backup-Cocoa-macos-vintage-x64-2026-12-09-00-35.dmg",
        "Rusty-Backup-GTK-linux-arm64-2026-12-09-00-35.AppImage",
        "Rusty-Backup-GTK-linux-arm64-2026-12-09-00-35.AppImage.zsync",
        "Rusty-Backup-GTK-linux-arm64-2026-12-09-00-35.deb",
        "Rusty-Backup-GTK-linux-arm64-2026-12-09-00-35.pkg.tar.zst",
        "Rusty-Backup-GTK-linux-arm64-2026-12-09-00-35.rpm",
        "Rusty-Backup-GTK-linux-riscv64-2026-12-09-00-35.deb",
        "Rusty-Backup-GTK-linux-riscv64-2026-12-09-00-35.rpm",
        "Rusty-Backup-GTK-linux-riscv64-2026-12-09-00-35.tar.gz",
        "Rusty-Backup-GTK-linux-x64-2026-12-09-00-35.AppImage",
        "Rusty-Backup-GTK-linux-x64-2026-12-09-00-35.AppImage.zsync",
        "Rusty-Backup-GTK-linux-x64-2026-12-09-00-35.deb",
        "Rusty-Backup-GTK-linux-x64-2026-12-09-00-35.pkg.tar.zst",
        "Rusty-Backup-GTK-linux-x64-2026-12-09-00-35.rpm",
        "Rusty-Backup-Win32-Setup-windows-arm64-2026-12-09-00-35.exe",
        "Rusty-Backup-Win32-Setup-windows-x64-2026-12-09-00-35.exe",
        "Rusty-Backup-Win32-Setup-windows-x86-2026-12-09-00-35.exe",
        "Rusty-Backup-Win32-windows-arm64-2026-12-09-00-35.zip",
        "Rusty-Backup-Win32-windows-x64-2026-12-09-00-35.zip",
        "Rusty-Backup-Win32-windows-x86-2026-12-09-00-35.zip",
    ];

    fn assets() -> Vec<GithubAsset> {
        RELEASE
            .iter()
            .map(|n| GithubAsset {
                name: n.to_string(),
                browser_download_url: n.to_string(),
            })
            .collect()
    }

    fn cli_for(os: &str, arch: &str, sse2: bool) -> Option<String> {
        let tag = cli_arch_tag(os, arch, sse2)?;
        match_assets(&assets(), None, Some(format!("rb-cli-{os}-{tag}-"))).1
    }

    #[test]
    fn every_build_finds_its_own_rb_cli() {
        for (os, arch, sse2, want) in [
            ("windows", "x86_64", true, "rb-cli-windows-x64-"),
            ("windows", "x86", true, "rb-cli-windows-x86-"),
            ("windows", "aarch64", false, "rb-cli-windows-arm64-"),
            ("macos", "x86_64", true, "rb-cli-macos-x64-"),
            ("macos", "aarch64", false, "rb-cli-macos-arm64-"),
            ("linux", "x86_64", true, "rb-cli-linux-x64-"),
            ("linux", "aarch64", false, "rb-cli-linux-arm64-"),
            ("linux", "riscv64", false, "rb-cli-linux-riscv64-"),
            ("linux", "powerpc", false, "rb-cli-linux-ppc32-"),
            ("linux", "powerpc64", false, "rb-cli-linux-ppc64-"),
            ("linux-musl", "x86_64", true, "rb-cli-linux-musl-x64-"),
            ("linux-musl", "aarch64", false, "rb-cli-linux-musl-arm64-"),
            ("linux-musl", "x86", true, "rb-cli-linux-musl-i686-"),
            ("linux-musl", "x86", false, "rb-cli-linux-musl-i586-"),
            ("linux-musl", "powerpc", false, "rb-cli-linux-musl-ppc32-"),
            ("linux-musl", "powerpc64", false, "rb-cli-linux-musl-ppc64-"),
        ] {
            let got = cli_for(os, arch, sse2);
            assert!(
                got.as_deref().is_some_and(|n| n.starts_with(want)),
                "{os} {arch}: {got:?}"
            );
        }
        // CI ships none of these, so no other build's archive may stand in for them.
        for (os, arch) in [("linux", "x86"), ("freebsd", "x86_64"), ("linux", "arm")] {
            assert_eq!(cli_for(os, arch, true), None, "{os} {arch}");
        }
    }

    #[test]
    fn a_gui_and_its_rb_cli_never_take_each_others_package() {
        for arch in ["x64", "x86", "arm64"] {
            let gui = Some((format!("Rusty-Backup-Win32-windows-{arch}-"), ".zip"));
            let cli = Some(format!("rb-cli-windows-{arch}-"));
            let (gui, cli) = match_assets(&assets(), gui, cli);
            let v = "2026-12-09-00-35";
            assert_eq!(
                gui,
                Some(format!("Rusty-Backup-Win32-windows-{arch}-{v}.zip"))
            );
            assert_eq!(cli, Some(format!("rb-cli-windows-{arch}-{v}.zip")));
        }
    }

    #[test]
    #[cfg(any(windows, target_os = "macos"))]
    fn this_build_finds_its_rb_cli() {
        let (_, cli) = match_assets(&assets(), gui_asset(), cli_asset_prefix());
        let os = std::env::consts::OS;
        assert!(cli.is_some_and(|n| n.starts_with(&format!("rb-cli-{os}-"))));
    }

    #[test]
    #[cfg(not(any(windows, target_os = "macos")))]
    fn linux_offers_no_gui_package() {
        assert_eq!(gui_asset(), None);
        if let Some(prefix) = cli_asset_prefix() {
            assert!(prefix.starts_with("rb-cli-"));
        }
    }

    /// A renamed package in release.yml fails here instead of in a user's `rb-cli update`.
    #[test]
    fn release_yml_still_publishes_these_names() {
        let yml = concat!(env!("CARGO_MANIFEST_DIR"), "/.github/workflows/release.yml");
        // The vintage and cross manifests reuse this file from another folder.
        let Ok(yml) = std::fs::read_to_string(yml) else {
            return;
        };
        for name in [
            "rb-cli-windows-${{ matrix.arch }}-",
            "rb-cli-windows-arm64-",
            "rb-cli-macos-${{ matrix.arch }}-",
            "rb-cli-linux-${{ matrix.arch }}-",
            "rb-cli-linux-musl-${{ matrix.arch }}-",
            "Rusty-Backup-Win32-windows-${{ matrix.arch }}-",
            "Rusty-Backup-Win32-windows-arm64-",
        ] {
            assert!(yml.contains(name), "release.yml no longer publishes {name}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RT-001: only GitHub hosts over HTTPS, however the URL is spelled.
    #[cfg(any(feature = "gui", feature = "tui-update"))]
    #[test]
    fn downloads_trust_only_github_hosts() {
        assert!(trusted_download_url(
            "https://github.com/o/r/releases/download/v1/a.zip"
        ));
        assert!(trusted_download_url(
            "https://objects.githubusercontent.com/x"
        ));
        for bad in [
            "http://github.com/o/r",
            "https://github.com@evil.com/x",
            "https://evil.com\\@x.githubusercontent.com/",
            "https://github.com:8443/x",
            "https://githubusercontent.com.evil.com/x",
            "https://evilgithub.com/x",
        ] {
            assert!(!trusted_download_url(bad), "{bad}");
        }
    }

    /// RT-003: a hand-edited `update_check` with one field keeps the other's default, not every setting's.
    #[test]
    fn a_partial_update_check_keeps_its_own_fields() {
        let cfg: UpdateConfig = serde_json::from_str(
            r#"{"update_check": {"enabled": false}, "file_associations_enabled": true}"#,
        )
        .unwrap();
        assert!(!cfg.update_check.enabled);
        assert!(cfg.file_associations_enabled);
        assert_eq!(
            cfg.update_check.repository_url,
            UpdateCheckConfig::default_repository()
        );
    }

    #[test]
    fn release_is_newer_orders_tags_and_spares_dev_builds() {
        // Date tags order numerically, and equal means up to date.
        assert!(release_is_newer("202609011200", "202608311200"));
        assert!(!release_is_newer("202608311200", "202609011200"));
        assert!(!release_is_newer("v202609011200", "202609011200"));
        // Dotted versions the same way.
        assert!(release_is_newer("0.2.0", "0.1.9"));
        assert!(!release_is_newer("0.1.9", "0.2.0"));
        // A -dev build is never "outdated" (the old check offered a downgrade).
        assert!(!release_is_newer("202609011200", "0.1.0-dev"));
        assert!(!release_is_newer("202609011200", "202609020000-dev"));
        // Dashed date tags order numerically too: an older release is not an update.
        assert!(!release_is_newer("v2026-11-07-03-46", "2026-11-07-13-44"));
        assert!(release_is_newer("v2026-11-08-00-01", "2026-11-07-13-44"));
    }

    #[test]
    fn remember_daemon_is_mru_deduped_capped() {
        let mut cfg = UpdateConfig::default();
        cfg.remember_daemon("a:1");
        cfg.remember_daemon("b:2");
        // Re-using an address moves it to the front (no duplicate).
        cfg.remember_daemon("a:1");
        assert_eq!(cfg.recent_daemon_addrs, vec!["a:1", "b:2"]);
        // Blank / whitespace is ignored.
        cfg.remember_daemon("   ");
        assert_eq!(cfg.recent_daemon_addrs.len(), 2);
        // Capped at 8, newest first.
        for i in 0..10 {
            cfg.remember_daemon(&format!("h:{i}"));
        }
        assert_eq!(cfg.recent_daemon_addrs.len(), 8);
        assert_eq!(cfg.recent_daemon_addrs[0], "h:9");
    }

    #[test]
    fn remember_file_is_per_mode_mru_deduped_capped() {
        let mut cfg = UpdateConfig::default();
        cfg.remember_file(RecentMode::Inspect, "/a.img");
        cfg.remember_file(RecentMode::Inspect, "/b.img");
        // Re-using a path moves it to the front (no duplicate).
        cfg.remember_file(RecentMode::Inspect, "/a.img");
        assert_eq!(
            cfg.recent_files.list(RecentMode::Inspect),
            ["/a.img", "/b.img"]
        );
        // Lists are per-mode: Optical is independent of Inspect.
        cfg.remember_file(RecentMode::Optical, "/disc.iso");
        assert_eq!(cfg.recent_files.list(RecentMode::Optical), ["/disc.iso"]);
        assert_eq!(cfg.recent_files.list(RecentMode::Inspect).len(), 2);
        // Blank / whitespace is ignored.
        cfg.remember_file(RecentMode::Inspect, "   ");
        assert_eq!(cfg.recent_files.list(RecentMode::Inspect).len(), 2);
        // Capped at CAP, newest first.
        for i in 0..(RecentFiles::CAP + 5) {
            cfg.remember_file(RecentMode::Inspect, &format!("/f{i}.img"));
        }
        assert_eq!(
            cfg.recent_files.list(RecentMode::Inspect).len(),
            RecentFiles::CAP
        );
        assert_eq!(
            cfg.recent_files.list(RecentMode::Inspect)[0],
            format!("/f{}.img", RecentFiles::CAP + 4)
        );
    }

    #[test]
    fn recent_files_total_and_clear() {
        let mut cfg = UpdateConfig::default();
        assert_eq!(cfg.recent_files.total(), 0);
        cfg.remember_file(RecentMode::Inspect, "/a.img");
        cfg.remember_file(RecentMode::Inspect, "/b.img");
        cfg.remember_file(RecentMode::Optical, "/disc.iso");
        cfg.remember_file(RecentMode::Commander, "/c.hda");
        // total() sums across every mode.
        assert_eq!(cfg.recent_files.total(), 4);
        // clear() forgets every mode at once.
        cfg.recent_files.clear();
        assert_eq!(cfg.recent_files.total(), 0);
        assert!(cfg.recent_files.list(RecentMode::Inspect).is_empty());
        assert!(cfg.recent_files.list(RecentMode::Optical).is_empty());
        assert!(cfg.recent_files.list(RecentMode::Commander).is_empty());
    }
}
