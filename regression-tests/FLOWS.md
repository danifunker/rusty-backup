# Front-end flows (tier 8)

A **flow** is an end-to-end case: it drives a real front-end the way a user
would, then checks what the front-end produced with ordinary `rb-cli` steps.
Flows prove that a shell is *wired* to the shared controllers. The logic itself
is tested further down: the controller scenarios (`tests/ui_scenarios/`) test it
without any shell, and tiers 1-7 test the engine.

| Layer | Where | Proves |
|---|---|---|
| Unit / crate tests | `cargo test --workspace` | format code |
| Controller scenarios | `tests/ui_scenarios/*.toml` | the view-model logic, no shell |
| Tiers 0-7 | `regression-tests/cases/tier0..7` | the engine through `rb-cli` |
| **Tier 8 flows** | `regression-tests/cases/tier8` | a front-end, end to end |

Every row in [docs/capabilities.md](../docs/capabilities.md) should name at
least one flow that proves it. A capability with no flow is untested.

## Running them

```bash
rb-regress run --tiers 8                      # every flow on every shell with a driver
rb-regress run --tiers 8 --level smoke        # the high-level set, minutes
rb-regress run --area inspect --fs hfs        # after working on HFS in Inspect
rb-regress run --area files --fs ufs          # one filesystem through Commander
rb-regress run --shell gtk                    # one front-end
rb-regress list --tiers 8 --level smoke       # what would run
```

`--level smoke` keeps only cases tagged `level = "smoke"`; the default, `full`,
runs everything. `--area`, `--fs` and `--shell` take comma lists.

## Writing one

```toml
[meta]
tier = 8
group = "flow.backup"

[[case]]
id = "flow.backup.image-zstd"
description = "Back up a {fs} image to zstd from the Backup screen"
level = "smoke"
smoke_fs = ["fat"]              # the other fs values run under full only
area = ["backup"]
fs = ["fat", "hfs"]             # one instance per value: id.fat.tui, ...
shells = ["tui", "gtk"]         # one instance per shell
capabilities = ["backup.run"]

[[case.step]]                   # setup through rb-cli
args = ["new", "floppy", "{fs}", "--size", "1440K", "{scratch}/src.img"]
expect_exit = 0

[[case.step]]                   # the front-end
ui = [
  { tab = "Backup" },
  { pick = "{scratch}/src.img" },
  { activate = "backup.open_image" },
  { focus = "backup.destination" },
  { fill = "{scratch}/bk" },
  { focus = "backup.format" },
  { choose = "Zstd" },
  { activate = "backup.start" },
  { wait = "backup.done", timeout_ms = 120000 },
]

[[case.step]]                   # verify the output, never the screen alone
args = ["restore", "{scratch}/bk/job", "{scratch}/out.img"]
expect_exit = 0
```

Placeholders: `{fs}` (the matrix value), plus the usual `{scratch}`,
`{fixture}`, `{fixture_copy}`, `{cases}`.

### Controls

A flow names a control by its **controller id** (the `ids` module of the screen's
controller, e.g. `backup.format`), never by what one shell happens to call it.
Each controller says what its controls are called in a `labels` module, and
`rb-cli ui-labels` prints every controller's table; a driver that finds controls
by their text uses it. Where a shell still differs, the driver looks the id up
in [`drivers/labels.toml`](drivers/labels.toml) first:

```toml
[tui]
"backup.open_image" = { key = "o" }          # the TUI opens it with a key
[gtk]
"backup.open_image" = { label = "Open File...", via = "Select a device or image..." }
"backup.destination" = { label = "Folder", pick = "Browse..." }
"backup.format" = "Output Format"
```

An entry is a label, or a table with:

| Key | Meaning |
|---|---|
| `label` | the visible label |
| `key` | activate by these keys, space-separated (`"Tab F10"`): the TUI has keys where GTK has buttons |
| `pick` | the button whose file dialog fills this field (GTK path rows) |
| `via` | open this first: the dropdown a menu entry lives in |
| `nth` | the Nth same-named control, from 0 (on the `via` dropdown when there is one) |
| `skip` | `true`: this shell has no such step (GTK copies to a host folder at once; the TUI stages it) |

`wait`, `wait_gone` and `expect` names resolve the same way; `<task>.done`
(`backup.done`) is the controller's outcome message. The order is the shell's
section, then `[all]`, then the controllers' labels; a name none of them lists
is used as a literal label.

**Every label entry in `labels.toml` is drift** from the controllers' words
(D8): a label (`Folder` against `Destination`), a message (`Backup finished.`
against `Backup complete.`), or a behaviour (`skip`). The TUI keeps only its
keys; `[gtk]` empties once GTK reads the controllers' labels. AppKit and Win32
use the id itself as the accessibility identifier and need no section at all.

### UI ops

Each op sets exactly one action.

| Op | Meaning | TUI driver | GTK driver |
|---|---|---|---|
| `tab = "Backup"` | switch screen | counts Left / Right from the tab bar | clicks the page tab |
| `focus = "id"` | move to a control | Down, then Up, until the focused row (`> `) holds the label | finds the showing node with that name |
| `choose = "Zstd"` | set the focused control's value | Right, then Left, until the row shows it | opens the combo and picks the entry (case-insensitive); `on` / `off` for a switch |
| `activate = "id"` | press a control | its `key`, or focus it and Enter | `via` first, then the button's action; a popover entry by keyboard |
| `pick = "path"` | answer every later file or folder dialog (`RUSTY_BACKUP_TEST_PICKS`, read by `controller::picks`); put it **before** what opens one | writes `*<TAB>path` to the test-picks file; the picker confirms it at once | writes `*<TAB>path` to the test-picks file |
| `fill = "text"` | clear the focused field and type | 512 Backspaces, then the text | sets the entry's text; a `pick` field goes through its dialog |
| `key = "Enter"` / `keys = [..]` | named keys: `Enter Tab Esc Up Down Left Right F1..F12 Ctrl+K` or one character | key bytes | xdotool; Enter on a focused button presses it |
| `type = "text"` | type text | bytes | xdotool |
| `wait = "text or id"` | wait up to `timeout_ms` (default 30 s); `"A \|\| B"` waits for either (an outcome that differs by host, such as an elevated CI runner) | polls the screen | polls node names, descriptions and entry text |
| `wait_gone = "text or id"` | wait until it is no longer shown (a staged count clearing) | polls the screen | likewise |
| `wait_file = "path"` | wait until the file exists and its size holds for half a second | the runner, the same for every shell | likewise |
| `expect` / `expect_not` | the screen shows / does not show it now | after a short settle | likewise |
| `shot = "name"` | AppKit only (tier 9 tours): clear the log, then save each of the app's own windows as `name.png`, `name-2.png`... | skipped | skipped |

Prefer `wait_file` for a job's end: it is the output itself, the same on every
shell, and GTK's log panel is not in its accessibility tree, so a log line is
unreadable there.

`only = "tui"` on an op runs it on that shell only. Keep these rare: one is a
sign the two shells don't offer the same thing.

### Rules

- **Check the bytes, not the screen.** End a flow with `rb-cli` steps that open
  what the front-end wrote (`inspect`, `ls`, `get` + `files_identical`, `fsck`).
  The same check then holds for every shell.
- **Build inputs with `rb-cli`** (`new`, `put`) rather than by hand in the UI,
  unless building them is the flow.
- **Smoke stays small:** about one or two flows per area, one representative
  filesystem each. Everything else is `full`.
- **One `ui` step can hold many ops.** The shell starts at the case's first `ui`
  step and keeps running across later steps, so a flow can drive, check with
  `rb-cli`, and drive again.
- **A daemon is a background step.** `background = true` starts that `rb-cli`
  and leaves it running until the case ends; `{port}` is a free local port, and
  the runner waits until it takes connections. `network.toml` serves an image
  this way.
- **A bug a flow finds is pinned, not worked around.** Record it in
  `docs/Regression_Bugs.md` and list the case in `data/known-failures.toml`; it
  then reads `xfail` until the fix turns it `XPASS`.

## Shells and drivers

| Shell | Driver | Needs | Status |
|---|---|---|---|
| `tui` | `runner/src/tui.rs`: `rb-cli tui` in a pseudo-terminal at 120x40, `RB_TUI_ASCII=1`, a scratch `HOME` with the update check off; a small screen model reads what ratatui draws | nothing | Linux, macOS, and Windows 10 1809+ over ConPTY (`RUSTY_BACKUP_CONFIG_DIR` keeps its config in the scratch home there). About 4 s a flow on Linux, 5 s on Windows |
| `gtk` | `drivers/gtk_driver.py` over AT-SPI, run by `runner/src/gtk.rs` under `dbus-run-session -- xvfb-run` (1600x2300, scratch `HOME`, `RUSTY_BACKUP_TEST_PICKS`, ALSA into a null sink so playback is silent) | `xvfb-run`, `dbus-run-session`, `xdotool`, python3 with the Atspi typelib, a built `frontends/gtk4` (`--gtk <path>`) | Linux. About 15 s a flow |
| `appkit` | `drivers/ax_driver.swift`: Swift over AX, controls found by `AXIdentifier` (the controller id); its `labels.toml` section holds only Win32's behaviour drift and the Commander toolbar item, which has no AX identifier | `swiftc` and the AX (TCC) permission for the process running it | `runner/src/ax.rs` builds the driver into `runner/target/` and runs it (`--appkit <binary>`, default `frontends/appkit/target/release/rusty-backup-appkit`); macOS, CI target `appkit` where the runner grants AX ([docs/appkit_shell_plan.md](../docs/appkit_shell_plan.md)) |
| `cocoa` | `drivers/ax_driver.m`: `ax_driver.swift` in Objective-C, so it runs from 10.7 up; it drives the vintage Cocoa shell (`frontends-vintage/cocoa/`) with the AppKit flows' ids, labels and steps | `clang` and the AX permission (10.7 to 10.8: Universal Access's "Enable access for assistive devices") | `runner/src/ax.rs` builds it into `runner/target/ax_driver_objc` (`--cocoa <binary>`, default `frontends-vintage/cocoa/build/x86_64/Rusty Backup.app/Contents/MacOS/Rusty Backup`); every case with an `appkit` shell gets a `cocoa` instance, save those whose id or area names audio (the vintage build has no CD audio) |
| `win32` | `drivers/uia_driver.py` over UI Automation, run by `runner/src/uia.rs` (`--win32 <exe>`, default `frontends/win32/target/release/rusty-backup-win32.exe`): controls found by `AutomationId`, the controller id, else by name; scratch config and picks file as for the other shells | Python with `comtypes` | Windows, CI target `win32`. The flows that list `win32` run on it as the screens land; its `labels.toml` section holds only behaviour drift (a copy into a host folder needs no Apply) ([docs/win32_shell_plan.md](../docs/win32_shell_plan.md)) |

A case whose shell has no driver, or whose driver's tools are missing, resolves
to `skip-tool` with the reason.

Without sudo, Xvfb can be unpacked: `apt-get download xvfb` then
`dpkg-deb -x xvfb_*.deb <dir>`, and put `<dir>/usr/bin` on `PATH`.

### GTK flows under WSL

The GTK flows run on a Windows machine through WSL (Ubuntu 24.04), with no root. Clone the
repo inside WSL (building from `/mnt/c` is very slow), then:

1. `scripts/wsl-gtk-env.sh` unpacks the AT-SPI typelib, Xvfb, xauth, xkbcomp and xdotool
   into `~/gtkenv` (GTK 4 dev packages, `python3-gi` and dbus must already be installed).
2. Build `rb-cli`, `regression-tests/runner` and `frontends/gtk4` (`--release`).
3. `RB_FIXTURE_ROOT=/mnt/<drive>/... scripts/wsl-gtk-run.sh
   regression-tests/runner/target/release/rb-regress run --shell gtk --tiers 8`.

`wsl-gtk-run.sh` runs the command in a user namespace: Xvfb runs `xkbcomp` from a fixed
`/usr/bin` and needs a writable `/tmp/.X11-unix` (WSLg mounts it read-only), so it overlays
`~/gtkenv`'s tools on `/usr/bin` and mounts a private `/tmp/.X11-unix`. WSL has no sound
device, and ALSA's null sink does not keep time there, so `flow.audio.cdda-play` fails under
WSL only: the track drains at once.

### Cocoa flows on a real 10.7 Mac

`drivers/remote_cocoa.py` stands in for the Cocoa driver (`RB_COCOA_DRIVER`) and runs it on
another Mac over ssh, with Accessibility on there and someone logged in at its desktop. It
mirrors each case's scratch folder to the same path on both Macs, so the runner's scratch and
cases roots go under `/tmp`; it pushes what the runner writes before each op, pulls what the
app writes (by checksum, compressed) after each answer and every 3 s, and forwards a port the
runner's `rb-cli serve` listens on back over the ssh connection. Lion's Xcode 4.6 can't
compile the driver (object literals), so build it here for x86_64 and copy it over:

```bash
clang -arch x86_64 -mmacosx-version-min=10.7 -fno-objc-arc -O2 drivers/ax_driver.m -framework Foundation -framework ApplicationServices -o /tmp/ax_driver_objc
```

Then, with an ssh alias `lion` that has `ControlMaster auto`, the app and driver copied to
`/tmp/rbl/` on it, and `rsync -a cases/ /tmp/rbl/cases/` here:

```bash
RB_COCOA_DRIVER=$PWD/drivers/remote_cocoa.py RB_COCOA_REMOTE=lion RB_COCOA_REMOTE_APP="/tmp/rbl/app/Rusty Backup.app/Contents/MacOS/Rusty Backup" RB_COCOA_REMOTE_DRV=/tmp/rbl/drv/ax_driver_objc RB_COCOA_SYNC=/tmp/rbl/cases ./runner/target/release/rb-regress run --cases /tmp/rbl/cases --scratch-root /tmp/rbl/scratch --shell cocoa --tiers 8
```

The relay does not carry fixtures, which the app opens in place: put the ones the flows use
under a `/tmp` fixture root with `fixture-map.tsv` beside it (`/tmp/rbl/fixtures`,
`/tmp/rbl/fixture-map.tsv`), rsync that folder to the same path on the 10.7 Mac, and add
`--fixture-root /tmp/rbl/fixtures`.

All 71 cocoa flows pass this way on a 10.7.5 Mac mini (2026-11-15), CHD and optical images
included.

### What the GTK driver works around

Each of these failed silently until it was handled; keep them in mind before
"fixing" the driver.

- AT-SPI's screen coordinates are wrong under Xvfb: clicks use window
  coordinates plus the X window's origin.
- A popover is its own X surface, so a click into one misses. Popover rows (a
  dropdown's entries, a combo's choices) are reached by keyboard: a combo steps
  the counted number of rows from its current value, a menu walks until the row
  is focused.
- GTK 4 has no AT-SPI `grab_focus`, and some menu buttons ignore their action: a
  `via` dropdown is opened by its toggle's action, then by a real click if the
  entry does not show. GTK 4.22 reports every position 13 to 17 px off, so a
  click alone misses a small button.
- A page tab can share a button's name (Convert): only the `tab` op finds tabs.
- GTK 4.22 calls a FlowBox cell a table cell with its child's name: `focus` takes
  the field inside.
- One button with a name per step is listed as `"Next || Resize"`.
- A label exposes clipboard actions, so "has an action" doesn't mean "is a
  control": controls are ranked by role first.
- A combo row's title and subtitle are labels too; its value is the label in
  its list row.
- An unnamed field beside its caption (the size spin in Expand HFS Volume) is
  found from the caption; a spin button is set through its Value interface, as
  a click to commit typed text can land on its "-" button (8 MiB came out 7).
- The AT-SPI bus launcher's daemon outlives a plain kill: every child runs in
  its own process group.
- Where a drop-down's popover starts its focus differs between GTK versions: a
  choice presses Home and counts Down from the top. A bare `GtkDropDown` is
  named by its value (it ignores an accessible label), so it is found by its
  default and its value read from its name.
- A window's own Close / Minimize / Maximize ("... the window") are never a
  flow's control: "Close" would quit the app.
- With AT-SPI 2.52, `get_text_iface()` returns the node itself, so an entry's
  text is read with the static `Atspi.Text.get_text`; the old call raised and
  every typed value looked empty.
- A table cell can hold several buttons (Browse beside Check), named all
  together: activate presses the one inside with the wanted name, as a click on
  the cell's centre lands on its neighbour.
- A grouped GTK 4 check button is a radio, but AT-SPI 2.52 reports it as a
  check box; `choose` takes either (but `on` / `off` only switch).
- xdotool sends an F-key by name with Alt held (it picks that keymap level), so
  the app sees Alt+F9: F-keys go by keycode.
- `RB_DRIVER_DEBUG=<file>` appends a trace of choices and activations there.

## Finding what to press

`rb-regress tui-shot` starts the TUI the way a flow does, runs the ops given on
its command line (key names, `tab:NAME`, `type:TEXT`, `fill:TEXT`, `pick:PATH`,
`wait:TEXT`), and prints the screen after each one (reverse-video text is shown
beside its row):

```bash
rb-regress tui-shot Right Right Down type:/tmp/x.img Enter wait:partition
```

For GTK, the driver takes JSON ops on stdin, plus four that only help writing
flows: `{"op":"text"}` prints every showing node, `{"op":"tree","arg":"Label"}`
a node and its descendants with their states, `{"op":"ancestors","arg":"Label"}`
a node's parents with their actions, and `{"op":"click","arg":"Label"}` a real
click.

```bash
printf '%s\n' '{"op":"tab","arg":"Backup"}' '{"op":"text"}' |
  dbus-run-session -- xvfb-run -a -s "-screen 0 1600x2300x24" \
  python3 -I drivers/gtk_driver.py ../frontends/gtk4/target/release/rusty-backup-gtk /tmp/gtk-probe
```

## The flows

| File | Flows | Shells | Checks |
|---|---|---|---|
| `backup.toml` | a FAT image to zstd from the Backup screen; to one whole-disk VHD through the VHD options window (gtk, win32) | tui, gtk, win32, appkit | restore + byte-compare; the .vhd read back |
| `restore.toml` | a backup folder to a new image file; the folder shared with Inspect and closed on both (gtk, win32, appkit) | tui, gtk, win32, appkit | byte-compare |
| `disk-write.toml` | Write Image File through the disk writer window, with a synthesized MBR | gtk, win32, appkit | inspect + byte-compare; the TUI can join |
| `commander.toml` | a file out of a zip in a host folder into an image; opening a zip directly (R-090, fixed); each pane's own View menu, by button and by F9 (gtk) | tui, gtk, win32, appkit | byte-compare |
| `files.toml` | inject and extract on 18 filesystems through Commander | tui, gtk, win32, appkit | byte-compare + fsck |
| `inspect-hfs.toml` | Expand HFS Volume growing 1.4 MB to 8 MiB and shrinking 32 MiB to 8 MiB | tui, gtk, win32, appkit | size, byte-compare, fsck |
| `inspect-tools.toml` | Expand Image grows a built MBR image by 16 MiB, Resize Partitions previews it, and the table editor adds a partition in the free space; Export Disk Image writes a floppy as a VHD | appkit (the ids and labels are shared; the others can join) | the new partition's start LBA; the file read back from the VHD |
| `build-cd.toml` | an IRIX EFS CD from a host folder on Build Disk; an MBR disk with a labelled FAT partition through the Partitions and Options steps (gtk, win32, appkit) | tui, gtk, win32, appkit | byte-compare out of the ISO; table + label |
| `network.toml` | an `rb-cli serve` image opened in Inspect and backed up locally; Backup's Remote Drive window connecting to a daemon, a restore into an image file on one, and Optical's Add remote daemon (gtk, win32, appkit); Expand Image on a daemon's image, resized by the daemon (appkit) | tui, gtk, win32, appkit | restore + byte-compare |
| `optical.toml` | browse an ISO and a CD CHD, extract a file through the UI | tui, gtk, win32, appkit | against `rb-cli optical extract` |
| `settings.toml` | the update URL saved in Settings and found again in a fresh window (the association box is left alone: Save would touch the registry; AppKit has none) | gtk, win32, appkit | the reopened form |
| `convert.toml` | the ISO fixture to a CD CHD on the Convert tab; floppies made by rb-cli (HFS 800 KB, FAT 720 KB) to DiskCopy 4.2, MOOF, 2MG and D88 | gtk, win32, appkit; the floppies also cocoa | a file out of the CHD against the same file out of the ISO; the floppy's file read back out of each container |
| `archives.toml` | open the StuffIt archive off the ISO fixture on Archives, extract all as raw forks | gtk, win32, appkit | against `rb-cli archive extract` |
| `audio.toml` | play a CD-DA track | gtk, win32, appkit (no TUI player by design; under WSL the GTK run fails, see above) | the position advances |
| `browse.toml` | Inspect's Browse opens the volume, Extract All writes it to a host folder, Close returns to Inspect; the header's partition switcher moves a two-partition image's browser from partition 1 to 2; Edit Mode stages a new folder through the name prompt and Apply writes it; Edit as text replaces a file's text and Apply writes it; Export Volume writes a zip (appkit) | gtk, win32, appkit | the TUI can join once its extract-to-folder step is checked |

## The AppKit screenshot tour (tier 9)

The flows prove behaviour through the accessibility tree; nothing in them looks at the screen.
`cases/tier9/appkit-tour.toml` does: each case walks screens and dialogs with real content and
`shot`s them, and `scripts/appkit-tour.sh [binary] [out-dir] [baseline-dir]` runs it in light
and dark (`RUSTY_BACKUP_APPEARANCE`) and writes `index.html`, each shot's two looks side by side.

- Only the app's own windows are captured (`screencapture -l` by window id), never the screen,
  so the process running it needs the Screen Recording permission besides Accessibility.
- Given an earlier, approved out-dir as `baseline-dir`, a shot whose pixels moved by more than
  0.05% (`scripts/shotdiff.swift`) is marked changed with its share. That asks for a look; it
  never fails the run, since macOS versions draw a little differently. The log is cleared before
  each shot, as its timestamps change every run; the playing CD player's position still moves.
- Tier 9 is not in CI's `--tiers 8` run and is not a test: a tour case fails only when it cannot
  reach the state it shoots.
