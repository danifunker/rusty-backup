//! `rb-cli resize-image IMG --size SIZE [--part N=SIZE|fill|min|keep]... [--lv NAME=SIZE]...` — the GUI's Resize
//! Image wizard without the questions: a new disk size, each partition's new size with its
//! filesystem, and the volume checks before and after. It drives the same
//! `controller::resize_image` the GUIs do, on what a headless Inspect reads from the image.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use clap::Args;

use crate::cli::logging::log_stderr;
use crate::cli::parse::parse_size;
use crate::controller::inspect::{
    InspectAction, InspectController, InspectServices, InspectSource, JobRegistry,
};
use crate::controller::resize_image::{
    purpose, PartMode, ResizeImageAction as A, ResizeImageController, StepState,
};
use crate::controller::Controller;
use crate::model::job::NoNotify;
use crate::model::partition_resize::stamp_mib;
use disk_core::display::format_size;

#[derive(Debug, Args)]
pub struct ResizeImageArgs {
    /// The disk image to resize (raw `.img` / `.hda` / `.vhd`), or `rb://host[:port]/path` for
    /// one an `rb-cli serve` daemon resizes in place (needs `--in-place`).
    pub image: PathBuf,
    /// The disk's new size (e.g. `512M`, `2G`).
    #[arg(long)]
    pub size: String,
    /// A partition's new size by its `inspect` idx: `2=300M`, `2=fill`, `2=min` or `2=keep`, per
    /// partition. A bare volume, or an AIX / HP-UX volume group, is the one row `1=fill`.
    #[arg(long = "part", value_name = "N=SIZE")]
    pub parts: Vec<String>,
    /// An AIX or HP-UX logical volume's new size, by name or mount point: `hd2=1200M`,
    /// `/usr=fill`, `lvol4=min` or `lvol4=keep`. Its filesystem (JFS, VxFS, HFS) grows or
    /// shrinks with it; paging and swap only change size.
    #[arg(long = "lv", value_name = "NAME=SIZE")]
    pub lvs: Vec<String>,
    /// Write the resized image here (default: `NAME-resized.EXT` beside the image).
    #[arg(long, conflicts_with = "in_place")]
    pub out: Option<PathBuf>,
    /// Change the image itself instead of writing a copy.
    #[arg(long)]
    pub in_place: bool,
    /// Skip the volume checks before and after.
    #[arg(long)]
    pub no_check: bool,
    /// Resize even when the check before finds problems.
    #[arg(long)]
    pub force: bool,
}

/// `NAME=SIZE` as a logical volume's name and the mode and field it sets.
fn lv_arg(text: &str) -> Result<(String, PartMode, Option<String>)> {
    let (name, what) = text.split_once('=').ok_or_else(|| {
        anyhow!("--lv {text}: expected NAME=SIZE, NAME=fill, NAME=min or NAME=keep")
    })?;
    let (_, mode, field) =
        part_arg(&format!("1={what}")).map_err(|e| anyhow!("--lv {text}: {e}"))?;
    Ok((name.trim().to_string(), mode, field))
}

/// `N=SIZE` as a row position and the mode and field it sets.
fn part_arg(text: &str) -> Result<(usize, PartMode, Option<String>)> {
    let (n, what) = text
        .split_once('=')
        .ok_or_else(|| anyhow!("--part {text}: expected N=SIZE, N=fill, N=min or N=keep"))?;
    let n: usize = n
        .trim()
        .parse()
        .with_context(|| format!("--part {text}: N"))?;
    if n == 0 {
        bail!("--part {text}: partitions are numbered from 1");
    }
    Ok(match what.trim().to_ascii_lowercase().as_str() {
        "fill" => (n, PartMode::Fill, None),
        "min" | "minimum" => (n, PartMode::Minimum, None),
        "keep" => (n, PartMode::Keep, None),
        // As typed: a size's suffix is a capital.
        _ => {
            let bytes = parse_size(what.trim()).with_context(|| format!("--part {text}"))?;
            (n, PartMode::Custom, Some(stamp_mib(bytes)))
        }
    })
}

fn settle(c: &mut ResizeImageController) {
    c.wait_idle();
    for (_, line) in c.take_log() {
        log_stderr(format!("rb-cli resize-image: {line}"));
    }
}

/// The image Inspect opens: a local file, or a daemon's image (resized there, in place).
fn source_of(args: &ResizeImageArgs) -> Result<InspectSource> {
    let text = args.image.to_string_lossy();
    #[cfg(feature = "remote")]
    if let Some(r) = crate::remote::RemoteRef::parse(&text) {
        if !args.in_place {
            bail!("a remote image is resized in place by its daemon: pass --in-place");
        }
        let addr = format!("{}:{}", r.host, r.port);
        let conn = crate::remote::RemoteConnection::connect_shared(&addr)?;
        return Ok(InspectSource::Remote {
            conn: (conn, r.path),
        });
    }
    if text.starts_with("rb:/") {
        bail!("this build has no remote support");
    }
    Ok(InspectSource::Image {
        path: args.image.clone(),
        temp: None,
    })
}

pub fn run(args: ResizeImageArgs) -> Result<()> {
    let wanted: Vec<_> = args
        .parts
        .iter()
        .map(|p| part_arg(p))
        .collect::<Result<_>>()?;
    let lv_wanted: Vec<_> = args.lvs.iter().map(|p| lv_arg(p)).collect::<Result<_>>()?;
    let mut inspect = InspectController::new(InspectServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    });
    inspect.apply(InspectAction::Open(source_of(&args)?));
    while inspect.loading().is_some() {
        std::thread::sleep(std::time::Duration::from_millis(5));
        inspect.tick();
    }
    let source = inspect.resize_image_source().map_err(|e| anyhow!(e))?;
    let mut c = ResizeImageController::new(Arc::new(NoNotify));
    c.apply(A::Open(Box::new(source)));
    settle(&mut c);
    if !c.is_open() {
        bail!("cannot read {}", args.image.display());
    }

    c.apply(A::SetDiskSize(args.size.clone()));
    if let Err(e) = c.disk_size() {
        bail!("--size {}: {e}", args.size);
    }
    c.apply(A::SetCheck(!args.no_check));
    c.apply(A::Next);
    settle(&mut c);
    for row in c.checks() {
        let verdict = row.verdict.as_ref().map(|v| v.text()).unwrap_or_default();
        println!("before  {}: {verdict}", row.title);
    }
    if c.check_trouble() {
        if !args.force {
            bail!("the check before found problems; repair them, or pass --force");
        }
        c.apply(A::ContinueAnyway(true));
    }
    c.apply(A::Next);

    for (n, mode, text) in wanted {
        let pos = c.row_by_idx(n).map_err(|e| anyhow!("--part {n}: {e}"))?;
        let index = c.rows()[pos].index;
        match text {
            Some(text) => c.apply(A::SetSizeText { index, text }),
            None => c.apply(A::SetMode { index, mode }),
        };
        let row = &c.rows()[pos];
        if row.mode != mode {
            bail!("--part {n}: {} ({})", mode.label(), row.note());
        }
    }
    for row in c.rows().iter().filter(|r| r.lv.is_some()) {
        let title = row.title.trim_start_matches("Logical volume ");
        println!(
            "lv      {title}: {} ({})",
            format_size(row.size),
            row.note()
        );
    }
    for (name, mode, text) in lv_wanted {
        let pos = c
            .row_by_lv(&name)
            .map_err(|e| anyhow!("--lv {name}: {e}"))?;
        let index = c.rows()[pos].index;
        match text {
            Some(text) => c.apply(A::SetSizeText { index, text }),
            None => c.apply(A::SetMode { index, mode }),
        };
        let row = &c.rows()[pos];
        if row.mode != mode {
            bail!("--lv {name}: {} ({})", mode.label(), row.note());
        }
    }
    if let Some(e) = c.live_error() {
        bail!("{e}");
    }
    c.apply(A::Next);
    settle(&mut c);
    if let Some(e) = c.plan_error() {
        bail!("{e}");
    }

    c.apply(A::SetInPlace(args.in_place));
    if let Some(out) = args.out {
        c.apply(A::Picked {
            purpose: purpose::OUTPUT,
            path: Some(out),
        });
    }
    for line in c.review() {
        println!("plan    {line}");
    }
    let asked = !c.apply(A::Start).is_empty();
    if asked {
        c.apply(A::Confirmed {
            purpose: purpose::IN_PLACE,
            yes: true,
        });
    }
    if let Some(e) = c.plan_error() {
        bail!("{e}");
    }
    settle(&mut c);
    for (step, state) in c.steps() {
        let state = match state {
            StepState::Done(note) => format!("done ({note})"),
            StepState::Failed(e) => format!("FAILED: {e}"),
            StepState::Pending => "not run".to_string(),
            StepState::Running => "stopped".to_string(),
        };
        println!("step    {}: {state}", step.label());
    }
    for row in c.after_checks() {
        let verdict = row.verdict.as_ref().map(|v| v.text()).unwrap_or_default();
        println!("after   {}: {verdict}", row.title);
    }
    match c.outcome() {
        Some(Ok(())) => {
            if let Some(out) = c.output() {
                println!("wrote   {}", out.display());
            }
            Ok(())
        }
        Some(Err(e)) => bail!("{e}"),
        None => bail!("the resize did not run"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn part_takes_sizes_and_keywords() {
        assert_eq!(
            part_arg("2=300M").unwrap(),
            (2, PartMode::Custom, Some(stamp_mib(300 << 20)))
        );
        assert_eq!(part_arg("1=FILL").unwrap().1, PartMode::Fill);
        assert_eq!(part_arg("1=min").unwrap().1, PartMode::Minimum);
        assert!(part_arg("0=1G").is_err() && part_arg("1=soon").is_err());
    }
}
