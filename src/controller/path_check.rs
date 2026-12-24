//! A filesystem check remembered for the paths it was asked about.
//!
//! `validate` runs on every refresh, on the UI thread; a path on a share that went away blocks
//! each `exists` or `canonicalize` for seconds (W32-041). [`PathCheck`] answers again when the
//! paths change or the answer is [`PathCheck::FRESH`] old, so a share that comes back is seen,
//! and Start calls [`PathCheck::forget`] so the job checks what is there now.

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Default)]
pub struct PathCheck {
    last: Mutex<Option<(Vec<PathBuf>, bool, Instant)>>,
}

impl PathCheck {
    /// How long an answer stands for the same paths.
    pub const FRESH: Duration = Duration::from_secs(3);

    /// `check()`'s answer for `paths`, run again when they differ or the last answer went stale.
    pub fn answer(&self, paths: Vec<PathBuf>, check: impl FnOnce() -> bool) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((seen, answer, at)) = last.as_ref() {
            if *seen == paths && at.elapsed() < Self::FRESH {
                return *answer;
            }
        }
        let answer = check();
        *last = Some((paths, answer, Instant::now()));
        answer
    }

    /// Check afresh next time: a Start is about to act on the answer.
    pub fn forget(&self) {
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_again_only_for_new_paths_or_after_forget() {
        let c = PathCheck::default();
        let mut runs = 0;
        let mut ask = |p: &str| {
            c.answer(vec![PathBuf::from(p)], || {
                runs += 1;
                true
            })
        };
        ask("a");
        ask("a");
        ask("b");
        assert_eq!(runs, 2);
        c.forget();
        c.answer(vec![PathBuf::from("b")], || {
            runs += 1;
            false
        });
        assert_eq!(runs, 3);
    }
}
