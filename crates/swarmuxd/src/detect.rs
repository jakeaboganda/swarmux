//! Classifies what an agent is doing from what is on its screen.
//!
//! This runs on the node, next to the PTY, so the orchestrator hears about a
//! waiting agent even for sessions it is not attached to.

use std::time::Duration;

use regex::{RegexSet, RegexSetBuilder};
use swarmux_proto::{AgentState, DetectionRules};

/// Waiting and error patterns only look at this many lines above the last
/// non-blank one, so an old prompt further up the screen is not mistaken for
/// a current one.
const TAIL_LINES: usize = 12;
/// Bounds the memory a profile's patterns can make the daemon use.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

pub struct Detector {
    waiting: RegexSet,
    running: RegexSet,
    error: RegexSet,
    idle: Option<Duration>,
}

fn compile(kind: &str, patterns: &[String]) -> Result<RegexSet, String> {
    RegexSetBuilder::new(patterns)
        // `^` and `$` match at line boundaries: rules are written per line.
        .multi_line(true)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|e| format!("invalid {kind} pattern: {e}"))
}

impl Detector {
    pub fn new(rules: &DetectionRules) -> Result<Detector, String> {
        Ok(Detector {
            waiting: compile("waiting", &rules.waiting_patterns)?,
            running: compile("running", &rules.running_patterns)?,
            error: compile("error", &rules.error_patterns)?,
            idle: rules.idle_waiting_ms.map(|ms| Duration::from_millis(ms.into())),
        })
    }

    /// The state of a live agent whose visible screen is `screen` and which
    /// last produced output `idle_for` ago.
    ///
    /// In order: a running pattern anywhere means it is working; a waiting
    /// pattern near the bottom means it wants a human; an error pattern near
    /// the bottom means it failed; silence past the idle limit means it is
    /// waiting; otherwise it is running.
    pub fn classify(&self, screen: &str, idle_for: Duration) -> AgentState {
        if self.running.is_match(screen) {
            return AgentState::Running;
        }
        let tail = tail(screen);
        if self.waiting.is_match(tail) {
            AgentState::Waiting
        } else if self.error.is_match(tail) {
            AgentState::Error
        } else if self.idle.is_some_and(|limit| idle_for >= limit) {
            AgentState::Waiting
        } else {
            AgentState::Running
        }
    }
}

/// The last [`TAIL_LINES`] lines of `screen`, ignoring trailing blank lines.
fn tail(screen: &str) -> &str {
    let trimmed = screen.trim_end();
    let start = trimmed
        .rmatch_indices('\n')
        .nth(TAIL_LINES - 1)
        .map_or(0, |(i, _)| i + 1);
    &trimmed[start..]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(waiting: &[&str], running: &[&str], error: &[&str], idle_ms: Option<u32>) -> Detector {
        let owned = |p: &[&str]| p.iter().map(|s| s.to_string()).collect();
        Detector::new(&DetectionRules {
            waiting_patterns: owned(waiting),
            running_patterns: owned(running),
            error_patterns: owned(error),
            idle_waiting_ms: idle_ms,
        })
        .unwrap()
    }

    const NOW: Duration = Duration::ZERO;

    #[test]
    fn no_rules_means_always_running() {
        let d = rules(&[], &[], &[], None);
        assert_eq!(
            d.classify("Proceed? (y/n)", Duration::from_secs(3600)),
            AgentState::Running
        );
    }

    #[test]
    fn a_prompt_at_the_bottom_is_waiting_until_it_is_answered() {
        let d = rules(&[r"\(y/n\)\s*$"], &[], &[], None);
        assert_eq!(
            d.classify("editing files\nApply changes? (y/n)\n\n\n", NOW),
            AgentState::Waiting
        );
        // Once answered, the same line no longer ends with the prompt.
        assert_eq!(
            d.classify("Apply changes? (y/n) y\napplying...", NOW),
            AgentState::Running
        );
    }

    #[test]
    fn an_old_prompt_scrolled_far_up_is_not_current() {
        let d = rules(&[r"\(y/n\)\s*$"], &[], &[], None);
        let mut screen = String::from("Apply changes? (y/n)\n");
        for i in 0..TAIL_LINES {
            screen.push_str(&format!("output line {i}\n"));
        }
        assert_eq!(d.classify(&screen, NOW), AgentState::Running);
    }

    #[test]
    fn a_running_indicator_overrides_a_visible_prompt_and_silence() {
        let d = rules(&[r"Do you want to proceed"], &["esc to interrupt"], &[], Some(100));
        let screen = "Do you want to proceed\n\n✻ Thinking… (esc to interrupt)";
        assert_eq!(d.classify(screen, Duration::from_secs(60)), AgentState::Running);
    }

    #[test]
    fn errors_are_reported_but_a_prompt_takes_priority() {
        let d = rules(&[r"Retry\? \[y/N\]"], &[], &["(?i)rate limit exceeded"], None);
        assert_eq!(d.classify("API error: Rate limit exceeded", NOW), AgentState::Error);
        assert_eq!(
            d.classify("API error: Rate limit exceeded\nRetry? [y/N]", NOW),
            AgentState::Waiting
        );
    }

    #[test]
    fn silence_past_the_idle_limit_is_waiting() {
        let d = rules(&[], &[], &[], Some(2000));
        assert_eq!(d.classify("> ", Duration::from_millis(1999)), AgentState::Running);
        assert_eq!(d.classify("> ", Duration::from_millis(2000)), AgentState::Waiting);
    }

    #[test]
    fn invalid_patterns_are_reported_not_ignored() {
        let bad = DetectionRules {
            waiting_patterns: vec!["(unclosed".into()],
            ..DetectionRules::default()
        };
        let err = Detector::new(&bad).err().unwrap();
        assert!(err.contains("invalid waiting pattern"), "{err}");
    }
}
