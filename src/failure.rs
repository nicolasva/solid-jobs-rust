use crate::envelope::{now_ms, Envelope};
use crate::error::TaskError;
use crate::task::RetryDecision;
use crate::Config;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::Duration;

/// What to do with a failed claim.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Outcome {
    Retry(Duration),
    /// No more retries. `run_final_callback` is false when the task asked to `Drop`.
    Dead { run_final_callback: bool },
}

/// Capped exponential backoff with equal jitter.
pub fn backoff(config: &Config, failure_count: u32) -> Duration {
    let exponent = failure_count.saturating_sub(1).min(62) as i32;
    let ceiling = (config.retry_base_delay * 2f64.powi(exponent)).min(config.retry_max_delay);
    let seconds = ceiling / 2.0 + fastrand::f64() * ceiling / 2.0;
    Duration::try_from_secs_f64(seconds.max(0.0)).unwrap_or(Duration::MAX)
}

/// The failure count is the delivery attempt of the failed execution.
pub fn retry_allowed(envelope: &Envelope, attempt: u32) -> bool {
    match envelope.retry_within {
        Some(window) => (now_ms().saturating_sub(envelope.created_ms)) as f64 / 1000.0 < window,
        None => attempt <= envelope.max_failures.unwrap_or(0),
    }
}

pub fn decide(config: &Config, envelope: &Envelope, attempt: u32, decision: Option<RetryDecision>) -> Outcome {
    let giving_up = matches!(decision, Some(RetryDecision::Drop | RetryDecision::Archive));
    if retry_allowed(envelope, attempt) && !giving_up {
        let chosen = match decision {
            Some(RetryDecision::Delay(seconds)) if seconds < 0.0 => Some(Duration::ZERO),
            Some(RetryDecision::Delay(seconds)) => Duration::try_from_secs_f64(seconds).ok(), // not a number, or too long
            _ => None,
        };
        Outcome::Retry(chosen.unwrap_or_else(|| backoff(config, attempt)))
    } else {
        Outcome::Dead { run_final_callback: decision != Some(RetryDecision::Drop) }
    }
}

/// The message of an error belongs to the application.
pub(crate) fn message_of(error: &TaskError) -> String {
    catch_unwind(AssertUnwindSafe(|| error.to_string())).unwrap_or_else(|_| "(its message cannot be read)".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(max_failures: Option<u32>, retry_within: Option<f64>, created_ms: u64) -> Envelope {
        Envelope {
            id: "id".into(),
            task: "T".into(),
            arguments: vec![],
            channel: "default".into(),
            max_failures,
            retry_within,
            created_ms,
            queued_ms: created_ms,
        }
    }

    #[test]
    fn retries_until_max_failures() {
        let config = Config::default();
        let e = envelope(Some(2), None, now_ms());
        assert!(matches!(decide(&config, &e, 1, None), Outcome::Retry(_)));
        assert!(matches!(decide(&config, &e, 2, None), Outcome::Retry(_)));
        assert_eq!(decide(&config, &e, 3, None), Outcome::Dead { run_final_callback: true });
    }

    #[test]
    fn decisions_override_the_policy() {
        let config = Config::default();
        let e = envelope(Some(5), None, now_ms());
        assert_eq!(decide(&config, &e, 1, Some(RetryDecision::Delay(7.0))), Outcome::Retry(Duration::from_secs(7)));
        assert_eq!(decide(&config, &e, 1, Some(RetryDecision::Drop)), Outcome::Dead { run_final_callback: false });
        assert_eq!(decide(&config, &e, 1, Some(RetryDecision::Archive)), Outcome::Dead { run_final_callback: true });
    }

    #[test]
    fn a_delay_that_is_no_time_gives_way_to_the_backoff() {
        let config = Config::default().retry_delays(10.0, 100.0);
        let e = envelope(Some(5), None, now_ms());
        let delay = |seconds| match decide(&config, &e, 1, Some(RetryDecision::Delay(seconds))) {
            Outcome::Retry(delay) => delay.as_secs_f64(),
            outcome => panic!("{outcome:?}"),
        };
        for seconds in [f64::NAN, f64::INFINITY, 1e300] {
            assert!((5.0..=10.0).contains(&delay(seconds)), "{seconds}: {}", delay(seconds));
        }
        assert_eq!([-1.0, f64::NEG_INFINITY, 0.0, 1e18].map(delay), [0.0, 0.0, 0.0, 1e18]);
        assert_eq!(backoff(&config.retry_delays(f64::INFINITY, f64::INFINITY), 1), Duration::MAX);
    }

    #[test]
    fn retry_window_replaces_the_failure_count() {
        let config = Config::default();
        let open = envelope(None, Some(60.0), now_ms());
        assert!(matches!(decide(&config, &open, 1_000, None), Outcome::Retry(_)));
        let expired = envelope(None, Some(60.0), now_ms() - 120_000);
        assert_eq!(decide(&config, &expired, 1, None), Outcome::Dead { run_final_callback: true });
    }

    #[test]
    fn backoff_is_capped_and_jittered() {
        let config = Config::default().retry_delays(10.0, 100.0);
        for attempt in 1..=70 {
            let delay = backoff(&config, attempt).as_secs_f64();
            let ceiling = (10.0 * 2f64.powi(attempt as i32 - 1)).min(100.0);
            assert!(delay >= ceiling / 2.0 && delay <= ceiling, "attempt {attempt}: {delay}");
        }
    }
}
