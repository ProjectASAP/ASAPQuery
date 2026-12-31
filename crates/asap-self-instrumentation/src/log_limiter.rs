use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How often one repeated message is logged.
const LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Lets one log message through a minute, for a message a client can cause
/// with every request.
#[derive(Debug, Default)]
pub struct LogLimiter {
    last_logged: Option<Instant>,
    suppressed: u64,
}

impl LogLimiter {
    /// Whether to log the message now: `Some` with how many were left out
    /// since the last one logged; `None`: leave this one out.
    pub fn suppressed_if_due(&mut self) -> Option<u64> {
        let now = Instant::now();
        if self
            .last_logged
            .is_some_and(|last| now.duration_since(last) < LOG_INTERVAL)
        {
            self.suppressed += 1;
            return None;
        }
        self.last_logged = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// Logs that another server fails, at most once a minute, and once that it
/// works again.
#[derive(Debug, Default)]
pub struct OutageLog {
    state: Mutex<Outage>,
}

#[derive(Debug, Default)]
struct Outage {
    limiter: LogLimiter,
    /// A failure was logged, and nothing has worked since.
    logged: bool,
}

impl OutageLog {
    /// A request failed: runs `warn` if it is time to log that.
    pub fn failed(&self, warn: impl FnOnce()) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.limiter.suppressed_if_due().is_some() {
            state.logged = true;
            warn();
        }
    }

    /// A request worked: runs `inform` if a failure was logged before.
    pub fn worked(&self, inform: impl FnOnce()) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if std::mem::take(&mut state.logged) {
            inform();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_message_is_let_through_once_an_interval() {
        let mut limiter = LogLimiter::default();
        assert_eq!(limiter.suppressed_if_due(), Some(0));
        assert_eq!(
            (limiter.suppressed_if_due(), limiter.suppressed_if_due()),
            (None, None)
        );
        limiter.last_logged = Instant::now().checked_sub(LOG_INTERVAL);
        assert_eq!(limiter.suppressed_if_due(), Some(2));
    }
}
