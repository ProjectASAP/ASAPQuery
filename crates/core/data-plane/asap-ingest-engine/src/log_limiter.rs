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
    /// since the last one logged.
    pub fn ready(&mut self) -> Option<u64> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_message_is_let_through_once_an_interval() {
        let mut limiter = LogLimiter::default();
        assert_eq!(limiter.ready(), Some(0));
        assert_eq!((limiter.ready(), limiter.ready()), (None, None));
        limiter.last_logged = Instant::now().checked_sub(LOG_INTERVAL);
        assert_eq!(limiter.ready(), Some(2));
    }
}
