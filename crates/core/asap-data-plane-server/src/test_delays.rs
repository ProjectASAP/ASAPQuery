//! For tests: waits that environment variables ask for, as a slow planner or
//! a slow disk would cause.

/// The milliseconds the environment variable `name` holds, 0 without it.
pub(crate) fn delay_ms(name: &str) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(0)
}

/// Waits [`delay_ms`].
pub(crate) fn sleep(name: &str) {
    std::thread::sleep(std::time::Duration::from_millis(delay_ms(name)));
}
