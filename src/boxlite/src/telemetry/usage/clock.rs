//! All runtimes in this process share a single idle deadline check.
use super::{config, record::dispatch, state::State};
use std::{
    io,
    path::Path,
    sync::{Mutex, mpsc},
    time::Duration,
};

static CLOCK: Mutex<Option<(u32, mpsc::Sender<()>)>> = Mutex::new(None);

pub(in crate::telemetry) fn disconnect() {
    CLOCK.lock().unwrap_or_else(|e| e.into_inner()).take();
}

pub(super) fn start(root: &Path) -> io::Result<bool> {
    let mut clock = CLOCK.lock().unwrap_or_else(|e| e.into_inner());
    let pid = std::process::id();
    if !config::process_allowed() || clock.as_ref().is_some_and(|c| c.0 == pid) {
        return Ok(false);
    }
    let (tx, rx) = mpsc::channel();
    let root = root.to_owned();
    std::thread::Builder::new()
        .name("bl-usage-timer".into())
        .spawn(move || {
            let mut delay = Duration::from_secs(1);
            while let Err(mpsc::RecvTimeoutError::Timeout) = rx.recv_timeout(delay) {
                delay = tick(&root).unwrap_or(Duration::from_secs(10));
            }
        })?;
    *clock = Some((pid, tx));
    Ok(true)
}

fn tick(root: &Path) -> io::Result<Duration> {
    if let Some(settings) = config::allowed(root)? {
        let state = State::producer(root)?;
        let schedule = state.schedule(chrono::Utc::now(), settings.interval_hours)?;
        return dispatch(root, &settings, &schedule, None);
    }
    Ok(Duration::from_secs(60))
}
