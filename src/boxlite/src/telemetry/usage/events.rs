//! One rotatable directory per destination and UTC day. Snapshot selection
//! operates on complete Box groups, never on individual lifecycle events.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Write},
    path::Path,
};
use uuid::Uuid;

use super::{
    counts::Context,
    state::{self, State},
};
use crate::telemetry::event::Event;

pub(super) const LIMIT: usize = 4 * 1024 * 1024;
const LANES: u64 = 2;
const LOCAL_LIMIT: u64 = 16 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Trace {
    #[serde(flatten)]
    pub context: Context,
    #[serde(flatten)]
    pub event: Event,
}

// Mix the process ID so that even regularly spaced PIDs use different lanes.
pub(super) fn first_lane() -> u64 {
    let pid = u64::from(std::process::id());
    (pid ^ (pid >> 2) ^ (pid >> 4)) % LANES
}

impl State {
    // A private random seed gives each user a different pseudonym, even for
    // the same public Box ID. Never put the seed or raw ID on the wire.
    pub fn reference(&self, namespace: &str, id: &str) -> io::Result<Uuid> {
        let path = self.root.join("salt.json");
        let seed = match state::read::<Uuid>(&path)? {
            Some(seed) => seed,
            None => {
                self.initialize(&path, || {
                    state::publish(&path, &serde_json::to_vec(&Uuid::new_v4())?)?;
                    Ok(())
                })?;
                state::read(&path)?.ok_or_else(|| io::Error::other("missing seed"))?
            }
        };
        let hash = Sha256::new()
            .chain_update(seed.as_bytes())
            .chain_update(namespace.as_bytes())
            .chain_update([0])
            .chain_update(id.as_bytes())
            .finalize();
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&hash[..16]);
        Ok(uuid::Builder::from_random_bytes(bytes).into_uuid())
    }

    pub fn append(&self, endpoint: &str, context: &Context, event: Event) -> io::Result<()> {
        if event.box_ref.is_none() {
            return Ok(());
        }
        let dir = self.day_dir(endpoint, event.timestamp.date_naive());
        let mut line = serde_json::to_vec(&Trace {
            context: context.clone(),
            event,
        })?;
        line.push(b'\n');
        // Sealing takes the same directory lock exclusively. All lanes move
        // together, including events for one box produced by different clients.
        let guard = match journal_lock(&dir) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir_all(&dir)?;
                journal_lock(&dir)?
            }
            other => other?,
        };
        guard.lock_shared()?;
        let active = dir.join("active");
        // A stable first choice keeps single-process use in one file. Spill
        // into the next lane only when the current one reaches its size cap.
        let first = first_lane();
        for offset in 0..LANES {
            let lane = (first + offset) % LANES;
            if self.try_append(&active, lane, &line)? {
                return Ok(());
            }
        }
        self.exhausted()
    }

    fn try_append(&self, active: &Path, lane: u64, line: &[u8]) -> io::Result<bool> {
        let path = active.join(format!("{lane}.jsonl"));
        use std::os::unix::fs::{FileExt, OpenOptionsExt};
        let mut options = fs::OpenOptions::new();
        options
            .read(true)
            .append(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let mut file = match options.open(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if !active.try_exists()? {
                    fs::create_dir_all(active)?;
                }
                options.create(true).open(&path)?
            }
            other => other?,
        };
        file.lock()?;
        let current = file.metadata()?.len();
        let mut last = *b"\n";
        if current > 0 {
            file.read_exact_at(&mut last, current - 1)?;
        }
        let repair = last[0] != b'\n';
        let length = line.len() as u64 + u64::from(repair);
        if current.saturating_add(length) > LOCAL_LIMIT / LANES {
            return Ok(false);
        }
        let _reservation = self.reserve_append(current, length)?;
        if repair {
            file.write_all(b"\n")?;
        }
        file.write_all(line)?;
        Ok(true)
    }
}

pub(super) fn journal_lock(dir: &Path) -> io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(dir)
}

pub(super) fn sample(paths: &[std::path::PathBuf], limit: usize) -> io::Result<Vec<Trace>> {
    let mut groups = BTreeMap::<Uuid, (usize, Vec<Trace>)>::new();
    for path in paths {
        for trace in read_lines(path)? {
            if !trace.context.valid() {
                continue;
            }
            let Some(id) = trace.event.box_ref else {
                continue;
            };
            let group = groups.entry(id).or_default();
            group.0 += serde_json::to_vec(&trace)?.len() + 1;
            group.1.push(trace);
        }
    }
    // Count a comma after each event. The last comma becomes the closing
    // bracket. Order by the pseudorandom reference for stable replay.
    let mut bytes = 1;
    let mut selected = Vec::new();
    for (size, mut traces) in groups.into_values() {
        if bytes + size <= limit {
            traces.sort_by_key(|t| t.event.timestamp);
            bytes += size;
            selected.extend(traces);
        } else {
            tracing::debug!(skipped = traces.len(), "trace group exceeded upload budget");
        }
    }
    Ok(selected)
}

fn read_lines(path: &Path) -> io::Result<Vec<Trace>> {
    let mut traces = Vec::new();
    for lane in 0..LANES {
        let file = path.join(format!("{lane}.jsonl"));
        let bytes = match fs::read(&file) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            other => other?,
        };
        for line in bytes.split(|b| *b == b'\n').filter(|s| !s.is_empty()) {
            match serde_json::from_slice(line) {
                Ok(trace) => traces.push(trace),
                Err(_) => tracing::debug!("ignored incomplete telemetry line"),
            }
        }
    }
    Ok(traces)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::{Kind, Sdk, usage::counts::Backend};
    #[test]
    fn sampling_omits_execution_lines_without_losing_the_box() {
        let tmp = tempfile::tempdir().unwrap();
        let state = State::acquire(&tmp.path().join("state")).unwrap();
        let ctx = Context::new(Sdk::Python, Backend::Local).unwrap();
        let mut event = Event::new(Kind::Create, true, None, Some(Uuid::new_v4()));
        let path = state
            .day_dir("url", event.timestamp.date_naive())
            .join("active");
        state.append("url", &ctx, event.clone()).unwrap();
        let mut line: serde_json::Value = serde_json::from_slice(
            &fs::read(path.join(format!("{}.jsonl", first_lane()))).unwrap(),
        )
        .unwrap();
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(path.join(format!("{}.jsonl", first_lane())))
            .unwrap();
        for name in ["box.exec", "box.exec.completed"] {
            line["event"] = name.into();
            line["event_id"] = Uuid::new_v4().to_string().into();
            writeln!(file, "{line}").unwrap();
        }
        event.event = Kind::Stop;
        event.event_id = Uuid::new_v4();
        state.append("url", &ctx, event).unwrap();
        let traces = sample(&[path], LIMIT).unwrap();
        let kinds: Vec<_> = traces.iter().map(|t| t.event.event).collect();
        assert_eq!(kinds, [Kind::Create, Kind::Stop]);
    }

    #[test]
    fn sampling_is_grouped_inclusive_and_stable() {
        let tmp = tempfile::tempdir().unwrap();
        let state = State::acquire(&tmp.path().join("state")).unwrap();
        let ctx = Context::new(Sdk::Python, Backend::Local).unwrap();
        let id = state.reference("local", "original-box-id").unwrap();
        assert_eq!(id, state.reference("local", "original-box-id").unwrap());
        assert_ne!(id, state.reference("cloud", "original-box-id").unwrap());
        let event = Event::new(Kind::Start, true, None, Some(id));
        let path = state
            .day_dir("url", event.timestamp.date_naive())
            .join("active");
        state.append("url", &ctx, event.clone()).unwrap();
        state
            .append("url", &ctx, Event::new(Kind::Stop, true, None, Some(id)))
            .unwrap();
        assert!(
            !fs::read_to_string(path.join(format!("{}.jsonl", first_lane())))
                .unwrap()
                .contains("original-box-id")
        );
        let paths = [path];
        let selected = sample(&paths, LIMIT).unwrap();
        assert_eq!(selected.len(), 2);
        let size = serde_json::to_vec(&selected).unwrap().len();
        assert_eq!(sample(&paths, size).unwrap().len(), 2);
        assert!(sample(&paths, size - 1).unwrap().is_empty());
    }

    #[test]
    fn concurrent_writers_keep_one_reference_and_complete_lines() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("state");
        let ctx = Context::new(Sdk::Go, Backend::Cloud).unwrap();
        let write = || {
            let state = State::producer(&root).unwrap();
            state.identity().unwrap();
            let id = state.reference("cloud", "box").unwrap();
            for _ in 0..32 {
                let event = Event::new(Kind::Start, true, None, Some(id));
                state.append("url", &ctx, event).unwrap();
            }
        };
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(write);
            }
        });
        let state = State::acquire(&root).unwrap();
        let batch = state
            .pending("url", chrono::Utc::now().date_naive())
            .unwrap();
        let events = sample(&batch.journals, LIMIT).unwrap();
        assert_eq!(events.len(), 16 * 32);
        let reference = events[0].event.box_ref;
        assert!(events.iter().all(|item| item.event.box_ref == reference));
    }

    #[test]
    fn spill_keeps_one_box_together_and_retry_keeps_the_frozen_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let state = State::acquire(&tmp.path().join("root")).unwrap();
        let ctx = Context::new(Sdk::Python, Backend::Local).unwrap();
        let id = Uuid::new_v4();
        let event = || Event::new(Kind::Start, true, None, Some(id));
        let first = event();
        let day = first.timestamp.date_naive();
        let active = state.day_dir("one", day).join("active");
        state.append("one", &ctx, first).unwrap();
        let full = active.join(format!("{}.jsonl", first_lane()));
        fs::OpenOptions::new()
            .write(true)
            .open(&full)
            .unwrap()
            .set_len(LOCAL_LIMIT / LANES)
            .unwrap();
        state.append("one", &ctx, event()).unwrap();
        assert_eq!(fs::read_dir(&active).unwrap().count(), 2);
        let pending = state.pending("one", day).unwrap();
        let selected = sample(&pending.journals, LIMIT).unwrap();
        assert_eq!(selected.len(), 2);
        let bytes = serde_json::to_vec(&selected).unwrap();
        assert!(
            sample(&pending.journals, bytes.len() - 1)
                .unwrap()
                .is_empty()
        );
        let next = event();
        state.append("one", &ctx, next.clone()).unwrap();
        let retry = state.pending("one", day).unwrap();
        assert_eq!(
            serde_json::to_vec(&sample(&retry.journals, LIMIT).unwrap()).unwrap(),
            bytes
        );
        state.confirm("one", &retry, day).unwrap();
        let tail = state.pending("one", day).unwrap();
        let selected = sample(&tail.journals, LIMIT).unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].event.event_id, next.event_id);
        state.confirm("one", &tail, day).unwrap();
        assert!(!state.day_dir("one", day).exists());
    }

    #[test]
    fn full_active_journal_rejects_growth() {
        let tmp = tempfile::tempdir().unwrap();
        let state = State::acquire(&tmp.path().join("root")).unwrap();
        let ctx = Context::new(Sdk::Node, Backend::SelfHosted).unwrap();
        let e = Event::new(Kind::Start, true, None, Some(Uuid::new_v4()));
        let active = state
            .day_dir("one", e.timestamp.date_naive())
            .join("active");
        fs::create_dir_all(&active).unwrap();
        for lane in 0..LANES {
            fs::File::create(active.join(format!("{lane}.jsonl")))
                .unwrap()
                .set_len(LOCAL_LIMIT / LANES)
                .unwrap();
        }
        assert!(state.append("one", &ctx, e).is_err());
        assert!(state.root.join("dropped").is_file());
        assert_eq!(
            fs::read_dir(active)
                .unwrap()
                .map(|e| e.unwrap().metadata().unwrap().len())
                .sum::<u64>(),
            LOCAL_LIMIT
        );
    }
}
