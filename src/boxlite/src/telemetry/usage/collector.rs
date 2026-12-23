//! A burst of short clients shares a detached local writer. Only the original
//! sender does HTTP. Accepted streams remain readable after the client exits.
use super::{
    Origin,
    counts::{self, Context},
    launcher,
    record::dispatch,
    schedule::Target,
    state::{self, State},
};
use crate::telemetry::{config, event::Event};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{self, Write},
    os::{
        fd::{AsFd, OwnedFd},
        unix::{
            fs::FileTypeExt,
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

#[derive(Serialize, Deserialize)]
pub(super) enum Record {
    Count(DateTime<Utc>, Vec<String>),
    Trace(Event),
}

const MAX_LINE: usize = 16 * 1024;

// Keep the producer target out of the counter key and event journal.
#[derive(Serialize, Deserialize)]
struct Client<C, T> {
    #[serde(flatten)]
    context: C,
    target: T,
}

thread_local! {
    static CHANNEL: std::cell::RefCell<Option<Arc<Channel>>> = const { std::cell::RefCell::new(None) };
}

// Register a connection only on open. A process opt-out must also release
// sockets cached on other threads, without locking on every record.
static CHANNELS: Mutex<Vec<Weak<Channel>>> = Mutex::new(Vec::new());

pub(in crate::telemetry) fn disconnect() {
    let mut channels = CHANNELS.lock().unwrap_or_else(|err| err.into_inner());
    for channel in channels.drain(..).filter_map(|weak| weak.upgrade()) {
        if channel.pid == std::process::id() {
            channel.closed.store(true, Ordering::Release);
            let _ = channel.stream.shutdown(std::net::Shutdown::Write);
        }
    }
}

struct Channel {
    closed: AtomicBool,
    pid: u32,
    path: PathBuf,
    stream: UnixStream,
}

fn address(root: &Path, settings: &config::Settings) -> PathBuf {
    let mut key = Vec::new();
    key.extend_from_slice(&[0, settings.interval_hours]);
    key.extend_from_slice(settings.endpoint.as_str().as_bytes());
    root.join(format!("w1-{}", &counts::digest(&key)[..24]))
}

fn connect(path: &Path) -> io::Result<UnixStream> {
    let socket = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
    socket.set_nonblocking(true)?;
    socket.connect(&socket2::SockAddr::unix(path)?)?;
    Ok(UnixStream::from(OwnedFd::from(socket)))
}

fn open(root: &Path, path: &Path) -> io::Result<UnixStream> {
    let guard = State::prepare(root)?;
    if let Ok(stream) = connect(path) {
        return Ok(stream);
    }
    // A burst needs one bind. The other processes share the read lock,
    // which is released before launching the helper or starting any I/O.
    if guard.try_lock().is_err() {
        guard.lock_shared()?;
        return connect(path);
    }
    match connect(path) {
        Ok(stream) => return Ok(stream),
        Err(e)
            if e.kind() == io::ErrorKind::ConnectionRefused
                && path.symlink_metadata()?.file_type().is_socket() =>
        {
            fs::remove_file(path)?
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    let listener = UnixListener::bind(path)?;
    drop(guard);
    let stream = connect(path)?;
    if let Err(e) = launcher::start(Some(listener)) {
        let _ = fs::remove_file(path);
        return Err(e);
    }
    Ok(stream)
}

impl Origin {
    pub(super) fn enqueue(&self, settings: &config::Settings, record: &Record) -> io::Result<()> {
        let path = address(&self.root, settings);
        let client = Client {
            context: &self.context,
            target: &self.target,
        };
        let mut line = serde_json::to_vec(&(client, record))?;
        line.push(b'\n');
        if line.len() > MAX_LINE {
            return Err(io::Error::other("oversized telemetry record"));
        }
        CHANNEL
            .try_with(|cache| {
                let mut channel = cache
                    .try_borrow_mut()
                    .map_err(|_| io::ErrorKind::WouldBlock)?;
                let pid = std::process::id();
                if channel.as_ref().is_none_or(|c| {
                    c.path != path || c.pid != pid || c.closed.load(Ordering::Acquire)
                }) {
                    let stream = open(&self.root, &path)?;
                    let new = Arc::new(Channel {
                        pid,
                        path,
                        stream,
                        closed: AtomicBool::new(false),
                    });
                    let mut channels = CHANNELS.lock().unwrap_or_else(|err| err.into_inner());
                    if !config::process_allowed() {
                        return Ok(());
                    }
                    channels.retain(|weak| weak.strong_count() > 0);
                    channels.push(Arc::downgrade(&new));
                    *channel = Some(new);
                }
                let mut stream = &channel.as_ref().unwrap().stream;
                // A partial frame has no newline. Close the stream so the reader
                // discards its incomplete tail before the local fallback writes it.
                if stream.write(&line).is_ok_and(|n| n == line.len()) {
                    return Ok(());
                }
                *channel = None;
                Err(io::ErrorKind::WouldBlock.into())
            })
            .map_err(|_| io::ErrorKind::BrokenPipe)?
    }
}

async fn read_client(stream: tokio::net::UnixStream, path: PathBuf) -> io::Result<()> {
    let root = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    let mut origin = None;
    let mut series = None;
    loop {
        line.clear();
        (&mut reader)
            .take(MAX_LINE as u64)
            .read_until(b'\n', &mut line)
            .await?;
        if !line.ends_with(b"\n") {
            return Ok(());
        }
        let (client, record): (Client<Context, Target>, Record) = serde_json::from_slice(&line)?;
        let context = client.context;
        let target = client.target;
        let Ok(Some(settings)) = config::allowed(root) else {
            continue;
        };
        if address(root, &settings) != path {
            continue;
        }
        if origin
            .as_ref()
            .is_some_and(|o: &Origin| o.context != context || o.target != target)
        {
            origin = None;
            series = None;
        }
        let client = origin.get_or_insert_with(|| Origin {
            root: root.into(),
            context,
            target,
            namespace: String::new(),
        });
        match client.persist(&settings, &record, &mut series) {
            Ok(Some(schedule)) => {
                if dispatch(root, &settings, &schedule, Some(&client.context)).is_err() {
                    tracing::debug!("could not launch telemetry uploader");
                }
            }
            Ok(None) => (),
            Err(_) => tracing::debug!("could not persist usage"),
        }
    }
}

fn tick(root: &Path, path: &Path) -> io::Result<Duration> {
    if let Some(settings) = config::allowed(root)?
        && address(root, &settings) == path
    {
        let state = State::producer(root)?;
        let schedule = state.schedule(Utc::now(), settings.interval_hours)?;
        return dispatch(root, &settings, &schedule, None);
    }
    Ok(Duration::from_secs(60))
}

pub async fn collect() -> io::Result<()> {
    let listener = UnixListener::from(io::stdin().as_fd().try_clone_to_owned()?);
    let path = listener
        .local_addr()?
        .as_pathname()
        .ok_or(io::ErrorKind::InvalidInput)?
        .to_owned();
    let root = state::directory()?;
    if path.parent() != Some(&root) || !path.symlink_metadata()?.file_type().is_socket() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    listener.set_nonblocking(true)?;
    let listener = tokio::net::UnixListener::from_std(listener)?;
    let mut clients = tokio::task::JoinSet::new();
    // Keep this deadline outside select so new connections cannot postpone it.
    let mut wake = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        tokio::select! {
            result = listener.accept() => {
                clients.spawn(read_client(result?.0, path.clone()));
            }
            _ = tokio::time::sleep_until(wake), if !clients.is_empty() => {
                let delay = tick(&root, &path).unwrap_or(Duration::from_secs(10));
                wake = tokio::time::Instant::now() + delay;
            }
            _ = clients.join_next(), if !clients.is_empty() => {}
            _ = tokio::time::sleep(Duration::from_millis(100)), if clients.is_empty() => {
                // Unlink first. Connections queued before the unlink still
                // belong to us. Later producers will create another listener.
                fs::remove_file(&path)?;
                let listener = listener.into_std()?;
                while let Ok((stream, _)) = listener.accept() {
                    stream.set_nonblocking(true)?;
                    clients.spawn(read_client(tokio::net::UnixStream::from_std(stream)?, path.clone()));
                }
                while clients.join_next().await.is_some() {}
                return Ok(());
            }
        }
    }
}
