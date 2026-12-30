//! Channel between the console and its host IDE (the VS Code extension),
//! carried as JSON lines over loopback TCP. The IDE listens on `127.0.0.1`
//! and starts the console with `--ide <port>`, and with a secret token in the
//! `BETTER_IDE_TOKEN` environment variable (not on the command line, where
//! other users could read it). Any local user can connect to the port, so the
//! console's first line is `{"type":"hello","token":"<token>","protocol":N}`,
//! and the IDE closes any connection that doesn't start with the right token.
//!
//! `protocol` is [`PROTOCOL`]. The console and the extension are installed
//! separately, so they can come from different releases. Bump [`PROTOCOL`]
//! whenever a message, or what it means, changes in a way the other side would
//! get wrong, and bump the extension's `PROTOCOL` and `MIN_CONSOLE_VERSION` to
//! match. An IDE that speaks a different protocol (or one before the field
//! existed) answers the hello with `{"type":"incompatible","message":"…"}`,
//! which the console shows, and closes the connection. That message is the
//! one part of the protocol that never changes.
//!
//! Console -> IDE: `dap_port`, `debug` (start/stop), `complete`, `signature` and `resolve` requests,
//! plot events (`plot_open`, `plot_update`, `plot_close`, `plot_render_reply`),
//! interactive output (`show_html_file`, `show_url`, `open_with_system`),
//! help (`show_help`, `help_topic_reply`), environment explorer
//! (`variables_event`, `comm_rpc_reply`), data explorers (`comm_open`,
//! `comm_event`, `comm_closed`) and `prompt_state` after each execution.
//! IDE -> console: `incompatible` (see above), `execute` (code + optional file location), `complete_reply`,
//! `signature_reply`, `resolve_reply` (each with an `error` string instead of its result when the
//! IDE could not answer: the console doesn't cache such a reply),
//! plot requests (`plot_render`, `plot_settings`, `plot_close`), `help_topic`,
//! `comm_rpc` (a JSON-RPC request on the variables or UI comm, or on a data
//! explorer by `comm_id`), `comm_close` (a data explorer).
//!
//! Naming, frozen at protocol 1 because consoles and extensions of different
//! releases have to keep understanding each other: a closed data explorer is
//! `comm_closed` from the console but `comm_close` from the IDE (plots use
//! `plot_close` both ways), and `comm_open` carries `target` although only data
//! explorers are forwarded. The extension also accepts `comm_close` for a
//! closed data explorer and a `comm_open` without `target`, so the next
//! [`PROTOCOL`] bump can settle on one verb per event and drop `target`. Every
//! relay request gets an answer when it has a reply type (`plot_render_reply`,
//! `help_topic_reply`, `comm_rpc_reply`), with an `error` when it couldn't be
//! sent to ark; `plot_settings` and the closes have none and are best effort.
//! A relay request may carry `timeout_ms`, what was left of the IDE's timeout
//! when it was sent: one still unsent to ark by then (R was busy) is dropped
//! unrun and answered with an `error`, since the IDE reports it as failed.
//! An older console ignores the field, so the IDE can't count on it.

use std::collections::{HashMap, VecDeque};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{Ipv4Addr, Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};

/// The version of this channel's messages; see the module doc.
pub const PROTOCOL: u32 = 1;

/// IDE requests relayed to ark's comms by [`crate::plots::CommRelay::relay_requests`].
/// They're routed by this explicit list, not by name prefix, so a new message
/// whose name happens to start with `plot_` or `comm_` doesn't land here by accident.
const RELAY_REQUESTS: &[&str] = &["plot_render", "plot_settings", "plot_close", "help_topic", "comm_rpc", "comm_close"];

pub(crate) const DEFAULT_QUEUE_ITEMS: usize = 256;
pub(crate) const DEFAULT_QUEUE_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const DEFAULT_STALL_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_POLL: Duration = Duration::from_millis(50);
const CONNECT_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const IDE_SEND_TIMEOUT: Duration = Duration::from_millis(100);

type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteError {
    Closed,
    TimedOut,
}

struct QueuedWrite {
    bytes: Vec<u8>,
    deadline: Option<Instant>,
}

struct QueueState {
    items: VecDeque<QueuedWrite>,
    bytes: usize,
    closed: bool,
}

/// Asynchronous bounded TCP writer shared by the IDE and LSP channels.
/// Callers enqueue with a deadline instead of blocking on a socket mutex, and
/// any socket write failure closes the channel and runs `on_close` once so
/// pending requests fail immediately.
pub(crate) struct BoundedWriter {
    state: Mutex<QueueState>,
    not_empty: Condvar,
    not_full: Condvar,
    closed: AtomicBool,
    max_items: usize,
    max_bytes: usize,
    shutdown_handle: TcpStream,
    on_close: Arc<dyn Fn() + Send + Sync>,
}

impl BoundedWriter {
    pub(crate) fn spawn(
        name: &str,
        mut stream: TcpStream,
        max_items: usize,
        max_bytes: usize,
        stall_timeout: Duration,
        on_close: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Arc<Self>> {
        let shutdown_handle = stream.try_clone()?;
        stream.set_write_timeout(Some(WRITE_POLL))?;
        let writer = Arc::new(Self {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                bytes: 0,
                closed: false,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            closed: AtomicBool::new(false),
            max_items: max_items.max(1),
            max_bytes: max_bytes.max(1),
            shutdown_handle,
            on_close,
        });
        let worker = writer.clone();
        std::thread::Builder::new().name(name.into()).spawn(move || {
            loop {
                let msg = {
                    let mut state = worker.state.lock().unwrap();
                    loop {
                        if state.closed {
                            return;
                        }
                        if let Some(msg) = state.items.pop_front() {
                            state.bytes = state.bytes.saturating_sub(msg.bytes.len());
                            worker.not_full.notify_all();
                            break msg;
                        }
                        state = worker.not_empty.wait(state).unwrap();
                    }
                };
                if msg.deadline.is_some_and(|d| Instant::now() >= d) {
                    continue;
                }
                if write_message(&mut stream, &msg, &worker.closed, stall_timeout).is_err() {
                    worker.close();
                    return;
                }
            }
        })?;
        Ok(writer)
    }

    pub(crate) fn enqueue(
        &self,
        bytes: Vec<u8>,
        enqueue_deadline: Instant,
        send_deadline: Option<Instant>,
    ) -> Result<(), WriteError> {
        let mut state = self.state.lock().unwrap();
        loop {
            if state.closed {
                return Err(WriteError::Closed);
            }
            // Always admit one message into an empty queue so a single large
            // payload (e.g. a pre-rendered plot) isn't rejected for exceeding
            // `max_bytes`.
            let fits = state.items.is_empty()
                || (state.items.len() < self.max_items && state.bytes + bytes.len() <= self.max_bytes);
            if fits {
                state.bytes += bytes.len();
                state.items.push_back(QueuedWrite {
                    bytes,
                    deadline: send_deadline,
                });
                self.not_empty.notify_one();
                return Ok(());
            }
            let remaining = enqueue_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(WriteError::TimedOut);
            }
            let (next, _) = self.not_full.wait_timeout(state, remaining).unwrap();
            state = next;
        }
    }

    pub(crate) fn close(&self) {
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                return;
            }
            state.closed = true;
            state.items.clear();
            state.bytes = 0;
            self.not_full.notify_all();
            self.not_empty.notify_all();
        }
        self.closed.store(true, Ordering::SeqCst);
        let _ = self.shutdown_handle.shutdown(Shutdown::Both);
        (self.on_close)();
    }
}

fn write_message(
    stream: &mut TcpStream,
    msg: &QueuedWrite,
    closed: &AtomicBool,
    stall_timeout: Duration,
) -> io::Result<()> {
    let mut written = 0;
    let mut stall_deadline = Instant::now() + stall_timeout;
    while written < msg.bytes.len() {
        if closed.load(Ordering::SeqCst) {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "channel closed"));
        }
        match stream.write(&msg.bytes[written..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "write zero")),
            Ok(n) => {
                written += n;
                stall_deadline = Instant::now() + stall_timeout;
            },
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
                if closed.load(Ordering::SeqCst) {
                    return Err(e);
                }
                let now = Instant::now();
                if written == 0 && msg.deadline.is_some_and(|d| now >= d) {
                    // Nothing hit the wire yet, so skipping an expired message
                    // preserves stream framing.
                    return Ok(());
                }
                if now >= stall_deadline {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "socket write timed out"));
                }
            },
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

type PendingReplies = HashMap<u64, mpsc::Sender<Result<Value, String>>>;

pub struct Ide {
    writer: Arc<BoundedWriter>,
    pending: Arc<Mutex<PendingReplies>>,
    inbox: Mutex<VecDeque<Value>>,
    /// Plot/relay requests are served by the background IOPub thread without
    /// interrupting line editing, so they're kept apart from `inbox` with the
    /// timestamp when each message arrived from the IDE.
    plot_requests: Mutex<VecDeque<(Instant, Value)>>,
    next_id: AtomicU64,
    /// The IDE closed the connection (or a write failed): requests fail at
    /// once instead of waiting for a reply that can't come.
    closed: Arc<AtomicBool>,
}

impl Drop for Ide {
    fn drop(&mut self) {
        self.writer.close();
    }
}

impl Ide {
    /// Connects to the IDE on loopback `port`, proves itself with `token`, and
    /// starts reading. `wake` is raised whenever an event that needs the main
    /// loop (e.g. `execute`) arrives, so line editing can yield.
    pub fn connect(port: u16, token: &str, wake: Arc<AtomicBool>) -> Result<Arc<Self>> {
        Self::connect_with_options(
            port,
            token,
            wake,
            Arc::new(Instant::now),
            DEFAULT_QUEUE_ITEMS,
            DEFAULT_QUEUE_BYTES,
            DEFAULT_STALL_TIMEOUT,
        )
    }

    pub(crate) fn connect_with_options(
        port: u16,
        token: &str,
        wake: Arc<AtomicBool>,
        clock: Clock,
        max_items: usize,
        max_bytes: usize,
        stall_timeout: Duration,
    ) -> Result<Arc<Self>> {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .with_context(|| format!("connecting to the IDE on port {port}"))?;
        // Small, latency-sensitive messages (completion requests).
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(CONNECT_WRITE_TIMEOUT))?;
        let hello = json!({ "type": "hello", "token": token, "protocol": PROTOCOL }).to_string() + "\n";
        stream.write_all(hello.as_bytes()).context("sending hello to the IDE")?;
        let reader = BufReader::new(stream.try_clone()?);
        let pending = Arc::new(Mutex::new(HashMap::new()));
        let closed = Arc::new(AtomicBool::new(false));
        let on_close = {
            let pending = pending.clone();
            let closed = closed.clone();
            Arc::new(move || {
                closed.store(true, Ordering::SeqCst);
                pending.lock().unwrap().clear();
            })
        };
        let writer = BoundedWriter::spawn("ide-writer", stream, max_items, max_bytes, stall_timeout, on_close)?;
        let ide = Arc::new(Self {
            writer: writer.clone(),
            pending,
            inbox: Mutex::new(VecDeque::new()),
            plot_requests: Mutex::new(VecDeque::new()),
            next_id: AtomicU64::new(1),
            closed,
        });
        let weak = Arc::downgrade(&ide);
        std::thread::Builder::new().name("ide-reader".into()).spawn(move || {
            for line in reader.lines() {
                let Ok(line) = line else { break };
                let received_at = clock();
                let Ok(msg) = serde_json::from_str::<Value>(&line) else { continue };
                let Some(ide) = weak.upgrade() else { break };
                let reply = match msg["type"].as_str() {
                    Some("complete_reply") => Some("items"),
                    Some("signature_reply") => Some("help"),
                    Some("resolve_reply") => Some("item"),
                    _ => None,
                };
                if let Some(field) = reply {
                    if let Some(tx) = msg["id"].as_u64().and_then(|id| ide.pending.lock().unwrap().remove(&id)) {
                        // A reply carrying `error` is a failure, not an answer.
                        let _ = tx.send(match msg["error"].as_str() {
                            Some(error) => Err(error.to_string()),
                            None => Ok(msg[field].clone()),
                        });
                    }
                } else if msg["type"].as_str().is_some_and(|t| RELAY_REQUESTS.contains(&t)) {
                    ide.plot_requests.lock().unwrap().push_back((received_at, msg));
                } else {
                    ide.inbox.lock().unwrap().push_back(msg);
                    wake.store(true, Ordering::SeqCst);
                }
            }
            // Pending requests and queued writers fail now rather than at their timeout.
            writer.close();
        })?;
        Ok(ide)
    }

    /// Whether the IDE has closed the connection (or it failed).
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    pub fn send(&self, msg: Value) {
        let mut line = msg.to_string();
        line.push('\n');
        let _ = self.writer.enqueue(line.into_bytes(), Instant::now() + IDE_SEND_TIMEOUT, None);
    }

    pub fn take_events(&self) -> Vec<Value> {
        self.inbox.lock().unwrap().drain(..).collect()
    }

    pub(crate) fn take_timed_plot_requests(&self) -> Vec<(Instant, Value)> {
        self.plot_requests.lock().unwrap().drain(..).collect()
    }

    /// Asks the IDE's language client about the input: `complete` (the
    /// completion result) or `signature` (signature help). `offset` is a byte
    /// offset into `text`; returned positions are UTF-16.
    pub fn request(&self, kind: &str, text: &str, offset: usize, timeout: Duration) -> Result<Value> {
        self.request_value(json!({ "type": kind, "text": text, "offset": offset }), timeout)
    }

    /// Sends `message` with a fresh `id` and waits for the IDE's reply to it.
    pub fn request_value(&self, mut message: Value, timeout: Duration) -> Result<Value> {
        let deadline = Instant::now() + timeout;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel();
        // Registered before `closed` / `enqueue`: `writer.close()` marks the
        // queue closed before clearing `pending`, so either `enqueue` fails
        // with `Closed` or the sender is dropped and `rx` wakes at once.
        self.pending.lock().unwrap().insert(id, tx);
        if self.is_closed() {
            self.pending.lock().unwrap().remove(&id);
            bail!("the IDE closed the connection");
        }
        message["id"] = json!(id);
        let mut line = message.to_string();
        line.push('\n');
        if let Err(err) = self.writer.enqueue(line.into_bytes(), deadline, Some(deadline)) {
            self.pending.lock().unwrap().remove(&id);
            match err {
                WriteError::Closed => bail!("the IDE closed the connection"),
                WriteError::TimedOut => bail!("the IDE didn't answer within {timeout:?}"),
            }
        }
        let reply = rx.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        self.pending.lock().unwrap().remove(&id);
        match reply {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => bail!("the IDE could not answer: {error}"),
            Err(mpsc::RecvTimeoutError::Timeout) => bail!("the IDE didn't answer within {timeout:?}"),
            Err(mpsc::RecvTimeoutError::Disconnected) => bail!("the IDE closed the connection"),
        }
    }

    #[cfg(test)]
    pub(crate) fn close(&self) {
        self.writer.close();
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::net::TcpListener;

    /// A fake IDE that answers each request with the reply `answer` builds.
    pub(crate) fn fake_ide(answer: impl Fn(&Value) -> Value + Send + 'static) -> Arc<Ide> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut writer = stream.try_clone().unwrap();
            for line in BufReader::new(stream).lines() {
                let msg: Value = serde_json::from_str(&line.unwrap()).unwrap();
                if msg["type"] == "hello" {
                    continue;
                }
                writer.write_all((answer(&msg).to_string() + "\n").as_bytes()).unwrap();
            }
        });
        Ide::connect(port, "token", Arc::new(AtomicBool::new(false))).unwrap()
    }

    #[test]
    fn a_reply_with_an_error_is_an_error_not_an_answer() {
        let ide = fake_ide(|msg| match msg["type"].as_str() {
            Some("complete") => json!({ "type": "complete_reply", "id": msg["id"], "items": [], "error": "boom" }),
            Some("signature") => json!({ "type": "signature_reply", "id": msg["id"], "help": null }),
            _ => json!({ "type": "resolve_reply", "id": msg["id"], "item": { "label": "f" }, "error": "boom" }),
        });
        let t = Duration::from_secs(5);
        assert!(ide.request("complete", "x", 1, t).unwrap_err().to_string().contains("boom"));
        assert!(ide.request_value(json!({ "type": "resolve", "item": {} }), t).is_err());
        // A genuine "nothing here" is still an answer.
        assert_eq!(ide.request("signature", "x", 1, t).unwrap(), Value::Null);
    }

    #[test]
    fn request_errors_say_what_happened() {
        // An IDE that reads the request and hangs up without answering.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut lines = BufReader::new(stream).lines();
            let _hello = lines.next();
            let _request = lines.next();
        });
        let ide = Ide::connect(port, "token", Arc::new(AtomicBool::new(false))).unwrap();
        let start = std::time::Instant::now();
        let err = ide.request("complete", "x", 1, Duration::from_secs(30)).unwrap_err();
        assert_eq!(err.to_string(), "the IDE closed the connection");
        assert!(start.elapsed() < Duration::from_secs(10), "waited {:?}", start.elapsed());
        // Once closed, at once.
        assert_eq!(ide.request("complete", "x", 1, Duration::from_secs(30)).unwrap_err().to_string(), "the IDE closed the connection");

        // An IDE that never answers.
        let ide = fake_ide(|_| json!({ "type": "ignored" }));
        let err = ide.request("complete", "x", 1, Duration::from_millis(100)).unwrap_err();
        assert_eq!(err.to_string(), "the IDE didn't answer within 100ms");
    }

    #[test]
    fn only_listed_requests_are_relayed_to_ark() {
        let sent = ["plot_render", "plot_settings", "plot_close", "help_topic", "comm_rpc", "comm_close", "execute", "plot_future", "comm_future"];
        let ide = fake_ide(move |msg| json!({ "type": sent[msg["n"].as_u64().unwrap() as usize] }));
        for n in 0..sent.len() {
            ide.send(json!({ "type": "ping", "n": n }));
        }
        let (mut relayed, mut events) = (Vec::new(), Vec::new());
        for _ in 0..500 {
            relayed.extend(ide.take_timed_plot_requests().into_iter().map(|(_, msg)| msg));
            events.extend(ide.take_events());
            if relayed.len() + events.len() == sent.len() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let types = |msgs: &[Value]| msgs.iter().map(|m| m["type"].as_str().unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(types(&relayed), RELAY_REQUESTS);
        assert_eq!(types(&events), ["execute", "plot_future", "comm_future"]);
    }

    #[test]
    fn paused_consumer_times_out_and_closing_channel_releases_waiters() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (peer_tx, peer_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let _ = peer_tx.send(stream);
        });
        let ide = Ide::connect_with_options(
            port,
            "token",
            Arc::new(AtomicBool::new(false)),
            Arc::new(Instant::now),
            2,
            4096,
            Duration::from_secs(30),
        )
        .unwrap();
        let peer = peer_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let big = (json!({ "type": "fill", "pad": "x".repeat(64 * 1024) }).to_string() + "\n").into_bytes();
        let mut filled = false;
        for _ in 0..512 {
            if ide
                .writer
                .enqueue(big.clone(), Instant::now() + Duration::from_millis(20), None)
                == Err(WriteError::TimedOut)
            {
                filled = true;
                break;
            }
        }
        assert!(filled, "expected bounded writer queue to fill against a paused consumer");

        // A request with a short timeout must fail within its budget even when writes block.
        let start = Instant::now();
        let err = ide.request("complete", "x", 1, Duration::from_millis(100)).unwrap_err();
        assert_eq!(err.to_string(), "the IDE didn't answer within 100ms");
        assert!(start.elapsed() < Duration::from_secs(2), "blocked for {:?}", start.elapsed());

        // Closing the channel must immediately release a waiter blocked on the full queue.
        let waiter_ide = ide.clone();
        let waiter = std::thread::spawn(move || {
            let start = Instant::now();
            let err = waiter_ide.request("complete", "x", 1, Duration::from_secs(30)).unwrap_err();
            (err, start.elapsed())
        });
        std::thread::sleep(Duration::from_millis(50));
        ide.close();
        let (err, elapsed) = waiter.join().unwrap();
        assert_eq!(err.to_string(), "the IDE closed the connection");
        assert!(elapsed < Duration::from_secs(2), "waiter blocked for {elapsed:?}");
        assert!(ide.is_closed());
        drop(peer);
    }

    #[test]
    fn write_failure_fails_pending_calls() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (peer_tx, peer_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let _ = peer_tx.send(stream);
        });
        let ide = Ide::connect_with_options(
            port,
            "token",
            Arc::new(AtomicBool::new(false)),
            Arc::new(Instant::now),
            512,
            64 * 1024 * 1024,
            Duration::from_millis(150),
        )
        .unwrap();
        let peer = peer_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let waiter_ide = ide.clone();
        let waiter = std::thread::spawn(move || {
            let start = Instant::now();
            let err = waiter_ide.request("complete", "x", 1, Duration::from_secs(30)).unwrap_err();
            (err, start.elapsed())
        });
        std::thread::sleep(Duration::from_millis(20));

        let big = (json!({ "type": "fill", "pad": "x".repeat(256 * 1024) }).to_string() + "\n").into_bytes();
        for _ in 0..256 {
            if ide
                .writer
                .enqueue(big.clone(), Instant::now() + Duration::from_secs(2), None)
                == Err(WriteError::Closed)
            {
                break;
            }
        }
        let (err, elapsed) = waiter.join().unwrap();
        assert_eq!(err.to_string(), "the IDE closed the connection");
        assert!(elapsed < Duration::from_secs(5), "pending call waited {elapsed:?}");
        assert!(ide.is_closed());
        drop(peer);
    }
}
