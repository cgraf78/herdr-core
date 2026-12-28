//! Lines to other machines: the core keeps one framed connection open to each
//! machine it added, and calls naming `machine/…` go over it. The other way,
//! a core that dialed in (a peer) may have parents of terminals here: they
//! hear from them over the same line, or later from an outbox kept here.

use crate::machines::Machine;
use crate::rpc::RpcError;
use crate::runtime::{Core, State, now_ms};
use crate::wire::{self, Conn};
use schemars::JsonSchema;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot};

/// A viewer here that a stream there goes to: its connection and channel.
type Sink = (Arc<Conn>, u32);

struct Stream {
    sink: Sink,
    /// The last grid forwarded to a size-following viewer.
    remote_cols: Option<u16>,
    size_control: bool,
}

#[derive(Clone, Copy, Default)]
struct Required {
    resize: bool,
    size_control: bool,
    quiet: bool,
}

/// A pending reply, its stream sink and the contracts required on reconnect.
type StreamSink = (Sink, Required);
type Waiting = (oneshot::Sender<Value>, Option<StreamSink>);

mod identity;
mod line;
mod mirror;
mod peers;
mod put;
mod route;
mod run;
#[cfg(test)]
use mirror::mirror_event;
pub use mirror::rename_mirror;
use mirror::{mirror_events, mirror_replace};
mod viewers;
pub use peers::Peer;
pub(crate) use peers::forget_network_peers;
use peers::save_peers;
pub use route::*;
use route::{deadline_for, line, line_lost, localize_in, map_addresses};
use run::forward_once;
pub(crate) use run::grant_key;
#[cfg(test)]
use viewers::automatic_input;
use viewers::{QUIET_LOST, RESIZE_LOST, SIZE_CONTROL_LOST, negotiate_size, reattach};
pub use viewers::{Relayed, attach, conn_gone, relay_in};

#[cfg(test)]
mod tests;

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// One open line: calls go out on channel 0, replies come back by id;
/// attach streams there are relayed to viewers here.
pub struct Line {
    frames: mpsc::UnboundedSender<Vec<u8>>,
    pending: Mutex<HashMap<u64, Waiting>>,
    /// Stream channel there -> the viewer here.
    streams: Mutex<HashMap<u32, Stream>>,
    next: AtomicU64,
    /// The events subscription that keeps this machine's mirror: its call id,
    /// then its channel, and a line of events not yet whole.
    mirror: Mutex<(u64, Option<u32>, Vec<u8>)>,
    /// What the core there said it can do (its `hello`).
    features: Vec<String>,
    network_peer: Option<crate::network::Peer>,
    closed: AtomicBool,
    /// Puts in pieces take turns on it.
    bulk: put::Lane,
    /// Given up though it still hears from there (`remote/put.rs`): dialed again.
    pub(super) retired: tokio::sync::Notify,
}

/// A call on its way: given up on (its deadline passed, or its caller went
/// away) before the reply came, the other side hears so and can stop it. A
/// call no longer pending was answered, or its line is gone.
struct Asked<'a> {
    line: &'a Line,
    id: u64,
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if lock(&self.line.pending).remove(&self.id).is_some() {
            self.line.message(&json!({"jsonrpc": "2.0", "method": "$/cancelRequest", "params": {"id": self.id}}));
        }
    }
}

pub enum LineState {
    Connecting,
    Connected(Arc<Line>),
    NeedsLogin {
        since_ms: u64,
    },
    /// Its hc speaks another protocol generation.
    NeedsUpdate {
        since_ms: u64,
    },
    Unreachable {
        since_ms: u64,
        why: String,
    },
}

/// A machine as `machine ls` and `ls` show it: its profile and its line now.
#[derive(Serialize, JsonSchema, Clone)]
pub struct MachineView {
    #[serde(flatten)]
    pub machine: Machine,
    /// This machine is a member of your network.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub network: bool,
    /// connecting, connected, needs_login, needs_update, unreachable, blocked or inbound_only.
    pub state: String,
    /// Since when it is not connected (ms since the epoch).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// When this local SSH entry hides a network member with the same core id, that member's name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadows_network: Option<String>,
    /// Member public key (hex), for network devices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Whether this network member is an admin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin: Option<bool>,
    /// Inbound access scope, for network devices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbound: Option<String>,
    /// Outbound access scope, for network devices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbound: Option<String>,
    /// Member expiry (Unix seconds), for temporary network devices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
}

pub fn view(st: &State, m: &Machine) -> MachineView {
    let (state, since_ms, why) = match st.lines.get(&m.id) {
        None | Some(LineState::Connecting) => ("connecting", None, None),
        Some(LineState::Connected(_)) => ("connected", None, None),
        Some(LineState::NeedsLogin { since_ms }) => ("needs_login", Some(*since_ms), None),
        Some(LineState::NeedsUpdate { since_ms }) => ("needs_update", Some(*since_ms), None),
        Some(LineState::Unreachable { since_ms, why }) => ("unreachable", Some(*since_ms), Some(why.clone())),
    };
    MachineView {
        machine: m.clone(),
        network: m.is_network(),
        state: state.into(),
        since_ms,
        why,
        shadows_network: None,
        key: None,
        admin: None,
        inbound: None,
        outbound: None,
        expires_at: None,
    }
}

const NETWORK_RECONNECT_MAX: Duration = Duration::from_secs(300);
const NETWORK_RECONNECT_JITTER_MS: u64 = 60_000;
const NETWORK_FALLBACK_INTERVAL: u32 = 6;

fn reconnect_max_override() -> Option<Duration> {
    std::env::var("HC_RECONNECT_MS").ok().and_then(|v| v.parse().ok()).map(Duration::from_millis)
}

fn reconnect_max() -> Duration {
    reconnect_max_override().unwrap_or(Duration::from_secs(30))
}

fn next_network_backoff(current: Duration) -> Duration {
    if let Some(cap) = reconnect_max_override() {
        return (current * 2).min(cap);
    }
    let next = (current * 4).min(NETWORK_RECONNECT_MAX);
    if next >= NETWORK_RECONNECT_MAX {
        let mut b = [0u8; 8];
        let _ = aws_lc_rs::rand::fill(&mut b);
        next + Duration::from_millis(u64::from_le_bytes(b) % NETWORK_RECONNECT_JITTER_MS)
    } else {
        next
    }
}

/// Keeps the line to every added machine up.
pub fn start_all(core: &Arc<Core>) {
    let ids: Vec<String> = core.lock().machines.iter().map(|m| m.id.clone()).collect();
    for id in ids {
        keep_up(core, id);
    }
}

/// Dials the machine, holds the line, and dials again after a drop (backing
/// off to 30 s, or more slowly when a login is needed) until it is removed.
pub fn keep_up(core: &Arc<Core>, id: String) {
    let mut st = core.lock();
    if let Some(LineState::Connected(old)) = st.lines.insert(id.clone(), LineState::Connecting) {
        old.close();
    }
    let task = tokio::spawn(supervise(core.clone(), id.clone()));
    if let Some(old) = st.line_tasks.insert(id, task.abort_handle()) {
        old.abort();
    }
}

pub fn forget(core: &Core, st: &mut State, id: &str) {
    st.mirror_bytes.remove(id);
    for (address, record) in st.mirrors.remove(id).unwrap_or_default() {
        core.deliver(st, "removed", &address, json!({}), &record, Some(&record));
    }
    if let Some(LineState::Connected(line)) = st.lines.remove(id) {
        line.close();
    }
    if let Some(task) = st.line_tasks.remove(id) {
        task.abort();
    }
    // Viewers waiting for it won't get it back.
    let waiting: Vec<(usize, u32)> = st.relayed.iter().filter(|(_, r)| r.machine == id).map(|(k, _)| *k).collect();
    for key in waiting {
        if let Some(r) = st.relayed.remove(&key) {
            r.conn.with(|out| out.finish(key.1, b""));
        }
    }
}

async fn supervise(core: Arc<Core>, mut id: String) {
    let mut backoff = Duration::from_millis(250);
    let mut login_backoff = Duration::ZERO;
    let mut attempt = 0u32;
    let mut net_target: Option<String> = None;
    loop {
        let Some(mut m) = core
            .lock()
            .machines
            .iter()
            .find(|m| m.id == id || net_target.as_deref().is_some_and(|t| m.target == t))
            .cloned()
        else {
            return;
        };
        id.clone_from(&m.id);
        if m.is_network() {
            net_target = Some(m.target.clone());
        }
        let down = |st: &mut State, why: String| {
            let since_ms = match st.lines.get(&id) {
                Some(
                    LineState::Unreachable { since_ms, .. }
                    | LineState::NeedsLogin { since_ms }
                    | LineState::NeedsUpdate { since_ms },
                ) => *since_ms,
                _ => now_ms(),
            };
            let unchanged = match (st.lines.get(&id), why.as_str()) {
                (Some(LineState::NeedsLogin { .. }), "needs_login")
                | (Some(LineState::NeedsUpdate { .. }), "needs_update") => true,
                (Some(LineState::Unreachable { why: prev, .. }), cur) => prev == cur,
                _ => false,
            };
            let state = match why.as_str() {
                "needs_login" => LineState::NeedsLogin { since_ms },
                "needs_update" => LineState::NeedsUpdate { since_ms },
                _ => LineState::Unreachable { since_ms, why },
            };
            st.lines.insert(id.clone(), state);
            if !unchanged {
                core.changed.notify_waiters();
            }
        };
        let hello = json!({"framed": true, "core": core.info.observed(), "calls_you": m.name, "features": crate::api::FEATURES});
        let network_before_dial = m.is_network().then(|| core.network()).flatten();
        let wake_token = network_before_dial.as_ref().map_or((None, 0), |n| n.peer_link_token(&m.target));
        let allow_fallback =
            attempt == 0 || (backoff >= NETWORK_RECONNECT_MAX && attempt.is_multiple_of(NETWORK_FALLBACK_INTERVAL));
        let dialed = if m.is_network() {
            match &network_before_dial {
                Some(network) => network.dial(&core, &m, hello, allow_fallback).await,
                None => Err(RpcError::new("unavailable", "network is unavailable", "see core.log")),
            }
        } else {
            crate::machines::dial(&core.paths, m.reach(), m.session.as_deref(), hello).await
        };
        match dialed {
            Ok(d) if !m.is_network() && d.hello["core"]["id"] != m.id.as_str() => {
                down(&mut core.lock(), format!("a different core answers there ({})", d.hello["core"]["id"]));
            }
            Ok(d) => {
                // `network.dial` already verified the peer's QUIC-authenticated EndpointId and migrated `m.id`.
                if m.is_network()
                    && let Some(real_id) = d.hello["core"]["id"].as_str()
                    && real_id != id
                {
                    id = real_id.to_string();
                    m.id = id.clone();
                    if let Some(host) = d.hello["core"]["name"].as_str() {
                        m.host = host.to_string();
                    }
                }
                backoff = Duration::from_millis(250);
                identity::refresh(&core, &id, &d.hello);
                login_backoff = Duration::ZERO;
                hold(&core, &m, d).await;
                attempt = 0;
                // Dial again at once: most drops are a restart there. Calls meanwhile
                // wait for that dial instead of failing; only a failed one is "down".
                core.lock().lines.insert(id.clone(), LineState::Connecting);
                core.changed.notify_waiters();
                continue;
            }
            Err(e) if e.kind == "needs_login" => {
                down(&mut core.lock(), "needs_login".into());
                // Slow enough that a failing key doesn't get the person banned (fail2ban, CrowdSec),
                // but an ssh-agent unlocked later still reconnects on its own.
                login_backoff = Duration::from_secs(match login_backoff.as_secs() {
                    0 => 120,
                    120 => 300,
                    _ => 600,
                });
                tokio::time::sleep(login_backoff).await;
                continue;
            }
            Err(e) if e.kind == "incompatible" => down(&mut core.lock(), "needs_update".into()),
            Err(e) => down(&mut core.lock(), e.message),
        }
        let network = m.is_network().then(|| core.network()).flatten();
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {
                if m.is_network() {
                    backoff = next_network_backoff(backoff);
                    attempt = attempt.wrapping_add(1).max(1);
                } else {
                    backoff = (backoff * 2).min(reconnect_max());
                }
            }
            _ = async {
                match &network {
                    Some(network) => network.wait_for_peer_link(&m.target, wake_token).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                backoff = Duration::from_millis(250);
                attempt = 0;
            }
        }
    }
}

async fn refresh_status(core: &Arc<Core>, m: &Machine, line: &Arc<Line>, interval: Duration) {
    loop {
        if let Ok(status) = line.call(&m.name, "server.status", json!({}), Duration::from_secs(2)).await {
            let mut st = core.lock();
            let Some(saved) = st.machines.iter_mut().find(|saved| saved.id == m.id) else { return };
            saved.keeps_running_after_logout = status["keeps_running_after_logout"].as_bool();
            saved.logout_linger_user = status["logout_linger_user"].as_str().map(String::from);
        }
        tokio::time::sleep(interval).await;
    }
}

/// Serves one open line until it closes.
async fn hold(core: &Arc<Core>, m: &Machine, mut d: crate::machines::Dialed) {
    let (frames, mut out) = mpsc::unbounded_channel::<Vec<u8>>();
    let line = Line::new(frames, &d.hello, d.network.clone());
    {
        let mut st = core.lock();
        mirror::capabilities(core, &mut st, m, &line.features);
        st.lines.insert(m.id.clone(), LineState::Connected(line.clone()));
        for message in st.machine_outbox.remove(&m.id).unwrap_or_default() {
            line.message(&message);
        }
    }
    core.changed.notify_waiters();
    tokio::spawn(reattach(core.clone(), m.clone(), line.clone()));
    let network = d.network.is_some();
    let refresh = refresh_status(core, m, &line, Duration::from_secs(if network { 300 } else { 3 }));
    tokio::pin!(refresh);
    // Everything that happens there, to keep its mirror here and tell subscribers.
    let id = line.next.fetch_add(1, Ordering::Relaxed);
    lock(&line.mirror).0 = id;
    line.message(&json!({"jsonrpc": "2.0", "id": id, "method": "events.subscribe", "params": {}}));
    let mut stdin = d.stdin;
    let writer = tokio::spawn(async move {
        while let Some(frame) = out.recv().await {
            if stdin.write_all(&frame).await.is_err() {
                return;
            }
        }
    });
    // ssh's own messages must not fill its pipe.
    let drain = d
        .stderr
        .take()
        .map(|mut stderr| tokio::spawn(async move { tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await }));
    // It sends heartbeats: a machine silent this long is stuck, not quiet.
    let silence = crate::config::load(&core.paths.config).unwrap_or_default().machine_timeout()
        + crate::server::heartbeat_every();
    // Silence is no bytes at all: a big frame on a slow link keeps flowing.
    let heard = wire::Heard::default();
    let mut stdout = heard.watch(&mut d.stdout);
    let mut inflight = crate::server::Inflight::default();
    let call_slots = Arc::new(tokio::sync::Semaphore::new(MAX_CALLBACK_TASKS));
    let closed = crate::network::peer_closed(d.network.as_ref());
    tokio::pin!(closed);
    loop {
        let (channel, kind, payload) = tokio::select! {
            () = &mut refresh => break,
            frame = wire::read_frame(&mut stdout) => match frame {
                Ok(Some(frame)) => frame,
                _ => break,
            },
            () = line.retired.notified() => break,
            () = &mut closed => break,
            () = heard.silent_for(silence), if !network => {
                let _ = writeln!(io::stderr(), "core: {} sent nothing for {} s: line given up", m.name, silence.as_secs());
                break;
            }
        };
        if d.network.as_ref().is_some_and(|peer| !peer.trusted()) {
            break;
        }
        match (channel, kind) {
            (0, wire::DATA) => {
                let Ok(message) = serde_json::from_slice::<Value>(&payload) else { continue };
                let mirror_call = lock(&line.mirror).0;
                match message["method"].as_str() {
                    None if message["id"] == mirror_call => {
                        lock(&line.mirror).1 = message["result"]["channel"].as_u64().map(|c| c as u32);
                        let mut snapshot = message["result"]["terminals"].clone();
                        mirror::supported(&mut snapshot, &line.features);
                        mirror_replace(core, m, snapshot.as_array().cloned().unwrap_or_default());
                        if message["result"]["channel"].is_u64() {
                            // Docs are not in terminal snapshots: readers must refetch after a gap.
                            core.documents_missed(&mut core.lock());
                        }
                    }
                    None => line.take_reply(message),
                    Some("$/cancelRequest") => {
                        let id = message["params"]["id"].to_string();
                        inflight.cancel(Some(&id));
                    }
                    Some(_) => {
                        let restricted = d.network.as_ref().is_some_and(crate::network::Peer::restricted);
                        let grant = d.network.as_ref().map_or_else(|| m.id.clone(), crate::network::Peer::grant_key);
                        let peer = d.network.clone();
                        let (core, m, line) = (core.clone(), m.clone(), line.clone());
                        if network && message["method"] == "notes" {
                            from_machine(core, m, line, message, grant, restricted, peer).await;
                            continue;
                        }
                        let permit = if !network {
                            None
                        } else if let Ok(permit) = call_slots.clone().try_acquire_owned() {
                            Some(permit)
                        } else {
                            if let Some(id) = message.get("id") {
                                line.message(&crate::rpc::response(
                                    id.clone(),
                                    Err(RpcError::new("busy", "too many concurrent callback requests", "")),
                                ));
                            }
                            continue;
                        };
                        let peer_closed = d.network.as_ref().map(crate::network::Peer::closed);
                        inflight.spawn(message, |message| async move {
                            let _permit = permit;
                            let work = from_machine(core, m, line, message, grant, restricted, peer);
                            if let Some(peer_closed) = peer_closed {
                                tokio::select! { biased; () = peer_closed => {}, () = work => {} }
                            } else {
                                work.await;
                            }
                        });
                    }
                }
            }
            (0, _) => {}
            (there, wire::DATA) if lock(&line.mirror).1 == Some(there) => {
                if !mirror_events(core, m, &line, &payload) {
                    break;
                }
                let _ = line.frames.send(wire::encode(there, wire::CREDIT, &(payload.len() as u32).to_le_bytes()));
            }
            (there, wire::DATA) => {
                if let Some(Stream { sink: (conn, here), .. }) = lock(&line.streams).get(&there) {
                    conn.with(|out| {
                        out.data(*here, &payload);
                    });
                }
            }
            (there, wire::RESIZE | wire::SIZE_CONTROL)
                if (kind == wire::RESIZE && payload.len() == 4)
                    || (kind == wire::SIZE_CONTROL && payload.len() == 5) =>
            {
                if let Some(stream) = lock(&line.streams).get_mut(&there)
                    && (kind == wire::SIZE_CONTROL) == stream.size_control
                {
                    stream.remote_cols = Some(u16::from_le_bytes([payload[0], payload[1]]));
                    let (conn, here) = &stream.sink;
                    conn.with(|out| out.size_marker(*here, kind, &payload));
                }
            }
            (there, wire::CLOSE) => {
                let mut st = core.lock();
                if let Some(Stream { sink: (conn, here), .. }) = lock(&line.streams).remove(&there) {
                    st.relayed.remove(&(conn_key(&conn), here));
                    conn.with(|out| out.finish(here, &payload));
                }
            }
            _ => {}
        }
    }
    writer.abort();
    if let Some(drain) = drain {
        drain.abort();
    }
    // No longer the line to use, before anyone waiting hears it is lost (a
    // retry must not pick this dead line up again).
    {
        let mut st = core.lock();
        if matches!(st.lines.get(&m.id), Some(LineState::Connected(l)) if Arc::ptr_eq(l, &line)) {
            st.lines.insert(m.id.clone(), LineState::Connecting);
        }
    }
    // Calls still waiting on it fail now ("lost the line"), not at their deadline.
    line.close();
    // Viewers here hear that the line is gone and stay open; the programs keep
    // running there, and the viewers get them back with the line.
    let streams = std::mem::take(&mut *lock(&line.streams));
    for Stream { sink: (conn, here), remote_cols, .. } in streams.into_values() {
        let cols = remote_cols
            .map(u64::from)
            .or_else(|| {
                core.lock()
                    .relayed
                    .get(&(conn_key(&conn), here))
                    .filter(|viewer| {
                        viewer.params["resize_notifications"] != true && viewer.params["size_control"] != true
                    })
                    .and_then(|viewer| viewer.params["cols"].as_u64())
            })
            .unwrap_or(1);
        let notice = lost_notice(&m.name, cols);
        conn.with(|out| {
            out.data(here, notice.as_bytes());
        });
    }
    // Killed, not waited for: a Mac core once never heard the old ssh had
    // died and stayed "connecting" for good. It is reaped in the background.
    if let Some(mut child) = d.child {
        let _ = child.start_kill();
    }
}

/// CAN first: the line may have dropped mid-sequence, which would swallow this.
fn lost_notice(machine: &str, cols: u64) -> String {
    // Machine names are ASCII, so each byte of the notice takes one cell.
    let full = format!("[line to {machine} lost; reconnecting...]");
    let text = [full.as_str(), "[line lost]", "lost"].into_iter().find(|s| s.len() as u64 <= cols).unwrap_or("!");
    format!("\x18\r\x1b[0m\x1b[2K{text}")
}

const MAX_MIRROR_TERMINALS: usize = 1024;
const MAX_MIRROR_LINE_BYTES: usize = 1024 * 1024;
const MAX_MIRROR_TOTAL_BYTES: usize = 4 * 1024 * 1024;
const MAX_CALLBACK_TASKS: usize = 16;
const MAX_AFAR_NOTES_PER_PARENT: usize = 32;
pub(crate) const MAX_AFAR_NOTE_BYTES: usize = 4096;

fn cap_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn json_bytes(v: &Value) -> usize {
    match v {
        Value::Null => 4,
        Value::Bool(b) => {
            if *b {
                4
            } else {
                5
            }
        }
        Value::Number(_) => 16,
        Value::String(s) => s.len() + 2,
        Value::Array(a) => 2 + a.iter().map(json_bytes).sum::<usize>(),
        Value::Object(m) => 2 + m.iter().map(|(k, v)| k.len() + 4 + json_bytes(v)).sum::<usize>(),
    }
}

/// What a machine may ask of terminals here that are parents of its own.
const CALLS_BACK: &[&str] = &["terminal.send", "terminal.get", "terminal.read", "terminal.wait"];

/// A call or a note from a machine we dialed. It reaches only terminals here
/// that started work there: adding a machine gives it no say over the rest.
/// When `restricted` (reverse direction not allowed on a network member), only
/// `terminal.send` to its parent terminal (without `--force`) and automatic
/// child `notes` are allowed; everything else is refused.
async fn from_machine(
    core: Arc<Core>,
    m: Machine,
    line: Arc<Line>,
    message: Value,
    grant: String,
    restricted: bool,
    peer: Option<crate::network::Peer>,
) {
    let method = message["method"].as_str().unwrap_or_default();
    let mut params = message["params"].clone();
    let key = if method == "notes" { "parent" } else { "terminal" };
    let parent = params[key].as_str().and_then(|t| {
        let st = core.lock();
        let id = st.reg.resolve(crate::addr::local(t, &core.info.id, &core.info.name).ok()?).ok()?;
        st.reg.terminals.get(&id).is_some_and(|t| t.afar.contains(&grant)).then_some(id)
    });
    if method == "notes" {
        if let (Some(id), Some(text)) = (parent, params["text"].as_str()) {
            let mut st = core.lock();
            if st.reg.terminals.get(&id).is_none_or(|t| !t.afar.contains(&grant)) {
                return;
            }
            if m.is_network()
                && st.afar_notes.get(&id).is_some_and(|q| {
                    q.iter().filter(|note| note.grant.starts_with(crate::network::TARGET)).count()
                        >= MAX_AFAR_NOTES_PER_PARENT
                })
            {
                return;
            }
            st.next_note_seq = st.next_note_seq.wrapping_add(1);
            let seq = st.next_note_seq;
            st.afar_notes.entry(id).or_default().push(crate::notes::AfarNote {
                seq,
                text: if m.is_network() { cap_utf8(text, MAX_AFAR_NOTE_BYTES) } else { text }.to_owned(),
                grant,
                peer,
            });
            drop(st);
            let _ = core.jobs.send(crate::notes::Job::Notes(id));
        }
        return;
    }
    let allowed = if restricted { method == "terminal.send" } else { CALLS_BACK.contains(&method) };
    let result = match parent.filter(|_| allowed) {
        None => Err(RpcError::new(
            "denied",
            if restricted {
                format!("{} has outbound restricted and can only send to its parent terminal", m.name)
            } else {
                format!("{} may only reach the terminals here that started its own", m.name)
            },
            "",
        )),
        Some(id) => {
            params["terminal"] = crate::terminals::address(id).into();
            if m.is_network() && method == "terminal.wait" && !params["children"].is_null() {
                Err(RpcError::new("denied", "remote callbacks cannot wait on children", ""))
            } else if restricted && method == "terminal.send" && params["force"] == true {
                Err(RpcError::new("denied", "remote callbacks cannot use --force", ""))
            } else {
                if let Some(caller) = params["caller"].as_str() {
                    params["caller"] = format!("{}/{caller}", m.id).into();
                }
                let call = crate::api::Call {
                    core: &core,
                    conn: None,
                    peer: None,
                    plain: None,
                    client_peer: None,
                    can_wait: !restricted,
                };
                crate::api::dispatch(&call, method, params).await
            }
        }
    };
    if !peer.as_ref().is_some_and(crate::network::Peer::is_ended)
        && let Some(id) = message.get("id")
    {
        line.message(&crate::rpc::response(id.clone(), result));
    }
}

pub(crate) async fn stream_peer(core: &Core, on: &str) -> Result<crate::network::Peer, RpcError> {
    let m = core
        .lock()
        .machines
        .iter()
        .find(|m| m.name == on || m.id == on)
        .filter(|m| m.is_network() && on != core.info.name && on != core.info.id)
        .cloned()
        .ok_or_else(|| RpcError::new("denied", "streams require a Herdr Network machine", "hc machine ls"))?;
    let line = route::line(core, &m).await?;
    let peer = line
        .network_peer
        .as_ref()
        .filter(|p| Some(p.remote_id()) == crate::network::peer_key(&m.target) && p.trusted())
        .ok_or_else(|| RpcError::new("denied", "network access lost", ""))?;
    if peer.session.is_none() {
        return Err(RpcError::new(
            "needs_update",
            format!("update the remote Core on {on} for network streams"),
            "hc update",
        ));
    }
    Ok(peer.clone())
}
