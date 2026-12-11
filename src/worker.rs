//! Media worker: one thread, one UDP port, many WebRTC sessions.
//!
//! Each worker owns its sessions' `str0m::Rtc` instances outright, so the hot path has
//! no locks. Incoming RTP is forwarded in "RTP mode" (no depacketize/repacketize): the
//! payload is shared via `Arc` between all subscribers, only the header is rewritten
//! (payload type, sequence number, SSRC) for each receiver. Subscribers on other workers
//! get packets in batches over a channel, flushed once per event-loop turn.

use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;
use str0m::change::{SdpAnswer, SdpOffer, SdpPendingOffer};
use str0m::format::PayloadParams;
use str0m::media::{Direction, KeyframeRequestKind, MediaKind, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::rtp::{ExtensionValues, RtpPacket, RtpWrite};
use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

use crate::error::ApiError;
use crate::hub::*;

/// First outgoing sequence number for a forwarded stream. Low, so the SRTP rollover
/// counter starts at 0 on the receiver; leaves room for packets that arrive reordered.
const SEQ_START: i64 = 1_000;
/// Minimum gap between keyframe requests sent to one publisher track.
const KEYFRAME_THROTTLE: Duration = Duration::from_millis(250);
const HOUSEKEEPING: Duration = Duration::from_secs(1);
/// Max datagrams / messages handled per wake-up before servicing timers.
const BATCH: usize = 256;

struct Published {
    name: String,
    kind: MediaKind,
    subs: Vec<SubTarget>,
    /// Last seen (pt -> params) of the publisher, to avoid a codec lookup per packet.
    params_cache: Option<(Pt, PayloadParams)>,
    last_keyframe_req: Option<Instant>,
}

struct Pull {
    name: String,
    src_session: String,
    src_worker: usize,
    src_key: SessionKey,
    src_mid: Mid,
    /// False until the client answered the offer that created this transceiver.
    active: bool,
    // Header rewrite state.
    src_ssrc: Option<u32>,
    seq_offset: i64,
    last_out: i64,
    pt_cache: Option<(Pt, Pt)>,
}

struct Client {
    key: SessionKey,
    id: String,
    rtc: Rtc,
    pending: Option<SdpPendingOffer>,
    pending_mids: Vec<Mid>,
    published: FxHashMap<Mid, Published>,
    pub_by_name: FxHashMap<String, Mid>,
    pulls: FxHashMap<Mid, Pull>,
    ssrc_mid: FxHashMap<u32, Mid>,
    addrs: Vec<SocketAddr>,
    next_timeout: Instant,
    created: Instant,
    ever_connected: bool,
    disconnected_since: Option<Instant>,
}

/// Everything a client's event handling may touch besides the client itself.
struct Ctx {
    idx: usize,
    hub: Arc<Hub>,
    socket: Arc<UdpSocket>,
    local_fwd: Vec<Fwd>,
    outbox: Vec<Vec<Fwd>>,
    local_kf: Vec<(SessionKey, Mid)>,
    dirty: Vec<SessionKey>,
    next_deadline: Instant,
}

pub struct WorkerConfig {
    pub idx: usize,
    pub hub: Arc<Hub>,
    pub socket: std::net::UdpSocket,
    pub port: u16,
    pub public_ips: Vec<IpAddr>,
    pub session_timeout: Duration,
}

pub fn spawn(cfg: WorkerConfig, rx: mpsc::UnboundedReceiver<WorkerMsg>) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name(format!("sfu-worker-{}", cfg.idx))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("worker runtime");
            rt.block_on(run(cfg, rx));
        })?;
    Ok(())
}

struct Worker {
    ctx: Ctx,
    clients: FxHashMap<SessionKey, Client>,
    by_addr: FxHashMap<SocketAddr, SessionKey>,
    local_v4: Option<SocketAddr>,
    local_v6: Option<SocketAddr>,
    candidates: Vec<SocketAddr>,
    session_timeout: Duration,
}

async fn run(cfg: WorkerConfig, mut rx: mpsc::UnboundedReceiver<WorkerMsg>) {
    let socket = Arc::new(UdpSocket::from_std(cfg.socket).expect("tokio udp socket"));
    let workers = cfg.hub.workers.len();
    let candidates: Vec<SocketAddr> = cfg
        .public_ips
        .iter()
        .map(|ip| SocketAddr::new(*ip, cfg.port))
        .collect();
    let now = Instant::now();
    let mut w = Worker {
        ctx: Ctx {
            idx: cfg.idx,
            hub: cfg.hub,
            socket: socket.clone(),
            local_fwd: Vec::with_capacity(1024),
            outbox: (0..workers).map(|_| Vec::new()).collect(),
            local_kf: Vec::new(),
            dirty: Vec::new(),
            next_deadline: now + HOUSEKEEPING,
        },
        clients: FxHashMap::default(),
        by_addr: FxHashMap::default(),
        local_v4: candidates.iter().find(|a| a.is_ipv4()).copied(),
        local_v6: candidates.iter().find(|a| a.is_ipv6()).copied(),
        candidates,
        session_timeout: cfg.session_timeout,
    };

    tracing::info!(
        worker = cfg.idx,
        "media worker on udp port {} (announcing {:?})",
        cfg.port,
        w.candidates
    );

    let mut buf = vec![0u8; 2048];
    let mut next_housekeeping = now + HOUSEKEEPING;

    enum Wake {
        Udp(std::io::Result<(usize, SocketAddr)>),
        Msg(Option<WorkerMsg>),
        Timer,
    }

    loop {
        let deadline = w.ctx.next_deadline.min(next_housekeeping);
        let wake = tokio::select! {
            biased;
            r = socket.recv_from(&mut buf) => Wake::Udp(r),
            m = rx.recv() => Wake::Msg(m),
            _ = tokio::time::sleep_until(deadline.into()) => Wake::Timer,
        };

        match wake {
            Wake::Udp(Ok((n, src))) => {
                let now = Instant::now();
                w.on_datagram(&buf[..n], src, now);
                // Drain whatever else is already queued in the socket.
                for _ in 0..BATCH {
                    match socket.try_recv_from(&mut buf) {
                        Ok((n, src)) => w.on_datagram(&buf[..n], src, now),
                        Err(_) => break,
                    }
                }
            }
            Wake::Udp(Err(e)) => {
                // Windows reports ICMP port unreachable as a recv error; ignore.
                tracing::trace!("udp recv: {e}");
            }
            Wake::Msg(None) => return,
            Wake::Msg(Some(m)) => {
                w.on_msg(m);
                for _ in 0..BATCH {
                    match rx.try_recv() {
                        Ok(m) => w.on_msg(m),
                        Err(_) => break,
                    }
                }
            }
            Wake::Timer => {}
        }

        let now = Instant::now();
        w.drive(now);
        if now >= next_housekeeping {
            w.housekeeping(now);
            next_housekeeping = now + HOUSEKEEPING;
        }
    }
}

impl Worker {
    fn local_for(&self, src: SocketAddr) -> SocketAddr {
        let pick = if src.is_ipv4() {
            self.local_v4.or(self.local_v6)
        } else {
            self.local_v6.or(self.local_v4)
        };
        pick.unwrap_or(self.candidates[0])
    }

    fn on_datagram(&mut self, data: &[u8], src: SocketAddr, now: Instant) {
        if data.is_empty() {
            return;
        }
        let Ok(contents) = data.try_into() else {
            return;
        };
        let input = Input::Receive(
            now,
            Receive {
                proto: Protocol::Udp,
                source: src,
                destination: self.local_for(src),
                contents,
            },
        );

        // RFC 7983: first byte 0..=3 is STUN. Those may (re)bind an address to a session.
        let is_stun = data[0] < 4;
        let mut key = self.by_addr.get(&src).copied();
        if is_stun {
            let mapped_ok = key
                .and_then(|k| self.clients.get(&k))
                .is_some_and(|c| c.rtc.accepts(&input));
            if !mapped_ok {
                key = self
                    .clients
                    .values()
                    .find(|c| c.rtc.accepts(&input))
                    .map(|c| c.key);
                if let Some(k) = key {
                    self.by_addr.insert(src, k);
                    if let Some(c) = self.clients.get_mut(&k) {
                        if !c.addrs.contains(&src) {
                            c.addrs.push(src);
                        }
                    }
                }
            }
        }
        let Some(key) = key else { return };
        let Some(c) = self.clients.get_mut(&key) else {
            self.by_addr.remove(&src);
            return;
        };
        if let Err(e) = c.rtc.handle_input(input) {
            tracing::debug!(session = %c.id, "input error: {e}");
        }
        poll_client(c, &mut self.ctx);
    }

    /// Fire due timers, deliver locally forwarded packets, poll touched sessions, flush outboxes.
    fn drive(&mut self, now: Instant) {
        loop {
            if now >= self.ctx.next_deadline {
                let mut next = now + HOUSEKEEPING;
                for c in self.clients.values_mut() {
                    if c.next_timeout <= now {
                        let _ = c.rtc.handle_input(Input::Timeout(now));
                        poll_client(c, &mut self.ctx);
                    }
                    next = next.min(c.next_timeout);
                }
                self.ctx.next_deadline = next;
            }

            let fwds = std::mem::take(&mut self.ctx.local_fwd);
            for f in &fwds {
                if let Some(c) = self.clients.get_mut(&f.dst) {
                    if deliver(c, f) {
                        mark_dirty(&mut self.ctx.dirty, f.dst);
                    }
                }
            }
            // Keep the allocation.
            let mut fwds = fwds;
            fwds.clear();
            if self.ctx.local_fwd.is_empty() {
                self.ctx.local_fwd = fwds;
            }

            for (key, mid) in std::mem::take(&mut self.ctx.local_kf) {
                if let Some(c) = self.clients.get_mut(&key) {
                    request_keyframe(c, mid, now);
                    mark_dirty(&mut self.ctx.dirty, key);
                }
            }

            let dirty = std::mem::take(&mut self.ctx.dirty);
            for key in &dirty {
                if let Some(c) = self.clients.get_mut(key) {
                    poll_client(c, &mut self.ctx);
                }
            }

            if self.ctx.local_fwd.is_empty()
                && self.ctx.local_kf.is_empty()
                && self.ctx.dirty.is_empty()
            {
                break;
            }
        }

        for (w, out) in self.ctx.outbox.iter_mut().enumerate() {
            if !out.is_empty() {
                let batch = std::mem::replace(out, Vec::with_capacity(out.capacity()));
                self.ctx.hub.send(w, WorkerMsg::Media(batch));
            }
        }
    }

    fn housekeeping(&mut self, now: Instant) {
        let timeout = self.session_timeout;
        let dead: Vec<SessionKey> = self
            .clients
            .values()
            .filter(|c| {
                !c.rtc.is_alive()
                    || (!c.ever_connected && now.duration_since(c.created) > timeout * 2)
                    || c
                        .disconnected_since
                        .is_some_and(|t| now.duration_since(t) > timeout)
            })
            .map(|c| c.key)
            .collect();
        for key in dead {
            self.remove_client(key);
        }
    }

    fn remove_client(&mut self, key: SessionKey) {
        let Some(mut c) = self.clients.remove(&key) else {
            return;
        };
        tracing::info!(worker = self.ctx.idx, session = %c.id, "session closed");
        c.rtc.disconnect();
        for (mid, p) in c.pulls.drain() {
            unsubscribe(&mut self.ctx, &p, key, mid);
        }
        for a in &c.addrs {
            if self.by_addr.get(a) == Some(&key) {
                self.by_addr.remove(a);
            }
        }
        self.ctx.hub.sessions.remove(&c.id);
        self.ctx.hub.load[self.ctx.idx].fetch_sub(1, Ordering::Relaxed);
    }

    fn on_msg(&mut self, msg: WorkerMsg) {
        let now = Instant::now();
        match msg {
            WorkerMsg::Media(batch) => {
                for f in &batch {
                    if let Some(c) = self.clients.get_mut(&f.dst) {
                        if deliver(c, f) {
                            mark_dirty(&mut self.ctx.dirty, f.dst);
                        }
                    }
                }
            }
            WorkerMsg::Subscribe { src, src_mid, sub } => {
                if let Some(c) = self.clients.get_mut(&src) {
                    if let Some(t) = c.published.get_mut(&src_mid) {
                        if !t.subs.contains(&sub) {
                            t.subs.push(sub);
                        }
                        request_keyframe(c, src_mid, now);
                        mark_dirty(&mut self.ctx.dirty, src);
                    }
                }
            }
            WorkerMsg::Unsubscribe { src, src_mid, sub } => {
                if let Some(t) = self
                    .clients
                    .get_mut(&src)
                    .and_then(|c| c.published.get_mut(&src_mid))
                {
                    t.subs.retain(|s| *s != sub);
                }
            }
            WorkerMsg::Keyframe { src, src_mid } => {
                if let Some(c) = self.clients.get_mut(&src) {
                    request_keyframe(c, src_mid, now);
                    mark_dirty(&mut self.ctx.dirty, src);
                }
            }
            WorkerMsg::Api(cmd) => self.on_api(cmd, now),
        }
    }

    fn on_api(&mut self, cmd: ApiCmd, now: Instant) {
        match cmd {
            ApiCmd::Create { key, id, reply } => {
                let _ = reply.send(self.create(key, id, now));
            }
            ApiCmd::Offer {
                key,
                offer,
                locals,
                remotes,
                reply,
            } => {
                let r = self.offer(key, offer, locals, remotes);
                let _ = reply.send(r);
            }
            ApiCmd::Pull {
                key,
                remotes,
                reply,
            } => {
                let r = self.pull(key, remotes);
                let _ = reply.send(r);
            }
            ApiCmd::Lookup { key, names, reply } => {
                let r = match self.clients.get(&key) {
                    Some(c) => Ok(names
                        .iter()
                        .map(|n| {
                            let mid = *c.pub_by_name.get(n)?;
                            Some((mid, c.published.get(&mid)?.kind))
                        })
                        .collect()),
                    None => Err(ApiError::not_found("session not found")),
                };
                let _ = reply.send(r);
            }
            ApiCmd::Renegotiate {
                key,
                kind,
                sdp,
                reply,
            } => {
                let r = self.renegotiate(key, &kind, &sdp, now);
                let _ = reply.send(r);
            }
            ApiCmd::Close {
                key,
                mids,
                offer,
                force,
                reply,
            } => {
                let r = self.close(key, mids, offer, force);
                let _ = reply.send(r);
            }
            ApiCmd::Get { key, reply } => {
                let r = match self.clients.get(&key) {
                    Some(c) => Ok(track_list(c)),
                    None => Err(ApiError::not_found("session not found")),
                };
                let _ = reply.send(r);
            }
        }
    }

    fn create(&mut self, key: SessionKey, id: String, now: Instant) -> Result<(), ApiError> {
        let mut rtc = Rtc::builder()
            .set_ice_lite(true)
            .set_rtp_mode(true)
            .clear_codecs()
            .enable_opus(true, false)
            .enable_vp8(true)
            .enable_h264(true)
            .enable_vp9(true)
            .enable_av1(true)
            .build(now);
        for addr in &self.candidates {
            match Candidate::host(*addr, "udp") {
                Ok(c) => {
                    rtc.add_local_candidate(c);
                }
                Err(e) => tracing::warn!("bad host candidate {addr}: {e}"),
            }
        }
        self.clients.insert(
            key,
            Client {
                key,
                id,
                rtc,
                pending: None,
                pending_mids: Vec::new(),
                published: FxHashMap::default(),
                pub_by_name: FxHashMap::default(),
                pulls: FxHashMap::default(),
                ssrc_mid: FxHashMap::default(),
                addrs: Vec::new(),
                next_timeout: now,
                created: now,
                ever_connected: false,
                disconnected_since: None,
            },
        );
        self.ctx.hub.load[self.ctx.idx].fetch_add(1, Ordering::Relaxed);
        mark_dirty(&mut self.ctx.dirty, key);
        Ok(())
    }

    fn offer(
        &mut self,
        key: SessionKey,
        offer: SdpOffer,
        locals: Vec<(String, String)>,
        remotes: Vec<PullReq>,
    ) -> Result<OfferResult, ApiError> {
        let ctx = &mut self.ctx;
        let c = self
            .clients
            .get_mut(&key)
            .ok_or_else(|| ApiError::not_found("session not found"))?;

        // A client offer invalidates any server offer still waiting for its answer.
        drop_pending(c, ctx);

        let answer = c
            .rtc
            .sdp_api()
            .accept_offer(offer)
            .map_err(|e| ApiError::bad_request(format!("invalid offer: {e}")))?;

        let mut tracks = Vec::with_capacity(locals.len() + remotes.len());
        for (mid_s, name) in locals {
            let mid = Mid::from(mid_s.as_str());
            let Some(media) = c.rtc.media(mid) else {
                tracks.push(Err((
                    name,
                    ApiError::bad_request(format!("mid {mid_s} is not in the offer")),
                )));
                continue;
            };
            let kind = media.kind();
            // Re-publishing a name replaces the previous track of that name.
            if let Some(old) = c.pub_by_name.insert(name.clone(), mid) {
                if old != mid {
                    c.published.remove(&old);
                }
            }
            let subs = c
                .published
                .remove(&mid)
                .map(|p| p.subs)
                .unwrap_or_default();
            c.published.insert(
                mid,
                Published {
                    name: name.clone(),
                    kind,
                    subs,
                    params_cache: None,
                    last_keyframe_req: None,
                },
            );
            tracks.push(Ok(TrackOut {
                location: "local",
                mid: mid_s,
                track_name: name,
                session_id: None,
                status: "active",
            }));
        }

        for r in remotes {
            let Some(mid) = r.mid else { continue };
            if c.rtc.media(mid).is_none() {
                tracks.push(Err((
                    r.track_name,
                    ApiError::bad_request(format!("mid {mid} is not in the offer")),
                )));
                continue;
            }
            if let Some(old) = c.pulls.remove(&mid) {
                unsubscribe(ctx, &old, key, mid);
            }
            tracks.push(Ok(add_pull(ctx, c, mid, &r, true)));
        }

        mark_dirty(&mut ctx.dirty, key);
        Ok(OfferResult {
            answer: answer.to_sdp_string(),
            tracks,
        })
    }

    fn pull(&mut self, key: SessionKey, remotes: Vec<PullReq>) -> Result<PullResult, ApiError> {
        let ctx = &mut self.ctx;
        let c = self
            .clients
            .get_mut(&key)
            .ok_or_else(|| ApiError::not_found("session not found"))?;
        drop_pending(c, ctx);

        let mut api = c.rtc.sdp_api();
        let mids: Vec<Mid> = remotes
            .iter()
            .map(|r| {
                api.add_media(
                    r.kind,
                    Direction::SendOnly,
                    Some(r.src_session.clone()),
                    Some(r.track_name.clone()),
                    None,
                )
            })
            .collect();
        let (offer, pending) = api
            .apply()
            .ok_or_else(|| ApiError::internal("no changes to negotiate"))?;
        c.pending = Some(pending);
        c.pending_mids = mids.clone();
        for (r, mid) in remotes.iter().zip(&mids) {
            add_pull(ctx, c, *mid, r, false);
        }
        Ok(PullResult {
            offer: offer.to_sdp_string(),
            mids,
        })
    }

    fn renegotiate(
        &mut self,
        key: SessionKey,
        kind: &str,
        sdp: &str,
        now: Instant,
    ) -> Result<Option<String>, ApiError> {
        let ctx = &mut self.ctx;
        let c = self
            .clients
            .get_mut(&key)
            .ok_or_else(|| ApiError::not_found("session not found"))?;
        mark_dirty(&mut ctx.dirty, key);
        match kind {
            "answer" => {
                let answer = SdpAnswer::from_sdp_string(sdp)
                    .map_err(|e| ApiError::bad_request(format!("invalid answer: {e}")))?;
                let pending = c
                    .pending
                    .take()
                    .ok_or_else(|| ApiError::bad_request("no offer is waiting for an answer"))?;
                if let Err(e) = c.rtc.sdp_api().accept_answer(pending, answer) {
                    drop_pending(c, ctx);
                    return Err(ApiError::bad_request(format!("answer rejected: {e}")));
                }
                for mid in std::mem::take(&mut c.pending_mids) {
                    if let Some(p) = c.pulls.get_mut(&mid) {
                        p.active = true;
                        let (w, src, src_mid) = (p.src_worker, p.src_key, p.src_mid);
                        send_keyframe(ctx, w, src, src_mid);
                    }
                }
                let _ = now;
                Ok(None)
            }
            "offer" => {
                let offer = SdpOffer::from_sdp_string(sdp)
                    .map_err(|e| ApiError::bad_request(format!("invalid offer: {e}")))?;
                drop_pending(c, ctx);
                let answer = c
                    .rtc
                    .sdp_api()
                    .accept_offer(offer)
                    .map_err(|e| ApiError::bad_request(format!("invalid offer: {e}")))?;
                Ok(Some(answer.to_sdp_string()))
            }
            other => Err(ApiError::bad_request(format!(
                "sessionDescription.type must be answer or offer, got {other:?}"
            ))),
        }
    }

    fn close(
        &mut self,
        key: SessionKey,
        mids: Vec<String>,
        offer: Option<SdpOffer>,
        force: bool,
    ) -> Result<CloseResult, ApiError> {
        let ctx = &mut self.ctx;
        let c = self
            .clients
            .get_mut(&key)
            .ok_or_else(|| ApiError::not_found("session not found"))?;
        mark_dirty(&mut ctx.dirty, key);

        let parsed: Vec<Mid> = mids.iter().map(|m| Mid::from(m.as_str())).collect();
        for mid in &parsed {
            if let Some(p) = c.published.remove(mid) {
                if c.pub_by_name.get(&p.name) == Some(mid) {
                    c.pub_by_name.remove(&p.name);
                }
            }
            if let Some(p) = c.pulls.remove(mid) {
                unsubscribe(ctx, &p, key, *mid);
            }
            c.pending_mids.retain(|m| m != mid);
        }

        let sdp = if let Some(offer) = offer {
            drop_pending(c, ctx);
            let answer = c
                .rtc
                .sdp_api()
                .accept_offer(offer)
                .map_err(|e| ApiError::bad_request(format!("invalid offer: {e}")))?;
            Some(("answer", answer.to_sdp_string()))
        } else if !force {
            drop_pending(c, ctx);
            let mut api = c.rtc.sdp_api();
            for mid in &parsed {
                api.set_direction(*mid, Direction::Inactive);
            }
            match api.apply() {
                Some((offer, pending)) => {
                    c.pending = Some(pending);
                    Some(("offer", offer.to_sdp_string()))
                }
                None => None,
            }
        } else {
            None
        };
        Ok(CloseResult { sdp, mids })
    }
}

fn mark_dirty(dirty: &mut Vec<SessionKey>, key: SessionKey) {
    if !dirty.contains(&key) {
        dirty.push(key);
    }
}

fn track_list(c: &Client) -> Vec<TrackOut> {
    let mut out: Vec<TrackOut> = c
        .published
        .iter()
        .map(|(mid, p)| TrackOut {
            location: "local",
            mid: mid.to_string(),
            track_name: p.name.clone(),
            session_id: None,
            status: "active",
        })
        .chain(c.pulls.iter().map(|(mid, p)| TrackOut {
            location: "remote",
            mid: mid.to_string(),
            track_name: p.name.clone(),
            session_id: Some(p.src_session.clone()),
            status: if p.active { "active" } else { "waiting" },
        }))
        .collect();
    out.sort_by(|a, b| a.mid.cmp(&b.mid));
    out
}

fn add_pull(ctx: &mut Ctx, c: &mut Client, mid: Mid, r: &PullReq, active: bool) -> TrackOut {
    c.pulls.insert(
        mid,
        Pull {
            name: r.track_name.clone(),
            src_session: r.src_session.clone(),
            src_worker: r.src_worker,
            src_key: r.src_key,
            src_mid: r.src_mid,
            active,
            src_ssrc: None,
            seq_offset: 0,
            last_out: SEQ_START - 1,
            pt_cache: None,
        },
    );
    let sub = SubTarget {
        worker: ctx.idx,
        key: c.key,
        mid,
    };
    ctx.hub.send(
        r.src_worker,
        WorkerMsg::Subscribe {
            src: r.src_key,
            src_mid: r.src_mid,
            sub,
        },
    );
    TrackOut {
        location: "remote",
        mid: mid.to_string(),
        track_name: r.track_name.clone(),
        session_id: Some(r.src_session.clone()),
        status: if active { "active" } else { "waiting" },
    }
}

fn unsubscribe(ctx: &mut Ctx, p: &Pull, key: SessionKey, mid: Mid) {
    ctx.hub.send(
        p.src_worker,
        WorkerMsg::Unsubscribe {
            src: p.src_key,
            src_mid: p.src_mid,
            sub: SubTarget {
                worker: ctx.idx,
                key,
                mid,
            },
        },
    );
}

/// Forget a server offer that will never be answered (and the pulls it would have created).
fn drop_pending(c: &mut Client, ctx: &mut Ctx) {
    c.pending = None;
    for mid in std::mem::take(&mut c.pending_mids) {
        if let Some(p) = c.pulls.remove(&mid) {
            unsubscribe(ctx, &p, c.key, mid);
        }
    }
}

fn send_keyframe(ctx: &mut Ctx, worker: usize, src: SessionKey, src_mid: Mid) {
    if worker == ctx.idx {
        ctx.local_kf.push((src, src_mid));
    } else {
        ctx.hub.send(worker, WorkerMsg::Keyframe { src, src_mid });
    }
}

fn request_keyframe(c: &mut Client, mid: Mid, now: Instant) {
    let Some(t) = c.published.get_mut(&mid) else {
        return;
    };
    if t.kind != MediaKind::Video {
        return;
    }
    if t
        .last_keyframe_req
        .is_some_and(|last| now.duration_since(last) < KEYFRAME_THROTTLE)
    {
        return;
    }
    t.last_keyframe_req = Some(now);
    if let Some(rx) = c.rtc.direct_api().stream_rx_by_mid(mid, None) {
        rx.request_keyframe(KeyframeRequestKind::Pli);
    }
}

/// Drain everything str0m wants to do for this session.
fn poll_client(c: &mut Client, ctx: &mut Ctx) {
    loop {
        match c.rtc.poll_output() {
            Ok(Output::Timeout(t)) => {
                c.next_timeout = t;
                if t < ctx.next_deadline {
                    ctx.next_deadline = t;
                }
                return;
            }
            Ok(Output::Transmit(t)) => {
                // Non-blocking; on a full socket buffer the packet is dropped like any UDP loss.
                let _ = ctx.socket.try_send_to(&t.contents, t.destination);
            }
            Ok(Output::Event(e)) => on_event(c, ctx, e),
            Err(e) => {
                tracing::debug!(session = %c.id, "poll error: {e}");
                c.rtc.disconnect();
                c.next_timeout = Instant::now() + HOUSEKEEPING;
                return;
            }
        }
    }
}

fn on_event(c: &mut Client, ctx: &mut Ctx, e: Event) {
    match e {
        Event::RtpPacket(p) => forward(c, ctx, p),
        Event::KeyframeRequest(req) => {
            if let Some(p) = c.pulls.get(&req.mid) {
                let (w, src, src_mid) = (p.src_worker, p.src_key, p.src_mid);
                send_keyframe(ctx, w, src, src_mid);
            }
        }
        Event::IceConnectionStateChange(s) => {
            tracing::debug!(session = %c.id, "ice {s:?}");
            match s {
                IceConnectionState::Connected | IceConnectionState::Completed => {
                    c.ever_connected = true;
                    c.disconnected_since = None;
                }
                IceConnectionState::Disconnected => {
                    c.disconnected_since.get_or_insert_with(Instant::now);
                }
                _ => {}
            }
        }
        Event::Connected => tracing::debug!(session = %c.id, "dtls connected"),
        _ => {}
    }
}

/// Hot path: fan one incoming RTP packet out to every subscriber of its track.
fn forward(c: &mut Client, ctx: &mut Ctx, p: RtpPacket) {
    let ssrc = *p.header.ssrc;
    let mid = match c.ssrc_mid.get(&ssrc) {
        Some(m) => *m,
        None => {
            let Some(m) = c
                .rtc
                .direct_api()
                .stream_rx(&p.header.ssrc)
                .map(|s| s.mid())
            else {
                return;
            };
            c.ssrc_mid.insert(ssrc, m);
            m
        }
    };
    let Some(track) = c.published.get_mut(&mid) else {
        return;
    };
    if track.subs.is_empty() {
        return;
    }
    let pt = p.header.payload_type;
    let params = match track.params_cache {
        Some((cached, params)) if cached == pt => params,
        _ => {
            let Some(params) = c
                .rtc
                .codec_config()
                .params()
                .iter()
                .find(|x| x.pt() == pt)
                .copied()
            else {
                return;
            };
            track.params_cache = Some((pt, params));
            params
        }
    };

    let src_ext = &p.header.ext_vals;
    let ext = ExtensionValues {
        audio_level: src_ext.audio_level,
        voice_activity: src_ext.voice_activity,
        video_orientation: src_ext.video_orientation,
        ..Default::default()
    };
    let pkt = Arc::new(Pkt {
        params,
        ssrc,
        seq: *p.seq_no,
        time: p.header.timestamp,
        marker: p.header.marker,
        ext,
        payload: p.payload,
        arrival: p.timestamp,
        video: track.kind == MediaKind::Video,
    });

    for sub in &track.subs {
        let f = Fwd {
            dst: sub.key,
            dst_mid: sub.mid,
            pkt: pkt.clone(),
        };
        if sub.worker == ctx.idx {
            ctx.local_fwd.push(f);
        } else {
            ctx.outbox[sub.worker].push(f);
        }
    }
}

/// Write a forwarded packet into a subscriber session. Returns true if something was queued.
fn deliver(c: &mut Client, f: &Fwd) -> bool {
    let Some(pull) = c.pulls.get_mut(&f.dst_mid) else {
        return false;
    };
    if !pull.active {
        return false;
    }
    let pkt = &*f.pkt;

    let src_pt = pkt.params.pt();
    let dst_pt = match pull.pt_cache {
        Some((s, d)) if s == src_pt => d,
        _ => {
            let Some(d) = c.rtc.codec_config().match_params(pkt.params).map(|p| p.pt()) else {
                return false;
            };
            pull.pt_cache = Some((src_pt, d));
            d
        }
    };

    // Rebase sequence numbers so each receiver sees a fresh, gap-free stream that starts low.
    if pull.src_ssrc != Some(pkt.ssrc) {
        pull.seq_offset = pull.last_out + 1 - pkt.seq as i64;
        pull.src_ssrc = Some(pkt.ssrc);
    }
    let out = pkt.seq as i64 + pull.seq_offset;
    if out < 1 {
        return false;
    }
    if out > pull.last_out {
        pull.last_out = out;
    }

    let mut api = c.rtc.direct_api();
    let Some(tx) = api.stream_tx_by_mid(f.dst_mid, None) else {
        return false;
    };
    tx.write_rtp(
        RtpWrite::new(dst_pt, (out as u64).into(), pkt.time, pkt.arrival, pkt.payload.clone())
            .marker(pkt.marker)
            .ext_vals(pkt.ext.clone())
            .nackable(pkt.video),
    );
    true
}
