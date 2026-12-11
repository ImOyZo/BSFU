//! Shared state between the HTTP API and the media workers, plus the messages they exchange.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use str0m::change::SdpOffer;
use str0m::format::PayloadParams;
use str0m::media::{MediaKind, Mid};
use str0m::rtp::ExtensionValues;
use tokio::sync::{mpsc, oneshot};

use crate::error::ApiError;

/// Internal numeric session id (cheap to hash on the hot path).
pub type SessionKey = u64;

#[derive(Clone, Copy, Debug)]
pub struct SessionLoc {
    pub worker: usize,
    pub key: SessionKey,
}

pub struct Hub {
    pub workers: Vec<mpsc::UnboundedSender<WorkerMsg>>,
    /// Number of live sessions per worker (for load balancing).
    pub load: Vec<AtomicUsize>,
    /// Public session id -> location.
    pub sessions: DashMap<String, SessionLoc>,
    next_key: AtomicU64,
}

impl Hub {
    pub fn new(workers: usize) -> (Arc<Hub>, Vec<mpsc::UnboundedReceiver<WorkerMsg>>) {
        let (txs, rxs): (Vec<_>, Vec<_>) = (0..workers).map(|_| mpsc::unbounded_channel()).unzip();
        let hub = Hub {
            workers: txs,
            load: (0..workers).map(|_| AtomicUsize::new(0)).collect(),
            sessions: DashMap::new(),
            next_key: AtomicU64::new(1),
        };
        (Arc::new(hub), rxs)
    }

    pub fn next_key(&self) -> SessionKey {
        self.next_key.fetch_add(1, Ordering::Relaxed)
    }

    /// Least loaded worker.
    pub fn pick_worker(&self) -> usize {
        self.load
            .iter()
            .enumerate()
            .min_by_key(|(_, l)| l.load(Ordering::Relaxed))
            .map(|(i, _)| i)
            .unwrap_or(0)
    }

    pub fn send(&self, worker: usize, msg: WorkerMsg) {
        // A closed channel only happens on shutdown.
        let _ = self.workers[worker].send(msg);
    }

    pub fn locate(&self, session_id: &str) -> Option<SessionLoc> {
        self.sessions.get(session_id).map(|e| *e)
    }
}

/// Where a pulled copy of a track goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubTarget {
    pub worker: usize,
    pub key: SessionKey,
    pub mid: Mid,
}

/// One received RTP packet, shared (refcounted) by every subscriber it is forwarded to.
pub struct Pkt {
    pub params: PayloadParams,
    pub ssrc: u32,
    pub seq: u64,
    pub time: u32,
    pub marker: bool,
    pub ext: ExtensionValues,
    pub payload: Arc<[u8]>,
    pub arrival: Instant,
    pub video: bool,
}

pub struct Fwd {
    pub dst: SessionKey,
    pub dst_mid: Mid,
    pub pkt: Arc<Pkt>,
}

/// A track to pull, already resolved to where its source lives.
#[derive(Clone, Debug)]
pub struct PullReq {
    pub src_worker: usize,
    pub src_key: SessionKey,
    pub src_session: String,
    pub track_name: String,
    pub src_mid: Mid,
    pub kind: MediaKind,
    /// Set when the client offered the receiving transceiver itself.
    pub mid: Option<Mid>,
}

#[derive(Clone, Debug)]
pub struct TrackOut {
    pub location: &'static str,
    pub mid: String,
    pub track_name: String,
    pub session_id: Option<String>,
    pub status: &'static str,
}

pub struct OfferResult {
    pub answer: String,
    pub tracks: Vec<Result<TrackOut, (String, ApiError)>>,
}

pub struct PullResult {
    pub offer: String,
    pub mids: Vec<Mid>,
}

pub struct CloseResult {
    pub sdp: Option<(&'static str, String)>,
    pub mids: Vec<String>,
}

pub type Reply<T> = oneshot::Sender<Result<T, ApiError>>;

pub enum ApiCmd {
    Create {
        key: SessionKey,
        id: String,
        reply: Reply<()>,
    },
    /// Client offer: push local tracks (and/or pull into transceivers the client offered).
    Offer {
        key: SessionKey,
        offer: SdpOffer,
        locals: Vec<(String, String)>,
        remotes: Vec<PullReq>,
        reply: Reply<OfferResult>,
    },
    /// Server offer: pull remote tracks into new transceivers.
    Pull {
        key: SessionKey,
        remotes: Vec<PullReq>,
        reply: Reply<PullResult>,
    },
    /// Find published tracks by name.
    Lookup {
        key: SessionKey,
        names: Vec<String>,
        reply: Reply<Vec<Option<(Mid, MediaKind)>>>,
    },
    Renegotiate {
        key: SessionKey,
        kind: String,
        sdp: String,
        reply: Reply<Option<String>>,
    },
    Close {
        key: SessionKey,
        mids: Vec<String>,
        offer: Option<SdpOffer>,
        force: bool,
        reply: Reply<CloseResult>,
    },
    Get {
        key: SessionKey,
        reply: Reply<Vec<TrackOut>>,
    },
}

pub enum WorkerMsg {
    Api(ApiCmd),
    /// Packets from another worker for sessions on this one.
    Media(Vec<Fwd>),
    Subscribe {
        src: SessionKey,
        src_mid: Mid,
        sub: SubTarget,
    },
    Unsubscribe {
        src: SessionKey,
        src_mid: Mid,
        sub: SubTarget,
    },
    Keyframe {
        src: SessionKey,
        src_mid: Mid,
    },
}
