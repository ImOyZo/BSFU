//! HTTP API compatible with the Cloudflare Realtime SFU ("Calls") API:
//! <https://developers.cloudflare.com/realtime/sfu/https-api/>
//!
//! | Method | Path |
//! |---|---|
//! | POST | `/v1/apps/{appId}/sessions/new` |
//! | POST | `/v1/apps/{appId}/sessions/{sessionId}/tracks/new` |
//! | PUT  | `/v1/apps/{appId}/sessions/{sessionId}/renegotiate` |
//! | PUT  | `/v1/apps/{appId}/sessions/{sessionId}/tracks/close` |
//! | GET  | `/v1/apps/{appId}/sessions/{sessionId}` |
//! | POST | `/v1/turn/keys/{keyId}/credentials/generate-ice-servers` |

use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use str0m::change::SdpOffer;
use tokio::sync::oneshot;

use crate::config::Config;
use crate::error::ApiError;
use crate::hub::*;

pub struct AppState {
    pub cfg: Config,
    pub hub: Arc<Hub>,
}

type St = State<Arc<AppState>>;
type ApiResult = Result<Json<Value>, ApiError>;

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/v1/apps/{app_id}/sessions/new", post(new_session))
        .route("/v1/apps/{app_id}/sessions/{sid}/tracks/new", post(tracks_new))
        .route("/v1/apps/{app_id}/sessions/{sid}/renegotiate", put(renegotiate))
        .route("/v1/apps/{app_id}/sessions/{sid}/tracks/close", put(tracks_close))
        .route("/v1/apps/{app_id}/sessions/{sid}", get(get_session))
        .route("/v1/apps/{app_id}/stats", get(stats))
        .route(
            "/v1/turn/keys/{key_id}/credentials/generate-ice-servers",
            post(turn_ice_servers),
        )
        .route(
            "/v1/turn/keys/{key_id}/credentials/generate",
            post(turn_generate),
        )
        .with_state(state)
}

// ---------- request bodies ----------

#[derive(Deserialize, Debug, Clone)]
struct SessionDescription {
    #[serde(rename = "type")]
    kind: String,
    sdp: String,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", default)]
struct NewSessionBody {
    session_description: Option<SessionDescription>,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", default)]
struct TrackReq {
    location: Option<String>,
    mid: Option<String>,
    track_name: Option<String>,
    session_id: Option<String>,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", default)]
struct TracksNewBody {
    session_description: Option<SessionDescription>,
    tracks: Vec<TrackReq>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct RenegotiateBody {
    session_description: SessionDescription,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", default)]
struct CloseTrack {
    mid: String,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", default)]
struct CloseBody {
    tracks: Vec<CloseTrack>,
    session_description: Option<SessionDescription>,
    force: bool,
}

fn parse_body<T: for<'de> Deserialize<'de> + Default>(body: &Bytes) -> Result<T, ApiError> {
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|e| ApiError::bad_request(format!("invalid JSON: {e}")))
}

fn parse_offer(sd: &SessionDescription) -> Result<SdpOffer, ApiError> {
    if sd.kind != "offer" {
        return Err(ApiError::bad_request(format!(
            "sessionDescription.type must be \"offer\", got {:?}",
            sd.kind
        )));
    }
    SdpOffer::from_sdp_string(&sd.sdp)
        .map_err(|e| ApiError::bad_request(format!("invalid offer SDP: {e}")))
}

// ---------- helpers ----------

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn bearer(headers: &HeaderMap) -> &[u8] {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")))
        .map(|t| t.trim().as_bytes())
        .unwrap_or(b"")
}

fn auth(st: &AppState, headers: &HeaderMap, app_id: &str) -> Result<(), ApiError> {
    let id_ok = ct_eq(app_id.as_bytes(), st.cfg.app_id.as_bytes());
    let token_ok = ct_eq(bearer(headers), st.cfg.app_token.as_bytes());
    if id_ok && token_ok {
        Ok(())
    } else {
        Err(ApiError::unauthorized())
    }
}

fn locate(st: &AppState, sid: &str) -> Result<SessionLoc, ApiError> {
    st.hub
        .locate(sid)
        .ok_or_else(|| ApiError::not_found(format!("session {sid} not found")))
}

async fn call<T>(
    hub: &Hub,
    worker: usize,
    make: impl FnOnce(Reply<T>) -> ApiCmd,
) -> Result<T, ApiError> {
    let (tx, rx) = oneshot::channel();
    hub.send(worker, WorkerMsg::Api(make(tx)));
    match tokio::time::timeout(Duration::from_secs(10), rx).await {
        Ok(Ok(r)) => r,
        _ => Err(ApiError::internal("media worker did not respond")),
    }
}

fn sd_json(kind: &str, sdp: String) -> Value {
    json!({ "type": kind, "sdp": sdp })
}

fn track_json(t: &TrackOut) -> Value {
    let mut m = Map::new();
    m.insert("location".into(), json!(t.location));
    m.insert("mid".into(), json!(t.mid));
    m.insert("trackName".into(), json!(t.track_name));
    if let Some(s) = &t.session_id {
        m.insert("sessionId".into(), json!(s));
    }
    Value::Object(m)
}

fn track_err(track_name: &str, session_id: Option<&str>, e: &ApiError) -> Value {
    let mut m = Map::new();
    m.insert("trackName".into(), json!(track_name));
    if let Some(s) = session_id {
        m.insert("sessionId".into(), json!(s));
    }
    m.insert("errorCode".into(), json!(e.code));
    m.insert("errorDescription".into(), json!(e.description));
    Value::Object(m)
}

// ---------- handlers ----------

/// POST /v1/apps/{appId}/sessions/new
async fn new_session(
    State(st): St,
    Path(app_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    auth(&st, &headers, &app_id)?;
    let body: NewSessionBody = parse_body(&body)?;
    let offer = body.session_description.as_ref().map(parse_offer).transpose()?;

    let key = st.hub.next_key();
    let worker = st.hub.pick_worker();
    let id = format!("{:032x}", rand::random::<u128>());
    call(&st.hub, worker, |reply| ApiCmd::Create {
        key,
        id: id.clone(),
        reply,
    })
    .await?;
    st.hub.sessions.insert(id.clone(), SessionLoc { worker, key });
    tracing::info!(worker, session = %id, "session created");

    let mut resp = json!({ "sessionId": id });
    if let Some(offer) = offer {
        let r = call(&st.hub, worker, |reply| ApiCmd::Offer {
            key,
            offer,
            locals: vec![],
            remotes: vec![],
            reply,
        })
        .await?;
        resp["sessionDescription"] = sd_json("answer", r.answer);
    }
    Ok(Json(resp))
}

/// POST /v1/apps/{appId}/sessions/{sessionId}/tracks/new
async fn tracks_new(
    State(st): St,
    Path((app_id, sid)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    auth(&st, &headers, &app_id)?;
    let loc = locate(&st, &sid)?;
    let body: TracksNewBody = parse_body(&body)?;
    let offer = body.session_description.as_ref().map(parse_offer).transpose()?;

    let n = body.tracks.len();
    let mut slots: Vec<Option<Value>> = vec![None; n];
    let mut locals: Vec<(String, String)> = Vec::new();
    let mut local_idx: Vec<usize> = Vec::new();
    let mut remotes: Vec<PullReq> = Vec::new();
    let mut remote_idx: Vec<usize> = Vec::new();

    for (i, t) in body.tracks.iter().enumerate() {
        let name = t.track_name.clone().unwrap_or_default();
        let is_remote = t.location.as_deref() == Some("remote");
        if name.is_empty() {
            let e = ApiError::bad_request("trackName is required");
            slots[i] = Some(track_err(&name, t.session_id.as_deref(), &e));
            continue;
        }
        if !is_remote {
            match (&offer, &t.mid) {
                (Some(_), Some(mid)) => {
                    locals.push((mid.clone(), name));
                    local_idx.push(i);
                }
                (None, _) => {
                    let e = ApiError::bad_request("local tracks need a sessionDescription offer");
                    slots[i] = Some(track_err(&name, None, &e));
                }
                (Some(_), None) => {
                    let e = ApiError::bad_request("local tracks need a mid");
                    slots[i] = Some(track_err(&name, None, &e));
                }
            }
            continue;
        }

        // Remote track: find its source session and the published track.
        let src_sid = t.session_id.clone().unwrap_or_default();
        let Some(src) = st.hub.locate(&src_sid) else {
            let e = ApiError::not_found(format!("session {src_sid} not found"));
            slots[i] = Some(track_err(&name, Some(&src_sid), &e));
            continue;
        };
        if offer.is_some() && t.mid.is_none() {
            let e = ApiError::bad_request(
                "remote tracks sent together with an offer need the mid of the receiving transceiver",
            );
            slots[i] = Some(track_err(&name, Some(&src_sid), &e));
            continue;
        }
        let found = call(&st.hub, src.worker, |reply| ApiCmd::Lookup {
            key: src.key,
            names: vec![name.clone()],
            reply,
        })
        .await
        .ok()
        .and_then(|mut v| v.pop().flatten());
        let Some((src_mid, kind)) = found else {
            let e = ApiError::not_found(format!("track {name} not found in session {src_sid}"));
            slots[i] = Some(track_err(&name, Some(&src_sid), &e));
            continue;
        };
        remotes.push(PullReq {
            src_worker: src.worker,
            src_key: src.key,
            src_session: src_sid,
            track_name: name,
            src_mid,
            kind,
            mid: t.mid.as_deref().map(Into::into),
        });
        remote_idx.push(i);
    }

    let mut resp = Map::new();
    if let Some(offer) = offer {
        let r = call(&st.hub, loc.worker, |reply| ApiCmd::Offer {
            key: loc.key,
            offer,
            locals,
            remotes: remotes.clone(),
            reply,
        })
        .await?;
        let order = local_idx.iter().chain(remote_idx.iter());
        for (i, t) in order.zip(r.tracks.iter()) {
            slots[*i] = Some(match t {
                Ok(t) => track_json(t),
                Err((name, e)) => track_err(name, None, e),
            });
        }
        resp.insert("requiresImmediateRenegotiation".into(), json!(false));
        resp.insert("sessionDescription".into(), sd_json("answer", r.answer));
    } else if !remotes.is_empty() {
        let r = call(&st.hub, loc.worker, |reply| ApiCmd::Pull {
            key: loc.key,
            remotes: remotes.clone(),
            reply,
        })
        .await?;
        for ((i, req), mid) in remote_idx.iter().zip(&remotes).zip(&r.mids) {
            slots[*i] = Some(json!({
                "location": "remote",
                "mid": mid.to_string(),
                "trackName": req.track_name,
                "sessionId": req.src_session,
            }));
        }
        resp.insert("requiresImmediateRenegotiation".into(), json!(true));
        resp.insert("sessionDescription".into(), sd_json("offer", r.offer));
    } else {
        resp.insert("requiresImmediateRenegotiation".into(), json!(false));
    }

    resp.insert(
        "tracks".into(),
        Value::Array(slots.into_iter().map(|s| s.unwrap_or(Value::Null)).collect()),
    );
    Ok(Json(Value::Object(resp)))
}

/// PUT /v1/apps/{appId}/sessions/{sessionId}/renegotiate
async fn renegotiate(
    State(st): St,
    Path((app_id, sid)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    auth(&st, &headers, &app_id)?;
    let loc = locate(&st, &sid)?;
    let body: RenegotiateBody = serde_json::from_slice(&body)
        .map_err(|e| ApiError::bad_request(format!("invalid JSON: {e}")))?;
    let sd = body.session_description;
    let r = call(&st.hub, loc.worker, |reply| ApiCmd::Renegotiate {
        key: loc.key,
        kind: sd.kind,
        sdp: sd.sdp,
        reply,
    })
    .await?;
    Ok(Json(match r {
        Some(answer) => json!({
            "requiresImmediateRenegotiation": false,
            "sessionDescription": sd_json("answer", answer),
        }),
        None => json!({ "requiresImmediateRenegotiation": false }),
    }))
}

/// PUT /v1/apps/{appId}/sessions/{sessionId}/tracks/close
async fn tracks_close(
    State(st): St,
    Path((app_id, sid)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    auth(&st, &headers, &app_id)?;
    let loc = locate(&st, &sid)?;
    let body: CloseBody = parse_body(&body)?;
    let offer = body.session_description.as_ref().map(parse_offer).transpose()?;
    let mids: Vec<String> = body.tracks.into_iter().map(|t| t.mid).collect();
    let r = call(&st.hub, loc.worker, |reply| ApiCmd::Close {
        key: loc.key,
        mids,
        offer,
        force: body.force,
        reply,
    })
    .await?;
    let mut resp = json!({
        "requiresImmediateRenegotiation": matches!(r.sdp, Some(("offer", _))),
        "tracks": r.mids.iter().map(|m| json!({ "mid": m })).collect::<Vec<_>>(),
    });
    if let Some((kind, sdp)) = r.sdp {
        resp["sessionDescription"] = sd_json(kind, sdp);
    }
    Ok(Json(resp))
}

/// GET /v1/apps/{appId}/sessions/{sessionId}
async fn get_session(
    State(st): St,
    Path((app_id, sid)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult {
    auth(&st, &headers, &app_id)?;
    let loc = locate(&st, &sid)?;
    let tracks = call(&st.hub, loc.worker, |reply| ApiCmd::Get {
        key: loc.key,
        reply,
    })
    .await?;
    let tracks: Vec<Value> = tracks
        .iter()
        .map(|t| {
            let mut v = track_json(t);
            v["status"] = json!(t.status);
            v
        })
        .collect();
    Ok(Json(json!({ "tracks": tracks })))
}

/// GET /v1/apps/{appId}/stats — not part of Cloudflare's API; handy for monitoring.
async fn stats(State(st): St, Path(app_id): Path<String>, headers: HeaderMap) -> ApiResult {
    auth(&st, &headers, &app_id)?;
    let per_worker: Vec<usize> = st
        .hub
        .load
        .iter()
        .map(|l| l.load(std::sync::atomic::Ordering::Relaxed))
        .collect();
    Ok(Json(json!({
        "sessions": st.hub.sessions.len(),
        "sessionsPerWorker": per_worker,
    })))
}

fn turn_auth(st: &AppState, headers: &HeaderMap, key_id: &str) -> Result<(), ApiError> {
    let token = bearer(headers);
    let turn_ok = match (&st.cfg.turn_key_id, &st.cfg.turn_key_token) {
        (Some(id), Some(tok)) => ct_eq(key_id.as_bytes(), id.as_bytes()) && ct_eq(token, tok.as_bytes()),
        _ => false,
    };
    if turn_ok || ct_eq(token, st.cfg.app_token.as_bytes()) {
        Ok(())
    } else {
        Err(ApiError::unauthorized())
    }
}

/// POST /v1/turn/keys/{keyId}/credentials/generate-ice-servers
/// Returns the ICE servers from `SFU_ICE_SERVERS` (default: Cloudflare STUN).
async fn turn_ice_servers(
    State(st): St,
    Path(key_id): Path<String>,
    headers: HeaderMap,
) -> ApiResult {
    turn_auth(&st, &headers, &key_id)?;
    Ok(Json(json!({ "iceServers": st.cfg.ice_servers })))
}

/// POST /v1/turn/keys/{keyId}/credentials/generate (older single-object form).
async fn turn_generate(
    State(st): St,
    Path(key_id): Path<String>,
    headers: HeaderMap,
) -> ApiResult {
    turn_auth(&st, &headers, &key_id)?;
    let first = match &st.cfg.ice_servers {
        Value::Array(a) => a.first().cloned().unwrap_or(Value::Null),
        other => other.clone(),
    };
    Ok(Json(json!({ "iceServers": first })))
}
