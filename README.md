# BSFU: self-hosted SFU for BVC

A WebRTC **SFU (Selective Forwarding Unit) written in Rust** that speaks the
**Cloudflare Realtime SFU HTTP API**. [BVC](https://github.com/ImOyZo/BVC) (or anything
else built for Cloudflare Calls) can switch from Cloudflare to your own server by changing
the API base URL. You get no bandwidth cap and no per-GB bill. It uses the same
`SFU_APP_ID` / `SFU_APP_TOKEN` auth as BVC's `.env`.

BSFU is a complete SFU of its own. It never contacts Cloudflare and has no fallback.
Falling back to Cloudflare is BVC's job (see below).

```
 Browser ──HTTP──▶ BVC server ──Bearer SFU_APP_TOKEN──▶ BSFU  /v1/apps/{SFU_APP_ID}/...
    └═══════════════ WebRTC media (UDP, SRTP) ══════════════▶ BSFU media workers
```

## Measured performance

On this dev machine (Windows, release build), 1 publisher sent 720p video at 2.5 Mbps plus
Opus audio, and the SFU fanned it out to 20 subscriber sessions:

| | |
|---|---|
| Egress | **49.3 Mbps**, ~6,600 RTP packets/s |
| Packet loss | **0** |
| Subscriber frame rate | 30 fps, all 20 |
| Jitter | ≤ 5 ms |
| **SFU CPU** | **10.6 % of one core** |
| Memory | 28 MB |
| ICE connected after push | ~107 ms |
| First decoded frame after pull | ~223 ms |
| Setting up 20 pulls | 224 ms total |

That works out to roughly 450 Mbps of forwarding per core, and workers scale across all
cores. In practice, your server's network link fills up long before the CPU does.

### Why it's fast
- **RTP-level forwarding** (str0m "RTP mode"). Packets are never depacketized or
  re-assembled into frames. Only the header is rewritten (payload type, sequence number,
  SSRC) and the packet is re-encrypted for each receiver.
- **Zero-copy fan-out.** Each incoming payload is one `Arc<[u8]>` shared by every
  subscriber.
- **Lock-free hot path.** Each worker thread owns its sessions, its own UDP port and its own
  event loop. Sessions are spread across workers, least-loaded first. Packets for
  subscribers on another worker are batched and sent once per loop turn.
- **ICE-lite** with host candidates. The server never gathers candidates or runs
  connectivity checks, so connections come up in about 100 ms.
- 8 MB socket buffers, batched `recv`, non-blocking `send`, LTO + `codegen-units=1`
  release build, and the aws-lc crypto backend (AES-NI / AES-GCM).
- NACK/RTX retransmission and PLI keyframe requests are relayed (throttled per track), so
  a new viewer gets a picture immediately and losses are repaired.

## Run it

```shell
cp .env.example .env   # then edit it
cargo run --release
```

Minimum `.env`:

```env
SFU_APP_ID=your-own-app-id
SFU_APP_TOKEN=a-long-random-secret
SFU_PUBLIC_IP=203.0.113.10      # the IP browsers can reach
```

Then **open UDP ports `40000`–`40000+workers-1`** (one per CPU core by default) and TCP
`9000` (or put the HTTP API behind your reverse proxy / TLS). See `.env.example` for all
options.

## Using it from BVC

In BVC's `.env`:

```env
SFU_BASE_URL=http://127.0.0.1:9000/v1   # where BSFU's API is
SFU_APP_ID=your-own-app-id              # same values as BSFU's .env
SFU_APP_TOKEN=a-long-random-secret
CF_APP_ID=                              # optional: Cloudflare fallback
CF_APP_TOKEN=
```

BVC creates sessions on BSFU first. If BSFU can't create one, BVC uses Cloudflare (when
configured), and each room stays on one SFU. TURN (`CF_TURN_KEY_*`) is requested from
Cloudflare by BVC directly and works with either SFU.

## API (Cloudflare-compatible)

All routes need `Authorization: Bearer {SFU_APP_TOKEN}` and the right `{appId}` (`SFU_APP_ID`). Errors use
Cloudflare's shape: `{ "errorCode", "errorDescription" }`.

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/apps/{appId}/sessions/new` | → `{ sessionId }`. An optional offer in the body gets an answer back. |
| POST | `/v1/apps/{appId}/sessions/{id}/tracks/new` | **Push**: offer plus `local` tracks `{mid, trackName}` → answer. **Pull**: `remote` tracks `{sessionId, trackName}` without an offer → server offer with `requiresImmediateRenegotiation: true`. Pulls into client-offered transceivers (`remote` + `mid` + offer) work too. A track that can't be pulled gets a per-track `errorCode`. |
| PUT | `/v1/apps/{appId}/sessions/{id}/renegotiate` | Client answer to a server offer (an offer is also accepted and answered). |
| PUT | `/v1/apps/{appId}/sessions/{id}/tracks/close` | `{ tracks:[{mid}], sessionDescription?, force }` |
| GET | `/v1/apps/{appId}/sessions/{id}` | Session's tracks and their status. |
| POST | `/v1/turn/keys/{keyId}/credentials/generate-ice-servers` | `{ iceServers: [...] }` |
| GET | `/v1/apps/{appId}/stats` | Extra (not in Cloudflare's API): live sessions per worker. |
| GET | `/health` | `ok` |

Sessions with no ICE connection for `SFU_SESSION_TIMEOUT` seconds (default 30) are removed.
Sessions closed by the browser are removed within a second.

## Code layout

```
src/main.rs     startup, UDP sockets, worker threads, HTTP server
src/config.rs   .env configuration
src/api.rs      Cloudflare-compatible HTTP routes and auth
src/hub.rs      session registry + messages between API and workers
src/worker.rs   media worker: UDP demux, str0m sessions, RTP forwarding, SDP
src/error.rs    Cloudflare-style errors
```

Built on [str0m](https://github.com/algesten/str0m), a sans-IO Rust WebRTC library.

## Limitations

- Media is UDP only, so the server must be reachable over UDP. There is no ICE-TCP and no
  built-in TURN server. Users on networks that block UDP need a TURN relay, for example
  Cloudflare TURN through BVC's `CF_TURN_KEY_ID` / `CF_TURN_KEY_TOKEN`.
- No simulcast layer switching or bandwidth adaptation yet. BVC doesn't use simulcast.
- Data channels through the SFU are not implemented. BVC uses its own WebSocket for chat.
- Single node, in-memory state. A restart drops live calls.
