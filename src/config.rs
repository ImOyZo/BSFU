//! Environment configuration. Uses the same `CF_APP_ID` / `CF_APP_TOKEN` names as BVC,
//! so both can share one `.env` file.

use std::net::{IpAddr, SocketAddr, UdpSocket};

use anyhow::{bail, Context, Result};
use serde_json::Value;

#[derive(Clone, Debug)]
pub struct Config {
    /// App ID clients must use in `/v1/apps/{appId}/...`.
    pub app_id: String,
    /// Bearer token clients must send.
    pub app_token: String,
    /// Optional TURN key (only used to authenticate the generate-ice-servers endpoint).
    pub turn_key_id: Option<String>,
    pub turn_key_token: Option<String>,
    /// HTTP API listen address.
    pub http_addr: SocketAddr,
    /// Local IP the UDP media sockets bind to.
    pub udp_bind_ip: IpAddr,
    /// First UDP port; worker `i` listens on `udp_port + i`.
    pub udp_port: u16,
    /// IPs announced to browsers as ICE host candidates.
    pub public_ips: Vec<IpAddr>,
    /// Number of media worker threads (each owns one UDP port).
    pub workers: usize,
    /// ICE servers handed out by the TURN-compatible endpoint.
    pub ice_servers: Value,
    /// Seconds a session may stay without ICE before it is removed.
    pub session_timeout_secs: u64,
}

fn opt_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn parse_env<T: std::str::FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    match opt_env(name) {
        Some(v) => v
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("{name}={v:?} is invalid: {e}")),
        None => Ok(default),
    }
}

/// Best guess at this machine's outbound IP (no packets are sent).
fn detect_local_ip() -> Option<IpAddr> {
    let s = UdpSocket::bind("0.0.0.0:0").ok()?;
    s.connect("1.1.1.1:80").ok()?;
    let ip = s.local_addr().ok()?.ip();
    (!ip.is_unspecified()).then_some(ip)
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let app_id = opt_env("CF_APP_ID").context("CF_APP_ID is not set (see .env.example)")?;
        let app_token =
            opt_env("CF_APP_TOKEN").context("CF_APP_TOKEN is not set (see .env.example)")?;

        let public_ips = match opt_env("SFU_PUBLIC_IP") {
            Some(list) => list
                .split(',')
                .map(|s| s.trim().parse::<IpAddr>())
                .collect::<Result<Vec<_>, _>>()
                .context("SFU_PUBLIC_IP must be a comma separated list of IPs")?,
            None => {
                let ip = detect_local_ip().context(
                    "could not detect a local IP; set SFU_PUBLIC_IP to the address browsers can reach",
                )?;
                tracing::warn!(
                    "SFU_PUBLIC_IP not set, announcing detected local IP {ip}. \
                     Set SFU_PUBLIC_IP to your server's public IP for internet use."
                );
                vec![ip]
            }
        };
        if public_ips.is_empty() {
            bail!("SFU_PUBLIC_IP is empty");
        }

        let default_workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let workers = parse_env("SFU_WORKERS", default_workers)?.max(1);

        let udp_port: u16 = parse_env("SFU_UDP_PORT", 40000)?;
        if udp_port as usize + workers > u16::MAX as usize {
            bail!("SFU_UDP_PORT + SFU_WORKERS exceeds 65535");
        }

        let ice_servers = match opt_env("SFU_ICE_SERVERS") {
            Some(s) => serde_json::from_str(&s).context("SFU_ICE_SERVERS must be JSON")?,
            None => serde_json::json!([{ "urls": "stun:stun.cloudflare.com:3478" }]),
        };

        Ok(Self {
            app_id,
            app_token,
            turn_key_id: opt_env("CF_TURN_KEY_ID"),
            turn_key_token: opt_env("CF_TURN_KEY_TOKEN"),
            http_addr: parse_env("SFU_HTTP_ADDR", "0.0.0.0:9000".parse().unwrap())?,
            udp_bind_ip: parse_env("SFU_UDP_BIND", "0.0.0.0".parse().unwrap())?,
            udp_port,
            public_ips,
            workers,
            ice_servers,
            session_timeout_secs: parse_env("SFU_SESSION_TIMEOUT", 30)?,
        })
    }
}
