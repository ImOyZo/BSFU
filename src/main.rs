//! BSFU — a self-hosted WebRTC SFU that speaks the Cloudflare Realtime SFU HTTP API,
//! so BVC (or anything built for Cloudflare Calls) can use it by changing the base URL.

mod api;
mod config;
mod error;
mod hub;
mod worker;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use socket2::{Domain, Protocol, Socket, Type};
use tracing_subscriber::EnvFilter;

use crate::config::Config;

/// UDP socket with big kernel buffers so bursts (keyframes, many subscribers) don't drop.
fn bind_udp(addr: SocketAddr) -> Result<std::net::UdpSocket> {
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        // Accept IPv4 too when bound to [::].
        let _ = socket.set_only_v6(false);
    }
    let _ = socket.set_recv_buffer_size(8 * 1024 * 1024);
    let _ = socket.set_send_buffer_size(8 * 1024 * 1024);
    socket
        .bind(&addr.into())
        .with_context(|| format!("binding UDP {addr}"))?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("bsfu=info,str0m=warn")),
        )
        .init();

    str0m::crypto::from_feature_flags().install_process_default();

    let cfg = Config::from_env()?;
    let (hub, receivers) = hub::Hub::new(cfg.workers);

    for (idx, rx) in receivers.into_iter().enumerate() {
        let port = cfg.udp_port + idx as u16;
        let socket = bind_udp(SocketAddr::new(cfg.udp_bind_ip, port))?;
        worker::spawn(
            worker::WorkerConfig {
                idx,
                hub: hub.clone(),
                socket,
                port,
                public_ips: cfg.public_ips.clone(),
                session_timeout: Duration::from_secs(cfg.session_timeout_secs),
            },
            rx,
        )?;
    }

    let http_addr = cfg.http_addr;
    let udp_range = format!(
        "{}-{}",
        cfg.udp_port,
        cfg.udp_port + cfg.workers as u16 - 1
    );
    let state = Arc::new(api::AppState { cfg, hub });

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("sfu-http")
        .enable_all()
        .build()?;

    rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind(http_addr)
            .await
            .with_context(|| format!("binding HTTP {http_addr}"))?;
        tracing::info!("BSFU HTTP API on http://{http_addr}/v1  (media UDP ports {udp_range})");
        axum::serve(listener, api::router(state))
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
                tracing::info!("shutting down");
            })
            .await?;
        Ok(())
    })
}
