use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::net::{TcpListener, UdpSocket};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc::{self, Receiver};
use tokio::time::{Duration, Instant};
use log::{info, warn, error};

use crate::network::broadcaster::Broadcaster;
use quote_common::StockQuote;
use crate::tcp_handler;

pub async fn start(addr: &str, broadcaster: Broadcaster, available_tickers: Vec<String>) {
    let listener = TcpListener::bind(addr).await.expect("Could not bind TCP listener");
    info!("Tokio-based TCP Server listening on {}", addr);

    let active_streams = Arc::new(Mutex::new(HashSet::new()));

    loop {
        match listener.accept().await {
            Ok((mut socket, peer_addr)) => {
                let broadcaster_clone = broadcaster.clone();
                let tickers_clone = available_tickers.clone();
                let active_streams_clone = active_streams.clone();
                info!("New TCP connection (tokio) from {}", peer_addr);

                tokio::spawn(async move {
                    info!("Started TCP handler task (tokio) for {}", peer_addr);
                    
                    let mut buffer = [0; 512];
                    match socket.read(&mut buffer).await {
                        Ok(n) if n > 0 => {
                            let raw_command = String::from_utf8_lossy(&buffer[..n]);
                            info!("Received command (tokio) from {}: {}", peer_addr, raw_command.trim());
                            
                            if let Some(cmd) = tcp_handler::parse_command(raw_command.trim()) {
                                let mut invalid: Vec<String> = Vec::new();
                                let mut valid: Vec<String> = Vec::new();
                                for ticker in cmd.tickers {
                                    if tickers_clone.contains(&ticker) {
                                        valid.push(ticker);
                                    } else {
                                        warn!("Unknown ticker requested from {}: {}", peer_addr, ticker);
                                        invalid.push(ticker);
                                    }
                                }
                                
                                if valid.is_empty() {
                                    let _ = socket.write_all(b"ERROR: no valid tickers provided\n").await;
                                    let _ = socket.flush().await;
                                    warn!("No valid tickers requested from (tokio) {}, sent error", peer_addr);
                                } else if !invalid.is_empty() {
                                    let msg = format!("ERROR: unknown tickers: {}\n", invalid.join(","));
                                    let _ = socket.write_all(msg.as_bytes()).await;
                                    let _ = socket.flush().await;
                                    warn!("Some tickers were invalid from (tokio) {}: {:?}. Sent error", peer_addr, invalid);
                                } else {
                                    let _ = socket.write_all(b"OK\n").await;
                                    let _ = socket.flush().await;
                                    
                                    let mut ok_cmd = tcp_handler::StreamCommand { udp_addr: String::new(), tickers: Vec::new() };
                                    ok_cmd.udp_addr = cmd.udp_addr;
                                    ok_cmd.tickers = valid;
                                    handle_stream_command(ok_cmd, broadcaster_clone, active_streams_clone).await;
                                }
                            }
                        }
                        Ok(_) => info!("TCP connection (tokio) closed by {}", peer_addr),
                        Err(e) => error!("Failed to read from TCP stream (tokio) {}: {}", peer_addr, e),
                    }
                    info!("Finished TCP handler task (tokio) for {}", peer_addr);
                });
            }
            Err(e) => error!("TCP connection (tokio) failed: {}", e),
        }
    }
}

async fn handle_stream_command(cmd: tcp_handler::StreamCommand, broadcaster: Broadcaster, active_streams: Arc<Mutex<HashSet<String>>>) {
    {
        let mut active = active_streams.lock().unwrap();
        if active.contains(&cmd.udp_addr) {
            info!("UDP stream (tokio) to {} is already active, skipping new task creation", cmd.udp_addr);
            return;
        }
        active.insert(cmd.udp_addr.clone());
    }

    let (std_tx, std_rx) = std::sync::mpsc::channel::<StockQuote>();
    broadcaster.add_subscriber(std_tx);

    let (tokio_tx, tokio_rx) = mpsc::channel::<StockQuote>(100);

    info!("Starting UDP stream (tokio) to {} for tickers: {:?}", cmd.udp_addr, cmd.tickers);

    tokio::task::spawn_blocking(move || {
        while let Ok(quote) = std_rx.recv() {
            if tokio_tx.blocking_send(quote).is_err() {
                break;
            }
        }
    });

    let udp_addr_for_task = cmd.udp_addr.clone();
    tokio::spawn(async move {
        run_udp_stream(cmd.udp_addr.clone(), cmd.tickers, tokio_rx).await;
        active_streams.lock().unwrap().remove(&udp_addr_for_task);
    });
}

async fn run_udp_stream(udp_addr: String, filter_tickers: Vec<String>, mut rx: Receiver<StockQuote>) {
    let socket = UdpSocket::bind("0.0.0.0:0").await.expect("Could not bind UDP socket");
    
    if let Err(e) = socket.connect(&udp_addr).await {
        error!("Could not connect to UDP address (tokio) {}: {}", udp_addr, e);
        return;
    }

    let mut last_ping = Instant::now();
    let mut buf = [0; 10];

    loop {
        tokio::select! {
            result = socket.recv(&mut buf) => {
                match result {
                    Ok(n) => {
                        let msg = String::from_utf8_lossy(&buf[..n]);
                        if msg.trim().to_lowercase() == "ping" {
                            info!("Received Ping (tokio) from {:?}", udp_addr);
                            last_ping = Instant::now();
                        }
                    }
                    Err(e) => {
                        error!("UDP receive error (tokio) for {}: {}", udp_addr, e);
                    }
                }
            }
            Some(quote) = rx.recv() => {
                if filter_tickers.contains(&quote.ticker) {
                    let msg = quote.to_string();
                    if let Err(e) = socket.send(msg.as_bytes()).await {
                        error!("UDP send error (tokio) for {}: {}", udp_addr, e);
                    }
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                if last_ping.elapsed() > Duration::from_secs(20) {
                    warn!("Keep-alive timeout (tokio) for (addr: {})", udp_addr);
                    break;
                }
            }
        }
    }
    info!("Stopped UDP stream (tokio) for {}", udp_addr);
}
