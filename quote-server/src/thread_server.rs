use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{TcpListener, UdpSocket, Shutdown};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use log::{info, warn, error};

use crate::network::broadcaster::Broadcaster;
use quote_common::StockQuote;
use crate::tcp_handler;

pub fn start(addr: &str, broadcaster: Broadcaster, available_tickers: Vec<String>) {
    let listener = TcpListener::bind(addr).expect("Could not bind TCP listener");
    info!("Thread-based TCP Server listening on {}", addr);

    let active_streams = Arc::new(Mutex::new(HashSet::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let broadcaster_clone = broadcaster.clone();
                let tickers_clone = available_tickers.clone();
                let active_streams_clone = active_streams.clone();
                let peer_addr = stream.peer_addr().map(|a| a.to_string()).unwrap_or_else(|_| "unknown".to_string());
                info!("New TCP connection from {}", peer_addr);

                thread::spawn(move || {
                    let thread_id = thread::current().id();
                    info!("Started TCP handler thread {:?}", thread_id);
                    
                    let mut buffer = [0; 512];
                    match stream.read(&mut buffer) {
                        Ok(n) if n > 0 => {
                            let raw_command = String::from_utf8_lossy(&buffer[..n]);
                            info!("Received command from {}: {}", peer_addr, raw_command.trim());
                            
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
                                    let _ = stream.write_all(b"ERROR: no valid tickers provided\n");
                                    let _ = stream.flush();
                                    let _ = stream.shutdown(Shutdown::Both);
                                    warn!("No valid tickers requested from {}, sent error and closing", peer_addr);
                                } else if !invalid.is_empty() {
                                    let msg = format!("ERROR: unknown tickers: {}\n", invalid.join(","));
                                    let _ = stream.write_all(msg.as_bytes());
                                    let _ = stream.flush();
                                    let _ = stream.shutdown(Shutdown::Both);
                                    warn!("Some tickers were invalid from {}: {:?}. Sent error and closing", peer_addr, invalid);
                                } else {
                                    let _ = stream.write_all(b"OK\n");
                                    let _ = stream.flush();
                                    let _ = stream.shutdown(Shutdown::Both);

                                    let mut ok_cmd = tcp_handler::StreamCommand { udp_addr: String::new(), tickers: Vec::new() };
                                    ok_cmd.udp_addr = cmd.udp_addr;
                                    ok_cmd.tickers = valid;
                                    handle_stream_command(ok_cmd, broadcaster_clone, active_streams_clone);
                                }
                            }
                        }
                        Ok(_) => info!("TCP connection closed by {}", peer_addr),
                        Err(e) => error!("Failed to read from TCP stream {}: {}", peer_addr, e),
                    }
                    info!("Finished TCP handler thread {:?}", thread_id);
                });
            }
            Err(e) => error!("TCP connection failed: {}", e),
        }
    }
}

fn handle_stream_command(cmd: tcp_handler::StreamCommand, broadcaster: Broadcaster, active_streams: Arc<Mutex<HashSet<String>>>) {
    {
        let mut active = active_streams.lock().unwrap();
        if active.contains(&cmd.udp_addr) {
            info!("UDP stream to {} is already active, skipping new thread creation", cmd.udp_addr);
            return;
        }
        active.insert(cmd.udp_addr.clone());
    }

    let (tx, rx) = mpsc::channel::<StockQuote>();
    broadcaster.add_subscriber(tx);

    info!("Starting UDP stream to {} for tickers: {:?}", cmd.udp_addr, cmd.tickers);

    let udp_addr_for_thread = cmd.udp_addr.clone();
    thread::spawn(move || {
        let thread_id = thread::current().id();
        info!("Started UDP stream thread {:?}", thread_id);
        
        run_udp_stream(cmd.udp_addr.clone(), cmd.tickers, rx);
        
        // Remove from active streams when thread finishes
        active_streams.lock().unwrap().remove(&udp_addr_for_thread);
        info!("Stopped UDP stream thread {:?}", thread_id);
    });
}

fn run_udp_stream(udp_addr: String, filter_tickers: Vec<String>, rx: Receiver<StockQuote>) {
    let socket = UdpSocket::bind("0.0.0.0:0").expect("Could not bind UDP socket");
    
    if let Err(e) = socket.connect(&udp_addr) {
        error!("Could not connect to UDP address {}: {}", udp_addr, e);
        return;
    }

    let mut last_ping = Instant::now();
    let thread_id = thread::current().id();

    socket.set_nonblocking(true).expect("Failed to set non-blocking");

    loop {
        let mut buf = [0; 10];
        match socket.recv(&mut buf) {
            Ok(n) => {
                let msg = String::from_utf8_lossy(&buf[..n]);
                if msg.trim().to_lowercase() == "ping" {
                    info!("Received Ping from {:?} for {:?}", udp_addr, thread_id);
                    last_ping = Instant::now();
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => {
                error!("UDP receive error for {:?}: {}", thread_id, e);
            }
        }

        if last_ping.elapsed() > Duration::from_secs(20) {
            warn!("Keep-alive timeout for {:?} (addr: {})", thread_id, udp_addr);
            break;
        }

        while let Ok(quote) = rx.try_recv() {
            if filter_tickers.contains(&quote.ticker) {
                let msg = quote.to_string();
                if let Err(e) = socket.send(msg.as_bytes()) {
                    error!("UDP send error for {:?}: {}", thread_id, e);
                }
            }
        }

        thread::sleep(Duration::from_millis(100));
    }
}
