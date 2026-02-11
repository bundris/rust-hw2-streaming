use std::io::Read;
use std::net::{TcpListener, UdpSocket};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};
use log::{info, warn, error};

use crate::network::broadcaster::Broadcaster;
use quote_common::StockQuote;
use crate::tcp_handler;

pub fn start(addr: &str, broadcaster: Broadcaster, available_tickers: Vec<String>) {
    let listener = TcpListener::bind(addr).expect("Could not bind TCP listener");
    info!("Thread-based TCP Server listening on {}", addr);

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let broadcaster_clone = broadcaster.clone();
                let tickers_clone = available_tickers.clone();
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
                            
                            if let Some(mut cmd) = tcp_handler::parse_command(raw_command.trim()) {
                                // Filter tickers and log unknown ones
                                let mut valid_tickers = Vec::new();
                                for ticker in cmd.tickers {
                                    if tickers_clone.contains(&ticker) {
                                        valid_tickers.push(ticker);
                                    } else {
                                        warn!("Unknown ticker requested from {}: {}", peer_addr, ticker);
                                    }
                                }
                                
                                if !valid_tickers.is_empty() {
                                    cmd.tickers = valid_tickers;
                                    handle_stream_command(cmd, broadcaster_clone);
                                } else {
                                    warn!("No valid tickers requested from {}, ignoring command", peer_addr);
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

fn handle_stream_command(cmd: tcp_handler::StreamCommand, broadcaster: Broadcaster) {
    let (tx, rx) = mpsc::channel::<StockQuote>();
    broadcaster.add_subscriber(tx);

    info!("Starting UDP stream to {} for tickers: {:?}", cmd.udp_addr, cmd.tickers);

    thread::spawn(move || {
        let thread_id = thread::current().id();
        info!("Started UDP stream thread {:?}", thread_id);
        
        run_udp_stream(cmd.udp_addr, cmd.tickers, rx);
        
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
        // Проверка Ping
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
                break;
            }
        }

        if last_ping.elapsed() > Duration::from_secs(5) {
            warn!("Keep-alive timeout for {:?} (addr: {})", thread_id, udp_addr);
            break;
        }

        // Получение данных из канала и отправка
        while let Ok(quote) = rx.try_recv() {
            if filter_tickers.contains(&quote.ticker) {
                let msg = quote.to_string();
                if let Err(e) = socket.send(msg.as_bytes()) {
                    error!("UDP send error for {:?}: {}", thread_id, e);
                    return;
                }
            }
        }

        thread::sleep(Duration::from_millis(100));
    }
}
