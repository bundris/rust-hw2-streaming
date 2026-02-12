use log::{error, info, warn};
use std::net::{SocketAddr, UdpSocket};
use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use quote_common::StockQuote;

pub fn start_recv_thread(
    socket: UdpSocket,
    running: Arc<AtomicBool>,
    last_sender: Arc<Mutex<Option<SocketAddr>>>,
    last_received: Arc<Mutex<Instant>>,
    timeout: Duration,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut buf = [0u8; 2048];
        while running.load(Ordering::SeqCst) {
            match socket.recv_from(&mut buf) {
                Ok((n, addr)) => {
                    {
                        if let Ok(mut last) = last_received.lock() {
                            *last = Instant::now();
                        }
                    }
                    let msg = String::from_utf8_lossy(&buf[..n]);
                    
                    if let Some(quote) = StockQuote::from_string(&msg) {
                        info!("{:?}", quote);
                    } else {
                        if msg.trim().to_lowercase() != "ping" {
                            warn!("Received unknown message: {}", msg);
                        }
                    }

                    if let Ok(mut slot) = last_sender.lock() {
                        *slot = Some(addr);
                    }
                }
                Err(e) => {
                    if running.load(Ordering::SeqCst) {
                        if e.kind() != std::io::ErrorKind::WouldBlock && e.kind() != std::io::ErrorKind::TimedOut {
                            error!("Error in UDP: {}", e);
                            thread::sleep(Duration::from_millis(100));
                        }
                    }
                }
            }

            let elapsed = {
                if let Ok(last) = last_received.lock() {
                    last.elapsed()
                } else {
                    Duration::from_secs(0)
                }
            };

            if elapsed > timeout {
                warn!("No UDP messages received for {:?}. Stopping client.", timeout);
                running.store(false, Ordering::SeqCst);
            }
        }
        info!("UDP receiver thread stopped");
    })
}

pub fn start_reconnect_thread(
    server_addr: String,
    udp_port: u16,
    tickers: String,
    last_received: Arc<Mutex<Instant>>,
    running: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut last_reconnect_attempt = Instant::now();
        let reconnect_interval = Duration::from_secs(10);

        while running.load(Ordering::SeqCst) {
            let elapsed_since_last_data = {
                if let Ok(last) = last_received.lock() {
                    last.elapsed()
                } else {
                    Duration::from_secs(0)
                }
            };

            if elapsed_since_last_data >= reconnect_interval && last_reconnect_attempt.elapsed() >= reconnect_interval {
                info!("No data for 10 seconds, attempting to reconnect...");
                match crate::network::tcp::send_stream_command(&server_addr, udp_port, &tickers) {
                    Ok(_) => info!("Reconnection successful"),
                    Err(e) => error!("Reconnection failed: {}", e),
                }
                last_reconnect_attempt = Instant::now();
            }

            thread::sleep(Duration::from_millis(500));
        }
        info!("Reconnection thread stopped");
    })
}

pub fn start_ping_thread(
    socket: UdpSocket,
    running: Arc<AtomicBool>,
    last_sender: Arc<Mutex<Option<SocketAddr>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut last_sent = Instant::now() - Duration::from_secs(2);
        while running.load(Ordering::SeqCst) {
            if last_sent.elapsed() >= Duration::from_secs(2) {
                if let Some(addr) = { last_sender.lock().ok().and_then(|g| *g) } {
                    let _ = socket.send_to(b"Ping", addr);
                }
                last_sent = Instant::now();
            }
            thread::sleep(Duration::from_millis(50));
        }
        info!("Ping thread stopped");
    })
}
