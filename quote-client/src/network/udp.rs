use log::{error, info, warn};
use std::net::{SocketAddr, UdpSocket};
use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex};
use std::thread;
use std::time::Duration;
use quote_common::StockQuote;

pub fn start_recv_thread(
    socket: UdpSocket,
    running: Arc<AtomicBool>,
    last_sender: Arc<Mutex<Option<SocketAddr>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut buf = [0u8; 2048];
        while running.load(Ordering::SeqCst) {
            match socket.recv_from(&mut buf) {
                Ok((n, addr)) => {
                    let msg = String::from_utf8_lossy(&buf[..n]);
                    
                    if let Some(quote) = StockQuote::from_string(&msg) {
                        println!("{:?}", quote);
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
                        error!("Error in UDP: {}", e);
                        thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        }
        info!("UDP receiver thread stopped");
    })
}

pub fn start_ping_thread(
    socket: UdpSocket,
    running: Arc<AtomicBool>,
    last_sender: Arc<Mutex<Option<SocketAddr>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        while running.load(Ordering::SeqCst) {
            if let Some(addr) = { last_sender.lock().ok().and_then(|g| *g) } {
                let _ = socket.send_to(b"Ping", addr);
            }
            thread::sleep(Duration::from_secs(2));
        }
        info!("Ping thread stopped");
    })
}
