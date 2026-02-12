use log::{info, error};
use std::fs;
use std::net::{SocketAddr, UdpSocket};
use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use crate::cli::Args;
use crate::network::{tcp, udp};

pub struct App {
    args: Args,
    running: Arc<AtomicBool>,
}

impl App {
    pub fn new(args: Args) -> Self {
        Self {
            args,
            running: Arc::new(AtomicBool::new(true)),
        }
    }

    pub fn run(&self) -> Result<(), Box<dyn std::error::Error>> {
        let tickers = self.load_tickers()?;
        let udp_bind = SocketAddr::from(([127, 0, 0, 1], self.args.port));
        let udp_socket = UdpSocket::bind(udp_bind)?;
        udp_socket.set_read_timeout(Some(Duration::from_millis(500)))?;
        info!("Listen to UDP on {}", udp_bind);

        if let Err(e) = tcp::send_stream_command(&self.args.server, self.args.port, &tickers) {
            error!("Server rejected subscription: {}", e);
            return Ok(());
        }

        let last_sender = Arc::new(Mutex::new(None));
        let last_received = Arc::new(Mutex::new(Instant::now()));
        
        self.setup_signal_handler();

        let recv_socket = udp_socket.try_clone()?;
        let ping_socket = udp_socket.try_clone()?;
        
        let recv_handle = udp::start_recv_thread(
            recv_socket,
            self.running.clone(),
            last_sender.clone(),
            last_received.clone(),
            Duration::from_secs(self.args.client_timeout),
        );
        let ping_handle = udp::start_ping_thread(ping_socket, self.running.clone(), last_sender);
        
        let reconnect_handle = udp::start_reconnect_thread(
            self.args.server.clone(),
            self.args.port,
            tickers,
            last_received,
            self.running.clone(),
        );

        while self.running.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(100));
        }

        info!("Shutdown quote-client...");
        let _ = recv_handle.join();
        let _ = ping_handle.join();
        let _ = reconnect_handle.join();
        info!("Quote-client successfully finished");

        Ok(())
    }

    fn load_tickers(&self) -> Result<String, std::io::Error> {
        let content = fs::read_to_string(&self.args.tickers)?;
        let tickers: Vec<&str> = content
            .lines()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        Ok(tickers.join(","))
    }

    fn setup_signal_handler(&self) {
        let running = self.running.clone();
        ctrlc::set_handler(move || {
            running.store(false, Ordering::SeqCst);
            info!("Ctrl-C received. Initiating graceful shutdown...");
        }).expect("Error setting Ctrl-C handler");
    }
}
