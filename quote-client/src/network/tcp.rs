use log::info;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::Duration;

pub fn send_stream_command(server_addr: &str, udp_port: u16, tickers: &str) -> std::io::Result<()> {
    let mut stream = TcpStream::connect(server_addr)?;
    let command = format!("STREAM udp://127.0.0.1:{} {}", udp_port, tickers);
    stream.write_all(command.as_bytes())?;
    info!("Send command: {}", command);

    let _ = stream.shutdown(Shutdown::Write);
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;

    let mut buf = [0u8; 256];
    let n = match stream.read(&mut buf) {
        Ok(n) => n,
        Err(e) => {
            return Err(std::io::Error::new(std::io::ErrorKind::Other, format!("Failed to read server response: {}", e)));
        }
    };
    let resp = String::from_utf8_lossy(&buf[..n]).trim().to_string();
    if resp.to_ascii_uppercase().starts_with("OK") {
        Ok(())
    } else {
        let msg = if resp.is_empty() { "empty response".to_string() } else { resp };
        Err(std::io::Error::new(std::io::ErrorKind::Other, format!("Server error: {}", msg)))
    }
}
