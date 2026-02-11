use log::info;
use std::io::Write;
use std::net::{TcpStream};

pub fn send_stream_command(server_addr: &str, udp_port: u16, tickers: &str) -> std::io::Result<()> {
    let mut stream = TcpStream::connect(server_addr)?;
    let command = format!("STREAM udp://127.0.0.1:{} {}", udp_port, tickers);
    stream.write_all(command.as_bytes())?;
    info!("Send command: {}", command);
    Ok(())
}
