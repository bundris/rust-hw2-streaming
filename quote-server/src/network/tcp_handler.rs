use log::warn;

#[derive(Debug)]
pub struct StreamCommand {
    pub udp_addr: String,
    pub tickers: Vec<String>,
}

pub fn parse_command(command: &str) -> Option<StreamCommand> {
    let parts: Vec<&str> = command.split_whitespace().collect();
    if parts.len() < 3 || parts[0] != "STREAM" {
        warn!("Invalid command format or not a STREAM command");
        return None;
    }

    let udp_addr_url = parts[1];
    let tickers_str = parts[2];
    
    let udp_addr = udp_addr_url.replace("udp://", "");
    let tickers: Vec<String> = tickers_str.split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    if tickers.is_empty() {
        warn!("No tickers specified in STREAM command");
        return None;
    }

    Some(StreamCommand { udp_addr, tickers })
}
