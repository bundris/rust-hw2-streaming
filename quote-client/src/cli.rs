use clap::Parser;

#[derive(Parser, Debug)]
#[command(author, version, about = "Quote client: TCP control + UDP stream", long_about = None)]
pub struct Args {
    /// server TCP
    #[arg(long = "server-addr")]
    pub server: String,

    /// UDP port to listen
    #[arg(long = "udp-port")]
    pub port: u16,

    /// tickers to subscribe for
    #[arg(long = "tickers-file")]
    pub tickers: String,

    /// Timeout in seconds without quotes to stop the client (default: 60s)
    #[arg(long = "client-timeout", default_value = "60")]
    pub client_timeout: u64,

    /// Log level (error, warn, info, debug, trace)
    #[arg(short, long, default_value = "debug")]
    pub log: String,
}
