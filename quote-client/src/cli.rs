use clap::Parser;

#[derive(Parser, Debug)]
#[command(author, version, about = "Quote client: TCP control + UDP stream", long_about = None)]
pub struct Args {
    /// server TCP
    #[arg(long = "server")]
    pub server: String,

    /// UDP port to listen
    #[arg(long = "port")]
    pub port: u16,

    /// tickers to subscribe for
    #[arg(long = "tickers")]
    pub tickers: String,

    /// Log level (error, warn, info, debug, trace)
    #[arg(short, long, default_value = "debug")]
    pub log: String,
}
