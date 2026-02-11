use clap::Parser;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Args {
    /// Tickers to generate
    #[arg(short, long)]
    pub tickers: String,

    /// Server mode (thread or tokio)
    #[arg(short, long, default_value = "thread")]
    pub mode: String,

    /// Port to listen on
    #[arg(short, long, default_value = "8080")]
    pub port: u16,

    /// Log level (error, warn, info, debug, trace)
    #[arg(short, long, default_value = "debug")]
    pub log: String,
}
