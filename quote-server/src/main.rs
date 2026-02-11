mod generator;
mod service;
mod thread_server;
mod tokio_server;
mod network;
mod cli;

use std::thread;
use log::info;
use env_logger::Env;
use clap::Parser;

use crate::cli::Args;
use crate::generator::QuoteGenerator;
use crate::network::broadcaster::Broadcaster;
use crate::network::tcp_handler;
use crate::service::QuoteService;

fn main() {
    let args = Args::parse();

    env_logger::Builder::from_env(Env::default().default_filter_or(&args.log)).init();

    info!("Starting Quote Server...");

    let generator = QuoteGenerator::new(&args.tickers);
    let available_tickers = generator.get_tickers();
    let broadcaster = Broadcaster::new();
    // original broadcaster
    let broadcaster_clone = broadcaster.clone();

    let service = QuoteService::new(generator, broadcaster);
    thread::spawn(move || {
        service.start_generating();
    });

    let addr = format!("127.0.0.1:{}", args.port);

    match args.mode.as_str() {
        "tokio" => {
            info!("Starting in TOKIO mode");
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                tokio_server::start(&addr, broadcaster_clone, available_tickers).await;
            });
        }
        _ => {
            info!("Starting in THREAD mode");
            thread_server::start(&addr, broadcaster_clone, available_tickers);
        }
    }
}
