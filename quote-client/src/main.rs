mod cli;
mod network;
mod app;

use clap::Parser;
use env_logger::Env;
use crate::cli::Args;
use crate::app::App;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    env_logger::Builder::from_env(Env::default().default_filter_or(&args.log)).init();
    let app = App::new(args);
    app.run()
}
