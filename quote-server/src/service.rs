use std::thread;
use std::time::Duration;
use log::info;
use crate::generator::QuoteGenerator;
use crate::network::broadcaster::Broadcaster;

pub struct QuoteService {
    generator: QuoteGenerator,
    broadcaster: Broadcaster,
}

impl QuoteService {
    pub fn new(generator: QuoteGenerator, broadcaster: Broadcaster) -> Self {
        QuoteService {
            generator,
            broadcaster,
        }
    }

    pub fn start_generating(mut self) {
        let thread_id = thread::current().id();
        info!("QuoteService: Started generator thread {:?}", thread_id);
        
        let tickers = self.generator.get_tickers();
        
        loop {
            for ticker in &tickers {
                if let Some(quote) = self.generator.generate_quote(ticker) {
                    self.broadcaster.broadcast(quote);
                }
            }
            thread::sleep(Duration::from_millis(1000));
        }
    }
}
