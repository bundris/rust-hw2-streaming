use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use quote_common::StockQuote;

pub struct Broadcaster {
    senders: Arc<Mutex<Vec<Sender<StockQuote>>>>,
}

impl Broadcaster {
    pub fn new() -> Self {
        Broadcaster {
            senders: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn add_subscriber(&self, sender: Sender<StockQuote>) {
        let mut senders = self.senders.lock().unwrap();
        senders.push(sender);
    }

    pub fn broadcast(&self, quote: StockQuote) {
        let mut senders = self.senders.lock().unwrap();
        senders.retain(|tx| tx.send(quote.clone()).is_ok());
    }
}

impl Clone for Broadcaster {
    fn clone(&self) -> Self {
        Broadcaster {
            senders: self.senders.clone(),
        }
    }
}
