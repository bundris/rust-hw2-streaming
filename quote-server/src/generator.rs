use std::fs::File;
use std::io::{BufRead, BufReader};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use rand::Rng;
use log::info;
use quote_common::StockQuote;

pub struct QuoteGenerator {
    tickers: Vec<String>,
    prices: HashMap<String, f64>,
}

impl QuoteGenerator {
    pub fn new(filename: &str) -> Self {
        let file = File::open(filename).unwrap_or_else(|e| {
            eprintln!("Error: Could not open tickers file '{}': {}", filename, e);
            std::process::exit(1);
        });
        let reader = BufReader::new(file);
        let tickers: Vec<String> = reader.lines()
            .map(|l| l.expect("Could not read line"))
            .collect();
        
        if tickers.is_empty() {
            eprintln!("Error: Tickers file '{}' is empty", filename);
            std::process::exit(1);
        }
        
        info!("Loaded {} tickers from {}", tickers.len(), filename);

        let mut prices = HashMap::new();
        let mut rng = rand::thread_rng();
        for ticker in &tickers {
            prices.insert(ticker.clone(), rng.gen_range(10.0..1000.0));
        }

        QuoteGenerator { tickers, prices }
    }

    pub fn generate_quote(&mut self, ticker: &str) -> Option<StockQuote> {
        let current_price = self.prices.get_mut(ticker)?;
        let mut rng = rand::thread_rng();
        
        // random walk
        let change_percent = rng.gen_range(-0.05..0.05);
        *current_price *= 1.0 + change_percent;

        // Only for mocked tickers - first 10 mocks considered to be popular
        let ticker_index = self.tickers.iter().position(|t| t == ticker).unwrap_or(100);
        let volume = if ticker_index < 10 {
            rng.gen_range(1000..5000)
        } else {
            rng.gen_range(10..500)
        };

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        Some(StockQuote {
            ticker: ticker.to_string(),
            price: *current_price,
            volume,
            timestamp,
        })
    }

    pub fn get_tickers(&self) -> Vec<String> {
        self.tickers.clone()
    }
}
