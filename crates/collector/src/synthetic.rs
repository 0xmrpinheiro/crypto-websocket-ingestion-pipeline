//! Made-up events in the shape of Binance's combined streams, for volume tests.
//!
//! The same seed and symbols give the same events, apart from the event times,
//! which the caller passes in. Prices and quantities are random; they are not
//! market data. Trade ids and order-book update ids have no gaps.

use serde_json::json;

/// A small, fast pseudo-random generator (SplitMix64). Not for cryptography.
#[derive(Debug, Clone)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number from 0 to `bound - 1`.
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

#[derive(Debug, Clone)]
struct Symbol {
    lower: String,
    upper: String,
    next_trade_id: u64,
    next_update_id: u64,
    /// In hundredths.
    price: u64,
}

/// Makes one event at a time. Three in four are trades, the rest order-book updates.
#[derive(Debug, Clone)]
pub struct Generator {
    random: SplitMix64,
    symbols: Vec<Symbol>,
}

impl Generator {
    /// `symbols` are names such as `btcusdt`.
    pub fn new(seed: u64, symbols: &[String]) -> anyhow::Result<Self> {
        let mut random = SplitMix64(seed);
        let mut list = Vec::new();
        for symbol in symbols {
            let lower = symbol.trim().to_lowercase();
            anyhow::ensure!(
                !lower.is_empty() && lower.chars().all(|c| c.is_ascii_alphanumeric()),
                "symbols must be names such as btcusdt, not {symbol:?}"
            );
            anyhow::ensure!(list.iter().all(|s: &Symbol| s.lower != lower), "{lower} is repeated");
            list.push(Symbol {
                upper: lower.to_uppercase(),
                lower,
                next_trade_id: 1,
                next_update_id: 1,
                // 100.00 to 99,999.99
                price: 10_000 + random.below(9_990_000),
            });
        }
        anyhow::ensure!(!list.is_empty(), "no symbols");
        Ok(Self { random, symbols: list })
    }

    /// The next event, as the text of one WebSocket message. `event_time` is in
    /// milliseconds since 1970.
    pub fn next_event(&mut self, event_time: i64) -> String {
        let index = self.random.below(self.symbols.len() as u64) as usize;
        let depth = self.random.below(4) == 0;
        // A small random walk, at least 1.00.
        let step = self.random.below(21) as i64 - 10;
        let symbol = &mut self.symbols[index];
        symbol.price = symbol.price.saturating_add_signed(step).max(100);

        if depth {
            self.depth_update(index, event_time)
        } else {
            self.trade(index, event_time)
        }
    }

    fn trade(&mut self, index: usize, event_time: i64) -> String {
        let quantity = quantity(&mut self.random);
        let maker = self.random.below(2) == 0;
        let symbol = &mut self.symbols[index];
        let id = symbol.next_trade_id;
        symbol.next_trade_id += 1;
        json!({
            "stream": format!("{}@trade", symbol.lower),
            "data": {
                "e": "trade", "E": event_time, "s": symbol.upper, "t": id,
                "p": decimal(symbol.price, 2), "q": quantity, "T": event_time, "m": maker,
            }
        })
        .to_string()
    }

    fn depth_update(&mut self, index: usize, event_time: i64) -> String {
        let updates = 1 + self.random.below(5);
        let price = self.symbols[index].price;
        let mut side = |below: bool| -> Vec<[String; 2]> {
            let levels = 1 + self.random.below(5);
            (1..=levels)
                .map(|level| {
                    let price = if below { price.saturating_sub(level) } else { price + level };
                    [decimal(price, 2), quantity(&mut self.random)]
                })
                .collect()
        };
        let (bids, asks) = (side(true), side(false));
        let symbol = &mut self.symbols[index];
        let first = symbol.next_update_id;
        symbol.next_update_id += updates;
        json!({
            "stream": format!("{}@depth@100ms", symbol.lower),
            "data": {
                "e": "depthUpdate", "E": event_time, "s": symbol.upper,
                "U": first, "u": first + updates - 1, "b": bids, "a": asks,
            }
        })
        .to_string()
    }
}

/// 0.00001 to 1.00000
fn quantity(random: &mut SplitMix64) -> String {
    decimal(1 + random.below(100_000), 5)
}

fn decimal(value: u64, places: u32) -> String {
    let unit = 10u64.pow(places);
    format!("{}.{:0width$}", value / unit, value % unit, width = places as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::continuity::Continuity;
    use crypto_shared::{BinanceStreamEvent, NormalizedMessage};

    fn symbols(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn events(seed: u64, count: usize) -> Vec<String> {
        let mut generator = Generator::new(seed, &symbols(&["btcusdt", "ethusdt"])).unwrap();
        (0..count).map(|n| generator.next_event(1_760_000_000_000 + n as i64)).collect()
    }

    #[test]
    fn the_same_seed_gives_the_same_events() {
        assert_eq!(events(7, 1000), events(7, 1000));
        assert_ne!(events(7, 1000), events(8, 1000));
    }

    #[test]
    fn the_first_events_of_seed_1() {
        // Changing this output changes every volume test: do it on purpose only.
        let first = events(1, 2);
        assert_eq!(
            first,
            [
                r#"{"data":{"E":1760000000000,"T":1760000000000,"e":"trade","m":false,"p":"80824.67","q":"0.30049","s":"BTCUSDT","t":1},"stream":"btcusdt@trade"}"#,
                r#"{"data":{"E":1760000000001,"U":1,"a":[["37285.14","0.63817"],["37285.15","0.99740"],["37285.16","0.59556"]],"b":[["37285.12","0.90785"]],"e":"depthUpdate","s":"ETHUSDT","u":3},"stream":"ethusdt@depth@100ms"}"#,
            ]
        );
    }

    #[test]
    fn events_parse_and_have_no_gaps() {
        let streams =
            ["btcusdt@trade", "btcusdt@depth@100ms", "ethusdt@trade", "ethusdt@depth@100ms"];
        let mut continuity = Continuity::new(&streams.map(String::from));
        let (mut trades, mut books) = (0, 0);
        for text in events(42, 20_000) {
            let event: BinanceStreamEvent = serde_json::from_str(&text).unwrap();
            let message = NormalizedMessage::from(event);
            assert_eq!(continuity.check(&message), None, "{text}");
            match &message {
                NormalizedMessage::Trade(trade) => {
                    trades += 1;
                    assert!(trade.price.contains('.') && trade.quantity.starts_with(['0', '1']));
                    assert_eq!(trade.event_time, Some(trade.timestamp));
                }
                NormalizedMessage::OrderBook(book) => {
                    books += 1;
                    assert!(book.first_update_id <= book.final_update_id);
                    assert!(!book.bids.is_empty() && !book.asks.is_empty());
                }
                other => panic!("made-up events are trades and order books: {other:?}"),
            }
        }
        // About three in four are trades.
        assert!((14_000..16_000).contains(&trades), "{trades} trades, {books} order books");
    }

    #[test]
    fn refuses_bad_symbols() {
        for bad in [&[][..], &["btc usdt"], &[""], &["btcusdt", "BTCUSDT"]] {
            assert!(Generator::new(1, &symbols(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn formats_decimals() {
        assert_eq!(decimal(6_500_012, 2), "65000.12");
        assert_eq!(decimal(5, 5), "0.00005");
        assert_eq!(decimal(100_000, 5), "1.00000");
    }
}
