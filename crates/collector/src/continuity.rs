//! Finds holes in the event streams. Holes are counted and logged, never filled.
//!
//! Binance numbers the trades of each symbol 1, 2, 3, ... (`t`), and each order-book
//! update covers the update ids `U` to `u`, so the next one starts at `u + 1`.

use crypto_shared::NormalizedMessage;
use std::collections::HashMap;

/// Events that should have come between two received events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gap {
    /// `trade` or `depth`.
    pub kind: &'static str,
    /// The symbol for trades, the stream for order-book updates.
    pub key: String,
    /// The id that was due.
    pub expected: u64,
    /// The first id that came instead.
    pub received: u64,
    /// The previous event came on an earlier connection.
    pub across_reconnect: bool,
}

impl Gap {
    /// How many trade ids or update ids are missing.
    pub fn missing(&self) -> u64 {
        self.received - self.expected
    }
}

/// The last id seen per symbol (trades) and per stream (order-book updates).
///
/// It is kept across reconnects, so that a hole caused by a reconnect is found too.
/// It starts empty: the first event after the collector starts is never a gap.
#[derive(Debug, Default)]
pub struct Continuity {
    connection: u64,
    /// key -> (last id, connection it came on)
    trades: HashMap<String, (u64, u64)>,
    depth: HashMap<String, (u64, u64)>,
}

impl Continuity {
    /// Note that the events from now on come on a new connection.
    pub fn new_connection(&mut self) {
        self.connection += 1;
    }

    /// Note the event and return the hole before it, if there is one.
    pub fn check(&mut self, message: &NormalizedMessage) -> Option<Gap> {
        let connection = self.connection;
        let (kind, map, key, first, last) = match message {
            NormalizedMessage::Trade(trade) => {
                ("trade", &mut self.trades, &trade.symbol, trade.trade_id, trade.trade_id)
            }
            NormalizedMessage::OrderBook(book) => (
                "depth",
                &mut self.depth,
                &book.stream_id,
                book.first_update_id,
                book.final_update_id,
            ),
        };

        let Some((previous, previous_connection)) = map.get_mut(key) else {
            map.insert(key.clone(), (last, connection));
            return None;
        };
        // An event that was already seen, or an older one: nothing to learn from it.
        if last <= *previous {
            return None;
        }
        let expected = *previous + 1;
        let gap = (first > expected).then(|| Gap {
            kind,
            key: key.clone(),
            expected,
            received: first,
            across_reconnect: *previous_connection != connection,
        });
        *previous = last;
        *previous_connection = connection;
        gap
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crypto_shared::{OrderBookUpdate, Trade};

    fn trade(symbol: &str, id: u64) -> NormalizedMessage {
        NormalizedMessage::Trade(Trade {
            stream_id: format!("{}@trade", symbol.to_lowercase()),
            symbol: symbol.to_string(),
            trade_id: id,
            price: "1".to_string(),
            quantity: "1".to_string(),
            timestamp: 0,
            is_buyer_maker: false,
            event_time: None,
        })
    }

    fn depth(stream: &str, first: u64, last: u64) -> NormalizedMessage {
        NormalizedMessage::OrderBook(OrderBookUpdate {
            stream_id: stream.to_string(),
            symbol: "BTCUSDT".to_string(),
            timestamp: 0,
            first_update_id: first,
            final_update_id: last,
            bids: Vec::new(),
            asks: Vec::new(),
        })
    }

    fn gap(kind: &'static str, key: &str, expected: u64, received: u64, across: bool) -> Gap {
        Gap { kind, key: key.to_string(), expected, received, across_reconnect: across }
    }

    #[test]
    fn consecutive_trades_have_no_gap() {
        let mut continuity = Continuity::default();
        for id in 100..110 {
            assert_eq!(continuity.check(&trade("BTCUSDT", id)), None);
        }
    }

    #[test]
    fn counts_the_missing_trade_ids() {
        let mut continuity = Continuity::default();
        continuity.check(&trade("BTCUSDT", 100));
        let found = continuity.check(&trade("BTCUSDT", 104)).unwrap();
        assert_eq!(found, gap("trade", "BTCUSDT", 101, 104, false));
        assert_eq!(found.missing(), 3);
        // Counting goes on from the new id.
        assert_eq!(continuity.check(&trade("BTCUSDT", 105)), None);
    }

    #[test]
    fn each_symbol_and_stream_is_followed_on_its_own() {
        let mut continuity = Continuity::default();
        continuity.check(&trade("BTCUSDT", 100));
        continuity.check(&trade("ETHUSDT", 7));
        continuity.check(&depth("btcusdt@depth@100ms", 1, 5));
        continuity.check(&depth("btcusdt@depth", 1, 9));
        assert_eq!(continuity.check(&trade("ETHUSDT", 8)), None);
        assert_eq!(continuity.check(&trade("BTCUSDT", 101)), None);
        assert_eq!(continuity.check(&depth("btcusdt@depth", 10, 12)), None);
        assert_eq!(continuity.check(&depth("btcusdt@depth@100ms", 6, 6)), None);
    }

    #[test]
    fn the_first_event_is_never_a_gap() {
        let mut continuity = Continuity::default();
        continuity.new_connection();
        assert_eq!(continuity.check(&trade("BTCUSDT", 5_000_000)), None);
        assert_eq!(continuity.check(&depth("btcusdt@depth@100ms", 900, 950)), None);
    }

    #[test]
    fn order_book_updates_continue_at_the_next_update_id() {
        let mut continuity = Continuity::default();
        let stream = "btcusdt@depth@100ms";
        continuity.check(&depth(stream, 400, 402));
        assert_eq!(continuity.check(&depth(stream, 403, 410)), None);
        let found = continuity.check(&depth(stream, 420, 425)).unwrap();
        assert_eq!(found, gap("depth", stream, 411, 420, false));
        assert_eq!(found.missing(), 9);
        assert_eq!(continuity.check(&depth(stream, 426, 426)), None);
    }

    #[test]
    fn repeated_and_older_events_are_not_gaps_and_do_not_move_back() {
        let mut continuity = Continuity::default();
        continuity.check(&trade("BTCUSDT", 100));
        assert_eq!(continuity.check(&trade("BTCUSDT", 100)), None);
        assert_eq!(continuity.check(&trade("BTCUSDT", 50)), None);
        assert_eq!(continuity.check(&trade("BTCUSDT", 101)), None);

        let stream = "btcusdt@depth@100ms";
        continuity.check(&depth(stream, 400, 402));
        assert_eq!(continuity.check(&depth(stream, 400, 402)), None);
        // Overlaps the last update: no gap.
        assert_eq!(continuity.check(&depth(stream, 401, 405)), None);
        assert_eq!(continuity.check(&depth(stream, 406, 406)), None);
    }

    #[test]
    fn a_hole_over_a_reconnect_is_found_and_marked() {
        let mut continuity = Continuity::default();
        let stream = "btcusdt@depth@100ms";
        continuity.new_connection();
        continuity.check(&trade("BTCUSDT", 100));
        continuity.check(&depth(stream, 400, 402));

        continuity.new_connection();
        let found = continuity.check(&trade("BTCUSDT", 130)).unwrap();
        assert_eq!(found, gap("trade", "BTCUSDT", 101, 130, true));
        let found = continuity.check(&depth(stream, 500, 510)).unwrap();
        assert_eq!(found, gap("depth", stream, 403, 500, true));

        // Later holes on the same connection are not across a reconnect.
        let found = continuity.check(&trade("BTCUSDT", 132)).unwrap();
        assert_eq!(found, gap("trade", "BTCUSDT", 131, 132, false));
    }

    #[test]
    fn a_reconnect_without_a_hole_is_not_a_gap() {
        let mut continuity = Continuity::default();
        continuity.new_connection();
        continuity.check(&trade("BTCUSDT", 100));
        continuity.new_connection();
        assert_eq!(continuity.check(&trade("BTCUSDT", 101)), None);
        // The replay sends the same events on every connection.
        continuity.new_connection();
        assert_eq!(continuity.check(&trade("BTCUSDT", 100)), None);
        assert_eq!(continuity.check(&trade("BTCUSDT", 101)), None);
        assert_eq!(continuity.check(&trade("BTCUSDT", 102)), None);
    }

    #[test]
    fn a_symbol_first_seen_after_a_reconnect_has_no_gap() {
        let mut continuity = Continuity::default();
        continuity.new_connection();
        continuity.check(&trade("BTCUSDT", 100));
        continuity.new_connection();
        assert_eq!(continuity.check(&trade("ETHUSDT", 900)), None);
        assert_eq!(continuity.check(&trade("ETHUSDT", 902)).unwrap().missing(), 1);
    }
}
