//! Finds holes in the event streams. Holes are counted and logged, never filled.
//!
//! Binance numbers the trades of each symbol 1, 2, 3, ... (`t`), and the aggregate
//! trades the same way (`a`). Each order-book update covers the update ids `U` to `u`,
//! so the next one starts at `u + 1`. Candles have no such ids and are not checked.
//!
//! Only the symbols and streams that the collector asked for are followed. The names
//! in the events come from the server, so this keeps the memory and the metric labels
//! to that list.

use crypto_shared::NormalizedMessage;
use std::collections::HashMap;

/// A jump of more than this many ids, forward or back, is not taken as a gap. The
/// numbering is taken to start again at the new id. So one wrong id (such as
/// 2^64 - 1) does not add billions of missed ids and does not stop the checks for the
/// ids that follow. For scale: one busy symbol used about 17 million trade ids a day
/// in the recording that the README describes.
pub const MAX_JUMP: u64 = 1_000_000_000;

/// What [`Continuity::check`] found out about an event, when it is worth reporting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Finding {
    /// Events are missing before this one.
    Gap(Gap),
    /// The id moved by more than [`MAX_JUMP`]. Checks go on from the new id.
    Reset(Reset),
    /// The event was not checked.
    Skipped(Skipped),
}

/// Events that should have come between two received events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gap {
    /// `trade`, `aggTrade` or `depth`.
    pub kind: &'static str,
    /// The symbol for trades and aggregate trades, the stream for order-book updates.
    pub key: String,
    /// The id that was due.
    pub expected: u64,
    /// The first id that came instead.
    pub received: u64,
    /// The previous event came on an earlier connection.
    pub across_reconnect: bool,
}

impl Gap {
    /// How many trade ids, aggregate trade ids or update ids are missing.
    pub fn missing(&self) -> u64 {
        self.received - self.expected
    }
}

/// An id that moved too far from the one before it: see [`MAX_JUMP`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reset {
    /// `trade`, `aggTrade` or `depth`.
    pub kind: &'static str,
    /// The symbol for trades and aggregate trades, the stream for order-book updates.
    pub key: String,
    /// The last id before the jump.
    pub previous: u64,
    /// The first id of the event that jumped.
    pub received: u64,
}

/// An event that was not checked for gaps. It is still sent to Kafka.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    /// `trade`, `aggTrade` or `depth`.
    pub kind: &'static str,
    /// The symbol or stream named in the event.
    pub key: String,
    pub reason: SkipReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    /// A symbol (trades, aggregate trades) or stream (order-book updates) that the
    /// collector did not ask for.
    UnexpectedStream,
    /// An order-book update whose first id `U` is larger than its last id `u`.
    FirstIdAfterLast,
}

impl SkipReason {
    pub const ALL: [SkipReason; 2] = [SkipReason::UnexpectedStream, SkipReason::FirstIdAfterLast];

    /// The value of the `reason` label.
    pub fn label(self) -> &'static str {
        match self {
            SkipReason::UnexpectedStream => "unexpected_stream",
            SkipReason::FirstIdAfterLast => "first_id_after_last",
        }
    }
}

/// The last id seen per symbol (trades, aggregate trades) and per stream (order-book
/// updates).
///
/// It is kept across reconnects, so that a hole caused by a reconnect is found too.
/// The first event of each symbol and stream after the collector starts is never a gap.
#[derive(Debug)]
pub struct Continuity {
    connection: u64,
    /// key -> (last id, connection it came on), `None` before the first event.
    trades: HashMap<String, Option<(u64, u64)>>,
    agg_trades: HashMap<String, Option<(u64, u64)>>,
    depth: HashMap<String, Option<(u64, u64)>>,
}

impl Continuity {
    /// Follow these streams, such as `btcusdt@trade` and `btcusdt@depth@100ms`.
    /// Trades and aggregate trades are followed per symbol, in upper case as Binance
    /// sends it. Candles (`btcusdt@kline_1m`) are not followed.
    pub fn new(streams: &[String]) -> Self {
        let mut trades = HashMap::new();
        let mut agg_trades = HashMap::new();
        let mut depth = HashMap::new();
        for stream in streams {
            if let Some(symbol) = stream.strip_suffix("@trade") {
                trades.insert(symbol.to_uppercase(), None);
            } else if let Some(symbol) = stream.strip_suffix("@aggTrade") {
                agg_trades.insert(symbol.to_uppercase(), None);
            } else if !stream.ends_with("@kline_1m") {
                depth.insert(stream.clone(), None);
            }
        }
        Self { connection: 0, trades, agg_trades, depth }
    }

    /// Note that the events from now on come on a new connection.
    pub fn new_connection(&mut self) {
        self.connection += 1;
    }

    /// Note the event and say what is wrong with it, if anything.
    pub fn check(&mut self, message: &NormalizedMessage) -> Option<Finding> {
        let connection = self.connection;
        let (kind, map, key, first, last) = match message {
            NormalizedMessage::Trade(trade) => {
                ("trade", &mut self.trades, &trade.symbol, trade.trade_id, trade.trade_id)
            }
            NormalizedMessage::AggTrade(trade) => (
                "aggTrade",
                &mut self.agg_trades,
                &trade.symbol,
                trade.agg_trade_id,
                trade.agg_trade_id,
            ),
            NormalizedMessage::OrderBook(book) => (
                "depth",
                &mut self.depth,
                &book.stream_id,
                book.first_update_id,
                book.final_update_id,
            ),
            NormalizedMessage::Kline(_) => return None,
        };
        let skip = |reason| Some(Finding::Skipped(Skipped { kind, key: key.clone(), reason }));

        let Some(entry) = map.get_mut(key) else {
            return skip(SkipReason::UnexpectedStream);
        };
        if first > last {
            return skip(SkipReason::FirstIdAfterLast);
        }
        let Some((previous, previous_connection)) = entry else {
            *entry = Some((last, connection));
            return None;
        };

        let reset =
            |previous| Finding::Reset(Reset { kind, key: key.clone(), previous, received: first });
        let finding = if last <= *previous {
            // An event that was already seen, or an older one: nothing to learn from it,
            // unless it is so much older that the numbering must have started again.
            if *previous - last <= MAX_JUMP {
                return None;
            }
            Some(reset(*previous))
        } else {
            // `previous < last`, so this does not overflow.
            let expected = *previous + 1;
            match first.checked_sub(expected) {
                Some(missing) if missing > MAX_JUMP => Some(reset(*previous)),
                Some(missing) if missing > 0 => Some(Finding::Gap(Gap {
                    kind,
                    key: key.clone(),
                    expected,
                    received: first,
                    across_reconnect: *previous_connection != connection,
                })),
                _ => None,
            }
        };
        *entry = Some((last, connection));
        finding
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crypto_shared::{AggTrade, Kline, OrderBookUpdate, Trade};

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

    fn agg_trade(symbol: &str, id: u64) -> NormalizedMessage {
        NormalizedMessage::AggTrade(AggTrade {
            stream_id: format!("{}@aggTrade", symbol.to_lowercase()),
            symbol: symbol.to_string(),
            agg_trade_id: id,
            price: "1".to_string(),
            quantity: "1".to_string(),
            first_trade_id: 1,
            last_trade_id: 1,
            timestamp: 0,
            is_buyer_maker: false,
            event_time: 0,
        })
    }

    fn kline(symbol: &str, open_time: i64) -> NormalizedMessage {
        let price = "1".to_string();
        NormalizedMessage::Kline(Kline {
            stream_id: format!("{}@kline_1m", symbol.to_lowercase()),
            symbol: symbol.to_string(),
            interval: "1m".to_string(),
            open_time,
            close_time: open_time + 59_999,
            open: price.clone(),
            high: price.clone(),
            low: price.clone(),
            close: price.clone(),
            volume: price.clone(),
            quote_volume: price.clone(),
            taker_buy_volume: price.clone(),
            taker_buy_quote_volume: price,
            trade_count: 0,
            first_trade_id: -1,
            last_trade_id: -1,
            is_closed: true,
            event_time: open_time + 60_000,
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

    /// Follows trades of BTCUSDT and ETHUSDT, aggregate trades of BTCUSDT and two
    /// order-book streams of BTCUSDT. Reads the candles of BTCUSDT too.
    fn following() -> Continuity {
        let streams = [
            "btcusdt@trade",
            "ethusdt@trade",
            "btcusdt@aggTrade",
            "btcusdt@kline_1m",
            "btcusdt@depth@100ms",
            "btcusdt@depth",
        ];
        Continuity::new(&streams.map(String::from))
    }

    fn found_gap(finding: Option<Finding>) -> Gap {
        match finding {
            Some(Finding::Gap(gap)) => gap,
            other => panic!("expected a gap, got {other:?}"),
        }
    }

    #[test]
    fn consecutive_trades_have_no_gap() {
        let mut continuity = following();
        for id in 100..110 {
            assert_eq!(continuity.check(&trade("BTCUSDT", id)), None);
        }
    }

    #[test]
    fn counts_the_missing_trade_ids() {
        let mut continuity = following();
        continuity.check(&trade("BTCUSDT", 100));
        let found = found_gap(continuity.check(&trade("BTCUSDT", 104)));
        assert_eq!(found, gap("trade", "BTCUSDT", 101, 104, false));
        assert_eq!(found.missing(), 3);
        // Counting goes on from the new id.
        assert_eq!(continuity.check(&trade("BTCUSDT", 105)), None);
    }

    #[test]
    fn each_symbol_and_stream_is_followed_on_its_own() {
        let mut continuity = following();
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
        let mut continuity = following();
        continuity.new_connection();
        assert_eq!(continuity.check(&trade("BTCUSDT", 5_000_000)), None);
        assert_eq!(continuity.check(&depth("btcusdt@depth@100ms", 900, 950)), None);
    }

    #[test]
    fn order_book_updates_continue_at_the_next_update_id() {
        let mut continuity = following();
        let stream = "btcusdt@depth@100ms";
        continuity.check(&depth(stream, 400, 402));
        assert_eq!(continuity.check(&depth(stream, 403, 410)), None);
        let found = found_gap(continuity.check(&depth(stream, 420, 425)));
        assert_eq!(found, gap("depth", stream, 411, 420, false));
        assert_eq!(found.missing(), 9);
        assert_eq!(continuity.check(&depth(stream, 426, 426)), None);
    }

    #[test]
    fn repeated_and_older_events_are_not_gaps_and_do_not_move_back() {
        let mut continuity = following();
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
        let mut continuity = following();
        let stream = "btcusdt@depth@100ms";
        continuity.new_connection();
        continuity.check(&trade("BTCUSDT", 100));
        continuity.check(&depth(stream, 400, 402));

        continuity.new_connection();
        let found = found_gap(continuity.check(&trade("BTCUSDT", 130)));
        assert_eq!(found, gap("trade", "BTCUSDT", 101, 130, true));
        let found = found_gap(continuity.check(&depth(stream, 500, 510)));
        assert_eq!(found, gap("depth", stream, 403, 500, true));

        // Later holes on the same connection are not across a reconnect.
        let found = found_gap(continuity.check(&trade("BTCUSDT", 132)));
        assert_eq!(found, gap("trade", "BTCUSDT", 131, 132, false));
    }

    #[test]
    fn a_reconnect_without_a_hole_is_not_a_gap() {
        let mut continuity = following();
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
        let mut continuity = following();
        continuity.new_connection();
        continuity.check(&trade("BTCUSDT", 100));
        continuity.new_connection();
        assert_eq!(continuity.check(&trade("ETHUSDT", 900)), None);
        assert_eq!(found_gap(continuity.check(&trade("ETHUSDT", 902))).missing(), 1);
    }

    #[test]
    fn a_resent_event_after_a_reconnect_keeps_the_older_connection() {
        // The replay sends the same events again on a new connection; a hole after
        // them still lies between the two connections.
        let mut continuity = following();
        continuity.new_connection();
        continuity.check(&trade("BTCUSDT", 100));
        continuity.new_connection();
        assert_eq!(continuity.check(&trade("BTCUSDT", 100)), None);
        let found = found_gap(continuity.check(&trade("BTCUSDT", 105)));
        assert_eq!(found, gap("trade", "BTCUSDT", 101, 105, true));
    }

    fn skipped(kind: &'static str, key: &str, reason: SkipReason) -> Option<Finding> {
        Some(Finding::Skipped(Skipped { kind, key: key.to_string(), reason }))
    }

    #[test]
    fn symbols_and_streams_that_were_not_asked_for_are_skipped() {
        let mut continuity = following();
        let unexpected = SkipReason::UnexpectedStream;
        for id in [1, 5, 9] {
            assert_eq!(
                continuity.check(&trade("XRPUSDT", id)),
                skipped("trade", "XRPUSDT", unexpected)
            );
        }
        // Trades are followed per symbol, not per stream name.
        assert_eq!(continuity.check(&trade("btcusdt", 1)), skipped("trade", "btcusdt", unexpected));
        assert_eq!(
            continuity.check(&depth("ethusdt@depth@100ms", 1, 2)),
            skipped("depth", "ethusdt@depth@100ms", unexpected)
        );
        assert_eq!(
            continuity.check(&depth("BTCUSDT", 1, 2)),
            skipped("depth", "BTCUSDT", unexpected)
        );

        // Many made-up names take no memory.
        for n in 0..10_000 {
            continuity.check(&trade(&format!("S{n}"), 1));
            continuity.check(&depth(&format!("s{n}@depth"), 1, 1));
        }
        assert_eq!(continuity.trades.len(), 2);
        assert_eq!(continuity.agg_trades.len(), 1);
        assert_eq!(continuity.depth.len(), 2);

        // The streams that were asked for are still checked.
        continuity.check(&trade("BTCUSDT", 10));
        assert_eq!(found_gap(continuity.check(&trade("BTCUSDT", 12))).missing(), 1);
    }

    #[test]
    fn an_update_whose_first_id_is_after_its_last_is_skipped() {
        let mut continuity = following();
        let stream = "btcusdt@depth@100ms";
        let reason = SkipReason::FirstIdAfterLast;
        // Also as the first event: it does not set the starting point.
        assert_eq!(continuity.check(&depth(stream, 9, 3)), skipped("depth", stream, reason));
        continuity.check(&depth(stream, 400, 402));
        assert_eq!(continuity.check(&depth(stream, 420, 410)), skipped("depth", stream, reason));
        // It did not move the last id: the next update follows on from 402.
        assert_eq!(continuity.check(&depth(stream, 403, 411)), None);
        assert_eq!(continuity.check(&depth(stream, 412, 412)), None);
    }

    fn reset(kind: &'static str, key: &str, previous: u64, received: u64) -> Option<Finding> {
        Some(Finding::Reset(Reset { kind, key: key.to_string(), previous, received }))
    }

    #[test]
    fn a_huge_jump_starts_the_numbering_again_and_checks_go_on() {
        let mut continuity = following();
        continuity.check(&trade("BTCUSDT", 100));
        // One wrong id is not a gap of 2^64 ids ...
        assert_eq!(
            continuity.check(&trade("BTCUSDT", u64::MAX)),
            reset("trade", "BTCUSDT", 100, u64::MAX)
        );
        // ... and does not hide the real ids that follow.
        assert_eq!(
            continuity.check(&trade("BTCUSDT", 101)),
            reset("trade", "BTCUSDT", u64::MAX, 101)
        );
        assert_eq!(continuity.check(&trade("BTCUSDT", 102)), None);
        let found = found_gap(continuity.check(&trade("BTCUSDT", 105)));
        assert_eq!(found, gap("trade", "BTCUSDT", 103, 105, false));

        let stream = "btcusdt@depth";
        continuity.check(&depth(stream, 1, 5));
        let far = 6 + MAX_JUMP + 1;
        assert_eq!(continuity.check(&depth(stream, far, far + 3)), reset("depth", stream, 5, far));
        assert_eq!(continuity.check(&depth(stream, far + 4, far + 4)), None);
        assert_eq!(found_gap(continuity.check(&depth(stream, far + 7, far + 7))).missing(), 2);
    }

    #[test]
    fn aggregate_trades_are_followed_per_symbol_apart_from_trades() {
        let mut continuity = following();
        continuity.check(&trade("BTCUSDT", 100));
        assert_eq!(continuity.check(&agg_trade("BTCUSDT", 7)), None);
        assert_eq!(continuity.check(&agg_trade("BTCUSDT", 8)), None);
        let found = found_gap(continuity.check(&agg_trade("BTCUSDT", 11)));
        assert_eq!(found, gap("aggTrade", "BTCUSDT", 9, 11, false));
        assert_eq!(found.missing(), 2);
        // The trade ids go on from their own last id.
        assert_eq!(continuity.check(&trade("BTCUSDT", 101)), None);
        assert_eq!(
            continuity.check(&agg_trade("ETHUSDT", 1)),
            skipped("aggTrade", "ETHUSDT", SkipReason::UnexpectedStream)
        );
    }

    #[test]
    fn candles_are_not_checked() {
        let mut continuity = following();
        for open_time in [0, 60_000, 300_000, 60_000] {
            assert_eq!(continuity.check(&kline("BTCUSDT", open_time)), None);
            assert_eq!(continuity.check(&kline("XRPUSDT", open_time)), None);
        }
        assert_eq!(continuity.depth.len(), 2);
    }

    #[test]
    fn a_jump_of_exactly_the_limit_is_still_a_gap() {
        let mut continuity = following();
        continuity.check(&trade("BTCUSDT", 1));
        let found = found_gap(continuity.check(&trade("BTCUSDT", 2 + MAX_JUMP)));
        assert_eq!(found.missing(), MAX_JUMP);
        // Back by exactly the limit: an old event, not a new start.
        assert_eq!(continuity.check(&trade("BTCUSDT", 2)), None);
        assert_eq!(
            continuity.check(&trade("BTCUSDT", 1)),
            reset("trade", "BTCUSDT", 2 + MAX_JUMP, 1)
        );
        assert_eq!(continuity.check(&trade("BTCUSDT", 2)), None);
    }
}
