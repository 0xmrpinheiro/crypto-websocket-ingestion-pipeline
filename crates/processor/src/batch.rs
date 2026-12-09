use crypto_shared::{NormalizedMessage, OrderLevel};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

/// Longest symbol or stream name. PostgreSQL cannot index very long texts.
const MAX_NAME_BYTES: usize = 200;
/// Longest reason for the log and the DLQ. It can quote a bad value of any size.
const MAX_REASON_BYTES: usize = 1000;

/// One Kafka message. `message` holds the reason when it cannot be used.
pub struct Entry {
    /// Where it was read: topic/partition/offset.
    pub source: String,
    pub key: Vec<u8>,
    pub payload: Vec<u8>,
    pub message: Result<NormalizedMessage, String>,
}

/// Messages read from Kafka but not yet stored, and how far each partition was read.
#[derive(Default)]
pub struct Batch {
    entries: Vec<Entry>,
    last_offsets: HashMap<(String, i32), i64>,
    /// Indexes of the entries that the DLQ has confirmed, so that a retry skips them.
    in_dlq: Mutex<HashSet<usize>>,
}

impl Batch {
    /// Add a message. Returns whether it could be decoded.
    pub fn push(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        key: &[u8],
        payload: &[u8],
    ) -> bool {
        let last = self.last_offsets.entry((topic.to_string(), partition)).or_insert(offset);
        *last = offset.max(*last);

        let source = format!("{topic}/{partition}/{offset}");
        let message = decode(payload).map_err(|reason| shorten(&reason));
        let decoded = message.is_ok();
        self.entries.push(Entry { source, key: key.to_vec(), payload: payload.to_vec(), message });
        decoded
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn is_in_dlq(&self, index: usize) -> bool {
        self.in_dlq.lock().expect("not poisoned").contains(&index)
    }

    pub fn mark_in_dlq(&self, index: usize) {
        self.in_dlq.lock().expect("not poisoned").insert(index);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Where reading must continue once everything in this batch is stored.
    pub fn next_offsets(&self) -> impl Iterator<Item = (&str, i32, i64)> {
        self.last_offsets
            .iter()
            .map(|((topic, partition), offset)| (topic.as_str(), *partition, offset + 1))
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.last_offsets.clear();
        self.in_dlq.lock().expect("not poisoned").clear();
    }
}

pub fn shorten(reason: &str) -> String {
    reason[..reason.floor_char_boundary(MAX_REASON_BYTES)].to_string()
}

fn decode(payload: &[u8]) -> Result<NormalizedMessage, String> {
    let message =
        serde_json::from_slice(payload).map_err(|error| format!("cannot decode: {error}"))?;
    validate(&message)?;
    Ok(message)
}

/// Reject values that PostgreSQL could not store, or would store as something else.
fn validate(message: &NormalizedMessage) -> Result<(), String> {
    match message {
        NormalizedMessage::Trade(trade) => {
            check_name("stream_id", &trade.stream_id)?;
            check_name("symbol", &trade.symbol)?;
            check_id("trade_id", trade.trade_id)?;
            check_decimal("price", &trade.price)?;
            check_decimal("quantity", &trade.quantity)
        }
        NormalizedMessage::OrderBook(book) => {
            check_name("stream_id", &book.stream_id)?;
            check_name("symbol", &book.symbol)?;
            check_id("first_update_id", book.first_update_id)?;
            check_id("final_update_id", book.final_update_id)?;
            book.bids.iter().chain(&book.asks).try_for_each(|OrderLevel { price, quantity }| {
                check_decimal("level price", price)?;
                check_decimal("level quantity", quantity)
            })
        }
        NormalizedMessage::AggTrade(trade) => {
            check_name("stream_id", &trade.stream_id)?;
            check_name("symbol", &trade.symbol)?;
            check_id("agg_trade_id", trade.agg_trade_id)?;
            check_id("first_trade_id", trade.first_trade_id)?;
            check_id("last_trade_id", trade.last_trade_id)?;
            check_decimal("price", &trade.price)?;
            check_decimal("quantity", &trade.quantity)
        }
        NormalizedMessage::Kline(kline) => {
            check_name("stream_id", &kline.stream_id)?;
            check_name("symbol", &kline.symbol)?;
            check_name("interval", &kline.interval)?;
            check_id("trade_count", kline.trade_count)?;
            [
                ("open", &kline.open),
                ("high", &kline.high),
                ("low", &kline.low),
                ("close", &kline.close),
                ("volume", &kline.volume),
                ("quote_volume", &kline.quote_volume),
                ("taker_buy_volume", &kline.taker_buy_volume),
                ("taker_buy_quote_volume", &kline.taker_buy_quote_volume),
            ]
            .into_iter()
            .try_for_each(|(name, value)| check_decimal(name, value))
        }
    }
}

fn check_name(name: &str, value: &str) -> Result<(), String> {
    if value.len() <= MAX_NAME_BYTES {
        Ok(())
    } else {
        Err(format!("{name} has {} bytes, more than {MAX_NAME_BYTES}", value.len()))
    }
}

/// The database columns are signed 64-bit integers.
fn check_id(name: &str, value: u64) -> Result<(), String> {
    i64::try_from(value).map(|_| ()).map_err(|_| format!("{name} {value} is too large"))
}

/// Digits with an optional decimal part: no sign, exponent, NaN or infinity.
fn check_decimal(name: &str, value: &str) -> Result<(), String> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, "0"));
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if digits(whole) && digits(fraction) {
        Ok(())
    } else {
        Err(format!("{name} {value:?} is not a plain decimal number"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trade(price: &str, trade_id: u64) -> Vec<u8> {
        format!(
            r#"{{"Trade":{{"stream_id":"btcusdt@trade","symbol":"BTCUSDT","trade_id":{trade_id},
                "price":"{price}","quantity":"0.001","timestamp":1,"is_buyer_maker":true}}}}"#
        )
        .into_bytes()
    }

    #[test]
    fn continues_after_the_highest_offset_of_each_partition() {
        let mut batch = Batch::default();
        batch.push("trades", 0, 7, b"", &trade("1.0", 1));
        batch.push("trades", 0, 9, b"", b"not json");
        batch.push("trades", 0, 8, b"", &trade("1.0", 2));
        batch.push("trades", 1, 3, b"", &trade("1.0", 3));
        batch.push("books", 0, 0, b"", &trade("1.0", 4));

        let mut offsets: Vec<_> = batch.next_offsets().collect();
        offsets.sort();
        assert_eq!(offsets, [("books", 0, 1), ("trades", 0, 10), ("trades", 1, 4)]);

        batch.clear();
        assert!(batch.is_empty());
        assert_eq!(batch.next_offsets().count(), 0);
    }

    #[test]
    fn keeps_unusable_messages_with_the_reason() {
        let mut batch = Batch::default();
        assert!(batch.push("trades", 0, 0, b"k", &trade("1.0", 1)));
        assert!(!batch.push("trades", 0, 1, b"k", &trade("abc", 2)));
        assert!(!batch.push("trades", 0, 2, b"k", &trade("1.0", u64::MAX)));
        assert!(!batch.push("trades", 0, 3, b"k", b""));

        let reason = |n: usize| batch.entries()[n].message.as_ref().unwrap_err().as_str();
        assert_eq!(reason(1), r#"price "abc" is not a plain decimal number"#);
        assert_eq!(reason(2), "trade_id 18446744073709551615 is too large");
        assert!(reason(3).starts_with("cannot decode"));
        assert_eq!(batch.entries()[1].payload, trade("abc", 2));
    }

    #[test]
    fn names_the_source_and_shortens_the_reason() {
        let mut batch = Batch::default();
        batch.push("trades", 3, 42, b"k", &trade(&"é".repeat(300_000), 1));
        let entry = &batch.entries()[0];
        assert_eq!(entry.source, "trades/3/42");
        let reason = entry.message.as_ref().unwrap_err();
        assert!(reason.starts_with("price \"éé") && reason.len() <= 1000, "{}", reason.len());
    }

    #[test]
    fn checks_every_field_of_a_trade() {
        let good = String::from_utf8(trade("1.0", 1)).unwrap();
        assert!(decode(good.as_bytes()).is_ok());
        let long = "x".repeat(201);
        for (field, value) in
            [("quantity", "abc"), ("symbol", long.as_str()), ("stream_id", long.as_str())]
        {
            let mut json: serde_json::Value = serde_json::from_str(&good).unwrap();
            json["Trade"][field] = value.into();
            let reason = decode(json.to_string().as_bytes()).unwrap_err();
            assert!(reason.starts_with(field), "{reason}");
        }
    }

    #[test]
    fn checks_every_field_of_an_order_book() {
        type Change = fn(&mut serde_json::Value);
        let book = |change: Change| {
            let mut json = serde_json::json!({
                "stream_id": "s", "symbol": "S", "timestamp": 1, "first_update_id": 1,
                "final_update_id": 2, "bids": [{"price": "1", "quantity": "2"}],
                "asks": [{"price": "3", "quantity": "4"}],
            });
            change(&mut json);
            decode(serde_json::json!({ "OrderBook": json }).to_string().as_bytes())
        };
        assert!(book(|_| {}).is_ok());
        let cases: [(Change, &str); 8] = [
            (|b| b["first_update_id"] = u64::MAX.into(), "first_update_id"),
            (|b| b["final_update_id"] = u64::MAX.into(), "final_update_id"),
            (|b| b["bids"][0]["price"] = "NaN".into(), "level price"),
            (|b| b["bids"][0]["quantity"] = "".into(), "level quantity"),
            (|b| b["asks"][0]["price"] = "-1".into(), "level price"),
            (|b| b["asks"][0]["quantity"] = "1e5".into(), "level quantity"),
            (|b| b["symbol"] = "x".repeat(201).into(), "symbol"),
            (|b| b["stream_id"] = "x".repeat(201).into(), "stream_id"),
        ];
        for (change, start) in cases {
            let reason = book(change).unwrap_err();
            assert!(reason.starts_with(start), "{start}: {reason}");
        }
    }

    /// Every field named here is refused when it holds `bad`, and named in the reason.
    fn refuses_each(good: serde_json::Value, bad: &[(&str, serde_json::Value)]) {
        assert!(decode(good.to_string().as_bytes()).is_ok(), "{good}");
        let (kind, _) = good.as_object().unwrap().iter().next().unwrap();
        for (field, value) in bad {
            let mut json = good.clone();
            json[kind][field] = value.clone();
            let reason = decode(json.to_string().as_bytes()).unwrap_err();
            assert!(reason.starts_with(field), "{field}: {reason}");
        }
    }

    #[test]
    fn checks_every_field_of_an_aggregate_trade() {
        let good = serde_json::json!({ "AggTrade": {
            "stream_id": "s", "symbol": "S", "agg_trade_id": 1, "price": "1.5", "quantity": "2",
            "first_trade_id": 3, "last_trade_id": 4, "timestamp": 1, "is_buyer_maker": true,
            "event_time": 1,
        }});
        let (too_large, long) = (serde_json::json!(u64::MAX), serde_json::json!("x".repeat(201)));
        refuses_each(
            good,
            &[
                ("agg_trade_id", too_large.clone()),
                ("first_trade_id", too_large.clone()),
                ("last_trade_id", too_large),
                ("price", "1e5".into()),
                ("quantity", "".into()),
                ("symbol", long.clone()),
                ("stream_id", long),
            ],
        );
    }

    #[test]
    fn checks_every_field_of_a_kline() {
        let good = serde_json::json!({ "Kline": {
            "stream_id": "s", "symbol": "S", "interval": "1m", "open_time": 0, "close_time": 59999,
            "open": "1", "high": "2", "low": "0.5", "close": "1.5", "volume": "10",
            "quote_volume": "12.5", "taker_buy_volume": "4", "taker_buy_quote_volume": "5",
            "trade_count": 7, "first_trade_id": -1, "last_trade_id": -1, "is_closed": true,
            "event_time": 60000,
        }});
        let long = serde_json::json!("x".repeat(201));
        refuses_each(
            good,
            &[
                ("open", "-1".into()),
                ("high", "NaN".into()),
                ("low", "".into()),
                ("close", "1,5".into()),
                ("volume", "1e5".into()),
                ("quote_volume", "Infinity".into()),
                ("taker_buy_volume", ".5".into()),
                ("taker_buy_quote_volume", "+1".into()),
                ("trade_count", serde_json::json!(u64::MAX)),
                ("interval", long.clone()),
                ("symbol", long.clone()),
                ("stream_id", long),
            ],
        );
    }

    #[test]
    fn accepts_only_plain_decimals() {
        for good in ["0", "65000.00", "0.00000001", "007.5"] {
            assert_eq!(check_decimal("price", good), Ok(()), "{good}");
        }
        for bad in ["", ".", "1.", ".5", "-1", "+1", "1e5", "NaN", "Infinity", "1,5", " 1", "1.2.3"]
        {
            assert!(check_decimal("price", bad).is_err(), "{bad}");
        }
    }
}
