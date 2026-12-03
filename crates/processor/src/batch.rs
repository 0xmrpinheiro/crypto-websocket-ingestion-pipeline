use crypto_shared::{NormalizedMessage, OrderLevel};
use std::collections::HashMap;

/// One Kafka message. `message` holds the reason when it cannot be used.
pub struct Entry {
    pub key: Vec<u8>,
    pub payload: Vec<u8>,
    pub message: Result<NormalizedMessage, String>,
}

/// Messages read from Kafka but not yet stored, and how far each partition was read.
#[derive(Default)]
pub struct Batch {
    entries: Vec<Entry>,
    last_offsets: HashMap<(String, i32), i64>,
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

        let message = decode(payload);
        let decoded = message.is_ok();
        self.entries.push(Entry { key: key.to_vec(), payload: payload.to_vec(), message });
        decoded
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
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
    }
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
            check_id("trade_id", trade.trade_id)?;
            check_decimal("price", &trade.price)?;
            check_decimal("quantity", &trade.quantity)
        }
        NormalizedMessage::OrderBook(book) => {
            check_id("first_update_id", book.first_update_id)?;
            check_id("final_update_id", book.final_update_id)?;
            book.bids.iter().chain(&book.asks).try_for_each(|OrderLevel { price, quantity }| {
                check_decimal("level price", price)?;
                check_decimal("level quantity", quantity)
            })
        }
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
