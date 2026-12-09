use serde::{Deserialize, Serialize};

/// A normalized order-book delta from the Binance Spot diff-depth stream.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderBookUpdate {
    pub stream_id: String,
    pub symbol: String,
    pub timestamp: i64,
    pub first_update_id: u64,
    pub final_update_id: u64,
    pub bids: Vec<OrderLevel>,
    pub asks: Vec<OrderLevel>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderLevel {
    pub price: String,
    pub quantity: String,
}

/// A normalized trade event from Binance trade stream.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Trade {
    pub stream_id: String,
    pub symbol: String,
    pub trade_id: u64,
    pub price: String,
    pub quantity: String,
    /// Trade time in milliseconds (Binance `T`).
    pub timestamp: i64,
    pub is_buyer_maker: bool,
    /// When the exchange sent the event, in milliseconds (Binance `E`). Missing in
    /// messages from earlier versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_time: Option<i64>,
}

/// An enum representing all normalized message types in the pipeline.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum NormalizedMessage {
    OrderBook(OrderBookUpdate),
    Trade(Trade),
}

impl NormalizedMessage {
    pub fn stream_id(&self) -> &str {
        match self {
            NormalizedMessage::OrderBook(ob) => &ob.stream_id,
            NormalizedMessage::Trade(t) => &t.stream_id,
        }
    }

    pub fn symbol(&self) -> Option<&str> {
        match self {
            NormalizedMessage::OrderBook(ob) => Some(&ob.symbol),
            NormalizedMessage::Trade(t) => Some(&t.symbol),
        }
    }

    pub fn timestamp(&self) -> i64 {
        match self {
            NormalizedMessage::OrderBook(ob) => ob.timestamp,
            NormalizedMessage::Trade(t) => t.timestamp,
        }
    }

    /// When the exchange sent the event, in milliseconds. For a trade from an earlier
    /// version without that field, the trade time.
    pub fn event_time(&self) -> i64 {
        match self {
            NormalizedMessage::OrderBook(ob) => ob.timestamp,
            NormalizedMessage::Trade(t) => t.event_time.unwrap_or(t.timestamp),
        }
    }

    /// `trade` or `depth`, the label of the lag metrics.
    pub fn kind(&self) -> &'static str {
        match self {
            NormalizedMessage::OrderBook(_) => "depth",
            NormalizedMessage::Trade(_) => "trade",
        }
    }

    pub fn id(&self) -> String {
        let base = format!("{}-{}", self.stream_id(), self.timestamp());
        match self {
            NormalizedMessage::OrderBook(ob) => {
                format!("{}-{}", base, ob.final_update_id)
            }
            NormalizedMessage::Trade(t) => {
                format!("{}-{}", base, t.trade_id)
            }
        }
    }
}

/// Raw Binance WebSocket stream event envelope.
#[derive(Debug, Clone, Deserialize)]
pub struct BinanceStreamEvent {
    pub stream: String,
    pub data: BinanceStreamData,
}

/// Untagged enum for Binance stream payload variants.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum BinanceStreamData {
    OrderBook(BinanceOrderBook),
    Trade(BinanceTrade),
}

/// Raw Binance Spot diff-depth event (not a partial-book snapshot).
#[derive(Debug, Clone, Deserialize)]
#[allow(non_snake_case)]
pub struct BinanceOrderBook {
    pub e: String,
    pub E: i64,
    pub s: String,
    pub U: u64,
    pub u: u64,
    pub b: Vec<[String; 2]>,
    pub a: Vec<[String; 2]>,
}

/// Raw Binance trade event.
#[derive(Debug, Clone, Deserialize)]
#[allow(non_snake_case)]
pub struct BinanceTrade {
    pub e: String,
    pub E: i64,
    pub s: String,
    pub t: u64,
    pub p: String,
    pub q: String,
    pub T: i64,
    pub m: bool,
}

/// One trade from Binance's REST API (`GET /api/v3/historicalTrades`), which the
/// collector fetches to fill a hole in the trade ids.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BinanceRestTrade {
    pub id: u64,
    pub price: String,
    pub qty: String,
    /// Trade time in milliseconds.
    pub time: i64,
    pub is_buyer_maker: bool,
}

impl BinanceRestTrade {
    /// The trade as the `<symbol>@trade` stream gives it, for `symbol` as Binance
    /// writes it, such as `BTCUSDT`. REST gives no event time.
    pub fn into_trade(self, symbol: &str) -> Trade {
        Trade {
            stream_id: format!("{}@trade", symbol.to_lowercase()),
            symbol: symbol.to_string(),
            trade_id: self.id,
            price: self.price,
            quantity: self.qty,
            timestamp: self.time,
            is_buyer_maker: self.is_buyer_maker,
            event_time: None,
        }
    }
}

impl From<BinanceOrderBook> for OrderBookUpdate {
    fn from(ob: BinanceOrderBook) -> Self {
        OrderBookUpdate {
            stream_id: ob.s.clone(),
            symbol: ob.s,
            timestamp: ob.E,
            first_update_id: ob.U,
            final_update_id: ob.u,
            bids: ob
                .b
                .into_iter()
                .map(|b| OrderLevel { price: b[0].clone(), quantity: b[1].clone() })
                .collect(),
            asks: ob
                .a
                .into_iter()
                .map(|a| OrderLevel { price: a[0].clone(), quantity: a[1].clone() })
                .collect(),
        }
    }
}

impl From<BinanceTrade> for Trade {
    fn from(trade: BinanceTrade) -> Self {
        Trade {
            stream_id: trade.s.clone(),
            symbol: trade.s,
            trade_id: trade.t,
            price: trade.p,
            quantity: trade.q,
            timestamp: trade.T,
            is_buyer_maker: trade.m,
            event_time: Some(trade.E),
        }
    }
}

impl From<BinanceStreamEvent> for NormalizedMessage {
    fn from(event: BinanceStreamEvent) -> Self {
        match event.data {
            BinanceStreamData::OrderBook(ob) => {
                let mut update = OrderBookUpdate::from(ob);
                update.stream_id = event.stream;
                NormalizedMessage::OrderBook(update)
            }
            BinanceStreamData::Trade(trade) => {
                let mut trade = Trade::from(trade);
                trade.stream_id = event.stream;
                NormalizedMessage::Trade(trade)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_binance_trade_without_order_ids() {
        let json = include_str!("../../../fixtures/binance-trade.json");
        let event = serde_json::from_str::<BinanceStreamEvent>(json).unwrap();
        let NormalizedMessage::Trade(trade) = event.into() else {
            panic!("expected a trade");
        };
        assert_eq!(trade.stream_id, "btcusdt@trade");
        assert_eq!(trade.symbol, "BTCUSDT");
        assert_eq!(trade.trade_id, 424242);
        assert_eq!(trade.quantity, "0.001");
    }

    fn trade_event(id: u64, maker: bool) -> NormalizedMessage {
        let json = format!(
            r#"{{"stream":"s@trade","data":{{"e":"trade","E":200,"s":"S","t":{id},
                "p":"1","q":"2","T":100,"m":{maker}}}}}"#
        );
        serde_json::from_str::<BinanceStreamEvent>(&json).unwrap().into()
    }

    #[test]
    fn keeps_the_trade_time_and_the_maker_side() {
        for maker in [true, false] {
            let NormalizedMessage::Trade(trade) = trade_event(1, maker) else {
                panic!("expected a trade");
            };
            assert_eq!((trade.timestamp, trade.is_buyer_maker), (100, maker));
            assert_eq!(trade.event_time, Some(200));
        }
    }

    #[test]
    fn event_time_is_the_exchange_send_time() {
        let message = trade_event(1, true);
        assert_eq!((message.event_time(), message.kind()), (200, "trade"));

        // A message written by an earlier version has no event time.
        let json = serde_json::to_string(&message).unwrap();
        assert!(json.contains(r#""event_time":200"#), "{json}");
        let old: NormalizedMessage =
            serde_json::from_str(&json.replace(r#","event_time":200"#, "")).unwrap();
        assert_eq!(old.event_time(), 100);

        let depth = include_str!("../../../fixtures/binance-depth.json");
        let depth: NormalizedMessage =
            serde_json::from_str::<BinanceStreamEvent>(depth).unwrap().into();
        assert_eq!((depth.event_time(), depth.kind()), (depth.timestamp(), "depth"));
    }

    #[test]
    fn trades_at_the_same_time_have_different_ids() {
        assert_eq!(trade_event(1, true).id(), trade_event(1, true).id());
        assert_ne!(trade_event(1, true).id(), trade_event(2, true).id());
    }

    #[test]
    fn parses_a_trade_without_the_unused_field_m() {
        let json = include_str!("../../../fixtures/binance-trade.json").replace(",\"M\":true", "");
        assert!(!json.contains("\"M\""));
        assert!(serde_json::from_str::<BinanceStreamEvent>(&json).is_ok());
    }

    #[test]
    fn a_rest_trade_is_the_trade_the_stream_would_have_given() {
        let json = include_str!("../../../fixtures/binance-historical-trades.json");
        let trades: Vec<BinanceRestTrade> = serde_json::from_str(json).unwrap();
        let ids: Vec<u64> = trades.iter().map(|trade| trade.id).collect();
        assert_eq!(ids, [424240, 424241]);

        let trade = trades[1].clone().into_trade("BTCUSDT");
        assert_eq!(trade.stream_id, "btcusdt@trade");
        assert_eq!((trade.price.as_str(), trade.quantity.as_str()), ("65000.00", "0.010"));
        assert_eq!((trade.timestamp, trade.is_buyer_maker), (1759999999950, true));

        // The same trade from both sources: only the event time differs, so the
        // collector sees one message id and the database one (symbol, trade id).
        let streamed = include_str!("../../../fixtures/binance-trade.json");
        let NormalizedMessage::Trade(streamed) =
            serde_json::from_str::<BinanceStreamEvent>(streamed).unwrap().into()
        else {
            panic!("expected a trade");
        };
        let rest = BinanceRestTrade {
            id: streamed.trade_id,
            price: streamed.price.clone(),
            qty: streamed.quantity.clone(),
            time: streamed.timestamp,
            is_buyer_maker: streamed.is_buyer_maker,
        }
        .into_trade(&streamed.symbol);
        assert_eq!(rest, Trade { event_time: None, ..streamed.clone() });
        assert_eq!(NormalizedMessage::Trade(rest).id(), NormalizedMessage::Trade(streamed).id());
    }

    #[test]
    fn parses_binance_diff_depth_update() {
        let json = include_str!("../../../fixtures/binance-depth.json");
        let event = serde_json::from_str::<BinanceStreamEvent>(json).unwrap();
        let NormalizedMessage::OrderBook(update) = event.into() else {
            panic!("expected a depth delta");
        };
        assert_eq!(update.stream_id, "btcusdt@depth@100ms");
        assert_eq!(update.first_update_id, 400);
        assert_eq!(update.final_update_id, 402);
        assert_eq!(update.bids[0].price, "64999.00");
        assert_eq!(update.asks[0].quantity, "0.021");
    }
}
