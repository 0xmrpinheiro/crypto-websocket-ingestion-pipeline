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

/// A normalized aggregate trade from the Binance aggTrade stream: the trades of one
/// taker order at one price.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AggTrade {
    pub stream_id: String,
    pub symbol: String,
    /// Numbered per symbol 1, 2, 3, ... (Binance `a`).
    pub agg_trade_id: u64,
    pub price: String,
    pub quantity: String,
    /// The first and last trade ids that it combines (Binance `f` and `l`).
    pub first_trade_id: u64,
    pub last_trade_id: u64,
    /// Trade time in milliseconds (Binance `T`).
    pub timestamp: i64,
    pub is_buyer_maker: bool,
    /// When the exchange sent the event, in milliseconds (Binance `E`).
    pub event_time: i64,
}

/// A normalized candle from a Binance kline stream, such as `kline_1m`. Binance sends
/// the open candle again as it changes, and once more when it closes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Kline {
    pub stream_id: String,
    pub symbol: String,
    /// Such as `1m` (Binance `i`).
    pub interval: String,
    /// Start and end of the candle in milliseconds (Binance `t` and `T`).
    pub open_time: i64,
    pub close_time: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    /// Base and quote asset volume (Binance `v` and `q`).
    pub volume: String,
    pub quote_volume: String,
    /// The part of the volumes that takers bought (Binance `V` and `Q`).
    pub taker_buy_volume: String,
    pub taker_buy_quote_volume: String,
    /// Number of trades (Binance `n`).
    pub trade_count: u64,
    /// The first and last trade ids (Binance `f` and `L`), -1 when there were no trades.
    pub first_trade_id: i64,
    pub last_trade_id: i64,
    /// Whether this is the final state of the candle (Binance `x`).
    pub is_closed: bool,
    /// When the exchange sent the event, in milliseconds (Binance `E`).
    pub event_time: i64,
}

/// An enum representing all normalized message types in the pipeline.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum NormalizedMessage {
    OrderBook(OrderBookUpdate),
    Trade(Trade),
    AggTrade(AggTrade),
    Kline(Kline),
}

impl NormalizedMessage {
    pub fn stream_id(&self) -> &str {
        match self {
            NormalizedMessage::OrderBook(ob) => &ob.stream_id,
            NormalizedMessage::Trade(t) => &t.stream_id,
            NormalizedMessage::AggTrade(t) => &t.stream_id,
            NormalizedMessage::Kline(k) => &k.stream_id,
        }
    }

    pub fn symbol(&self) -> Option<&str> {
        match self {
            NormalizedMessage::OrderBook(ob) => Some(&ob.symbol),
            NormalizedMessage::Trade(t) => Some(&t.symbol),
            NormalizedMessage::AggTrade(t) => Some(&t.symbol),
            NormalizedMessage::Kline(k) => Some(&k.symbol),
        }
    }

    /// The exchange time of the event in milliseconds: the trade time for trades, the
    /// send time for order-book updates and candles.
    pub fn timestamp(&self) -> i64 {
        match self {
            NormalizedMessage::OrderBook(ob) => ob.timestamp,
            NormalizedMessage::Trade(t) => t.timestamp,
            NormalizedMessage::AggTrade(t) => t.timestamp,
            NormalizedMessage::Kline(k) => k.event_time,
        }
    }

    /// When the exchange sent the event, in milliseconds. For a trade from an earlier
    /// version without that field, the trade time.
    pub fn event_time(&self) -> i64 {
        match self {
            NormalizedMessage::OrderBook(ob) => ob.timestamp,
            NormalizedMessage::Trade(t) => t.event_time.unwrap_or(t.timestamp),
            NormalizedMessage::AggTrade(t) => t.event_time,
            NormalizedMessage::Kline(k) => k.event_time,
        }
    }

    /// `trade`, `aggTrade`, `depth` or `kline`, the label of the lag metrics.
    pub fn kind(&self) -> &'static str {
        match self {
            NormalizedMessage::OrderBook(_) => "depth",
            NormalizedMessage::Trade(_) => "trade",
            NormalizedMessage::AggTrade(_) => "aggTrade",
            NormalizedMessage::Kline(_) => "kline",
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
            NormalizedMessage::AggTrade(t) => format!("{}-{}", base, t.agg_trade_id),
            // Each change of a candle is an event of its own.
            NormalizedMessage::Kline(k) => format!("{}-{}", base, k.open_time),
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
    AggTrade(BinanceAggTrade),
    Kline(BinanceKline),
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

/// Raw Binance aggregate trade event.
#[derive(Debug, Clone, Deserialize)]
#[allow(non_snake_case)]
pub struct BinanceAggTrade {
    pub e: String,
    pub E: i64,
    pub s: String,
    pub a: u64,
    pub p: String,
    pub q: String,
    pub f: u64,
    pub l: u64,
    pub T: i64,
    pub m: bool,
}

/// Raw Binance kline (candle) event.
#[derive(Debug, Clone, Deserialize)]
#[allow(non_snake_case)]
pub struct BinanceKline {
    pub e: String,
    pub E: i64,
    pub s: String,
    pub k: BinanceKlineData,
}

/// The candle in a [`BinanceKline`].
#[derive(Debug, Clone, Deserialize)]
#[allow(non_snake_case)]
pub struct BinanceKlineData {
    pub t: i64,
    pub T: i64,
    pub i: String,
    pub f: i64,
    pub L: i64,
    pub o: String,
    pub c: String,
    pub h: String,
    pub l: String,
    pub v: String,
    pub n: u64,
    pub x: bool,
    pub q: String,
    pub V: String,
    pub Q: String,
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

impl From<BinanceAggTrade> for AggTrade {
    fn from(trade: BinanceAggTrade) -> Self {
        AggTrade {
            stream_id: trade.s.clone(),
            symbol: trade.s,
            agg_trade_id: trade.a,
            price: trade.p,
            quantity: trade.q,
            first_trade_id: trade.f,
            last_trade_id: trade.l,
            timestamp: trade.T,
            is_buyer_maker: trade.m,
            event_time: trade.E,
        }
    }
}

impl From<BinanceKline> for Kline {
    fn from(event: BinanceKline) -> Self {
        let k = event.k;
        Kline {
            stream_id: event.s.clone(),
            symbol: event.s,
            interval: k.i,
            open_time: k.t,
            close_time: k.T,
            open: k.o,
            high: k.h,
            low: k.l,
            close: k.c,
            volume: k.v,
            quote_volume: k.q,
            taker_buy_volume: k.V,
            taker_buy_quote_volume: k.Q,
            trade_count: k.n,
            first_trade_id: k.f,
            last_trade_id: k.L,
            is_closed: k.x,
            event_time: event.E,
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
            BinanceStreamData::AggTrade(trade) => {
                let mut trade = AggTrade::from(trade);
                trade.stream_id = event.stream;
                NormalizedMessage::AggTrade(trade)
            }
            BinanceStreamData::Kline(kline) => {
                let mut kline = Kline::from(kline);
                kline.stream_id = event.stream;
                NormalizedMessage::Kline(kline)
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

    const AGG_TRADE: &str = include_str!("../../../fixtures/binance-aggtrade.json");
    const KLINE: &str = include_str!("../../../fixtures/binance-kline.json");

    fn normalized(json: &str) -> NormalizedMessage {
        serde_json::from_str::<BinanceStreamEvent>(json).unwrap().into()
    }

    #[test]
    fn parses_binance_aggregate_trade() {
        let message = normalized(AGG_TRADE);
        assert_eq!((message.kind(), message.event_time()), ("aggTrade", 1760000000000));
        assert_eq!(message.id(), "btcusdt@aggTrade-1760000000000-212121");
        let NormalizedMessage::AggTrade(trade) = message else {
            panic!("expected an aggregate trade");
        };
        assert_eq!(
            trade,
            AggTrade {
                stream_id: "btcusdt@aggTrade".to_string(),
                symbol: "BTCUSDT".to_string(),
                agg_trade_id: 212121,
                price: "65000.00".to_string(),
                quantity: "0.003".to_string(),
                first_trade_id: 424240,
                last_trade_id: 424242,
                timestamp: 1760000000000,
                is_buyer_maker: true,
                event_time: 1760000000000,
            }
        );
    }

    #[test]
    fn parses_binance_one_minute_kline() {
        let message = normalized(KLINE);
        assert_eq!((message.kind(), message.event_time()), ("kline", 1760000040000));
        assert_eq!(message.id(), "btcusdt@kline_1m-1760000040000-1759999980000");
        let NormalizedMessage::Kline(kline) = message else {
            panic!("expected a kline");
        };
        assert_eq!(
            kline,
            Kline {
                stream_id: "btcusdt@kline_1m".to_string(),
                symbol: "BTCUSDT".to_string(),
                interval: "1m".to_string(),
                open_time: 1759999980000,
                close_time: 1760000039999,
                open: "64990.00".to_string(),
                high: "65010.00".to_string(),
                low: "64980.00".to_string(),
                close: "65000.00".to_string(),
                volume: "1.250".to_string(),
                quote_volume: "81243.75".to_string(),
                taker_buy_volume: "0.600".to_string(),
                taker_buy_quote_volume: "38999.40".to_string(),
                trade_count: 43,
                first_trade_id: 424200,
                last_trade_id: 424242,
                is_closed: true,
                event_time: 1760000040000,
            }
        );
    }

    #[test]
    fn a_kline_without_trades_has_trade_ids_of_minus_one() {
        // As Binance sends a minute without trades.
        let json = KLINE
            .replace(r#""f":424200,"L":424242"#, r#""f":-1,"L":-1"#)
            .replace(r#""n":43"#, r#""n":0"#);
        let NormalizedMessage::Kline(kline) = normalized(&json) else {
            panic!("expected a kline");
        };
        assert_eq!((kline.first_trade_id, kline.last_trade_id, kline.trade_count), (-1, -1, 0));
    }

    #[test]
    fn each_change_of_a_candle_has_its_own_id() {
        let open = KLINE
            .replace(r#""E":1760000040000"#, r#""E":1760000038000"#)
            .replace(r#""x":true"#, r#""x":false"#);
        let (open, closed) = (normalized(&open), normalized(KLINE));
        assert_ne!(open.id(), closed.id());
        let NormalizedMessage::Kline(open) = open else {
            panic!("expected a kline");
        };
        assert!(!open.is_closed);
    }

    #[test]
    fn each_fixture_is_read_as_its_own_kind() {
        for (json, kind) in [
            (include_str!("../../../fixtures/binance-trade.json"), "trade"),
            (include_str!("../../../fixtures/binance-depth.json"), "depth"),
            (AGG_TRADE, "aggTrade"),
            (KLINE, "kline"),
        ] {
            let message = normalized(json);
            assert_eq!(message.kind(), kind);
            // What the collector sends to Kafka and the processor reads back.
            let sent = serde_json::to_string(&message).unwrap();
            assert_eq!(serde_json::from_str::<NormalizedMessage>(&sent).unwrap(), message);
        }
        let sent = serde_json::to_string(&normalized(AGG_TRADE)).unwrap();
        assert!(sent.starts_with(r#"{"AggTrade":{"stream_id":"btcusdt@aggTrade","#), "{sent}");
        let sent = serde_json::to_string(&normalized(KLINE)).unwrap();
        assert!(sent.starts_with(r#"{"Kline":{"stream_id":"btcusdt@kline_1m","#), "{sent}");
    }
}
