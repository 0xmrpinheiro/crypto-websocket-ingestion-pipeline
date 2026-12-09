//! Fills holes in the trade ids over Binance's REST API. Off by default
//! (`backfill_trades`).
//!
//! The collector hands each hole that it finds to [`Backfill::fill`], which fetches the
//! missing trades from `GET /api/v3/historicalTrades`, one request at a time, and passes
//! them on. PostgreSQL keeps one row per symbol and trade id, so a trade that comes
//! twice is stored once.
//!
//! What this relies on, from the Binance Spot docs as read on 2026-12-09:
//! <https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints>
//! (old trade lookup: weight 25, no API key, at most 1000 trades from `fromId` on) and
//! <https://developers.binance.com/docs/binance-spot-api-docs/rest-api/general-api-information>
//! (429 and 418 come with a `Retry-After` in seconds). On the same day, `exchangeInfo`
//! gave a limit of 6,000 request weight a minute, and `fromId` was inclusive, with the
//! trades in id order.

use crypto_shared::{BinanceRestTrade, Metrics, Trade};
use std::future::Future;
use std::time::Duration;
use tokio::time::{sleep, sleep_until, Instant};
use tracing::warn;

/// The request weight of one `historicalTrades` call.
const REQUEST_WEIGHT: u32 = 25;
/// The request weight used per minute: a fifth of the 6,000 that Binance allows one IP
/// address, which leaves room for other programs. That is 48 requests a minute.
const WEIGHT_PER_MINUTE: u32 = 1_200;
/// The most trades that one request returns.
const PAGE_SIZE: u64 = 1_000;
/// Holes with more trades than this are not fetched: that is 100 requests, about two
/// minutes.
pub const MAX_TRADES: u64 = 100_000;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Trade ids `first` to `last` of a symbol, which never arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hole {
    /// As Binance writes it, such as `BTCUSDT`.
    pub symbol: String,
    pub first: u64,
    pub last: u64,
}

impl Hole {
    /// How many trade ids are missing.
    pub fn trades(&self) -> u64 {
        self.last - self.first + 1
    }
}

/// What [`Backfill::fill`] did about one hole.
#[derive(Debug, PartialEq, Eq)]
pub struct Filled {
    /// Trades fetched and passed on.
    pub fetched: u64,
    /// Why trades of the hole are still missing, if some are.
    pub missing: Option<String>,
}

/// The delays between requests. The tests make them shorter.
#[derive(Debug, Clone)]
pub struct Timing {
    /// From one request to the next.
    pub interval: Duration,
    /// Before each new try of a request that failed or brought nothing new. After the
    /// last one, the hole is given up.
    pub retries: Vec<Duration>,
    /// How long to wait after a 429 or 418 that has no `Retry-After` header.
    pub rate_limited: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            // 1.25 seconds.
            interval: Duration::from_secs(60) * REQUEST_WEIGHT / WEIGHT_PER_MINUTE,
            retries: [1, 2, 4].map(Duration::from_secs).to_vec(),
            rate_limited: Duration::from_secs(60),
        }
    }
}

/// Fetches the trades of holes, one request at a time.
pub struct Backfill {
    http: reqwest::Client,
    /// The address of `historicalTrades`.
    url: String,
    metrics: Metrics,
    timing: Timing,
    /// No request goes out before this time.
    next_request: Instant,
}

impl Backfill {
    /// `base_url` is Binance's REST API, such as `https://api.binance.com`.
    pub fn new(
        base_url: &str,
        tls: rustls::ClientConfig,
        metrics: Metrics,
        timing: Timing,
    ) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .timeout(REQUEST_TIMEOUT)
            .user_agent(concat!("crypto-collector/", env!("CARGO_PKG_VERSION")))
            .build()?;
        let url = format!("{}/api/v3/historicalTrades", base_url.trim_end_matches('/'));
        Ok(Self { http, url, metrics, timing, next_request: Instant::now() })
    }

    /// Fetch the trades of `hole` and hand each one to `send`, in id order.
    ///
    /// `send` is a closure that returns a future rather than an async closure: the future
    /// of an async closure cannot be shown to be `Send`, and the collector runs this in a
    /// task of its own.
    pub async fn fill<F, Sent>(&mut self, hole: &Hole, mut send: F) -> Filled
    where
        F: FnMut(Trade) -> Sent,
        Sent: Future<Output = ()>,
    {
        let mut next = hole.first;
        let mut fetched = 0;
        let mut retries = self.timing.retries.clone().into_iter();
        while next <= hole.last {
            let limit = (hole.last - next + 1).min(PAGE_SIZE);
            let problem = match self.fetch(&hole.symbol, next, limit).await {
                Ok(page) => {
                    let start = next;
                    for trade in page {
                        if trade.id > hole.last {
                            // The trades come in id order: the rest of the hole has none.
                            next = hole.last + 1;
                            break;
                        }
                        if trade.id >= next {
                            next = trade.id + 1;
                            fetched += 1;
                            send(trade.into_trade(&hole.symbol)).await;
                        }
                    }
                    if next > start {
                        retries = self.timing.retries.clone().into_iter();
                        continue;
                    }
                    // Binance may not have stored the latest trades yet.
                    format!("Binance sent no trades from id {next} on")
                }
                Err(problem) => problem,
            };
            match retries.next() {
                Some(delay) => sleep(delay).await,
                None => return Filled { fetched, missing: Some(problem) },
            }
        }
        let missing = (fetched < hole.trades())
            .then(|| format!("Binance has no trade with {} of the ids", hole.trades() - fetched));
        Filled { fetched, missing }
    }

    /// One request: the trades of `symbol` from id `from` on, at most `limit` of them.
    async fn fetch(
        &mut self,
        symbol: &str,
        from: u64,
        limit: u64,
    ) -> Result<Vec<BinanceRestTrade>, String> {
        sleep_until(self.next_request).await;
        self.next_request = Instant::now() + self.timing.interval;
        let result = self.request(symbol, from, limit).await;
        if let Err(problem) = &result {
            self.metrics.increment_errors();
            warn!("Backfill request for {symbol} from trade id {from} failed: {problem}");
        }
        result
    }

    async fn request(
        &mut self,
        symbol: &str,
        from: u64,
        limit: u64,
    ) -> Result<Vec<BinanceRestTrade>, String> {
        // Symbols are plain names (see `stream_names`), so they need no escaping.
        let url = format!("{}?symbol={symbol}&fromId={from}&limit={limit}", self.url);
        let response = self.http.get(&url).send().await.map_err(described)?;
        let status = response.status();
        if matches!(status.as_u16(), 418 | 429) {
            let wait = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()?.trim().parse().ok())
                .map_or(self.timing.rate_limited, Duration::from_secs);
            self.next_request = self.next_request.max(Instant::now() + wait);
            return Err(format!("Binance answered {status}; waiting {wait:?}"));
        }
        let body = response.text().await.map_err(described)?;
        if !status.is_success() {
            let start: String = body.chars().take(200).collect();
            return Err(format!("Binance answered {status}: {start}"));
        }
        serde_json::from_str(&body).map_err(|error| format!("cannot read the answer: {error}"))
    }
}

/// The error and its causes: reqwest's own message leaves out why a request failed.
fn described(error: reqwest::Error) -> String {
    format!("{:#}", anyhow::Error::from(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Query, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use axum::{Json, Router};
    use serde::Deserialize;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// What the fake Binance answers to one request.
    #[derive(Clone)]
    enum Answer {
        /// The trades from `fromId` on, at most `limit` and at most this many.
        Trades(usize),
        Status(u16, Option<&'static str>),
    }

    #[derive(Default)]
    struct Fake {
        /// The trade ids that Binance has.
        ids: Vec<u64>,
        /// Answers to give before the usual one, the first one first.
        script: Vec<Answer>,
        /// (`fromId`, `limit`) of each request, and when it came.
        requests: Vec<(u64, u64, Instant)>,
    }

    type Shared = Arc<Mutex<Fake>>;

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Params {
        symbol: String,
        from_id: u64,
        limit: u64,
    }

    async fn historical_trades(
        State(fake): State<Shared>,
        Query(params): Query<Params>,
    ) -> Response {
        assert_eq!(params.symbol, "BTCUSDT");
        let mut fake = fake.lock().unwrap();
        fake.requests.push((params.from_id, params.limit, Instant::now()));
        let answer =
            if fake.script.is_empty() { Answer::Trades(1000) } else { fake.script.remove(0) };
        match answer {
            Answer::Trades(most) => {
                let trades: Vec<_> = fake
                    .ids
                    .iter()
                    .filter(|id| **id >= params.from_id)
                    .take(most.min(params.limit as usize))
                    .map(|id| {
                        serde_json::json!({"id": id, "price": "1.5", "qty": "2", "quoteQty": "3",
                                           "time": 1000 + id, "isBuyerMaker": id % 2 == 0,
                                           "isBestMatch": true})
                    })
                    .collect();
                Json(trades).into_response()
            }
            Answer::Status(status, retry_after) => {
                let mut headers = HeaderMap::new();
                if let Some(seconds) = retry_after {
                    headers.insert("retry-after", seconds.parse().unwrap());
                }
                (StatusCode::from_u16(status).unwrap(), headers, r#"{"code":-1003}"#)
                    .into_response()
            }
        }
    }

    /// A fake Binance with these trade ids and answers. Returns its address.
    async fn binance(ids: impl IntoIterator<Item = u64>, script: Vec<Answer>) -> (String, Shared) {
        let fake = Arc::new(Mutex::new(Fake {
            ids: ids.into_iter().collect(),
            script,
            ..Fake::default()
        }));
        let app = Router::new()
            .route("/api/v3/historicalTrades", get(historical_trades))
            .with_state(fake.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        (url, fake)
    }

    fn quick() -> Timing {
        Timing {
            interval: Duration::ZERO,
            retries: vec![Duration::ZERO; 2],
            rate_limited: Duration::ZERO,
        }
    }

    async fn fill(
        url: &str,
        timing: Timing,
        metrics: &Metrics,
        first: u64,
        last: u64,
    ) -> (Filled, Vec<Trade>) {
        let tls = crate::tls::client_config(None).unwrap();
        let mut backfill = Backfill::new(url, tls, metrics.clone(), timing).unwrap();
        let hole = Hole { symbol: "BTCUSDT".to_string(), first, last };
        let mut sent = Vec::new();
        let filled = backfill
            .fill(&hole, |trade| {
                sent.push(trade);
                async {}
            })
            .await;
        (filled, sent)
    }

    fn requests(fake: &Shared) -> Vec<(u64, u64)> {
        fake.lock().unwrap().requests.iter().map(|(from, limit, _)| (*from, *limit)).collect()
    }

    #[tokio::test]
    async fn fills_a_hole_over_several_requests() {
        let (url, fake) = binance(1..=3000, vec![]).await;
        let metrics = Metrics::new().unwrap();

        let (filled, sent) = fill(&url, quick(), &metrics, 5, 2500).await;

        assert_eq!(filled, Filled { fetched: 2496, missing: None });
        let ids: Vec<u64> = sent.iter().map(|trade| trade.trade_id).collect();
        assert_eq!(ids, (5..=2500).collect::<Vec<_>>());
        assert_eq!(requests(&fake), [(5, 1000), (1005, 1000), (2005, 496)]);
        let trade = &sent[0];
        assert_eq!((trade.stream_id.as_str(), trade.symbol.as_str()), ("btcusdt@trade", "BTCUSDT"));
        assert_eq!((trade.price.as_str(), trade.timestamp, trade.event_time), ("1.5", 1005, None));
        assert_eq!(metrics.errors.get(), 0);
    }

    #[tokio::test]
    async fn short_answers_are_continued() {
        let (url, fake) = binance(1..=100, vec![Answer::Trades(3), Answer::Trades(4)]).await;
        let (filled, sent) = fill(&url, quick(), &Metrics::new().unwrap(), 10, 20).await;
        assert_eq!(filled, Filled { fetched: 11, missing: None });
        assert_eq!(sent.len(), 11);
        assert_eq!(requests(&fake), [(10, 11), (13, 8), (17, 4)]);
    }

    #[tokio::test]
    async fn ids_that_binance_does_not_have_are_reported() {
        // 6 and 7 do not exist, and the hole 30 to 40 has no trade at all.
        let ids = (1..=5).chain(8..=12).chain(50..=60);
        let (url, fake) = binance(ids, vec![]).await;
        let metrics = Metrics::new().unwrap();

        let (filled, sent) = fill(&url, quick(), &metrics, 4, 9).await;
        let ids: Vec<u64> = sent.iter().map(|trade| trade.trade_id).collect();
        assert_eq!(ids, [4, 5, 8, 9]);
        let missing = Some("Binance has no trade with 2 of the ids".to_string());
        assert_eq!(filled, Filled { fetched: 4, missing });

        // An answer that starts after the hole ends it at once, without retries.
        let (filled, _) = fill(&url, quick(), &metrics, 30, 40).await;
        let missing = Some("Binance has no trade with 11 of the ids".to_string());
        assert_eq!(filled, Filled { fetched: 0, missing });
        assert_eq!(requests(&fake), [(4, 6), (30, 11)]);
        assert_eq!(metrics.errors.get(), 0);
    }

    #[tokio::test]
    async fn an_empty_answer_is_tried_again() {
        let (url, fake) = binance(1..=10, vec![Answer::Trades(0)]).await;
        let (filled, sent) = fill(&url, quick(), &Metrics::new().unwrap(), 3, 4).await;
        assert_eq!(filled, Filled { fetched: 2, missing: None });
        assert_eq!(sent.len(), 2);
        assert_eq!(requests(&fake), [(3, 2), (3, 2)]);
    }

    #[tokio::test]
    async fn gives_up_after_the_retries_and_counts_the_errors() {
        let script = vec![Answer::Status(500, None); 3];
        let (url, fake) = binance(1..=10, script).await;
        let metrics = Metrics::new().unwrap();

        let (filled, sent) = fill(&url, quick(), &metrics, 3, 4).await;

        assert!(sent.is_empty());
        assert_eq!(filled.fetched, 0);
        let missing = filled.missing.unwrap();
        assert!(missing.starts_with("Binance answered 500 Internal Server Error"), "{missing}");
        // One try and two retries.
        assert_eq!(requests(&fake).len(), 3);
        assert_eq!(metrics.errors.get(), 3);

        // Binance cannot be reached.
        let (filled, _) = fill("http://127.0.0.1:9", quick(), &metrics, 3, 4).await;
        let missing = filled.missing.unwrap();
        assert!(missing.contains("error sending request"), "{missing}");
        assert_eq!(metrics.errors.get(), 6);
    }

    #[tokio::test]
    async fn waits_as_long_as_binance_asks() {
        let script = vec![Answer::Status(429, Some("1")), Answer::Status(418, None)];
        let (url, fake) = binance(1..=10, script).await;
        let timing = Timing { rate_limited: Duration::from_millis(300), ..quick() };
        let started = Instant::now();

        let (filled, _) = fill(&url, timing, &Metrics::new().unwrap(), 3, 4).await;

        assert_eq!(filled, Filled { fetched: 2, missing: None });
        let times: Vec<Instant> = fake.lock().unwrap().requests.iter().map(|r| r.2).collect();
        assert_eq!(times.len(), 3);
        assert!(times[1] - times[0] >= Duration::from_secs(1));
        assert!(times[2] - times[1] >= Duration::from_millis(300));
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[tokio::test]
    async fn spaces_the_requests() {
        let (url, fake) = binance(1..=3000, vec![]).await;
        let timing = Timing { interval: Duration::from_millis(200), ..quick() };
        fill(&url, timing, &Metrics::new().unwrap(), 1, 2500).await;

        // Taken on arrival: the first request also opened the connection, so allow for that.
        let times: Vec<Instant> = fake.lock().unwrap().requests.iter().map(|r| r.2).collect();
        assert_eq!(times.len(), 3);
        for pair in times.windows(2) {
            assert!(pair[1] - pair[0] >= Duration::from_millis(150), "{times:?}");
        }
    }

    #[test]
    fn uses_a_fifth_of_the_request_weight() {
        assert_eq!(Timing::default().interval, Duration::from_millis(1250));
        let per_minute =
            Duration::from_secs(60).as_millis() / Timing::default().interval.as_millis();
        assert_eq!(per_minute as u32 * REQUEST_WEIGHT, 1200);
        assert_eq!(MAX_TRADES / PAGE_SIZE, 100);
    }

    #[test]
    fn a_hole_counts_its_ids() {
        let hole = Hole { symbol: "BTCUSDT".to_string(), first: 7, last: 9 };
        assert_eq!(hole.trades(), 3);
    }

    /// Stands in for the collector, which sends each trade on with an async method.
    #[derive(Default)]
    struct Sink(Mutex<HashMap<u64, Trade>>);

    impl Sink {
        async fn publish(&self, trade: Trade) {
            tokio::task::yield_now().await;
            self.0.lock().unwrap().insert(trade.trade_id, trade);
        }
    }

    /// The collector fills holes in a task of its own, as here: what that task holds must
    /// move between threads.
    #[tokio::test]
    async fn filling_can_run_in_its_own_task() {
        let (url, _) = binance(1..=10, vec![]).await;
        let tls = crate::tls::client_config(None).unwrap();
        let mut backfill = Backfill::new(&url, tls, Metrics::new().unwrap(), quick()).unwrap();
        let sink = Arc::new(Sink::default());
        let task = tokio::spawn({
            let sink = sink.clone();
            async move {
                let hole = Hole { symbol: "BTCUSDT".to_string(), first: 2, last: 3 };
                backfill.fill(&hole, |trade| sink.publish(trade)).await
            }
        });
        assert_eq!(task.await.unwrap().fetched, 2);
        assert_eq!(sink.0.lock().unwrap().len(), 2);
    }
}
