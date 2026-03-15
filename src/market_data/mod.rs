use std::collections::{BTreeSet, VecDeque};

#[derive(Debug, Clone, PartialEq)]
pub struct MarketDataConfig {
    pub polymarket_ws_url: String,
    pub polymarket_rest_url: String,
    pub reference_ws_url: String,
    pub market_symbol: String,
    pub market_interval_minutes: u16,
    pub stale_feed_threshold_ms: u64,
    pub hard_stale_feed_threshold_ms: u64,
    pub reconnect_initial_backoff_ms: u64,
    pub reconnect_max_backoff_ms: u64,
    pub max_buffered_events: usize,
    pub raw_storage_path: String,
    pub normalized_storage_path: String,
    pub quality_storage_path: String,
    pub replay_mode: bool,
    pub replay_source_path: Option<String>,
}

impl Default for MarketDataConfig {
    fn default() -> Self {
        Self {
            polymarket_ws_url: "wss://clob.polymarket.com/ws".to_string(),
            polymarket_rest_url: "https://clob.polymarket.com".to_string(),
            reference_ws_url: "wss://stream.binance.com:9443/ws/btcusdt@trade".to_string(),
            market_symbol: "BTC".to_string(),
            market_interval_minutes: 5,
            stale_feed_threshold_ms: 3_000,
            hard_stale_feed_threshold_ms: 10_000,
            reconnect_initial_backoff_ms: 250,
            reconnect_max_backoff_ms: 30_000,
            max_buffered_events: 50_000,
            raw_storage_path: "./data/raw_events.jsonl".to_string(),
            normalized_storage_path: "./data/normalized_events.jsonl".to_string(),
            quality_storage_path: "./data/quality_events.jsonl".to_string(),
            replay_mode: false,
            replay_source_path: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarketDataConfigError {
    InvalidUrl {
        field: &'static str,
        value: String,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    ParseEnv {
        field: &'static str,
        value: String,
    },
}

impl core::fmt::Display for MarketDataConfigError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidUrl { field, value } => {
                write!(f, "invalid url for {field}: {value}")
            }
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::ParseEnv { field, value } => {
                write!(f, "failed to parse env value for {field}: {value}")
            }
        }
    }
}

impl std::error::Error for MarketDataConfigError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketLifecycleStatus {
    Open,
    Closed,
    Resolved,
    Suspended,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketCatalogEntry {
    pub market_id: String,
    pub symbol: String,
    pub interval_minutes: u16,
    pub is_up_down_market: bool,
    pub status: MarketLifecycleStatus,
}

impl MarketCatalogEntry {
    fn is_active(&self) -> bool {
        matches!(self.status, MarketLifecycleStatus::Open)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SubscriptionDelta {
    pub to_subscribe: BTreeSet<String>,
    pub to_unsubscribe: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketCatalogService {
    target_symbol: String,
    target_interval_minutes: u16,
}

impl Default for MarketCatalogService {
    fn default() -> Self {
        Self {
            target_symbol: "BTC".to_string(),
            target_interval_minutes: 5,
        }
    }
}

impl MarketCatalogService {
    pub fn new(target_symbol: String, target_interval_minutes: u16) -> Self {
        Self {
            target_symbol: target_symbol.to_ascii_uppercase(),
            target_interval_minutes,
        }
    }

    pub fn filter_active_scope_markets(
        &self,
        catalog: &[MarketCatalogEntry],
    ) -> Vec<MarketCatalogEntry> {
        let mut seen = BTreeSet::new();
        let mut selected = Vec::new();

        for market in catalog {
            if !market.is_active() {
                continue;
            }
            if market.symbol.to_ascii_uppercase() != self.target_symbol {
                continue;
            }
            if market.interval_minutes != self.target_interval_minutes {
                continue;
            }
            if !market.is_up_down_market {
                continue;
            }
            if !seen.insert(market.market_id.clone()) {
                continue;
            }
            selected.push(market.clone());
        }

        selected
    }

    pub fn compute_subscription_delta(
        &self,
        current_subscriptions: &BTreeSet<String>,
        filtered_catalog: &[MarketCatalogEntry],
    ) -> SubscriptionDelta {
        let desired: BTreeSet<String> = filtered_catalog
            .iter()
            .map(|m| m.market_id.clone())
            .collect();

        let to_subscribe = desired
            .difference(current_subscriptions)
            .cloned()
            .collect::<BTreeSet<String>>();
        let to_unsubscribe = current_subscriptions
            .difference(&desired)
            .cloned()
            .collect::<BTreeSet<String>>();

        SubscriptionDelta {
            to_subscribe,
            to_unsubscribe,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolymarketRawEvent {
    pub market_id: String,
    pub event_ts_ms: i64,
    pub payload_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolymarketStreamSignal {
    ConnectionLost {
        reason: String,
        attempt: u32,
        next_reconnect_at_ms: i64,
    },
    Reconnected {
        attempt: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolymarketIngestionMessage {
    Data(PolymarketRawEvent),
    Signal(PolymarketStreamSignal),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolymarketStreamError {
    Connect(String),
    Receive(String),
}

impl core::fmt::Display for PolymarketStreamError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Connect(message) => write!(f, "connect error: {message}"),
            Self::Receive(message) => write!(f, "receive error: {message}"),
        }
    }
}

impl std::error::Error for PolymarketStreamError {}

pub trait PolymarketConnection {
    fn recv(&mut self) -> Result<Option<PolymarketRawEvent>, PolymarketStreamError>;
}

pub trait PolymarketConnector {
    type Connection: PolymarketConnection;
    fn connect(
        &mut self,
        ws_url: &str,
        market_ids: &BTreeSet<String>,
    ) -> Result<Self::Connection, PolymarketStreamError>;
}

pub struct PolymarketStreamClient<C: PolymarketConnector> {
    connector: C,
    ws_url: String,
    market_ids: BTreeSet<String>,
    connection: Option<C::Connection>,
    reconnect_attempt: u32,
    initial_backoff_ms: u64,
    current_backoff_ms: u64,
    max_backoff_ms: u64,
    next_reconnect_at_ms: i64,
    pending_messages: VecDeque<PolymarketIngestionMessage>,
}

impl<C: PolymarketConnector> PolymarketStreamClient<C> {
    pub fn new(
        config: &MarketDataConfig,
        connector: C,
        market_ids: BTreeSet<String>,
    ) -> Result<Self, MarketDataConfigError> {
        config.validate()?;

        Ok(Self {
            connector,
            ws_url: config.polymarket_ws_url.clone(),
            market_ids,
            connection: None,
            reconnect_attempt: 0,
            initial_backoff_ms: config.reconnect_initial_backoff_ms,
            current_backoff_ms: config.reconnect_initial_backoff_ms,
            max_backoff_ms: config.reconnect_max_backoff_ms,
            next_reconnect_at_ms: 0,
            pending_messages: VecDeque::new(),
        })
    }

    pub fn update_subscriptions(&mut self, market_ids: BTreeSet<String>) {
        if self.market_ids != market_ids {
            self.market_ids = market_ids;
            self.connection = None;
            self.reconnect_attempt = 0;
            self.current_backoff_ms = self.initial_backoff_ms;
            self.next_reconnect_at_ms = 0;
        }
    }

    pub fn poll_next(&mut self, now_ms: i64) -> Option<PolymarketIngestionMessage> {
        if let Some(msg) = self.pending_messages.pop_front() {
            return Some(msg);
        }

        self.try_connect_if_due(now_ms);
        if let Some(msg) = self.pending_messages.pop_front() {
            return Some(msg);
        }

        let receive_result = match self.connection.as_mut() {
            Some(connection) => connection.recv(),
            None => return None,
        };

        match receive_result {
            Ok(Some(event)) => Some(PolymarketIngestionMessage::Data(event)),
            Ok(None) => {
                self.schedule_reconnect(now_ms, "connection_closed".to_string());
                self.pending_messages.pop_front()
            }
            Err(err) => {
                self.schedule_reconnect(now_ms, format!("receive_error:{err}"));
                self.pending_messages.pop_front()
            }
        }
    }

    fn try_connect_if_due(&mut self, now_ms: i64) {
        if self.connection.is_some() {
            return;
        }
        if now_ms < self.next_reconnect_at_ms {
            return;
        }

        match self.connector.connect(&self.ws_url, &self.market_ids) {
            Ok(connection) => {
                let attempt = self.reconnect_attempt;
                self.connection = Some(connection);
                self.reconnect_attempt = 0;
                self.current_backoff_ms = self.initial_backoff_ms;
                self.next_reconnect_at_ms = 0;
                if attempt > 0 {
                    self.pending_messages
                        .push_back(PolymarketIngestionMessage::Signal(
                            PolymarketStreamSignal::Reconnected { attempt },
                        ));
                }
            }
            Err(err) => {
                self.schedule_reconnect(now_ms, format!("connect_error:{err}"));
            }
        }
    }

    fn schedule_reconnect(&mut self, now_ms: i64, reason: String) {
        self.connection = None;
        self.reconnect_attempt = self.reconnect_attempt.saturating_add(1);
        let backoff = self.current_backoff_ms.max(1);
        self.next_reconnect_at_ms = now_ms.saturating_add(backoff as i64);
        self.current_backoff_ms = self
            .current_backoff_ms
            .saturating_mul(2)
            .min(self.max_backoff_ms);
        self.pending_messages
            .push_back(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::ConnectionLost {
                    reason,
                    attempt: self.reconnect_attempt,
                    next_reconnect_at_ms: self.next_reconnect_at_ms,
                },
            ));
    }
}

impl MarketDataConfig {
    pub fn from_env() -> Result<Self, MarketDataConfigError> {
        let mut cfg = Self::default();
        cfg.polymarket_ws_url = string_env("MDATA_POLYMARKET_WS_URL", &cfg.polymarket_ws_url)?;
        cfg.polymarket_rest_url =
            string_env("MDATA_POLYMARKET_REST_URL", &cfg.polymarket_rest_url)?;
        cfg.reference_ws_url = string_env("MDATA_REFERENCE_WS_URL", &cfg.reference_ws_url)?;
        cfg.market_symbol = string_env("MDATA_MARKET_SYMBOL", &cfg.market_symbol)?;
        cfg.market_interval_minutes =
            u16_env("MDATA_MARKET_INTERVAL_MINUTES", cfg.market_interval_minutes)?;
        cfg.stale_feed_threshold_ms =
            u64_env("MDATA_STALE_FEED_THRESHOLD_MS", cfg.stale_feed_threshold_ms)?;
        cfg.hard_stale_feed_threshold_ms = u64_env(
            "MDATA_HARD_STALE_FEED_THRESHOLD_MS",
            cfg.hard_stale_feed_threshold_ms,
        )?;
        cfg.reconnect_initial_backoff_ms = u64_env(
            "MDATA_RECONNECT_INITIAL_BACKOFF_MS",
            cfg.reconnect_initial_backoff_ms,
        )?;
        cfg.reconnect_max_backoff_ms = u64_env(
            "MDATA_RECONNECT_MAX_BACKOFF_MS",
            cfg.reconnect_max_backoff_ms,
        )?;
        cfg.max_buffered_events = usize_env("MDATA_MAX_BUFFERED_EVENTS", cfg.max_buffered_events)?;
        cfg.raw_storage_path = string_env("MDATA_RAW_STORAGE_PATH", &cfg.raw_storage_path)?;
        cfg.normalized_storage_path = string_env(
            "MDATA_NORMALIZED_STORAGE_PATH",
            &cfg.normalized_storage_path,
        )?;
        cfg.quality_storage_path =
            string_env("MDATA_QUALITY_STORAGE_PATH", &cfg.quality_storage_path)?;
        cfg.replay_mode = bool_env("MDATA_REPLAY_MODE", cfg.replay_mode)?;
        let replay_source = std::env::var("MDATA_REPLAY_SOURCE_PATH").ok();
        cfg.replay_source_path = replay_source.and_then(|v| {
            let trimmed = v.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        });

        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), MarketDataConfigError> {
        if !is_ws_url(&self.polymarket_ws_url) {
            return Err(MarketDataConfigError::InvalidUrl {
                field: "polymarket_ws_url",
                value: self.polymarket_ws_url.clone(),
            });
        }
        if !is_http_url(&self.polymarket_rest_url) {
            return Err(MarketDataConfigError::InvalidUrl {
                field: "polymarket_rest_url",
                value: self.polymarket_rest_url.clone(),
            });
        }
        if !is_ws_url(&self.reference_ws_url) {
            return Err(MarketDataConfigError::InvalidUrl {
                field: "reference_ws_url",
                value: self.reference_ws_url.clone(),
            });
        }
        if self.market_symbol.trim() != "BTC" {
            return Err(MarketDataConfigError::InvalidValue {
                field: "market_symbol",
                message: "MVP supports only BTC symbol".to_string(),
            });
        }
        if self.market_interval_minutes != 5 {
            return Err(MarketDataConfigError::InvalidValue {
                field: "market_interval_minutes",
                message: "MVP supports only 5-minute markets".to_string(),
            });
        }
        if self.stale_feed_threshold_ms < 200 {
            return Err(MarketDataConfigError::InvalidValue {
                field: "stale_feed_threshold_ms",
                message: "must be >= 200ms".to_string(),
            });
        }
        if self.hard_stale_feed_threshold_ms <= self.stale_feed_threshold_ms {
            return Err(MarketDataConfigError::InvalidValue {
                field: "hard_stale_feed_threshold_ms",
                message: "must be greater than stale_feed_threshold_ms".to_string(),
            });
        }
        if self.reconnect_initial_backoff_ms == 0 {
            return Err(MarketDataConfigError::InvalidValue {
                field: "reconnect_initial_backoff_ms",
                message: "must be > 0".to_string(),
            });
        }
        if self.reconnect_initial_backoff_ms > self.reconnect_max_backoff_ms {
            return Err(MarketDataConfigError::InvalidValue {
                field: "reconnect_initial_backoff_ms",
                message: "must be <= reconnect_max_backoff_ms".to_string(),
            });
        }
        if !(100..=1_000_000).contains(&self.max_buffered_events) {
            return Err(MarketDataConfigError::InvalidValue {
                field: "max_buffered_events",
                message: "must be in [100, 1_000_000]".to_string(),
            });
        }
        let raw = self.raw_storage_path.trim();
        let norm = self.normalized_storage_path.trim();
        let quality = self.quality_storage_path.trim();
        if raw.is_empty() || norm.is_empty() || quality.is_empty() {
            return Err(MarketDataConfigError::InvalidValue {
                field: "storage_paths",
                message: "raw/normalized/quality storage paths must be non-empty".to_string(),
            });
        }
        if raw == norm || raw == quality || norm == quality {
            return Err(MarketDataConfigError::InvalidValue {
                field: "storage_paths",
                message: "raw/normalized/quality storage paths must be unique".to_string(),
            });
        }
        if self.replay_mode {
            let replay_source = self.replay_source_path.as_deref().unwrap_or("").trim();
            if replay_source.is_empty() {
                return Err(MarketDataConfigError::InvalidValue {
                    field: "replay_source_path",
                    message: "must be set when replay_mode=true".to_string(),
                });
            }
        }
        Ok(())
    }
}

fn is_ws_url(value: &str) -> bool {
    let lower = value.trim().to_ascii_lowercase();
    lower.starts_with("ws://") || lower.starts_with("wss://")
}

fn is_http_url(value: &str) -> bool {
    let lower = value.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn string_env(name: &'static str, default: &str) -> Result<String, MarketDataConfigError> {
    match std::env::var(name) {
        Ok(value) => Ok(value.trim().to_string()),
        Err(std::env::VarError::NotPresent) => Ok(default.to_string()),
        Err(_) => Err(MarketDataConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn u16_env(name: &'static str, default: u16) -> Result<u16, MarketDataConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<u16>()
            .map_err(|_| MarketDataConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(MarketDataConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn u64_env(name: &'static str, default: u64) -> Result<u64, MarketDataConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<u64>()
            .map_err(|_| MarketDataConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(MarketDataConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn usize_env(name: &'static str, default: usize) -> Result<usize, MarketDataConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<usize>()
            .map_err(|_| MarketDataConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(MarketDataConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn bool_env(name: &'static str, default: bool) -> Result<bool, MarketDataConfigError> {
    match std::env::var(name) {
        Ok(value) => {
            let normalized = value.trim().to_ascii_lowercase();
            match normalized.as_str() {
                "1" | "true" | "yes" => Ok(true),
                "0" | "false" | "no" => Ok(false),
                _ => Err(MarketDataConfigError::ParseEnv { field: name, value }),
            }
        }
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(MarketDataConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct MockConnector {
        outcomes: VecDeque<Result<MockConnection, PolymarketStreamError>>,
        connect_calls: usize,
    }

    impl MockConnector {
        fn with_outcomes(outcomes: Vec<Result<MockConnection, PolymarketStreamError>>) -> Self {
            Self {
                outcomes: outcomes.into(),
                connect_calls: 0,
            }
        }
    }

    impl PolymarketConnector for MockConnector {
        type Connection = MockConnection;

        fn connect(
            &mut self,
            _ws_url: &str,
            _market_ids: &BTreeSet<String>,
        ) -> Result<Self::Connection, PolymarketStreamError> {
            self.connect_calls += 1;
            self.outcomes.pop_front().unwrap_or_else(|| {
                Err(PolymarketStreamError::Connect(
                    "no more connector outcomes".to_string(),
                ))
            })
        }
    }

    struct MockConnection {
        events: VecDeque<Result<Option<PolymarketRawEvent>, PolymarketStreamError>>,
    }

    impl MockConnection {
        fn with_events(
            events: Vec<Result<Option<PolymarketRawEvent>, PolymarketStreamError>>,
        ) -> Self {
            Self {
                events: events.into(),
            }
        }
    }

    impl PolymarketConnection for MockConnection {
        fn recv(&mut self) -> Result<Option<PolymarketRawEvent>, PolymarketStreamError> {
            self.events.pop_front().unwrap_or(Ok(None))
        }
    }

    fn stream_client(
        config: &MarketDataConfig,
        connector: MockConnector,
    ) -> PolymarketStreamClient<MockConnector> {
        let mut market_ids = BTreeSet::new();
        market_ids.insert("btc-5m-1".to_string());
        PolymarketStreamClient::new(config, connector, market_ids).expect("client init")
    }

    #[test]
    fn default_config_is_valid() {
        let cfg = MarketDataConfig::default();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rejects_invalid_ws_url() {
        let mut cfg = MarketDataConfig::default();
        cfg.polymarket_ws_url = "https://wrong-scheme.example".to_string();
        let err = cfg.validate();
        assert!(matches!(err, Err(MarketDataConfigError::InvalidUrl { .. })));
    }

    #[test]
    fn rejects_invalid_backoff_bounds() {
        let mut cfg = MarketDataConfig::default();
        cfg.reconnect_initial_backoff_ms = 5_000;
        cfg.reconnect_max_backoff_ms = 1_000;
        let err = cfg.validate();
        assert!(matches!(
            err,
            Err(MarketDataConfigError::InvalidValue { .. })
        ));
    }

    #[test]
    fn rejects_invalid_stale_thresholds() {
        let mut cfg = MarketDataConfig::default();
        cfg.stale_feed_threshold_ms = 100;
        let err = cfg.validate();
        assert!(matches!(
            err,
            Err(MarketDataConfigError::InvalidValue { .. })
        ));
    }

    #[test]
    fn rejects_replay_mode_without_source() {
        let mut cfg = MarketDataConfig::default();
        cfg.replay_mode = true;
        cfg.replay_source_path = None;
        let err = cfg.validate();
        assert!(matches!(
            err,
            Err(MarketDataConfigError::InvalidValue { .. })
        ));
    }

    #[test]
    fn rejects_duplicate_storage_paths() {
        let mut cfg = MarketDataConfig::default();
        cfg.normalized_storage_path = cfg.raw_storage_path.clone();
        let err = cfg.validate();
        assert!(matches!(
            err,
            Err(MarketDataConfigError::InvalidValue { .. })
        ));
    }

    fn market(
        id: &str,
        symbol: &str,
        interval_minutes: u16,
        is_up_down_market: bool,
        status: MarketLifecycleStatus,
    ) -> MarketCatalogEntry {
        MarketCatalogEntry {
            market_id: id.to_string(),
            symbol: symbol.to_string(),
            interval_minutes,
            is_up_down_market,
            status,
        }
    }

    #[test]
    fn market_catalog_filter_keeps_only_active_btc_5m_up_down() {
        let service = MarketCatalogService::default();
        let catalog = vec![
            market("m1", "BTC", 5, true, MarketLifecycleStatus::Open),
            market("m2", "ETH", 5, true, MarketLifecycleStatus::Open),
            market("m3", "BTC", 15, true, MarketLifecycleStatus::Open),
            market("m4", "BTC", 5, false, MarketLifecycleStatus::Open),
            market("m5", "BTC", 5, true, MarketLifecycleStatus::Closed),
        ];

        let filtered = service.filter_active_scope_markets(&catalog);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].market_id, "m1");
    }

    #[test]
    fn market_catalog_filter_deduplicates_market_ids() {
        let service = MarketCatalogService::default();
        let catalog = vec![
            market("m1", "BTC", 5, true, MarketLifecycleStatus::Open),
            market("m1", "BTC", 5, true, MarketLifecycleStatus::Open),
        ];

        let filtered = service.filter_active_scope_markets(&catalog);
        assert_eq!(filtered.len(), 1);
    }

    #[test]
    fn subscription_delta_updates_on_market_status_change() {
        let service = MarketCatalogService::default();
        let mut current = BTreeSet::new();
        current.insert("m1".to_string());
        current.insert("m2".to_string());

        let new_catalog = vec![
            market("m1", "BTC", 5, true, MarketLifecycleStatus::Open),
            market("m2", "BTC", 5, true, MarketLifecycleStatus::Closed),
            market("m3", "BTC", 5, true, MarketLifecycleStatus::Open),
        ];

        let filtered = service.filter_active_scope_markets(&new_catalog);
        let delta = service.compute_subscription_delta(&current, &filtered);

        assert!(delta.to_subscribe.contains("m3"));
        assert!(delta.to_unsubscribe.contains("m2"));
        assert!(!delta.to_unsubscribe.contains("m1"));
    }

    #[test]
    fn stream_client_emits_data_event_when_connected() {
        let cfg = MarketDataConfig::default();
        let connector =
            MockConnector::with_outcomes(vec![Ok(MockConnection::with_events(vec![Ok(Some(
                PolymarketRawEvent {
                    market_id: "btc-5m-1".to_string(),
                    event_ts_ms: 1_234,
                    payload_json: "{\"type\":\"trade\"}".to_string(),
                },
            ))]))]);
        let mut client = stream_client(&cfg, connector);

        let msg = client.poll_next(1_000);
        assert!(matches!(msg, Some(PolymarketIngestionMessage::Data(_))));
    }

    #[test]
    fn stream_client_reconnects_after_receive_error() {
        let mut cfg = MarketDataConfig::default();
        cfg.reconnect_initial_backoff_ms = 10;
        cfg.reconnect_max_backoff_ms = 50;

        let connector = MockConnector::with_outcomes(vec![
            Ok(MockConnection::with_events(vec![Err(
                PolymarketStreamError::Receive("socket dropped".to_string()),
            )])),
            Ok(MockConnection::with_events(vec![Ok(Some(
                PolymarketRawEvent {
                    market_id: "btc-5m-1".to_string(),
                    event_ts_ms: 2_000,
                    payload_json: "{\"type\":\"book\"}".to_string(),
                },
            ))])),
        ]);
        let mut client = stream_client(&cfg, connector);

        let first = client.poll_next(100);
        assert!(matches!(
            first,
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::ConnectionLost { attempt: 1, .. }
            ))
        ));

        let before_due = client.poll_next(105);
        assert!(before_due.is_none());

        let reconnected = client.poll_next(110);
        assert!(matches!(
            reconnected,
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::Reconnected { attempt: 1 }
            ))
        ));

        let data = client.poll_next(110);
        assert!(matches!(data, Some(PolymarketIngestionMessage::Data(_))));
    }

    #[test]
    fn stream_client_applies_exponential_backoff_on_connect_failures() {
        let mut cfg = MarketDataConfig::default();
        cfg.reconnect_initial_backoff_ms = 10;
        cfg.reconnect_max_backoff_ms = 40;

        let connector = MockConnector::with_outcomes(vec![
            Err(PolymarketStreamError::Connect("dns failure".to_string())),
            Err(PolymarketStreamError::Connect("dns failure".to_string())),
            Ok(MockConnection::with_events(vec![Ok(Some(
                PolymarketRawEvent {
                    market_id: "btc-5m-1".to_string(),
                    event_ts_ms: 3_000,
                    payload_json: "{\"type\":\"trade\"}".to_string(),
                },
            ))])),
        ]);
        let mut client = stream_client(&cfg, connector);

        let first = client.poll_next(0);
        assert!(matches!(
            first,
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::ConnectionLost {
                    attempt: 1,
                    next_reconnect_at_ms: 10,
                    ..
                }
            ))
        ));

        assert!(client.poll_next(9).is_none());

        let second = client.poll_next(10);
        assert!(matches!(
            second,
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::ConnectionLost {
                    attempt: 2,
                    next_reconnect_at_ms: 30,
                    ..
                }
            ))
        ));

        assert!(client.poll_next(29).is_none());

        let reconnected = client.poll_next(30);
        assert!(matches!(
            reconnected,
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::Reconnected { attempt: 2 }
            ))
        ));

        let data = client.poll_next(30);
        assert!(matches!(data, Some(PolymarketIngestionMessage::Data(_))));
    }
}
