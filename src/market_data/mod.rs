use std::collections::{BTreeSet, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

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
            if self.connection.is_some() {
                self.pending_messages
                    .push_back(PolymarketIngestionMessage::Signal(
                        PolymarketStreamSignal::ConnectionLost {
                            reason: "subscription_update".to_string(),
                            attempt: 0,
                            next_reconnect_at_ms: 0,
                        },
                    ));
            }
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
        let backoff_i64 = i64::try_from(backoff).unwrap_or(i64::MAX);
        self.next_reconnect_at_ms = now_ms.saturating_add(backoff_i64);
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

#[derive(Debug, Clone, PartialEq)]
pub struct ReferencePriceEvent {
    pub symbol: String,
    pub event_ts_ms: i64,
    pub price_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReferenceStreamSignal {
    ConnectionLost {
        reason: String,
        attempt: u32,
        next_reconnect_at_ms: i64,
    },
    Reconnected {
        attempt: u32,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReferenceIngestionMessage {
    Data(ReferencePriceEvent),
    Signal(ReferenceStreamSignal),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReferenceStreamError {
    Connect(String),
    Receive(String),
}

impl core::fmt::Display for ReferenceStreamError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Connect(message) => write!(f, "connect error: {message}"),
            Self::Receive(message) => write!(f, "receive error: {message}"),
        }
    }
}

impl std::error::Error for ReferenceStreamError {}

pub trait ReferencePriceConnection {
    fn recv(&mut self) -> Result<Option<ReferencePriceEvent>, ReferenceStreamError>;
}

pub trait ReferencePriceConnector {
    type Connection: ReferencePriceConnection;
    fn connect(
        &mut self,
        ws_url: &str,
        symbol: &str,
    ) -> Result<Self::Connection, ReferenceStreamError>;
}

pub struct ReferencePriceClient<C: ReferencePriceConnector> {
    connector: C,
    ws_url: String,
    symbol: String,
    connection: Option<C::Connection>,
    reconnect_attempt: u32,
    initial_backoff_ms: u64,
    current_backoff_ms: u64,
    max_backoff_ms: u64,
    next_reconnect_at_ms: i64,
    pending_messages: VecDeque<ReferenceIngestionMessage>,
}

impl<C: ReferencePriceConnector> ReferencePriceClient<C> {
    pub fn new(config: &MarketDataConfig, connector: C) -> Result<Self, MarketDataConfigError> {
        config.validate()?;

        Ok(Self {
            connector,
            ws_url: config.reference_ws_url.clone(),
            symbol: config.market_symbol.trim().to_ascii_uppercase(),
            connection: None,
            reconnect_attempt: 0,
            initial_backoff_ms: config.reconnect_initial_backoff_ms,
            current_backoff_ms: config.reconnect_initial_backoff_ms,
            max_backoff_ms: config.reconnect_max_backoff_ms,
            next_reconnect_at_ms: 0,
            pending_messages: VecDeque::new(),
        })
    }

    pub fn poll_next(&mut self, now_ms: i64) -> Option<ReferenceIngestionMessage> {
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
            Ok(Some(event)) => Some(ReferenceIngestionMessage::Data(event)),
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

        match self.connector.connect(&self.ws_url, &self.symbol) {
            Ok(connection) => {
                let attempt = self.reconnect_attempt;
                self.connection = Some(connection);
                self.reconnect_attempt = 0;
                self.current_backoff_ms = self.initial_backoff_ms;
                self.next_reconnect_at_ms = 0;
                if attempt > 0 {
                    self.pending_messages
                        .push_back(ReferenceIngestionMessage::Signal(
                            ReferenceStreamSignal::Reconnected { attempt },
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
        let backoff_i64 = i64::try_from(backoff).unwrap_or(i64::MAX);
        self.next_reconnect_at_ms = now_ms.saturating_add(backoff_i64);
        self.current_backoff_ms = self
            .current_backoff_ms
            .saturating_mul(2)
            .min(self.max_backoff_ms);
        self.pending_messages
            .push_back(ReferenceIngestionMessage::Signal(
                ReferenceStreamSignal::ConnectionLost {
                    reason,
                    attempt: self.reconnect_attempt,
                    next_reconnect_at_ms: self.next_reconnect_at_ms,
                },
            ));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedSource {
    Polymarket,
    BtcReference,
    Replay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketEventKind {
    OrderBook,
    Trade,
    MidPrice,
    ReferencePrice,
    QualitySignal,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NormalizedEvent {
    pub source: FeedSource,
    pub kind: MarketEventKind,
    pub market_id: Option<String>,
    pub symbol: Option<String>,
    pub event_ts_ms: i64,
    pub ingest_ts_ms: i64,
    pub ingest_seq: u64,
    pub payload_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QualitySignal {
    StaleFeed {
        source: FeedSource,
        stale_for_ms: u64,
    },
    FeedRecovered {
        source: FeedSource,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedHealthState {
    Bootstrapping,
    Healthy,
    Degraded,
    Unhealthy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SourceQualityState {
    last_event_ingest_ts_ms: Option<i64>,
    health: FeedHealthState,
}

impl Default for SourceQualityState {
    fn default() -> Self {
        Self {
            last_event_ingest_ts_ms: None,
            health: FeedHealthState::Bootstrapping,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataQualityMonitor {
    stale_feed_threshold_ms: u64,
    hard_stale_feed_threshold_ms: u64,
    polymarket_state: SourceQualityState,
    reference_state: SourceQualityState,
    replay_state: SourceQualityState,
}

impl DataQualityMonitor {
    pub fn from_config(config: &MarketDataConfig) -> Result<Self, MarketDataConfigError> {
        config.validate()?;
        Ok(Self {
            stale_feed_threshold_ms: config.stale_feed_threshold_ms,
            hard_stale_feed_threshold_ms: config.hard_stale_feed_threshold_ms,
            polymarket_state: SourceQualityState::default(),
            reference_state: SourceQualityState::default(),
            replay_state: SourceQualityState::default(),
        })
    }

    pub fn observe_event(
        &mut self,
        source: FeedSource,
        ingest_ts_ms: i64,
    ) -> Option<QualitySignal> {
        let state = self.source_state_mut(source);
        let should_emit_recovered = matches!(
            state.health,
            FeedHealthState::Degraded | FeedHealthState::Unhealthy
        );
        state.last_event_ingest_ts_ms = Some(ingest_ts_ms);
        state.health = FeedHealthState::Healthy;
        if should_emit_recovered {
            Some(QualitySignal::FeedRecovered { source })
        } else {
            None
        }
    }

    pub fn check_source(&mut self, source: FeedSource, now_ms: i64) -> Option<QualitySignal> {
        let stale_feed_threshold_ms = self.stale_feed_threshold_ms;
        let hard_stale_feed_threshold_ms = self.hard_stale_feed_threshold_ms;
        let state = self.source_state_mut(source);
        let last_event_ingest_ts_ms = match state.last_event_ingest_ts_ms {
            Some(last_event_ingest_ts_ms) => last_event_ingest_ts_ms,
            None => {
                state.health = FeedHealthState::Bootstrapping;
                return None;
            }
        };
        let stale_for_ms = Self::saturating_diff_ms(last_event_ingest_ts_ms, now_ms);
        let next_health = Self::classify_health(
            stale_for_ms,
            stale_feed_threshold_ms,
            hard_stale_feed_threshold_ms,
        );
        let previous_health = state.health;
        state.health = next_health;

        let crossed_stale_boundary = matches!(previous_health, FeedHealthState::Healthy)
            && matches!(
                next_health,
                FeedHealthState::Degraded | FeedHealthState::Unhealthy
            );
        if crossed_stale_boundary {
            Some(QualitySignal::StaleFeed {
                source,
                stale_for_ms,
            })
        } else {
            None
        }
    }

    pub fn check_all(&mut self, now_ms: i64) -> Vec<QualitySignal> {
        let sources = [
            FeedSource::Polymarket,
            FeedSource::BtcReference,
            FeedSource::Replay,
        ];
        let mut signals = Vec::new();
        for source in sources {
            if let Some(signal) = self.check_source(source, now_ms) {
                signals.push(signal);
            }
        }
        signals
    }

    pub fn health_state(&self, source: FeedSource) -> FeedHealthState {
        self.source_state(source).health
    }

    fn source_state_mut(&mut self, source: FeedSource) -> &mut SourceQualityState {
        match source {
            FeedSource::Polymarket => &mut self.polymarket_state,
            FeedSource::BtcReference => &mut self.reference_state,
            FeedSource::Replay => &mut self.replay_state,
        }
    }

    fn source_state(&self, source: FeedSource) -> &SourceQualityState {
        match source {
            FeedSource::Polymarket => &self.polymarket_state,
            FeedSource::BtcReference => &self.reference_state,
            FeedSource::Replay => &self.replay_state,
        }
    }

    fn classify_health(
        stale_for_ms: u64,
        stale_feed_threshold_ms: u64,
        hard_stale_feed_threshold_ms: u64,
    ) -> FeedHealthState {
        if stale_for_ms > hard_stale_feed_threshold_ms {
            FeedHealthState::Unhealthy
        } else if stale_for_ms > stale_feed_threshold_ms {
            FeedHealthState::Degraded
        } else {
            FeedHealthState::Healthy
        }
    }

    fn saturating_diff_ms(from_ms: i64, to_ms: i64) -> u64 {
        let diff = to_ms.saturating_sub(from_ms);
        u64::try_from(diff).unwrap_or(0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceAssignError {
    Overflow { source: FeedSource },
}

impl core::fmt::Display for SequenceAssignError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Overflow { source } => write!(f, "ingest_seq overflow for source={source:?}"),
        }
    }
}

impl std::error::Error for SequenceAssignError {}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SequenceAssigner {
    polymarket_next_seq: u64,
    reference_next_seq: u64,
    replay_next_seq: u64,
}

impl SequenceAssigner {
    pub fn next_seq(&mut self, source: FeedSource) -> Result<u64, SequenceAssignError> {
        let target = match source {
            FeedSource::Polymarket => &mut self.polymarket_next_seq,
            FeedSource::BtcReference => &mut self.reference_next_seq,
            FeedSource::Replay => &mut self.replay_next_seq,
        };
        let next = target
            .checked_add(1)
            .ok_or(SequenceAssignError::Overflow { source })?;
        *target = next;
        Ok(next)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventNormalizeError {
    InvalidTimestamp {
        field: &'static str,
        value: i64,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    Sequence(SequenceAssignError),
    Serialize(String),
}

impl core::fmt::Display for EventNormalizeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidTimestamp { field, value } => {
                write!(f, "invalid timestamp for {field}: {value}")
            }
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::Sequence(err) => write!(f, "{err}"),
            Self::Serialize(message) => write!(f, "serialization error: {message}"),
        }
    }
}

impl std::error::Error for EventNormalizeError {}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EventNormalizer;

impl EventNormalizer {
    pub fn normalize_polymarket_event(
        &self,
        event: &PolymarketRawEvent,
        ingest_ts_ms: i64,
        kind: MarketEventKind,
        sequence_assigner: &mut SequenceAssigner,
    ) -> Result<NormalizedEvent, EventNormalizeError> {
        Self::validate_timestamp("event_ts_ms", event.event_ts_ms)?;
        Self::validate_timestamp("ingest_ts_ms", ingest_ts_ms)?;
        if event.market_id.trim().is_empty() {
            return Err(EventNormalizeError::InvalidValue {
                field: "market_id",
                message: "must not be empty".to_string(),
            });
        }
        if !matches!(
            kind,
            MarketEventKind::OrderBook | MarketEventKind::Trade | MarketEventKind::MidPrice
        ) {
            return Err(EventNormalizeError::InvalidValue {
                field: "kind",
                message: "polymarket events must be orderbook/trade/midprice".to_string(),
            });
        }
        let ingest_seq = sequence_assigner
            .next_seq(FeedSource::Polymarket)
            .map_err(EventNormalizeError::Sequence)?;
        Ok(NormalizedEvent {
            source: FeedSource::Polymarket,
            kind,
            market_id: Some(event.market_id.clone()),
            symbol: None,
            event_ts_ms: event.event_ts_ms,
            ingest_ts_ms,
            ingest_seq,
            payload_json: event.payload_json.clone(),
        })
    }

    pub fn normalize_reference_event(
        &self,
        event: &ReferencePriceEvent,
        ingest_ts_ms: i64,
        sequence_assigner: &mut SequenceAssigner,
    ) -> Result<NormalizedEvent, EventNormalizeError> {
        Self::validate_timestamp("event_ts_ms", event.event_ts_ms)?;
        Self::validate_timestamp("ingest_ts_ms", ingest_ts_ms)?;
        if event.symbol.trim().is_empty() {
            return Err(EventNormalizeError::InvalidValue {
                field: "symbol",
                message: "must not be empty".to_string(),
            });
        }
        if !event.price_usd.is_finite() || event.price_usd <= 0.0 {
            return Err(EventNormalizeError::InvalidValue {
                field: "price_usd",
                message: "must be finite and > 0".to_string(),
            });
        }

        let payload = serde_json::json!({
            "symbol": event.symbol,
            "price_usd": event.price_usd
        })
        .to_string();
        let ingest_seq = sequence_assigner
            .next_seq(FeedSource::BtcReference)
            .map_err(EventNormalizeError::Sequence)?;

        Ok(NormalizedEvent {
            source: FeedSource::BtcReference,
            kind: MarketEventKind::ReferencePrice,
            market_id: None,
            symbol: Some(event.symbol.clone()),
            event_ts_ms: event.event_ts_ms,
            ingest_ts_ms,
            ingest_seq,
            payload_json: payload,
        })
    }

    fn validate_timestamp(field: &'static str, value: i64) -> Result<(), EventNormalizeError> {
        if value <= 0 {
            return Err(EventNormalizeError::InvalidTimestamp { field, value });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageWriteError {
    InvalidTimestamp { field: &'static str, value: i64 },
    Io { path: String, message: String },
    Serialize(String),
}

impl core::fmt::Display for StorageWriteError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidTimestamp { field, value } => {
                write!(f, "invalid timestamp for {field}: {value}")
            }
            Self::Io { path, message } => write!(f, "io error for {path}: {message}"),
            Self::Serialize(message) => write!(f, "serialization error: {message}"),
        }
    }
}

impl std::error::Error for StorageWriteError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageWriter {
    raw_path: PathBuf,
    normalized_path: PathBuf,
    quality_path: PathBuf,
}

impl StorageWriter {
    pub fn from_config(config: &MarketDataConfig) -> Result<Self, MarketDataConfigError> {
        config.validate()?;
        Ok(Self {
            raw_path: PathBuf::from(config.raw_storage_path.trim()),
            normalized_path: PathBuf::from(config.normalized_storage_path.trim()),
            quality_path: PathBuf::from(config.quality_storage_path.trim()),
        })
    }

    pub fn append_raw_event(
        &self,
        source: FeedSource,
        received_at_ms: i64,
        raw_payload: &str,
    ) -> Result<(), StorageWriteError> {
        validate_positive_ts("received_at_ms", received_at_ms)?;
        let payload = serde_json::json!({
            "source": feed_source_as_str(source),
            "received_at_ms": received_at_ms,
            "raw_payload": raw_payload
        });
        append_json_line(&self.raw_path, &payload)
    }

    pub fn append_normalized_event(
        &self,
        event: &NormalizedEvent,
    ) -> Result<(), StorageWriteError> {
        validate_positive_ts("event_ts_ms", event.event_ts_ms)?;
        validate_positive_ts("ingest_ts_ms", event.ingest_ts_ms)?;
        let payload = serde_json::json!({
            "source": feed_source_as_str(event.source),
            "kind": market_event_kind_as_str(event.kind),
            "market_id": event.market_id.as_deref(),
            "symbol": event.symbol.as_deref(),
            "event_ts_ms": event.event_ts_ms,
            "ingest_ts_ms": event.ingest_ts_ms,
            "ingest_seq": event.ingest_seq,
            "payload_json": &event.payload_json
        });
        append_json_line(&self.normalized_path, &payload)
    }

    pub fn append_quality_event(
        &self,
        signal: &QualitySignal,
        signal_ts_ms: i64,
    ) -> Result<(), StorageWriteError> {
        validate_positive_ts("signal_ts_ms", signal_ts_ms)?;
        let (source, signal_type, details_json) = quality_signal_storage_view(signal);
        let payload = serde_json::json!({
            "source": feed_source_as_str(source),
            "signal_type": signal_type,
            "signal_ts_ms": signal_ts_ms,
            "details_json": details_json
        });
        append_json_line(&self.quality_path, &payload)
    }
}

fn append_json_line(path: &Path, payload: &serde_json::Value) -> Result<(), StorageWriteError> {
    ensure_parent_dir(path)?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|err| StorageWriteError::Io {
            path: path.display().to_string(),
            message: err.to_string(),
        })?;
    serde_json::to_writer(&mut file, payload)
        .map_err(|err| StorageWriteError::Serialize(err.to_string()))?;
    file.write_all(b"\n").map_err(|err| StorageWriteError::Io {
        path: path.display().to_string(),
        message: err.to_string(),
    })?;
    Ok(())
}

fn ensure_parent_dir(path: &Path) -> Result<(), StorageWriteError> {
    if let Some(parent) = path.parent() {
        if parent.as_os_str().is_empty() {
            return Ok(());
        }
        std::fs::create_dir_all(parent).map_err(|err| StorageWriteError::Io {
            path: parent.display().to_string(),
            message: err.to_string(),
        })?;
    }
    Ok(())
}

fn validate_positive_ts(field: &'static str, value: i64) -> Result<(), StorageWriteError> {
    if value <= 0 {
        return Err(StorageWriteError::InvalidTimestamp { field, value });
    }
    Ok(())
}

fn feed_source_as_str(source: FeedSource) -> &'static str {
    match source {
        FeedSource::Polymarket => "polymarket",
        FeedSource::BtcReference => "btc_reference",
        FeedSource::Replay => "replay",
    }
}

fn market_event_kind_as_str(kind: MarketEventKind) -> &'static str {
    match kind {
        MarketEventKind::OrderBook => "order_book",
        MarketEventKind::Trade => "trade",
        MarketEventKind::MidPrice => "mid_price",
        MarketEventKind::ReferencePrice => "reference_price",
        MarketEventKind::QualitySignal => "quality_signal",
    }
}

fn quality_signal_storage_view(signal: &QualitySignal) -> (FeedSource, &'static str, String) {
    match signal {
        QualitySignal::StaleFeed {
            source,
            stale_for_ms,
        } => (
            *source,
            "STALE_FEED",
            serde_json::json!({ "stale_for_ms": stale_for_ms }).to_string(),
        ),
        QualitySignal::FeedRecovered { source } => (*source, "FEED_RECOVERED", "{}".to_string()),
    }
}

pub trait MarketEventStream {
    fn poll_next(&mut self, now_ms: i64) -> Option<NormalizedEvent>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayReaderError {
    InvalidConfig {
        field: &'static str,
        message: String,
    },
    Io {
        path: String,
        message: String,
    },
    ParseLine {
        line: usize,
        message: String,
    },
}

impl core::fmt::Display for ReplayReaderError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidConfig { field, message } => {
                write!(f, "invalid replay config for {field}: {message}")
            }
            Self::Io { path, message } => write!(f, "replay io error for {path}: {message}"),
            Self::ParseLine { line, message } => {
                write!(f, "replay parse error at line {line}: {message}")
            }
        }
    }
}

impl std::error::Error for ReplayReaderError {}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ReplayReader {
    events: VecDeque<NormalizedEvent>,
}

impl ReplayReader {
    pub fn from_config(config: &MarketDataConfig) -> Result<Self, ReplayReaderError> {
        let replay_source_path = config
            .replay_source_path
            .as_deref()
            .unwrap_or("")
            .trim()
            .to_string();
        if replay_source_path.is_empty() {
            return Err(ReplayReaderError::InvalidConfig {
                field: "replay_source_path",
                message: "must be set for replay reader".to_string(),
            });
        }
        Self::from_path(&replay_source_path)
    }

    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, ReplayReaderError> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path).map_err(|err| ReplayReaderError::Io {
            path: path.display().to_string(),
            message: err.to_string(),
        })?;

        let mut events = VecDeque::new();
        for (idx, line) in content.lines().enumerate() {
            let line_no = idx + 1;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let value: serde_json::Value =
                serde_json::from_str(trimmed).map_err(|err| ReplayReaderError::ParseLine {
                    line: line_no,
                    message: format!("invalid json: {err}"),
                })?;
            let event = parse_normalized_event_value(&value).map_err(|message| {
                ReplayReaderError::ParseLine {
                    line: line_no,
                    message,
                }
            })?;
            events.push_back(event);
        }

        Ok(Self { events })
    }

    pub fn remaining_events(&self) -> usize {
        self.events.len()
    }

    pub fn poll_next(&mut self, now_ms: i64) -> Option<NormalizedEvent> {
        <Self as MarketEventStream>::poll_next(self, now_ms)
    }
}

impl MarketEventStream for ReplayReader {
    fn poll_next(&mut self, _now_ms: i64) -> Option<NormalizedEvent> {
        self.events.pop_front()
    }
}

fn parse_normalized_event_value(value: &serde_json::Value) -> Result<NormalizedEvent, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "expected json object".to_string())?;

    let source_raw = object
        .get("source")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "missing or invalid field: source".to_string())?;
    let source = feed_source_from_str(source_raw)
        .ok_or_else(|| format!("unknown source value: {source_raw}"))?;

    let kind_raw = object
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "missing or invalid field: kind".to_string())?;
    let kind = market_event_kind_from_str(kind_raw)
        .ok_or_else(|| format!("unknown kind value: {kind_raw}"))?;

    let market_id = optional_string_field(object.get("market_id"), "market_id")?;
    let symbol = optional_string_field(object.get("symbol"), "symbol")?;
    let event_ts_ms = required_i64_field(object.get("event_ts_ms"), "event_ts_ms")?;
    let ingest_ts_ms = required_i64_field(object.get("ingest_ts_ms"), "ingest_ts_ms")?;
    let ingest_seq = required_u64_field(object.get("ingest_seq"), "ingest_seq")?;
    let payload_json = object
        .get("payload_json")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "missing or invalid field: payload_json".to_string())?
        .to_string();

    Ok(NormalizedEvent {
        source,
        kind,
        market_id,
        symbol,
        event_ts_ms,
        ingest_ts_ms,
        ingest_seq,
        payload_json,
    })
}

fn feed_source_from_str(value: &str) -> Option<FeedSource> {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "polymarket" => Some(FeedSource::Polymarket),
        "btc_reference" => Some(FeedSource::BtcReference),
        "replay" => Some(FeedSource::Replay),
        _ => None,
    }
}

fn market_event_kind_from_str(value: &str) -> Option<MarketEventKind> {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "order_book" => Some(MarketEventKind::OrderBook),
        "trade" => Some(MarketEventKind::Trade),
        "mid_price" => Some(MarketEventKind::MidPrice),
        "reference_price" => Some(MarketEventKind::ReferencePrice),
        "quality_signal" => Some(MarketEventKind::QualitySignal),
        _ => None,
    }
}

fn optional_string_field(
    value: Option<&serde_json::Value>,
    field: &'static str,
) -> Result<Option<String>, String> {
    match value {
        None => Ok(None),
        Some(raw) if raw.is_null() => Ok(None),
        Some(raw) => raw
            .as_str()
            .map(|v| Some(v.to_string()))
            .ok_or_else(|| format!("invalid field type for {field}: expected string or null")),
    }
}

fn required_i64_field(
    value: Option<&serde_json::Value>,
    field: &'static str,
) -> Result<i64, String> {
    value
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| format!("missing or invalid field: {field}"))
}

fn required_u64_field(
    value: Option<&serde_json::Value>,
    field: &'static str,
) -> Result<u64, String> {
    value
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| format!("missing or invalid field: {field}"))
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
        if self.reconnect_max_backoff_ms > i64::MAX as u64 {
            return Err(MarketDataConfigError::InvalidValue {
                field: "reconnect_max_backoff_ms",
                message: "must be <= i64::MAX".to_string(),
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
    let trimmed = value.trim();
    let parsed = match reqwest::Url::parse(trimmed) {
        Ok(parsed) => parsed,
        Err(_) => return false,
    };
    matches!(parsed.scheme(), "ws" | "wss") && parsed.host_str().is_some()
}

fn is_http_url(value: &str) -> bool {
    let trimmed = value.trim();
    let parsed = match reqwest::Url::parse(trimmed) {
        Ok(parsed) => parsed,
        Err(_) => return false,
    };
    matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some()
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

    #[derive(Default)]
    struct MockReferenceConnector {
        outcomes: VecDeque<Result<MockReferenceConnection, ReferenceStreamError>>,
        connect_calls: usize,
    }

    impl MockReferenceConnector {
        fn with_outcomes(
            outcomes: Vec<Result<MockReferenceConnection, ReferenceStreamError>>,
        ) -> Self {
            Self {
                outcomes: outcomes.into(),
                connect_calls: 0,
            }
        }
    }

    impl ReferencePriceConnector for MockReferenceConnector {
        type Connection = MockReferenceConnection;

        fn connect(
            &mut self,
            _ws_url: &str,
            _symbol: &str,
        ) -> Result<Self::Connection, ReferenceStreamError> {
            self.connect_calls += 1;
            self.outcomes.pop_front().unwrap_or_else(|| {
                Err(ReferenceStreamError::Connect(
                    "no more connector outcomes".to_string(),
                ))
            })
        }
    }

    struct MockReferenceConnection {
        events: VecDeque<Result<Option<ReferencePriceEvent>, ReferenceStreamError>>,
    }

    impl MockReferenceConnection {
        fn with_events(
            events: Vec<Result<Option<ReferencePriceEvent>, ReferenceStreamError>>,
        ) -> Self {
            Self {
                events: events.into(),
            }
        }
    }

    impl ReferencePriceConnection for MockReferenceConnection {
        fn recv(&mut self) -> Result<Option<ReferencePriceEvent>, ReferenceStreamError> {
            self.events.pop_front().unwrap_or(Ok(None))
        }
    }

    fn reference_client(
        config: &MarketDataConfig,
        connector: MockReferenceConnector,
    ) -> ReferencePriceClient<MockReferenceConnector> {
        ReferencePriceClient::new(config, connector).expect("reference client init")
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
    fn rejects_ws_url_without_host() {
        let mut cfg = MarketDataConfig::default();
        cfg.polymarket_ws_url = "wss://".to_string();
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
    fn rejects_backoff_larger_than_i64_max() {
        let mut cfg = MarketDataConfig::default();
        cfg.reconnect_max_backoff_ms = (i64::MAX as u64).saturating_add(1);
        let err = cfg.validate();
        assert!(matches!(
            err,
            Err(MarketDataConfigError::InvalidValue {
                field: "reconnect_max_backoff_ms",
                ..
            })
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

    #[test]
    fn update_subscriptions_emits_connection_lost_signal_when_connection_active() {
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

        let first = client.poll_next(0);
        assert!(matches!(first, Some(PolymarketIngestionMessage::Data(_))));

        let mut updated = BTreeSet::new();
        updated.insert("btc-5m-2".to_string());
        client.update_subscriptions(updated);

        let next = client.poll_next(1);
        assert!(matches!(
            next,
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::ConnectionLost {
                    reason,
                    attempt: 0,
                    next_reconnect_at_ms: 0
                }
            )) if reason == "subscription_update"
        ));
    }

    #[test]
    fn reference_client_emits_data_event_when_connected() {
        let cfg = MarketDataConfig::default();
        let connector = MockReferenceConnector::with_outcomes(vec![Ok(
            MockReferenceConnection::with_events(vec![Ok(Some(ReferencePriceEvent {
                symbol: "BTC".to_string(),
                event_ts_ms: 9_001,
                price_usd: 65_000.5,
            }))]),
        )]);
        let mut client = reference_client(&cfg, connector);

        let msg = client.poll_next(1_000);
        assert!(matches!(
            msg,
            Some(ReferenceIngestionMessage::Data(ReferencePriceEvent {
                ref symbol,
                event_ts_ms: 9_001,
                price_usd
            })) if symbol == "BTC" && (price_usd - 65_000.5).abs() < f64::EPSILON
        ));
    }

    #[test]
    fn reference_client_reconnects_after_receive_error() {
        let mut cfg = MarketDataConfig::default();
        cfg.reconnect_initial_backoff_ms = 10;
        cfg.reconnect_max_backoff_ms = 50;

        let connector = MockReferenceConnector::with_outcomes(vec![
            Ok(MockReferenceConnection::with_events(vec![Err(
                ReferenceStreamError::Receive("feed dropped".to_string()),
            )])),
            Ok(MockReferenceConnection::with_events(vec![Ok(Some(
                ReferencePriceEvent {
                    symbol: "BTC".to_string(),
                    event_ts_ms: 9_010,
                    price_usd: 64_999.1,
                },
            ))])),
        ]);
        let mut client = reference_client(&cfg, connector);

        let first = client.poll_next(100);
        assert!(matches!(
            first,
            Some(ReferenceIngestionMessage::Signal(
                ReferenceStreamSignal::ConnectionLost { attempt: 1, .. }
            ))
        ));

        let before_due = client.poll_next(105);
        assert!(before_due.is_none());

        let reconnected = client.poll_next(110);
        assert!(matches!(
            reconnected,
            Some(ReferenceIngestionMessage::Signal(
                ReferenceStreamSignal::Reconnected { attempt: 1 }
            ))
        ));

        let data = client.poll_next(110);
        assert!(matches!(data, Some(ReferenceIngestionMessage::Data(_))));
    }

    #[test]
    fn reference_client_applies_exponential_backoff_on_connect_failures() {
        let mut cfg = MarketDataConfig::default();
        cfg.reconnect_initial_backoff_ms = 10;
        cfg.reconnect_max_backoff_ms = 40;

        let connector = MockReferenceConnector::with_outcomes(vec![
            Err(ReferenceStreamError::Connect("dns failure".to_string())),
            Err(ReferenceStreamError::Connect("dns failure".to_string())),
            Ok(MockReferenceConnection::with_events(vec![Ok(Some(
                ReferencePriceEvent {
                    symbol: "BTC".to_string(),
                    event_ts_ms: 9_020,
                    price_usd: 65_010.0,
                },
            ))])),
        ]);
        let mut client = reference_client(&cfg, connector);

        let first = client.poll_next(0);
        assert!(matches!(
            first,
            Some(ReferenceIngestionMessage::Signal(
                ReferenceStreamSignal::ConnectionLost {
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
            Some(ReferenceIngestionMessage::Signal(
                ReferenceStreamSignal::ConnectionLost {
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
            Some(ReferenceIngestionMessage::Signal(
                ReferenceStreamSignal::Reconnected { attempt: 2 }
            ))
        ));

        let data = client.poll_next(30);
        assert!(matches!(data, Some(ReferenceIngestionMessage::Data(_))));
    }

    #[test]
    fn event_normalizer_maps_polymarket_event_to_unified_schema() {
        let normalizer = EventNormalizer;
        let mut sequence_assigner = SequenceAssigner::default();
        let raw = PolymarketRawEvent {
            market_id: "btc-5m-1".to_string(),
            event_ts_ms: 1_500,
            payload_json: "{\"type\":\"trade\",\"px\":\"65000\"}".to_string(),
        };

        let normalized = normalizer
            .normalize_polymarket_event(&raw, 1_501, MarketEventKind::Trade, &mut sequence_assigner)
            .expect("normalize polymarket");

        assert_eq!(normalized.source, FeedSource::Polymarket);
        assert_eq!(normalized.kind, MarketEventKind::Trade);
        assert_eq!(normalized.market_id.as_deref(), Some("btc-5m-1"));
        assert_eq!(normalized.symbol, None);
        assert_eq!(normalized.event_ts_ms, 1_500);
        assert_eq!(normalized.ingest_ts_ms, 1_501);
        assert_eq!(normalized.ingest_seq, 1);
        assert_eq!(normalized.payload_json, raw.payload_json);
    }

    #[test]
    fn event_normalizer_maps_reference_event_to_unified_schema() {
        let normalizer = EventNormalizer;
        let mut sequence_assigner = SequenceAssigner::default();
        let raw = ReferencePriceEvent {
            symbol: "BTCUSDT".to_string(),
            event_ts_ms: 2_000,
            price_usd: 64_995.5,
        };

        let normalized = normalizer
            .normalize_reference_event(&raw, 2_001, &mut sequence_assigner)
            .expect("normalize reference");

        assert_eq!(normalized.source, FeedSource::BtcReference);
        assert_eq!(normalized.kind, MarketEventKind::ReferencePrice);
        assert_eq!(normalized.market_id, None);
        assert_eq!(normalized.symbol.as_deref(), Some("BTCUSDT"));
        assert_eq!(normalized.event_ts_ms, 2_000);
        assert_eq!(normalized.ingest_ts_ms, 2_001);
        assert_eq!(normalized.ingest_seq, 1);
        assert!(normalized.payload_json.contains("\"symbol\":\"BTCUSDT\""));
        assert!(normalized.payload_json.contains("\"price_usd\":64995.5"));
    }

    #[test]
    fn event_normalizer_rejects_reference_event_with_non_finite_price() {
        let normalizer = EventNormalizer;
        let mut sequence_assigner = SequenceAssigner::default();
        let raw = ReferencePriceEvent {
            symbol: "BTCUSDT".to_string(),
            event_ts_ms: 2_000,
            price_usd: f64::NAN,
        };

        let err = normalizer.normalize_reference_event(&raw, 2_001, &mut sequence_assigner);
        assert!(matches!(err, Err(EventNormalizeError::InvalidValue { .. })));
    }

    #[test]
    fn event_normalizer_rejects_polymarket_event_with_invalid_kind() {
        let normalizer = EventNormalizer;
        let mut sequence_assigner = SequenceAssigner::default();
        let raw = PolymarketRawEvent {
            market_id: "btc-5m-1".to_string(),
            event_ts_ms: 1_500,
            payload_json: "{}".to_string(),
        };

        let err = normalizer.normalize_polymarket_event(
            &raw,
            1_501,
            MarketEventKind::ReferencePrice,
            &mut sequence_assigner,
        );
        assert!(matches!(err, Err(EventNormalizeError::InvalidValue { .. })));
    }

    #[test]
    fn sequence_assigner_is_monotonic_per_source() {
        let mut assigner = SequenceAssigner::default();

        assert_eq!(assigner.next_seq(FeedSource::Polymarket), Ok(1));
        assert_eq!(assigner.next_seq(FeedSource::Polymarket), Ok(2));
        assert_eq!(assigner.next_seq(FeedSource::BtcReference), Ok(1));
        assert_eq!(assigner.next_seq(FeedSource::Replay), Ok(1));
        assert_eq!(assigner.next_seq(FeedSource::BtcReference), Ok(2));
    }

    #[test]
    fn event_normalizer_assigns_independent_sequences_for_sources() {
        let normalizer = EventNormalizer;
        let mut assigner = SequenceAssigner::default();

        let poly1 = PolymarketRawEvent {
            market_id: "btc-5m-1".to_string(),
            event_ts_ms: 10_000,
            payload_json: "{\"type\":\"trade\"}".to_string(),
        };
        let ref1 = ReferencePriceEvent {
            symbol: "BTCUSDT".to_string(),
            event_ts_ms: 10_001,
            price_usd: 65_111.0,
        };
        let poly2 = PolymarketRawEvent {
            market_id: "btc-5m-2".to_string(),
            event_ts_ms: 10_002,
            payload_json: "{\"type\":\"book\"}".to_string(),
        };

        let n1 = normalizer
            .normalize_polymarket_event(&poly1, 10_010, MarketEventKind::Trade, &mut assigner)
            .expect("normalize poly1");
        let n2 = normalizer
            .normalize_reference_event(&ref1, 10_011, &mut assigner)
            .expect("normalize ref1");
        let n3 = normalizer
            .normalize_polymarket_event(&poly2, 10_012, MarketEventKind::OrderBook, &mut assigner)
            .expect("normalize poly2");

        assert_eq!(n1.ingest_seq, 1);
        assert_eq!(n2.ingest_seq, 1);
        assert_eq!(n3.ingest_seq, 2);
    }

    fn quality_monitor(
        stale_feed_threshold_ms: u64,
        hard_stale_feed_threshold_ms: u64,
    ) -> DataQualityMonitor {
        let mut cfg = MarketDataConfig::default();
        cfg.stale_feed_threshold_ms = stale_feed_threshold_ms;
        cfg.hard_stale_feed_threshold_ms = hard_stale_feed_threshold_ms;
        DataQualityMonitor::from_config(&cfg).expect("data quality monitor init")
    }

    #[test]
    fn data_quality_monitor_emits_stale_signal_once_after_threshold() {
        let mut monitor = quality_monitor(200, 500);
        assert_eq!(
            monitor.health_state(FeedSource::Polymarket),
            FeedHealthState::Bootstrapping
        );

        assert_eq!(monitor.observe_event(FeedSource::Polymarket, 1_000), None);
        assert_eq!(
            monitor.health_state(FeedSource::Polymarket),
            FeedHealthState::Healthy
        );
        assert_eq!(monitor.check_source(FeedSource::Polymarket, 1_199), None);

        let stale = monitor.check_source(FeedSource::Polymarket, 1_201);
        assert_eq!(
            stale,
            Some(QualitySignal::StaleFeed {
                source: FeedSource::Polymarket,
                stale_for_ms: 201
            })
        );
        assert_eq!(
            monitor.health_state(FeedSource::Polymarket),
            FeedHealthState::Degraded
        );

        let duplicate_stale = monitor.check_source(FeedSource::Polymarket, 1_300);
        assert_eq!(duplicate_stale, None);
    }

    #[test]
    fn data_quality_monitor_emits_recovered_after_new_event() {
        let mut monitor = quality_monitor(200, 350);
        assert_eq!(monitor.observe_event(FeedSource::Polymarket, 1_000), None);

        let stale = monitor.check_source(FeedSource::Polymarket, 1_401);
        assert_eq!(
            stale,
            Some(QualitySignal::StaleFeed {
                source: FeedSource::Polymarket,
                stale_for_ms: 401
            })
        );
        assert_eq!(
            monitor.health_state(FeedSource::Polymarket),
            FeedHealthState::Unhealthy
        );

        let recovered = monitor.observe_event(FeedSource::Polymarket, 1_410);
        assert_eq!(
            recovered,
            Some(QualitySignal::FeedRecovered {
                source: FeedSource::Polymarket
            })
        );
        assert_eq!(
            monitor.health_state(FeedSource::Polymarket),
            FeedHealthState::Healthy
        );
        assert_eq!(monitor.observe_event(FeedSource::Polymarket, 1_411), None);
    }

    #[test]
    fn data_quality_monitor_tracks_sources_independently() {
        let mut monitor = quality_monitor(200, 500);
        assert_eq!(monitor.observe_event(FeedSource::Polymarket, 1_000), None);
        assert_eq!(monitor.observe_event(FeedSource::BtcReference, 1_100), None);

        let signals = monitor.check_all(1_260);
        assert_eq!(
            signals,
            vec![QualitySignal::StaleFeed {
                source: FeedSource::Polymarket,
                stale_for_ms: 260
            }]
        );
        assert_eq!(
            monitor.health_state(FeedSource::Polymarket),
            FeedHealthState::Degraded
        );
        assert_eq!(
            monitor.health_state(FeedSource::BtcReference),
            FeedHealthState::Healthy
        );

        let recovered = monitor.observe_event(FeedSource::Polymarket, 1_270);
        assert_eq!(
            recovered,
            Some(QualitySignal::FeedRecovered {
                source: FeedSource::Polymarket
            })
        );
    }

    fn temp_storage_root(test_name: &str) -> PathBuf {
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        std::env::temp_dir().join(format!("trading-bot-market-data-storage-{test_name}-{ts}"))
    }

    fn storage_config(root: &Path) -> MarketDataConfig {
        let mut cfg = MarketDataConfig::default();
        cfg.raw_storage_path = root.join("raw/raw_events.jsonl").display().to_string();
        cfg.normalized_storage_path = root
            .join("normalized/normalized_events.jsonl")
            .display()
            .to_string();
        cfg.quality_storage_path = root
            .join("quality/quality_events.jsonl")
            .display()
            .to_string();
        cfg
    }

    fn read_jsonl(path: &Path) -> Vec<serde_json::Value> {
        let content = std::fs::read_to_string(path).expect("read jsonl");
        content
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("valid json line"))
            .collect()
    }

    #[test]
    fn storage_writer_appends_raw_events_without_overwrite() {
        let root = temp_storage_root("raw-append");
        let cfg = storage_config(&root);
        let writer = StorageWriter::from_config(&cfg).expect("storage writer init");
        writer
            .append_raw_event(FeedSource::Polymarket, 10_000, "{\"type\":\"trade\"}")
            .expect("append first raw event");
        writer
            .append_raw_event(FeedSource::Polymarket, 10_001, "{\"type\":\"book\"}")
            .expect("append second raw event");

        let raw_path = PathBuf::from(&cfg.raw_storage_path);
        let lines = read_jsonl(&raw_path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["source"], "polymarket");
        assert_eq!(lines[0]["received_at_ms"], 10_000);
        assert_eq!(lines[1]["received_at_ms"], 10_001);
        assert_eq!(lines[1]["raw_payload"], "{\"type\":\"book\"}");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn storage_writer_persists_normalized_and_quality_events() {
        let root = temp_storage_root("normalized-quality");
        let cfg = storage_config(&root);
        let writer = StorageWriter::from_config(&cfg).expect("storage writer init");

        let normalized = NormalizedEvent {
            source: FeedSource::BtcReference,
            kind: MarketEventKind::ReferencePrice,
            market_id: None,
            symbol: Some("BTCUSDT".to_string()),
            event_ts_ms: 20_000,
            ingest_ts_ms: 20_001,
            ingest_seq: 7,
            payload_json: "{\"symbol\":\"BTCUSDT\",\"price_usd\":65000.0}".to_string(),
        };
        writer
            .append_normalized_event(&normalized)
            .expect("append normalized event");
        writer
            .append_quality_event(
                &QualitySignal::StaleFeed {
                    source: FeedSource::BtcReference,
                    stale_for_ms: 3_500,
                },
                20_010,
            )
            .expect("append stale quality signal");
        writer
            .append_quality_event(
                &QualitySignal::FeedRecovered {
                    source: FeedSource::BtcReference,
                },
                20_011,
            )
            .expect("append recovery quality signal");

        let normalized_path = PathBuf::from(&cfg.normalized_storage_path);
        let normalized_lines = read_jsonl(&normalized_path);
        assert_eq!(normalized_lines.len(), 1);
        assert_eq!(normalized_lines[0]["source"], "btc_reference");
        assert_eq!(normalized_lines[0]["kind"], "reference_price");
        assert_eq!(normalized_lines[0]["ingest_seq"], 7);

        let quality_path = PathBuf::from(&cfg.quality_storage_path);
        let quality_lines = read_jsonl(&quality_path);
        assert_eq!(quality_lines.len(), 2);
        assert_eq!(quality_lines[0]["signal_type"], "STALE_FEED");
        assert_eq!(quality_lines[1]["signal_type"], "FEED_RECOVERED");
        assert_eq!(quality_lines[1]["source"], "btc_reference");

        let _ = std::fs::remove_dir_all(&root);
    }

    fn poll_once<S: MarketEventStream>(stream: &mut S, now_ms: i64) -> Option<NormalizedEvent> {
        stream.poll_next(now_ms)
    }

    #[test]
    fn replay_reader_replays_normalized_events_in_append_order() {
        let root = temp_storage_root("replay-order");
        let cfg = storage_config(&root);
        let writer = StorageWriter::from_config(&cfg).expect("storage writer init");
        let first = NormalizedEvent {
            source: FeedSource::Polymarket,
            kind: MarketEventKind::Trade,
            market_id: Some("m-1".to_string()),
            symbol: None,
            event_ts_ms: 30_000,
            ingest_ts_ms: 30_001,
            ingest_seq: 1,
            payload_json: "{\"type\":\"trade\",\"price\":65000}".to_string(),
        };
        let second = NormalizedEvent {
            source: FeedSource::Replay,
            kind: MarketEventKind::QualitySignal,
            market_id: None,
            symbol: Some("BTCUSDT".to_string()),
            event_ts_ms: 30_010,
            ingest_ts_ms: 30_011,
            ingest_seq: 2,
            payload_json: "{\"signal\":\"FEED_RECOVERED\"}".to_string(),
        };
        writer
            .append_normalized_event(&first)
            .expect("append first normalized");
        writer
            .append_normalized_event(&second)
            .expect("append second normalized");

        let mut replay =
            ReplayReader::from_path(&cfg.normalized_storage_path).expect("replay init");
        assert_eq!(replay.remaining_events(), 2);

        let replay_first = poll_once(&mut replay, 100).expect("first replay event");
        let replay_second = poll_once(&mut replay, 101).expect("second replay event");
        let replay_third = poll_once(&mut replay, 102);

        assert_eq!(replay_first, first);
        assert_eq!(replay_second, second);
        assert!(replay_third.is_none());
        assert_eq!(replay.remaining_events(), 0);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn replay_reader_returns_parse_error_for_invalid_line() {
        let root = temp_storage_root("replay-parse-error");
        let replay_path = root.join("broken_replay.jsonl");
        std::fs::create_dir_all(&root).expect("create temp dir");
        std::fs::write(&replay_path, "{\"source\":\"polymarket\"}\nnot-json\n")
            .expect("write broken replay");

        let err = ReplayReader::from_path(&replay_path).expect_err("replay reader must fail");
        assert!(matches!(
            err,
            ReplayReaderError::ParseLine { line: 1 | 2, .. }
        ));

        let _ = std::fs::remove_dir_all(&root);
    }

    fn collect_stream_events<S: MarketEventStream>(stream: &mut S) -> Vec<NormalizedEvent> {
        let mut out = Vec::new();
        while let Some(event) = stream.poll_next(0) {
            out.push(event);
        }
        out
    }

    #[test]
    fn integration_live_storage_replay_roundtrip_preserves_normalized_order() {
        let root = temp_storage_root("live-storage-replay");
        let cfg = storage_config(&root);
        let writer = StorageWriter::from_config(&cfg).expect("storage writer init");

        let normalizer = EventNormalizer;
        let mut assigner = SequenceAssigner::default();
        let poly_raw = PolymarketRawEvent {
            market_id: "btc-5m-1".to_string(),
            event_ts_ms: 50_000,
            payload_json: "{\"type\":\"trade\",\"price\":65100}".to_string(),
        };
        let ref_raw = ReferencePriceEvent {
            symbol: "BTCUSDT".to_string(),
            event_ts_ms: 50_010,
            price_usd: 65_120.5,
        };

        writer
            .append_raw_event(
                FeedSource::Polymarket,
                50_100,
                "{\"type\":\"trade\",\"price\":65100}",
            )
            .expect("append polymarket raw");
        writer
            .append_raw_event(
                FeedSource::BtcReference,
                50_101,
                "{\"symbol\":\"BTCUSDT\",\"price\":65120.5}",
            )
            .expect("append reference raw");

        let poly_normalized = normalizer
            .normalize_polymarket_event(&poly_raw, 50_100, MarketEventKind::Trade, &mut assigner)
            .expect("normalize polymarket");
        let ref_normalized = normalizer
            .normalize_reference_event(&ref_raw, 50_101, &mut assigner)
            .expect("normalize reference");
        writer
            .append_normalized_event(&poly_normalized)
            .expect("append normalized polymarket");
        writer
            .append_normalized_event(&ref_normalized)
            .expect("append normalized reference");

        let mut replay_cfg = cfg.clone();
        replay_cfg.replay_mode = true;
        replay_cfg.replay_source_path = Some(cfg.normalized_storage_path.clone());
        let mut replay = ReplayReader::from_config(&replay_cfg).expect("replay reader init");
        let replayed = collect_stream_events(&mut replay);

        assert_eq!(replayed, vec![poly_normalized, ref_normalized]);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn integration_polymarket_reconnect_pipeline_preserves_stream_after_disconnect() {
        let root = temp_storage_root("reconnect-pipeline");
        let mut cfg = storage_config(&root);
        cfg.reconnect_initial_backoff_ms = 10;
        cfg.reconnect_max_backoff_ms = 20;

        let connector = MockConnector::with_outcomes(vec![
            Ok(MockConnection::with_events(vec![
                Ok(Some(PolymarketRawEvent {
                    market_id: "btc-5m-1".to_string(),
                    event_ts_ms: 60_000,
                    payload_json: "{\"type\":\"trade\",\"px\":65010}".to_string(),
                })),
                Err(PolymarketStreamError::Receive("socket dropped".to_string())),
            ])),
            Ok(MockConnection::with_events(vec![Ok(Some(
                PolymarketRawEvent {
                    market_id: "btc-5m-1".to_string(),
                    event_ts_ms: 60_100,
                    payload_json: "{\"type\":\"trade\",\"px\":65020}".to_string(),
                },
            ))])),
        ]);

        let mut client = stream_client(&cfg, connector);
        let writer = StorageWriter::from_config(&cfg).expect("storage writer init");
        let normalizer = EventNormalizer;
        let mut assigner = SequenceAssigner::default();
        let mut normalized_count = 0_usize;

        if let Some(PolymarketIngestionMessage::Data(event)) = client.poll_next(100) {
            let normalized = normalizer
                .normalize_polymarket_event(&event, 100, MarketEventKind::Trade, &mut assigner)
                .expect("normalize first event");
            writer
                .append_normalized_event(&normalized)
                .expect("append first normalized");
            normalized_count += 1;
        } else {
            panic!("expected first data event");
        }

        assert!(matches!(
            client.poll_next(100),
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::ConnectionLost { .. }
            ))
        ));

        assert!(client.poll_next(105).is_none());

        assert!(matches!(
            client.poll_next(110),
            Some(PolymarketIngestionMessage::Signal(
                PolymarketStreamSignal::Reconnected { .. }
            ))
        ));

        if let Some(PolymarketIngestionMessage::Data(event)) = client.poll_next(110) {
            let normalized = normalizer
                .normalize_polymarket_event(&event, 110, MarketEventKind::Trade, &mut assigner)
                .expect("normalize second event");
            writer
                .append_normalized_event(&normalized)
                .expect("append second normalized");
            normalized_count += 1;
        } else {
            panic!("expected second data event after reconnect");
        }

        assert_eq!(normalized_count, 2);

        let normalized_path = PathBuf::from(&cfg.normalized_storage_path);
        let lines = read_jsonl(&normalized_path);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["ingest_seq"], 1);
        assert_eq!(lines[1]["ingest_seq"], 2);
        assert_eq!(lines[0]["event_ts_ms"], 60_000);
        assert_eq!(lines[1]["event_ts_ms"], 60_100);

        let _ = std::fs::remove_dir_all(&root);
    }
}
