use crate::market_data::{MarketEventKind, NormalizedEvent};
use std::collections::VecDeque;

#[derive(Debug, Clone, PartialEq)]
pub struct SignalConfig {
    pub min_edge_bps: i64,
    pub cost_buffer_bps: i64,
    pub max_spread_bps: i64,
    pub min_liquidity_usd: f64,
    pub max_volatility_bps: i64,
    pub min_notional_usd: f64,
    pub max_notional_usd: f64,
    pub warmup_events: usize,
    pub stale_feed_threshold_ms: u64,
    pub kelly_fraction: f64,
    pub confidence_floor: f64,
}

impl Default for SignalConfig {
    fn default() -> Self {
        Self {
            min_edge_bps: 8,
            cost_buffer_bps: 6,
            max_spread_bps: 30,
            min_liquidity_usd: 1_500.0,
            max_volatility_bps: 180,
            min_notional_usd: 5.0,
            max_notional_usd: 50.0,
            warmup_events: 30,
            stale_feed_threshold_ms: 3_000,
            kelly_fraction: 0.15,
            confidence_floor: 0.55,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalConfigError {
    InvalidValue {
        field: &'static str,
        message: String,
    },
    ParseEnv {
        field: &'static str,
        value: String,
    },
}

impl core::fmt::Display for SignalConfigError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::ParseEnv { field, value } => {
                write!(f, "failed to parse env value for {field}: {value}")
            }
        }
    }
}

impl std::error::Error for SignalConfigError {}

#[derive(Debug, Clone, PartialEq)]
pub struct FeatureSnapshot {
    pub market_id: Option<String>,
    pub last_event_ts_ms: i64,
    pub events_seen: usize,
    pub warmup_ready: bool,
    pub market_prob_up_bps: Option<i64>,
    pub mid_price_bps: Option<i64>,
    pub spread_bps: Option<i64>,
    pub bid_liquidity_usd: Option<f64>,
    pub ask_liquidity_usd: Option<f64>,
    pub reference_price_usd: Option<f64>,
    pub momentum_bps_30s: Option<i64>,
    pub volatility_bps_30s: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeatureBuildError {
    InvalidEvent {
        field: &'static str,
        message: String,
    },
    ParsePayload {
        message: String,
    },
}

impl core::fmt::Display for FeatureBuildError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidEvent { field, message } => {
                write!(f, "invalid event field {field}: {message}")
            }
            Self::ParsePayload { message } => write!(f, "payload parse error: {message}"),
        }
    }
}

impl std::error::Error for FeatureBuildError {}

#[derive(Debug, Clone, PartialEq)]
pub struct FeatureBuilder {
    warmup_events: usize,
    events_seen: usize,
    market_id: Option<String>,
    last_event_ts_ms: Option<i64>,
    market_prob_up_bps: Option<i64>,
    mid_price_bps: Option<i64>,
    spread_bps: Option<i64>,
    bid_liquidity_usd: Option<f64>,
    ask_liquidity_usd: Option<f64>,
    reference_price_usd: Option<f64>,
    mid_history: VecDeque<(i64, i64)>,
    window_ms: i64,
}

impl FeatureBuilder {
    pub fn new(config: &SignalConfig) -> Result<Self, SignalConfigError> {
        config.validate()?;
        Ok(Self {
            warmup_events: config.warmup_events,
            events_seen: 0,
            market_id: None,
            last_event_ts_ms: None,
            market_prob_up_bps: None,
            mid_price_bps: None,
            spread_bps: None,
            bid_liquidity_usd: None,
            ask_liquidity_usd: None,
            reference_price_usd: None,
            mid_history: VecDeque::new(),
            window_ms: 30_000,
        })
    }

    pub fn on_event(
        &mut self,
        event: &NormalizedEvent,
    ) -> Result<FeatureSnapshot, FeatureBuildError> {
        if event.event_ts_ms <= 0 {
            return Err(FeatureBuildError::InvalidEvent {
                field: "event_ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if event.ingest_ts_ms <= 0 {
            return Err(FeatureBuildError::InvalidEvent {
                field: "ingest_ts_ms",
                message: "must be > 0".to_string(),
            });
        }

        self.events_seen = self.events_seen.saturating_add(1);
        self.last_event_ts_ms = Some(event.event_ts_ms);
        if let Some(market_id) = event.market_id.as_ref() {
            if !market_id.trim().is_empty() {
                self.market_id = Some(market_id.clone());
            }
        }

        if event.kind == MarketEventKind::ReferencePrice {
            let payload = parse_payload(&event.payload_json)?;
            if let Some(price) = payload.get("price_usd").and_then(serde_json::Value::as_f64) {
                if !price.is_finite() || price <= 0.0 {
                    return Err(FeatureBuildError::InvalidEvent {
                        field: "price_usd",
                        message: "must be finite and > 0".to_string(),
                    });
                }
                self.reference_price_usd = Some(price);
            }
        } else {
            let payload = parse_payload(&event.payload_json)?;
            if let Some(prob) = find_i64(&payload, &["market_prob_up_bps", "yes_price_bps"]) {
                self.market_prob_up_bps = Some(prob);
            }
            if let Some(mid) = find_i64(&payload, &["mid_price_bps"]) {
                self.mid_price_bps = Some(mid);
                self.push_mid_point(event.event_ts_ms, mid);
            }
            if let Some(spread) = find_i64(&payload, &["spread_bps"]) {
                self.spread_bps = Some(spread);
            }
            if let Some(bid_liquidity) = payload
                .get("bid_liquidity_usd")
                .and_then(serde_json::Value::as_f64)
            {
                self.bid_liquidity_usd = Some(bid_liquidity);
            }
            if let Some(ask_liquidity) = payload
                .get("ask_liquidity_usd")
                .and_then(serde_json::Value::as_f64)
            {
                self.ask_liquidity_usd = Some(ask_liquidity);
            }
        }

        Ok(self.snapshot())
    }

    fn push_mid_point(&mut self, event_ts_ms: i64, mid_bps: i64) {
        self.mid_history.push_back((event_ts_ms, mid_bps));
        let threshold_ts = event_ts_ms.saturating_sub(self.window_ms);
        while let Some((ts, _)) = self.mid_history.front() {
            if *ts < threshold_ts {
                self.mid_history.pop_front();
            } else {
                break;
            }
        }
    }

    fn snapshot(&self) -> FeatureSnapshot {
        let momentum_bps_30s = if let (Some((_, oldest)), Some((_, newest))) =
            (self.mid_history.front(), self.mid_history.back())
        {
            Some(newest.saturating_sub(*oldest))
        } else {
            None
        };
        let volatility_bps_30s = if self.mid_history.is_empty() {
            None
        } else {
            let mut min_val = i64::MAX;
            let mut max_val = i64::MIN;
            for (_, val) in &self.mid_history {
                min_val = min_val.min(*val);
                max_val = max_val.max(*val);
            }
            Some(max_val.saturating_sub(min_val))
        };

        FeatureSnapshot {
            market_id: self.market_id.clone(),
            last_event_ts_ms: self.last_event_ts_ms.unwrap_or(0),
            events_seen: self.events_seen,
            warmup_ready: self.events_seen >= self.warmup_events,
            market_prob_up_bps: self.market_prob_up_bps,
            mid_price_bps: self.mid_price_bps,
            spread_bps: self.spread_bps,
            bid_liquidity_usd: self.bid_liquidity_usd,
            ask_liquidity_usd: self.ask_liquidity_usd,
            reference_price_usd: self.reference_price_usd,
            momentum_bps_30s,
            volatility_bps_30s,
        }
    }
}

impl SignalConfig {
    pub fn from_env() -> Result<Self, SignalConfigError> {
        let mut cfg = Self::default();
        cfg.min_edge_bps = i64_env("SIG_MIN_EDGE_BPS", cfg.min_edge_bps)?;
        cfg.cost_buffer_bps = i64_env("SIG_COST_BUFFER_BPS", cfg.cost_buffer_bps)?;
        cfg.max_spread_bps = i64_env("SIG_MAX_SPREAD_BPS", cfg.max_spread_bps)?;
        cfg.min_liquidity_usd = f64_env("SIG_MIN_LIQUIDITY_USD", cfg.min_liquidity_usd)?;
        cfg.max_volatility_bps = i64_env("SIG_MAX_VOLATILITY_BPS", cfg.max_volatility_bps)?;
        cfg.min_notional_usd = f64_env("SIG_MIN_NOTIONAL_USD", cfg.min_notional_usd)?;
        cfg.max_notional_usd = f64_env("SIG_MAX_NOTIONAL_USD", cfg.max_notional_usd)?;
        cfg.warmup_events = usize_env("SIG_WARMUP_EVENTS", cfg.warmup_events)?;
        cfg.stale_feed_threshold_ms =
            u64_env("SIG_STALE_FEED_THRESHOLD_MS", cfg.stale_feed_threshold_ms)?;
        cfg.kelly_fraction = f64_env("SIG_KELLY_FRACTION", cfg.kelly_fraction)?;
        cfg.confidence_floor = f64_env("SIG_CONFIDENCE_FLOOR", cfg.confidence_floor)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), SignalConfigError> {
        if self.min_edge_bps <= 0 || self.min_edge_bps > 500 {
            return Err(SignalConfigError::InvalidValue {
                field: "min_edge_bps",
                message: "must be in [1, 500]".to_string(),
            });
        }
        if self.cost_buffer_bps < 0 || self.cost_buffer_bps > 500 {
            return Err(SignalConfigError::InvalidValue {
                field: "cost_buffer_bps",
                message: "must be in [0, 500]".to_string(),
            });
        }
        if self.max_spread_bps <= 0 || self.max_spread_bps > 1_000 {
            return Err(SignalConfigError::InvalidValue {
                field: "max_spread_bps",
                message: "must be in [1, 1_000]".to_string(),
            });
        }
        if !self.min_liquidity_usd.is_finite() || self.min_liquidity_usd < 0.0 {
            return Err(SignalConfigError::InvalidValue {
                field: "min_liquidity_usd",
                message: "must be finite and >= 0".to_string(),
            });
        }
        if self.max_volatility_bps <= 0 || self.max_volatility_bps > 5_000 {
            return Err(SignalConfigError::InvalidValue {
                field: "max_volatility_bps",
                message: "must be in [1, 5_000]".to_string(),
            });
        }
        if !self.min_notional_usd.is_finite() || self.min_notional_usd <= 0.0 {
            return Err(SignalConfigError::InvalidValue {
                field: "min_notional_usd",
                message: "must be finite and > 0".to_string(),
            });
        }
        if !self.max_notional_usd.is_finite()
            || self.max_notional_usd < self.min_notional_usd
            || self.max_notional_usd > 10_000.0
        {
            return Err(SignalConfigError::InvalidValue {
                field: "max_notional_usd",
                message: "must be finite, >= min_notional_usd and <= 10_000".to_string(),
            });
        }
        if !(1..=10_000).contains(&self.warmup_events) {
            return Err(SignalConfigError::InvalidValue {
                field: "warmup_events",
                message: "must be in [1, 10_000]".to_string(),
            });
        }
        if self.stale_feed_threshold_ms < 200 {
            return Err(SignalConfigError::InvalidValue {
                field: "stale_feed_threshold_ms",
                message: "must be >= 200ms".to_string(),
            });
        }
        if !(0.0 < self.kelly_fraction && self.kelly_fraction <= 0.25) {
            return Err(SignalConfigError::InvalidValue {
                field: "kelly_fraction",
                message: "must be in (0, 0.25]".to_string(),
            });
        }
        if !(0.0..=1.0).contains(&self.confidence_floor) {
            return Err(SignalConfigError::InvalidValue {
                field: "confidence_floor",
                message: "must be in [0, 1]".to_string(),
            });
        }
        Ok(())
    }
}

fn i64_env(name: &'static str, default: i64) -> Result<i64, SignalConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<i64>()
            .map_err(|_| SignalConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(SignalConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn u64_env(name: &'static str, default: u64) -> Result<u64, SignalConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<u64>()
            .map_err(|_| SignalConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(SignalConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn usize_env(name: &'static str, default: usize) -> Result<usize, SignalConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<usize>()
            .map_err(|_| SignalConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(SignalConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn f64_env(name: &'static str, default: f64) -> Result<f64, SignalConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<f64>()
            .map_err(|_| SignalConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(_) => Err(SignalConfigError::ParseEnv {
            field: name,
            value: "<non-utf8>".to_string(),
        }),
    }
}

fn parse_payload(payload_json: &str) -> Result<serde_json::Value, FeatureBuildError> {
    serde_json::from_str(payload_json).map_err(|err| FeatureBuildError::ParsePayload {
        message: err.to_string(),
    })
}

fn find_i64(payload: &serde_json::Value, keys: &[&str]) -> Option<i64> {
    for key in keys {
        if let Some(value) = payload.get(*key).and_then(serde_json::Value::as_i64) {
            return Some(value);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_data::FeedSource;

    #[test]
    fn default_signal_config_is_valid() {
        let cfg = SignalConfig::default();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rejects_non_positive_min_edge() {
        let mut cfg = SignalConfig::default();
        cfg.min_edge_bps = 0;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "min_edge_bps",
                ..
            })
        ));
    }

    #[test]
    fn rejects_invalid_notional_bounds() {
        let mut cfg = SignalConfig::default();
        cfg.min_notional_usd = 20.0;
        cfg.max_notional_usd = 10.0;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "max_notional_usd",
                ..
            })
        ));
    }

    #[test]
    fn rejects_invalid_kelly_fraction() {
        let mut cfg = SignalConfig::default();
        cfg.kelly_fraction = 0.5;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "kelly_fraction",
                ..
            })
        ));
    }

    #[test]
    fn rejects_invalid_confidence_floor() {
        let mut cfg = SignalConfig::default();
        cfg.confidence_floor = 1.2;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "confidence_floor",
                ..
            })
        ));
    }

    #[test]
    fn rejects_warmup_events_out_of_bounds() {
        let mut cfg = SignalConfig::default();
        cfg.warmup_events = 0;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "warmup_events",
                ..
            })
        ));
    }

    #[test]
    fn rejects_non_finite_liquidity_threshold() {
        let mut cfg = SignalConfig::default();
        cfg.min_liquidity_usd = f64::NAN;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "min_liquidity_usd",
                ..
            })
        ));
    }

    fn event(
        kind: MarketEventKind,
        event_ts_ms: i64,
        ingest_seq: u64,
        payload_json: &str,
    ) -> NormalizedEvent {
        NormalizedEvent {
            source: if kind == MarketEventKind::ReferencePrice {
                FeedSource::BtcReference
            } else {
                FeedSource::Polymarket
            },
            kind,
            market_id: Some("btc-5m-1".to_string()),
            symbol: Some("BTCUSDT".to_string()),
            event_ts_ms,
            ingest_ts_ms: event_ts_ms.saturating_add(1),
            ingest_seq,
            payload_json: payload_json.to_string(),
        }
    }

    #[test]
    fn feature_builder_warmup_state_switches_after_threshold() {
        let mut cfg = SignalConfig::default();
        cfg.warmup_events = 2;
        let mut builder = FeatureBuilder::new(&cfg).expect("feature builder init");

        let first = builder
            .on_event(&event(
                MarketEventKind::Trade,
                10_000,
                1,
                "{\"market_prob_up_bps\":5100,\"mid_price_bps\":5090}",
            ))
            .expect("first event");
        assert!(!first.warmup_ready);

        let second = builder
            .on_event(&event(
                MarketEventKind::Trade,
                10_010,
                2,
                "{\"market_prob_up_bps\":5120,\"mid_price_bps\":5110}",
            ))
            .expect("second event");
        assert!(second.warmup_ready);
        assert_eq!(second.events_seen, 2);
    }

    #[test]
    fn feature_builder_updates_market_fields_from_payload() {
        let cfg = SignalConfig::default();
        let mut builder = FeatureBuilder::new(&cfg).expect("feature builder init");

        let snapshot = builder
            .on_event(&event(
                MarketEventKind::OrderBook,
                20_000,
                1,
                "{\"yes_price_bps\":5080,\"mid_price_bps\":5075,\"spread_bps\":12,\"bid_liquidity_usd\":2100.5,\"ask_liquidity_usd\":1900.0}",
            ))
            .expect("market event");

        assert_eq!(snapshot.market_prob_up_bps, Some(5080));
        assert_eq!(snapshot.mid_price_bps, Some(5075));
        assert_eq!(snapshot.spread_bps, Some(12));
        assert_eq!(snapshot.bid_liquidity_usd, Some(2100.5));
        assert_eq!(snapshot.ask_liquidity_usd, Some(1900.0));
    }

    #[test]
    fn feature_builder_tracks_reference_price_and_mid_derived_metrics() {
        let cfg = SignalConfig::default();
        let mut builder = FeatureBuilder::new(&cfg).expect("feature builder init");
        let _ = builder.on_event(&event(
            MarketEventKind::Trade,
            30_000,
            1,
            "{\"mid_price_bps\":5000}",
        ));
        let _ = builder.on_event(&event(
            MarketEventKind::Trade,
            30_010,
            2,
            "{\"mid_price_bps\":5020}",
        ));
        let snapshot = builder
            .on_event(&event(
                MarketEventKind::ReferencePrice,
                30_015,
                3,
                "{\"symbol\":\"BTCUSDT\",\"price_usd\":65123.5}",
            ))
            .expect("reference event");

        assert_eq!(snapshot.reference_price_usd, Some(65123.5));
        assert_eq!(snapshot.momentum_bps_30s, Some(20));
        assert_eq!(snapshot.volatility_bps_30s, Some(20));
    }

    #[test]
    fn feature_builder_rejects_invalid_json_payload() {
        let cfg = SignalConfig::default();
        let mut builder = FeatureBuilder::new(&cfg).expect("feature builder init");

        let err = builder.on_event(&event(MarketEventKind::Trade, 40_000, 1, "{broken-json}"));
        assert!(matches!(err, Err(FeatureBuildError::ParsePayload { .. })));
    }

    #[test]
    fn feature_builder_rejects_non_positive_reference_price() {
        let cfg = SignalConfig::default();
        let mut builder = FeatureBuilder::new(&cfg).expect("feature builder init");

        let err = builder.on_event(&event(
            MarketEventKind::ReferencePrice,
            50_000,
            1,
            "{\"price_usd\":0}",
        ));
        assert!(matches!(
            err,
            Err(FeatureBuildError::InvalidEvent {
                field: "price_usd",
                ..
            })
        ));
    }
}
