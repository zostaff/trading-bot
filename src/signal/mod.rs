use crate::market_data::{MarketEventKind, NormalizedEvent, QualitySignal};
use crate::risk::OrderIntent;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};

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
    pub fair_value_bias: f64,
    pub fair_value_momentum_weight: f64,
    pub fair_value_imbalance_weight: f64,
    pub fair_value_volatility_weight: f64,
    pub fair_value_spread_weight: f64,
    pub take_profit_bps: i64,
    pub stop_loss_bps: i64,
    pub max_hold_secs_hint: u64,
    pub signal_flip_enabled: bool,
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
            fair_value_bias: 0.0,
            fair_value_momentum_weight: 0.6,
            fair_value_imbalance_weight: 0.35,
            fair_value_volatility_weight: 0.5,
            fair_value_spread_weight: 0.3,
            take_profit_bps: 20,
            stop_loss_bps: 12,
            max_hold_secs_hint: 30,
            signal_flip_enabled: true,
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
pub struct FairValueEstimate {
    pub p_up_fair: f64,
    pub fair_price_bps: i64,
    pub confidence: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FairValueError {
    Warmup {
        events_seen: usize,
        required_events: usize,
    },
    MissingFeature {
        field: &'static str,
    },
    InvalidFeature {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for FairValueError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Warmup {
                events_seen,
                required_events,
            } => write!(
                f,
                "warmup not completed: events_seen={events_seen}, required={required_events}"
            ),
            Self::MissingFeature { field } => write!(f, "missing feature: {field}"),
            Self::InvalidFeature { field, message } => {
                write!(f, "invalid feature {field}: {message}")
            }
        }
    }
}

impl std::error::Error for FairValueError {}

#[derive(Debug, Clone, PartialEq)]
pub struct FairValueEstimator {
    config: SignalConfig,
}

impl FairValueEstimator {
    pub fn new(config: &SignalConfig) -> Result<Self, SignalConfigError> {
        config.validate()?;
        Ok(Self {
            config: config.clone(),
        })
    }

    pub fn estimate_probability(
        &self,
        snapshot: &FeatureSnapshot,
    ) -> Result<FairValueEstimate, FairValueError> {
        if !snapshot.warmup_ready {
            return Err(FairValueError::Warmup {
                events_seen: snapshot.events_seen,
                required_events: self.config.warmup_events,
            });
        }

        let market_prob_up_bps =
            snapshot
                .market_prob_up_bps
                .ok_or(FairValueError::MissingFeature {
                    field: "market_prob_up_bps",
                })?;
        if !(0..=10_000).contains(&market_prob_up_bps) {
            return Err(FairValueError::InvalidFeature {
                field: "market_prob_up_bps",
                message: "must be in [0, 10_000]".to_string(),
            });
        }

        let spread_bps = snapshot.spread_bps.unwrap_or(0);
        if spread_bps < 0 {
            return Err(FairValueError::InvalidFeature {
                field: "spread_bps",
                message: "must be >= 0".to_string(),
            });
        }

        let volatility_bps_30s = snapshot.volatility_bps_30s.unwrap_or(0);
        if volatility_bps_30s < 0 {
            return Err(FairValueError::InvalidFeature {
                field: "volatility_bps_30s",
                message: "must be >= 0".to_string(),
            });
        }

        let imbalance =
            liquidity_imbalance(snapshot.bid_liquidity_usd, snapshot.ask_liquidity_usd)?;
        let momentum_signal = normalize_momentum(snapshot.momentum_bps_30s.unwrap_or(0));
        let volatility_signal =
            bounded_ratio(volatility_bps_30s, self.config.max_volatility_bps, 3.0);
        let spread_signal = bounded_ratio(spread_bps, self.config.max_spread_bps, 3.0);

        let adjustment = self.config.fair_value_bias
            + (self.config.fair_value_momentum_weight * momentum_signal)
            + (self.config.fair_value_imbalance_weight * imbalance)
            - (self.config.fair_value_volatility_weight * volatility_signal)
            - (self.config.fair_value_spread_weight * spread_signal);

        let p_up_fair = sigmoid(logit_from_bps(market_prob_up_bps) + adjustment).clamp(0.0, 1.0);
        let fair_price_bps = (p_up_fair * 10_000.0).round() as i64;

        let total_liquidity = snapshot.bid_liquidity_usd.unwrap_or(0.0).max(0.0)
            + snapshot.ask_liquidity_usd.unwrap_or(0.0).max(0.0);
        let liquidity_score = if self.config.min_liquidity_usd <= 0.0 {
            1.0
        } else {
            (total_liquidity / (2.0 * self.config.min_liquidity_usd)).clamp(0.0, 1.0)
        };
        let market_prob = market_prob_up_bps as f64 / 10_000.0;
        let confidence =
            (0.35 + (p_up_fair - market_prob).abs().min(0.30) * 1.8 + liquidity_score * 0.25
                - volatility_signal.min(2.0) * 0.15
                - spread_signal.min(2.0) * 0.10)
                .clamp(0.0, 1.0);

        Ok(FairValueEstimate {
            p_up_fair,
            fair_price_bps,
            confidence,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeSignal {
    LongYes,
    LongNo,
    Skip,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeEvaluation {
    pub edge_bps: i64,
    pub signal: EdgeSignal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeEvaluatorError {
    MissingFeature {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for EdgeEvaluatorError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingFeature { field } => write!(f, "missing feature: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
        }
    }
}

impl std::error::Error for EdgeEvaluatorError {}

#[derive(Debug, Clone, PartialEq)]
pub struct EdgeEvaluator {
    min_edge_bps: i64,
    cost_buffer_bps: i64,
}

impl EdgeEvaluator {
    pub fn new(config: &SignalConfig) -> Result<Self, SignalConfigError> {
        config.validate()?;
        Ok(Self {
            min_edge_bps: config.min_edge_bps,
            cost_buffer_bps: config.cost_buffer_bps,
        })
    }

    pub fn evaluate(
        &self,
        fair_value: &FairValueEstimate,
        snapshot: &FeatureSnapshot,
    ) -> Result<EdgeEvaluation, EdgeEvaluatorError> {
        let market_price_bps =
            snapshot
                .market_prob_up_bps
                .ok_or(EdgeEvaluatorError::MissingFeature {
                    field: "market_prob_up_bps",
                })?;
        self.evaluate_prices(fair_value.fair_price_bps, market_price_bps)
    }

    pub fn evaluate_prices(
        &self,
        fair_price_bps: i64,
        market_price_bps: i64,
    ) -> Result<EdgeEvaluation, EdgeEvaluatorError> {
        validate_prob_bps("fair_price_bps", fair_price_bps)?;
        validate_prob_bps("market_price_bps", market_price_bps)?;

        let edge_bps = fair_price_bps - market_price_bps - self.cost_buffer_bps;
        let signal = if edge_bps.abs() < self.min_edge_bps {
            EdgeSignal::Skip
        } else if edge_bps > 0 {
            EdgeSignal::LongYes
        } else if edge_bps < 0 {
            EdgeSignal::LongNo
        } else {
            EdgeSignal::Skip
        };

        Ok(EdgeEvaluation { edge_bps, signal })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionAction {
    LongYes,
    LongNo,
    Skip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SkipReason {
    Warmup,
    EdgeTooSmall,
    WideSpread,
    LowLiquidity,
    HighVolatility,
    StaleFeed,
    InvalidFeatures,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalState {
    Warmup,
    Active,
    Degraded,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MarketQualityFilters {
    max_spread_bps: i64,
    min_liquidity_usd: f64,
    max_volatility_bps: i64,
    stale_feed_threshold_ms: u64,
}

impl MarketQualityFilters {
    pub fn new(config: &SignalConfig) -> Result<Self, SignalConfigError> {
        config.validate()?;
        Ok(Self {
            max_spread_bps: config.max_spread_bps,
            min_liquidity_usd: config.min_liquidity_usd,
            max_volatility_bps: config.max_volatility_bps,
            stale_feed_threshold_ms: config.stale_feed_threshold_ms,
        })
    }

    pub fn first_violation(
        &self,
        snapshot: &FeatureSnapshot,
        now_ts_ms: i64,
    ) -> Option<SkipReason> {
        if now_ts_ms <= 0 || snapshot.last_event_ts_ms <= 0 {
            return Some(SkipReason::InvalidFeatures);
        }

        let stale_for_ms = now_ts_ms.saturating_sub(snapshot.last_event_ts_ms) as u64;
        if stale_for_ms > self.stale_feed_threshold_ms {
            return Some(SkipReason::StaleFeed);
        }

        let spread_bps = match snapshot.spread_bps {
            Some(value) => value,
            None => return Some(SkipReason::InvalidFeatures),
        };
        if spread_bps < 0 {
            return Some(SkipReason::InvalidFeatures);
        }
        if spread_bps > self.max_spread_bps {
            return Some(SkipReason::WideSpread);
        }

        let bid_liquidity_usd = match snapshot.bid_liquidity_usd {
            Some(value) => value,
            None => return Some(SkipReason::InvalidFeatures),
        };
        let ask_liquidity_usd = match snapshot.ask_liquidity_usd {
            Some(value) => value,
            None => return Some(SkipReason::InvalidFeatures),
        };
        if !bid_liquidity_usd.is_finite()
            || !ask_liquidity_usd.is_finite()
            || bid_liquidity_usd < 0.0
            || ask_liquidity_usd < 0.0
        {
            return Some(SkipReason::InvalidFeatures);
        }
        if bid_liquidity_usd < self.min_liquidity_usd || ask_liquidity_usd < self.min_liquidity_usd
        {
            return Some(SkipReason::LowLiquidity);
        }

        let volatility_bps_30s = match snapshot.volatility_bps_30s {
            Some(value) => value,
            None => return Some(SkipReason::InvalidFeatures),
        };
        if volatility_bps_30s < 0 {
            return Some(SkipReason::InvalidFeatures);
        }
        if volatility_bps_30s > self.max_volatility_bps {
            return Some(SkipReason::HighVolatility);
        }

        None
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SizingPolicy {
    min_notional_usd: f64,
    max_notional_usd: f64,
    min_edge_bps: i64,
    kelly_fraction: f64,
    confidence_floor: f64,
}

impl SizingPolicy {
    pub fn new(config: &SignalConfig) -> Result<Self, SignalConfigError> {
        config.validate()?;
        Ok(Self {
            min_notional_usd: config.min_notional_usd,
            max_notional_usd: config.max_notional_usd,
            min_edge_bps: config.min_edge_bps,
            kelly_fraction: config.kelly_fraction,
            confidence_floor: config.confidence_floor,
        })
    }

    pub fn suggest_notional_usd(
        &self,
        action: DecisionAction,
        confidence: f64,
        edge_bps: i64,
    ) -> f64 {
        if action == DecisionAction::Skip {
            return 0.0;
        }

        let confidence = if confidence.is_finite() {
            confidence.clamp(self.confidence_floor, 1.0)
        } else {
            self.confidence_floor
        };
        let edge_score = (edge_bps.abs() as f64 / (self.min_edge_bps as f64 * 4.0)).clamp(0.0, 1.0);
        let kelly_score =
            (((confidence - 0.5) * 2.0).max(0.0) * self.kelly_fraction).clamp(0.0, 1.0);
        let blend = (0.7 * edge_score + 0.3 * kelly_score).clamp(0.0, 1.0);
        let notional =
            self.min_notional_usd + (self.max_notional_usd - self.min_notional_usd) * blend;
        if notional.is_finite() {
            notional.clamp(self.min_notional_usd, self.max_notional_usd)
        } else {
            self.min_notional_usd
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitProfile {
    pub take_profit_bps: i64,
    pub stop_loss_bps: i64,
    pub signal_flip_exit: bool,
    pub max_hold_secs_hint: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExitProfileBuilder {
    take_profit_bps: i64,
    stop_loss_bps: i64,
    max_hold_secs_hint: u64,
    signal_flip_enabled: bool,
}

impl ExitProfileBuilder {
    pub fn new(config: &SignalConfig) -> Result<Self, SignalConfigError> {
        config.validate()?;
        Ok(Self {
            take_profit_bps: config.take_profit_bps,
            stop_loss_bps: config.stop_loss_bps,
            max_hold_secs_hint: config.max_hold_secs_hint,
            signal_flip_enabled: config.signal_flip_enabled,
        })
    }

    pub fn build_for_entry(
        &self,
        action: DecisionAction,
        current_edge_bps: i64,
        previous_edge_bps: Option<i64>,
    ) -> Option<ExitProfile> {
        if !matches!(action, DecisionAction::LongYes | DecisionAction::LongNo) {
            return None;
        }

        let signal_flip_exit = if self.signal_flip_enabled {
            if let Some(previous_edge_bps) = previous_edge_bps {
                previous_edge_bps.signum() != 0
                    && current_edge_bps.signum() != 0
                    && previous_edge_bps.signum() != current_edge_bps.signum()
            } else {
                false
            }
        } else {
            false
        };

        Some(ExitProfile {
            take_profit_bps: self.take_profit_bps,
            stop_loss_bps: self.stop_loss_bps,
            signal_flip_exit,
            max_hold_secs_hint: self.max_hold_secs_hint,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SignalDecision {
    pub decision_id: String,
    pub signal_ts_ms: i64,
    pub market_id: String,
    pub action: DecisionAction,
    pub reason: Option<SkipReason>,
    pub fair_prob_up: f64,
    pub market_prob_up: f64,
    pub edge_bps: i64,
    pub suggested_notional_usd: f64,
    pub confidence: f64,
    pub exit_profile: Option<ExitProfile>,
    pub features_json: String,
}

const SIGNAL_AUDIT_LOG_LIMIT: usize = 10_000;
const SIGNAL_AUDIT_FAILURE_LOG_LIMIT: usize = 500;

#[derive(Debug, Clone, PartialEq)]
pub struct SignalAuditRecord {
    pub ts: i64,
    pub decision_id: String,
    pub market_id: String,
    pub action: DecisionAction,
    pub reason: Option<SkipReason>,
    pub edge_bps: i64,
    pub fair_prob_up: f64,
    pub market_prob_up: f64,
    pub confidence: f64,
    pub suggested_notional_usd: f64,
    pub features_snapshot: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalAuditError {
    InvalidDecision {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for SignalAuditError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidDecision { field, message } => {
                write!(f, "invalid signal audit field {field}: {message}")
            }
        }
    }
}

impl std::error::Error for SignalAuditError {}

#[derive(Debug, Clone, PartialEq)]
pub struct SignalAuditWriter {
    decision_audit: Vec<SignalAuditRecord>,
    skips_by_reason: BTreeMap<SkipReason, usize>,
    decision_log_limit: usize,
}

impl Default for SignalAuditWriter {
    fn default() -> Self {
        Self {
            decision_audit: Vec::new(),
            skips_by_reason: BTreeMap::new(),
            decision_log_limit: SIGNAL_AUDIT_LOG_LIMIT,
        }
    }
}

impl SignalAuditWriter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn write_decision(&mut self, decision: &SignalDecision) -> Result<(), SignalAuditError> {
        if decision.signal_ts_ms <= 0 {
            return Err(SignalAuditError::InvalidDecision {
                field: "signal_ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if decision.decision_id.trim().is_empty() {
            return Err(SignalAuditError::InvalidDecision {
                field: "decision_id",
                message: "must be non-empty".to_string(),
            });
        }
        if decision.market_id.trim().is_empty() {
            return Err(SignalAuditError::InvalidDecision {
                field: "market_id",
                message: "must be non-empty".to_string(),
            });
        }
        if decision.action == DecisionAction::Skip && decision.reason.is_none() {
            return Err(SignalAuditError::InvalidDecision {
                field: "reason",
                message: "must be set for skip action".to_string(),
            });
        }
        if !decision.fair_prob_up.is_finite() {
            return Err(SignalAuditError::InvalidDecision {
                field: "fair_prob_up",
                message: "must be finite".to_string(),
            });
        }
        if !decision.market_prob_up.is_finite() {
            return Err(SignalAuditError::InvalidDecision {
                field: "market_prob_up",
                message: "must be finite".to_string(),
            });
        }
        if !decision.suggested_notional_usd.is_finite() {
            return Err(SignalAuditError::InvalidDecision {
                field: "suggested_notional_usd",
                message: "must be finite".to_string(),
            });
        }
        if !decision.confidence.is_finite() {
            return Err(SignalAuditError::InvalidDecision {
                field: "confidence",
                message: "must be finite".to_string(),
            });
        }

        let features_snapshot: serde_json::Value = serde_json::from_str(&decision.features_json)
            .map_err(|err| SignalAuditError::InvalidDecision {
                field: "features_json",
                message: format!("must contain valid json: {err}"),
            })?;
        if !features_snapshot.is_object() {
            return Err(SignalAuditError::InvalidDecision {
                field: "features_json",
                message: "must decode into json object".to_string(),
            });
        }

        if self.decision_audit.len() >= self.decision_log_limit {
            self.decision_audit.remove(0);
        }
        self.decision_audit.push(SignalAuditRecord {
            ts: decision.signal_ts_ms,
            decision_id: decision.decision_id.clone(),
            market_id: decision.market_id.clone(),
            action: decision.action,
            reason: decision.reason,
            edge_bps: decision.edge_bps,
            fair_prob_up: decision.fair_prob_up,
            market_prob_up: decision.market_prob_up,
            confidence: decision.confidence,
            suggested_notional_usd: decision.suggested_notional_usd,
            features_snapshot,
        });

        if decision.action == DecisionAction::Skip {
            if let Some(reason) = decision.reason {
                *self.skips_by_reason.entry(reason).or_insert(0) += 1;
            }
        }

        Ok(())
    }

    pub fn decision_audit(&self) -> &[SignalAuditRecord] {
        &self.decision_audit
    }

    pub fn skips_by_reason(&self) -> &BTreeMap<SkipReason, usize> {
        &self.skips_by_reason
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderIntentMapError {
    InvalidDecision {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for OrderIntentMapError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidDecision { field, message } => {
                write!(f, "invalid signal decision field {field}: {message}")
            }
        }
    }
}

impl std::error::Error for OrderIntentMapError {}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrderIntentMapper;

impl OrderIntentMapper {
    pub fn map(
        &self,
        decision: &SignalDecision,
    ) -> Result<Option<OrderIntent>, OrderIntentMapError> {
        match decision.action {
            DecisionAction::Skip => Ok(None),
            DecisionAction::LongYes | DecisionAction::LongNo => {
                if decision.market_id.trim().is_empty() {
                    return Err(OrderIntentMapError::InvalidDecision {
                        field: "market_id",
                        message: "must be non-empty".to_string(),
                    });
                }
                if decision.decision_id.trim().is_empty() {
                    return Err(OrderIntentMapError::InvalidDecision {
                        field: "decision_id",
                        message: "must be non-empty".to_string(),
                    });
                }
                if !decision.suggested_notional_usd.is_finite()
                    || decision.suggested_notional_usd <= 0.0
                {
                    return Err(OrderIntentMapError::InvalidDecision {
                        field: "suggested_notional_usd",
                        message: "must be finite and > 0".to_string(),
                    });
                }
                let stop_loss_bps = decision
                    .exit_profile
                    .as_ref()
                    .map(|profile| profile.stop_loss_bps)
                    .unwrap_or(100);
                if stop_loss_bps <= 0 {
                    return Err(OrderIntentMapError::InvalidDecision {
                        field: "exit_profile.stop_loss_bps",
                        message: "must be > 0".to_string(),
                    });
                }

                let estimated_loss_usd =
                    (decision.suggested_notional_usd * stop_loss_bps as f64 / 10_000.0).max(0.01);
                let action_suffix = if decision.action == DecisionAction::LongYes {
                    "yes"
                } else {
                    "no"
                };
                Ok(Some(OrderIntent {
                    intent_id: format!("intent-{}-{action_suffix}", decision.decision_id),
                    market_id: decision.market_id.clone(),
                    signal_id: decision.decision_id.clone(),
                    estimated_loss_usd,
                    notional_usd: decision.suggested_notional_usd,
                }))
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct SignalDecisionEngine {
    fair_value_estimator: FairValueEstimator,
    edge_evaluator: EdgeEvaluator,
    quality_filters: MarketQualityFilters,
    sizing_policy: SizingPolicy,
    exit_profile_builder: ExitProfileBuilder,
    last_edge_bps: Cell<Option<i64>>,
    external_degraded: Cell<bool>,
    audit_writer: RefCell<SignalAuditWriter>,
    audit_failures: RefCell<Vec<String>>,
}

impl SignalDecisionEngine {
    pub fn new(config: &SignalConfig) -> Result<Self, SignalConfigError> {
        Ok(Self {
            fair_value_estimator: FairValueEstimator::new(config)?,
            edge_evaluator: EdgeEvaluator::new(config)?,
            quality_filters: MarketQualityFilters::new(config)?,
            sizing_policy: SizingPolicy::new(config)?,
            exit_profile_builder: ExitProfileBuilder::new(config)?,
            last_edge_bps: Cell::new(None),
            external_degraded: Cell::new(false),
            audit_writer: RefCell::new(SignalAuditWriter::new()),
            audit_failures: RefCell::new(Vec::new()),
        })
    }

    pub fn on_quality_signal(&self, signal: &QualitySignal) {
        match signal {
            QualitySignal::StaleFeed { .. } => self.external_degraded.set(true),
            QualitySignal::FeedRecovered { .. } => self.external_degraded.set(false),
        }
    }

    pub fn signal_state(&self, snapshot: &FeatureSnapshot) -> SignalState {
        if !snapshot.warmup_ready {
            SignalState::Warmup
        } else if self.external_degraded.get() {
            SignalState::Degraded
        } else {
            SignalState::Active
        }
    }

    pub fn decision_audit(&self) -> Vec<SignalAuditRecord> {
        self.audit_writer.borrow().decision_audit().to_vec()
    }

    pub fn skips_by_reason(&self) -> BTreeMap<SkipReason, usize> {
        self.audit_writer.borrow().skips_by_reason().clone()
    }

    pub fn audit_failures(&self) -> Vec<String> {
        self.audit_failures.borrow().clone()
    }

    pub fn evaluate(&self, snapshot: &FeatureSnapshot) -> SignalDecision {
        self.evaluate_at(snapshot, snapshot.last_event_ts_ms.max(1))
    }

    pub fn evaluate_at(&self, snapshot: &FeatureSnapshot, now_ts_ms: i64) -> SignalDecision {
        let market_id = sanitize_market_id(snapshot.market_id.as_deref());
        let signal_ts_ms = snapshot.last_event_ts_ms.max(1);
        let market_prob_up = snapshot
            .market_prob_up_bps
            .map(prob_bps_to_probability)
            .unwrap_or(0.0);

        match self.signal_state(snapshot) {
            SignalState::Warmup => {
                return self.build_decision(
                    snapshot,
                    market_id,
                    signal_ts_ms,
                    DecisionAction::Skip,
                    Some(SkipReason::Warmup),
                    market_prob_up,
                    market_prob_up,
                    0,
                    0.0,
                    0.0,
                    None,
                );
            }
            SignalState::Degraded => {
                return self.build_decision(
                    snapshot,
                    market_id,
                    signal_ts_ms,
                    DecisionAction::Skip,
                    Some(SkipReason::StaleFeed),
                    market_prob_up,
                    market_prob_up,
                    0,
                    0.0,
                    0.0,
                    None,
                );
            }
            SignalState::Active => {}
        }

        if let Some(reason) = self.quality_filters.first_violation(snapshot, now_ts_ms) {
            return self.build_decision(
                snapshot,
                market_id,
                signal_ts_ms,
                DecisionAction::Skip,
                Some(reason),
                market_prob_up,
                market_prob_up,
                0,
                0.0,
                0.0,
                None,
            );
        }

        match self.fair_value_estimator.estimate_probability(snapshot) {
            Ok(fair_value) => match self.edge_evaluator.evaluate(&fair_value, snapshot) {
                Ok(edge) => match edge.signal {
                    EdgeSignal::LongYes => {
                        let action = DecisionAction::LongYes;
                        let suggested_notional_usd = self.sizing_policy.suggest_notional_usd(
                            action,
                            fair_value.confidence,
                            edge.edge_bps,
                        );
                        let exit_profile = self.exit_profile_builder.build_for_entry(
                            action,
                            edge.edge_bps,
                            self.last_edge_bps.get(),
                        );
                        self.last_edge_bps.set(Some(edge.edge_bps));
                        self.build_decision(
                            snapshot,
                            market_id,
                            signal_ts_ms,
                            action,
                            None,
                            fair_value.p_up_fair,
                            market_prob_up,
                            edge.edge_bps,
                            fair_value.confidence,
                            suggested_notional_usd,
                            exit_profile,
                        )
                    }
                    EdgeSignal::LongNo => {
                        let action = DecisionAction::LongNo;
                        let suggested_notional_usd = self.sizing_policy.suggest_notional_usd(
                            action,
                            fair_value.confidence,
                            edge.edge_bps,
                        );
                        let exit_profile = self.exit_profile_builder.build_for_entry(
                            action,
                            edge.edge_bps,
                            self.last_edge_bps.get(),
                        );
                        self.last_edge_bps.set(Some(edge.edge_bps));
                        self.build_decision(
                            snapshot,
                            market_id,
                            signal_ts_ms,
                            action,
                            None,
                            fair_value.p_up_fair,
                            market_prob_up,
                            edge.edge_bps,
                            fair_value.confidence,
                            suggested_notional_usd,
                            exit_profile,
                        )
                    }
                    EdgeSignal::Skip => self.build_decision(
                        snapshot,
                        market_id,
                        signal_ts_ms,
                        DecisionAction::Skip,
                        Some(SkipReason::EdgeTooSmall),
                        fair_value.p_up_fair,
                        market_prob_up,
                        edge.edge_bps,
                        fair_value.confidence,
                        0.0,
                        None,
                    ),
                },
                Err(_) => self.build_decision(
                    snapshot,
                    market_id,
                    signal_ts_ms,
                    DecisionAction::Skip,
                    Some(SkipReason::InvalidFeatures),
                    market_prob_up,
                    market_prob_up,
                    0,
                    0.0,
                    0.0,
                    None,
                ),
            },
            Err(err) => {
                let reason = match err {
                    FairValueError::Warmup { .. } => SkipReason::Warmup,
                    FairValueError::MissingFeature { .. }
                    | FairValueError::InvalidFeature { .. } => SkipReason::InvalidFeatures,
                };
                self.build_decision(
                    snapshot,
                    market_id,
                    signal_ts_ms,
                    DecisionAction::Skip,
                    Some(reason),
                    market_prob_up,
                    market_prob_up,
                    0,
                    0.0,
                    0.0,
                    None,
                )
            }
        }
    }

    fn build_decision(
        &self,
        snapshot: &FeatureSnapshot,
        market_id: String,
        signal_ts_ms: i64,
        action: DecisionAction,
        reason: Option<SkipReason>,
        fair_prob_up: f64,
        market_prob_up: f64,
        edge_bps: i64,
        confidence: f64,
        suggested_notional_usd: f64,
        exit_profile: Option<ExitProfile>,
    ) -> SignalDecision {
        let suggested_notional_usd = if action == DecisionAction::Skip {
            0.0
        } else {
            suggested_notional_usd.max(0.0)
        };

        let decision = SignalDecision {
            decision_id: format!("sig-{market_id}-{signal_ts_ms}-{}", snapshot.events_seen),
            signal_ts_ms,
            market_id,
            action,
            reason,
            fair_prob_up: fair_prob_up.clamp(0.0, 1.0),
            market_prob_up: market_prob_up.clamp(0.0, 1.0),
            edge_bps,
            suggested_notional_usd,
            confidence: confidence.clamp(0.0, 1.0),
            exit_profile: if action == DecisionAction::Skip {
                None
            } else {
                exit_profile
            },
            features_json: snapshot_to_json(snapshot),
        };
        self.record_decision_audit(&decision);
        decision
    }

    fn record_decision_audit(&self, decision: &SignalDecision) {
        if let Err(err) = self.audit_writer.borrow_mut().write_decision(decision) {
            self.push_audit_failure(format!(
                "decision_id={} ts={} market_id={} err={err}",
                decision.decision_id, decision.signal_ts_ms, decision.market_id
            ));
        }
    }

    fn push_audit_failure(&self, entry: String) {
        let mut failures = self.audit_failures.borrow_mut();
        if failures.len() >= SIGNAL_AUDIT_FAILURE_LOG_LIMIT {
            failures.remove(0);
        }
        failures.push(entry);
    }
}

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
        cfg.fair_value_bias = f64_env("SIG_FAIR_VALUE_BIAS", cfg.fair_value_bias)?;
        cfg.fair_value_momentum_weight = f64_env(
            "SIG_FAIR_VALUE_MOMENTUM_WEIGHT",
            cfg.fair_value_momentum_weight,
        )?;
        cfg.fair_value_imbalance_weight = f64_env(
            "SIG_FAIR_VALUE_IMBALANCE_WEIGHT",
            cfg.fair_value_imbalance_weight,
        )?;
        cfg.fair_value_volatility_weight = f64_env(
            "SIG_FAIR_VALUE_VOLATILITY_WEIGHT",
            cfg.fair_value_volatility_weight,
        )?;
        cfg.fair_value_spread_weight =
            f64_env("SIG_FAIR_VALUE_SPREAD_WEIGHT", cfg.fair_value_spread_weight)?;
        cfg.take_profit_bps = i64_env("SIG_TAKE_PROFIT_BPS", cfg.take_profit_bps)?;
        cfg.stop_loss_bps = i64_env("SIG_STOP_LOSS_BPS", cfg.stop_loss_bps)?;
        cfg.max_hold_secs_hint = u64_env("SIG_MAX_HOLD_SECS_HINT", cfg.max_hold_secs_hint)?;
        cfg.signal_flip_enabled = bool_env("SIG_SIGNAL_FLIP_ENABLED", cfg.signal_flip_enabled)?;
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
        if !self.fair_value_bias.is_finite() || self.fair_value_bias.abs() > 5.0 {
            return Err(SignalConfigError::InvalidValue {
                field: "fair_value_bias",
                message: "must be finite and within [-5, 5]".to_string(),
            });
        }
        if !self.fair_value_momentum_weight.is_finite()
            || !(0.0..=5.0).contains(&self.fair_value_momentum_weight)
        {
            return Err(SignalConfigError::InvalidValue {
                field: "fair_value_momentum_weight",
                message: "must be finite and in [0, 5]".to_string(),
            });
        }
        if !self.fair_value_imbalance_weight.is_finite()
            || !(0.0..=5.0).contains(&self.fair_value_imbalance_weight)
        {
            return Err(SignalConfigError::InvalidValue {
                field: "fair_value_imbalance_weight",
                message: "must be finite and in [0, 5]".to_string(),
            });
        }
        if !self.fair_value_volatility_weight.is_finite()
            || !(0.0..=5.0).contains(&self.fair_value_volatility_weight)
        {
            return Err(SignalConfigError::InvalidValue {
                field: "fair_value_volatility_weight",
                message: "must be finite and in [0, 5]".to_string(),
            });
        }
        if !self.fair_value_spread_weight.is_finite()
            || !(0.0..=5.0).contains(&self.fair_value_spread_weight)
        {
            return Err(SignalConfigError::InvalidValue {
                field: "fair_value_spread_weight",
                message: "must be finite and in [0, 5]".to_string(),
            });
        }
        if self.take_profit_bps <= 0 || self.take_profit_bps > 5_000 {
            return Err(SignalConfigError::InvalidValue {
                field: "take_profit_bps",
                message: "must be in [1, 5_000]".to_string(),
            });
        }
        if self.stop_loss_bps <= 0 || self.stop_loss_bps > 5_000 {
            return Err(SignalConfigError::InvalidValue {
                field: "stop_loss_bps",
                message: "must be in [1, 5_000]".to_string(),
            });
        }
        if self.max_hold_secs_hint == 0 || self.max_hold_secs_hint > 3_600 {
            return Err(SignalConfigError::InvalidValue {
                field: "max_hold_secs_hint",
                message: "must be in [1, 3_600]".to_string(),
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

fn bool_env(name: &'static str, default: bool) -> Result<bool, SignalConfigError> {
    match std::env::var(name) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(SignalConfigError::ParseEnv { field: name, value }),
        },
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

fn sanitize_market_id(market_id: Option<&str>) -> String {
    let market_id = market_id.unwrap_or("unknown").trim();
    if market_id.is_empty() {
        "unknown".to_string()
    } else {
        market_id.to_string()
    }
}

fn prob_bps_to_probability(prob_bps: i64) -> f64 {
    (prob_bps as f64 / 10_000.0).clamp(0.0, 1.0)
}

fn snapshot_to_json(snapshot: &FeatureSnapshot) -> String {
    serde_json::json!({
        "market_id": snapshot.market_id,
        "last_event_ts_ms": snapshot.last_event_ts_ms,
        "events_seen": snapshot.events_seen,
        "warmup_ready": snapshot.warmup_ready,
        "market_prob_up_bps": snapshot.market_prob_up_bps,
        "mid_price_bps": snapshot.mid_price_bps,
        "spread_bps": snapshot.spread_bps,
        "bid_liquidity_usd": snapshot.bid_liquidity_usd,
        "ask_liquidity_usd": snapshot.ask_liquidity_usd,
        "reference_price_usd": snapshot.reference_price_usd,
        "momentum_bps_30s": snapshot.momentum_bps_30s,
        "volatility_bps_30s": snapshot.volatility_bps_30s,
    })
    .to_string()
}

fn validate_prob_bps(field: &'static str, value: i64) -> Result<(), EdgeEvaluatorError> {
    if !(0..=10_000).contains(&value) {
        return Err(EdgeEvaluatorError::InvalidValue {
            field,
            message: "must be in [0, 10_000]".to_string(),
        });
    }
    Ok(())
}

fn normalize_momentum(momentum_bps: i64) -> f64 {
    (momentum_bps as f64 / 100.0).clamp(-5.0, 5.0)
}

fn bounded_ratio(value: i64, scale: i64, max_ratio: f64) -> f64 {
    if value <= 0 || scale <= 0 {
        return 0.0;
    }
    ((value as f64) / (scale as f64)).clamp(0.0, max_ratio)
}

fn liquidity_imbalance(
    bid_liquidity_usd: Option<f64>,
    ask_liquidity_usd: Option<f64>,
) -> Result<f64, FairValueError> {
    let bid = bid_liquidity_usd.unwrap_or(0.0);
    if !bid.is_finite() || bid < 0.0 {
        return Err(FairValueError::InvalidFeature {
            field: "bid_liquidity_usd",
            message: "must be finite and >= 0".to_string(),
        });
    }

    let ask = ask_liquidity_usd.unwrap_or(0.0);
    if !ask.is_finite() || ask < 0.0 {
        return Err(FairValueError::InvalidFeature {
            field: "ask_liquidity_usd",
            message: "must be finite and >= 0".to_string(),
        });
    }

    let total = bid + ask;
    if total <= f64::EPSILON {
        return Ok(0.0);
    }

    Ok(((bid - ask) / total).clamp(-1.0, 1.0))
}

fn logit_from_bps(prob_bps: i64) -> f64 {
    let p = (prob_bps as f64 / 10_000.0).clamp(1e-6, 1.0 - 1e-6);
    (p / (1.0 - p)).ln()
}

fn sigmoid(x: f64) -> f64 {
    if x >= 0.0 {
        1.0 / (1.0 + (-x).exp())
    } else {
        let exp_x = x.exp();
        exp_x / (1.0 + exp_x)
    }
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

    #[test]
    fn rejects_invalid_fair_value_weight() {
        let mut cfg = SignalConfig::default();
        cfg.fair_value_spread_weight = -0.1;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "fair_value_spread_weight",
                ..
            })
        ));
    }

    #[test]
    fn rejects_invalid_take_profit_bounds() {
        let mut cfg = SignalConfig::default();
        cfg.take_profit_bps = 0;
        assert!(matches!(
            cfg.validate(),
            Err(SignalConfigError::InvalidValue {
                field: "take_profit_bps",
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

    fn estimator_snapshot() -> FeatureSnapshot {
        FeatureSnapshot {
            market_id: Some("btc-5m-1".to_string()),
            last_event_ts_ms: 60_000,
            events_seen: 40,
            warmup_ready: true,
            market_prob_up_bps: Some(5_200),
            mid_price_bps: Some(5_210),
            spread_bps: Some(12),
            bid_liquidity_usd: Some(2_200.0),
            ask_liquidity_usd: Some(2_100.0),
            reference_price_usd: Some(65_000.0),
            momentum_bps_30s: Some(18),
            volatility_bps_30s: Some(30),
        }
    }

    #[test]
    fn fair_value_estimator_returns_warmup_error_before_ready() {
        let cfg = SignalConfig::default();
        let estimator = FairValueEstimator::new(&cfg).expect("estimator init");
        let mut snapshot = estimator_snapshot();
        snapshot.warmup_ready = false;
        snapshot.events_seen = 5;

        let result = estimator.estimate_probability(&snapshot);
        assert!(matches!(
            result,
            Err(FairValueError::Warmup {
                events_seen: 5,
                required_events: 30,
            })
        ));
    }

    #[test]
    fn fair_value_estimator_requires_market_probability_feature() {
        let cfg = SignalConfig::default();
        let estimator = FairValueEstimator::new(&cfg).expect("estimator init");
        let mut snapshot = estimator_snapshot();
        snapshot.market_prob_up_bps = None;

        let result = estimator.estimate_probability(&snapshot);
        assert!(matches!(
            result,
            Err(FairValueError::MissingFeature {
                field: "market_prob_up_bps",
            })
        ));
    }

    #[test]
    fn fair_value_estimator_clamps_extreme_bullish_inputs_to_probability_range() {
        let cfg = SignalConfig::default();
        let estimator = FairValueEstimator::new(&cfg).expect("estimator init");
        let mut snapshot = estimator_snapshot();
        snapshot.market_prob_up_bps = Some(9_980);
        snapshot.momentum_bps_30s = Some(9_000);
        snapshot.volatility_bps_30s = Some(1);
        snapshot.spread_bps = Some(1);
        snapshot.bid_liquidity_usd = Some(20_000.0);
        snapshot.ask_liquidity_usd = Some(100.0);

        let estimate = estimator
            .estimate_probability(&snapshot)
            .expect("bullish estimate");
        assert!((0.0..=1.0).contains(&estimate.p_up_fair));
        assert!((0..=10_000).contains(&estimate.fair_price_bps));
        assert!(estimate.p_up_fair > 0.95);
    }

    #[test]
    fn fair_value_estimator_clamps_extreme_bearish_inputs_to_probability_range() {
        let cfg = SignalConfig::default();
        let estimator = FairValueEstimator::new(&cfg).expect("estimator init");
        let mut snapshot = estimator_snapshot();
        snapshot.market_prob_up_bps = Some(20);
        snapshot.momentum_bps_30s = Some(-9_000);
        snapshot.volatility_bps_30s = Some(8_000);
        snapshot.spread_bps = Some(2_000);
        snapshot.bid_liquidity_usd = Some(50.0);
        snapshot.ask_liquidity_usd = Some(15_000.0);

        let estimate = estimator
            .estimate_probability(&snapshot)
            .expect("bearish estimate");
        assert!((0.0..=1.0).contains(&estimate.p_up_fair));
        assert!((0..=10_000).contains(&estimate.fair_price_bps));
        assert!(estimate.p_up_fair < 0.05);
    }

    #[test]
    fn fair_value_estimator_rejects_invalid_market_probability_bounds() {
        let cfg = SignalConfig::default();
        let estimator = FairValueEstimator::new(&cfg).expect("estimator init");
        let mut snapshot = estimator_snapshot();
        snapshot.market_prob_up_bps = Some(10_001);

        let result = estimator.estimate_probability(&snapshot);
        assert!(matches!(
            result,
            Err(FairValueError::InvalidFeature {
                field: "market_prob_up_bps",
                ..
            })
        ));
    }

    #[test]
    fn fair_value_estimator_rejects_negative_spread() {
        let cfg = SignalConfig::default();
        let estimator = FairValueEstimator::new(&cfg).expect("estimator init");
        let mut snapshot = estimator_snapshot();
        snapshot.spread_bps = Some(-1);

        let result = estimator.estimate_probability(&snapshot);
        assert!(matches!(
            result,
            Err(FairValueError::InvalidFeature {
                field: "spread_bps",
                ..
            })
        ));
    }

    #[test]
    fn edge_evaluator_subtracts_cost_buffer_from_raw_edge() {
        let cfg = SignalConfig::default();
        let evaluator = EdgeEvaluator::new(&cfg).expect("edge evaluator init");

        let result = evaluator
            .evaluate_prices(5_200, 5_100)
            .expect("edge evaluation");
        assert_eq!(result.edge_bps, 94);
        assert_eq!(result.signal, EdgeSignal::LongYes);
    }

    #[test]
    fn edge_evaluator_returns_skip_when_edge_below_threshold() {
        let cfg = SignalConfig::default();
        let evaluator = EdgeEvaluator::new(&cfg).expect("edge evaluator init");

        let result = evaluator
            .evaluate_prices(5_109, 5_100)
            .expect("edge evaluation");
        assert_eq!(result.edge_bps, 3);
        assert_eq!(result.signal, EdgeSignal::Skip);
    }

    #[test]
    fn edge_evaluator_returns_directional_signal_at_exact_threshold() {
        let cfg = SignalConfig::default();
        let evaluator = EdgeEvaluator::new(&cfg).expect("edge evaluator init");
        let fair_price_bps = 5_000 + cfg.cost_buffer_bps + cfg.min_edge_bps;

        let result = evaluator
            .evaluate_prices(fair_price_bps, 5_000)
            .expect("edge evaluation");
        assert_eq!(result.edge_bps, cfg.min_edge_bps);
        assert_eq!(result.signal, EdgeSignal::LongYes);
    }

    #[test]
    fn edge_evaluator_returns_long_no_for_negative_edge() {
        let cfg = SignalConfig::default();
        let evaluator = EdgeEvaluator::new(&cfg).expect("edge evaluator init");

        let result = evaluator
            .evaluate_prices(4_900, 5_100)
            .expect("edge evaluation");
        assert_eq!(result.edge_bps, -206);
        assert_eq!(result.signal, EdgeSignal::LongNo);
    }

    #[test]
    fn edge_evaluator_requires_market_probability_in_snapshot() {
        let cfg = SignalConfig::default();
        let evaluator = EdgeEvaluator::new(&cfg).expect("edge evaluator init");
        let mut snapshot = estimator_snapshot();
        snapshot.market_prob_up_bps = None;
        let fair_value = FairValueEstimate {
            p_up_fair: 0.52,
            fair_price_bps: 5_200,
            confidence: 0.6,
        };

        let result = evaluator.evaluate(&fair_value, &snapshot);
        assert!(matches!(
            result,
            Err(EdgeEvaluatorError::MissingFeature {
                field: "market_prob_up_bps",
            })
        ));
    }

    #[test]
    fn edge_evaluator_rejects_out_of_range_prices() {
        let cfg = SignalConfig::default();
        let evaluator = EdgeEvaluator::new(&cfg).expect("edge evaluator init");

        let result = evaluator.evaluate_prices(10_001, 5_000);
        assert!(matches!(
            result,
            Err(EdgeEvaluatorError::InvalidValue {
                field: "fair_price_bps",
                ..
            })
        ));
    }

    #[test]
    fn market_quality_filters_detect_wide_spread() {
        let cfg = SignalConfig::default();
        let filters = MarketQualityFilters::new(&cfg).expect("quality filters init");
        let mut snapshot = estimator_snapshot();
        snapshot.spread_bps = Some(cfg.max_spread_bps + 1);

        let reason = filters.first_violation(&snapshot, snapshot.last_event_ts_ms);
        assert_eq!(reason, Some(SkipReason::WideSpread));
    }

    #[test]
    fn market_quality_filters_detect_low_liquidity() {
        let cfg = SignalConfig::default();
        let filters = MarketQualityFilters::new(&cfg).expect("quality filters init");
        let mut snapshot = estimator_snapshot();
        snapshot.bid_liquidity_usd = Some(cfg.min_liquidity_usd - 1.0);

        let reason = filters.first_violation(&snapshot, snapshot.last_event_ts_ms);
        assert_eq!(reason, Some(SkipReason::LowLiquidity));
    }

    #[test]
    fn market_quality_filters_detect_high_volatility() {
        let cfg = SignalConfig::default();
        let filters = MarketQualityFilters::new(&cfg).expect("quality filters init");
        let mut snapshot = estimator_snapshot();
        snapshot.volatility_bps_30s = Some(cfg.max_volatility_bps + 1);

        let reason = filters.first_violation(&snapshot, snapshot.last_event_ts_ms);
        assert_eq!(reason, Some(SkipReason::HighVolatility));
    }

    #[test]
    fn market_quality_filters_detect_stale_feed() {
        let cfg = SignalConfig::default();
        let filters = MarketQualityFilters::new(&cfg).expect("quality filters init");
        let snapshot = estimator_snapshot();
        let now_ts_ms = snapshot.last_event_ts_ms + cfg.stale_feed_threshold_ms as i64 + 1;

        let reason = filters.first_violation(&snapshot, now_ts_ms);
        assert_eq!(reason, Some(SkipReason::StaleFeed));
    }

    #[test]
    fn market_quality_filters_treat_missing_fields_as_invalid_features() {
        let cfg = SignalConfig::default();
        let filters = MarketQualityFilters::new(&cfg).expect("quality filters init");
        let mut snapshot = estimator_snapshot();
        snapshot.spread_bps = None;

        let reason = filters.first_violation(&snapshot, snapshot.last_event_ts_ms);
        assert_eq!(reason, Some(SkipReason::InvalidFeatures));
    }

    #[test]
    fn market_quality_filters_return_none_when_snapshot_is_healthy() {
        let cfg = SignalConfig::default();
        let filters = MarketQualityFilters::new(&cfg).expect("quality filters init");
        let snapshot = estimator_snapshot();

        let reason = filters.first_violation(&snapshot, snapshot.last_event_ts_ms);
        assert_eq!(reason, None);
    }

    #[test]
    fn sizing_policy_returns_zero_for_skip_action() {
        let cfg = SignalConfig::default();
        let policy = SizingPolicy::new(&cfg).expect("sizing policy init");

        let notional = policy.suggest_notional_usd(DecisionAction::Skip, 0.9, 120);
        assert_eq!(notional, 0.0);
    }

    #[test]
    fn sizing_policy_keeps_notional_inside_config_bounds() {
        let cfg = SignalConfig::default();
        let policy = SizingPolicy::new(&cfg).expect("sizing policy init");

        let notional = policy.suggest_notional_usd(DecisionAction::LongYes, 0.95, 400);
        assert!(notional >= cfg.min_notional_usd);
        assert!(notional <= cfg.max_notional_usd);
    }

    #[test]
    fn sizing_policy_falls_back_to_confidence_floor_for_nan_confidence() {
        let cfg = SignalConfig::default();
        let policy = SizingPolicy::new(&cfg).expect("sizing policy init");

        let notional = policy.suggest_notional_usd(DecisionAction::LongNo, f64::NAN, 80);
        assert!(notional >= cfg.min_notional_usd);
        assert!(notional <= cfg.max_notional_usd);
    }

    #[test]
    fn exit_profile_builder_sets_signal_flip_when_edge_direction_changes() {
        let cfg = SignalConfig::default();
        let builder = ExitProfileBuilder::new(&cfg).expect("exit profile builder init");

        let profile = builder
            .build_for_entry(DecisionAction::LongNo, -120, Some(80))
            .expect("exit profile");
        assert_eq!(profile.take_profit_bps, cfg.take_profit_bps);
        assert_eq!(profile.stop_loss_bps, cfg.stop_loss_bps);
        assert!(profile.signal_flip_exit);
    }

    fn decision_engine_config() -> SignalConfig {
        let mut cfg = SignalConfig::default();
        cfg.fair_value_momentum_weight = 0.0;
        cfg.fair_value_imbalance_weight = 0.0;
        cfg.fair_value_volatility_weight = 0.0;
        cfg.fair_value_spread_weight = 0.0;
        cfg
    }

    fn apply_quality_signal_for_replay(engine: &SignalDecisionEngine, event: &NormalizedEvent) {
        let payload: serde_json::Value =
            serde_json::from_str(&event.payload_json).expect("quality signal payload");
        let signal_type = payload
            .get("signal_type")
            .and_then(serde_json::Value::as_str)
            .expect("signal_type field")
            .trim()
            .to_ascii_uppercase();

        match signal_type.as_str() {
            "STALE_FEED" => {
                let stale_for_ms = payload
                    .get("stale_for_ms")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                engine.on_quality_signal(&QualitySignal::StaleFeed {
                    source: event.source,
                    stale_for_ms,
                });
            }
            "FEED_RECOVERED" => engine.on_quality_signal(&QualitySignal::FeedRecovered {
                source: event.source,
            }),
            _ => panic!("unexpected quality signal type: {signal_type}"),
        }
    }

    fn replay_decisions(events: &[NormalizedEvent], cfg: &SignalConfig) -> Vec<SignalDecision> {
        let mut builder = FeatureBuilder::new(cfg).expect("feature builder init");
        let engine = SignalDecisionEngine::new(cfg).expect("decision engine init");
        let mut decisions = Vec::new();

        for event in events {
            if event.kind == MarketEventKind::QualitySignal {
                apply_quality_signal_for_replay(&engine, event);
                continue;
            }
            let snapshot = builder.on_event(event).expect("feature build");
            decisions.push(engine.evaluate_at(&snapshot, event.event_ts_ms));
        }

        decisions
    }

    #[test]
    fn signal_decision_engine_maps_warmup_to_skip_reason() {
        let cfg = decision_engine_config();
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let mut snapshot = estimator_snapshot();
        snapshot.warmup_ready = false;
        snapshot.events_seen = 7;

        let decision = engine.evaluate(&snapshot);
        assert_eq!(decision.action, DecisionAction::Skip);
        assert_eq!(decision.reason, Some(SkipReason::Warmup));
        assert!(!decision.decision_id.is_empty());
    }

    #[test]
    fn signal_decision_engine_maps_small_edge_to_skip() {
        let mut cfg = decision_engine_config();
        cfg.fair_value_bias = 0.0;
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let snapshot = estimator_snapshot();

        let decision = engine.evaluate(&snapshot);
        assert_eq!(decision.action, DecisionAction::Skip);
        assert_eq!(decision.reason, Some(SkipReason::EdgeTooSmall));
        assert_eq!(decision.edge_bps, -cfg.cost_buffer_bps);
        assert_eq!(decision.suggested_notional_usd, 0.0);
        assert!(decision.exit_profile.is_none());
    }

    #[test]
    fn signal_decision_engine_maps_positive_edge_to_long_yes() {
        let mut cfg = decision_engine_config();
        cfg.fair_value_bias = 1.0;
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let snapshot = estimator_snapshot();

        let decision = engine.evaluate(&snapshot);
        assert_eq!(decision.action, DecisionAction::LongYes);
        assert_eq!(decision.reason, None);
        assert!(decision.edge_bps > 0);
        assert!(decision.suggested_notional_usd >= cfg.min_notional_usd);
        assert!(decision.suggested_notional_usd <= cfg.max_notional_usd);
        assert!(decision.exit_profile.is_some());
    }

    #[test]
    fn signal_decision_engine_maps_negative_edge_to_long_no() {
        let mut cfg = decision_engine_config();
        cfg.fair_value_bias = -1.0;
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let snapshot = estimator_snapshot();

        let decision = engine.evaluate(&snapshot);
        assert_eq!(decision.action, DecisionAction::LongNo);
        assert_eq!(decision.reason, None);
        assert!(decision.edge_bps < 0);
    }

    #[test]
    fn signal_decision_engine_marks_signal_flip_in_exit_profile() {
        let mut cfg = decision_engine_config();
        cfg.fair_value_momentum_weight = 1.0;
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");

        let mut bullish = estimator_snapshot();
        bullish.momentum_bps_30s = Some(9_000);
        let first = engine.evaluate(&bullish);
        assert_eq!(first.action, DecisionAction::LongYes);

        let mut bearish = estimator_snapshot();
        bearish.momentum_bps_30s = Some(-9_000);
        let second = engine.evaluate(&bearish);
        assert_eq!(second.action, DecisionAction::LongNo);
        let exit_profile = second.exit_profile.expect("exit profile");
        assert!(exit_profile.signal_flip_exit);
    }

    #[test]
    fn signal_decision_engine_maps_invalid_features_to_skip() {
        let cfg = decision_engine_config();
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let mut snapshot = estimator_snapshot();
        snapshot.market_prob_up_bps = None;

        let decision = engine.evaluate(&snapshot);
        assert_eq!(decision.action, DecisionAction::Skip);
        assert_eq!(decision.reason, Some(SkipReason::InvalidFeatures));
        assert_eq!(decision.suggested_notional_usd, 0.0);
        assert!(decision.exit_profile.is_none());
        assert!(serde_json::from_str::<serde_json::Value>(&decision.features_json).is_ok());
    }

    #[test]
    fn signal_decision_engine_degrades_to_skip_on_stale_feed() {
        let mut cfg = decision_engine_config();
        cfg.fair_value_bias = 1.0;
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let snapshot = estimator_snapshot();
        let now_ts_ms = snapshot.last_event_ts_ms + cfg.stale_feed_threshold_ms as i64 + 1;

        let decision = engine.evaluate_at(&snapshot, now_ts_ms);
        assert_eq!(decision.action, DecisionAction::Skip);
        assert_eq!(decision.reason, Some(SkipReason::StaleFeed));
    }

    #[test]
    fn signal_decision_engine_recovers_after_feed_recovered_quality_signal() {
        let mut cfg = decision_engine_config();
        cfg.fair_value_bias = 1.0;
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let snapshot = estimator_snapshot();

        let before = engine.evaluate(&snapshot);
        assert_eq!(before.action, DecisionAction::LongYes);

        engine.on_quality_signal(&QualitySignal::StaleFeed {
            source: FeedSource::Polymarket,
            stale_for_ms: 12_000,
        });
        assert_eq!(engine.signal_state(&snapshot), SignalState::Degraded);
        let degraded = engine.evaluate(&snapshot);
        assert_eq!(degraded.action, DecisionAction::Skip);
        assert_eq!(degraded.reason, Some(SkipReason::StaleFeed));

        engine.on_quality_signal(&QualitySignal::FeedRecovered {
            source: FeedSource::Polymarket,
        });
        assert_eq!(engine.signal_state(&snapshot), SignalState::Active);
        let recovered = engine.evaluate(&snapshot);
        assert_eq!(recovered.action, DecisionAction::LongYes);
    }

    #[test]
    fn replay_determinism_keeps_decision_id_action_reason_identical() {
        let mut cfg = decision_engine_config();
        cfg.warmup_events = 2;
        cfg.fair_value_bias = 1.0;

        let events = vec![
            event(
                MarketEventKind::Trade,
                70_000,
                1,
                "{\"market_prob_up_bps\":5000,\"mid_price_bps\":5000,\"spread_bps\":9,\"bid_liquidity_usd\":3000.0,\"ask_liquidity_usd\":2900.0}",
            ),
            event(
                MarketEventKind::Trade,
                70_010,
                2,
                "{\"market_prob_up_bps\":5010,\"mid_price_bps\":5015,\"spread_bps\":8,\"bid_liquidity_usd\":3200.0,\"ask_liquidity_usd\":3100.0}",
            ),
            event(
                MarketEventKind::QualitySignal,
                70_011,
                3,
                "{\"signal_type\":\"STALE_FEED\",\"stale_for_ms\":9000}",
            ),
            event(
                MarketEventKind::Trade,
                70_020,
                4,
                "{\"market_prob_up_bps\":5005,\"mid_price_bps\":5020,\"spread_bps\":8,\"bid_liquidity_usd\":3200.0,\"ask_liquidity_usd\":3100.0}",
            ),
            event(
                MarketEventKind::QualitySignal,
                70_021,
                5,
                "{\"signal_type\":\"FEED_RECOVERED\"}",
            ),
            event(
                MarketEventKind::Trade,
                70_030,
                6,
                "{\"market_prob_up_bps\":5020,\"mid_price_bps\":5030,\"spread_bps\":8,\"bid_liquidity_usd\":3300.0,\"ask_liquidity_usd\":3200.0}",
            ),
        ];

        let first = replay_decisions(&events, &cfg);
        let second = replay_decisions(&events, &cfg);

        let first_triplets: Vec<_> = first
            .iter()
            .map(|decision| {
                (
                    decision.decision_id.clone(),
                    decision.action,
                    decision.reason,
                )
            })
            .collect();
        let second_triplets: Vec<_> = second
            .iter()
            .map(|decision| {
                (
                    decision.decision_id.clone(),
                    decision.action,
                    decision.reason,
                )
            })
            .collect();

        assert_eq!(first_triplets, second_triplets);
        assert_eq!(first.len(), 4);
        assert_eq!(first[0].reason, Some(SkipReason::Warmup));
        assert_eq!(first[2].reason, Some(SkipReason::StaleFeed));
        assert_eq!(first[1].action, DecisionAction::LongYes);
        assert_eq!(first[3].action, DecisionAction::LongYes);
    }

    fn mapped_decision(action: DecisionAction, notional: f64) -> SignalDecision {
        SignalDecision {
            decision_id: "sig-btc-5m-1".to_string(),
            signal_ts_ms: 1_000,
            market_id: "btc-5m".to_string(),
            action,
            reason: if action == DecisionAction::Skip {
                Some(SkipReason::EdgeTooSmall)
            } else {
                None
            },
            fair_prob_up: 0.55,
            market_prob_up: 0.50,
            edge_bps: 40,
            suggested_notional_usd: notional,
            confidence: 0.7,
            exit_profile: Some(ExitProfile {
                take_profit_bps: 20,
                stop_loss_bps: 10,
                signal_flip_exit: false,
                max_hold_secs_hint: 30,
            }),
            features_json: "{}".to_string(),
        }
    }

    #[test]
    fn signal_audit_writer_rejects_skip_without_reason() {
        let mut writer = SignalAuditWriter::new();
        let mut decision = mapped_decision(DecisionAction::Skip, 0.0);
        decision.reason = None;

        let result = writer.write_decision(&decision);
        assert!(matches!(
            result,
            Err(SignalAuditError::InvalidDecision {
                field: "reason",
                ..
            })
        ));
    }

    #[test]
    fn signal_audit_writer_validates_features_snapshot_json_object() {
        let mut writer = SignalAuditWriter::new();
        let mut decision = mapped_decision(DecisionAction::LongYes, 20.0);
        decision.features_json = "[1,2,3]".to_string();

        let result = writer.write_decision(&decision);
        assert!(matches!(
            result,
            Err(SignalAuditError::InvalidDecision {
                field: "features_json",
                ..
            })
        ));
    }

    #[test]
    fn signal_decision_engine_writes_audit_record_with_required_fields() {
        let cfg = decision_engine_config();
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");
        let mut snapshot = estimator_snapshot();
        snapshot.warmup_ready = false;
        snapshot.events_seen = 5;

        let decision = engine.evaluate(&snapshot);
        assert_eq!(decision.action, DecisionAction::Skip);

        let audit = engine.decision_audit();
        assert_eq!(audit.len(), 1);
        let record = &audit[0];
        assert_eq!(record.ts, decision.signal_ts_ms);
        assert_eq!(record.action, DecisionAction::Skip);
        assert_eq!(record.reason, Some(SkipReason::Warmup));
        assert_eq!(record.edge_bps, 0);
        assert_eq!(record.decision_id, decision.decision_id);
        assert_eq!(record.market_id, decision.market_id);
        let features = record
            .features_snapshot
            .as_object()
            .expect("features snapshot object");
        assert!(features.contains_key("events_seen"));
        assert!(features.contains_key("spread_bps"));
        assert!(features.contains_key("volatility_bps_30s"));
    }

    #[test]
    fn signal_decision_engine_tracks_skips_by_reason_metric() {
        let cfg = decision_engine_config();
        let engine = SignalDecisionEngine::new(&cfg).expect("decision engine init");

        let mut warmup_snapshot = estimator_snapshot();
        warmup_snapshot.warmup_ready = false;
        warmup_snapshot.events_seen = 3;
        let _ = engine.evaluate(&warmup_snapshot);

        let active_snapshot = estimator_snapshot();
        let _ = engine.evaluate(&active_snapshot);

        let counters = engine.skips_by_reason();
        assert_eq!(counters.get(&SkipReason::Warmup), Some(&1));
        assert_eq!(counters.get(&SkipReason::EdgeTooSmall), Some(&1));
        assert_eq!(counters.values().sum::<usize>(), 2);
        assert!(engine.audit_failures().is_empty());
    }

    #[test]
    fn order_intent_mapper_skips_skip_decisions() {
        let mapper = OrderIntentMapper;
        let decision = mapped_decision(DecisionAction::Skip, 0.0);

        let mapped = mapper.map(&decision).expect("map skip");
        assert!(mapped.is_none());
    }

    #[test]
    fn order_intent_mapper_maps_long_decision_to_order_intent() {
        let mapper = OrderIntentMapper;
        let decision = mapped_decision(DecisionAction::LongYes, 25.0);

        let mapped = mapper
            .map(&decision)
            .expect("map long")
            .expect("order intent");
        assert_eq!(mapped.market_id, "btc-5m");
        assert_eq!(mapped.signal_id, "sig-btc-5m-1");
        assert_eq!(mapped.notional_usd, 25.0);
        assert!(mapped.estimated_loss_usd > 0.0);
    }

    #[test]
    fn order_intent_mapper_rejects_non_positive_notional() {
        let mapper = OrderIntentMapper;
        let decision = mapped_decision(DecisionAction::LongNo, 0.0);

        let mapped = mapper.map(&decision);
        assert!(matches!(
            mapped,
            Err(OrderIntentMapError::InvalidDecision {
                field: "suggested_notional_usd",
                ..
            })
        ));
    }
}
