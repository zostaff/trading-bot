use std::collections::{BTreeMap, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionBackend {
    Paper,
    Polymarket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeeModel {
    FixedBps(i64),
}

impl FeeModel {
    fn kind(&self) -> &'static str {
        match self {
            Self::FixedBps(_) => "fixed_bps",
        }
    }

    pub fn fixed_bps(&self) -> i64 {
        match self {
            Self::FixedBps(value) => *value,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionConfig {
    pub backend: ExecutionBackend,
    pub taker_only: bool,
    pub ack_timeout_ms: u64,
    pub fill_timeout_ms: u64,
    pub cancel_timeout_ms: u64,
    pub retry_backoff_ms: u64,
    pub max_submit_retries: u8,
    pub max_slippage_bps: i64,
    pub fee_model: FeeModel,
    pub live_mode_enabled: bool,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            backend: ExecutionBackend::Paper,
            taker_only: true,
            ack_timeout_ms: 500,
            fill_timeout_ms: 2_500,
            cancel_timeout_ms: 1_500,
            retry_backoff_ms: 250,
            max_submit_retries: 2,
            max_slippage_bps: 35,
            fee_model: FeeModel::FixedBps(25),
            live_mode_enabled: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionConfigError {
    InvalidValue {
        field: &'static str,
        message: String,
    },
    ParseEnv {
        field: &'static str,
        value: String,
    },
}

impl core::fmt::Display for ExecutionConfigError {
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

impl std::error::Error for ExecutionConfigError {}

impl ExecutionConfig {
    pub fn from_env() -> Result<Self, ExecutionConfigError> {
        let mut cfg = Self::default();
        cfg.backend = backend_env("EXEC_BACKEND", cfg.backend)?;
        cfg.taker_only = bool_env("EXEC_TAKER_ONLY", cfg.taker_only)?;
        cfg.ack_timeout_ms = u64_env("EXEC_ACK_TIMEOUT_MS", cfg.ack_timeout_ms)?;
        cfg.fill_timeout_ms = u64_env("EXEC_FILL_TIMEOUT_MS", cfg.fill_timeout_ms)?;
        cfg.cancel_timeout_ms = u64_env("EXEC_CANCEL_TIMEOUT_MS", cfg.cancel_timeout_ms)?;
        cfg.retry_backoff_ms = u64_env("EXEC_RETRY_BACKOFF_MS", cfg.retry_backoff_ms)?;
        cfg.max_submit_retries = u8_env("EXEC_MAX_SUBMIT_RETRIES", cfg.max_submit_retries)?;
        cfg.max_slippage_bps = i64_env("EXEC_MAX_SLIPPAGE_BPS", cfg.max_slippage_bps)?;
        cfg.live_mode_enabled = bool_env("EXEC_ENABLE_LIVE", cfg.live_mode_enabled)?;

        let fee_model = string_env("EXEC_FEE_MODEL", cfg.fee_model.kind())?;
        match fee_model.to_ascii_lowercase().as_str() {
            "fixed_bps" => {
                let fixed_bps = i64_env("EXEC_FIXED_FEE_BPS", cfg.fee_model.fixed_bps())?;
                cfg.fee_model = FeeModel::FixedBps(fixed_bps);
            }
            _ => {
                return Err(ExecutionConfigError::ParseEnv {
                    field: "EXEC_FEE_MODEL",
                    value: fee_model,
                });
            }
        }

        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ExecutionConfigError> {
        if !self.taker_only {
            return Err(ExecutionConfigError::InvalidValue {
                field: "taker_only",
                message: "MVP requires taker_only=true".to_string(),
            });
        }
        if !(50..=10_000).contains(&self.ack_timeout_ms) {
            return Err(ExecutionConfigError::InvalidValue {
                field: "ack_timeout_ms",
                message: "must be in [50, 10_000]".to_string(),
            });
        }
        if self.fill_timeout_ms <= self.ack_timeout_ms || self.fill_timeout_ms > 60_000 {
            return Err(ExecutionConfigError::InvalidValue {
                field: "fill_timeout_ms",
                message: "must be > ack_timeout_ms and <= 60_000".to_string(),
            });
        }
        if !(50..=30_000).contains(&self.cancel_timeout_ms) {
            return Err(ExecutionConfigError::InvalidValue {
                field: "cancel_timeout_ms",
                message: "must be in [50, 30_000]".to_string(),
            });
        }
        if self.retry_backoff_ms == 0 || self.retry_backoff_ms > self.fill_timeout_ms {
            return Err(ExecutionConfigError::InvalidValue {
                field: "retry_backoff_ms",
                message: "must be > 0 and <= fill_timeout_ms".to_string(),
            });
        }
        if self.max_submit_retries > 10 {
            return Err(ExecutionConfigError::InvalidValue {
                field: "max_submit_retries",
                message: "must be in [0, 10]".to_string(),
            });
        }
        if !(1..=500).contains(&self.max_slippage_bps) {
            return Err(ExecutionConfigError::InvalidValue {
                field: "max_slippage_bps",
                message: "must be in [1, 500]".to_string(),
            });
        }
        if !(0..=500).contains(&self.fee_model.fixed_bps()) {
            return Err(ExecutionConfigError::InvalidValue {
                field: "fee_model",
                message: "fixed_bps must be in [0, 500]".to_string(),
            });
        }
        if matches!(self.backend, ExecutionBackend::Polymarket) && !self.live_mode_enabled {
            return Err(ExecutionConfigError::InvalidValue {
                field: "live_mode_enabled",
                message: "must be true when backend=polymarket".to_string(),
            });
        }
        Ok(())
    }

    pub fn estimated_fee_bps(&self) -> i64 {
        self.fee_model.fixed_bps()
    }

    pub fn allows_live_venue_calls(&self) -> bool {
        matches!(self.backend, ExecutionBackend::Polymarket) && self.live_mode_enabled
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionIntentKind {
    Entry,
    Exit,
}

impl ExecutionIntentKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Entry => "entry",
            Self::Exit => "exit",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionExitTrigger {
    TimeStop30s,
    RiskStop,
    SignalFlip,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionIntent {
    pub execution_id: String,
    pub intent_id: String,
    pub market_id: String,
    pub signal_id: String,
    pub kind: ExecutionIntentKind,
    pub exit_trigger: Option<ExecutionExitTrigger>,
    pub notional_usd: f64,
    pub created_ts_ms: i64,
    pub deadline_ts_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionExitTriggerSource {
    TimeStop30s,
    RiskStop,
    SignalFlip,
}

impl From<ExecutionExitTriggerSource> for ExecutionExitTrigger {
    fn from(value: ExecutionExitTriggerSource) -> Self {
        match value {
            ExecutionExitTriggerSource::TimeStop30s => ExecutionExitTrigger::TimeStop30s,
            ExecutionExitTriggerSource::RiskStop => ExecutionExitTrigger::RiskStop,
            ExecutionExitTriggerSource::SignalFlip => ExecutionExitTrigger::SignalFlip,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionIntentInletError {
    InvalidIntent(ExecutionIntentValidationError),
}

impl core::fmt::Display for ExecutionIntentInletError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidIntent(error) => write!(f, "invalid intent: {error}"),
        }
    }
}

impl std::error::Error for ExecutionIntentInletError {}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionIntentInlet;

impl ExecutionIntentInlet {
    pub fn build_entry_intent(
        &self,
        mut intent: ExecutionIntent,
        now_ts_ms: i64,
    ) -> Result<ExecutionIntent, ExecutionIntentInletError> {
        intent.kind = ExecutionIntentKind::Entry;
        intent.exit_trigger = None;
        ExecutionIntentValidator
            .validate(&intent, now_ts_ms)
            .map_err(ExecutionIntentInletError::InvalidIntent)?;
        Ok(intent)
    }

    pub fn build_exit_intent_from_source(
        &self,
        mut intent: ExecutionIntent,
        source: ExecutionExitTriggerSource,
        now_ts_ms: i64,
    ) -> Result<ExecutionIntent, ExecutionIntentInletError> {
        intent.kind = ExecutionIntentKind::Exit;
        intent.exit_trigger = Some(source.into());
        ExecutionIntentValidator
            .validate(&intent, now_ts_ms)
            .map_err(ExecutionIntentInletError::InvalidIntent)?;
        Ok(intent)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentPriorityQueueError {
    MissingField { field: &'static str },
}

impl core::fmt::Display for IntentPriorityQueueError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
        }
    }
}

impl std::error::Error for IntentPriorityQueueError {}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct IntentPriorityQueue {
    exit_queue: VecDeque<ExecutionIntent>,
    entry_queue: VecDeque<ExecutionIntent>,
}

impl IntentPriorityQueue {
    pub fn enqueue(&mut self, intent: ExecutionIntent) -> Result<(), IntentPriorityQueueError> {
        if intent.intent_id.trim().is_empty() {
            return Err(IntentPriorityQueueError::MissingField { field: "intent_id" });
        }
        if intent.execution_id.trim().is_empty() {
            return Err(IntentPriorityQueueError::MissingField {
                field: "execution_id",
            });
        }
        match intent.kind {
            ExecutionIntentKind::Exit => self.exit_queue.push_back(intent),
            ExecutionIntentKind::Entry => self.entry_queue.push_back(intent),
        }
        Ok(())
    }

    pub fn dequeue_next(&mut self) -> Option<ExecutionIntent> {
        if let Some(intent) = self.exit_queue.pop_front() {
            return Some(intent);
        }
        self.entry_queue.pop_front()
    }

    pub fn len(&self) -> usize {
        self.exit_queue.len() + self.entry_queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn exit_len(&self) -> usize {
        self.exit_queue.len()
    }

    pub fn entry_len(&self) -> usize {
        self.entry_queue.len()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakerTimeInForce {
    ImmediateOrCancel,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlannedTakerOrder {
    pub execution_id: String,
    pub intent_id: String,
    pub signal_id: String,
    pub market_id: String,
    pub intent_kind: ExecutionIntentKind,
    pub notional_usd: f64,
    pub taker_only: bool,
    pub post_only: bool,
    pub time_in_force: TakerTimeInForce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderPlannerVenueCapabilities {
    pub supports_taker_only: bool,
}

impl Default for OrderPlannerVenueCapabilities {
    fn default() -> Self {
        Self {
            supports_taker_only: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderPlannerError {
    InvalidIntent(ExecutionIntentValidationError),
    TakerOnlyNotPossible { message: String },
}

impl OrderPlannerError {
    pub fn reject_reason_code(&self) -> ExecutionRejectReasonCode {
        match self {
            Self::InvalidIntent(error) => ExecutionIntentValidator::reject_reason_code(error),
            Self::TakerOnlyNotPossible { .. } => ExecutionRejectReasonCode::TakerOnlyNotPossible,
        }
    }
}

impl core::fmt::Display for OrderPlannerError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidIntent(error) => write!(f, "invalid intent: {error}"),
            Self::TakerOnlyNotPossible { message } => {
                write!(f, "taker-only not possible: {message}")
            }
        }
    }
}

impl std::error::Error for OrderPlannerError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderPlanner {
    taker_only: bool,
    venue_capabilities: OrderPlannerVenueCapabilities,
    intent_validator: ExecutionIntentValidator,
}

impl OrderPlanner {
    pub fn new(
        config: &ExecutionConfig,
        venue_capabilities: OrderPlannerVenueCapabilities,
    ) -> Self {
        Self {
            taker_only: config.taker_only,
            venue_capabilities,
            intent_validator: ExecutionIntentValidator,
        }
    }

    pub fn build_taker_order(
        &self,
        intent: &ExecutionIntent,
        now_ts_ms: i64,
    ) -> Result<PlannedTakerOrder, OrderPlannerError> {
        self.intent_validator
            .validate(intent, now_ts_ms)
            .map_err(OrderPlannerError::InvalidIntent)?;

        if !self.taker_only {
            return Err(OrderPlannerError::TakerOnlyNotPossible {
                message: "execution config has taker_only=false".to_string(),
            });
        }
        if !self.venue_capabilities.supports_taker_only {
            return Err(OrderPlannerError::TakerOnlyNotPossible {
                message: "venue capabilities do not guarantee taker-only execution".to_string(),
            });
        }

        Ok(PlannedTakerOrder {
            execution_id: intent.execution_id.clone(),
            intent_id: intent.intent_id.clone(),
            signal_id: intent.signal_id.clone(),
            market_id: intent.market_id.clone(),
            intent_kind: intent.kind,
            notional_usd: intent.notional_usd,
            taker_only: true,
            post_only: false,
            time_in_force: TakerTimeInForce::ImmediateOrCancel,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionStatus {
    Received,
    Submitted,
    Acked,
    PartiallyFilled,
    Filled,
    CancelRequested,
    Canceled,
    Rejected,
    Expired,
    Failed,
    FailedRetryExhausted,
    Reconciling,
}

impl ExecutionStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Filled
                | Self::Canceled
                | Self::Rejected
                | Self::Expired
                | Self::Failed
                | Self::FailedRetryExhausted
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionReport {
    pub execution_id: String,
    pub intent_id: String,
    pub market_id: String,
    pub signal_id: String,
    pub final_status: ExecutionStatus,
    pub attempts_total: u32,
    pub submit_latency_ms: i64,
    pub ack_latency_ms: Option<i64>,
    pub fill_latency_ms: Option<i64>,
    pub estimated_cost_bps: i64,
    pub realized_fee_usd: f64,
    pub realized_slippage_bps: i64,
    pub fail_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExecutionCostSnapshot {
    pub estimated_cost_bps: i64,
    pub realized_fee_usd: f64,
    pub realized_slippage_bps: i64,
}

impl Default for ExecutionCostSnapshot {
    fn default() -> Self {
        Self {
            estimated_cost_bps: 0,
            realized_fee_usd: 0.0,
            realized_slippage_bps: 0,
        }
    }
}

impl ExecutionReport {
    pub fn from_terminal_snapshot(
        intent: &ExecutionIntent,
        final_status: ExecutionStatus,
        attempts_total: u32,
        latency: ExecutionLatencySnapshot,
        costs: ExecutionCostSnapshot,
        fail_reason: Option<String>,
    ) -> Self {
        let normalized_fail_reason = fail_reason.and_then(|value| {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        });
        Self {
            execution_id: intent.execution_id.clone(),
            intent_id: intent.intent_id.clone(),
            market_id: intent.market_id.clone(),
            signal_id: intent.signal_id.clone(),
            final_status,
            attempts_total,
            submit_latency_ms: latency.submit_latency_ms,
            ack_latency_ms: latency.ack_latency_ms,
            fill_latency_ms: latency.fill_latency_ms,
            estimated_cost_bps: costs.estimated_cost_bps,
            realized_fee_usd: costs.realized_fee_usd,
            realized_slippage_bps: costs.realized_slippage_bps,
            fail_reason: normalized_fail_reason,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GatewaySubmitResult {
    pub submitted_ts_ms: i64,
    pub taker_only: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum GatewayOrderStatus {
    Acked,
    PartiallyFilled {
        filled_notional_usd: f64,
    },
    Filled {
        filled_notional_usd: f64,
        realized_fee_usd: f64,
        realized_slippage_bps: i64,
    },
    Canceled,
    Rejected {
        reason: String,
    },
}

impl GatewayOrderStatus {
    fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Filled { .. } | Self::Canceled | Self::Rejected { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct GatewayOrderUpdate {
    pub venue_order_id: String,
    pub status: GatewayOrderStatus,
    pub ts_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionGatewayError {
    InvalidRequest(String),
    OrderNotFound(String),
    BackendUnavailable(String),
}

impl core::fmt::Display for ExecutionGatewayError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidRequest(message) => write!(f, "invalid request: {message}"),
            Self::OrderNotFound(message) => write!(f, "order not found: {message}"),
            Self::BackendUnavailable(message) => write!(f, "backend unavailable: {message}"),
        }
    }
}

impl std::error::Error for ExecutionGatewayError {}

pub trait ExecutionGateway {
    fn submit_taker_order(
        &mut self,
        intent: &ExecutionIntent,
        attempt_no: u32,
        now_ts_ms: i64,
        idempotency_key: &str,
    ) -> Result<(String, GatewaySubmitResult), ExecutionGatewayError>;

    fn poll_order_update(
        &mut self,
        venue_order_id: &str,
        now_ts_ms: i64,
    ) -> Result<Option<GatewayOrderUpdate>, ExecutionGatewayError>;

    fn cancel_order(
        &mut self,
        venue_order_id: &str,
        now_ts_ms: i64,
    ) -> Result<(), ExecutionGatewayError>;
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PaperExecutionGatewayConfig {
    pub fixed_fee_bps: i64,
    pub realized_slippage_bps: i64,
    pub emit_partial_fill: bool,
}

impl Default for PaperExecutionGatewayConfig {
    fn default() -> Self {
        Self {
            fixed_fee_bps: 25,
            realized_slippage_bps: 5,
            emit_partial_fill: false,
        }
    }
}

impl PaperExecutionGatewayConfig {
    fn validate(&self) -> Result<(), ExecutionGatewayError> {
        if !(0..=500).contains(&self.fixed_fee_bps) {
            return Err(ExecutionGatewayError::InvalidRequest(
                "fixed_fee_bps must be in [0, 500]".to_string(),
            ));
        }
        if !(-500..=500).contains(&self.realized_slippage_bps) {
            return Err(ExecutionGatewayError::InvalidRequest(
                "realized_slippage_bps must be in [-500, 500]".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
struct PaperOrderEntry {
    updates: VecDeque<GatewayOrderUpdate>,
    terminal: bool,
}

pub struct PaperExecutionGateway {
    config: PaperExecutionGatewayConfig,
    next_order_seq: u64,
    orders: BTreeMap<String, PaperOrderEntry>,
}

impl PaperExecutionGateway {
    pub fn new(config: PaperExecutionGatewayConfig) -> Result<Self, ExecutionGatewayError> {
        config.validate()?;
        Ok(Self {
            config,
            next_order_seq: 1,
            orders: BTreeMap::new(),
        })
    }

    fn build_venue_order_id(&mut self) -> String {
        let id = format!("paper-order-{}", self.next_order_seq);
        self.next_order_seq = self.next_order_seq.saturating_add(1);
        id
    }

    fn build_fill_status(&self, notional_usd: f64) -> GatewayOrderStatus {
        let realized_fee_usd = (notional_usd * self.config.fixed_fee_bps as f64) / 10_000.0;
        GatewayOrderStatus::Filled {
            filled_notional_usd: notional_usd,
            realized_fee_usd,
            realized_slippage_bps: self.config.realized_slippage_bps,
        }
    }
}

impl ExecutionGateway for PaperExecutionGateway {
    fn submit_taker_order(
        &mut self,
        intent: &ExecutionIntent,
        _attempt_no: u32,
        now_ts_ms: i64,
        idempotency_key: &str,
    ) -> Result<(String, GatewaySubmitResult), ExecutionGatewayError> {
        if now_ts_ms <= 0 {
            return Err(ExecutionGatewayError::InvalidRequest(
                "now_ts_ms must be > 0".to_string(),
            ));
        }
        if idempotency_key.trim().is_empty() {
            return Err(ExecutionGatewayError::InvalidRequest(
                "idempotency_key must be non-empty".to_string(),
            ));
        }
        let validator = ExecutionIntentValidator;
        if let Err(err) = validator.validate(intent, now_ts_ms) {
            return Err(ExecutionGatewayError::InvalidRequest(err.to_string()));
        }

        let venue_order_id = self.build_venue_order_id();
        let mut updates = VecDeque::new();
        updates.push_back(GatewayOrderUpdate {
            venue_order_id: venue_order_id.clone(),
            status: GatewayOrderStatus::Acked,
            ts_ms: now_ts_ms,
        });
        if self.config.emit_partial_fill {
            updates.push_back(GatewayOrderUpdate {
                venue_order_id: venue_order_id.clone(),
                status: GatewayOrderStatus::PartiallyFilled {
                    filled_notional_usd: intent.notional_usd / 2.0,
                },
                ts_ms: now_ts_ms.saturating_add(1),
            });
        }
        updates.push_back(GatewayOrderUpdate {
            venue_order_id: venue_order_id.clone(),
            status: self.build_fill_status(intent.notional_usd),
            ts_ms: now_ts_ms.saturating_add(2),
        });

        self.orders.insert(
            venue_order_id.clone(),
            PaperOrderEntry {
                updates,
                terminal: false,
            },
        );

        Ok((
            venue_order_id,
            GatewaySubmitResult {
                submitted_ts_ms: now_ts_ms,
                taker_only: true,
            },
        ))
    }

    fn poll_order_update(
        &mut self,
        venue_order_id: &str,
        _now_ts_ms: i64,
    ) -> Result<Option<GatewayOrderUpdate>, ExecutionGatewayError> {
        let entry = self
            .orders
            .get_mut(venue_order_id)
            .ok_or_else(|| ExecutionGatewayError::OrderNotFound(venue_order_id.to_string()))?;

        if entry.terminal {
            return Ok(None);
        }

        if let Some(update) = entry.updates.pop_front() {
            if update.status.is_terminal() {
                entry.terminal = true;
            }
            return Ok(Some(update));
        }

        Ok(None)
    }

    fn cancel_order(
        &mut self,
        venue_order_id: &str,
        now_ts_ms: i64,
    ) -> Result<(), ExecutionGatewayError> {
        let entry = self
            .orders
            .get_mut(venue_order_id)
            .ok_or_else(|| ExecutionGatewayError::OrderNotFound(venue_order_id.to_string()))?;

        if entry.terminal {
            return Err(ExecutionGatewayError::InvalidRequest(
                "cannot cancel terminal order".to_string(),
            ));
        }

        entry.updates.clear();
        entry.updates.push_back(GatewayOrderUpdate {
            venue_order_id: venue_order_id.to_string(),
            status: GatewayOrderStatus::Canceled,
            ts_ms: now_ts_ms,
        });
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredExecutionState {
    pub execution_id: String,
    pub status: ExecutionStatus,
    pub updated_ts_ms: i64,
    pub fail_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveIntentResult {
    Accepted,
    DuplicateInFlight { status: ExecutionStatus },
    DuplicateFinal { status: ExecutionStatus },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionStateStoreError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    InvalidTransition {
        from: ExecutionStatus,
        to: ExecutionStatus,
    },
    IntentNotFound {
        intent_id: String,
    },
    Io {
        path: String,
        message: String,
    },
    Serialize(String),
    ParseLine {
        line: usize,
        message: String,
    },
}

impl core::fmt::Display for ExecutionStateStoreError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::InvalidTransition { from, to } => {
                write!(f, "invalid status transition: {from:?} -> {to:?}")
            }
            Self::IntentNotFound { intent_id } => write!(f, "intent not found: {intent_id}"),
            Self::Io { path, message } => write!(f, "io error for {path}: {message}"),
            Self::Serialize(message) => write!(f, "serialization error: {message}"),
            Self::ParseLine { line, message } => {
                write!(f, "failed to parse state journal line {line}: {message}")
            }
        }
    }
}

impl std::error::Error for ExecutionStateStoreError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionStateStore {
    intents: BTreeMap<String, StoredExecutionState>,
    journal_path: Option<PathBuf>,
}

impl Default for ExecutionStateStore {
    fn default() -> Self {
        Self::in_memory()
    }
}

impl ExecutionStateStore {
    pub fn in_memory() -> Self {
        Self {
            intents: BTreeMap::new(),
            journal_path: None,
        }
    }

    pub fn from_journal_path(path: impl AsRef<Path>) -> Result<Self, ExecutionStateStoreError> {
        let path = path.as_ref().to_path_buf();
        let mut store = Self {
            intents: BTreeMap::new(),
            journal_path: Some(path.clone()),
        };
        if path.exists() {
            store.replay_journal(&path)?;
        }
        Ok(store)
    }

    pub fn reserve_intent(
        &mut self,
        intent: &ExecutionIntent,
        now_ts_ms: i64,
    ) -> Result<ReserveIntentResult, ExecutionStateStoreError> {
        validate_required_non_empty_state("intent_id", &intent.intent_id)?;
        validate_required_non_empty_state("execution_id", &intent.execution_id)?;
        validate_positive_ts_state("now_ts_ms", now_ts_ms)?;

        if let Some(existing) = self.intents.get(&intent.intent_id) {
            if existing.status.is_terminal() {
                return Ok(ReserveIntentResult::DuplicateFinal {
                    status: existing.status,
                });
            }
            return Ok(ReserveIntentResult::DuplicateInFlight {
                status: existing.status,
            });
        }

        let state = StoredExecutionState {
            execution_id: intent.execution_id.clone(),
            status: ExecutionStatus::Received,
            updated_ts_ms: now_ts_ms,
            fail_reason: None,
        };
        self.append_state_record(&intent.intent_id, &state)?;
        self.intents.insert(intent.intent_id.clone(), state);
        Ok(ReserveIntentResult::Accepted)
    }

    pub fn update_status(
        &mut self,
        intent_id: &str,
        status: ExecutionStatus,
        now_ts_ms: i64,
        fail_reason: Option<&str>,
    ) -> Result<(), ExecutionStateStoreError> {
        validate_required_non_empty_state("intent_id", intent_id)?;
        validate_positive_ts_state("now_ts_ms", now_ts_ms)?;

        let existing = self.intents.get(intent_id).ok_or_else(|| {
            ExecutionStateStoreError::IntentNotFound {
                intent_id: intent_id.to_string(),
            }
        })?;

        if !is_valid_store_transition(existing.status, status) {
            return Err(ExecutionStateStoreError::InvalidTransition {
                from: existing.status,
                to: status,
            });
        }

        let normalized_fail_reason = fail_reason.and_then(|value| {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        });

        if matches!(
            status,
            ExecutionStatus::Failed | ExecutionStatus::FailedRetryExhausted
        ) && normalized_fail_reason.is_none()
        {
            return Err(ExecutionStateStoreError::MissingField {
                field: "fail_reason",
            });
        }
        if !matches!(
            status,
            ExecutionStatus::Failed | ExecutionStatus::FailedRetryExhausted
        ) && normalized_fail_reason.is_some()
        {
            return Err(ExecutionStateStoreError::InvalidValue {
                field: "fail_reason",
                message: "must be empty for non-failed status".to_string(),
            });
        }

        let snapshot = StoredExecutionState {
            execution_id: existing.execution_id.clone(),
            status,
            updated_ts_ms: now_ts_ms,
            fail_reason: normalized_fail_reason,
        };
        self.append_state_record(intent_id, &snapshot)?;
        let existing = self
            .intents
            .get_mut(intent_id)
            .expect("intent must exist after immutable lookup");
        existing.status = snapshot.status;
        existing.updated_ts_ms = snapshot.updated_ts_ms;
        existing.fail_reason = snapshot.fail_reason.clone();
        Ok(())
    }

    pub fn status_by_intent(&self, intent_id: &str) -> Option<ExecutionStatus> {
        self.intents.get(intent_id).map(|state| state.status)
    }

    pub fn final_status_by_intent(&self, intent_id: &str) -> Option<ExecutionStatus> {
        self.intents
            .get(intent_id)
            .and_then(|state| state.status.is_terminal().then_some(state.status))
    }

    pub fn intents_len(&self) -> usize {
        self.intents.len()
    }

    fn append_state_record(
        &self,
        intent_id: &str,
        state: &StoredExecutionState,
    ) -> Result<(), ExecutionStateStoreError> {
        let Some(path) = self.journal_path.as_ref() else {
            return Ok(());
        };
        ensure_parent_dir_state(path)?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|err| ExecutionStateStoreError::Io {
                path: path.display().to_string(),
                message: err.to_string(),
            })?;
        let payload = serde_json::json!({
            "intent_id": intent_id,
            "execution_id": state.execution_id,
            "status": execution_status_as_str(state.status),
            "updated_ts_ms": state.updated_ts_ms,
            "fail_reason": state.fail_reason,
        });
        serde_json::to_writer(&mut file, &payload)
            .map_err(|err| ExecutionStateStoreError::Serialize(err.to_string()))?;
        file.write_all(b"\n")
            .map_err(|err| ExecutionStateStoreError::Io {
                path: path.display().to_string(),
                message: err.to_string(),
            })?;
        Ok(())
    }

    fn replay_journal(&mut self, path: &Path) -> Result<(), ExecutionStateStoreError> {
        let content =
            std::fs::read_to_string(path).map_err(|err| ExecutionStateStoreError::Io {
                path: path.display().to_string(),
                message: err.to_string(),
            })?;

        for (idx, raw_line) in content.lines().enumerate() {
            let line_no = idx + 1;
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            let value: serde_json::Value =
                serde_json::from_str(line).map_err(|err| ExecutionStateStoreError::ParseLine {
                    line: line_no,
                    message: err.to_string(),
                })?;

            let intent_id = value
                .get("intent_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| ExecutionStateStoreError::ParseLine {
                    line: line_no,
                    message: "missing or invalid field: intent_id".to_string(),
                })?
                .to_string();

            let execution_id = value
                .get("execution_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| ExecutionStateStoreError::ParseLine {
                    line: line_no,
                    message: "missing or invalid field: execution_id".to_string(),
                })?
                .to_string();

            let status = value
                .get("status")
                .and_then(serde_json::Value::as_str)
                .and_then(parse_execution_status)
                .ok_or_else(|| ExecutionStateStoreError::ParseLine {
                    line: line_no,
                    message: "missing or invalid field: status".to_string(),
                })?;

            let updated_ts_ms = value
                .get("updated_ts_ms")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| ExecutionStateStoreError::ParseLine {
                    line: line_no,
                    message: "missing or invalid field: updated_ts_ms".to_string(),
                })?;

            if updated_ts_ms <= 0 {
                return Err(ExecutionStateStoreError::ParseLine {
                    line: line_no,
                    message: "updated_ts_ms must be > 0".to_string(),
                });
            }

            let fail_reason = value
                .get("fail_reason")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string);

            self.intents.insert(
                intent_id,
                StoredExecutionState {
                    execution_id,
                    status,
                    updated_ts_ms,
                    fail_reason,
                },
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionTransitionAuditRecord {
    pub execution_id: String,
    pub intent_id: String,
    pub status_from: Option<ExecutionStatus>,
    pub status_to: ExecutionStatus,
    pub trigger: String,
    pub attempt_no: Option<u32>,
    pub venue_order_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub reject_reason_code: Option<ExecutionRejectReasonCode>,
    pub ts_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitIntentOutcome {
    Submitted {
        venue_order_id: String,
        attempt_no: u32,
        idempotency_key: String,
        submitted_ts_ms: i64,
        estimated_cost_bps: i64,
    },
    DuplicateInFlight {
        status: ExecutionStatus,
    },
    DuplicateFinal {
        status: ExecutionStatus,
    },
    Rejected {
        status: ExecutionStatus,
        reason_code: ExecutionRejectReasonCode,
    },
    Failed {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionOrchestratorError {
    StateStore(ExecutionStateStoreError),
}

impl core::fmt::Display for ExecutionOrchestratorError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::StateStore(error) => write!(f, "state store error: {error}"),
        }
    }
}

impl std::error::Error for ExecutionOrchestratorError {}

pub struct ExecutionOrchestrator<G: ExecutionGateway> {
    order_planner: OrderPlanner,
    freshness_guard: FreshnessGuard,
    slippage_guard: SlippageGuard,
    state_store: ExecutionStateStore,
    gateway: G,
    transition_audit: Vec<ExecutionTransitionAuditRecord>,
}

impl<G: ExecutionGateway> ExecutionOrchestrator<G> {
    pub fn new(
        config: &ExecutionConfig,
        venue_capabilities: OrderPlannerVenueCapabilities,
        state_store: ExecutionStateStore,
        gateway: G,
    ) -> Self {
        Self {
            order_planner: OrderPlanner::new(config, venue_capabilities),
            freshness_guard: FreshnessGuard,
            slippage_guard: SlippageGuard::new(config),
            state_store,
            gateway,
            transition_audit: Vec::new(),
        }
    }

    pub fn idempotency_key_for(intent: &ExecutionIntent) -> String {
        format!(
            "exec:{}:intent:{}",
            intent.execution_id.trim(),
            intent.intent_id.trim()
        )
    }

    pub fn submit_intent(
        &mut self,
        intent: &ExecutionIntent,
        now_ts_ms: i64,
    ) -> Result<SubmitIntentOutcome, ExecutionOrchestratorError> {
        self.submit_intent_with_slippage_estimate(
            intent,
            now_ts_ms,
            self.slippage_guard.max_slippage_bps(),
        )
    }

    pub fn submit_intent_with_slippage_estimate(
        &mut self,
        intent: &ExecutionIntent,
        now_ts_ms: i64,
        estimated_slippage_bps: i64,
    ) -> Result<SubmitIntentOutcome, ExecutionOrchestratorError> {
        let reserve_result = self
            .state_store
            .reserve_intent(intent, now_ts_ms)
            .map_err(ExecutionOrchestratorError::StateStore)?;

        match reserve_result {
            ReserveIntentResult::DuplicateInFlight { status } => {
                return Ok(SubmitIntentOutcome::DuplicateInFlight { status });
            }
            ReserveIntentResult::DuplicateFinal { status } => {
                return Ok(SubmitIntentOutcome::DuplicateFinal { status });
            }
            ReserveIntentResult::Accepted => {
                self.transition_audit.push(ExecutionTransitionAuditRecord {
                    execution_id: intent.execution_id.clone(),
                    intent_id: intent.intent_id.clone(),
                    status_from: None,
                    status_to: ExecutionStatus::Received,
                    trigger: "reserve_intent".to_string(),
                    attempt_no: None,
                    venue_order_id: None,
                    idempotency_key: None,
                    reject_reason_code: None,
                    ts_ms: now_ts_ms,
                });
            }
        }

        if let Err(error) = self.freshness_guard.check_deadline(intent, now_ts_ms) {
            let reason_code = error.reject_reason_code();
            let expired_status = match reason_code {
                ExecutionRejectReasonCode::IntentExpired => ExecutionStatus::Expired,
                _ => ExecutionStatus::Rejected,
            };
            self.transition_from_current(
                intent,
                expired_status,
                now_ts_ms,
                "freshness_guard_reject",
                None,
                None,
                None,
                Some(reason_code),
                None,
            )?;
            return Ok(SubmitIntentOutcome::Rejected {
                status: expired_status,
                reason_code,
            });
        }

        let planned_order = match self.order_planner.build_taker_order(intent, now_ts_ms) {
            Ok(order) => order,
            Err(error) => {
                let reason_code = error.reject_reason_code();
                let rejected_status = match reason_code {
                    ExecutionRejectReasonCode::IntentExpired => ExecutionStatus::Expired,
                    _ => ExecutionStatus::Rejected,
                };
                self.transition_from_current(
                    intent,
                    rejected_status,
                    now_ts_ms,
                    "order_planner_reject",
                    None,
                    None,
                    None,
                    Some(reason_code),
                    None,
                )?;
                return Ok(SubmitIntentOutcome::Rejected {
                    status: rejected_status,
                    reason_code,
                });
            }
        };

        if !planned_order.taker_only || planned_order.post_only {
            let reason_code = ExecutionRejectReasonCode::TakerOnlyNotPossible;
            self.transition_from_current(
                intent,
                ExecutionStatus::Rejected,
                now_ts_ms,
                "order_planner_reject",
                None,
                None,
                None,
                Some(reason_code),
                None,
            )?;
            return Ok(SubmitIntentOutcome::Rejected {
                status: ExecutionStatus::Rejected,
                reason_code,
            });
        }

        let cost_estimate = match self
            .slippage_guard
            .check_before_submit(estimated_slippage_bps)
        {
            Ok(estimate) => estimate,
            Err(error) => {
                let reason_code = error.reject_reason_code();
                self.transition_from_current(
                    intent,
                    ExecutionStatus::Rejected,
                    now_ts_ms,
                    "slippage_guard_reject",
                    None,
                    None,
                    None,
                    Some(reason_code),
                    None,
                )?;
                return Ok(SubmitIntentOutcome::Rejected {
                    status: ExecutionStatus::Rejected,
                    reason_code,
                });
            }
        };

        let attempt_no = 1;
        let idempotency_key = Self::idempotency_key_for(intent);
        match self
            .gateway
            .submit_taker_order(intent, attempt_no, now_ts_ms, &idempotency_key)
        {
            Ok((venue_order_id, submit_result)) => {
                if !submit_result.taker_only {
                    let reason = "gateway submit returned taker_only=false".to_string();
                    self.transition_from_current(
                        intent,
                        ExecutionStatus::Failed,
                        now_ts_ms,
                        "gateway_submit_failed",
                        Some(attempt_no),
                        Some(venue_order_id),
                        Some(idempotency_key),
                        None,
                        Some(reason.as_str()),
                    )?;
                    return Ok(SubmitIntentOutcome::Failed { reason });
                }

                self.transition_from_current(
                    intent,
                    ExecutionStatus::Submitted,
                    submit_result.submitted_ts_ms.max(now_ts_ms),
                    "gateway_submit_ok",
                    Some(attempt_no),
                    Some(venue_order_id.clone()),
                    Some(idempotency_key.clone()),
                    None,
                    None,
                )?;

                Ok(SubmitIntentOutcome::Submitted {
                    venue_order_id,
                    attempt_no,
                    idempotency_key,
                    submitted_ts_ms: submit_result.submitted_ts_ms.max(now_ts_ms),
                    estimated_cost_bps: cost_estimate.estimated_cost_bps,
                })
            }
            Err(error) => {
                let reason = format!("gateway_submit_failed: {error}");
                self.transition_from_current(
                    intent,
                    ExecutionStatus::Failed,
                    now_ts_ms,
                    "gateway_submit_failed",
                    Some(attempt_no),
                    None,
                    Some(idempotency_key),
                    None,
                    Some(reason.as_str()),
                )?;
                Ok(SubmitIntentOutcome::Failed { reason })
            }
        }
    }

    pub fn transition_audit_records(&self) -> &[ExecutionTransitionAuditRecord] {
        &self.transition_audit
    }

    pub fn state_store(&self) -> &ExecutionStateStore {
        &self.state_store
    }

    pub fn state_store_mut(&mut self) -> &mut ExecutionStateStore {
        &mut self.state_store
    }

    pub fn gateway(&self) -> &G {
        &self.gateway
    }

    pub fn gateway_mut(&mut self) -> &mut G {
        &mut self.gateway
    }

    fn transition_from_current(
        &mut self,
        intent: &ExecutionIntent,
        status_to: ExecutionStatus,
        ts_ms: i64,
        trigger: &str,
        attempt_no: Option<u32>,
        venue_order_id: Option<String>,
        idempotency_key: Option<String>,
        reject_reason_code: Option<ExecutionRejectReasonCode>,
        fail_reason: Option<&str>,
    ) -> Result<(), ExecutionOrchestratorError> {
        let status_from = self
            .state_store
            .status_by_intent(&intent.intent_id)
            .ok_or_else(|| {
                ExecutionOrchestratorError::StateStore(ExecutionStateStoreError::IntentNotFound {
                    intent_id: intent.intent_id.clone(),
                })
            })?;
        self.state_store
            .update_status(&intent.intent_id, status_to, ts_ms, fail_reason)
            .map_err(ExecutionOrchestratorError::StateStore)?;
        self.transition_audit.push(ExecutionTransitionAuditRecord {
            execution_id: intent.execution_id.clone(),
            intent_id: intent.intent_id.clone(),
            status_from: Some(status_from),
            status_to,
            trigger: trigger.to_string(),
            attempt_no,
            venue_order_id,
            idempotency_key,
            reject_reason_code,
            ts_ms,
        });
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExecutionLatencySnapshot {
    pub submit_latency_ms: i64,
    pub ack_latency_ms: Option<i64>,
    pub fill_latency_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
struct FillMonitorTrackedOrder {
    execution_id: String,
    intent_id: String,
    venue_order_id: String,
    attempt_no: u32,
    created_ts_ms: i64,
    submitted_ts_ms: i64,
    estimated_cost_bps: i64,
    realized_fee_usd: f64,
    realized_slippage_bps: i64,
    ack_ts_ms: Option<i64>,
    fill_ts_ms: Option<i64>,
}

impl FillMonitorTrackedOrder {
    fn latency_snapshot(&self) -> Result<ExecutionLatencySnapshot, FillMonitorError> {
        let submit_latency_ms = checked_latency(
            self.created_ts_ms,
            self.submitted_ts_ms,
            "submitted_ts_ms",
            "created_ts_ms",
        )?;
        let ack_latency_ms = self
            .ack_ts_ms
            .map(|ack_ts_ms| {
                checked_latency(self.created_ts_ms, ack_ts_ms, "ack_ts_ms", "created_ts_ms")
            })
            .transpose()?;
        let fill_latency_ms = self
            .fill_ts_ms
            .map(|fill_ts_ms| {
                checked_latency(
                    self.created_ts_ms,
                    fill_ts_ms,
                    "fill_ts_ms",
                    "created_ts_ms",
                )
            })
            .transpose()?;
        Ok(ExecutionLatencySnapshot {
            submit_latency_ms,
            ack_latency_ms,
            fill_latency_ms,
        })
    }

    fn cost_snapshot(&self) -> ExecutionCostSnapshot {
        ExecutionCostSnapshot {
            estimated_cost_bps: self.estimated_cost_bps,
            realized_fee_usd: self.realized_fee_usd,
            realized_slippage_bps: self.realized_slippage_bps,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FillMonitorTransition {
    pub execution_id: String,
    pub intent_id: String,
    pub venue_order_id: String,
    pub attempt_no: u32,
    pub status_from: ExecutionStatus,
    pub status_to: ExecutionStatus,
    pub update_ts_ms: i64,
    pub latency: ExecutionLatencySnapshot,
    pub costs: ExecutionCostSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FillMonitorError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    UnknownVenueOrder {
        venue_order_id: String,
    },
    StateStore(ExecutionStateStoreError),
}

impl core::fmt::Display for FillMonitorError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::UnknownVenueOrder { venue_order_id } => {
                write!(f, "unknown venue order: {venue_order_id}")
            }
            Self::StateStore(error) => write!(f, "state store error: {error}"),
        }
    }
}

impl std::error::Error for FillMonitorError {}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct FillMonitor {
    tracked_orders: BTreeMap<String, FillMonitorTrackedOrder>,
}

impl FillMonitor {
    pub fn track_submitted_order(
        &mut self,
        intent: &ExecutionIntent,
        venue_order_id: &str,
        attempt_no: u32,
        submitted_ts_ms: i64,
        estimated_cost_bps: i64,
    ) -> Result<ExecutionLatencySnapshot, FillMonitorError> {
        validate_required_non_empty_fill("execution_id", &intent.execution_id)?;
        validate_required_non_empty_fill("intent_id", &intent.intent_id)?;
        validate_required_non_empty_fill("venue_order_id", venue_order_id)?;
        validate_positive_ts_fill("created_ts_ms", intent.created_ts_ms)?;
        validate_positive_ts_fill("submitted_ts_ms", submitted_ts_ms)?;
        if attempt_no == 0 {
            return Err(FillMonitorError::InvalidValue {
                field: "attempt_no",
                message: "must be > 0".to_string(),
            });
        }
        if submitted_ts_ms < intent.created_ts_ms {
            return Err(FillMonitorError::InvalidValue {
                field: "submitted_ts_ms",
                message: "must be >= created_ts_ms".to_string(),
            });
        }
        if estimated_cost_bps < 0 {
            return Err(FillMonitorError::InvalidValue {
                field: "estimated_cost_bps",
                message: "must be >= 0".to_string(),
            });
        }
        if self.tracked_orders.contains_key(venue_order_id) {
            return Err(FillMonitorError::InvalidValue {
                field: "venue_order_id",
                message: "duplicate tracked venue_order_id".to_string(),
            });
        }

        let tracked = FillMonitorTrackedOrder {
            execution_id: intent.execution_id.clone(),
            intent_id: intent.intent_id.clone(),
            venue_order_id: venue_order_id.to_string(),
            attempt_no,
            created_ts_ms: intent.created_ts_ms,
            submitted_ts_ms,
            estimated_cost_bps,
            realized_fee_usd: 0.0,
            realized_slippage_bps: 0,
            ack_ts_ms: None,
            fill_ts_ms: None,
        };
        let latency = tracked.latency_snapshot()?;
        self.tracked_orders
            .insert(venue_order_id.to_string(), tracked);
        Ok(latency)
    }

    pub fn apply_order_update(
        &mut self,
        state_store: &mut ExecutionStateStore,
        update: &GatewayOrderUpdate,
    ) -> Result<FillMonitorTransition, FillMonitorError> {
        validate_required_non_empty_fill("venue_order_id", &update.venue_order_id)?;
        validate_positive_ts_fill("update_ts_ms", update.ts_ms)?;

        let status_to = match &update.status {
            GatewayOrderStatus::Acked => ExecutionStatus::Acked,
            GatewayOrderStatus::PartiallyFilled { .. } => ExecutionStatus::PartiallyFilled,
            GatewayOrderStatus::Filled { .. } => ExecutionStatus::Filled,
            GatewayOrderStatus::Canceled => ExecutionStatus::Canceled,
            GatewayOrderStatus::Rejected { .. } => ExecutionStatus::Rejected,
        };

        let (
            execution_id,
            intent_id,
            venue_order_id,
            attempt_no,
            tracked_latency,
            tracked_costs,
            should_remove,
            status_from,
        ) = {
            let tracked = self
                .tracked_orders
                .get_mut(&update.venue_order_id)
                .ok_or_else(|| FillMonitorError::UnknownVenueOrder {
                    venue_order_id: update.venue_order_id.clone(),
                })?;

            if update.ts_ms < tracked.submitted_ts_ms {
                return Err(FillMonitorError::InvalidValue {
                    field: "update_ts_ms",
                    message: "must be >= submitted_ts_ms".to_string(),
                });
            }
            if let Some(ack_ts_ms) = tracked.ack_ts_ms {
                if update.ts_ms < ack_ts_ms {
                    return Err(FillMonitorError::InvalidValue {
                        field: "update_ts_ms",
                        message: "must be >= ack_ts_ms".to_string(),
                    });
                }
            }
            if let Some(fill_ts_ms) = tracked.fill_ts_ms {
                if update.ts_ms < fill_ts_ms {
                    return Err(FillMonitorError::InvalidValue {
                        field: "update_ts_ms",
                        message: "must be >= fill_ts_ms".to_string(),
                    });
                }
            }

            match status_to {
                ExecutionStatus::Acked => {
                    if tracked.ack_ts_ms.is_none() {
                        tracked.ack_ts_ms = Some(update.ts_ms);
                    }
                }
                ExecutionStatus::PartiallyFilled => {
                    if tracked.ack_ts_ms.is_none() {
                        tracked.ack_ts_ms = Some(update.ts_ms);
                    }
                }
                ExecutionStatus::Filled => {
                    if tracked.ack_ts_ms.is_none() {
                        tracked.ack_ts_ms = Some(update.ts_ms);
                    }
                    if tracked.fill_ts_ms.is_none() {
                        tracked.fill_ts_ms = Some(update.ts_ms);
                    }
                }
                ExecutionStatus::Canceled | ExecutionStatus::Rejected => {}
                _ => {}
            }

            if let GatewayOrderStatus::Filled {
                realized_fee_usd,
                realized_slippage_bps,
                ..
            } = &update.status
            {
                if !realized_fee_usd.is_finite() || *realized_fee_usd < 0.0 {
                    return Err(FillMonitorError::InvalidValue {
                        field: "realized_fee_usd",
                        message: "must be finite and >= 0".to_string(),
                    });
                }
                if !(-5_000..=5_000).contains(realized_slippage_bps) {
                    return Err(FillMonitorError::InvalidValue {
                        field: "realized_slippage_bps",
                        message: "must be in [-5000, 5000]".to_string(),
                    });
                }
                tracked.realized_fee_usd = *realized_fee_usd;
                tracked.realized_slippage_bps = *realized_slippage_bps;
            }

            let status_from = state_store
                .status_by_intent(&tracked.intent_id)
                .ok_or_else(|| {
                    FillMonitorError::StateStore(ExecutionStateStoreError::IntentNotFound {
                        intent_id: tracked.intent_id.clone(),
                    })
                })?;
            let latency = tracked.latency_snapshot()?;
            let costs = tracked.cost_snapshot();
            (
                tracked.execution_id.clone(),
                tracked.intent_id.clone(),
                tracked.venue_order_id.clone(),
                tracked.attempt_no,
                latency,
                costs,
                status_to.is_terminal(),
                status_from,
            )
        };

        state_store
            .update_status(&intent_id, status_to, update.ts_ms, None)
            .map_err(FillMonitorError::StateStore)?;
        if should_remove {
            self.tracked_orders.remove(&update.venue_order_id);
        }

        Ok(FillMonitorTransition {
            execution_id,
            intent_id,
            venue_order_id,
            attempt_no,
            status_from,
            status_to,
            update_ts_ms: update.ts_ms,
            latency: tracked_latency,
            costs: tracked_costs,
        })
    }

    pub fn tracked_orders_len(&self) -> usize {
        self.tracked_orders.len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CancelTrackedOrder {
    execution_id: String,
    intent_id: String,
    venue_order_id: String,
    attempt_no: u32,
    submitted_ts_ms: i64,
    ack_ts_ms: Option<i64>,
    status: ExecutionStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelTimeoutReason {
    AckTimeout,
    FillTimeout,
}

impl CancelTimeoutReason {
    fn trigger_name(&self) -> &'static str {
        match self {
            Self::AckTimeout => "ack_timeout_breach",
            Self::FillTimeout => "fill_timeout_breach",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelFlowTransition {
    pub execution_id: String,
    pub intent_id: String,
    pub venue_order_id: String,
    pub attempt_no: u32,
    pub status_from: ExecutionStatus,
    pub status_to: ExecutionStatus,
    pub trigger: String,
    pub ts_ms: i64,
    pub timeout_reason: Option<CancelTimeoutReason>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelCoordinatorError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    UnknownVenueOrder {
        venue_order_id: String,
    },
    StateStore(ExecutionStateStoreError),
    Gateway(ExecutionGatewayError),
}

impl core::fmt::Display for CancelCoordinatorError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::UnknownVenueOrder { venue_order_id } => {
                write!(f, "unknown venue order: {venue_order_id}")
            }
            Self::StateStore(error) => write!(f, "state store error: {error}"),
            Self::Gateway(error) => write!(f, "gateway error: {error}"),
        }
    }
}

impl std::error::Error for CancelCoordinatorError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelCoordinator {
    ack_timeout_ms: i64,
    fill_timeout_ms: i64,
    tracked_orders: BTreeMap<String, CancelTrackedOrder>,
}

impl CancelCoordinator {
    pub fn new(config: &ExecutionConfig) -> Self {
        Self {
            ack_timeout_ms: config.ack_timeout_ms as i64,
            fill_timeout_ms: config.fill_timeout_ms as i64,
            tracked_orders: BTreeMap::new(),
        }
    }

    pub fn track_submitted_order(
        &mut self,
        intent: &ExecutionIntent,
        venue_order_id: &str,
        attempt_no: u32,
        submitted_ts_ms: i64,
    ) -> Result<(), CancelCoordinatorError> {
        validate_required_non_empty_cancel("execution_id", &intent.execution_id)?;
        validate_required_non_empty_cancel("intent_id", &intent.intent_id)?;
        validate_required_non_empty_cancel("venue_order_id", venue_order_id)?;
        validate_positive_ts_cancel("submitted_ts_ms", submitted_ts_ms)?;
        if attempt_no == 0 {
            return Err(CancelCoordinatorError::InvalidValue {
                field: "attempt_no",
                message: "must be > 0".to_string(),
            });
        }
        if submitted_ts_ms < intent.created_ts_ms {
            return Err(CancelCoordinatorError::InvalidValue {
                field: "submitted_ts_ms",
                message: "must be >= created_ts_ms".to_string(),
            });
        }
        if self.tracked_orders.contains_key(venue_order_id) {
            return Err(CancelCoordinatorError::InvalidValue {
                field: "venue_order_id",
                message: "duplicate tracked venue_order_id".to_string(),
            });
        }

        self.tracked_orders.insert(
            venue_order_id.to_string(),
            CancelTrackedOrder {
                execution_id: intent.execution_id.clone(),
                intent_id: intent.intent_id.clone(),
                venue_order_id: venue_order_id.to_string(),
                attempt_no,
                submitted_ts_ms,
                ack_ts_ms: None,
                status: ExecutionStatus::Submitted,
            },
        );
        Ok(())
    }

    pub fn record_fill_transition(
        &mut self,
        transition: &FillMonitorTransition,
    ) -> Result<(), CancelCoordinatorError> {
        validate_required_non_empty_cancel("venue_order_id", &transition.venue_order_id)?;
        let tracked = self
            .tracked_orders
            .get_mut(&transition.venue_order_id)
            .ok_or_else(|| CancelCoordinatorError::UnknownVenueOrder {
                venue_order_id: transition.venue_order_id.clone(),
            })?;

        match transition.status_to {
            ExecutionStatus::Acked => {
                tracked.status = ExecutionStatus::Acked;
                if tracked.ack_ts_ms.is_none() {
                    tracked.ack_ts_ms = Some(transition.update_ts_ms);
                }
            }
            ExecutionStatus::PartiallyFilled => {
                tracked.status = ExecutionStatus::PartiallyFilled;
                if tracked.ack_ts_ms.is_none() {
                    tracked.ack_ts_ms = Some(transition.update_ts_ms);
                }
            }
            ExecutionStatus::Filled | ExecutionStatus::Canceled | ExecutionStatus::Rejected => {
                self.tracked_orders.remove(&transition.venue_order_id);
            }
            _ => {}
        }
        Ok(())
    }

    pub fn scan_timeouts_and_cancel<G: ExecutionGateway>(
        &mut self,
        state_store: &mut ExecutionStateStore,
        gateway: &mut G,
        now_ts_ms: i64,
    ) -> Result<Vec<CancelFlowTransition>, CancelCoordinatorError> {
        validate_positive_ts_cancel("now_ts_ms", now_ts_ms)?;
        if self.ack_timeout_ms <= 0 {
            return Err(CancelCoordinatorError::InvalidValue {
                field: "ack_timeout_ms",
                message: "must be > 0".to_string(),
            });
        }
        if self.fill_timeout_ms <= self.ack_timeout_ms {
            return Err(CancelCoordinatorError::InvalidValue {
                field: "fill_timeout_ms",
                message: "must be > ack_timeout_ms".to_string(),
            });
        }

        let due_for_cancel: Vec<(String, CancelTimeoutReason)> = self
            .tracked_orders
            .iter()
            .filter_map(|(venue_order_id, tracked)| {
                let elapsed_ms = now_ts_ms.saturating_sub(tracked.submitted_ts_ms);
                match tracked.status {
                    ExecutionStatus::Submitted if elapsed_ms >= self.ack_timeout_ms => {
                        Some((venue_order_id.clone(), CancelTimeoutReason::AckTimeout))
                    }
                    ExecutionStatus::Acked | ExecutionStatus::PartiallyFilled
                        if elapsed_ms >= self.fill_timeout_ms =>
                    {
                        Some((venue_order_id.clone(), CancelTimeoutReason::FillTimeout))
                    }
                    _ => None,
                }
            })
            .collect();

        let mut transitions = Vec::new();
        for (venue_order_id, timeout_reason) in due_for_cancel {
            let snapshot = self
                .tracked_orders
                .get(&venue_order_id)
                .cloned()
                .ok_or_else(|| CancelCoordinatorError::UnknownVenueOrder {
                    venue_order_id: venue_order_id.clone(),
                })?;
            let status_from = snapshot.status;
            state_store
                .update_status(
                    &snapshot.intent_id,
                    ExecutionStatus::CancelRequested,
                    now_ts_ms,
                    None,
                )
                .map_err(CancelCoordinatorError::StateStore)?;
            transitions.push(CancelFlowTransition {
                execution_id: snapshot.execution_id.clone(),
                intent_id: snapshot.intent_id.clone(),
                venue_order_id: snapshot.venue_order_id.clone(),
                attempt_no: snapshot.attempt_no,
                status_from,
                status_to: ExecutionStatus::CancelRequested,
                trigger: timeout_reason.trigger_name().to_string(),
                ts_ms: now_ts_ms,
                timeout_reason: Some(timeout_reason),
            });
            if let Some(tracked) = self.tracked_orders.get_mut(&venue_order_id) {
                tracked.status = ExecutionStatus::CancelRequested;
            }

            gateway
                .cancel_order(&snapshot.venue_order_id, now_ts_ms)
                .map_err(CancelCoordinatorError::Gateway)?;
            if let Some(update) = gateway
                .poll_order_update(&snapshot.venue_order_id, now_ts_ms)
                .map_err(CancelCoordinatorError::Gateway)?
            {
                let status_to = match update.status {
                    GatewayOrderStatus::Canceled => Some(ExecutionStatus::Canceled),
                    GatewayOrderStatus::Rejected { .. } => Some(ExecutionStatus::Rejected),
                    _ => None,
                };
                if let Some(status_to) = status_to {
                    state_store
                        .update_status(&snapshot.intent_id, status_to, update.ts_ms, None)
                        .map_err(CancelCoordinatorError::StateStore)?;
                    transitions.push(CancelFlowTransition {
                        execution_id: snapshot.execution_id,
                        intent_id: snapshot.intent_id,
                        venue_order_id: snapshot.venue_order_id.clone(),
                        attempt_no: snapshot.attempt_no,
                        status_from: ExecutionStatus::CancelRequested,
                        status_to,
                        trigger: "cancel_confirmed".to_string(),
                        ts_ms: update.ts_ms,
                        timeout_reason: None,
                    });
                    self.tracked_orders.remove(&snapshot.venue_order_id);
                }
            }
        }

        Ok(transitions)
    }

    pub fn tracked_orders_len(&self) -> usize {
        self.tracked_orders.len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryControllerError {
    InvalidValue {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for RetryControllerError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
        }
    }
}

impl std::error::Error for RetryControllerError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryDecision {
    RetryScheduled {
        next_attempt_no: u32,
        retry_at_ts_ms: i64,
    },
    Exhausted {
        final_status: ExecutionStatus,
        fail_reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryController {
    max_submit_retries: u8,
    retry_backoff_ms: i64,
}

impl RetryController {
    pub fn new(config: &ExecutionConfig) -> Self {
        Self {
            max_submit_retries: config.max_submit_retries,
            retry_backoff_ms: config.retry_backoff_ms as i64,
        }
    }

    pub fn decide_after_submit_failure(
        &self,
        current_attempt_no: u32,
        now_ts_ms: i64,
    ) -> Result<RetryDecision, RetryControllerError> {
        if current_attempt_no == 0 {
            return Err(RetryControllerError::InvalidValue {
                field: "current_attempt_no",
                message: "must be > 0".to_string(),
            });
        }
        if now_ts_ms <= 0 {
            return Err(RetryControllerError::InvalidValue {
                field: "now_ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if self.retry_backoff_ms <= 0 {
            return Err(RetryControllerError::InvalidValue {
                field: "retry_backoff_ms",
                message: "must be > 0".to_string(),
            });
        }

        let max_attempts = self.max_submit_retries as u32 + 1;
        if current_attempt_no < max_attempts {
            let retry_at_ts_ms = now_ts_ms
                .checked_add(self.retry_backoff_ms)
                .ok_or_else(|| RetryControllerError::InvalidValue {
                    field: "retry_at_ts_ms",
                    message: "overflow while scheduling retry".to_string(),
                })?;
            return Ok(RetryDecision::RetryScheduled {
                next_attempt_no: current_attempt_no + 1,
                retry_at_ts_ms,
            });
        }

        Ok(RetryDecision::Exhausted {
            final_status: ExecutionStatus::FailedRetryExhausted,
            fail_reason: "retry exhausted".to_string(),
        })
    }
}

pub trait EntryRiskGuard {
    fn set_entry_blocked(&mut self, blocked: bool);
}

impl EntryRiskGuard for crate::risk::RiskEngine {
    fn set_entry_blocked(&mut self, blocked: bool) {
        self.set_external_guard_blocked(blocked);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskFeedbackSignal {
    ExecutionExitFailedCritical,
    ExecutionExitRecovered,
}

impl RiskFeedbackSignal {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ExecutionExitFailedCritical => "execution_exit_failed_critical",
            Self::ExecutionExitRecovered => "execution_exit_recovered",
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RiskFeedbackAdapter {
    critical_exit_block_active: bool,
}

impl RiskFeedbackAdapter {
    pub fn on_terminal_status<G: EntryRiskGuard>(
        &mut self,
        intent_kind: ExecutionIntentKind,
        terminal_status: ExecutionStatus,
        risk_guard: &mut G,
    ) -> Option<RiskFeedbackSignal> {
        if intent_kind != ExecutionIntentKind::Exit
            || terminal_status != ExecutionStatus::FailedRetryExhausted
        {
            return None;
        }
        if self.critical_exit_block_active {
            return None;
        }

        self.critical_exit_block_active = true;
        risk_guard.set_entry_blocked(true);
        Some(RiskFeedbackSignal::ExecutionExitFailedCritical)
    }

    pub fn clear_critical_exit_block<G: EntryRiskGuard>(
        &mut self,
        risk_guard: &mut G,
    ) -> Option<RiskFeedbackSignal> {
        if !self.critical_exit_block_active {
            return None;
        }
        self.critical_exit_block_active = false;
        risk_guard.set_entry_blocked(false);
        Some(RiskFeedbackSignal::ExecutionExitRecovered)
    }

    pub fn critical_exit_block_active(&self) -> bool {
        self.critical_exit_block_active
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryTrackedOrder {
    pub execution_id: String,
    pub intent_id: String,
    pub venue_order_id: String,
    pub last_known_status: ExecutionStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryAuditSummary {
    pub total_orders: usize,
    pub resolved_orders: usize,
    pub failed_orders: usize,
    pub entry_blocked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryReconcilerError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for RecoveryReconcilerError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
        }
    }
}

impl std::error::Error for RecoveryReconcilerError {}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryReconciler;

impl RecoveryReconciler {
    pub fn reconcile_on_startup<G: ExecutionGateway, R: EntryRiskGuard>(
        &self,
        state_store: &mut ExecutionStateStore,
        gateway: &mut G,
        risk_guard: &mut R,
        tracked_orders: &[RecoveryTrackedOrder],
        now_ts_ms: i64,
    ) -> Result<RecoveryAuditSummary, RecoveryReconcilerError> {
        validate_positive_ts_recovery("now_ts_ms", now_ts_ms)?;
        risk_guard.set_entry_blocked(true);

        let mut resolved_orders = 0_usize;
        let mut failed_orders = 0_usize;

        for tracked in tracked_orders {
            validate_recovery_tracked_order(tracked)?;

            if tracked.last_known_status.is_terminal() {
                resolved_orders = resolved_orders.saturating_add(1);
                continue;
            }

            let Some(status_before) = state_store.status_by_intent(&tracked.intent_id) else {
                failed_orders = failed_orders.saturating_add(1);
                continue;
            };
            if status_before.is_terminal() {
                resolved_orders = resolved_orders.saturating_add(1);
                continue;
            }

            if state_store
                .update_status(
                    &tracked.intent_id,
                    ExecutionStatus::Reconciling,
                    now_ts_ms,
                    None,
                )
                .is_err()
            {
                failed_orders = failed_orders.saturating_add(1);
                continue;
            }

            let mut reached_terminal = false;
            let mut order_failed = false;
            loop {
                let update = match gateway.poll_order_update(&tracked.venue_order_id, now_ts_ms) {
                    Ok(Some(update)) => update,
                    Ok(None) => break,
                    Err(_) => {
                        order_failed = true;
                        break;
                    }
                };
                let status_to = map_gateway_status_to_execution_status(&update.status);
                if state_store
                    .update_status(
                        &tracked.intent_id,
                        status_to,
                        update.ts_ms.max(now_ts_ms),
                        None,
                    )
                    .is_err()
                {
                    order_failed = true;
                    break;
                }
                if status_to.is_terminal() {
                    reached_terminal = true;
                    break;
                }
            }

            if !order_failed && reached_terminal {
                resolved_orders = resolved_orders.saturating_add(1);
            } else {
                failed_orders = failed_orders.saturating_add(1);
            }
        }

        let entry_blocked = failed_orders > 0;
        if !entry_blocked {
            risk_guard.set_entry_blocked(false);
        }

        Ok(RecoveryAuditSummary {
            total_orders: tracked_orders.len(),
            resolved_orders,
            failed_orders,
            entry_blocked,
        })
    }
}

fn map_gateway_status_to_execution_status(status: &GatewayOrderStatus) -> ExecutionStatus {
    match status {
        GatewayOrderStatus::Acked => ExecutionStatus::Acked,
        GatewayOrderStatus::PartiallyFilled { .. } => ExecutionStatus::PartiallyFilled,
        GatewayOrderStatus::Filled { .. } => ExecutionStatus::Filled,
        GatewayOrderStatus::Canceled => ExecutionStatus::Canceled,
        GatewayOrderStatus::Rejected { .. } => ExecutionStatus::Rejected,
    }
}

fn validate_recovery_tracked_order(
    tracked: &RecoveryTrackedOrder,
) -> Result<(), RecoveryReconcilerError> {
    validate_required_non_empty_recovery("execution_id", &tracked.execution_id)?;
    validate_required_non_empty_recovery("intent_id", &tracked.intent_id)?;
    validate_required_non_empty_recovery("venue_order_id", &tracked.venue_order_id)?;
    if tracked.last_known_status.is_terminal() {
        return Err(RecoveryReconcilerError::InvalidValue {
            field: "last_known_status",
            message: "must be non-terminal for recovery tracking".to_string(),
        });
    }
    Ok(())
}

fn validate_required_non_empty_recovery(
    field: &'static str,
    value: &str,
) -> Result<(), RecoveryReconcilerError> {
    if value.trim().is_empty() {
        return Err(RecoveryReconcilerError::MissingField { field });
    }
    Ok(())
}

fn validate_positive_ts_recovery(
    field: &'static str,
    value: i64,
) -> Result<(), RecoveryReconcilerError> {
    if value <= 0 {
        return Err(RecoveryReconcilerError::InvalidValue {
            field,
            message: "must be > 0".to_string(),
        });
    }
    Ok(())
}

const EXECUTION_AUDIT_TRANSITION_LOG_LIMIT: usize = 10_000;
const EXECUTION_AUDIT_REPORT_LOG_LIMIT: usize = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionAuditError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    InvalidReport(ExecutionReportValidationError),
    Io {
        path: String,
        message: String,
    },
    Serialize(String),
}

impl core::fmt::Display for ExecutionAuditError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::InvalidReport(error) => write!(f, "invalid execution report: {error}"),
            Self::Io { path, message } => write!(f, "io error for {path}: {message}"),
            Self::Serialize(message) => write!(f, "serialization error: {message}"),
        }
    }
}

impl std::error::Error for ExecutionAuditError {}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionAuditWriter {
    transitions: Vec<ExecutionTransitionAuditRecord>,
    final_reports: Vec<ExecutionReport>,
    transition_log_limit: usize,
    report_log_limit: usize,
    journal_path: Option<PathBuf>,
    write_failures: usize,
}

impl Default for ExecutionAuditWriter {
    fn default() -> Self {
        Self {
            transitions: Vec::new(),
            final_reports: Vec::new(),
            transition_log_limit: EXECUTION_AUDIT_TRANSITION_LOG_LIMIT,
            report_log_limit: EXECUTION_AUDIT_REPORT_LOG_LIMIT,
            journal_path: None,
            write_failures: 0,
        }
    }
}

impl ExecutionAuditWriter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_journal_path(path: impl AsRef<Path>) -> Self {
        Self {
            journal_path: Some(path.as_ref().to_path_buf()),
            ..Self::default()
        }
    }

    pub fn write_transition(
        &mut self,
        record: &ExecutionTransitionAuditRecord,
    ) -> Result<(), ExecutionAuditError> {
        self.validate_transition(record)?;
        self.append_transition(record)?;

        if self.transitions.len() >= self.transition_log_limit {
            self.transitions.remove(0);
        }
        self.transitions.push(record.clone());
        Ok(())
    }

    pub fn write_final_report(
        &mut self,
        report: &ExecutionReport,
    ) -> Result<(), ExecutionAuditError> {
        report
            .validate()
            .map_err(ExecutionAuditError::InvalidReport)?;
        self.append_final_report(report)?;

        if self.final_reports.len() >= self.report_log_limit {
            self.final_reports.remove(0);
        }
        self.final_reports.push(report.clone());
        Ok(())
    }

    pub fn transitions(&self) -> &[ExecutionTransitionAuditRecord] {
        &self.transitions
    }

    pub fn final_reports(&self) -> &[ExecutionReport] {
        &self.final_reports
    }

    pub fn write_failures(&self) -> usize {
        self.write_failures
    }

    fn validate_transition(
        &mut self,
        record: &ExecutionTransitionAuditRecord,
    ) -> Result<(), ExecutionAuditError> {
        if record.ts_ms <= 0 {
            self.write_failures = self.write_failures.saturating_add(1);
            return Err(ExecutionAuditError::InvalidValue {
                field: "ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if record.execution_id.trim().is_empty() {
            self.write_failures = self.write_failures.saturating_add(1);
            return Err(ExecutionAuditError::MissingField {
                field: "execution_id",
            });
        }
        if record.intent_id.trim().is_empty() {
            self.write_failures = self.write_failures.saturating_add(1);
            return Err(ExecutionAuditError::MissingField { field: "intent_id" });
        }
        if record.trigger.trim().is_empty() {
            self.write_failures = self.write_failures.saturating_add(1);
            return Err(ExecutionAuditError::MissingField { field: "trigger" });
        }
        if let Some(attempt_no) = record.attempt_no {
            if attempt_no == 0 {
                self.write_failures = self.write_failures.saturating_add(1);
                return Err(ExecutionAuditError::InvalidValue {
                    field: "attempt_no",
                    message: "must be > 0".to_string(),
                });
            }
        }
        Ok(())
    }

    fn append_transition(
        &mut self,
        record: &ExecutionTransitionAuditRecord,
    ) -> Result<(), ExecutionAuditError> {
        let Some(path) = self.journal_path.as_ref() else {
            return Ok(());
        };
        ensure_parent_dir_audit(path).inspect_err(|_| {
            self.write_failures = self.write_failures.saturating_add(1);
        })?;

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|err| {
                self.write_failures = self.write_failures.saturating_add(1);
                ExecutionAuditError::Io {
                    path: path.display().to_string(),
                    message: err.to_string(),
                }
            })?;

        let payload = serde_json::json!({
            "kind": "transition",
            "execution_id": record.execution_id,
            "intent_id": record.intent_id,
            "status_from": record.status_from.map(execution_status_as_str),
            "status_to": execution_status_as_str(record.status_to),
            "trigger": record.trigger,
            "attempt_no": record.attempt_no,
            "venue_order_id": record.venue_order_id,
            "idempotency_key": record.idempotency_key,
            "reject_reason_code": record.reject_reason_code.map(|value| value.as_str()),
            "ts_ms": record.ts_ms,
        });
        serde_json::to_writer(&mut file, &payload).map_err(|err| {
            self.write_failures = self.write_failures.saturating_add(1);
            ExecutionAuditError::Serialize(err.to_string())
        })?;
        file.write_all(b"\n").map_err(|err| {
            self.write_failures = self.write_failures.saturating_add(1);
            ExecutionAuditError::Io {
                path: path.display().to_string(),
                message: err.to_string(),
            }
        })?;
        Ok(())
    }

    fn append_final_report(&mut self, report: &ExecutionReport) -> Result<(), ExecutionAuditError> {
        let Some(path) = self.journal_path.as_ref() else {
            return Ok(());
        };
        ensure_parent_dir_audit(path).inspect_err(|_| {
            self.write_failures = self.write_failures.saturating_add(1);
        })?;

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|err| {
                self.write_failures = self.write_failures.saturating_add(1);
                ExecutionAuditError::Io {
                    path: path.display().to_string(),
                    message: err.to_string(),
                }
            })?;

        let payload = serde_json::json!({
            "kind": "final_report",
            "execution_id": report.execution_id,
            "intent_id": report.intent_id,
            "market_id": report.market_id,
            "signal_id": report.signal_id,
            "final_status": execution_status_as_str(report.final_status),
            "attempts_total": report.attempts_total,
            "submit_latency_ms": report.submit_latency_ms,
            "ack_latency_ms": report.ack_latency_ms,
            "fill_latency_ms": report.fill_latency_ms,
            "estimated_cost_bps": report.estimated_cost_bps,
            "realized_fee_usd": report.realized_fee_usd,
            "realized_slippage_bps": report.realized_slippage_bps,
            "fail_reason": report.fail_reason,
        });
        serde_json::to_writer(&mut file, &payload).map_err(|err| {
            self.write_failures = self.write_failures.saturating_add(1);
            ExecutionAuditError::Serialize(err.to_string())
        })?;
        file.write_all(b"\n").map_err(|err| {
            self.write_failures = self.write_failures.saturating_add(1);
            ExecutionAuditError::Io {
                path: path.display().to_string(),
                message: err.to_string(),
            }
        })?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ExecutionAttemptResult {
    Submitted,
    Rejected,
    Failed,
    Filled,
    Canceled,
    FailedRetryExhausted,
    Expired,
}

impl ExecutionAttemptResult {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Submitted => "submitted",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
            Self::Filled => "filled",
            Self::Canceled => "canceled",
            Self::FailedRetryExhausted => "failed_retry_exhausted",
            Self::Expired => "expired",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExecutionMetrics {
    requests_total: BTreeMap<String, u64>,
    attempts_total: BTreeMap<ExecutionAttemptResult, u64>,
    submit_latency_ms: Vec<i64>,
    fill_latency_ms: Vec<i64>,
    slippage_bps: Vec<i64>,
    expired_total: u64,
}

impl ExecutionMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe_submit_outcome(
        &mut self,
        intent: &ExecutionIntent,
        outcome: &SubmitIntentOutcome,
    ) {
        match outcome {
            SubmitIntentOutcome::Submitted { .. } => {
                self.record_request(intent.kind, ExecutionStatus::Submitted);
                self.record_attempt(ExecutionAttemptResult::Submitted);
            }
            SubmitIntentOutcome::Rejected { status, .. } => {
                self.record_request(intent.kind, *status);
                if *status == ExecutionStatus::Expired {
                    self.record_attempt(ExecutionAttemptResult::Expired);
                } else {
                    self.record_attempt(ExecutionAttemptResult::Rejected);
                }
            }
            SubmitIntentOutcome::Failed { .. } => {
                self.record_request(intent.kind, ExecutionStatus::Failed);
                self.record_attempt(ExecutionAttemptResult::Failed);
            }
            SubmitIntentOutcome::DuplicateInFlight { .. }
            | SubmitIntentOutcome::DuplicateFinal { .. } => {}
        }
    }

    pub fn observe_terminal_report(
        &mut self,
        intent_kind: ExecutionIntentKind,
        report: &ExecutionReport,
    ) {
        self.record_request(intent_kind, report.final_status);
        if report.submit_latency_ms >= 0 {
            self.submit_latency_ms.push(report.submit_latency_ms);
        }
        if let Some(fill_latency_ms) = report.fill_latency_ms {
            if fill_latency_ms >= 0 {
                self.fill_latency_ms.push(fill_latency_ms);
            }
        }
        self.slippage_bps.push(report.realized_slippage_bps);

        match report.final_status {
            ExecutionStatus::Filled => self.record_attempt(ExecutionAttemptResult::Filled),
            ExecutionStatus::Canceled => self.record_attempt(ExecutionAttemptResult::Canceled),
            ExecutionStatus::FailedRetryExhausted => {
                self.record_attempt(ExecutionAttemptResult::FailedRetryExhausted)
            }
            ExecutionStatus::Expired => self.record_attempt(ExecutionAttemptResult::Expired),
            ExecutionStatus::Failed => self.record_attempt(ExecutionAttemptResult::Failed),
            ExecutionStatus::Rejected => self.record_attempt(ExecutionAttemptResult::Rejected),
            _ => {}
        }
    }

    pub fn request_count(&self, intent_kind: ExecutionIntentKind, status: ExecutionStatus) -> u64 {
        let key = request_metric_key(intent_kind, status);
        self.requests_total.get(&key).copied().unwrap_or(0)
    }

    pub fn attempt_count(&self, result: ExecutionAttemptResult) -> u64 {
        self.attempts_total.get(&result).copied().unwrap_or(0)
    }

    pub fn expired_total(&self) -> u64 {
        self.expired_total
    }

    pub fn submit_latency_ms(&self) -> &[i64] {
        &self.submit_latency_ms
    }

    pub fn fill_latency_ms(&self) -> &[i64] {
        &self.fill_latency_ms
    }

    pub fn slippage_bps(&self) -> &[i64] {
        &self.slippage_bps
    }

    fn record_request(&mut self, intent_kind: ExecutionIntentKind, status: ExecutionStatus) {
        let key = request_metric_key(intent_kind, status);
        *self.requests_total.entry(key).or_insert(0) += 1;
        if status == ExecutionStatus::Expired {
            self.expired_total = self.expired_total.saturating_add(1);
        }
    }

    fn record_attempt(&mut self, result: ExecutionAttemptResult) {
        *self.attempts_total.entry(result).or_insert(0) += 1;
    }
}

fn request_metric_key(intent_kind: ExecutionIntentKind, status: ExecutionStatus) -> String {
    format!(
        "intent_kind={}:status={}",
        intent_kind.as_str(),
        execution_status_as_str(status)
    )
}

const EXECUTION_ALERT_FAILURE_LOG_LIMIT: usize = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionAlertKind {
    RetryExhausted,
    ExitFailedCritical,
    AuditDegraded,
    LatencyBreach,
}

impl ExecutionAlertKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::RetryExhausted => "execution_retry_exhausted",
            Self::ExitFailedCritical => "execution_exit_failed_critical",
            Self::AuditDegraded => "execution_audit_degraded",
            Self::LatencyBreach => "execution_latency_breach",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionAlert {
    pub ts_ms: i64,
    pub kind: ExecutionAlertKind,
    pub trigger: String,
    pub execution_id: Option<String>,
    pub intent_id: Option<String>,
    pub message: String,
}

pub trait ExecutionAlertNotifier {
    fn send_execution_alert(&mut self, alert: &ExecutionAlert) -> Result<(), String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionAlertDispatchError {
    InvalidValue {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for ExecutionAlertDispatchError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
        }
    }
}

impl std::error::Error for ExecutionAlertDispatchError {}

pub struct ExecutionAlertDispatcher<N: ExecutionAlertNotifier> {
    notifier: N,
    latency_breach_threshold_ms: i64,
    alert_failures: Vec<String>,
}

impl<N: ExecutionAlertNotifier> ExecutionAlertDispatcher<N> {
    pub fn new(
        notifier: N,
        latency_breach_threshold_ms: i64,
    ) -> Result<Self, ExecutionAlertDispatchError> {
        if latency_breach_threshold_ms <= 0 {
            return Err(ExecutionAlertDispatchError::InvalidValue {
                field: "latency_breach_threshold_ms",
                message: "must be > 0".to_string(),
            });
        }
        Ok(Self {
            notifier,
            latency_breach_threshold_ms,
            alert_failures: Vec::new(),
        })
    }

    pub fn notify_retry_exhausted(
        &mut self,
        intent: &ExecutionIntent,
        attempts_total: u32,
        now_ts_ms: i64,
    ) {
        let alert = ExecutionAlert {
            ts_ms: now_ts_ms,
            kind: ExecutionAlertKind::RetryExhausted,
            trigger: "retry_exhausted".to_string(),
            execution_id: Some(intent.execution_id.clone()),
            intent_id: Some(intent.intent_id.clone()),
            message: format!(
                "Retry exhausted for execution_id={} intent_id={} attempts_total={attempts_total}",
                intent.execution_id, intent.intent_id
            ),
        };
        self.dispatch(alert);
    }

    pub fn notify_exit_failed_critical(&mut self, intent: &ExecutionIntent, now_ts_ms: i64) {
        let alert = ExecutionAlert {
            ts_ms: now_ts_ms,
            kind: ExecutionAlertKind::ExitFailedCritical,
            trigger: "execution_exit_failed_critical".to_string(),
            execution_id: Some(intent.execution_id.clone()),
            intent_id: Some(intent.intent_id.clone()),
            message: format!(
                "Critical exit failure detected for execution_id={} intent_id={}",
                intent.execution_id, intent.intent_id
            ),
        };
        self.dispatch(alert);
    }

    pub fn notify_audit_degraded(&mut self, write_failures: usize, now_ts_ms: i64) {
        let alert = ExecutionAlert {
            ts_ms: now_ts_ms,
            kind: ExecutionAlertKind::AuditDegraded,
            trigger: "execution_audit_degraded".to_string(),
            execution_id: None,
            intent_id: None,
            message: format!("Execution audit writer degraded: write_failures={write_failures}"),
        };
        self.dispatch(alert);
    }

    pub fn notify_latency_breach(
        &mut self,
        intent: &ExecutionIntent,
        latency: &ExecutionLatencySnapshot,
        now_ts_ms: i64,
    ) {
        let threshold = self.latency_breach_threshold_ms;
        let submit_breach = latency.submit_latency_ms > threshold;
        let fill_breach = latency
            .fill_latency_ms
            .is_some_and(|value| value > threshold);
        if !submit_breach && !fill_breach {
            return;
        }

        let alert = ExecutionAlert {
            ts_ms: now_ts_ms,
            kind: ExecutionAlertKind::LatencyBreach,
            trigger: "execution_latency_breach".to_string(),
            execution_id: Some(intent.execution_id.clone()),
            intent_id: Some(intent.intent_id.clone()),
            message: format!(
                "Latency breach for execution_id={} intent_id={} submit_latency_ms={} fill_latency_ms={:?} threshold_ms={threshold}",
                intent.execution_id,
                intent.intent_id,
                latency.submit_latency_ms,
                latency.fill_latency_ms
            ),
        };
        self.dispatch(alert);
    }

    pub fn notifier(&self) -> &N {
        &self.notifier
    }

    pub fn alert_failures(&self) -> &[String] {
        &self.alert_failures
    }

    fn dispatch(&mut self, alert: ExecutionAlert) {
        if let Err(err) = self.notifier.send_execution_alert(&alert) {
            if self.alert_failures.len() >= EXECUTION_ALERT_FAILURE_LOG_LIMIT {
                self.alert_failures.remove(0);
            }
            self.alert_failures.push(format!(
                "ts={} kind={} trigger={} err={err}",
                alert.ts_ms,
                alert.kind.as_str(),
                alert.trigger
            ));
        }
    }
}

const EXECUTION_ENGINE_FAILURE_LOG_LIMIT: usize = 500;
const EXECUTION_ENGINE_FINAL_REPORT_LOG_LIMIT: usize = 10_000;
const EXECUTION_ENGINE_DEFAULT_INTENT_TTL_MS: i64 = 30_000;
const EXECUTION_ENGINE_POLL_LIMIT: usize = 1_024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TradingCycleExecutionEngineError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    IntentInlet(ExecutionIntentInletError),
    Orchestrator(ExecutionOrchestratorError),
    FillMonitor(FillMonitorError),
    Audit(ExecutionAuditError),
    Gateway(ExecutionGatewayError),
}

impl core::fmt::Display for TradingCycleExecutionEngineError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::IntentInlet(error) => write!(f, "intent inlet error: {error}"),
            Self::Orchestrator(error) => write!(f, "orchestrator error: {error}"),
            Self::FillMonitor(error) => write!(f, "fill monitor error: {error}"),
            Self::Audit(error) => write!(f, "audit error: {error}"),
            Self::Gateway(error) => write!(f, "gateway error: {error}"),
        }
    }
}

impl std::error::Error for TradingCycleExecutionEngineError {}

pub struct TradingCycleExecutionEngine<G: ExecutionGateway, N: ExecutionAlertNotifier> {
    intent_inlet: ExecutionIntentInlet,
    orchestrator: ExecutionOrchestrator<G>,
    fill_monitor: FillMonitor,
    audit_writer: ExecutionAuditWriter,
    metrics: ExecutionMetrics,
    alert_dispatcher: ExecutionAlertDispatcher<N>,
    intent_ttl_ms: i64,
    orchestrator_audit_cursor: usize,
    final_reports: Vec<ExecutionReport>,
    failures: Vec<String>,
}

impl<G: ExecutionGateway, N: ExecutionAlertNotifier> TradingCycleExecutionEngine<G, N> {
    pub fn new(
        config: &ExecutionConfig,
        venue_capabilities: OrderPlannerVenueCapabilities,
        state_store: ExecutionStateStore,
        gateway: G,
        alert_notifier: N,
        latency_breach_threshold_ms: i64,
    ) -> Result<Self, TradingCycleExecutionEngineError> {
        let alert_dispatcher =
            ExecutionAlertDispatcher::new(alert_notifier, latency_breach_threshold_ms).map_err(
                |error| TradingCycleExecutionEngineError::InvalidValue {
                    field: "latency_breach_threshold_ms",
                    message: error.to_string(),
                },
            )?;
        Ok(Self {
            intent_inlet: ExecutionIntentInlet,
            orchestrator: ExecutionOrchestrator::new(
                config,
                venue_capabilities,
                state_store,
                gateway,
            ),
            fill_monitor: FillMonitor::default(),
            audit_writer: ExecutionAuditWriter::new(),
            metrics: ExecutionMetrics::new(),
            alert_dispatcher,
            intent_ttl_ms: EXECUTION_ENGINE_DEFAULT_INTENT_TTL_MS,
            orchestrator_audit_cursor: 0,
            final_reports: Vec::new(),
            failures: Vec::new(),
        })
    }

    pub fn set_intent_ttl_ms(
        &mut self,
        intent_ttl_ms: i64,
    ) -> Result<(), TradingCycleExecutionEngineError> {
        if intent_ttl_ms <= 0 {
            return Err(TradingCycleExecutionEngineError::InvalidValue {
                field: "intent_ttl_ms",
                message: "must be > 0".to_string(),
            });
        }
        self.intent_ttl_ms = intent_ttl_ms;
        Ok(())
    }

    pub fn process_entry_request(
        &mut self,
        request: crate::trading_cycle::ExecutionRequest,
        now_ts_ms: i64,
    ) -> Result<(), TradingCycleExecutionEngineError> {
        let intent_id = request.intent_id.clone();
        let signal_id = request.signal_id.clone();
        let result = self.process_entry_request_inner(request, now_ts_ms);
        if let Err(error) = &result {
            self.push_failure(format!(
                "ts={} intent_id={} signal_id={} err={error}",
                now_ts_ms, intent_id, signal_id
            ));
        }
        result
    }

    pub fn final_reports(&self) -> &[ExecutionReport] {
        &self.final_reports
    }

    pub fn metrics(&self) -> &ExecutionMetrics {
        &self.metrics
    }

    pub fn audit_writer(&self) -> &ExecutionAuditWriter {
        &self.audit_writer
    }

    pub fn alert_failures(&self) -> &[String] {
        self.alert_dispatcher.alert_failures()
    }

    pub fn failures(&self) -> &[String] {
        &self.failures
    }

    fn process_entry_request_inner(
        &mut self,
        request: crate::trading_cycle::ExecutionRequest,
        now_ts_ms: i64,
    ) -> Result<(), TradingCycleExecutionEngineError> {
        validate_positive_ts_engine("now_ts_ms", now_ts_ms)?;
        let intent = self.build_entry_intent(&request, now_ts_ms)?;
        let outcome = self
            .orchestrator
            .submit_intent(&intent, now_ts_ms)
            .map_err(TradingCycleExecutionEngineError::Orchestrator)?;
        self.metrics.observe_submit_outcome(&intent, &outcome);
        self.flush_orchestrator_transitions()?;
        self.notify_audit_degraded_if_needed(now_ts_ms);

        match outcome {
            SubmitIntentOutcome::Submitted {
                venue_order_id,
                attempt_no,
                submitted_ts_ms,
                estimated_cost_bps,
                ..
            } => {
                let latency = self
                    .fill_monitor
                    .track_submitted_order(
                        &intent,
                        &venue_order_id,
                        attempt_no,
                        submitted_ts_ms,
                        estimated_cost_bps,
                    )
                    .map_err(TradingCycleExecutionEngineError::FillMonitor)?;
                self.alert_dispatcher
                    .notify_latency_breach(&intent, &latency, now_ts_ms);
                self.poll_order_until_terminal(&intent, &venue_order_id, now_ts_ms)?;
            }
            SubmitIntentOutcome::Rejected { status, .. } => {
                self.write_terminal_report(
                    &intent,
                    status,
                    0,
                    ExecutionLatencySnapshot::default(),
                    ExecutionCostSnapshot::default(),
                    None,
                    now_ts_ms,
                )?;
            }
            SubmitIntentOutcome::Failed { reason } => {
                self.write_terminal_report(
                    &intent,
                    ExecutionStatus::Failed,
                    1,
                    ExecutionLatencySnapshot::default(),
                    ExecutionCostSnapshot::default(),
                    Some(reason),
                    now_ts_ms,
                )?;
            }
            SubmitIntentOutcome::DuplicateInFlight { .. }
            | SubmitIntentOutcome::DuplicateFinal { .. } => {}
        }
        Ok(())
    }

    fn build_entry_intent(
        &self,
        request: &crate::trading_cycle::ExecutionRequest,
        now_ts_ms: i64,
    ) -> Result<ExecutionIntent, TradingCycleExecutionEngineError> {
        validate_required_non_empty_engine("intent_id", &request.intent_id)?;
        validate_required_non_empty_engine("market_id", &request.market_id)?;
        validate_required_non_empty_engine("signal_id", &request.signal_id)?;
        if !request.notional_usd.is_finite() || request.notional_usd <= 0.0 {
            return Err(TradingCycleExecutionEngineError::InvalidValue {
                field: "notional_usd",
                message: "must be finite and > 0".to_string(),
            });
        }
        let deadline_ts_ms = now_ts_ms.checked_add(self.intent_ttl_ms).ok_or_else(|| {
            TradingCycleExecutionEngineError::InvalidValue {
                field: "deadline_ts_ms",
                message: "overflow while computing deadline".to_string(),
            }
        })?;
        let base_intent = ExecutionIntent {
            execution_id: format!("exec-{}", request.intent_id.trim()),
            intent_id: request.intent_id.clone(),
            market_id: request.market_id.clone(),
            signal_id: request.signal_id.clone(),
            kind: ExecutionIntentKind::Entry,
            exit_trigger: None,
            notional_usd: request.notional_usd,
            created_ts_ms: now_ts_ms,
            deadline_ts_ms,
        };
        self.intent_inlet
            .build_entry_intent(base_intent, now_ts_ms)
            .map_err(TradingCycleExecutionEngineError::IntentInlet)
    }

    fn flush_orchestrator_transitions(&mut self) -> Result<(), TradingCycleExecutionEngineError> {
        let records: Vec<ExecutionTransitionAuditRecord> = self
            .orchestrator
            .transition_audit_records()
            .iter()
            .skip(self.orchestrator_audit_cursor)
            .cloned()
            .collect();
        for record in records {
            self.audit_writer
                .write_transition(&record)
                .map_err(TradingCycleExecutionEngineError::Audit)?;
            self.orchestrator_audit_cursor = self.orchestrator_audit_cursor.saturating_add(1);
        }
        Ok(())
    }

    fn poll_order_until_terminal(
        &mut self,
        intent: &ExecutionIntent,
        venue_order_id: &str,
        now_ts_ms: i64,
    ) -> Result<(), TradingCycleExecutionEngineError> {
        let mut polls = 0_usize;
        loop {
            if polls >= EXECUTION_ENGINE_POLL_LIMIT {
                return Err(TradingCycleExecutionEngineError::InvalidValue {
                    field: "polls",
                    message: "poll limit exceeded before terminal status".to_string(),
                });
            }
            polls = polls.saturating_add(1);
            let update = self
                .orchestrator
                .gateway_mut()
                .poll_order_update(venue_order_id, now_ts_ms)
                .map_err(TradingCycleExecutionEngineError::Gateway)?;
            let Some(update) = update else {
                break;
            };

            let transition = self
                .fill_monitor
                .apply_order_update(self.orchestrator.state_store_mut(), &update)
                .map_err(TradingCycleExecutionEngineError::FillMonitor)?;
            self.audit_writer
                .write_transition(&ExecutionTransitionAuditRecord {
                    execution_id: transition.execution_id.clone(),
                    intent_id: transition.intent_id.clone(),
                    status_from: Some(transition.status_from),
                    status_to: transition.status_to,
                    trigger: "gateway_order_update".to_string(),
                    attempt_no: Some(transition.attempt_no),
                    venue_order_id: Some(transition.venue_order_id.clone()),
                    idempotency_key: None,
                    reject_reason_code: None,
                    ts_ms: transition.update_ts_ms,
                })
                .map_err(TradingCycleExecutionEngineError::Audit)?;
            self.notify_audit_degraded_if_needed(update.ts_ms.max(now_ts_ms));
            self.alert_dispatcher.notify_latency_breach(
                intent,
                &transition.latency,
                update.ts_ms.max(now_ts_ms),
            );

            if transition.status_to.is_terminal() {
                let fail_reason = match &update.status {
                    GatewayOrderStatus::Rejected { reason } => {
                        let trimmed = reason.trim();
                        if trimmed.is_empty() {
                            None
                        } else {
                            Some(format!("venue_rejected: {trimmed}"))
                        }
                    }
                    _ => None,
                };
                self.write_terminal_report(
                    intent,
                    transition.status_to,
                    transition.attempt_no,
                    transition.latency,
                    transition.costs,
                    fail_reason,
                    update.ts_ms.max(now_ts_ms),
                )?;
                break;
            }
        }
        Ok(())
    }

    fn write_terminal_report(
        &mut self,
        intent: &ExecutionIntent,
        final_status: ExecutionStatus,
        attempts_total: u32,
        latency: ExecutionLatencySnapshot,
        costs: ExecutionCostSnapshot,
        fail_reason: Option<String>,
        now_ts_ms: i64,
    ) -> Result<(), TradingCycleExecutionEngineError> {
        let report = ExecutionReport::from_terminal_snapshot(
            intent,
            final_status,
            attempts_total,
            latency,
            costs,
            fail_reason,
        );
        self.audit_writer
            .write_final_report(&report)
            .map_err(TradingCycleExecutionEngineError::Audit)?;
        self.metrics.observe_terminal_report(intent.kind, &report);
        if self.final_reports.len() >= EXECUTION_ENGINE_FINAL_REPORT_LOG_LIMIT {
            self.final_reports.remove(0);
        }
        self.final_reports.push(report);
        self.notify_audit_degraded_if_needed(now_ts_ms);
        Ok(())
    }

    fn notify_audit_degraded_if_needed(&mut self, now_ts_ms: i64) {
        let write_failures = self.audit_writer.write_failures();
        if write_failures > 0 {
            self.alert_dispatcher
                .notify_audit_degraded(write_failures, now_ts_ms);
        }
    }

    fn push_failure(&mut self, entry: String) {
        if self.failures.len() >= EXECUTION_ENGINE_FAILURE_LOG_LIMIT {
            self.failures.remove(0);
        }
        self.failures.push(entry);
    }
}

impl<G: ExecutionGateway, N: ExecutionAlertNotifier> crate::trading_cycle::ExecutionPort
    for TradingCycleExecutionEngine<G, N>
{
    fn submit_pending(
        &mut self,
        request: crate::trading_cycle::ExecutionRequest,
        now_ts_ms: i64,
    ) -> Result<(), String> {
        self.process_entry_request(request, now_ts_ms)
            .map_err(|error| error.to_string())
    }
}

fn validate_required_non_empty_engine(
    field: &'static str,
    value: &str,
) -> Result<(), TradingCycleExecutionEngineError> {
    if value.trim().is_empty() {
        return Err(TradingCycleExecutionEngineError::MissingField { field });
    }
    Ok(())
}

fn validate_positive_ts_engine(
    field: &'static str,
    value: i64,
) -> Result<(), TradingCycleExecutionEngineError> {
    if value <= 0 {
        return Err(TradingCycleExecutionEngineError::InvalidValue {
            field,
            message: "must be > 0".to_string(),
        });
    }
    Ok(())
}

fn ensure_parent_dir_audit(path: &Path) -> Result<(), ExecutionAuditError> {
    if let Some(parent) = path.parent() {
        if parent.as_os_str().is_empty() {
            return Ok(());
        }
        std::fs::create_dir_all(parent).map_err(|err| ExecutionAuditError::Io {
            path: parent.display().to_string(),
            message: err.to_string(),
        })?;
    }
    Ok(())
}

fn validate_required_non_empty_cancel(
    field: &'static str,
    value: &str,
) -> Result<(), CancelCoordinatorError> {
    if value.trim().is_empty() {
        return Err(CancelCoordinatorError::MissingField { field });
    }
    Ok(())
}

fn validate_positive_ts_cancel(
    field: &'static str,
    value: i64,
) -> Result<(), CancelCoordinatorError> {
    if value <= 0 {
        return Err(CancelCoordinatorError::InvalidValue {
            field,
            message: "must be > 0".to_string(),
        });
    }
    Ok(())
}

fn validate_required_non_empty_fill(
    field: &'static str,
    value: &str,
) -> Result<(), FillMonitorError> {
    if value.trim().is_empty() {
        return Err(FillMonitorError::MissingField { field });
    }
    Ok(())
}

fn validate_positive_ts_fill(field: &'static str, value: i64) -> Result<(), FillMonitorError> {
    if value <= 0 {
        return Err(FillMonitorError::InvalidValue {
            field,
            message: "must be > 0".to_string(),
        });
    }
    Ok(())
}

fn checked_latency(
    start_ts_ms: i64,
    end_ts_ms: i64,
    end_field: &'static str,
    start_field: &'static str,
) -> Result<i64, FillMonitorError> {
    if end_ts_ms < start_ts_ms {
        return Err(FillMonitorError::InvalidValue {
            field: end_field,
            message: format!("must be >= {start_field}"),
        });
    }
    Ok(end_ts_ms - start_ts_ms)
}

fn validate_required_non_empty_state(
    field: &'static str,
    value: &str,
) -> Result<(), ExecutionStateStoreError> {
    if value.trim().is_empty() {
        return Err(ExecutionStateStoreError::MissingField { field });
    }
    Ok(())
}

fn validate_positive_ts_state(
    field: &'static str,
    value: i64,
) -> Result<(), ExecutionStateStoreError> {
    if value <= 0 {
        return Err(ExecutionStateStoreError::InvalidValue {
            field,
            message: "must be > 0".to_string(),
        });
    }
    Ok(())
}

fn ensure_parent_dir_state(path: &Path) -> Result<(), ExecutionStateStoreError> {
    if let Some(parent) = path.parent() {
        if parent.as_os_str().is_empty() {
            return Ok(());
        }
        std::fs::create_dir_all(parent).map_err(|err| ExecutionStateStoreError::Io {
            path: parent.display().to_string(),
            message: err.to_string(),
        })?;
    }
    Ok(())
}

fn execution_status_as_str(status: ExecutionStatus) -> &'static str {
    match status {
        ExecutionStatus::Received => "received",
        ExecutionStatus::Submitted => "submitted",
        ExecutionStatus::Acked => "acked",
        ExecutionStatus::PartiallyFilled => "partially_filled",
        ExecutionStatus::Filled => "filled",
        ExecutionStatus::CancelRequested => "cancel_requested",
        ExecutionStatus::Canceled => "canceled",
        ExecutionStatus::Rejected => "rejected",
        ExecutionStatus::Expired => "expired",
        ExecutionStatus::Failed => "failed",
        ExecutionStatus::FailedRetryExhausted => "failed_retry_exhausted",
        ExecutionStatus::Reconciling => "reconciling",
    }
}

fn parse_execution_status(value: &str) -> Option<ExecutionStatus> {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "received" => Some(ExecutionStatus::Received),
        "submitted" => Some(ExecutionStatus::Submitted),
        "acked" => Some(ExecutionStatus::Acked),
        "partially_filled" => Some(ExecutionStatus::PartiallyFilled),
        "filled" => Some(ExecutionStatus::Filled),
        "cancel_requested" => Some(ExecutionStatus::CancelRequested),
        "canceled" => Some(ExecutionStatus::Canceled),
        "rejected" => Some(ExecutionStatus::Rejected),
        "expired" => Some(ExecutionStatus::Expired),
        "failed" => Some(ExecutionStatus::Failed),
        "failed_retry_exhausted" => Some(ExecutionStatus::FailedRetryExhausted),
        "reconciling" => Some(ExecutionStatus::Reconciling),
        _ => None,
    }
}

fn is_valid_store_transition(from: ExecutionStatus, to: ExecutionStatus) -> bool {
    if from == to {
        return true;
    }
    if from.is_terminal() {
        return false;
    }
    !matches!(to, ExecutionStatus::Received)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionIntentValidationError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
    ExpiredIntent {
        now_ts_ms: i64,
        deadline_ts_ms: i64,
    },
}

impl core::fmt::Display for ExecutionIntentValidationError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::ExpiredIntent {
                now_ts_ms,
                deadline_ts_ms,
            } => write!(
                f,
                "intent is expired: now_ts_ms={now_ts_ms}, deadline_ts_ms={deadline_ts_ms}"
            ),
        }
    }
}

impl std::error::Error for ExecutionIntentValidationError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionReportValidationError {
    MissingField {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for ExecutionReportValidationError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField { field } => write!(f, "missing required field: {field}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
        }
    }
}

impl std::error::Error for ExecutionReportValidationError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionRejectReasonCode {
    InvalidIntent,
    IntentExpired,
    TakerOnlyNotPossible,
    SlippageGuardBlocked,
}

impl ExecutionRejectReasonCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::InvalidIntent => "INVALID_INTENT",
            Self::IntentExpired => "INTENT_EXPIRED",
            Self::TakerOnlyNotPossible => "TAKER_ONLY_NOT_POSSIBLE",
            Self::SlippageGuardBlocked => "SLIPPAGE_GUARD_BLOCKED",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionCostEstimate {
    pub estimated_slippage_bps: i64,
    pub estimated_fee_bps: i64,
    pub estimated_cost_bps: i64,
    pub cost_boundary_bps: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlippageGuardError {
    InvalidValue {
        field: &'static str,
        message: String,
    },
    CostBoundaryBreached {
        estimated_cost_bps: i64,
        cost_boundary_bps: i64,
    },
}

impl SlippageGuardError {
    pub fn reject_reason_code(&self) -> ExecutionRejectReasonCode {
        match self {
            Self::CostBoundaryBreached { .. } => ExecutionRejectReasonCode::SlippageGuardBlocked,
            Self::InvalidValue { .. } => ExecutionRejectReasonCode::InvalidIntent,
        }
    }
}

impl core::fmt::Display for SlippageGuardError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::CostBoundaryBreached {
                estimated_cost_bps,
                cost_boundary_bps,
            } => write!(
                f,
                "estimated_cost_bps exceeds boundary: estimated_cost_bps={estimated_cost_bps}, cost_boundary_bps={cost_boundary_bps}"
            ),
        }
    }
}

impl std::error::Error for SlippageGuardError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlippageGuard {
    max_slippage_bps: i64,
    fee_buffer_bps: i64,
}

impl SlippageGuard {
    pub fn new(config: &ExecutionConfig) -> Self {
        Self {
            max_slippage_bps: config.max_slippage_bps,
            fee_buffer_bps: config.estimated_fee_bps(),
        }
    }

    pub fn max_slippage_bps(&self) -> i64 {
        self.max_slippage_bps
    }

    pub fn check_before_submit(
        &self,
        estimated_slippage_bps: i64,
    ) -> Result<ExecutionCostEstimate, SlippageGuardError> {
        if self.max_slippage_bps <= 0 {
            return Err(SlippageGuardError::InvalidValue {
                field: "max_slippage_bps",
                message: "must be > 0".to_string(),
            });
        }
        if self.fee_buffer_bps < 0 {
            return Err(SlippageGuardError::InvalidValue {
                field: "fee_buffer_bps",
                message: "must be >= 0".to_string(),
            });
        }
        if !(0..=5_000).contains(&estimated_slippage_bps) {
            return Err(SlippageGuardError::InvalidValue {
                field: "estimated_slippage_bps",
                message: "must be in [0, 5000]".to_string(),
            });
        }

        let estimated_cost_bps = estimated_slippage_bps
            .checked_add(self.fee_buffer_bps)
            .ok_or_else(|| SlippageGuardError::InvalidValue {
                field: "estimated_cost_bps",
                message: "overflow while combining slippage and fee buffer".to_string(),
            })?;
        let cost_boundary_bps = self
            .max_slippage_bps
            .checked_add(self.fee_buffer_bps)
            .ok_or_else(|| SlippageGuardError::InvalidValue {
                field: "cost_boundary_bps",
                message: "overflow while combining max slippage and fee buffer".to_string(),
            })?;

        if estimated_cost_bps > cost_boundary_bps {
            return Err(SlippageGuardError::CostBoundaryBreached {
                estimated_cost_bps,
                cost_boundary_bps,
            });
        }

        Ok(ExecutionCostEstimate {
            estimated_slippage_bps,
            estimated_fee_bps: self.fee_buffer_bps,
            estimated_cost_bps,
            cost_boundary_bps,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FreshnessGuardError {
    InvalidValue {
        field: &'static str,
        message: String,
    },
    IntentExpired {
        now_ts_ms: i64,
        deadline_ts_ms: i64,
    },
}

impl FreshnessGuardError {
    pub fn reject_reason_code(&self) -> ExecutionRejectReasonCode {
        match self {
            Self::IntentExpired { .. } => ExecutionRejectReasonCode::IntentExpired,
            Self::InvalidValue { .. } => ExecutionRejectReasonCode::InvalidIntent,
        }
    }
}

impl core::fmt::Display for FreshnessGuardError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::IntentExpired {
                now_ts_ms,
                deadline_ts_ms,
            } => write!(
                f,
                "intent is expired: now_ts_ms={now_ts_ms}, deadline_ts_ms={deadline_ts_ms}"
            ),
        }
    }
}

impl std::error::Error for FreshnessGuardError {}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FreshnessGuard;

impl FreshnessGuard {
    pub fn check_deadline(
        &self,
        intent: &ExecutionIntent,
        now_ts_ms: i64,
    ) -> Result<(), FreshnessGuardError> {
        if now_ts_ms <= 0 {
            return Err(FreshnessGuardError::InvalidValue {
                field: "now_ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if intent.deadline_ts_ms <= 0 {
            return Err(FreshnessGuardError::InvalidValue {
                field: "deadline_ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if now_ts_ms > intent.deadline_ts_ms {
            return Err(FreshnessGuardError::IntentExpired {
                now_ts_ms,
                deadline_ts_ms: intent.deadline_ts_ms,
            });
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionIntentValidator;

impl ExecutionIntentValidator {
    pub fn validate(
        &self,
        intent: &ExecutionIntent,
        now_ts_ms: i64,
    ) -> Result<(), ExecutionIntentValidationError> {
        validate_required_non_empty("execution_id", &intent.execution_id)?;
        validate_required_non_empty("intent_id", &intent.intent_id)?;
        validate_required_non_empty("market_id", &intent.market_id)?;
        validate_required_non_empty("signal_id", &intent.signal_id)?;

        if !intent.notional_usd.is_finite() || intent.notional_usd <= 0.0 {
            return Err(ExecutionIntentValidationError::InvalidValue {
                field: "notional_usd",
                message: "must be finite and > 0".to_string(),
            });
        }
        if intent.created_ts_ms <= 0 {
            return Err(ExecutionIntentValidationError::InvalidValue {
                field: "created_ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if intent.deadline_ts_ms <= 0 {
            return Err(ExecutionIntentValidationError::InvalidValue {
                field: "deadline_ts_ms",
                message: "must be > 0".to_string(),
            });
        }
        if intent.deadline_ts_ms <= intent.created_ts_ms {
            return Err(ExecutionIntentValidationError::InvalidValue {
                field: "deadline_ts_ms",
                message: "must be > created_ts_ms".to_string(),
            });
        }
        if now_ts_ms > intent.deadline_ts_ms {
            return Err(ExecutionIntentValidationError::ExpiredIntent {
                now_ts_ms,
                deadline_ts_ms: intent.deadline_ts_ms,
            });
        }
        match intent.kind {
            ExecutionIntentKind::Entry if intent.exit_trigger.is_some() => {
                Err(ExecutionIntentValidationError::InvalidValue {
                    field: "exit_trigger",
                    message: "must be None for entry intent".to_string(),
                })
            }
            ExecutionIntentKind::Exit if intent.exit_trigger.is_none() => {
                Err(ExecutionIntentValidationError::MissingField {
                    field: "exit_trigger",
                })
            }
            _ => Ok(()),
        }
    }

    pub fn reject_reason_code(error: &ExecutionIntentValidationError) -> ExecutionRejectReasonCode {
        match error {
            ExecutionIntentValidationError::ExpiredIntent { .. } => {
                ExecutionRejectReasonCode::IntentExpired
            }
            ExecutionIntentValidationError::MissingField { .. }
            | ExecutionIntentValidationError::InvalidValue { .. } => {
                ExecutionRejectReasonCode::InvalidIntent
            }
        }
    }
}

impl ExecutionReport {
    pub fn validate(&self) -> Result<(), ExecutionReportValidationError> {
        validate_required_non_empty("execution_id", &self.execution_id).map_err(into_report_err)?;
        validate_required_non_empty("intent_id", &self.intent_id).map_err(into_report_err)?;
        validate_required_non_empty("market_id", &self.market_id).map_err(into_report_err)?;
        validate_required_non_empty("signal_id", &self.signal_id).map_err(into_report_err)?;

        if !self.final_status.is_terminal() {
            return Err(ExecutionReportValidationError::InvalidValue {
                field: "final_status",
                message: "must be terminal".to_string(),
            });
        }
        if self.submit_latency_ms < 0 {
            return Err(ExecutionReportValidationError::InvalidValue {
                field: "submit_latency_ms",
                message: "must be >= 0".to_string(),
            });
        }
        if let Some(value) = self.ack_latency_ms {
            if value < 0 {
                return Err(ExecutionReportValidationError::InvalidValue {
                    field: "ack_latency_ms",
                    message: "must be >= 0".to_string(),
                });
            }
        }
        if let Some(value) = self.fill_latency_ms {
            if value < 0 {
                return Err(ExecutionReportValidationError::InvalidValue {
                    field: "fill_latency_ms",
                    message: "must be >= 0".to_string(),
                });
            }
        }
        if self.estimated_cost_bps < 0 {
            return Err(ExecutionReportValidationError::InvalidValue {
                field: "estimated_cost_bps",
                message: "must be >= 0".to_string(),
            });
        }
        if !self.realized_fee_usd.is_finite() || self.realized_fee_usd < 0.0 {
            return Err(ExecutionReportValidationError::InvalidValue {
                field: "realized_fee_usd",
                message: "must be finite and >= 0".to_string(),
            });
        }
        if !(-5_000..=5_000).contains(&self.realized_slippage_bps) {
            return Err(ExecutionReportValidationError::InvalidValue {
                field: "realized_slippage_bps",
                message: "must be in [-5000, 5000]".to_string(),
            });
        }

        if matches!(
            self.final_status,
            ExecutionStatus::Failed | ExecutionStatus::FailedRetryExhausted
        ) && self
            .fail_reason
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
        {
            return Err(ExecutionReportValidationError::MissingField {
                field: "fail_reason",
            });
        }

        if matches!(self.final_status, ExecutionStatus::Filled) && self.fail_reason.is_some() {
            return Err(ExecutionReportValidationError::InvalidValue {
                field: "fail_reason",
                message: "must be None for filled status".to_string(),
            });
        }

        Ok(())
    }
}

fn into_report_err(error: ExecutionIntentValidationError) -> ExecutionReportValidationError {
    match error {
        ExecutionIntentValidationError::MissingField { field } => {
            ExecutionReportValidationError::MissingField { field }
        }
        ExecutionIntentValidationError::InvalidValue { field, message } => {
            ExecutionReportValidationError::InvalidValue { field, message }
        }
        ExecutionIntentValidationError::ExpiredIntent { .. } => {
            ExecutionReportValidationError::InvalidValue {
                field: "timestamps",
                message: "report timestamp relation is invalid".to_string(),
            }
        }
    }
}

fn validate_required_non_empty(
    field: &'static str,
    value: &str,
) -> Result<(), ExecutionIntentValidationError> {
    if value.trim().is_empty() {
        return Err(ExecutionIntentValidationError::MissingField { field });
    }
    Ok(())
}

fn string_env(name: &'static str, default: &str) -> Result<String, ExecutionConfigError> {
    match std::env::var(name) {
        Ok(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                return Err(ExecutionConfigError::ParseEnv { field: name, value });
            }
            Ok(trimmed.to_string())
        }
        Err(std::env::VarError::NotPresent) => Ok(default.to_string()),
        Err(std::env::VarError::NotUnicode(value)) => Err(ExecutionConfigError::ParseEnv {
            field: name,
            value: value.to_string_lossy().to_string(),
        }),
    }
}

fn i64_env(name: &'static str, default: i64) -> Result<i64, ExecutionConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<i64>()
            .map_err(|_| ExecutionConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(value)) => Err(ExecutionConfigError::ParseEnv {
            field: name,
            value: value.to_string_lossy().to_string(),
        }),
    }
}

fn u64_env(name: &'static str, default: u64) -> Result<u64, ExecutionConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<u64>()
            .map_err(|_| ExecutionConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(value)) => Err(ExecutionConfigError::ParseEnv {
            field: name,
            value: value.to_string_lossy().to_string(),
        }),
    }
}

fn u8_env(name: &'static str, default: u8) -> Result<u8, ExecutionConfigError> {
    match std::env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<u8>()
            .map_err(|_| ExecutionConfigError::ParseEnv { field: name, value }),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(value)) => Err(ExecutionConfigError::ParseEnv {
            field: name,
            value: value.to_string_lossy().to_string(),
        }),
    }
}

fn bool_env(name: &'static str, default: bool) -> Result<bool, ExecutionConfigError> {
    match std::env::var(name) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(ExecutionConfigError::ParseEnv { field: name, value }),
        },
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(value)) => Err(ExecutionConfigError::ParseEnv {
            field: name,
            value: value.to_string_lossy().to_string(),
        }),
    }
}

fn backend_env(
    name: &'static str,
    default: ExecutionBackend,
) -> Result<ExecutionBackend, ExecutionConfigError> {
    match std::env::var(name) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "paper" => Ok(ExecutionBackend::Paper),
            "polymarket" => Ok(ExecutionBackend::Polymarket),
            _ => Err(ExecutionConfigError::ParseEnv { field: name, value }),
        },
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(value)) => Err(ExecutionConfigError::ParseEnv {
            field: name,
            value: value.to_string_lossy().to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry_intent() -> ExecutionIntent {
        ExecutionIntent {
            execution_id: "exec-1".to_string(),
            intent_id: "intent-1".to_string(),
            market_id: "btc-5m".to_string(),
            signal_id: "signal-1".to_string(),
            kind: ExecutionIntentKind::Entry,
            exit_trigger: None,
            notional_usd: 25.0,
            created_ts_ms: 1_000,
            deadline_ts_ms: 2_000,
        }
    }

    fn filled_report() -> ExecutionReport {
        ExecutionReport {
            execution_id: "exec-1".to_string(),
            intent_id: "intent-1".to_string(),
            market_id: "btc-5m".to_string(),
            signal_id: "signal-1".to_string(),
            final_status: ExecutionStatus::Filled,
            attempts_total: 1,
            submit_latency_ms: 15,
            ack_latency_ms: Some(30),
            fill_latency_ms: Some(120),
            estimated_cost_bps: 28,
            realized_fee_usd: 0.12,
            realized_slippage_bps: 6,
            fail_reason: None,
        }
    }

    fn transition_record(status_to: ExecutionStatus) -> ExecutionTransitionAuditRecord {
        ExecutionTransitionAuditRecord {
            execution_id: "exec-1".to_string(),
            intent_id: "intent-1".to_string(),
            status_from: Some(ExecutionStatus::Received),
            status_to,
            trigger: "test_trigger".to_string(),
            attempt_no: Some(1),
            venue_order_id: Some("venue-1".to_string()),
            idempotency_key: Some("exec:exec-1:intent:intent-1".to_string()),
            reject_reason_code: None,
            ts_ms: 1_500,
        }
    }

    fn state_store_journal_path(label: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!("trading-bot-execution-state-{label}-{nonce}.jsonl"))
    }

    #[test]
    fn default_config_is_valid() {
        let cfg = ExecutionConfig::default();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.backend, ExecutionBackend::Paper);
        assert!(!cfg.allows_live_venue_calls());
    }

    #[test]
    fn rejects_non_taker_mode() {
        let mut cfg = ExecutionConfig::default();
        cfg.taker_only = false;
        assert!(matches!(
            cfg.validate(),
            Err(ExecutionConfigError::InvalidValue {
                field: "taker_only",
                ..
            })
        ));
    }

    #[test]
    fn rejects_fill_timeout_not_above_ack_timeout() {
        let mut cfg = ExecutionConfig::default();
        cfg.fill_timeout_ms = cfg.ack_timeout_ms;
        assert!(matches!(
            cfg.validate(),
            Err(ExecutionConfigError::InvalidValue {
                field: "fill_timeout_ms",
                ..
            })
        ));
    }

    #[test]
    fn rejects_invalid_retry_backoff_bounds() {
        let mut cfg = ExecutionConfig::default();
        cfg.retry_backoff_ms = cfg.fill_timeout_ms.saturating_add(1);
        assert!(matches!(
            cfg.validate(),
            Err(ExecutionConfigError::InvalidValue {
                field: "retry_backoff_ms",
                ..
            })
        ));
    }

    #[test]
    fn rejects_retry_limit_above_bound() {
        let mut cfg = ExecutionConfig::default();
        cfg.max_submit_retries = 11;
        assert!(matches!(
            cfg.validate(),
            Err(ExecutionConfigError::InvalidValue {
                field: "max_submit_retries",
                ..
            })
        ));
    }

    #[test]
    fn retry_controller_schedules_next_attempt_until_limit() {
        let cfg = ExecutionConfig::default();
        let retry = RetryController::new(&cfg);
        let decision_first = retry
            .decide_after_submit_failure(1, 2_000)
            .expect("retry decision for attempt 1");
        assert_eq!(
            decision_first,
            RetryDecision::RetryScheduled {
                next_attempt_no: 2,
                retry_at_ts_ms: 2_000 + cfg.retry_backoff_ms as i64,
            }
        );

        let decision_second = retry
            .decide_after_submit_failure(2, 2_100)
            .expect("retry decision for attempt 2");
        assert_eq!(
            decision_second,
            RetryDecision::RetryScheduled {
                next_attempt_no: 3,
                retry_at_ts_ms: 2_100 + cfg.retry_backoff_ms as i64,
            }
        );
    }

    #[test]
    fn retry_controller_returns_failed_retry_exhausted_when_limit_reached() {
        let cfg = ExecutionConfig::default();
        let retry = RetryController::new(&cfg);
        let decision = retry
            .decide_after_submit_failure(3, 2_200)
            .expect("exhausted retry decision");
        assert_eq!(
            decision,
            RetryDecision::Exhausted {
                final_status: ExecutionStatus::FailedRetryExhausted,
                fail_reason: "retry exhausted".to_string(),
            }
        );
    }

    #[test]
    fn rejects_invalid_slippage_bound() {
        let mut cfg = ExecutionConfig::default();
        cfg.max_slippage_bps = 0;
        assert!(matches!(
            cfg.validate(),
            Err(ExecutionConfigError::InvalidValue {
                field: "max_slippage_bps",
                ..
            })
        ));
    }

    #[test]
    fn rejects_invalid_fee_model_value() {
        let mut cfg = ExecutionConfig::default();
        cfg.fee_model = FeeModel::FixedBps(-1);
        assert!(matches!(
            cfg.validate(),
            Err(ExecutionConfigError::InvalidValue {
                field: "fee_model",
                ..
            })
        ));
    }

    #[test]
    fn rejects_live_backend_without_explicit_gate() {
        let mut cfg = ExecutionConfig::default();
        cfg.backend = ExecutionBackend::Polymarket;
        cfg.live_mode_enabled = false;
        assert!(matches!(
            cfg.validate(),
            Err(ExecutionConfigError::InvalidValue {
                field: "live_mode_enabled",
                ..
            })
        ));
    }

    #[test]
    fn allows_live_backend_with_explicit_gate() {
        let mut cfg = ExecutionConfig::default();
        cfg.backend = ExecutionBackend::Polymarket;
        cfg.live_mode_enabled = true;
        assert!(cfg.validate().is_ok());
        assert!(cfg.allows_live_venue_calls());
    }

    #[test]
    fn estimated_fee_bps_uses_fee_model() {
        let mut cfg = ExecutionConfig::default();
        cfg.fee_model = FeeModel::FixedBps(31);
        assert_eq!(cfg.estimated_fee_bps(), 31);
    }

    #[test]
    fn execution_status_terminal_detection_is_correct() {
        assert!(ExecutionStatus::Filled.is_terminal());
        assert!(ExecutionStatus::FailedRetryExhausted.is_terminal());
        assert!(!ExecutionStatus::Submitted.is_terminal());
        assert!(!ExecutionStatus::Reconciling.is_terminal());
    }

    #[test]
    fn intent_validator_accepts_valid_entry_intent() {
        let validator = ExecutionIntentValidator;
        assert!(validator.validate(&entry_intent(), 1_500).is_ok());
    }

    #[test]
    fn intent_validator_rejects_missing_required_field() {
        let mut intent = entry_intent();
        intent.market_id.clear();
        let validator = ExecutionIntentValidator;
        assert!(matches!(
            validator.validate(&intent, 1_500),
            Err(ExecutionIntentValidationError::MissingField { field: "market_id" })
        ));
    }

    #[test]
    fn intent_validator_rejects_invalid_notional() {
        let mut intent = entry_intent();
        intent.notional_usd = 0.0;
        let validator = ExecutionIntentValidator;
        assert!(matches!(
            validator.validate(&intent, 1_500),
            Err(ExecutionIntentValidationError::InvalidValue {
                field: "notional_usd",
                ..
            })
        ));
    }

    #[test]
    fn intent_validator_rejects_expired_and_maps_reason_code() {
        let intent = entry_intent();
        let validator = ExecutionIntentValidator;
        let err = validator
            .validate(&intent, 2_100)
            .expect_err("expected expired error");
        assert_eq!(
            ExecutionIntentValidator::reject_reason_code(&err),
            ExecutionRejectReasonCode::IntentExpired
        );
    }

    #[test]
    fn integration_intent_priority_queue_processes_exit_before_entry_in_mixed_queue() {
        let mut queue = IntentPriorityQueue::default();
        let mut entry_1 = entry_intent();
        entry_1.intent_id = "entry-1".to_string();
        entry_1.kind = ExecutionIntentKind::Entry;
        entry_1.exit_trigger = None;

        let mut exit_1 = entry_intent();
        exit_1.intent_id = "exit-1".to_string();
        exit_1.kind = ExecutionIntentKind::Exit;
        exit_1.exit_trigger = Some(ExecutionExitTrigger::RiskStop);

        let mut entry_2 = entry_intent();
        entry_2.intent_id = "entry-2".to_string();
        entry_2.kind = ExecutionIntentKind::Entry;
        entry_2.exit_trigger = None;

        let mut exit_2 = entry_intent();
        exit_2.intent_id = "exit-2".to_string();
        exit_2.kind = ExecutionIntentKind::Exit;
        exit_2.exit_trigger = Some(ExecutionExitTrigger::SignalFlip);

        queue.enqueue(entry_1).expect("enqueue entry 1");
        queue.enqueue(exit_1).expect("enqueue exit 1");
        queue.enqueue(entry_2).expect("enqueue entry 2");
        queue.enqueue(exit_2).expect("enqueue exit 2");
        assert_eq!(queue.exit_len(), 2);
        assert_eq!(queue.entry_len(), 2);
        assert_eq!(queue.len(), 4);

        let first = queue.dequeue_next().expect("first intent");
        let second = queue.dequeue_next().expect("second intent");
        let third = queue.dequeue_next().expect("third intent");
        let fourth = queue.dequeue_next().expect("fourth intent");
        assert_eq!(first.intent_id, "exit-1");
        assert_eq!(first.kind, ExecutionIntentKind::Exit);
        assert_eq!(second.intent_id, "exit-2");
        assert_eq!(second.kind, ExecutionIntentKind::Exit);
        assert_eq!(third.intent_id, "entry-1");
        assert_eq!(third.kind, ExecutionIntentKind::Entry);
        assert_eq!(fourth.intent_id, "entry-2");
        assert_eq!(fourth.kind, ExecutionIntentKind::Entry);
        assert!(queue.is_empty());
    }

    #[test]
    fn integration_execution_intent_inlet_maps_time_stop_trigger() {
        let inlet = ExecutionIntentInlet;
        let mut base = entry_intent();
        base.intent_id = "exit-time-stop-1".to_string();
        let exit_intent = inlet
            .build_exit_intent_from_source(base, ExecutionExitTriggerSource::TimeStop30s, 1_500)
            .expect("build time-stop exit intent");
        assert_eq!(exit_intent.kind, ExecutionIntentKind::Exit);
        assert_eq!(
            exit_intent.exit_trigger,
            Some(ExecutionExitTrigger::TimeStop30s)
        );
    }

    #[test]
    fn integration_execution_intent_inlet_maps_risk_stop_trigger() {
        let inlet = ExecutionIntentInlet;
        let mut base = entry_intent();
        base.intent_id = "exit-risk-stop-1".to_string();
        let exit_intent = inlet
            .build_exit_intent_from_source(base, ExecutionExitTriggerSource::RiskStop, 1_500)
            .expect("build risk-stop exit intent");
        assert_eq!(exit_intent.kind, ExecutionIntentKind::Exit);
        assert_eq!(
            exit_intent.exit_trigger,
            Some(ExecutionExitTrigger::RiskStop)
        );
    }

    #[test]
    fn integration_execution_intent_inlet_maps_signal_flip_trigger() {
        let inlet = ExecutionIntentInlet;
        let mut base = entry_intent();
        base.intent_id = "exit-signal-flip-1".to_string();
        let exit_intent = inlet
            .build_exit_intent_from_source(base, ExecutionExitTriggerSource::SignalFlip, 1_500)
            .expect("build signal-flip exit intent");
        assert_eq!(exit_intent.kind, ExecutionIntentKind::Exit);
        assert_eq!(
            exit_intent.exit_trigger,
            Some(ExecutionExitTrigger::SignalFlip)
        );
    }

    #[test]
    fn integration_risk_feedback_adapter_blocks_and_unblocks_entries_via_risk_guard() {
        use crate::risk::{
            AccountSnapshot, DecisionKind, OrderIntent, ReasonCode, RiskConfig, RiskEngine,
        };

        let mut risk_engine = RiskEngine::new(RiskConfig::default(), 1_000).expect("risk engine");
        let snapshot = AccountSnapshot {
            equity_usd: 1_000.0,
            day_start_equity_usd: 1_000.0,
            open_exposure_usd: 0.0,
        };
        let order_intent = OrderIntent {
            intent_id: "risk-entry-1".to_string(),
            market_id: "btc-5m".to_string(),
            signal_id: "signal-risk-1".to_string(),
            estimated_loss_usd: 1.0,
            notional_usd: 10.0,
        };

        let mut adapter = RiskFeedbackAdapter::default();
        let allowed = risk_engine.evaluate_pre_trade(&order_intent, &snapshot, 1_001);
        assert_eq!(allowed.decision, DecisionKind::Allow);
        assert_eq!(allowed.reason_code, None);
        assert!(!risk_engine.external_guard_blocked());
        assert!(!adapter.critical_exit_block_active());

        let block_signal = adapter
            .on_terminal_status(
                ExecutionIntentKind::Exit,
                ExecutionStatus::FailedRetryExhausted,
                &mut risk_engine,
            )
            .expect("critical exit signal");
        assert_eq!(
            block_signal,
            RiskFeedbackSignal::ExecutionExitFailedCritical
        );
        assert_eq!(block_signal.as_str(), "execution_exit_failed_critical");
        assert!(risk_engine.external_guard_blocked());
        assert!(adapter.critical_exit_block_active());

        let blocked = risk_engine.evaluate_pre_trade(&order_intent, &snapshot, 1_002);
        assert_eq!(blocked.decision, DecisionKind::Reject);
        assert_eq!(blocked.reason_code, Some(ReasonCode::ExternalGuardBlocked));

        let unblock_signal = adapter
            .clear_critical_exit_block(&mut risk_engine)
            .expect("recover signal");
        assert_eq!(unblock_signal, RiskFeedbackSignal::ExecutionExitRecovered);
        assert_eq!(unblock_signal.as_str(), "execution_exit_recovered");
        assert!(!risk_engine.external_guard_blocked());
        assert!(!adapter.critical_exit_block_active());

        let allowed_again = risk_engine.evaluate_pre_trade(&order_intent, &snapshot, 1_003);
        assert_eq!(allowed_again.decision, DecisionKind::Allow);
        assert_eq!(allowed_again.reason_code, None);
    }

    #[test]
    fn integration_recovery_reconciler_restart_flow_avoids_duplicate_submit() {
        use crate::risk::{RiskConfig, RiskEngine};

        let path = state_store_journal_path("recovery-reconcile");
        let cfg = ExecutionConfig::default();
        let intent = entry_intent();

        let mut gateway =
            PaperExecutionGateway::new(PaperExecutionGatewayConfig::default()).expect("gateway");
        let (venue_order_id, submit_result) = gateway
            .submit_taker_order(&intent, 1, 1_500, "recovery-intent-1")
            .expect("submit order");

        {
            let mut store =
                ExecutionStateStore::from_journal_path(&path).expect("create persisted store");
            let reserve = store
                .reserve_intent(&intent, 1_500)
                .expect("reserve submitted intent");
            assert_eq!(reserve, ReserveIntentResult::Accepted);
            store
                .update_status(
                    &intent.intent_id,
                    ExecutionStatus::Submitted,
                    submit_result.submitted_ts_ms,
                    None,
                )
                .expect("mark submitted");
        }

        let mut recovered_store =
            ExecutionStateStore::from_journal_path(&path).expect("reload persisted store");
        assert_eq!(
            recovered_store.status_by_intent(&intent.intent_id),
            Some(ExecutionStatus::Submitted)
        );

        let mut risk_engine = RiskEngine::new(RiskConfig::default(), 1_000).expect("risk engine");
        let reconciler = RecoveryReconciler;
        let summary = reconciler
            .reconcile_on_startup(
                &mut recovered_store,
                &mut gateway,
                &mut risk_engine,
                &[RecoveryTrackedOrder {
                    execution_id: intent.execution_id.clone(),
                    intent_id: intent.intent_id.clone(),
                    venue_order_id: venue_order_id.clone(),
                    last_known_status: ExecutionStatus::Submitted,
                }],
                1_600,
            )
            .expect("reconcile on startup");
        assert_eq!(
            summary,
            RecoveryAuditSummary {
                total_orders: 1,
                resolved_orders: 1,
                failed_orders: 0,
                entry_blocked: false,
            }
        );
        assert!(!risk_engine.external_guard_blocked());
        assert_eq!(
            recovered_store.final_status_by_intent(&intent.intent_id),
            Some(ExecutionStatus::Filled)
        );

        let mut orchestrator = ExecutionOrchestrator::new(
            &cfg,
            OrderPlannerVenueCapabilities::default(),
            recovered_store,
            SpyExecutionGateway::default(),
        );
        let duplicate = orchestrator
            .submit_intent(&intent, 1_700)
            .expect("submit after restart+reconcile");
        assert_eq!(
            duplicate,
            SubmitIntentOutcome::DuplicateFinal {
                status: ExecutionStatus::Filled
            }
        );
        assert_eq!(orchestrator.gateway().submit_calls, 0);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn freshness_guard_accepts_intent_within_deadline() {
        let intent = entry_intent();
        let guard = FreshnessGuard;
        assert!(guard.check_deadline(&intent, 1_500).is_ok());
    }

    #[test]
    fn freshness_guard_rejects_expired_intent() {
        let intent = entry_intent();
        let guard = FreshnessGuard;
        let err = guard
            .check_deadline(&intent, 2_100)
            .expect_err("must reject expired intent");
        assert!(matches!(
            err,
            FreshnessGuardError::IntentExpired {
                now_ts_ms: 2_100,
                deadline_ts_ms: 2_000
            }
        ));
        assert_eq!(
            err.reject_reason_code(),
            ExecutionRejectReasonCode::IntentExpired
        );
    }

    #[test]
    fn slippage_guard_allows_when_estimated_cost_is_within_boundary() {
        let cfg = ExecutionConfig::default();
        let guard = SlippageGuard::new(&cfg);
        let estimate = guard
            .check_before_submit(cfg.max_slippage_bps.saturating_sub(5))
            .expect("must allow within boundary");

        assert_eq!(estimate.estimated_slippage_bps, cfg.max_slippage_bps - 5);
        assert_eq!(estimate.estimated_fee_bps, cfg.estimated_fee_bps());
        assert_eq!(
            estimate.estimated_cost_bps,
            (cfg.max_slippage_bps - 5) + cfg.estimated_fee_bps()
        );
        assert_eq!(
            estimate.cost_boundary_bps,
            cfg.max_slippage_bps + cfg.estimated_fee_bps()
        );
    }

    #[test]
    fn slippage_guard_rejects_when_estimated_cost_exceeds_boundary() {
        let cfg = ExecutionConfig::default();
        let guard = SlippageGuard::new(&cfg);
        let err = guard
            .check_before_submit(cfg.max_slippage_bps.saturating_add(1))
            .expect_err("must reject when boundary is breached");

        assert_eq!(
            err.reject_reason_code(),
            ExecutionRejectReasonCode::SlippageGuardBlocked
        );
        assert!(matches!(
            err,
            SlippageGuardError::CostBoundaryBreached {
                estimated_cost_bps,
                cost_boundary_bps,
            } if estimated_cost_bps > cost_boundary_bps
        ));
    }

    #[test]
    fn intent_validator_requires_exit_trigger_for_exit_intent() {
        let mut intent = entry_intent();
        intent.kind = ExecutionIntentKind::Exit;
        let validator = ExecutionIntentValidator;
        assert!(matches!(
            validator.validate(&intent, 1_500),
            Err(ExecutionIntentValidationError::MissingField {
                field: "exit_trigger"
            })
        ));
    }

    #[test]
    fn intent_validator_rejects_exit_trigger_for_entry_intent() {
        let mut intent = entry_intent();
        intent.exit_trigger = Some(ExecutionExitTrigger::RiskStop);
        let validator = ExecutionIntentValidator;
        assert!(matches!(
            validator.validate(&intent, 1_500),
            Err(ExecutionIntentValidationError::InvalidValue {
                field: "exit_trigger",
                ..
            })
        ));
    }

    #[test]
    fn order_planner_builds_taker_only_ioc_order() {
        let cfg = ExecutionConfig::default();
        let planner = OrderPlanner::new(&cfg, OrderPlannerVenueCapabilities::default());
        let order = planner
            .build_taker_order(&entry_intent(), 1_500)
            .expect("planned order");

        assert_eq!(order.execution_id, "exec-1");
        assert_eq!(order.intent_id, "intent-1");
        assert_eq!(order.market_id, "btc-5m");
        assert_eq!(order.signal_id, "signal-1");
        assert_eq!(order.intent_kind, ExecutionIntentKind::Entry);
        assert_eq!(order.notional_usd, 25.0);
        assert!(order.taker_only);
        assert!(!order.post_only);
        assert_eq!(order.time_in_force, TakerTimeInForce::ImmediateOrCancel);
    }

    #[test]
    fn order_planner_rejects_when_venue_cannot_guarantee_taker_only() {
        let cfg = ExecutionConfig::default();
        let planner = OrderPlanner::new(
            &cfg,
            OrderPlannerVenueCapabilities {
                supports_taker_only: false,
            },
        );

        let err = planner
            .build_taker_order(&entry_intent(), 1_500)
            .expect_err("must reject maker path");
        assert!(matches!(
            err,
            OrderPlannerError::TakerOnlyNotPossible { .. }
        ));
        assert_eq!(
            err.reject_reason_code(),
            ExecutionRejectReasonCode::TakerOnlyNotPossible
        );
        assert_eq!(err.reject_reason_code().as_str(), "TAKER_ONLY_NOT_POSSIBLE");
    }

    #[test]
    fn order_planner_rejects_when_taker_only_disabled_in_config() {
        let mut cfg = ExecutionConfig::default();
        cfg.taker_only = false;
        let planner = OrderPlanner::new(&cfg, OrderPlannerVenueCapabilities::default());

        let err = planner
            .build_taker_order(&entry_intent(), 1_500)
            .expect_err("must reject non-taker config");
        assert!(matches!(
            err,
            OrderPlannerError::TakerOnlyNotPossible { .. }
        ));
        assert_eq!(err.reject_reason_code().as_str(), "TAKER_ONLY_NOT_POSSIBLE");
    }

    #[test]
    fn report_validation_accepts_filled_terminal_report() {
        let report = filled_report();
        assert!(report.validate().is_ok());
    }

    #[test]
    fn report_from_terminal_snapshot_populates_cost_fields() {
        let intent = entry_intent();
        let report = ExecutionReport::from_terminal_snapshot(
            &intent,
            ExecutionStatus::Filled,
            1,
            ExecutionLatencySnapshot {
                submit_latency_ms: 120,
                ack_latency_ms: Some(135),
                fill_latency_ms: Some(180),
            },
            ExecutionCostSnapshot {
                estimated_cost_bps: 31,
                realized_fee_usd: 0.11,
                realized_slippage_bps: 4,
            },
            None,
        );
        assert_eq!(report.execution_id, intent.execution_id);
        assert_eq!(report.intent_id, intent.intent_id);
        assert_eq!(report.market_id, intent.market_id);
        assert_eq!(report.signal_id, intent.signal_id);
        assert_eq!(report.estimated_cost_bps, 31);
        assert_eq!(report.realized_fee_usd, 0.11);
        assert_eq!(report.realized_slippage_bps, 4);
        assert!(report.validate().is_ok());
    }

    #[test]
    fn report_validation_rejects_non_terminal_status() {
        let mut report = filled_report();
        report.final_status = ExecutionStatus::Submitted;
        assert!(matches!(
            report.validate(),
            Err(ExecutionReportValidationError::InvalidValue {
                field: "final_status",
                ..
            })
        ));
    }

    #[test]
    fn report_validation_requires_reason_for_failed_terminal() {
        let mut report = filled_report();
        report.final_status = ExecutionStatus::FailedRetryExhausted;
        report.fail_reason = None;
        assert!(matches!(
            report.validate(),
            Err(ExecutionReportValidationError::MissingField {
                field: "fail_reason"
            })
        ));
    }

    #[test]
    fn report_validation_rejects_reason_for_filled_status() {
        let mut report = filled_report();
        report.fail_reason = Some("unexpected".to_string());
        assert!(matches!(
            report.validate(),
            Err(ExecutionReportValidationError::InvalidValue {
                field: "fail_reason",
                ..
            })
        ));
    }

    #[test]
    fn execution_audit_writer_rejects_transition_with_missing_execution_id() {
        let mut writer = ExecutionAuditWriter::new();
        let mut record = transition_record(ExecutionStatus::Submitted);
        record.execution_id.clear();

        let result = writer.write_transition(&record);
        assert!(matches!(
            result,
            Err(ExecutionAuditError::MissingField {
                field: "execution_id"
            })
        ));
        assert_eq!(writer.write_failures(), 1);
        assert!(writer.transitions().is_empty());
    }

    #[test]
    fn integration_execution_audit_writer_appends_transition_and_final_report_with_required_fields()
    {
        let path = state_store_journal_path("execution-audit");
        let mut writer = ExecutionAuditWriter::from_journal_path(&path);
        let transition = transition_record(ExecutionStatus::Submitted);
        let report = filled_report();

        writer
            .write_transition(&transition)
            .expect("write transition record");
        writer
            .write_final_report(&report)
            .expect("write final report");

        assert_eq!(writer.write_failures(), 0);
        assert_eq!(writer.transitions().len(), 1);
        assert_eq!(writer.final_reports().len(), 1);

        let content = std::fs::read_to_string(&path).expect("read audit journal");
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2);

        let transition_json: serde_json::Value =
            serde_json::from_str(lines[0]).expect("parse transition json");
        assert_eq!(
            transition_json.get("kind"),
            Some(&serde_json::json!("transition"))
        );
        assert_eq!(
            transition_json.get("execution_id"),
            Some(&serde_json::json!("exec-1"))
        );
        assert_eq!(
            transition_json.get("intent_id"),
            Some(&serde_json::json!("intent-1"))
        );
        assert_eq!(
            transition_json.get("status_to"),
            Some(&serde_json::json!("submitted"))
        );
        assert_eq!(
            transition_json.get("trigger"),
            Some(&serde_json::json!("test_trigger"))
        );
        assert!(transition_json.get("ts_ms").is_some());

        let report_json: serde_json::Value =
            serde_json::from_str(lines[1]).expect("parse final report json");
        assert_eq!(
            report_json.get("kind"),
            Some(&serde_json::json!("final_report"))
        );
        assert_eq!(
            report_json.get("execution_id"),
            Some(&serde_json::json!("exec-1"))
        );
        assert_eq!(
            report_json.get("intent_id"),
            Some(&serde_json::json!("intent-1"))
        );
        assert_eq!(
            report_json.get("final_status"),
            Some(&serde_json::json!("filled"))
        );
        assert!(report_json.get("estimated_cost_bps").is_some());

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn execution_metrics_track_request_attempt_and_expired_counters() {
        let mut metrics = ExecutionMetrics::new();
        let intent = entry_intent();

        let submitted_outcome = SubmitIntentOutcome::Submitted {
            venue_order_id: "venue-1".to_string(),
            attempt_no: 1,
            idempotency_key: "exec:exec-1:intent:intent-1".to_string(),
            submitted_ts_ms: 1_500,
            estimated_cost_bps: 31,
        };
        metrics.observe_submit_outcome(&intent, &submitted_outcome);

        let expired_outcome = SubmitIntentOutcome::Rejected {
            status: ExecutionStatus::Expired,
            reason_code: ExecutionRejectReasonCode::IntentExpired,
        };
        metrics.observe_submit_outcome(&intent, &expired_outcome);

        assert_eq!(
            metrics.request_count(ExecutionIntentKind::Entry, ExecutionStatus::Submitted),
            1
        );
        assert_eq!(
            metrics.request_count(ExecutionIntentKind::Entry, ExecutionStatus::Expired),
            1
        );
        assert_eq!(metrics.attempt_count(ExecutionAttemptResult::Submitted), 1);
        assert_eq!(metrics.attempt_count(ExecutionAttemptResult::Expired), 1);
        assert_eq!(metrics.expired_total(), 1);
    }

    #[test]
    fn integration_execution_metrics_capture_latency_slippage_and_terminal_attempts() {
        let mut metrics = ExecutionMetrics::new();
        let report = ExecutionReport::from_terminal_snapshot(
            &entry_intent(),
            ExecutionStatus::Filled,
            1,
            ExecutionLatencySnapshot {
                submit_latency_ms: 100,
                ack_latency_ms: Some(120),
                fill_latency_ms: Some(180),
            },
            ExecutionCostSnapshot {
                estimated_cost_bps: 31,
                realized_fee_usd: 0.12,
                realized_slippage_bps: 6,
            },
            None,
        );
        metrics.observe_terminal_report(ExecutionIntentKind::Entry, &report);

        assert_eq!(
            metrics.request_count(ExecutionIntentKind::Entry, ExecutionStatus::Filled),
            1
        );
        assert_eq!(metrics.attempt_count(ExecutionAttemptResult::Filled), 1);
        assert_eq!(metrics.submit_latency_ms(), &[100]);
        assert_eq!(metrics.fill_latency_ms(), &[180]);
        assert_eq!(metrics.slippage_bps(), &[6]);
        assert_eq!(metrics.expired_total(), 0);
    }

    #[derive(Default)]
    struct InMemoryExecutionAlertNotifier {
        sent_alerts: Vec<ExecutionAlert>,
    }

    impl ExecutionAlertNotifier for InMemoryExecutionAlertNotifier {
        fn send_execution_alert(&mut self, alert: &ExecutionAlert) -> Result<(), String> {
            self.sent_alerts.push(alert.clone());
            Ok(())
        }
    }

    #[test]
    fn integration_execution_alert_dispatcher_emits_retry_exhausted_alert() {
        let mut dispatcher =
            ExecutionAlertDispatcher::new(InMemoryExecutionAlertNotifier::default(), 200)
                .expect("dispatcher");
        let intent = entry_intent();

        dispatcher.notify_retry_exhausted(&intent, 3, 2_000);

        let alerts = &dispatcher.notifier().sent_alerts;
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].kind, ExecutionAlertKind::RetryExhausted);
        assert_eq!(alerts[0].trigger, "retry_exhausted");
    }

    #[test]
    fn integration_execution_alert_dispatcher_emits_exit_failed_critical_alert() {
        let mut dispatcher =
            ExecutionAlertDispatcher::new(InMemoryExecutionAlertNotifier::default(), 200)
                .expect("dispatcher");
        let mut intent = entry_intent();
        intent.kind = ExecutionIntentKind::Exit;
        intent.exit_trigger = Some(ExecutionExitTrigger::RiskStop);

        dispatcher.notify_exit_failed_critical(&intent, 2_001);

        let alerts = &dispatcher.notifier().sent_alerts;
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].kind, ExecutionAlertKind::ExitFailedCritical);
        assert_eq!(alerts[0].trigger, "execution_exit_failed_critical");
    }

    #[test]
    fn integration_execution_alert_dispatcher_emits_audit_degraded_alert() {
        let mut dispatcher =
            ExecutionAlertDispatcher::new(InMemoryExecutionAlertNotifier::default(), 200)
                .expect("dispatcher");

        dispatcher.notify_audit_degraded(2, 2_002);

        let alerts = &dispatcher.notifier().sent_alerts;
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].kind, ExecutionAlertKind::AuditDegraded);
        assert_eq!(alerts[0].trigger, "execution_audit_degraded");
        assert!(alerts[0].message.contains("write_failures=2"));
    }

    #[test]
    fn integration_execution_alert_dispatcher_emits_latency_breach_alert() {
        let mut dispatcher =
            ExecutionAlertDispatcher::new(InMemoryExecutionAlertNotifier::default(), 200)
                .expect("dispatcher");
        let intent = entry_intent();

        dispatcher.notify_latency_breach(
            &intent,
            &ExecutionLatencySnapshot {
                submit_latency_ms: 220,
                ack_latency_ms: Some(180),
                fill_latency_ms: Some(260),
            },
            2_003,
        );

        let alerts = &dispatcher.notifier().sent_alerts;
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].kind, ExecutionAlertKind::LatencyBreach);
        assert_eq!(alerts[0].trigger, "execution_latency_breach");
    }

    #[test]
    fn state_store_deduplicates_inflight_intent() {
        let mut store = ExecutionStateStore::in_memory();
        let first = store
            .reserve_intent(&entry_intent(), 1_500)
            .expect("first reserve");
        assert_eq!(first, ReserveIntentResult::Accepted);

        let duplicate = store
            .reserve_intent(&entry_intent(), 1_501)
            .expect("duplicate reserve");
        assert_eq!(
            duplicate,
            ReserveIntentResult::DuplicateInFlight {
                status: ExecutionStatus::Received
            }
        );
    }

    #[test]
    fn state_store_returns_duplicate_final_after_terminal_status() {
        let mut store = ExecutionStateStore::in_memory();
        let first = store
            .reserve_intent(&entry_intent(), 1_500)
            .expect("first reserve");
        assert_eq!(first, ReserveIntentResult::Accepted);
        store
            .update_status("intent-1", ExecutionStatus::Filled, 1_510, None)
            .expect("mark filled");

        let duplicate = store
            .reserve_intent(&entry_intent(), 1_520)
            .expect("duplicate reserve");
        assert_eq!(
            duplicate,
            ReserveIntentResult::DuplicateFinal {
                status: ExecutionStatus::Filled
            }
        );
    }

    #[test]
    fn state_store_rejects_transition_from_terminal_status() {
        let mut store = ExecutionStateStore::in_memory();
        let first = store
            .reserve_intent(&entry_intent(), 1_500)
            .expect("first reserve");
        assert_eq!(first, ReserveIntentResult::Accepted);
        store
            .update_status("intent-1", ExecutionStatus::Filled, 1_510, None)
            .expect("mark filled");
        let err = store
            .update_status("intent-1", ExecutionStatus::Submitted, 1_520, None)
            .expect_err("must reject transition from terminal");
        assert!(matches!(
            err,
            ExecutionStateStoreError::InvalidTransition {
                from: ExecutionStatus::Filled,
                to: ExecutionStatus::Submitted
            }
        ));
    }

    #[test]
    fn integration_state_store_recovers_final_status_from_journal() {
        let path = state_store_journal_path("recover-final");
        {
            let mut store =
                ExecutionStateStore::from_journal_path(&path).expect("state store create");
            let first = store
                .reserve_intent(&entry_intent(), 1_500)
                .expect("reserve");
            assert_eq!(first, ReserveIntentResult::Accepted);
            store
                .update_status("intent-1", ExecutionStatus::Filled, 1_510, None)
                .expect("filled");
            assert_eq!(
                store.final_status_by_intent("intent-1"),
                Some(ExecutionStatus::Filled)
            );
        }
        {
            let mut recovered =
                ExecutionStateStore::from_journal_path(&path).expect("state store reload");
            assert_eq!(recovered.intents_len(), 1);
            assert_eq!(
                recovered.final_status_by_intent("intent-1"),
                Some(ExecutionStatus::Filled)
            );
            let duplicate = recovered
                .reserve_intent(&entry_intent(), 1_600)
                .expect("reserve duplicate after reload");
            assert_eq!(
                duplicate,
                ReserveIntentResult::DuplicateFinal {
                    status: ExecutionStatus::Filled
                }
            );
        }
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn integration_state_store_replays_failed_status_with_reason() {
        let path = state_store_journal_path("failed-reason");
        {
            let mut store =
                ExecutionStateStore::from_journal_path(&path).expect("state store create");
            let first = store
                .reserve_intent(&entry_intent(), 1_500)
                .expect("reserve");
            assert_eq!(first, ReserveIntentResult::Accepted);
            store
                .update_status(
                    "intent-1",
                    ExecutionStatus::FailedRetryExhausted,
                    1_510,
                    Some("retry exhausted"),
                )
                .expect("mark failed");
        }
        {
            let recovered =
                ExecutionStateStore::from_journal_path(&path).expect("state store reload");
            assert_eq!(
                recovered.final_status_by_intent("intent-1"),
                Some(ExecutionStatus::FailedRetryExhausted)
            );
        }
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn paper_gateway_submit_poll_ack_then_fill() {
        let mut gateway =
            PaperExecutionGateway::new(PaperExecutionGatewayConfig::default()).expect("gateway");
        let (venue_order_id, submit) = gateway
            .submit_taker_order(&entry_intent(), 1, 1_500, "idem-intent-1")
            .expect("submit");
        assert!(submit.taker_only);
        assert_eq!(submit.submitted_ts_ms, 1_500);

        let ack = gateway
            .poll_order_update(&venue_order_id, 1_501)
            .expect("poll ack")
            .expect("ack update");
        assert!(matches!(ack.status, GatewayOrderStatus::Acked));

        let fill = gateway
            .poll_order_update(&venue_order_id, 1_502)
            .expect("poll fill")
            .expect("fill update");
        assert!(matches!(
            fill.status,
            GatewayOrderStatus::Filled {
                filled_notional_usd: 25.0,
                ..
            }
        ));

        let no_update = gateway
            .poll_order_update(&venue_order_id, 1_503)
            .expect("poll after terminal");
        assert!(no_update.is_none());
    }

    #[test]
    fn paper_gateway_cancel_replaces_pending_fill_with_canceled() {
        let mut gateway =
            PaperExecutionGateway::new(PaperExecutionGatewayConfig::default()).expect("gateway");
        let (venue_order_id, _) = gateway
            .submit_taker_order(&entry_intent(), 1, 1_500, "idem-intent-1")
            .expect("submit");

        let _ack = gateway
            .poll_order_update(&venue_order_id, 1_501)
            .expect("poll ack");
        gateway
            .cancel_order(&venue_order_id, 1_502)
            .expect("cancel request");

        let canceled = gateway
            .poll_order_update(&venue_order_id, 1_503)
            .expect("poll cancel")
            .expect("cancel update");
        assert!(matches!(canceled.status, GatewayOrderStatus::Canceled));

        let no_update = gateway
            .poll_order_update(&venue_order_id, 1_504)
            .expect("poll after canceled");
        assert!(no_update.is_none());
    }

    #[test]
    fn paper_gateway_emit_partial_fill_when_enabled() {
        let mut gateway = PaperExecutionGateway::new(PaperExecutionGatewayConfig {
            emit_partial_fill: true,
            ..PaperExecutionGatewayConfig::default()
        })
        .expect("gateway");

        let (venue_order_id, _) = gateway
            .submit_taker_order(&entry_intent(), 1, 1_500, "idem-intent-1")
            .expect("submit");
        let _ack = gateway
            .poll_order_update(&venue_order_id, 1_501)
            .expect("ack");
        let partial = gateway
            .poll_order_update(&venue_order_id, 1_502)
            .expect("partial")
            .expect("partial update");
        assert!(matches!(
            partial.status,
            GatewayOrderStatus::PartiallyFilled {
                filled_notional_usd: 12.5
            }
        ));
    }

    #[derive(Debug)]
    struct SpyExecutionGateway {
        submit_calls: usize,
        received_idempotency_keys: Vec<String>,
        next_order_seq: u64,
    }

    impl Default for SpyExecutionGateway {
        fn default() -> Self {
            Self {
                submit_calls: 0,
                received_idempotency_keys: Vec::new(),
                next_order_seq: 1,
            }
        }
    }

    impl ExecutionGateway for SpyExecutionGateway {
        fn submit_taker_order(
            &mut self,
            _intent: &ExecutionIntent,
            _attempt_no: u32,
            now_ts_ms: i64,
            idempotency_key: &str,
        ) -> Result<(String, GatewaySubmitResult), ExecutionGatewayError> {
            if idempotency_key.trim().is_empty() {
                return Err(ExecutionGatewayError::InvalidRequest(
                    "idempotency_key must be non-empty".to_string(),
                ));
            }
            self.submit_calls = self.submit_calls.saturating_add(1);
            self.received_idempotency_keys
                .push(idempotency_key.to_string());
            let venue_order_id = format!("spy-order-{}", self.next_order_seq);
            self.next_order_seq = self.next_order_seq.saturating_add(1);
            Ok((
                venue_order_id,
                GatewaySubmitResult {
                    submitted_ts_ms: now_ts_ms,
                    taker_only: true,
                },
            ))
        }

        fn poll_order_update(
            &mut self,
            _venue_order_id: &str,
            _now_ts_ms: i64,
        ) -> Result<Option<GatewayOrderUpdate>, ExecutionGatewayError> {
            Ok(None)
        }

        fn cancel_order(
            &mut self,
            _venue_order_id: &str,
            _now_ts_ms: i64,
        ) -> Result<(), ExecutionGatewayError> {
            Ok(())
        }
    }

    #[test]
    fn integration_orchestrator_submit_deduplicates_intent_and_records_transitions() {
        let cfg = ExecutionConfig::default();
        let intent = entry_intent();
        let expected_idempotency_key =
            ExecutionOrchestrator::<SpyExecutionGateway>::idempotency_key_for(&intent);
        let mut orchestrator = ExecutionOrchestrator::new(
            &cfg,
            OrderPlannerVenueCapabilities::default(),
            ExecutionStateStore::in_memory(),
            SpyExecutionGateway::default(),
        );

        let first = orchestrator
            .submit_intent(&intent, 1_500)
            .expect("first submit");
        let expected_estimated_cost_bps = cfg.max_slippage_bps + cfg.estimated_fee_bps();
        let (venue_order_id, idempotency_key, attempt_no, submitted_ts_ms, estimated_cost_bps) =
            match first {
                SubmitIntentOutcome::Submitted {
                    venue_order_id,
                    attempt_no,
                    idempotency_key,
                    submitted_ts_ms,
                    estimated_cost_bps,
                } => (
                    venue_order_id,
                    idempotency_key,
                    attempt_no,
                    submitted_ts_ms,
                    estimated_cost_bps,
                ),
                other => panic!("expected submitted outcome, got {other:?}"),
            };
        assert_eq!(venue_order_id, "spy-order-1");
        assert_eq!(attempt_no, 1);
        assert_eq!(submitted_ts_ms, 1_500);
        assert_eq!(idempotency_key, expected_idempotency_key);
        assert_eq!(estimated_cost_bps, expected_estimated_cost_bps);

        let duplicate = orchestrator
            .submit_intent(&intent, 1_501)
            .expect("duplicate submit");
        assert_eq!(
            duplicate,
            SubmitIntentOutcome::DuplicateInFlight {
                status: ExecutionStatus::Submitted,
            }
        );

        assert_eq!(orchestrator.gateway().submit_calls, 1);
        assert_eq!(
            orchestrator.gateway().received_idempotency_keys,
            vec![expected_idempotency_key]
        );
        assert_eq!(
            orchestrator.state_store().status_by_intent("intent-1"),
            Some(ExecutionStatus::Submitted)
        );

        let audits = orchestrator.transition_audit_records();
        assert_eq!(audits.len(), 2);
        assert_eq!(audits[0].status_from, None);
        assert_eq!(audits[0].status_to, ExecutionStatus::Received);
        assert_eq!(audits[0].trigger, "reserve_intent");
        assert_eq!(audits[1].status_from, Some(ExecutionStatus::Received));
        assert_eq!(audits[1].status_to, ExecutionStatus::Submitted);
        assert_eq!(audits[1].trigger, "gateway_submit_ok");
        assert_eq!(audits[1].attempt_no, Some(1));
        assert_eq!(audits[1].venue_order_id.as_deref(), Some("spy-order-1"));
        assert_eq!(
            audits[1].idempotency_key.as_deref(),
            Some("exec:exec-1:intent:intent-1")
        );
    }

    #[test]
    fn integration_orchestrator_marks_expired_before_submit_and_skips_gateway_call() {
        let cfg = ExecutionConfig::default();
        let mut intent = entry_intent();
        intent.deadline_ts_ms = 1_400;
        let mut orchestrator = ExecutionOrchestrator::new(
            &cfg,
            OrderPlannerVenueCapabilities::default(),
            ExecutionStateStore::in_memory(),
            SpyExecutionGateway::default(),
        );

        let outcome = orchestrator
            .submit_intent(&intent, 1_500)
            .expect("submit expired intent");
        assert_eq!(
            outcome,
            SubmitIntentOutcome::Rejected {
                status: ExecutionStatus::Expired,
                reason_code: ExecutionRejectReasonCode::IntentExpired,
            }
        );
        assert_eq!(orchestrator.gateway().submit_calls, 0);
        assert!(orchestrator.gateway().received_idempotency_keys.is_empty());
        assert_eq!(
            orchestrator.state_store().status_by_intent("intent-1"),
            Some(ExecutionStatus::Expired)
        );

        let audits = orchestrator.transition_audit_records();
        assert_eq!(audits.len(), 2);
        assert_eq!(audits[0].status_to, ExecutionStatus::Received);
        assert_eq!(audits[1].status_from, Some(ExecutionStatus::Received));
        assert_eq!(audits[1].status_to, ExecutionStatus::Expired);
        assert_eq!(audits[1].trigger, "freshness_guard_reject");
        assert_eq!(
            audits[1].reject_reason_code,
            Some(ExecutionRejectReasonCode::IntentExpired)
        );
    }

    #[test]
    fn integration_orchestrator_rejects_when_slippage_guard_blocks_before_submit() {
        let cfg = ExecutionConfig::default();
        let intent = entry_intent();
        let mut orchestrator = ExecutionOrchestrator::new(
            &cfg,
            OrderPlannerVenueCapabilities::default(),
            ExecutionStateStore::in_memory(),
            SpyExecutionGateway::default(),
        );

        let outcome = orchestrator
            .submit_intent_with_slippage_estimate(&intent, 1_500, cfg.max_slippage_bps + 1)
            .expect("submit with slippage boundary breach");
        assert_eq!(
            outcome,
            SubmitIntentOutcome::Rejected {
                status: ExecutionStatus::Rejected,
                reason_code: ExecutionRejectReasonCode::SlippageGuardBlocked,
            }
        );
        assert_eq!(orchestrator.gateway().submit_calls, 0);
        assert_eq!(
            orchestrator
                .state_store()
                .status_by_intent(&intent.intent_id),
            Some(ExecutionStatus::Rejected)
        );

        let audits = orchestrator.transition_audit_records();
        assert_eq!(audits.len(), 2);
        assert_eq!(audits[0].status_to, ExecutionStatus::Received);
        assert_eq!(audits[1].status_from, Some(ExecutionStatus::Received));
        assert_eq!(audits[1].status_to, ExecutionStatus::Rejected);
        assert_eq!(audits[1].trigger, "slippage_guard_reject");
        assert_eq!(
            audits[1].reject_reason_code,
            Some(ExecutionRejectReasonCode::SlippageGuardBlocked)
        );
    }

    #[test]
    fn fill_monitor_tracks_ack_partial_fill_and_fill_latencies() {
        let intent = entry_intent();
        let mut store = ExecutionStateStore::in_memory();
        let reserve = store
            .reserve_intent(&intent, 1_500)
            .expect("reserve intent");
        assert_eq!(reserve, ReserveIntentResult::Accepted);
        store
            .update_status(&intent.intent_id, ExecutionStatus::Submitted, 1_500, None)
            .expect("mark submitted");

        let mut monitor = FillMonitor::default();
        let submit_latency = monitor
            .track_submitted_order(&intent, "venue-1", 1, 1_500, 31)
            .expect("track submitted");
        assert_eq!(submit_latency.submit_latency_ms, 500);
        assert_eq!(submit_latency.ack_latency_ms, None);
        assert_eq!(submit_latency.fill_latency_ms, None);

        let ack_transition = monitor
            .apply_order_update(
                &mut store,
                &GatewayOrderUpdate {
                    venue_order_id: "venue-1".to_string(),
                    status: GatewayOrderStatus::Acked,
                    ts_ms: 1_520,
                },
            )
            .expect("apply ack update");
        assert_eq!(ack_transition.status_from, ExecutionStatus::Submitted);
        assert_eq!(ack_transition.status_to, ExecutionStatus::Acked);
        assert_eq!(ack_transition.latency.submit_latency_ms, 500);
        assert_eq!(ack_transition.latency.ack_latency_ms, Some(520));
        assert_eq!(ack_transition.latency.fill_latency_ms, None);
        assert_eq!(ack_transition.costs.estimated_cost_bps, 31);
        assert_eq!(ack_transition.costs.realized_fee_usd, 0.0);
        assert_eq!(ack_transition.costs.realized_slippage_bps, 0);

        let partial_transition = monitor
            .apply_order_update(
                &mut store,
                &GatewayOrderUpdate {
                    venue_order_id: "venue-1".to_string(),
                    status: GatewayOrderStatus::PartiallyFilled {
                        filled_notional_usd: 12.5,
                    },
                    ts_ms: 1_535,
                },
            )
            .expect("apply partial update");
        assert_eq!(partial_transition.status_from, ExecutionStatus::Acked);
        assert_eq!(
            partial_transition.status_to,
            ExecutionStatus::PartiallyFilled
        );
        assert_eq!(partial_transition.latency.submit_latency_ms, 500);
        assert_eq!(partial_transition.latency.ack_latency_ms, Some(520));
        assert_eq!(partial_transition.latency.fill_latency_ms, None);
        assert_eq!(partial_transition.costs.estimated_cost_bps, 31);
        assert_eq!(partial_transition.costs.realized_fee_usd, 0.0);
        assert_eq!(partial_transition.costs.realized_slippage_bps, 0);

        let fill_transition = monitor
            .apply_order_update(
                &mut store,
                &GatewayOrderUpdate {
                    venue_order_id: "venue-1".to_string(),
                    status: GatewayOrderStatus::Filled {
                        filled_notional_usd: 25.0,
                        realized_fee_usd: 0.1,
                        realized_slippage_bps: 5,
                    },
                    ts_ms: 1_560,
                },
            )
            .expect("apply fill update");
        assert_eq!(
            fill_transition.status_from,
            ExecutionStatus::PartiallyFilled
        );
        assert_eq!(fill_transition.status_to, ExecutionStatus::Filled);
        assert_eq!(fill_transition.latency.submit_latency_ms, 500);
        assert_eq!(fill_transition.latency.ack_latency_ms, Some(520));
        assert_eq!(fill_transition.latency.fill_latency_ms, Some(560));
        assert_eq!(fill_transition.costs.estimated_cost_bps, 31);
        assert_eq!(fill_transition.costs.realized_fee_usd, 0.1);
        assert_eq!(fill_transition.costs.realized_slippage_bps, 5);
        assert_eq!(
            store.status_by_intent(&intent.intent_id),
            Some(ExecutionStatus::Filled)
        );
        assert_eq!(monitor.tracked_orders_len(), 0);
    }

    #[test]
    fn cancel_coordinator_moves_submitted_timeout_to_canceled() {
        let cfg = ExecutionConfig::default();
        let intent = entry_intent();
        let mut store = ExecutionStateStore::in_memory();
        let reserve = store
            .reserve_intent(&intent, 1_500)
            .expect("reserve intent for cancel coordinator");
        assert_eq!(reserve, ReserveIntentResult::Accepted);
        store
            .update_status(&intent.intent_id, ExecutionStatus::Submitted, 1_500, None)
            .expect("mark submitted");

        let mut gateway =
            PaperExecutionGateway::new(PaperExecutionGatewayConfig::default()).expect("gateway");
        let (venue_order_id, submit_result) = gateway
            .submit_taker_order(&intent, 1, 1_500, "cancel-timeout-intent-1")
            .expect("submit order");

        let mut cancel_coordinator = CancelCoordinator::new(&cfg);
        cancel_coordinator
            .track_submitted_order(&intent, &venue_order_id, 1, submit_result.submitted_ts_ms)
            .expect("track submitted order");
        assert_eq!(cancel_coordinator.tracked_orders_len(), 1);

        let now_ts_ms = submit_result.submitted_ts_ms + cfg.ack_timeout_ms as i64;
        let transitions = cancel_coordinator
            .scan_timeouts_and_cancel(&mut store, &mut gateway, now_ts_ms)
            .expect("scan timeout and cancel");

        assert_eq!(transitions.len(), 2);
        assert_eq!(transitions[0].status_from, ExecutionStatus::Submitted);
        assert_eq!(transitions[0].status_to, ExecutionStatus::CancelRequested);
        assert_eq!(transitions[0].trigger, "ack_timeout_breach");
        assert_eq!(
            transitions[0].timeout_reason,
            Some(CancelTimeoutReason::AckTimeout)
        );
        assert_eq!(transitions[1].status_from, ExecutionStatus::CancelRequested);
        assert_eq!(transitions[1].status_to, ExecutionStatus::Canceled);
        assert_eq!(transitions[1].trigger, "cancel_confirmed");
        assert_eq!(transitions[1].timeout_reason, None);
        assert_eq!(
            store.status_by_intent(&intent.intent_id),
            Some(ExecutionStatus::Canceled)
        );
        assert_eq!(cancel_coordinator.tracked_orders_len(), 0);
    }

    #[test]
    fn cancel_coordinator_uses_fill_timeout_after_ack_transition() {
        let cfg = ExecutionConfig::default();
        let intent = entry_intent();
        let mut store = ExecutionStateStore::in_memory();
        let reserve = store
            .reserve_intent(&intent, 1_500)
            .expect("reserve intent for fill-timeout flow");
        assert_eq!(reserve, ReserveIntentResult::Accepted);
        store
            .update_status(&intent.intent_id, ExecutionStatus::Submitted, 1_500, None)
            .expect("mark submitted");

        let mut gateway =
            PaperExecutionGateway::new(PaperExecutionGatewayConfig::default()).expect("gateway");
        let (venue_order_id, submit_result) = gateway
            .submit_taker_order(&intent, 1, 1_500, "cancel-fill-timeout-intent-1")
            .expect("submit order");

        let mut cancel_coordinator = CancelCoordinator::new(&cfg);
        cancel_coordinator
            .track_submitted_order(&intent, &venue_order_id, 1, submit_result.submitted_ts_ms)
            .expect("track submitted order");
        store
            .update_status(&intent.intent_id, ExecutionStatus::Acked, 1_520, None)
            .expect("mark acked");
        cancel_coordinator
            .record_fill_transition(&FillMonitorTransition {
                execution_id: intent.execution_id.clone(),
                intent_id: intent.intent_id.clone(),
                venue_order_id: venue_order_id.clone(),
                attempt_no: 1,
                status_from: ExecutionStatus::Submitted,
                status_to: ExecutionStatus::Acked,
                update_ts_ms: 1_520,
                latency: ExecutionLatencySnapshot {
                    submit_latency_ms: 500,
                    ack_latency_ms: Some(520),
                    fill_latency_ms: None,
                },
                costs: ExecutionCostSnapshot::default(),
            })
            .expect("record ack transition");

        let now_ts_ms = submit_result.submitted_ts_ms + cfg.fill_timeout_ms as i64;
        let transitions = cancel_coordinator
            .scan_timeouts_and_cancel(&mut store, &mut gateway, now_ts_ms)
            .expect("scan fill timeout and cancel");
        assert_eq!(transitions.len(), 2);
        assert_eq!(transitions[0].status_from, ExecutionStatus::Acked);
        assert_eq!(transitions[0].status_to, ExecutionStatus::CancelRequested);
        assert_eq!(transitions[0].trigger, "fill_timeout_breach");
        assert_eq!(
            transitions[0].timeout_reason,
            Some(CancelTimeoutReason::FillTimeout)
        );
        assert_eq!(transitions[1].status_to, ExecutionStatus::Canceled);
        assert_eq!(
            store.status_by_intent(&intent.intent_id),
            Some(ExecutionStatus::Canceled)
        );
    }

    #[test]
    fn fill_monitor_rejects_unknown_order_update() {
        let mut store = ExecutionStateStore::in_memory();
        let mut monitor = FillMonitor::default();
        let err = monitor
            .apply_order_update(
                &mut store,
                &GatewayOrderUpdate {
                    venue_order_id: "unknown-order".to_string(),
                    status: GatewayOrderStatus::Acked,
                    ts_ms: 1_520,
                },
            )
            .expect_err("must reject unknown order");
        assert!(matches!(
            err,
            FillMonitorError::UnknownVenueOrder { venue_order_id }
            if venue_order_id == "unknown-order"
        ));
    }
}
