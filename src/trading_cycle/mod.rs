use crate::market_data::{
    FeedHealthState, FeedSource, MarketEventKind, MarketEventStream, NormalizedEvent, QualitySignal,
};
use crate::notifier::AlertNotifier;
use crate::risk::{
    AccountSnapshot, DecisionKind, ForceExitSignal, OrderIntent, PositionSnapshot, RiskAlert,
    RiskDecision, RiskEngine, RiskError,
};
use crate::signal::{OrderIntentMapError, OrderIntentMapper, SignalDecision};
use std::collections::VecDeque;

const ALERT_FAILURE_LOG_LIMIT: usize = 500;
const ALERT_RETRY_QUEUE_LIMIT: usize = 256;
const ALERT_MAX_RETRY_ATTEMPTS: u8 = 3;
const QUALITY_EVENT_LOG_LIMIT: usize = 1_000;
const MARKET_EVENT_BUFFER_LIMIT: usize = 50_000;
const MARKET_DATA_FAILURE_LOG_LIMIT: usize = 500;
const EXECUTION_FAILURE_LOG_LIMIT: usize = 500;
const STORAGE_FAILURE_LOG_LIMIT: usize = 500;
const STORAGE_EVENT_SCHEMA_VERSION: u16 = 1;

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionRequest {
    pub intent_id: String,
    pub market_id: String,
    pub signal_id: String,
    pub notional_usd: f64,
}

pub trait ExecutionPort {
    fn submit_pending(&mut self, request: ExecutionRequest, now_ts_ms: i64) -> Result<(), String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradingCycleStorageEvent {
    pub event_id: String,
    pub run_id: String,
    pub subsystem: String,
    pub event_type: String,
    pub event_ts_ms: i64,
    pub ingest_ts_ms: i64,
    pub schema_version: u16,
    pub payload_json: String,
}

pub trait TradingCycleStorageSink {
    fn append_event(&mut self, event: TradingCycleStorageEvent) -> Result<(), String>;
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EntryProcessResult {
    pub decision: RiskDecision,
    pub execution_queued: bool,
    pub alert_delivery_failures: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimerTickResult {
    pub exits: Vec<ForceExitSignal>,
    pub alert_delivery_failures: usize,
}

#[derive(Debug, Clone, PartialEq)]
struct PendingAlertDelivery {
    alert: RiskAlert,
    attempts: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketDataHealthSnapshot {
    pub polymarket: FeedHealthState,
    pub btc_reference: FeedHealthState,
    pub replay: FeedHealthState,
}

impl Default for MarketDataHealthSnapshot {
    fn default() -> Self {
        Self {
            polymarket: FeedHealthState::Bootstrapping,
            btc_reference: FeedHealthState::Bootstrapping,
            replay: FeedHealthState::Bootstrapping,
        }
    }
}

impl MarketDataHealthSnapshot {
    fn set(&mut self, source: FeedSource, health: FeedHealthState) {
        match source {
            FeedSource::Polymarket => self.polymarket = health,
            FeedSource::BtcReference => self.btc_reference = health,
            FeedSource::Replay => self.replay = health,
        }
    }

    fn any_unhealthy(&self) -> bool {
        matches!(self.polymarket, FeedHealthState::Unhealthy)
            || matches!(self.btc_reference, FeedHealthState::Unhealthy)
            || matches!(self.replay, FeedHealthState::Unhealthy)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualityEventRecord {
    pub ts_ms: i64,
    pub source: FeedSource,
    pub health: FeedHealthState,
    pub signal: QualitySignal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MarketDataIngestResult {
    pub consumed_events: usize,
    pub forwarded_events: usize,
    pub quality_updates: usize,
    pub parse_errors: usize,
    pub dropped_events: usize,
}

pub struct TradingCycle<N: AlertNotifier> {
    risk_engine: RiskEngine,
    notifier: N,
    execution_port: Option<Box<dyn ExecutionPort>>,
    storage_sink: Option<Box<dyn TradingCycleStorageSink>>,
    storage_run_id: Option<String>,
    storage_event_seq: u64,
    storage_failures: Vec<String>,
    pending_execution: Vec<ExecutionRequest>,
    execution_failures: Vec<String>,
    pending_market_events: VecDeque<NormalizedEvent>,
    dropped_market_events: usize,
    market_data_failures: Vec<String>,
    alert_failures: Vec<String>,
    pending_alert_retry: VecDeque<PendingAlertDelivery>,
    dropped_alerts: usize,
    market_data_health: MarketDataHealthSnapshot,
    quality_event_log: Vec<QualityEventRecord>,
}

impl<N: AlertNotifier> TradingCycle<N> {
    pub fn new(risk_engine: RiskEngine, notifier: N) -> Self {
        Self {
            risk_engine,
            notifier,
            execution_port: None,
            storage_sink: None,
            storage_run_id: None,
            storage_event_seq: 0,
            storage_failures: Vec::new(),
            pending_execution: Vec::new(),
            execution_failures: Vec::new(),
            pending_market_events: VecDeque::new(),
            dropped_market_events: 0,
            market_data_failures: Vec::new(),
            alert_failures: Vec::new(),
            pending_alert_retry: VecDeque::new(),
            dropped_alerts: 0,
            market_data_health: MarketDataHealthSnapshot::default(),
            quality_event_log: Vec::new(),
        }
    }

    pub fn with_execution_port(
        risk_engine: RiskEngine,
        notifier: N,
        execution_port: Box<dyn ExecutionPort>,
    ) -> Self {
        let mut cycle = Self::new(risk_engine, notifier);
        cycle.execution_port = Some(execution_port);
        cycle
    }

    pub fn set_storage_sink(
        &mut self,
        run_id: impl Into<String>,
        storage_sink: Box<dyn TradingCycleStorageSink>,
    ) {
        let run_id = run_id.into();
        if run_id.trim().is_empty() {
            self.push_storage_failure("run_id must be non-empty for storage sink".to_string());
            return;
        }
        self.storage_run_id = Some(run_id);
        self.storage_sink = Some(storage_sink);
    }

    pub fn process_entry_signal(
        &mut self,
        intent: &OrderIntent,
        snapshot: &AccountSnapshot,
        now_ts: i64,
    ) -> EntryProcessResult {
        let decision = self
            .risk_engine
            .evaluate_pre_trade(intent, snapshot, now_ts);
        let execution_queued = decision.decision == DecisionKind::Allow;
        self.emit_storage_event(
            "risk",
            "risk.decision",
            now_ts,
            serde_json::json!({
                "intent_id": &intent.intent_id,
                "market_id": &intent.market_id,
                "signal_id": &intent.signal_id,
                "estimated_loss_usd": intent.estimated_loss_usd,
                "notional_usd": intent.notional_usd,
                "decision": format!("{:?}", decision.decision),
                "reason_code": decision.reason_code.map(|reason| format!("{reason:?}")),
                "execution_queued": execution_queued,
            }),
        );

        if decision.decision == DecisionKind::Allow {
            self.pending_execution.push(ExecutionRequest {
                intent_id: intent.intent_id.clone(),
                market_id: intent.market_id.clone(),
                signal_id: intent.signal_id.clone(),
                notional_usd: intent.notional_usd,
            });
            self.emit_storage_event(
                "trading_cycle",
                "trading_cycle.execution_queued",
                now_ts,
                serde_json::json!({
                    "intent_id": &intent.intent_id,
                    "market_id": &intent.market_id,
                    "signal_id": &intent.signal_id,
                    "notional_usd": intent.notional_usd,
                }),
            );
            self.dispatch_pending_execution(now_ts);
        }
        let alert_delivery_failures = self.dispatch_alerts();
        EntryProcessResult {
            decision,
            execution_queued,
            alert_delivery_failures,
        }
    }

    pub fn process_signal_decision(
        &mut self,
        decision: &SignalDecision,
        snapshot: &AccountSnapshot,
        now_ts: i64,
    ) -> Result<Option<EntryProcessResult>, OrderIntentMapError> {
        self.emit_storage_event(
            "signal",
            "signal.decision",
            decision.signal_ts_ms,
            serde_json::json!({
                "decision_id": &decision.decision_id,
                "market_id": &decision.market_id,
                "action": format!("{:?}", decision.action),
                "reason": decision.reason.map(|reason| format!("{reason:?}")),
                "fair_prob_up": decision.fair_prob_up,
                "market_prob_up": decision.market_prob_up,
                "edge_bps": decision.edge_bps,
                "suggested_notional_usd": decision.suggested_notional_usd,
                "confidence": decision.confidence,
                "observed_at_ts_ms": now_ts,
            }),
        );

        let mapper = OrderIntentMapper;
        if let Some(intent) = mapper.map(decision)? {
            Ok(Some(self.process_entry_signal(&intent, snapshot, now_ts)))
        } else {
            Ok(None)
        }
    }

    pub fn on_trade_closed(
        &mut self,
        pnl_usd: f64,
        snapshot: &AccountSnapshot,
        now_ts: i64,
    ) -> usize {
        self.risk_engine.on_trade_closed(pnl_usd, snapshot, now_ts);
        self.emit_storage_event(
            "risk",
            "risk.trade_closed",
            now_ts,
            serde_json::json!({
                "pnl_usd": pnl_usd,
                "equity_usd": snapshot.equity_usd,
                "day_start_equity_usd": snapshot.day_start_equity_usd,
                "open_exposure_usd": snapshot.open_exposure_usd,
            }),
        );
        self.dispatch_alerts()
    }

    pub fn on_equity_update(&mut self, snapshot: &AccountSnapshot, now_ts: i64) -> usize {
        self.risk_engine.on_equity_update(snapshot, now_ts);
        self.emit_storage_event(
            "risk",
            "risk.equity_update",
            now_ts,
            serde_json::json!({
                "equity_usd": snapshot.equity_usd,
                "day_start_equity_usd": snapshot.day_start_equity_usd,
                "open_exposure_usd": snapshot.open_exposure_usd,
            }),
        );
        self.dispatch_alerts()
    }

    pub fn on_timer_tick(
        &mut self,
        positions: &[PositionSnapshot],
        now_ts: i64,
    ) -> TimerTickResult {
        let exits = self.risk_engine.on_timer_tick(positions, now_ts);
        for exit in &exits {
            self.emit_storage_event(
                "risk",
                "risk.force_exit",
                now_ts,
                serde_json::json!({
                    "position_id": exit.position_id,
                    "reason": format!("{:?}", exit.reason),
                }),
            );
        }
        let alert_delivery_failures = self.dispatch_alerts();
        TimerTickResult {
            exits,
            alert_delivery_failures,
        }
    }

    pub fn resume_trading(&mut self, operator_note: &str, now_ts: i64) -> Result<usize, RiskError> {
        self.risk_engine.resume_trading(operator_note, now_ts)?;
        self.emit_storage_event(
            "risk",
            "risk.resume",
            now_ts,
            serde_json::json!({
                "operator_note": operator_note,
            }),
        );
        Ok(self.dispatch_alerts())
    }

    pub fn on_market_data_update(
        &mut self,
        source: FeedSource,
        health: FeedHealthState,
        signal: Option<QualitySignal>,
        now_ts_ms: i64,
    ) {
        self.market_data_health.set(source, health);
        self.risk_engine
            .set_external_guard_blocked(self.market_data_health.any_unhealthy());

        if let Some(signal) = signal {
            self.push_quality_event(QualityEventRecord {
                ts_ms: now_ts_ms,
                source,
                health,
                signal: signal.clone(),
            });
            self.emit_storage_event(
                "market_data",
                "market_data.quality_signal",
                now_ts_ms,
                quality_signal_storage_payload(source, health, &signal),
            );
        }
    }

    pub fn ingest_market_stream<S: MarketEventStream>(
        &mut self,
        stream: &mut S,
        now_ts_ms: i64,
        max_events: usize,
    ) -> MarketDataIngestResult {
        let mut result = MarketDataIngestResult::default();
        if max_events == 0 {
            return result;
        }

        while result.consumed_events < max_events {
            let event = match stream.poll_next(now_ts_ms) {
                Some(event) => event,
                None => break,
            };
            result.consumed_events += 1;

            if event.kind == MarketEventKind::QualitySignal {
                match parse_quality_signal_payload(event.source, &event.payload_json) {
                    Ok((signal, health)) => {
                        self.on_market_data_update(
                            event.source,
                            health,
                            Some(signal),
                            event.ingest_ts_ms,
                        );
                        result.quality_updates += 1;
                    }
                    Err(err) => {
                        result.parse_errors += 1;
                        self.push_market_data_failure(format!(
                            "ts={} source={:?} kind=quality_signal err={err}",
                            event.ingest_ts_ms, event.source
                        ));
                    }
                }
                continue;
            }

            if self.pending_market_events.len() >= MARKET_EVENT_BUFFER_LIMIT {
                self.pending_market_events.pop_front();
                self.dropped_market_events = self.dropped_market_events.saturating_add(1);
                result.dropped_events += 1;
            }
            self.pending_market_events.push_back(event);
            result.forwarded_events += 1;
        }

        result
    }

    pub fn risk_engine(&self) -> &RiskEngine {
        &self.risk_engine
    }

    pub fn notifier(&self) -> &N {
        &self.notifier
    }

    pub fn set_execution_port(&mut self, execution_port: Box<dyn ExecutionPort>) {
        self.execution_port = Some(execution_port);
    }

    pub fn pending_execution(&self) -> &[ExecutionRequest] {
        &self.pending_execution
    }

    pub fn take_pending_execution(&mut self) -> Vec<ExecutionRequest> {
        core::mem::take(&mut self.pending_execution)
    }

    pub fn process_pending_execution(&mut self, now_ts_ms: i64) {
        self.dispatch_pending_execution(now_ts_ms);
    }

    pub fn pending_market_events(&self) -> &VecDeque<NormalizedEvent> {
        &self.pending_market_events
    }

    pub fn take_pending_market_events(&mut self) -> Vec<NormalizedEvent> {
        self.pending_market_events.drain(..).collect()
    }

    pub fn dropped_market_events(&self) -> usize {
        self.dropped_market_events
    }

    pub fn market_data_failures(&self) -> &[String] {
        &self.market_data_failures
    }

    pub fn alert_failures(&self) -> &[String] {
        &self.alert_failures
    }

    pub fn execution_failures(&self) -> &[String] {
        &self.execution_failures
    }

    pub fn storage_failures(&self) -> &[String] {
        &self.storage_failures
    }

    pub fn dropped_alerts(&self) -> usize {
        self.dropped_alerts
    }

    pub fn market_data_health(&self) -> MarketDataHealthSnapshot {
        self.market_data_health
    }

    pub fn quality_event_log(&self) -> &[QualityEventRecord] {
        &self.quality_event_log
    }

    pub fn entry_blocked_by_market_data(&self) -> bool {
        self.risk_engine.external_guard_blocked()
    }

    fn dispatch_alerts(&mut self) -> usize {
        let mut queue = core::mem::take(&mut self.pending_alert_retry);
        for alert in self.risk_engine.take_pending_alerts() {
            queue.push_back(PendingAlertDelivery { alert, attempts: 0 });
        }

        let mut failures = 0_usize;
        while let Some(mut pending) = queue.pop_front() {
            if let Err(err) = self.notifier.send_risk_alert(&pending.alert) {
                failures += 1;
                let next_attempt = pending.attempts.saturating_add(1);
                self.push_alert_failure(format!(
                    "ts={} trigger={} attempt={} err={err}",
                    pending.alert.ts, pending.alert.trigger, next_attempt
                ));
                pending.attempts = next_attempt;

                if pending.attempts < ALERT_MAX_RETRY_ATTEMPTS {
                    if self.pending_alert_retry.len() < ALERT_RETRY_QUEUE_LIMIT {
                        self.pending_alert_retry.push_back(pending);
                    } else {
                        self.dropped_alerts = self.dropped_alerts.saturating_add(1);
                        self.push_alert_failure("err=retry_queue_full alert_dropped=1".to_string());
                    }
                } else {
                    self.dropped_alerts = self.dropped_alerts.saturating_add(1);
                    self.push_alert_failure(format!(
                        "ts={} trigger={} attempt={} err=max_retry_exceeded alert_dropped=1",
                        pending.alert.ts, pending.alert.trigger, pending.attempts
                    ));
                }
            }
        }
        failures
    }

    fn push_alert_failure(&mut self, entry: String) {
        if self.alert_failures.len() >= ALERT_FAILURE_LOG_LIMIT {
            self.alert_failures.remove(0);
        }
        self.alert_failures.push(entry);
    }

    fn push_quality_event(&mut self, event: QualityEventRecord) {
        if self.quality_event_log.len() >= QUALITY_EVENT_LOG_LIMIT {
            self.quality_event_log.remove(0);
        }
        self.quality_event_log.push(event);
    }

    fn push_market_data_failure(&mut self, entry: String) {
        if self.market_data_failures.len() >= MARKET_DATA_FAILURE_LOG_LIMIT {
            self.market_data_failures.remove(0);
        }
        self.market_data_failures.push(entry);
    }

    fn dispatch_pending_execution(&mut self, now_ts_ms: i64) {
        let Some(mut execution_port) = self.execution_port.take() else {
            return;
        };
        let pending = core::mem::take(&mut self.pending_execution);
        let mut failure_entries = Vec::new();
        for request in pending {
            self.emit_storage_event(
                "execution",
                "execution.submit_request",
                now_ts_ms,
                serde_json::json!({
                    "intent_id": &request.intent_id,
                    "market_id": &request.market_id,
                    "signal_id": &request.signal_id,
                    "notional_usd": request.notional_usd,
                }),
            );
            match execution_port.submit_pending(request.clone(), now_ts_ms) {
                Ok(()) => {
                    self.emit_storage_event(
                        "execution",
                        "execution.submit_accepted",
                        now_ts_ms,
                        serde_json::json!({
                            "intent_id": &request.intent_id,
                            "market_id": &request.market_id,
                            "signal_id": &request.signal_id,
                            "notional_usd": request.notional_usd,
                        }),
                    );
                }
                Err(err) => {
                    let intent_id = request.intent_id.clone();
                    let signal_id = request.signal_id.clone();
                    self.pending_execution.push(request);
                    failure_entries.push(format!(
                        "ts={} intent_id={} signal_id={} err={err}",
                        now_ts_ms, intent_id, signal_id
                    ));
                    self.emit_storage_event(
                        "execution",
                        "execution.submit_failed",
                        now_ts_ms,
                        serde_json::json!({
                            "intent_id": intent_id,
                            "signal_id": signal_id,
                            "error": err,
                        }),
                    );
                }
            }
        }
        self.execution_port = Some(execution_port);
        for entry in failure_entries {
            self.push_execution_failure(entry);
        }
    }

    fn push_execution_failure(&mut self, entry: String) {
        if self.execution_failures.len() >= EXECUTION_FAILURE_LOG_LIMIT {
            self.execution_failures.remove(0);
        }
        self.execution_failures.push(entry);
    }

    fn push_storage_failure(&mut self, entry: String) {
        if self.storage_failures.len() >= STORAGE_FAILURE_LOG_LIMIT {
            self.storage_failures.remove(0);
        }
        self.storage_failures.push(entry);
    }

    fn emit_storage_event(
        &mut self,
        subsystem: &str,
        event_type: &str,
        event_ts_ms: i64,
        payload: serde_json::Value,
    ) {
        if self.storage_sink.is_none() {
            return;
        }
        let Some(run_id) = self.storage_run_id.clone() else {
            return;
        };
        let payload_json = match serde_json::to_string(&payload) {
            Ok(value) => value,
            Err(err) => {
                self.push_storage_failure(format!(
                    "event_type={} err=payload_serialize_failed:{err}",
                    event_type
                ));
                return;
            }
        };
        self.storage_event_seq = self.storage_event_seq.saturating_add(1);
        let event = TradingCycleStorageEvent {
            event_id: format!(
                "{}:{}:{}",
                run_id,
                sanitize_event_type_for_id(event_type),
                self.storage_event_seq
            ),
            run_id,
            subsystem: subsystem.to_string(),
            event_type: event_type.to_string(),
            event_ts_ms,
            ingest_ts_ms: event_ts_ms,
            schema_version: STORAGE_EVENT_SCHEMA_VERSION,
            payload_json,
        };
        let Some(storage_sink) = self.storage_sink.as_mut() else {
            return;
        };
        if let Err(err) = storage_sink.append_event(event) {
            self.push_storage_failure(format!("event_type={} err={err}", event_type));
        }
    }
}

fn quality_signal_storage_payload(
    source: FeedSource,
    health: FeedHealthState,
    signal: &QualitySignal,
) -> serde_json::Value {
    let signal_payload = match signal {
        QualitySignal::StaleFeed {
            source: signal_source,
            stale_for_ms,
        } => serde_json::json!({
            "signal_type": "STALE_FEED",
            "signal_source": format!("{signal_source:?}"),
            "stale_for_ms": stale_for_ms,
        }),
        QualitySignal::FeedRecovered {
            source: signal_source,
        } => serde_json::json!({
            "signal_type": "FEED_RECOVERED",
            "signal_source": format!("{signal_source:?}"),
        }),
    };
    serde_json::json!({
        "source": format!("{source:?}"),
        "health": format!("{health:?}"),
        "signal": signal_payload,
    })
}

fn sanitize_event_type_for_id(event_type: &str) -> String {
    event_type
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

fn parse_quality_signal_payload(
    source: FeedSource,
    payload_json: &str,
) -> Result<(QualitySignal, FeedHealthState), String> {
    let payload: serde_json::Value =
        serde_json::from_str(payload_json).map_err(|err| format!("invalid json payload: {err}"))?;
    let signal_type = payload
        .get("signal_type")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "missing field: signal_type".to_string())?
        .trim()
        .to_ascii_uppercase();

    match signal_type.as_str() {
        "STALE_FEED" => {
            let stale_for_ms = match payload.get("stale_for_ms") {
                None => 0_u64,
                Some(value) => value
                    .as_u64()
                    .ok_or_else(|| "invalid field: stale_for_ms".to_string())?,
            };
            let health = match payload
                .get("health_state")
                .and_then(serde_json::Value::as_str)
            {
                Some(raw) => parse_health_state(raw)?,
                None => FeedHealthState::Degraded,
            };
            Ok((
                QualitySignal::StaleFeed {
                    source,
                    stale_for_ms,
                },
                health,
            ))
        }
        "FEED_RECOVERED" => {
            let health = match payload
                .get("health_state")
                .and_then(serde_json::Value::as_str)
            {
                Some(raw) => parse_health_state(raw)?,
                None => FeedHealthState::Healthy,
            };
            Ok((QualitySignal::FeedRecovered { source }, health))
        }
        _ => Err(format!("unsupported signal_type: {signal_type}")),
    }
}

fn parse_health_state(value: &str) -> Result<FeedHealthState, String> {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "bootstrapping" => Ok(FeedHealthState::Bootstrapping),
        "healthy" => Ok(FeedHealthState::Healthy),
        "degraded" => Ok(FeedHealthState::Degraded),
        "unhealthy" => Ok(FeedHealthState::Unhealthy),
        _ => Err(format!("unsupported health_state: {value}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::{
        ExecutionAlert, ExecutionAlertNotifier, ExecutionConfig, ExecutionIntentKind,
        ExecutionStateStore, ExecutionStatus, OrderPlannerVenueCapabilities, PaperExecutionGateway,
        PaperExecutionGatewayConfig, TradingCycleExecutionEngine,
    };
    use crate::notifier::{InMemoryNotifier, NotifierError};
    use crate::risk::{
        ForceExitReason, PauseReason, ReasonCode, RiskAlertKind, RiskConfig, RiskState,
    };
    use crate::signal::{
        DecisionAction, ExitProfile, FeatureBuilder, SignalConfig, SignalDecision,
        SignalDecisionEngine, SkipReason,
    };
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct FlakyNotifier {
        fail_calls_remaining: usize,
        sent_alerts: Vec<RiskAlert>,
    }

    impl FlakyNotifier {
        fn new(fail_calls_remaining: usize) -> Self {
            Self {
                fail_calls_remaining,
                sent_alerts: Vec::new(),
            }
        }
    }

    impl AlertNotifier for FlakyNotifier {
        fn send_risk_alert(&mut self, alert: &RiskAlert) -> Result<(), NotifierError> {
            if self.fail_calls_remaining > 0 {
                self.fail_calls_remaining -= 1;
                return Err(NotifierError::Api("forced_send_failure".to_string()));
            }
            self.sent_alerts.push(alert.clone());
            Ok(())
        }
    }

    struct AlwaysFailNotifier;

    impl AlertNotifier for AlwaysFailNotifier {
        fn send_risk_alert(&mut self, _alert: &RiskAlert) -> Result<(), NotifierError> {
            Err(NotifierError::Api("forced_send_failure".to_string()))
        }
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

    struct SharedExecutionPort {
        engine: Arc<
            Mutex<
                TradingCycleExecutionEngine<PaperExecutionGateway, InMemoryExecutionAlertNotifier>,
            >,
        >,
    }

    impl ExecutionPort for SharedExecutionPort {
        fn submit_pending(
            &mut self,
            request: ExecutionRequest,
            now_ts_ms: i64,
        ) -> Result<(), String> {
            self.engine
                .lock()
                .expect("lock execution engine")
                .process_entry_request(request, now_ts_ms)
                .map_err(|err| err.to_string())
        }
    }

    fn risk_engine() -> RiskEngine {
        RiskEngine::new(RiskConfig::default(), 1_000).expect("risk engine init")
    }

    fn snapshot(equity: f64) -> AccountSnapshot {
        AccountSnapshot {
            equity_usd: equity,
            day_start_equity_usd: 1_000.0,
            open_exposure_usd: 0.0,
        }
    }

    fn intent(loss: f64, notional: f64) -> OrderIntent {
        OrderIntent {
            intent_id: "intent-1".to_string(),
            market_id: "btc-5m".to_string(),
            signal_id: "signal-1".to_string(),
            estimated_loss_usd: loss,
            notional_usd: notional,
        }
    }

    fn signal_decision(action: DecisionAction, notional_usd: f64) -> SignalDecision {
        SignalDecision {
            decision_id: "sig-1".to_string(),
            signal_ts_ms: 10_000,
            market_id: "btc-5m".to_string(),
            action,
            reason: if action == DecisionAction::Skip {
                Some(SkipReason::EdgeTooSmall)
            } else {
                None
            },
            fair_prob_up: 0.54,
            market_prob_up: 0.50,
            edge_bps: 40,
            suggested_notional_usd: notional_usd,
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

    struct MockMarketEventStream {
        events: VecDeque<NormalizedEvent>,
    }

    impl MockMarketEventStream {
        fn new(events: Vec<NormalizedEvent>) -> Self {
            Self {
                events: events.into(),
            }
        }
    }

    impl MarketEventStream for MockMarketEventStream {
        fn poll_next(&mut self, _now_ms: i64) -> Option<NormalizedEvent> {
            self.events.pop_front()
        }
    }

    fn normalized_event(
        source: FeedSource,
        kind: MarketEventKind,
        ingest_seq: u64,
        payload_json: &str,
    ) -> NormalizedEvent {
        NormalizedEvent {
            source,
            kind,
            market_id: Some("btc-5m".to_string()),
            symbol: None,
            event_ts_ms: 10_000 + ingest_seq as i64,
            ingest_ts_ms: 10_100 + ingest_seq as i64,
            ingest_seq,
            payload_json: payload_json.to_string(),
        }
    }

    #[test]
    fn queues_execution_when_pre_trade_checks_pass() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let result = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(1_000.0), 1_010);

        assert_eq!(result.decision.decision, DecisionKind::Allow);
        assert!(result.execution_queued);
        assert_eq!(cycle.pending_execution().len(), 1);
    }

    #[test]
    fn process_signal_decision_maps_long_into_execution_request() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let decision = signal_decision(DecisionAction::LongYes, 25.0);

        let result = cycle
            .process_signal_decision(&decision, &snapshot(1_000.0), 1_010)
            .expect("signal mapping")
            .expect("entry result");
        assert!(result.execution_queued);
        assert_eq!(cycle.pending_execution().len(), 1);
    }

    #[test]
    fn process_signal_decision_skip_does_not_queue_execution() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let decision = signal_decision(DecisionAction::Skip, 0.0);

        let result = cycle
            .process_signal_decision(&decision, &snapshot(1_000.0), 1_010)
            .expect("signal mapping");
        assert!(result.is_none());
        assert!(cycle.pending_execution().is_empty());
    }

    #[test]
    fn rejects_before_execution_and_sends_pause_alert() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let result = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(900.0), 1_020);

        assert_eq!(result.decision.decision, DecisionKind::Reject);
        assert_eq!(
            result.decision.reason_code,
            Some(ReasonCode::DailyStopBreached)
        );
        assert!(!result.execution_queued);
        assert_eq!(cycle.pending_execution().len(), 0);
        assert_eq!(cycle.notifier().sent_alerts.len(), 1);
    }

    #[test]
    fn sends_resume_alert_after_manual_resume() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let _ = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(900.0), 1_020);

        let resume = cycle.resume_trading("risk reviewed", 1_030);
        assert_eq!(resume, Ok(0));
        assert_eq!(cycle.notifier().sent_alerts.len(), 2);
        assert_eq!(cycle.risk_engine().state(), RiskState::Running);
    }

    #[test]
    fn integration_daily_stop_pause_resume_flow() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());

        let first_try = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(900.0), 1_100);
        assert_eq!(first_try.decision.decision, DecisionKind::Reject);
        assert_eq!(
            first_try.decision.reason_code,
            Some(ReasonCode::DailyStopBreached)
        );
        assert_eq!(
            cycle.risk_engine().state(),
            RiskState::PausedManualConfirm {
                reason: PauseReason::DailyStopBreached,
                since_ts: 1_100,
            }
        );
        assert_eq!(cycle.notifier().sent_alerts.len(), 1);
        assert_eq!(cycle.notifier().sent_alerts[0].kind, RiskAlertKind::Paused);

        let blocked_try = cycle.process_entry_signal(&intent(1.0, 10.0), &snapshot(1_000.0), 1_101);
        assert_eq!(blocked_try.decision.decision, DecisionKind::Reject);
        assert_eq!(
            blocked_try.decision.reason_code,
            Some(ReasonCode::StateNotRunning)
        );

        let resume = cycle.resume_trading("daily stop reviewed", 1_102);
        assert_eq!(resume, Ok(0));
        assert_eq!(cycle.notifier().sent_alerts.len(), 2);
        assert_eq!(cycle.notifier().sent_alerts[1].kind, RiskAlertKind::Resumed);

        let after_resume =
            cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(1_000.0), 1_103);
        assert_eq!(after_resume.decision.decision, DecisionKind::Allow);
        assert!(after_resume.execution_queued);
    }

    #[test]
    fn integration_signal_risk_execution_path_fills_without_manual_pending_drain() {
        let execution_cfg = ExecutionConfig::default();
        let execution_gateway =
            PaperExecutionGateway::new(PaperExecutionGatewayConfig::default()).expect("gateway");
        let execution_engine = TradingCycleExecutionEngine::new(
            &execution_cfg,
            OrderPlannerVenueCapabilities::default(),
            ExecutionStateStore::in_memory(),
            execution_gateway,
            InMemoryExecutionAlertNotifier::default(),
            5_000,
        )
        .expect("execution engine");
        let shared_engine = Arc::new(Mutex::new(execution_engine));
        let execution_port = SharedExecutionPort {
            engine: Arc::clone(&shared_engine),
        };

        let mut cycle = TradingCycle::with_execution_port(
            risk_engine(),
            InMemoryNotifier::default(),
            Box::new(execution_port),
        );
        let decision = signal_decision(DecisionAction::LongYes, 25.0);

        let result = cycle
            .process_signal_decision(&decision, &snapshot(1_000.0), 10_500)
            .expect("signal mapping")
            .expect("entry result");
        assert!(result.execution_queued);
        assert!(cycle.pending_execution().is_empty());
        assert!(cycle.execution_failures().is_empty());

        let execution_engine = shared_engine.lock().expect("lock execution engine");
        assert!(execution_engine.failures().is_empty());
        assert_eq!(execution_engine.final_reports().len(), 1);
        assert_eq!(
            execution_engine.final_reports()[0].final_status,
            ExecutionStatus::Filled
        );
        assert_eq!(
            execution_engine
                .metrics()
                .request_count(ExecutionIntentKind::Entry, ExecutionStatus::Filled),
            1
        );
    }

    #[test]
    fn integration_loss_streak_pause_resume_flow() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let stable_snapshot = snapshot(1_000.0);

        cycle.on_trade_closed(-1.0, &stable_snapshot, 1_200);
        cycle.on_trade_closed(-1.0, &stable_snapshot, 1_201);
        cycle.on_trade_closed(-1.0, &stable_snapshot, 1_202);

        assert_eq!(
            cycle.risk_engine().state(),
            RiskState::PausedManualConfirm {
                reason: PauseReason::ConsecutiveLossesBreached,
                since_ts: 1_202,
            }
        );
        assert_eq!(cycle.notifier().sent_alerts.len(), 1);
        assert_eq!(cycle.notifier().sent_alerts[0].kind, RiskAlertKind::Paused);

        let blocked_try = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(1_000.0), 1_203);
        assert_eq!(blocked_try.decision.decision, DecisionKind::Reject);
        assert_eq!(
            blocked_try.decision.reason_code,
            Some(ReasonCode::StateNotRunning)
        );

        let resume = cycle.resume_trading("loss streak reviewed", 1_204);
        assert_eq!(resume, Ok(0));
        assert_eq!(cycle.notifier().sent_alerts.len(), 2);
        assert_eq!(cycle.notifier().sent_alerts[1].kind, RiskAlertKind::Resumed);

        let after_resume =
            cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(1_000.0), 1_205);
        assert_eq!(after_resume.decision.decision, DecisionKind::Allow);
        assert!(after_resume.execution_queued);
    }

    #[test]
    fn blocks_entry_when_market_data_guard_is_unhealthy_and_recovers_after_feed_recovered() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        cycle.on_market_data_update(
            FeedSource::Polymarket,
            FeedHealthState::Unhealthy,
            Some(QualitySignal::StaleFeed {
                source: FeedSource::Polymarket,
                stale_for_ms: 11_000,
            }),
            1_300,
        );

        assert!(cycle.entry_blocked_by_market_data());
        let blocked = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(1_000.0), 1_301);
        assert_eq!(blocked.decision.decision, DecisionKind::Reject);
        assert_eq!(
            blocked.decision.reason_code,
            Some(ReasonCode::ExternalGuardBlocked)
        );
        assert!(!blocked.execution_queued);

        cycle.on_market_data_update(
            FeedSource::Polymarket,
            FeedHealthState::Healthy,
            Some(QualitySignal::FeedRecovered {
                source: FeedSource::Polymarket,
            }),
            1_302,
        );

        assert!(!cycle.entry_blocked_by_market_data());
        let after_recovery =
            cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(1_000.0), 1_303);
        assert_eq!(after_recovery.decision.decision, DecisionKind::Allow);
        assert!(after_recovery.execution_queued);
        assert_eq!(cycle.quality_event_log().len(), 2);
    }

    #[test]
    fn market_data_guard_stays_blocked_while_any_source_is_unhealthy() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());

        cycle.on_market_data_update(
            FeedSource::Polymarket,
            FeedHealthState::Unhealthy,
            Some(QualitySignal::StaleFeed {
                source: FeedSource::Polymarket,
                stale_for_ms: 9_000,
            }),
            1_400,
        );
        cycle.on_market_data_update(
            FeedSource::Replay,
            FeedHealthState::Unhealthy,
            Some(QualitySignal::StaleFeed {
                source: FeedSource::Replay,
                stale_for_ms: 9_100,
            }),
            1_401,
        );
        assert!(cycle.entry_blocked_by_market_data());

        cycle.on_market_data_update(
            FeedSource::Polymarket,
            FeedHealthState::Healthy,
            Some(QualitySignal::FeedRecovered {
                source: FeedSource::Polymarket,
            }),
            1_402,
        );
        assert!(cycle.entry_blocked_by_market_data());

        cycle.on_market_data_update(
            FeedSource::Replay,
            FeedHealthState::Healthy,
            Some(QualitySignal::FeedRecovered {
                source: FeedSource::Replay,
            }),
            1_403,
        );
        assert!(!cycle.entry_blocked_by_market_data());
    }

    #[test]
    fn quality_event_log_is_bounded() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        for idx in 0..(QUALITY_EVENT_LOG_LIMIT + 5) {
            let ts = 5_000 + idx as i64;
            cycle.on_market_data_update(
                FeedSource::Polymarket,
                FeedHealthState::Unhealthy,
                Some(QualitySignal::StaleFeed {
                    source: FeedSource::Polymarket,
                    stale_for_ms: 10_000 + idx as u64,
                }),
                ts,
            );
        }

        assert_eq!(cycle.quality_event_log().len(), QUALITY_EVENT_LOG_LIMIT);
    }

    #[test]
    fn ingest_market_stream_routes_non_quality_events_to_pending_queue() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let trade = normalized_event(
            FeedSource::Polymarket,
            MarketEventKind::Trade,
            1,
            "{\"type\":\"trade\"}",
        );
        let reference = normalized_event(
            FeedSource::BtcReference,
            MarketEventKind::ReferencePrice,
            2,
            "{\"symbol\":\"BTCUSDT\",\"price_usd\":65000.0}",
        );
        let mut stream = MockMarketEventStream::new(vec![trade.clone(), reference.clone()]);

        let result = cycle.ingest_market_stream(&mut stream, 20_000, 100);
        assert_eq!(
            result,
            MarketDataIngestResult {
                consumed_events: 2,
                forwarded_events: 2,
                quality_updates: 0,
                parse_errors: 0,
                dropped_events: 0,
            }
        );
        assert_eq!(cycle.pending_market_events().len(), 2);
        let pending = cycle.take_pending_market_events();
        assert_eq!(pending, vec![trade, reference]);
    }

    #[test]
    fn ingest_market_stream_applies_quality_events_to_guard_state() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let stale = normalized_event(
            FeedSource::Polymarket,
            MarketEventKind::QualitySignal,
            1,
            "{\"signal_type\":\"STALE_FEED\",\"health_state\":\"unhealthy\",\"stale_for_ms\":12000}",
        );
        let recovered = normalized_event(
            FeedSource::Polymarket,
            MarketEventKind::QualitySignal,
            2,
            "{\"signal_type\":\"FEED_RECOVERED\",\"health_state\":\"healthy\"}",
        );
        let mut stream = MockMarketEventStream::new(vec![stale, recovered]);

        let first = cycle.ingest_market_stream(&mut stream, 21_000, 1);
        assert_eq!(first.consumed_events, 1);
        assert_eq!(first.quality_updates, 1);
        assert!(cycle.entry_blocked_by_market_data());

        let second = cycle.ingest_market_stream(&mut stream, 21_001, 1);
        assert_eq!(second.consumed_events, 1);
        assert_eq!(second.quality_updates, 1);
        assert!(!cycle.entry_blocked_by_market_data());
        assert_eq!(cycle.quality_event_log().len(), 2);
    }

    #[test]
    fn ingest_market_stream_tracks_payload_parse_errors_for_quality_events() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let broken_quality = normalized_event(
            FeedSource::Replay,
            MarketEventKind::QualitySignal,
            1,
            "{\"signal_type\":\"STALE_FEED\",\"stale_for_ms\":\"bad\"}",
        );
        let mut stream = MockMarketEventStream::new(vec![broken_quality]);

        let result = cycle.ingest_market_stream(&mut stream, 22_000, 10);
        assert_eq!(result.consumed_events, 1);
        assert_eq!(result.quality_updates, 0);
        assert_eq!(result.parse_errors, 1);
        assert_eq!(cycle.quality_event_log().len(), 0);
        assert_eq!(cycle.market_data_failures().len(), 1);
    }

    #[test]
    fn integration_market_data_signal_trading_cycle_blocks_bad_entries_and_recovers() {
        let mut signal_cfg = SignalConfig::default();
        signal_cfg.warmup_events = 1;
        signal_cfg.fair_value_bias = 1.2;
        signal_cfg.fair_value_momentum_weight = 0.0;
        signal_cfg.fair_value_imbalance_weight = 0.0;
        signal_cfg.fair_value_volatility_weight = 0.0;
        signal_cfg.fair_value_spread_weight = 0.0;

        let mut feature_builder = FeatureBuilder::new(&signal_cfg).expect("feature builder init");
        let signal_engine = SignalDecisionEngine::new(&signal_cfg).expect("signal engine init");
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let account = snapshot(1_000.0);
        let mut applied_quality_events = 0_usize;

        let stale = normalized_event(
            FeedSource::Polymarket,
            MarketEventKind::QualitySignal,
            1,
            "{\"signal_type\":\"STALE_FEED\",\"health_state\":\"unhealthy\",\"stale_for_ms\":12000}",
        );
        let stale_phase_trade = normalized_event(
            FeedSource::Polymarket,
            MarketEventKind::Trade,
            2,
            "{\"market_prob_up_bps\":5000,\"mid_price_bps\":5000,\"spread_bps\":10,\"bid_liquidity_usd\":3000.0,\"ask_liquidity_usd\":3000.0}",
        );
        let mut stale_stream = MockMarketEventStream::new(vec![stale, stale_phase_trade]);

        let stale_ingest = cycle.ingest_market_stream(&mut stale_stream, 30_000, 10);
        assert_eq!(stale_ingest.quality_updates, 1);
        assert_eq!(stale_ingest.forwarded_events, 1);
        assert!(cycle.entry_blocked_by_market_data());

        for record in cycle
            .quality_event_log()
            .iter()
            .skip(applied_quality_events)
        {
            signal_engine.on_quality_signal(&record.signal);
        }
        applied_quality_events = cycle.quality_event_log().len();

        let stale_pending = cycle.take_pending_market_events();
        assert_eq!(stale_pending.len(), 1);
        let stale_snapshot = feature_builder
            .on_event(&stale_pending[0])
            .expect("stale phase market event");
        let stale_decision = signal_engine.evaluate(&stale_snapshot);
        assert_eq!(stale_decision.action, DecisionAction::Skip);
        assert_eq!(stale_decision.reason, Some(SkipReason::StaleFeed));

        let stale_result = cycle
            .process_signal_decision(&stale_decision, &account, 30_001)
            .expect("stale signal decision processing");
        assert!(stale_result.is_none());
        assert!(cycle.pending_execution().is_empty());

        let recovered = normalized_event(
            FeedSource::Polymarket,
            MarketEventKind::QualitySignal,
            3,
            "{\"signal_type\":\"FEED_RECOVERED\",\"health_state\":\"healthy\"}",
        );
        let recovered_phase_trade = normalized_event(
            FeedSource::Polymarket,
            MarketEventKind::Trade,
            4,
            "{\"market_prob_up_bps\":5050,\"mid_price_bps\":5060,\"spread_bps\":8,\"bid_liquidity_usd\":3200.0,\"ask_liquidity_usd\":3100.0}",
        );
        let mut recovered_stream =
            MockMarketEventStream::new(vec![recovered, recovered_phase_trade]);

        let recovered_ingest = cycle.ingest_market_stream(&mut recovered_stream, 31_000, 10);
        assert_eq!(recovered_ingest.quality_updates, 1);
        assert_eq!(recovered_ingest.forwarded_events, 1);
        assert!(!cycle.entry_blocked_by_market_data());

        for record in cycle
            .quality_event_log()
            .iter()
            .skip(applied_quality_events)
        {
            signal_engine.on_quality_signal(&record.signal);
        }

        let recovered_pending = cycle.take_pending_market_events();
        assert_eq!(recovered_pending.len(), 1);
        let recovered_snapshot = feature_builder
            .on_event(&recovered_pending[0])
            .expect("recovered phase market event");
        let recovered_decision = signal_engine.evaluate(&recovered_snapshot);
        assert_eq!(recovered_decision.action, DecisionAction::LongYes);
        assert_eq!(recovered_decision.reason, None);

        let recovered_result = cycle
            .process_signal_decision(&recovered_decision, &account, 31_001)
            .expect("recovered signal decision processing")
            .expect("entry process result");
        assert!(recovered_result.execution_queued);
        assert_eq!(recovered_result.decision.decision, DecisionKind::Allow);
        assert_eq!(cycle.pending_execution().len(), 1);
    }

    #[test]
    fn integration_time_stop_force_exit_flow() {
        let mut cycle = TradingCycle::new(risk_engine(), InMemoryNotifier::default());
        let positions = vec![
            PositionSnapshot {
                position_id: "old-pos".to_string(),
                opened_at_ts: 1_000,
                is_open: true,
            },
            PositionSnapshot {
                position_id: "fresh-pos".to_string(),
                opened_at_ts: 1_020,
                is_open: true,
            },
        ];

        let result = cycle.on_timer_tick(&positions, 1_031);

        assert_eq!(result.alert_delivery_failures, 0);
        assert_eq!(result.exits.len(), 1);
        assert_eq!(result.exits[0].position_id, "old-pos");
        assert_eq!(result.exits[0].reason, ForceExitReason::TimeStop30s);
    }

    #[test]
    fn on_equity_update_returns_alert_delivery_failures() {
        let mut cycle = TradingCycle::new(risk_engine(), FlakyNotifier::new(1));
        let failures = cycle.on_equity_update(&snapshot(900.0), 2_000);

        assert_eq!(failures, 1);
        assert_eq!(cycle.alert_failures().len(), 1);
    }

    #[test]
    fn retry_queue_redelivers_failed_alert_on_next_dispatch() {
        let mut cycle = TradingCycle::new(risk_engine(), FlakyNotifier::new(1));
        let first = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(900.0), 2_100);
        assert_eq!(first.alert_delivery_failures, 1);
        assert_eq!(cycle.notifier().sent_alerts.len(), 0);

        let second = cycle.on_equity_update(&snapshot(1_000.0), 2_101);
        assert_eq!(second, 0);
        assert_eq!(cycle.notifier().sent_alerts.len(), 1);
    }

    #[test]
    fn resume_trading_propagates_alert_delivery_failures() {
        let mut cycle = TradingCycle::new(risk_engine(), AlwaysFailNotifier);
        let _ = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(900.0), 2_200);

        let failures = cycle
            .resume_trading("operator-confirmed", 2_201)
            .expect("resume should succeed");
        assert_eq!(failures, 2);
    }

    #[test]
    fn alert_failure_log_is_bounded() {
        let mut cycle = TradingCycle::new(risk_engine(), AlwaysFailNotifier);
        for idx in 0..(ALERT_FAILURE_LOG_LIMIT + 20) {
            let ts = 3_000 + (idx as i64 * 2);
            let _ = cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(900.0), ts);
            let _ = cycle.resume_trading("operator-confirmed", ts + 1);
        }

        assert_eq!(cycle.alert_failures().len(), ALERT_FAILURE_LOG_LIMIT);
        assert!(cycle.dropped_alerts() > 0);
    }
}
