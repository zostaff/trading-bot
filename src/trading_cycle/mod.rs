use crate::market_data::{
    FeedHealthState, FeedSource, MarketEventKind, MarketEventStream, NormalizedEvent, QualitySignal,
};
use crate::notifier::AlertNotifier;
use crate::risk::{
    AccountSnapshot, DecisionKind, ForceExitSignal, OrderIntent, PositionSnapshot, RiskAlert,
    RiskDecision, RiskEngine, RiskError,
};
use std::collections::VecDeque;

const ALERT_FAILURE_LOG_LIMIT: usize = 500;
const ALERT_RETRY_QUEUE_LIMIT: usize = 256;
const ALERT_MAX_RETRY_ATTEMPTS: u8 = 3;
const QUALITY_EVENT_LOG_LIMIT: usize = 1_000;
const MARKET_EVENT_BUFFER_LIMIT: usize = 50_000;
const MARKET_DATA_FAILURE_LOG_LIMIT: usize = 500;

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionRequest {
    pub intent_id: String,
    pub market_id: String,
    pub signal_id: String,
    pub notional_usd: f64,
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
    pending_execution: Vec<ExecutionRequest>,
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
            pending_execution: Vec::new(),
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

    pub fn process_entry_signal(
        &mut self,
        intent: &OrderIntent,
        snapshot: &AccountSnapshot,
        now_ts: i64,
    ) -> EntryProcessResult {
        let decision = self
            .risk_engine
            .evaluate_pre_trade(intent, snapshot, now_ts);
        if decision.decision == DecisionKind::Allow {
            self.pending_execution.push(ExecutionRequest {
                intent_id: intent.intent_id.clone(),
                market_id: intent.market_id.clone(),
                signal_id: intent.signal_id.clone(),
                notional_usd: intent.notional_usd,
            });
        }
        let alert_delivery_failures = self.dispatch_alerts();
        EntryProcessResult {
            decision,
            execution_queued: decision.decision == DecisionKind::Allow,
            alert_delivery_failures,
        }
    }

    pub fn on_trade_closed(
        &mut self,
        pnl_usd: f64,
        snapshot: &AccountSnapshot,
        now_ts: i64,
    ) -> usize {
        self.risk_engine.on_trade_closed(pnl_usd, snapshot, now_ts);
        self.dispatch_alerts()
    }

    pub fn on_equity_update(&mut self, snapshot: &AccountSnapshot, now_ts: i64) -> usize {
        self.risk_engine.on_equity_update(snapshot, now_ts);
        self.dispatch_alerts()
    }

    pub fn on_timer_tick(
        &mut self,
        positions: &[PositionSnapshot],
        now_ts: i64,
    ) -> TimerTickResult {
        let exits = self.risk_engine.on_timer_tick(positions, now_ts);
        let alert_delivery_failures = self.dispatch_alerts();
        TimerTickResult {
            exits,
            alert_delivery_failures,
        }
    }

    pub fn resume_trading(&mut self, operator_note: &str, now_ts: i64) -> Result<usize, RiskError> {
        self.risk_engine.resume_trading(operator_note, now_ts)?;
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
                signal,
            });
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

    pub fn pending_execution(&self) -> &[ExecutionRequest] {
        &self.pending_execution
    }

    pub fn take_pending_execution(&mut self) -> Vec<ExecutionRequest> {
        core::mem::take(&mut self.pending_execution)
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
    use crate::notifier::{InMemoryNotifier, NotifierError};
    use crate::risk::{
        ForceExitReason, PauseReason, ReasonCode, RiskAlertKind, RiskConfig, RiskState,
    };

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
