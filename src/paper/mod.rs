use crate::execution::{
    ExecutionAlert, ExecutionAlertNotifier, ExecutionConfig, ExecutionGateway,
    ExecutionGatewayError, ExecutionIntent, ExecutionIntentKind, ExecutionOrchestrator,
    ExecutionReport, ExecutionStateStore, ExecutionStatus, GatewayOrderUpdate, GatewaySubmitResult,
    OrderPlannerVenueCapabilities, PaperExecutionGateway, PaperExecutionGatewayConfig,
    RetryController, RetryDecision, TradingCycleExecutionEngine,
};
use crate::market_data::{
    DataQualityMonitor, EventNormalizer, FeedHealthState, FeedSource, MarketDataConfig,
    MarketEventKind, QualitySignal, ReplayReader, SequenceAssigner, StorageWriter,
};
use crate::notifier::InMemoryNotifier;
use crate::risk::{
    AccountSnapshot, DecisionKind, OrderIntent, PositionSnapshot, ReasonCode, RiskConfig,
    RiskError, RiskState,
};
use crate::signal::{
    DecisionAction, ExitProfile, FeatureBuilder, SignalConfig, SignalDecision,
    SignalDecisionEngine, SkipReason,
};
use crate::storage::{
    DailySummaryBuilder, EquityTimelineProjector, ExecutionDiagnosticsAggregator,
    ExecutionDiagnosticsSnapshot, GoLiveGateCriteria, GoLiveGateEvaluator, JsonlBackend,
    PaperMetricsConfig, PaperMetricsEngine, ReplayQueryFilter, ReplayQueryService, StorageConfig,
    StorageEventEnvelope, StorageRouter, StorageStream, StorageSubsystem,
    TradeLedgerProjectionInput, TradeLedgerProjector,
};
use crate::trading_cycle::{
    ExecutionRequest, TradingCycle, TradingCycleStorageEvent, TradingCycleStorageSink,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperRunValidationError {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperRunReport {
    pub decisions_total: usize,
    pub transitions_total: usize,
    pub alerts_total: usize,
    pub force_exits_total: usize,
    pub validation_passed: bool,
    pub validation_errors: Vec<PaperRunValidationError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperMarketDataReport {
    pub raw_events_written: usize,
    pub normalized_events_written: usize,
    pub quality_events_written: usize,
    pub replay_forwarded_events: usize,
    pub stale_signals: usize,
    pub recovered_signals: usize,
    pub blocked_entries: usize,
    pub allowed_entries_after_recovery: usize,
    pub validation_passed: bool,
    pub validation_errors: Vec<PaperRunValidationError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperSignalReport {
    pub replay_forwarded_events: usize,
    pub decisions_total: usize,
    pub long_yes_total: usize,
    pub long_no_total: usize,
    pub skip_total: usize,
    pub skips_by_reason: BTreeMap<SkipReason, usize>,
    pub audit_records_total: usize,
    pub validation_passed: bool,
    pub validation_errors: Vec<PaperRunValidationError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperExecutionReport {
    pub requests_total: usize,
    pub terminal_reports_total: usize,
    pub filled_total: usize,
    pub failed_total: usize,
    pub expired_total: usize,
    pub retry_scheduled_total: usize,
    pub retry_exhausted_total: usize,
    pub submit_latency_samples: usize,
    pub fill_latency_samples: usize,
    pub slippage_samples: usize,
    pub alert_failures: usize,
    pub audit_write_failures: usize,
    pub validation_passed: bool,
    pub validation_errors: Vec<PaperRunValidationError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperStorageMetricsReport {
    pub run_id: String,
    pub domain_events_total: usize,
    pub market_data_events_total: usize,
    pub signal_events_total: usize,
    pub risk_events_total: usize,
    pub execution_events_total: usize,
    pub trading_cycle_events_total: usize,
    pub trade_ledger_records_total: usize,
    pub equity_points_total: usize,
    pub reports_total: usize,
    pub dedup_hits_total: u64,
    pub gate_passed: bool,
    pub summary_gate_passed: bool,
    pub gate_failed_checks: Vec<String>,
    pub validation_passed: bool,
    pub validation_errors: Vec<PaperRunValidationError>,
}

#[derive(Default)]
struct InMemoryExecutionNotifier {
    sent_alerts: Vec<ExecutionAlert>,
}

impl ExecutionAlertNotifier for InMemoryExecutionNotifier {
    fn send_execution_alert(&mut self, alert: &ExecutionAlert) -> Result<(), String> {
        self.sent_alerts.push(alert.clone());
        Ok(())
    }
}

struct AlwaysFailSubmitGateway;

struct SharedPaperExecutionPort {
    engine:
        Arc<Mutex<TradingCycleExecutionEngine<PaperExecutionGateway, InMemoryExecutionNotifier>>>,
}

impl crate::trading_cycle::ExecutionPort for SharedPaperExecutionPort {
    fn submit_pending(&mut self, request: ExecutionRequest, now_ts_ms: i64) -> Result<(), String> {
        self.engine
            .lock()
            .expect("lock paper execution engine")
            .process_entry_request(request, now_ts_ms)
            .map_err(|err| err.to_string())
    }
}

struct StorageRouterSink {
    router: StorageRouter<JsonlBackend>,
}

impl StorageRouterSink {
    fn new(router: StorageRouter<JsonlBackend>) -> Self {
        Self { router }
    }
}

impl TradingCycleStorageSink for StorageRouterSink {
    fn append_event(&mut self, event: TradingCycleStorageEvent) -> Result<(), String> {
        let subsystem = map_storage_subsystem(&event.subsystem)?;
        let envelope = StorageEventEnvelope {
            event_id: event.event_id,
            run_id: event.run_id,
            subsystem,
            event_type: event.event_type,
            event_ts_ms: event.event_ts_ms,
            ingest_ts_ms: event.ingest_ts_ms,
            schema_version: event.schema_version,
            payload_json: event.payload_json,
        };
        self.router
            .append_event(&envelope)
            .map(|_| ())
            .map_err(|err| err.to_string())
    }
}

impl ExecutionGateway for AlwaysFailSubmitGateway {
    fn submit_taker_order(
        &mut self,
        _intent: &ExecutionIntent,
        _attempt_no: u32,
        _now_ts_ms: i64,
        _idempotency_key: &str,
    ) -> Result<(String, GatewaySubmitResult), ExecutionGatewayError> {
        Err(ExecutionGatewayError::BackendUnavailable(
            "forced_submit_failure".to_string(),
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

fn map_storage_subsystem(value: &str) -> Result<StorageSubsystem, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "market_data" => Ok(StorageSubsystem::MarketData),
        "signal" => Ok(StorageSubsystem::Signal),
        "risk" => Ok(StorageSubsystem::Risk),
        "execution" => Ok(StorageSubsystem::Execution),
        "trading_cycle" => Ok(StorageSubsystem::TradingCycle),
        "storage_metrics" => Ok(StorageSubsystem::StorageMetrics),
        other => Err(format!("unknown storage subsystem: {other}")),
    }
}

pub fn run_risk_paper_validation(start_ts: i64) -> Result<PaperRunReport, RiskError> {
    let risk_engine = crate::risk::RiskEngine::new(RiskConfig::default(), start_ts)?;
    let notifier = InMemoryNotifier::default();
    let mut cycle = TradingCycle::new(risk_engine, notifier);

    let healthy = AccountSnapshot {
        equity_usd: 1_000.0,
        day_start_equity_usd: 1_000.0,
        open_exposure_usd: 0.0,
    };
    let daily_stop = AccountSnapshot {
        equity_usd: 900.0,
        day_start_equity_usd: 1_000.0,
        open_exposure_usd: 0.0,
    };
    let intent = OrderIntent {
        intent_id: "paper-intent-1".to_string(),
        market_id: "btc-5m".to_string(),
        signal_id: "paper-signal-1".to_string(),
        estimated_loss_usd: 1.0,
        notional_usd: 25.0,
    };

    let _ = cycle.process_entry_signal(&intent, &healthy, start_ts + 1);
    let _ = cycle.process_entry_signal(&intent, &daily_stop, start_ts + 2);
    let _ = cycle.resume_trading("paper validation resume", start_ts + 3);

    cycle.on_trade_closed(-1.0, &healthy, start_ts + 4);
    cycle.on_trade_closed(-1.0, &healthy, start_ts + 5);
    cycle.on_trade_closed(-1.0, &healthy, start_ts + 6);
    let _ = cycle.resume_trading("paper validation resume after streak", start_ts + 7);

    let positions = vec![
        PositionSnapshot {
            position_id: "paper-pos-old".to_string(),
            opened_at_ts: start_ts,
            is_open: true,
        },
        PositionSnapshot {
            position_id: "paper-pos-fresh".to_string(),
            opened_at_ts: start_ts + 20,
            is_open: true,
        },
    ];
    let tick_result = cycle.on_timer_tick(&positions, start_ts + 31);
    let exits = tick_result.exits;

    let decision_audit = cycle.risk_engine().decision_audit();
    let transition_audit = cycle.risk_engine().transition_audit();
    let alerts = &cycle.notifier().sent_alerts;

    let mut errors = Vec::new();
    if decision_audit.is_empty() {
        errors.push(PaperRunValidationError {
            code: "EMPTY_DECISION_AUDIT",
            message: "No risk decisions were recorded during paper run.".to_string(),
        });
    }
    if transition_audit.is_empty() {
        errors.push(PaperRunValidationError {
            code: "EMPTY_TRANSITION_AUDIT",
            message: "No risk state transitions were recorded during paper run.".to_string(),
        });
    }
    if alerts.is_empty() {
        errors.push(PaperRunValidationError {
            code: "EMPTY_ALERT_STREAM",
            message: "No risk alerts were produced during paper run.".to_string(),
        });
    }
    if exits.is_empty() {
        errors.push(PaperRunValidationError {
            code: "MISSING_FORCE_EXIT",
            message: "Time-stop force-exit was not produced.".to_string(),
        });
    }
    if tick_result.alert_delivery_failures > 0 {
        errors.push(PaperRunValidationError {
            code: "ALERT_DELIVERY_FAILURES",
            message: format!(
                "Timer tick produced {} alert delivery failures.",
                tick_result.alert_delivery_failures
            ),
        });
    }
    if !matches!(cycle.risk_engine().state(), RiskState::Running) {
        errors.push(PaperRunValidationError {
            code: "UNEXPECTED_FINAL_STATE",
            message: "Final risk state should be RUNNING after manual resume.".to_string(),
        });
    }
    for decision in decision_audit {
        if decision.decision == crate::risk::DecisionKind::Reject && decision.reason_code.is_none()
        {
            errors.push(PaperRunValidationError {
                code: "REJECT_WITHOUT_REASON",
                message: format!("Reject decision at ts={} has no reason code.", decision.ts),
            });
            break;
        }
    }

    Ok(PaperRunReport {
        decisions_total: decision_audit.len(),
        transitions_total: transition_audit.len(),
        alerts_total: alerts.len(),
        force_exits_total: exits.len(),
        validation_passed: errors.is_empty(),
        validation_errors: errors,
    })
}

pub fn run_market_data_paper_validation(start_ts: i64) -> PaperMarketDataReport {
    let mut raw_events_written = 0_usize;
    let mut normalized_events_written = 0_usize;
    let mut quality_events_written = 0_usize;
    let mut replay_forwarded_events = 0_usize;
    let mut stale_signals = 0_usize;
    let mut recovered_signals = 0_usize;
    let mut blocked_entries = 0_usize;
    let mut allowed_entries_after_recovery = 0_usize;
    let mut errors = Vec::new();

    let run_nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let root = std::env::temp_dir().join(format!("trading-bot-paper-market-data-{run_nonce}"));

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

    let writer = match StorageWriter::from_config(&cfg) {
        Ok(writer) => writer,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "STORAGE_WRITER_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return PaperMarketDataReport {
                raw_events_written,
                normalized_events_written,
                quality_events_written,
                replay_forwarded_events,
                stale_signals,
                recovered_signals,
                blocked_entries,
                allowed_entries_after_recovery,
                validation_passed: false,
                validation_errors: errors,
            };
        }
    };
    let mut monitor = match DataQualityMonitor::from_config(&cfg) {
        Ok(monitor) => monitor,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "QUALITY_MONITOR_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return PaperMarketDataReport {
                raw_events_written,
                normalized_events_written,
                quality_events_written,
                replay_forwarded_events,
                stale_signals,
                recovered_signals,
                blocked_entries,
                allowed_entries_after_recovery,
                validation_passed: false,
                validation_errors: errors,
            };
        }
    };
    let risk_engine = match crate::risk::RiskEngine::new(RiskConfig::default(), start_ts) {
        Ok(risk_engine) => risk_engine,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "RISK_ENGINE_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return PaperMarketDataReport {
                raw_events_written,
                normalized_events_written,
                quality_events_written,
                replay_forwarded_events,
                stale_signals,
                recovered_signals,
                blocked_entries,
                allowed_entries_after_recovery,
                validation_passed: false,
                validation_errors: errors,
            };
        }
    };
    let notifier = InMemoryNotifier::default();
    let mut cycle = TradingCycle::new(risk_engine, notifier);
    let normalizer = EventNormalizer;
    let mut assigner = SequenceAssigner::default();

    let healthy = AccountSnapshot {
        equity_usd: 1_000.0,
        day_start_equity_usd: 1_000.0,
        open_exposure_usd: 0.0,
    };
    let intent = OrderIntent {
        intent_id: "paper-mdata-intent-1".to_string(),
        market_id: "btc-5m".to_string(),
        signal_id: "paper-mdata-signal-1".to_string(),
        estimated_loss_usd: 1.0,
        notional_usd: 25.0,
    };

    let live_events = vec![
        (start_ts + 100, "{\"type\":\"trade\",\"px\":65100}"),
        (start_ts + 200, "{\"type\":\"trade\",\"px\":65110}"),
    ];
    for (ingest_ts_ms, payload) in live_events {
        let raw = crate::market_data::PolymarketRawEvent {
            market_id: "btc-5m-1".to_string(),
            event_ts_ms: ingest_ts_ms,
            payload_json: payload.to_string(),
        };
        if writer
            .append_raw_event(FeedSource::Polymarket, ingest_ts_ms, payload)
            .is_ok()
        {
            raw_events_written += 1;
        }

        let normalized = match normalizer.normalize_polymarket_event(
            &raw,
            ingest_ts_ms,
            MarketEventKind::Trade,
            &mut assigner,
        ) {
            Ok(event) => event,
            Err(err) => {
                errors.push(PaperRunValidationError {
                    code: "NORMALIZE_POLYMARKET_FAILED",
                    message: err.to_string(),
                });
                continue;
            }
        };
        if writer.append_normalized_event(&normalized).is_ok() {
            normalized_events_written += 1;
        }
        let _ = monitor.observe_event(FeedSource::Polymarket, ingest_ts_ms);
    }

    let stale_check_ts = start_ts
        .saturating_add(i64::try_from(cfg.hard_stale_feed_threshold_ms).unwrap_or(0))
        .saturating_add(1_000);
    if let Some(signal) = monitor.check_source(FeedSource::Polymarket, stale_check_ts) {
        stale_signals += 1;
        if writer.append_quality_event(&signal, stale_check_ts).is_ok() {
            quality_events_written += 1;
        }
        cycle.on_market_data_update(
            FeedSource::Polymarket,
            monitor.health_state(FeedSource::Polymarket),
            Some(signal),
            stale_check_ts,
        );
    } else {
        errors.push(PaperRunValidationError {
            code: "MISSING_STALE_SIGNAL",
            message: "Expected stale signal during paper ingestion gap.".to_string(),
        });
    }

    let blocked = cycle.process_entry_signal(&intent, &healthy, stale_check_ts + 1);
    if blocked.decision.decision == DecisionKind::Reject
        && blocked.decision.reason_code == Some(ReasonCode::ExternalGuardBlocked)
    {
        blocked_entries += 1;
    }

    let recovery_ts = stale_check_ts + 100;
    let recovery_raw = crate::market_data::PolymarketRawEvent {
        market_id: "btc-5m-1".to_string(),
        event_ts_ms: recovery_ts,
        payload_json: "{\"type\":\"trade\",\"px\":65120}".to_string(),
    };
    if writer
        .append_raw_event(
            FeedSource::Polymarket,
            recovery_ts,
            "{\"type\":\"trade\",\"px\":65120}",
        )
        .is_ok()
    {
        raw_events_written += 1;
    }
    if let Ok(normalized) = normalizer.normalize_polymarket_event(
        &recovery_raw,
        recovery_ts,
        MarketEventKind::Trade,
        &mut assigner,
    ) {
        if writer.append_normalized_event(&normalized).is_ok() {
            normalized_events_written += 1;
        }
    }

    if let Some(signal) = monitor.observe_event(FeedSource::Polymarket, recovery_ts) {
        recovered_signals += 1;
        if writer.append_quality_event(&signal, recovery_ts).is_ok() {
            quality_events_written += 1;
        }
        cycle.on_market_data_update(
            FeedSource::Polymarket,
            monitor.health_state(FeedSource::Polymarket),
            Some(signal),
            recovery_ts,
        );
    } else {
        errors.push(PaperRunValidationError {
            code: "MISSING_RECOVERY_SIGNAL",
            message: "Expected FEED_RECOVERED signal after new event.".to_string(),
        });
    }

    let resumed = cycle.process_entry_signal(&intent, &healthy, recovery_ts + 1);
    if resumed.decision.decision == DecisionKind::Allow {
        allowed_entries_after_recovery += 1;
    }

    let mut replay_cfg = cfg.clone();
    replay_cfg.replay_mode = true;
    replay_cfg.replay_source_path = Some(cfg.normalized_storage_path.clone());
    match ReplayReader::from_config(&replay_cfg) {
        Ok(mut replay) => {
            let replay_result = cycle.ingest_market_stream(&mut replay, recovery_ts + 2, 10_000);
            replay_forwarded_events = replay_result.forwarded_events;
            if replay_result.parse_errors > 0 {
                errors.push(PaperRunValidationError {
                    code: "REPLAY_PARSE_ERRORS",
                    message: format!(
                        "Replay ingest produced {} parse errors.",
                        replay_result.parse_errors
                    ),
                });
            }
        }
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "REPLAY_INIT_FAILED",
                message: err.to_string(),
            });
        }
    }

    if stale_signals == 0 {
        errors.push(PaperRunValidationError {
            code: "NO_STALE_SIGNALS",
            message: "Paper ingestion did not produce stale signal.".to_string(),
        });
    }
    if recovered_signals == 0 {
        errors.push(PaperRunValidationError {
            code: "NO_RECOVERY_SIGNALS",
            message: "Paper ingestion did not produce recovery signal.".to_string(),
        });
    }
    if blocked_entries == 0 {
        errors.push(PaperRunValidationError {
            code: "NO_BLOCKED_ENTRIES",
            message: "Risk gate did not block entries during unhealthy feed.".to_string(),
        });
    }
    if allowed_entries_after_recovery == 0 {
        errors.push(PaperRunValidationError {
            code: "NO_RECOVERY_ALLOW",
            message: "Entries were not unblocked after FEED_RECOVERED.".to_string(),
        });
    }
    if replay_forwarded_events != normalized_events_written {
        errors.push(PaperRunValidationError {
            code: "REPLAY_COUNT_MISMATCH",
            message: format!(
                "Replay forwarded {} events, expected {} normalized events.",
                replay_forwarded_events, normalized_events_written
            ),
        });
    }
    if !cycle.market_data_failures().is_empty() {
        errors.push(PaperRunValidationError {
            code: "MARKET_DATA_PARSE_FAILURES",
            message: format!(
                "TradingCycle recorded {} market data ingest failures.",
                cycle.market_data_failures().len()
            ),
        });
    }

    let _ = std::fs::remove_dir_all(&root);
    PaperMarketDataReport {
        raw_events_written,
        normalized_events_written,
        quality_events_written,
        replay_forwarded_events,
        stale_signals,
        recovered_signals,
        blocked_entries,
        allowed_entries_after_recovery,
        validation_passed: errors.is_empty(),
        validation_errors: errors,
    }
}

pub fn run_signal_paper_validation(start_ts: i64) -> PaperSignalReport {
    let mut replay_forwarded_events = 0_usize;
    let mut decisions_total = 0_usize;
    let mut long_yes_total = 0_usize;
    let mut long_no_total = 0_usize;
    let mut skip_total = 0_usize;
    let mut audit_records_total = 0_usize;
    let mut skips_by_reason = BTreeMap::new();
    let mut positive_edge_seen = false;
    let mut errors = Vec::new();

    let run_nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let root = std::env::temp_dir().join(format!("trading-bot-paper-signal-{run_nonce}"));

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

    let writer = match StorageWriter::from_config(&cfg) {
        Ok(writer) => writer,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "SIGNAL_STORAGE_WRITER_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return PaperSignalReport {
                replay_forwarded_events,
                decisions_total,
                long_yes_total,
                long_no_total,
                skip_total,
                skips_by_reason,
                audit_records_total,
                validation_passed: false,
                validation_errors: errors,
            };
        }
    };
    let normalizer = EventNormalizer;
    let mut assigner = SequenceAssigner::default();

    let replay_seed_events = [
        (
            start_ts + 100,
            "{\"market_prob_up_bps\":5000,\"mid_price_bps\":5000,\"spread_bps\":8,\"bid_liquidity_usd\":3000.0,\"ask_liquidity_usd\":2900.0}",
        ),
        (
            start_ts + 110,
            "{\"market_prob_up_bps\":5010,\"mid_price_bps\":5060,\"spread_bps\":8,\"bid_liquidity_usd\":3200.0,\"ask_liquidity_usd\":3100.0}",
        ),
        (
            start_ts + 120,
            "{\"market_prob_up_bps\":5020,\"mid_price_bps\":5070,\"spread_bps\":8,\"bid_liquidity_usd\":3200.0,\"ask_liquidity_usd\":3100.0}",
        ),
        (
            start_ts + 130,
            "{\"market_prob_up_bps\":5030,\"mid_price_bps\":5080,\"spread_bps\":90,\"bid_liquidity_usd\":3200.0,\"ask_liquidity_usd\":3100.0}",
        ),
        (
            start_ts + 140,
            "{\"market_prob_up_bps\":5040,\"mid_price_bps\":5090,\"spread_bps\":8,\"bid_liquidity_usd\":3300.0,\"ask_liquidity_usd\":3200.0}",
        ),
    ];

    for (event_ts_ms, payload_json) in replay_seed_events {
        if let Err(err) = writer.append_raw_event(FeedSource::Polymarket, event_ts_ms, payload_json)
        {
            errors.push(PaperRunValidationError {
                code: "SIGNAL_RAW_EVENT_WRITE_FAILED",
                message: err.to_string(),
            });
        }

        let raw = crate::market_data::PolymarketRawEvent {
            market_id: "btc-5m-1".to_string(),
            event_ts_ms,
            payload_json: payload_json.to_string(),
        };
        let normalized = match normalizer.normalize_polymarket_event(
            &raw,
            event_ts_ms + 1,
            MarketEventKind::Trade,
            &mut assigner,
        ) {
            Ok(event) => event,
            Err(err) => {
                errors.push(PaperRunValidationError {
                    code: "SIGNAL_NORMALIZE_EVENT_FAILED",
                    message: err.to_string(),
                });
                continue;
            }
        };
        if let Err(err) = writer.append_normalized_event(&normalized) {
            errors.push(PaperRunValidationError {
                code: "SIGNAL_NORMALIZED_WRITE_FAILED",
                message: err.to_string(),
            });
        }
    }

    let mut signal_cfg = SignalConfig::default();
    signal_cfg.warmup_events = 2;
    signal_cfg.fair_value_bias = 1.0;
    signal_cfg.fair_value_momentum_weight = 0.0;
    signal_cfg.fair_value_imbalance_weight = 0.0;
    signal_cfg.fair_value_volatility_weight = 0.0;
    signal_cfg.fair_value_spread_weight = 0.0;

    let mut builder = match FeatureBuilder::new(&signal_cfg) {
        Ok(builder) => builder,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "SIGNAL_FEATURE_BUILDER_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return PaperSignalReport {
                replay_forwarded_events,
                decisions_total,
                long_yes_total,
                long_no_total,
                skip_total,
                skips_by_reason,
                audit_records_total,
                validation_passed: false,
                validation_errors: errors,
            };
        }
    };
    let engine = match SignalDecisionEngine::new(&signal_cfg) {
        Ok(engine) => engine,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "SIGNAL_ENGINE_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return PaperSignalReport {
                replay_forwarded_events,
                decisions_total,
                long_yes_total,
                long_no_total,
                skip_total,
                skips_by_reason,
                audit_records_total,
                validation_passed: false,
                validation_errors: errors,
            };
        }
    };

    let mut replay_cfg = cfg.clone();
    replay_cfg.replay_mode = true;
    replay_cfg.replay_source_path = Some(cfg.normalized_storage_path.clone());
    match ReplayReader::from_config(&replay_cfg) {
        Ok(mut replay) => {
            while let Some(event) =
                replay.poll_next(start_ts + replay_forwarded_events as i64 + 1_000)
            {
                replay_forwarded_events += 1;
                match replay_forwarded_events {
                    3 => engine.on_quality_signal(&QualitySignal::StaleFeed {
                        source: FeedSource::Replay,
                        stale_for_ms: 12_000,
                    }),
                    4 => engine.on_quality_signal(&QualitySignal::FeedRecovered {
                        source: FeedSource::Replay,
                    }),
                    _ => {}
                }

                let snapshot = match builder.on_event(&event) {
                    Ok(snapshot) => snapshot,
                    Err(err) => {
                        errors.push(PaperRunValidationError {
                            code: "SIGNAL_FEATURE_BUILD_FAILED",
                            message: err.to_string(),
                        });
                        continue;
                    }
                };
                let decision = engine.evaluate_at(&snapshot, event.event_ts_ms);
                decisions_total += 1;

                match decision.action {
                    DecisionAction::LongYes => long_yes_total += 1,
                    DecisionAction::LongNo => long_no_total += 1,
                    DecisionAction::Skip => skip_total += 1,
                }
                if decision.edge_bps > 0 {
                    positive_edge_seen = true;
                }
                if decision.action == DecisionAction::Skip && decision.reason.is_none() {
                    errors.push(PaperRunValidationError {
                        code: "SIGNAL_SKIP_WITHOUT_REASON",
                        message: format!("skip decision {} has empty reason", decision.decision_id),
                    });
                }
                if decision.decision_id.trim().is_empty() {
                    errors.push(PaperRunValidationError {
                        code: "SIGNAL_EMPTY_DECISION_ID",
                        message: "decision_id must be non-empty in paper run".to_string(),
                    });
                }
                if decision.market_id.trim().is_empty() {
                    errors.push(PaperRunValidationError {
                        code: "SIGNAL_EMPTY_MARKET_ID",
                        message: "market_id must be non-empty in paper run".to_string(),
                    });
                }
            }
        }
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "SIGNAL_REPLAY_INIT_FAILED",
                message: err.to_string(),
            });
        }
    }

    skips_by_reason = engine.skips_by_reason();
    audit_records_total = engine.decision_audit().len();
    if !engine.audit_failures().is_empty() {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_AUDIT_WRITE_FAILURES",
            message: format!(
                "signal audit writer reported {} failures",
                engine.audit_failures().len()
            ),
        });
    }
    if replay_forwarded_events == 0 {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_NO_REPLAY_EVENTS",
            message: "Replay did not forward any signal events.".to_string(),
        });
    }
    if decisions_total != replay_forwarded_events {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_DECISION_COUNT_MISMATCH",
            message: format!(
                "Decisions total {} does not match replay events {}.",
                decisions_total, replay_forwarded_events
            ),
        });
    }
    if long_yes_total == 0 {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_NO_LONG_YES",
            message: "Paper signal run did not produce LONG_YES decisions.".to_string(),
        });
    }
    if skip_total == 0 {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_NO_SKIPS",
            message: "Paper signal run did not produce SKIP decisions.".to_string(),
        });
    }
    if !skips_by_reason.contains_key(&SkipReason::StaleFeed) {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_NO_STALE_SKIP",
            message: "Paper signal run did not produce SKIP(StaleFeed).".to_string(),
        });
    }
    if !skips_by_reason.contains_key(&SkipReason::WideSpread) {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_NO_WIDESPREAD_SKIP",
            message: "Paper signal run did not produce SKIP(WideSpread).".to_string(),
        });
    }
    if !positive_edge_seen {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_NO_POSITIVE_EDGE",
            message: "Paper signal run did not produce positive edge decisions.".to_string(),
        });
    }
    if audit_records_total != decisions_total {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_AUDIT_COUNT_MISMATCH",
            message: format!(
                "Signal audit records {} do not match decisions {}.",
                audit_records_total, decisions_total
            ),
        });
    }
    let skip_counter_total: usize = skips_by_reason.values().sum();
    if skip_counter_total != skip_total {
        errors.push(PaperRunValidationError {
            code: "SIGNAL_SKIP_COUNTER_MISMATCH",
            message: format!(
                "Skip counter total {} does not match skip decisions {}.",
                skip_counter_total, skip_total
            ),
        });
    }

    let _ = std::fs::remove_dir_all(&root);
    PaperSignalReport {
        replay_forwarded_events,
        decisions_total,
        long_yes_total,
        long_no_total,
        skip_total,
        skips_by_reason,
        audit_records_total,
        validation_passed: errors.is_empty(),
        validation_errors: errors,
    }
}

pub fn run_execution_paper_validation(start_ts: i64) -> PaperExecutionReport {
    let mut errors = Vec::new();
    let cfg = ExecutionConfig::default();

    let success_gateway_cfg = PaperExecutionGatewayConfig {
        emit_partial_fill: true,
        ..PaperExecutionGatewayConfig::default()
    };
    let success_gateway = match PaperExecutionGateway::new(success_gateway_cfg) {
        Ok(gateway) => gateway,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "EXEC_GATEWAY_INIT_FAILED",
                message: err.to_string(),
            });
            return empty_execution_report(errors);
        }
    };
    let mut success_engine = match TradingCycleExecutionEngine::new(
        &cfg,
        OrderPlannerVenueCapabilities::default(),
        ExecutionStateStore::in_memory(),
        success_gateway,
        InMemoryExecutionNotifier::default(),
        5_000,
    ) {
        Ok(engine) => engine,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "EXEC_ENGINE_INIT_FAILED",
                message: err.to_string(),
            });
            return empty_execution_report(errors);
        }
    };

    let mut requests_total = 0_usize;
    let filled_request = ExecutionRequest {
        intent_id: "paper-exec-fill-1".to_string(),
        market_id: "btc-5m".to_string(),
        signal_id: "paper-signal-fill-1".to_string(),
        notional_usd: 25.0,
    };
    requests_total = requests_total.saturating_add(1);
    if let Err(err) = success_engine.process_entry_request(filled_request, start_ts + 10) {
        errors.push(PaperRunValidationError {
            code: "EXEC_FILLED_SCENARIO_FAILED",
            message: err.to_string(),
        });
    }

    let mut failing_engine = match TradingCycleExecutionEngine::new(
        &cfg,
        OrderPlannerVenueCapabilities::default(),
        ExecutionStateStore::in_memory(),
        AlwaysFailSubmitGateway,
        InMemoryExecutionNotifier::default(),
        5_000,
    ) {
        Ok(engine) => engine,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "EXEC_FAIL_ENGINE_INIT_FAILED",
                message: err.to_string(),
            });
            return empty_execution_report(errors);
        }
    };
    let failed_request = ExecutionRequest {
        intent_id: "paper-exec-fail-1".to_string(),
        market_id: "btc-5m".to_string(),
        signal_id: "paper-signal-fail-1".to_string(),
        notional_usd: 20.0,
    };
    requests_total = requests_total.saturating_add(1);
    if let Err(err) = failing_engine.process_entry_request(failed_request, start_ts + 20) {
        errors.push(PaperRunValidationError {
            code: "EXEC_FAILURE_SCENARIO_FAILED",
            message: err.to_string(),
        });
    }

    let expired_gateway = match PaperExecutionGateway::new(PaperExecutionGatewayConfig::default()) {
        Ok(gateway) => gateway,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "EXEC_EXPIRED_GATEWAY_INIT_FAILED",
                message: err.to_string(),
            });
            return empty_execution_report(errors);
        }
    };
    let mut expired_orchestrator = ExecutionOrchestrator::new(
        &cfg,
        OrderPlannerVenueCapabilities::default(),
        ExecutionStateStore::in_memory(),
        expired_gateway,
    );
    let expired_intent = ExecutionIntent {
        execution_id: "paper-exec-expired-1".to_string(),
        intent_id: "paper-exec-expired-intent-1".to_string(),
        market_id: "btc-5m".to_string(),
        signal_id: "paper-signal-expired-1".to_string(),
        kind: ExecutionIntentKind::Entry,
        exit_trigger: None,
        notional_usd: 15.0,
        created_ts_ms: start_ts + 30,
        deadline_ts_ms: start_ts + 31,
    };
    requests_total = requests_total.saturating_add(1);
    let expired_outcome = expired_orchestrator.submit_intent(&expired_intent, start_ts + 40);
    let mut expired_total = 0_usize;
    match expired_outcome {
        Ok(crate::execution::SubmitIntentOutcome::Rejected {
            status: ExecutionStatus::Expired,
            ..
        }) => {
            expired_total = 1;
        }
        Ok(other) => {
            errors.push(PaperRunValidationError {
                code: "EXEC_EXPIRED_SCENARIO_UNEXPECTED_OUTCOME",
                message: format!("expected EXPIRED reject, got {other:?}"),
            });
        }
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "EXEC_EXPIRED_SCENARIO_FAILED",
                message: err.to_string(),
            });
        }
    }

    let retry_controller = RetryController::new(&cfg);
    let mut retry_scheduled_total = 0_usize;
    let mut retry_exhausted_total = 0_usize;
    for attempt_no in 1..=(cfg.max_submit_retries as u32 + 1) {
        match retry_controller
            .decide_after_submit_failure(attempt_no, start_ts + 50 + attempt_no as i64)
        {
            Ok(RetryDecision::RetryScheduled { .. }) => {
                retry_scheduled_total = retry_scheduled_total.saturating_add(1);
            }
            Ok(RetryDecision::Exhausted { final_status, .. }) => {
                if final_status == ExecutionStatus::FailedRetryExhausted {
                    retry_exhausted_total = retry_exhausted_total.saturating_add(1);
                } else {
                    errors.push(PaperRunValidationError {
                        code: "EXEC_RETRY_UNEXPECTED_FINAL_STATUS",
                        message: format!("expected FailedRetryExhausted, got {:?}", final_status),
                    });
                }
            }
            Err(err) => {
                errors.push(PaperRunValidationError {
                    code: "EXEC_RETRY_POLICY_FAILED",
                    message: err.to_string(),
                });
            }
        }
    }

    let terminal_reports_total =
        success_engine.final_reports().len() + failing_engine.final_reports().len();
    let mut filled_total = 0_usize;
    let mut failed_total = 0_usize;
    for report in success_engine
        .final_reports()
        .iter()
        .chain(failing_engine.final_reports().iter())
    {
        match report.final_status {
            ExecutionStatus::Filled => {
                filled_total = filled_total.saturating_add(1);
            }
            ExecutionStatus::Failed | ExecutionStatus::FailedRetryExhausted => {
                failed_total = failed_total.saturating_add(1);
            }
            ExecutionStatus::Expired => {
                expired_total = expired_total.saturating_add(1);
            }
            _ => {}
        }
    }

    let submit_latency_samples = success_engine.metrics().submit_latency_ms().len()
        + failing_engine.metrics().submit_latency_ms().len();
    let fill_latency_samples = success_engine.metrics().fill_latency_ms().len()
        + failing_engine.metrics().fill_latency_ms().len();
    let slippage_samples = success_engine.metrics().slippage_bps().len()
        + failing_engine.metrics().slippage_bps().len();
    let alert_failures =
        success_engine.alert_failures().len() + failing_engine.alert_failures().len();
    let audit_write_failures = success_engine.audit_writer().write_failures()
        + failing_engine.audit_writer().write_failures();

    if terminal_reports_total < 2 {
        errors.push(PaperRunValidationError {
            code: "EXEC_TERMINAL_REPORTS_MISSING",
            message: format!(
                "Expected at least 2 terminal reports (filled + failed), got {terminal_reports_total}."
            ),
        });
    }
    if filled_total == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_FILLED",
            message: "Paper execution run did not produce FILLED result.".to_string(),
        });
    }
    if failed_total == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_FAILURE",
            message: "Paper execution run did not produce FAILED result.".to_string(),
        });
    }
    if expired_total == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_EXPIRED",
            message: "Paper execution run did not produce EXPIRED result.".to_string(),
        });
    }
    if retry_scheduled_total == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_RETRY_SCHEDULED",
            message: "Retry policy did not schedule any retry attempts.".to_string(),
        });
    }
    if retry_exhausted_total == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_RETRY_EXHAUSTED",
            message: "Retry policy did not produce retry_exhausted terminal decision.".to_string(),
        });
    }
    if submit_latency_samples == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_SUBMIT_LATENCY",
            message: "Execution metrics did not capture submit latency samples.".to_string(),
        });
    }
    if fill_latency_samples == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_FILL_LATENCY",
            message: "Execution metrics did not capture fill latency samples.".to_string(),
        });
    }
    if slippage_samples == 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_NO_SLIPPAGE",
            message: "Execution metrics did not capture slippage samples.".to_string(),
        });
    }
    if alert_failures > 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_ALERT_DELIVERY_FAILURES",
            message: format!("Execution alert dispatcher has {alert_failures} delivery failures."),
        });
    }
    if audit_write_failures > 0 {
        errors.push(PaperRunValidationError {
            code: "EXEC_AUDIT_WRITE_FAILURES",
            message: format!("Execution audit writer has {audit_write_failures} write failures."),
        });
    }

    PaperExecutionReport {
        requests_total,
        terminal_reports_total,
        filled_total,
        failed_total,
        expired_total,
        retry_scheduled_total,
        retry_exhausted_total,
        submit_latency_samples,
        fill_latency_samples,
        slippage_samples,
        alert_failures,
        audit_write_failures,
        validation_passed: errors.is_empty(),
        validation_errors: errors,
    }
}

pub fn run_storage_metrics_paper_validation(start_ts: i64) -> PaperStorageMetricsReport {
    run_storage_metrics_paper_validation_with_criteria(
        start_ts,
        GoLiveGateCriteria {
            min_trades: 1,
            min_expectancy_usd: -100.0,
            max_drawdown_pct: 0.30,
            max_failed_rate: 1.0,
            max_expired_rate: 1.0,
            require_zero_critical_incidents: true,
        },
    )
}

fn run_storage_metrics_paper_validation_with_criteria(
    start_ts: i64,
    gate_criteria: GoLiveGateCriteria,
) -> PaperStorageMetricsReport {
    let run_nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let run_id = format!("paper-storage-{run_nonce}");
    let root = std::env::temp_dir().join(format!("trading-bot-paper-storage-{run_nonce}"));
    let mut errors = Vec::new();

    let storage_cfg = StorageConfig {
        root_path: root.display().to_string(),
        ..StorageConfig::default()
    };
    let storage_router = match StorageRouter::from_config(&storage_cfg) {
        Ok(router) => router,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "STORAGE_ROUTER_INIT_FAILED",
                message: err.to_string(),
            });
            return empty_storage_metrics_report(run_id, errors);
        }
    };

    let risk_engine = match crate::risk::RiskEngine::new(RiskConfig::default(), start_ts) {
        Ok(engine) => engine,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "STORAGE_RISK_ENGINE_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return empty_storage_metrics_report(run_id, errors);
        }
    };
    let execution_cfg = ExecutionConfig::default();
    let execution_gateway = match PaperExecutionGateway::new(PaperExecutionGatewayConfig::default())
    {
        Ok(gateway) => gateway,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "STORAGE_EXEC_GATEWAY_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return empty_storage_metrics_report(run_id, errors);
        }
    };
    let execution_engine = match TradingCycleExecutionEngine::new(
        &execution_cfg,
        OrderPlannerVenueCapabilities::default(),
        ExecutionStateStore::in_memory(),
        execution_gateway,
        InMemoryExecutionNotifier::default(),
        5_000,
    ) {
        Ok(engine) => engine,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "STORAGE_EXEC_ENGINE_INIT_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return empty_storage_metrics_report(run_id, errors);
        }
    };
    let shared_engine = Arc::new(Mutex::new(execution_engine));

    let mut cycle = TradingCycle::with_execution_port(
        risk_engine,
        InMemoryNotifier::default(),
        Box::new(SharedPaperExecutionPort {
            engine: Arc::clone(&shared_engine),
        }),
    );
    cycle.set_storage_sink(
        run_id.clone(),
        Box::new(StorageRouterSink::new(storage_router)),
    );

    cycle.on_market_data_update(
        FeedSource::Polymarket,
        FeedHealthState::Unhealthy,
        Some(QualitySignal::StaleFeed {
            source: FeedSource::Polymarket,
            stale_for_ms: 12_000,
        }),
        start_ts + 1,
    );
    cycle.on_market_data_update(
        FeedSource::Polymarket,
        FeedHealthState::Healthy,
        Some(QualitySignal::FeedRecovered {
            source: FeedSource::Polymarket,
        }),
        start_ts + 2,
    );

    let account = AccountSnapshot {
        equity_usd: 1_000.0,
        day_start_equity_usd: 1_000.0,
        open_exposure_usd: 0.0,
    };
    let decision = SignalDecision {
        decision_id: "paper-storage-signal-1".to_string(),
        signal_ts_ms: start_ts + 10,
        market_id: "btc-5m".to_string(),
        action: DecisionAction::LongYes,
        reason: None,
        fair_prob_up: 0.56,
        market_prob_up: 0.50,
        edge_bps: 60,
        suggested_notional_usd: 25.0,
        confidence: 0.72,
        exit_profile: Some(ExitProfile {
            take_profit_bps: 20,
            stop_loss_bps: 10,
            signal_flip_exit: false,
            max_hold_secs_hint: 30,
        }),
        features_json: "{\"source\":\"paper_storage_metrics\"}".to_string(),
    };
    match cycle.process_signal_decision(&decision, &account, start_ts + 11) {
        Ok(Some(result)) => {
            if !result.execution_queued || result.decision.decision != DecisionKind::Allow {
                errors.push(PaperRunValidationError {
                    code: "STORAGE_SIGNAL_RISK_FLOW_FAILED",
                    message: "Signal decision did not pass risk gate for storage flow.".to_string(),
                });
            }
        }
        Ok(None) => errors.push(PaperRunValidationError {
            code: "STORAGE_SIGNAL_NOT_MAPPED",
            message: "Signal decision was not mapped into order intent.".to_string(),
        }),
        Err(err) => errors.push(PaperRunValidationError {
            code: "STORAGE_SIGNAL_PROCESSING_FAILED",
            message: err.to_string(),
        }),
    }

    let equity_snapshot = AccountSnapshot {
        equity_usd: 1_006.0,
        day_start_equity_usd: 1_000.0,
        open_exposure_usd: 0.0,
    };
    let _ = cycle.on_equity_update(&equity_snapshot, start_ts + 20);
    let _ = cycle.on_trade_closed(4.0, &equity_snapshot, start_ts + 21);
    let tick_result = cycle.on_timer_tick(
        &[
            PositionSnapshot {
                position_id: "paper-storage-pos-old".to_string(),
                opened_at_ts: start_ts,
                is_open: true,
            },
            PositionSnapshot {
                position_id: "paper-storage-pos-fresh".to_string(),
                opened_at_ts: start_ts + 45,
                is_open: true,
            },
        ],
        start_ts + 65,
    );
    if tick_result.exits.is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_FORCE_EXIT_MISSING",
            message: "TradingCycle did not emit force-exit in storage flow.".to_string(),
        });
    }

    let storage_failures_total = cycle.storage_failures().len();
    let execution_failures_total = cycle.execution_failures().len();
    let alert_failures_total = cycle.alert_failures().len();
    if storage_failures_total > 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_EVENT_WRITE_FAILURES",
            message: format!(
                "TradingCycle reported {} storage sink failures.",
                storage_failures_total
            ),
        });
    }
    if execution_failures_total > 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_EXECUTION_FAILURES",
            message: format!(
                "TradingCycle reported {} execution delivery failures.",
                execution_failures_total
            ),
        });
    }
    if alert_failures_total > 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_ALERT_FAILURES",
            message: format!(
                "TradingCycle reported {} alert delivery failures.",
                alert_failures_total
            ),
        });
    }
    drop(cycle);

    let final_reports: Vec<ExecutionReport> = shared_engine
        .lock()
        .expect("lock storage paper execution engine")
        .final_reports()
        .to_vec();
    if final_reports.is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_EXECUTION_REPORTS_EMPTY",
            message: "Execution engine produced no terminal reports.".to_string(),
        });
    }

    let mut router = match StorageRouter::from_config(&storage_cfg) {
        Ok(router) => router,
        Err(err) => {
            errors.push(PaperRunValidationError {
                code: "STORAGE_ROUTER_REOPEN_FAILED",
                message: err.to_string(),
            });
            let _ = std::fs::remove_dir_all(&root);
            return empty_storage_metrics_report(run_id, errors);
        }
    };

    for (idx, report) in final_reports.iter().enumerate() {
        let envelope = StorageEventEnvelope {
            event_id: format!("{run_id}:execution:final_report:{}", idx + 1),
            run_id: run_id.clone(),
            subsystem: StorageSubsystem::Execution,
            event_type: "execution.final_report".to_string(),
            event_ts_ms: start_ts + 100 + idx as i64,
            ingest_ts_ms: start_ts + 100 + idx as i64,
            schema_version: 1,
            payload_json: serde_json::json!({
                "execution_id": &report.execution_id,
                "intent_id": &report.intent_id,
                "market_id": &report.market_id,
                "signal_id": &report.signal_id,
                "final_status": format!("{:?}", report.final_status),
                "attempts_total": report.attempts_total,
                "submit_latency_ms": report.submit_latency_ms,
                "ack_latency_ms": report.ack_latency_ms,
                "fill_latency_ms": report.fill_latency_ms,
                "estimated_cost_bps": report.estimated_cost_bps,
                "realized_fee_usd": report.realized_fee_usd,
                "realized_slippage_bps": report.realized_slippage_bps,
                "fail_reason": &report.fail_reason,
            })
            .to_string(),
        };
        if let Err(err) = router.append_event(&envelope) {
            errors.push(PaperRunValidationError {
                code: "STORAGE_EXECUTION_EVENT_APPEND_FAILED",
                message: err.to_string(),
            });
        }
    }

    let mut trade_ledger_projector = TradeLedgerProjector::default();
    let mut trade_index = 0_usize;
    for report in &final_reports {
        if report.final_status != ExecutionStatus::Filled {
            continue;
        }
        trade_index = trade_index.saturating_add(1);
        let projection_input = TradeLedgerProjectionInput {
            trade_id: format!("paper-storage-trade-{trade_index}"),
            run_id: run_id.clone(),
            side: "LONG_YES".to_string(),
            notional_usd: 25.0,
            entry_ts_ms: start_ts + 10,
            exit_ts_ms: start_ts + 40 + trade_index as i64,
            realized_pnl_usd: 4.5 - report.realized_fee_usd,
            mae_usd: -1.5,
            mfe_usd: 5.5,
            report: report.clone(),
        };
        match trade_ledger_projector.apply_execution_report(projection_input) {
            Ok(record) => {
                let envelope = StorageEventEnvelope {
                    event_id: format!("{run_id}:trade_ledger:{}", record.trade_id),
                    run_id: run_id.clone(),
                    subsystem: StorageSubsystem::StorageMetrics,
                    event_type: "trade_ledger.closed".to_string(),
                    event_ts_ms: record.exit_ts_ms,
                    ingest_ts_ms: record.exit_ts_ms,
                    schema_version: 1,
                    payload_json: serde_json::json!({
                        "trade_id": &record.trade_id,
                        "market_id": &record.market_id,
                        "entry_ts_ms": record.entry_ts_ms,
                        "exit_ts_ms": record.exit_ts_ms,
                        "side": &record.side,
                        "notional_usd": record.notional_usd,
                        "realized_pnl_usd": record.realized_pnl_usd,
                        "realized_fee_usd": record.realized_fee_usd,
                        "realized_slippage_bps": record.realized_slippage_bps,
                        "mae_usd": record.mae_usd,
                        "mfe_usd": record.mfe_usd,
                    })
                    .to_string(),
                };
                if let Err(err) = router.append_event(&envelope) {
                    errors.push(PaperRunValidationError {
                        code: "STORAGE_TRADE_LEDGER_APPEND_FAILED",
                        message: err.to_string(),
                    });
                }
            }
            Err(err) => {
                errors.push(PaperRunValidationError {
                    code: "STORAGE_TRADE_LEDGER_PROJECT_FAILED",
                    message: err.to_string(),
                });
            }
        }
    }
    if trade_ledger_projector.records().is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_TRADE_LEDGER_EMPTY",
            message: "No FILLED execution reports were projected into trade ledger.".to_string(),
        });
    }

    let mut equity_projector = EquityTimelineProjector::default();
    let equity_seed = [
        (start_ts + 15, 1_000.0),
        (start_ts + 30, 1_008.0),
        (start_ts + 45, 1_002.0),
        (start_ts + 60, 1_011.0),
    ];
    for (idx, (ts_ms, equity_usd)) in equity_seed.into_iter().enumerate() {
        match equity_projector.apply_equity_point(&run_id, ts_ms, equity_usd) {
            Ok(point) => {
                let envelope = StorageEventEnvelope {
                    event_id: format!("{run_id}:equity:{idx}"),
                    run_id: run_id.clone(),
                    subsystem: StorageSubsystem::StorageMetrics,
                    event_type: "equity.point".to_string(),
                    event_ts_ms: point.ts_ms,
                    ingest_ts_ms: point.ts_ms,
                    schema_version: 1,
                    payload_json: serde_json::json!({
                        "ts_ms": point.ts_ms,
                        "equity_usd": point.equity_usd,
                        "peak_equity_usd": point.peak_equity_usd,
                        "drawdown_pct": point.drawdown_pct,
                    })
                    .to_string(),
                };
                if let Err(err) = router.append_event(&envelope) {
                    errors.push(PaperRunValidationError {
                        code: "STORAGE_EQUITY_APPEND_FAILED",
                        message: err.to_string(),
                    });
                }
            }
            Err(err) => {
                errors.push(PaperRunValidationError {
                    code: "STORAGE_EQUITY_PROJECT_FAILED",
                    message: err.to_string(),
                });
            }
        }
    }
    let max_drawdown_pct = equity_projector.max_drawdown_pct(&run_id).unwrap_or(0.0);

    let performance = PaperMetricsEngine::new(PaperMetricsConfig {
        min_trades_for_reporting: 1,
    })
    .recompute(&run_id, trade_ledger_projector.records());
    let mut execution_diagnostics = ExecutionDiagnosticsAggregator::default();
    for report in &final_reports {
        execution_diagnostics.observe_report(&run_id, report);
    }
    let diagnostics_market_id = final_reports
        .first()
        .map(|report| report.market_id.clone())
        .unwrap_or_else(|| "btc-5m".to_string());
    let execution_snapshot = execution_diagnostics
        .snapshot(&run_id, &diagnostics_market_id)
        .unwrap_or_else(|| {
            errors.push(PaperRunValidationError {
                code: "STORAGE_EXECUTION_DIAGNOSTICS_EMPTY",
                message: "No execution diagnostics snapshot was produced.".to_string(),
            });
            ExecutionDiagnosticsSnapshot {
                run_id: run_id.clone(),
                market_id: diagnostics_market_id.clone(),
                requests_total: 0,
                retries_total: 0,
                retry_rate: 0.0,
                expired_total: 0,
                expired_rate: 0.0,
                failed_total: 0,
                failed_rate: 0.0,
                submit_latency_p50_ms: None,
                submit_latency_p95_ms: None,
                fill_latency_p50_ms: None,
                fill_latency_p95_ms: None,
                slippage_bps_p50: None,
                slippage_bps_p95: None,
            }
        });

    let critical_incidents =
        storage_failures_total + execution_failures_total + alert_failures_total;
    let gate = GoLiveGateEvaluator.evaluate(
        &performance,
        &execution_snapshot,
        max_drawdown_pct,
        critical_incidents,
        gate_criteria,
    );
    let summary = DailySummaryBuilder::default().build(
        &format!("paper-storage-summary-{run_nonce}"),
        &run_id,
        "2026-03-31",
        start_ts + 200,
        &performance,
        &execution_snapshot,
        max_drawdown_pct,
        critical_incidents,
        &gate,
    );
    let summary_envelope = StorageEventEnvelope {
        event_id: format!("{run_id}:report:daily_summary"),
        run_id: run_id.clone(),
        subsystem: StorageSubsystem::StorageMetrics,
        event_type: "report.daily_summary".to_string(),
        event_ts_ms: summary.generated_ts_ms,
        ingest_ts_ms: summary.generated_ts_ms,
        schema_version: summary.report_version,
        payload_json: serde_json::json!({
            "report_id": &summary.report_id,
            "report_version": summary.report_version,
            "date_utc": &summary.date_utc,
            "trades_total": summary.trades_total,
            "pnl_usd": summary.pnl_usd,
            "expectancy_usd": summary.expectancy_usd,
            "max_drawdown_pct": summary.max_drawdown_pct,
            "execution_failed_rate": summary.execution_failed_rate,
            "critical_incidents": summary.critical_incidents,
            "gate_passed": summary.gate_passed,
            "failed_gate_checks": &summary.failed_gate_checks,
        })
        .to_string(),
    };
    match router.append_event(&summary_envelope) {
        Ok(result) => {
            if result.dedup_hit {
                errors.push(PaperRunValidationError {
                    code: "STORAGE_SUMMARY_UNEXPECTED_DEDUP",
                    message: "Daily summary write was unexpectedly deduplicated.".to_string(),
                });
            }
        }
        Err(err) => errors.push(PaperRunValidationError {
            code: "STORAGE_SUMMARY_APPEND_FAILED",
            message: err.to_string(),
        }),
    }
    match router.append_event(&summary_envelope) {
        Ok(result) => {
            if !result.dedup_hit {
                errors.push(PaperRunValidationError {
                    code: "STORAGE_SUMMARY_DEDUP_GUARD_FAILED",
                    message: "Duplicate daily summary write was not deduplicated.".to_string(),
                });
            }
        }
        Err(err) => errors.push(PaperRunValidationError {
            code: "STORAGE_SUMMARY_DUP_APPEND_FAILED",
            message: err.to_string(),
        }),
    }

    let replay = ReplayQueryService;
    let filter = ReplayQueryFilter {
        run_id: Some(run_id.clone()),
        ..ReplayQueryFilter::default()
    };
    let domain_events = replay
        .read_filtered(router.backend(), StorageStream::Events, &filter)
        .unwrap_or_else(|err| {
            errors.push(PaperRunValidationError {
                code: "STORAGE_REPLAY_DOMAIN_QUERY_FAILED",
                message: err.to_string(),
            });
            Vec::new()
        });
    let trade_events = replay
        .read_filtered(router.backend(), StorageStream::TradeLedger, &filter)
        .unwrap_or_else(|err| {
            errors.push(PaperRunValidationError {
                code: "STORAGE_REPLAY_TRADE_QUERY_FAILED",
                message: err.to_string(),
            });
            Vec::new()
        });
    let equity_events = replay
        .read_filtered(router.backend(), StorageStream::Equity, &filter)
        .unwrap_or_else(|err| {
            errors.push(PaperRunValidationError {
                code: "STORAGE_REPLAY_EQUITY_QUERY_FAILED",
                message: err.to_string(),
            });
            Vec::new()
        });
    let report_events = replay
        .read_filtered(router.backend(), StorageStream::Reports, &filter)
        .unwrap_or_else(|err| {
            errors.push(PaperRunValidationError {
                code: "STORAGE_REPLAY_REPORT_QUERY_FAILED",
                message: err.to_string(),
            });
            Vec::new()
        });

    let mut market_data_events_total = 0_usize;
    let mut signal_events_total = 0_usize;
    let mut risk_events_total = 0_usize;
    let mut execution_events_total = 0_usize;
    let mut trading_cycle_events_total = 0_usize;
    for envelope in &domain_events {
        match envelope.subsystem {
            StorageSubsystem::MarketData => {
                market_data_events_total = market_data_events_total.saturating_add(1);
            }
            StorageSubsystem::Signal => {
                signal_events_total = signal_events_total.saturating_add(1);
            }
            StorageSubsystem::Risk => {
                risk_events_total = risk_events_total.saturating_add(1);
            }
            StorageSubsystem::Execution => {
                execution_events_total = execution_events_total.saturating_add(1);
            }
            StorageSubsystem::TradingCycle => {
                trading_cycle_events_total = trading_cycle_events_total.saturating_add(1);
            }
            StorageSubsystem::StorageMetrics => {}
        }
    }

    if market_data_events_total == 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_MARKET_DATA_EVENTS_MISSING",
            message: "No market_data events were persisted into storage.".to_string(),
        });
    }
    if signal_events_total == 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_SIGNAL_EVENTS_MISSING",
            message: "No signal events were persisted into storage.".to_string(),
        });
    }
    if risk_events_total == 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_RISK_EVENTS_MISSING",
            message: "No risk events were persisted into storage.".to_string(),
        });
    }
    if execution_events_total == 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_EXECUTION_EVENTS_MISSING",
            message: "No execution events were persisted into storage.".to_string(),
        });
    }
    if trading_cycle_events_total == 0 {
        errors.push(PaperRunValidationError {
            code: "STORAGE_TRADING_CYCLE_EVENTS_MISSING",
            message: "No trading_cycle events were persisted into storage.".to_string(),
        });
    }
    if trade_events.is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_TRADE_LEDGER_STREAM_EMPTY",
            message: "Trade ledger stream is empty after paper storage run.".to_string(),
        });
    }
    if equity_events.is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_EQUITY_STREAM_EMPTY",
            message: "Equity stream is empty after paper storage run.".to_string(),
        });
    }
    if report_events.is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_REPORT_STREAM_EMPTY",
            message: "Report stream is empty after paper storage run.".to_string(),
        });
    }
    if gate.pass != summary.gate_passed {
        errors.push(PaperRunValidationError {
            code: "STORAGE_GATE_SUMMARY_MISMATCH",
            message: format!(
                "Go-live gate pass={} but summary gate_passed={}.",
                gate.pass, summary.gate_passed
            ),
        });
    }
    if gate.pass && !gate.failed_checks.is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_GATE_INCONSISTENT_PASS",
            message: "Go-live gate passed but failed_checks is not empty.".to_string(),
        });
    }
    if summary.gate_passed && !summary.failed_gate_checks.is_empty() {
        errors.push(PaperRunValidationError {
            code: "STORAGE_SUMMARY_INCONSISTENT_PASS",
            message: "Summary gate_passed=true but failed_gate_checks is not empty.".to_string(),
        });
    }

    let report = PaperStorageMetricsReport {
        run_id: run_id.clone(),
        domain_events_total: domain_events.len(),
        market_data_events_total,
        signal_events_total,
        risk_events_total,
        execution_events_total,
        trading_cycle_events_total,
        trade_ledger_records_total: trade_events.len(),
        equity_points_total: equity_events.len(),
        reports_total: report_events.len(),
        dedup_hits_total: router.dedup_hits_total(),
        gate_passed: gate.pass,
        summary_gate_passed: summary.gate_passed,
        gate_failed_checks: gate.failed_checks.clone(),
        validation_passed: errors.is_empty(),
        validation_errors: errors,
    };

    let _ = std::fs::remove_dir_all(&root);
    report
}

fn empty_storage_metrics_report(
    run_id: String,
    errors: Vec<PaperRunValidationError>,
) -> PaperStorageMetricsReport {
    PaperStorageMetricsReport {
        run_id,
        domain_events_total: 0,
        market_data_events_total: 0,
        signal_events_total: 0,
        risk_events_total: 0,
        execution_events_total: 0,
        trading_cycle_events_total: 0,
        trade_ledger_records_total: 0,
        equity_points_total: 0,
        reports_total: 0,
        dedup_hits_total: 0,
        gate_passed: false,
        summary_gate_passed: false,
        gate_failed_checks: Vec::new(),
        validation_passed: false,
        validation_errors: errors,
    }
}

fn empty_execution_report(errors: Vec<PaperRunValidationError>) -> PaperExecutionReport {
    PaperExecutionReport {
        requests_total: 0,
        terminal_reports_total: 0,
        filled_total: 0,
        failed_total: 0,
        expired_total: 0,
        retry_scheduled_total: 0,
        retry_exhausted_total: 0,
        submit_latency_samples: 0,
        fill_latency_samples: 0,
        slippage_samples: 0,
        alert_failures: 0,
        audit_write_failures: 0,
        validation_passed: false,
        validation_errors: errors,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paper_run_validates_audit_and_alert_stream() {
        let report = run_risk_paper_validation(10_000).expect("paper run should execute");

        assert!(report.validation_passed, "{:?}", report.validation_errors);
        assert!(report.decisions_total > 0);
        assert!(report.transitions_total > 0);
        assert!(report.alerts_total > 0);
        assert!(report.force_exits_total > 0);
    }

    #[test]
    fn market_data_paper_run_validates_quality_metrics() {
        let report = run_market_data_paper_validation(20_000);

        assert!(report.validation_passed, "{:?}", report.validation_errors);
        assert!(report.raw_events_written > 0);
        assert!(report.normalized_events_written > 0);
        assert!(report.quality_events_written > 0);
        assert!(report.stale_signals > 0);
        assert!(report.recovered_signals > 0);
        assert!(report.blocked_entries > 0);
        assert!(report.allowed_entries_after_recovery > 0);
        assert_eq!(
            report.replay_forwarded_events,
            report.normalized_events_written
        );
    }

    #[test]
    fn signal_paper_run_validates_decision_quality_metrics() {
        let report = run_signal_paper_validation(30_000);

        assert!(report.validation_passed, "{:?}", report.validation_errors);
        assert!(report.replay_forwarded_events > 0);
        assert!(report.decisions_total > 0);
        assert!(report.long_yes_total > 0);
        assert!(report.skip_total > 0);
        assert!(report.skips_by_reason.contains_key(&SkipReason::StaleFeed));
        assert!(report.skips_by_reason.contains_key(&SkipReason::WideSpread));
        assert_eq!(report.audit_records_total, report.decisions_total);
    }

    #[test]
    fn execution_paper_run_validates_latency_slippage_retry_and_failures() {
        let report = run_execution_paper_validation(40_000);

        assert!(report.validation_passed, "{:?}", report.validation_errors);
        assert!(report.requests_total >= 3);
        assert!(report.terminal_reports_total >= 2);
        assert!(report.filled_total > 0);
        assert!(report.failed_total > 0);
        assert!(report.expired_total > 0);
        assert!(report.retry_scheduled_total > 0);
        assert!(report.retry_exhausted_total > 0);
        assert!(report.submit_latency_samples > 0);
        assert!(report.fill_latency_samples > 0);
        assert!(report.slippage_samples > 0);
        assert_eq!(report.alert_failures, 0);
        assert_eq!(report.audit_write_failures, 0);
    }

    #[test]
    fn storage_metrics_paper_run_validates_pipeline_and_gate_consistency() {
        let report = run_storage_metrics_paper_validation(50_000);

        assert!(report.validation_passed, "{:?}", report.validation_errors);
        assert!(report.domain_events_total > 0);
        assert!(report.market_data_events_total > 0);
        assert!(report.signal_events_total > 0);
        assert!(report.risk_events_total > 0);
        assert!(report.execution_events_total > 0);
        assert!(report.trading_cycle_events_total > 0);
        assert!(report.trade_ledger_records_total > 0);
        assert!(report.equity_points_total > 0);
        assert!(report.reports_total > 0);
        assert!(report.dedup_hits_total > 0);
        assert_eq!(report.gate_passed, report.summary_gate_passed);
        assert!(report.gate_failed_checks.is_empty());
    }

    #[test]
    fn storage_metrics_paper_run_exposes_gate_fail_branch_with_reasons() {
        let report = run_storage_metrics_paper_validation_with_criteria(
            51_000,
            GoLiveGateCriteria {
                min_trades: 999,
                min_expectancy_usd: 50.0,
                max_drawdown_pct: 0.0,
                max_failed_rate: 0.0,
                max_expired_rate: 0.0,
                require_zero_critical_incidents: true,
            },
        );

        assert!(report.validation_passed, "{:?}", report.validation_errors);
        assert!(!report.gate_passed);
        assert!(!report.summary_gate_passed);
        assert!(!report.gate_failed_checks.is_empty());
        assert!(report
            .gate_failed_checks
            .iter()
            .any(|check| check.contains("trades_total")));
        assert!(report
            .gate_failed_checks
            .iter()
            .any(|check| check.contains("expectancy_usd")));
        assert!(report
            .gate_failed_checks
            .iter()
            .any(|check| check.contains("max_drawdown_pct")));
    }
}
