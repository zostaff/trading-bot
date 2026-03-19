use crate::market_data::{
    DataQualityMonitor, EventNormalizer, FeedSource, MarketDataConfig, MarketEventKind,
    ReplayReader, SequenceAssigner, StorageWriter,
};
use crate::notifier::InMemoryNotifier;
use crate::risk::{
    AccountSnapshot, DecisionKind, OrderIntent, PositionSnapshot, ReasonCode, RiskConfig,
    RiskError, RiskState,
};
use crate::trading_cycle::TradingCycle;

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
}
