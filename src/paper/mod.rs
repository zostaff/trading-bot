use crate::notifier::InMemoryNotifier;
use crate::risk::{
    AccountSnapshot, OrderIntent, PositionSnapshot, RiskConfig, RiskError, RiskState,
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
    let exits = cycle.on_timer_tick(&positions, start_ts + 31);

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
}
