use crate::notifier::AlertNotifier;
use crate::risk::{
    AccountSnapshot, DecisionKind, ForceExitSignal, OrderIntent, PositionSnapshot, RiskDecision,
    RiskEngine, RiskError,
};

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

pub struct TradingCycle<N: AlertNotifier> {
    risk_engine: RiskEngine,
    notifier: N,
    pending_execution: Vec<ExecutionRequest>,
    alert_failures: Vec<String>,
}

impl<N: AlertNotifier> TradingCycle<N> {
    pub fn new(risk_engine: RiskEngine, notifier: N) -> Self {
        Self {
            risk_engine,
            notifier,
            pending_execution: Vec::new(),
            alert_failures: Vec::new(),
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

    pub fn on_trade_closed(&mut self, pnl_usd: f64, snapshot: &AccountSnapshot, now_ts: i64) {
        self.risk_engine.on_trade_closed(pnl_usd, snapshot, now_ts);
        self.dispatch_alerts();
    }

    pub fn on_equity_update(&mut self, snapshot: &AccountSnapshot, now_ts: i64) {
        self.risk_engine.on_equity_update(snapshot, now_ts);
        self.dispatch_alerts();
    }

    pub fn on_timer_tick(
        &mut self,
        positions: &[PositionSnapshot],
        now_ts: i64,
    ) -> Vec<ForceExitSignal> {
        let exits = self.risk_engine.on_timer_tick(positions, now_ts);
        self.dispatch_alerts();
        exits
    }

    pub fn resume_trading(&mut self, operator_note: &str, now_ts: i64) -> Result<(), RiskError> {
        self.risk_engine.resume_trading(operator_note, now_ts)?;
        self.dispatch_alerts();
        Ok(())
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

    pub fn alert_failures(&self) -> &[String] {
        &self.alert_failures
    }

    fn dispatch_alerts(&mut self) -> usize {
        let mut failures = 0_usize;
        for alert in self.risk_engine.take_pending_alerts() {
            if let Err(err) = self.notifier.send_risk_alert(&alert) {
                failures += 1;
                self.alert_failures.push(format!(
                    "ts={} trigger={} err={err}",
                    alert.ts, alert.trigger
                ));
            }
        }
        failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notifier::InMemoryNotifier;
    use crate::risk::{
        ForceExitReason, PauseReason, ReasonCode, RiskAlertKind, RiskConfig, RiskState,
    };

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
        assert!(resume.is_ok());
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
        assert!(resume.is_ok());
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
        assert!(resume.is_ok());
        assert_eq!(cycle.notifier().sent_alerts.len(), 2);
        assert_eq!(cycle.notifier().sent_alerts[1].kind, RiskAlertKind::Resumed);

        let after_resume =
            cycle.process_entry_signal(&intent(1.0, 50.0), &snapshot(1_000.0), 1_205);
        assert_eq!(after_resume.decision.decision, DecisionKind::Allow);
        assert!(after_resume.execution_queued);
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

        let exits = cycle.on_timer_tick(&positions, 1_031);

        assert_eq!(exits.len(), 1);
        assert_eq!(exits[0].position_id, "old-pos");
        assert_eq!(exits[0].reason, ForceExitReason::TimeStop30s);
    }
}
