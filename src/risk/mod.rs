#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PauseReason {
    DailyStopBreached,
    ConsecutiveLossesBreached,
    CooldownExpired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskState {
    Running,
    Cooldown { until_ts: i64 },
    PausedManualConfirm { reason: PauseReason, since_ts: i64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReasonCode {
    StateNotRunning,
    ExternalGuardBlocked,
    RiskPerTradeExceeded,
    ExposureLimitExceeded,
    DailyStopBreached,
    InvalidIntent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionKind {
    Allow,
    Reject,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForceExitReason {
    TimeStop30s,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskAlertKind {
    Paused,
    Resumed,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RiskAlert {
    pub ts: i64,
    pub kind: RiskAlertKind,
    pub state: RiskState,
    pub trigger: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RiskConfig {
    pub max_exposure_pct: f64,
    pub per_trade_risk_pct: f64,
    pub daily_stop_pct: f64,
    pub max_holding_secs: u64,
    pub max_consecutive_losses: u32,
    pub cooldown_secs: u64,
    pub require_manual_resume: bool,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_exposure_pct: 0.20,
            per_trade_risk_pct: 0.0025,
            daily_stop_pct: 0.10,
            max_holding_secs: 30,
            max_consecutive_losses: 3,
            cooldown_secs: 900,
            require_manual_resume: true,
        }
    }
}

impl RiskConfig {
    pub fn validate(&self) -> Result<(), RiskError> {
        if !(0.0 < self.max_exposure_pct && self.max_exposure_pct <= 1.0) {
            return Err(RiskError::InvalidConfig(
                "max_exposure_pct must be in (0, 1]",
            ));
        }
        if !(0.0 < self.per_trade_risk_pct && self.per_trade_risk_pct <= self.max_exposure_pct) {
            return Err(RiskError::InvalidConfig(
                "per_trade_risk_pct must be in (0, max_exposure_pct]",
            ));
        }
        if !(0.0 < self.daily_stop_pct && self.daily_stop_pct <= 1.0) {
            return Err(RiskError::InvalidConfig("daily_stop_pct must be in (0, 1]"));
        }
        if self.max_holding_secs == 0 {
            return Err(RiskError::InvalidConfig("max_holding_secs must be > 0"));
        }
        if self.max_consecutive_losses == 0 {
            return Err(RiskError::InvalidConfig(
                "max_consecutive_losses must be > 0",
            ));
        }
        if self.cooldown_secs == 0 {
            return Err(RiskError::InvalidConfig("cooldown_secs must be > 0"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountSnapshot {
    pub equity_usd: f64,
    pub day_start_equity_usd: f64,
    pub open_exposure_usd: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderIntent {
    pub intent_id: String,
    pub market_id: String,
    pub signal_id: String,
    pub estimated_loss_usd: f64,
    pub notional_usd: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PositionSnapshot {
    pub position_id: String,
    pub opened_at_ts: i64,
    pub is_open: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ForceExitSignal {
    pub position_id: String,
    pub reason: ForceExitReason,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RiskDecision {
    pub decision: DecisionKind,
    pub reason_code: Option<ReasonCode>,
}

impl RiskDecision {
    fn allow() -> Self {
        Self {
            decision: DecisionKind::Allow,
            reason_code: None,
        }
    }

    fn reject(reason_code: ReasonCode) -> Self {
        Self {
            decision: DecisionKind::Reject,
            reason_code: Some(reason_code),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RiskDecisionAudit {
    pub ts: i64,
    pub intent_id: String,
    pub signal_id: String,
    pub market_id: String,
    pub risk_state: RiskState,
    pub equity_usd: f64,
    pub open_exposure_usd: f64,
    pub per_trade_limit_usd: f64,
    pub max_exposure_usd: f64,
    pub decision: DecisionKind,
    pub reason_code: Option<ReasonCode>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RiskTransitionAudit {
    pub ts: i64,
    pub from_state: RiskState,
    pub to_state: RiskState,
    pub trigger: String,
    pub operator_note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RiskError {
    InvalidConfig(&'static str),
    InvalidResumeCommand(&'static str),
}

impl core::fmt::Display for RiskError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid config: {msg}"),
            Self::InvalidResumeCommand(msg) => write!(f, "invalid resume command: {msg}"),
        }
    }
}

impl std::error::Error for RiskError {}

pub struct RiskEngine {
    config: RiskConfig,
    state: RiskState,
    external_guard_blocked: bool,
    consecutive_losses: u32,
    decision_audit: Vec<RiskDecisionAudit>,
    transition_audit: Vec<RiskTransitionAudit>,
    pending_alerts: Vec<RiskAlert>,
}

impl RiskEngine {
    pub fn new(config: RiskConfig, now_ts: i64) -> Result<Self, RiskError> {
        config.validate()?;
        Ok(Self {
            config,
            state: RiskState::Running,
            external_guard_blocked: false,
            consecutive_losses: 0,
            decision_audit: Vec::new(),
            transition_audit: vec![RiskTransitionAudit {
                ts: now_ts,
                from_state: RiskState::Running,
                to_state: RiskState::Running,
                trigger: "engine_initialized".to_string(),
                operator_note: None,
            }],
            pending_alerts: Vec::new(),
        })
    }

    pub fn state(&self) -> RiskState {
        self.state
    }

    pub fn decision_audit(&self) -> &[RiskDecisionAudit] {
        &self.decision_audit
    }

    pub fn transition_audit(&self) -> &[RiskTransitionAudit] {
        &self.transition_audit
    }

    pub fn take_pending_alerts(&mut self) -> Vec<RiskAlert> {
        core::mem::take(&mut self.pending_alerts)
    }

    pub fn set_external_guard_blocked(&mut self, blocked: bool) {
        self.external_guard_blocked = blocked;
    }

    pub fn external_guard_blocked(&self) -> bool {
        self.external_guard_blocked
    }

    pub fn evaluate_pre_trade(
        &mut self,
        intent: &OrderIntent,
        snapshot: &AccountSnapshot,
        now_ts: i64,
    ) -> RiskDecision {
        self.refresh_state(now_ts);

        if !self.is_valid_snapshot(snapshot) || !self.is_valid_intent(intent) {
            return self.audit_decision(
                intent,
                snapshot,
                now_ts,
                RiskDecision::reject(ReasonCode::InvalidIntent),
            );
        }

        if self.daily_stop_reached(snapshot) {
            self.transition_to_paused(
                PauseReason::DailyStopBreached,
                "daily_stop_breached",
                now_ts,
                None,
            );
            return self.audit_decision(
                intent,
                snapshot,
                now_ts,
                RiskDecision::reject(ReasonCode::DailyStopBreached),
            );
        }

        if !matches!(self.state, RiskState::Running) {
            return self.audit_decision(
                intent,
                snapshot,
                now_ts,
                RiskDecision::reject(ReasonCode::StateNotRunning),
            );
        }

        if self.external_guard_blocked {
            return self.audit_decision(
                intent,
                snapshot,
                now_ts,
                RiskDecision::reject(ReasonCode::ExternalGuardBlocked),
            );
        }

        let per_trade_limit_usd = snapshot.equity_usd * self.config.per_trade_risk_pct;
        if intent.estimated_loss_usd > per_trade_limit_usd {
            return self.audit_decision(
                intent,
                snapshot,
                now_ts,
                RiskDecision::reject(ReasonCode::RiskPerTradeExceeded),
            );
        }

        let max_exposure_usd = snapshot.equity_usd * self.config.max_exposure_pct;
        if snapshot.open_exposure_usd + intent.notional_usd > max_exposure_usd {
            return self.audit_decision(
                intent,
                snapshot,
                now_ts,
                RiskDecision::reject(ReasonCode::ExposureLimitExceeded),
            );
        }

        self.audit_decision(intent, snapshot, now_ts, RiskDecision::allow())
    }

    pub fn on_trade_closed(&mut self, pnl_usd: f64, snapshot: &AccountSnapshot, now_ts: i64) {
        self.refresh_state(now_ts);

        if pnl_usd < 0.0 {
            self.consecutive_losses += 1;
        } else {
            self.consecutive_losses = 0;
        }

        if self.consecutive_losses >= self.config.max_consecutive_losses {
            self.transition_to_paused(
                PauseReason::ConsecutiveLossesBreached,
                "consecutive_losses_breached",
                now_ts,
                Some(format!("streak={}", self.consecutive_losses)),
            );
        }

        if self.daily_stop_reached(snapshot) {
            self.transition_to_paused(
                PauseReason::DailyStopBreached,
                "daily_stop_breached",
                now_ts,
                None,
            );
        }
    }

    pub fn on_equity_update(&mut self, snapshot: &AccountSnapshot, now_ts: i64) {
        self.refresh_state(now_ts);
        if self.daily_stop_reached(snapshot) {
            self.transition_to_paused(
                PauseReason::DailyStopBreached,
                "daily_stop_breached",
                now_ts,
                None,
            );
        }
    }

    pub fn enter_cooldown(&mut self, now_ts: i64, trigger: &str) {
        if matches!(self.state, RiskState::PausedManualConfirm { .. }) {
            return;
        }
        let until_ts = now_ts + self.config.cooldown_secs as i64;
        let from = self.state;
        let to = RiskState::Cooldown { until_ts };
        self.state = to;
        self.transition_audit.push(RiskTransitionAudit {
            ts: now_ts,
            from_state: from,
            to_state: to,
            trigger: trigger.to_string(),
            operator_note: None,
        });
    }

    pub fn resume_trading(&mut self, operator_note: &str, now_ts: i64) -> Result<(), RiskError> {
        let note = operator_note.trim();
        if note.is_empty() {
            return Err(RiskError::InvalidResumeCommand(
                "operator note must not be empty",
            ));
        }
        if matches!(self.state, RiskState::Running) {
            return Ok(());
        }
        let from = self.state;
        self.state = RiskState::Running;
        self.consecutive_losses = 0;
        self.transition_audit.push(RiskTransitionAudit {
            ts: now_ts,
            from_state: from,
            to_state: self.state,
            trigger: "manual_resume".to_string(),
            operator_note: Some(note.to_string()),
        });
        self.pending_alerts.push(RiskAlert {
            ts: now_ts,
            kind: RiskAlertKind::Resumed,
            state: self.state,
            trigger: "manual_resume".to_string(),
            message: format!("Trading resumed manually. note={note}"),
        });
        Ok(())
    }

    pub fn on_timer_tick(
        &mut self,
        positions: &[PositionSnapshot],
        now_ts: i64,
    ) -> Vec<ForceExitSignal> {
        self.refresh_state(now_ts);
        positions
            .iter()
            .filter(|pos| {
                pos.is_open && now_ts - pos.opened_at_ts > self.config.max_holding_secs as i64
            })
            .map(|pos| ForceExitSignal {
                position_id: pos.position_id.clone(),
                reason: ForceExitReason::TimeStop30s,
            })
            .collect()
    }

    fn refresh_state(&mut self, now_ts: i64) {
        if let RiskState::Cooldown { until_ts } = self.state {
            if now_ts >= until_ts {
                if self.config.require_manual_resume {
                    self.transition_to_paused(
                        PauseReason::CooldownExpired,
                        "cooldown_expired_manual_resume_required",
                        now_ts,
                        None,
                    );
                } else {
                    let from = self.state;
                    self.state = RiskState::Running;
                    self.transition_audit.push(RiskTransitionAudit {
                        ts: now_ts,
                        from_state: from,
                        to_state: self.state,
                        trigger: "cooldown_expired_auto_resume".to_string(),
                        operator_note: None,
                    });
                }
            }
        }
    }

    fn transition_to_paused(
        &mut self,
        reason: PauseReason,
        trigger: &str,
        now_ts: i64,
        operator_note: Option<String>,
    ) {
        if matches!(self.state, RiskState::PausedManualConfirm { .. }) {
            return;
        }
        let from = self.state;
        let to = RiskState::PausedManualConfirm {
            reason,
            since_ts: now_ts,
        };
        if from == to {
            return;
        }
        self.state = to;
        self.transition_audit.push(RiskTransitionAudit {
            ts: now_ts,
            from_state: from,
            to_state: to,
            trigger: trigger.to_string(),
            operator_note,
        });
        self.pending_alerts.push(RiskAlert {
            ts: now_ts,
            kind: RiskAlertKind::Paused,
            state: self.state,
            trigger: trigger.to_string(),
            message: Self::pause_message(reason).to_string(),
        });
    }

    fn daily_stop_reached(&self, snapshot: &AccountSnapshot) -> bool {
        let daily_stop_usd = snapshot.day_start_equity_usd * self.config.daily_stop_pct;
        let drawdown_usd = (snapshot.day_start_equity_usd - snapshot.equity_usd).max(0.0);
        drawdown_usd >= daily_stop_usd
    }

    fn audit_decision(
        &mut self,
        intent: &OrderIntent,
        snapshot: &AccountSnapshot,
        now_ts: i64,
        decision: RiskDecision,
    ) -> RiskDecision {
        let per_trade_limit_usd = snapshot.equity_usd * self.config.per_trade_risk_pct;
        let max_exposure_usd = snapshot.equity_usd * self.config.max_exposure_pct;
        self.decision_audit.push(RiskDecisionAudit {
            ts: now_ts,
            intent_id: intent.intent_id.clone(),
            signal_id: intent.signal_id.clone(),
            market_id: intent.market_id.clone(),
            risk_state: self.state,
            equity_usd: snapshot.equity_usd,
            open_exposure_usd: snapshot.open_exposure_usd,
            per_trade_limit_usd,
            max_exposure_usd,
            decision: decision.decision,
            reason_code: decision.reason_code,
        });
        decision
    }

    fn is_valid_snapshot(&self, snapshot: &AccountSnapshot) -> bool {
        snapshot.equity_usd > 0.0
            && snapshot.day_start_equity_usd > 0.0
            && snapshot.open_exposure_usd >= 0.0
    }

    fn is_valid_intent(&self, intent: &OrderIntent) -> bool {
        intent.estimated_loss_usd >= 0.0
            && intent.notional_usd > 0.0
            && !intent.intent_id.is_empty()
            && !intent.market_id.is_empty()
            && !intent.signal_id.is_empty()
    }

    fn pause_message(reason: PauseReason) -> &'static str {
        match reason {
            PauseReason::DailyStopBreached => "Trading paused: daily stop breached.",
            PauseReason::ConsecutiveLossesBreached => {
                "Trading paused: consecutive losses threshold breached."
            }
            PauseReason::CooldownExpired => {
                "Trading paused: cooldown expired and manual resume is required."
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine() -> RiskEngine {
        RiskEngine::new(RiskConfig::default(), 1_000).expect("valid config")
    }

    fn snapshot() -> AccountSnapshot {
        AccountSnapshot {
            equity_usd: 1_000.0,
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
    fn rejects_when_per_trade_limit_exceeded() {
        let mut risk = engine();
        let decision = risk.evaluate_pre_trade(&intent(3.0, 20.0), &snapshot(), 1_100);
        assert_eq!(decision.decision, DecisionKind::Reject);
        assert_eq!(decision.reason_code, Some(ReasonCode::RiskPerTradeExceeded));
    }

    #[test]
    fn rejects_when_exposure_limit_exceeded() {
        let mut risk = engine();
        let mut snap = snapshot();
        snap.open_exposure_usd = 190.0;
        let decision = risk.evaluate_pre_trade(&intent(2.0, 20.0), &snap, 1_100);
        assert_eq!(decision.decision, DecisionKind::Reject);
        assert_eq!(
            decision.reason_code,
            Some(ReasonCode::ExposureLimitExceeded)
        );
    }

    #[test]
    fn rejects_when_external_guard_is_blocked() {
        let mut risk = engine();
        risk.set_external_guard_blocked(true);

        let decision = risk.evaluate_pre_trade(&intent(1.0, 10.0), &snapshot(), 1_100);
        assert_eq!(decision.decision, DecisionKind::Reject);
        assert_eq!(decision.reason_code, Some(ReasonCode::ExternalGuardBlocked));

        risk.set_external_guard_blocked(false);
        let allowed = risk.evaluate_pre_trade(&intent(1.0, 10.0), &snapshot(), 1_101);
        assert_eq!(allowed.decision, DecisionKind::Allow);
    }

    #[test]
    fn pauses_when_daily_stop_reached() {
        let mut risk = engine();
        let mut snap = snapshot();
        snap.equity_usd = 900.0;
        let decision = risk.evaluate_pre_trade(&intent(1.0, 10.0), &snap, 1_100);
        assert_eq!(decision.decision, DecisionKind::Reject);
        assert_eq!(decision.reason_code, Some(ReasonCode::DailyStopBreached));
        assert!(matches!(
            risk.state(),
            RiskState::PausedManualConfirm {
                reason: PauseReason::DailyStopBreached,
                ..
            }
        ));
    }

    #[test]
    fn pauses_after_consecutive_losses() {
        let mut risk = engine();
        let snap = snapshot();
        risk.on_trade_closed(-1.0, &snap, 1_100);
        risk.on_trade_closed(-1.0, &snap, 1_101);
        risk.on_trade_closed(-1.0, &snap, 1_102);
        assert!(matches!(
            risk.state(),
            RiskState::PausedManualConfirm {
                reason: PauseReason::ConsecutiveLossesBreached,
                ..
            }
        ));
    }

    #[test]
    fn emits_force_exit_when_position_too_old() {
        let mut risk = engine();
        let positions = vec![PositionSnapshot {
            position_id: "pos-1".to_string(),
            opened_at_ts: 1_000,
            is_open: true,
        }];
        let exits = risk.on_timer_tick(&positions, 1_031);
        assert_eq!(exits.len(), 1);
        assert_eq!(exits[0].reason, ForceExitReason::TimeStop30s);
    }

    #[test]
    fn resume_requires_note_and_resets_state() {
        let mut risk = engine();
        let mut snap = snapshot();
        snap.equity_usd = 900.0;
        risk.on_equity_update(&snap, 1_100);

        let empty_resume = risk.resume_trading("   ", 1_101);
        assert!(empty_resume.is_err());

        let resume = risk.resume_trading("operator-confirmed", 1_102);
        assert!(resume.is_ok());
        assert_eq!(risk.state(), RiskState::Running);
    }

    #[test]
    fn creates_pause_alert_when_daily_stop_is_breached() {
        let mut risk = engine();
        let mut snap = snapshot();
        snap.equity_usd = 900.0;

        let _ = risk.evaluate_pre_trade(&intent(1.0, 10.0), &snap, 1_100);
        let alerts = risk.take_pending_alerts();

        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].kind, RiskAlertKind::Paused);
        assert!(alerts[0].message.contains("daily stop"));
    }

    #[test]
    fn creates_resume_alert_after_manual_resume() {
        let mut risk = engine();
        let mut snap = snapshot();
        snap.equity_usd = 900.0;
        risk.on_equity_update(&snap, 1_100);
        let _ = risk.take_pending_alerts();

        let resume = risk.resume_trading("resume-after-check", 1_101);
        assert!(resume.is_ok());
        let alerts = risk.take_pending_alerts();

        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].kind, RiskAlertKind::Resumed);
        assert!(alerts[0].message.contains("resumed"));
    }

    #[test]
    fn validates_config() {
        let mut cfg = RiskConfig::default();
        cfg.per_trade_risk_pct = 0.0;
        let err = cfg.validate();
        assert!(err.is_err());
    }
}
