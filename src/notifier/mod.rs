use crate::risk::{RiskAlert, RiskAlertKind, RiskState};

#[derive(Debug)]
pub enum NotifierError {
    Http(reqwest::Error),
    Api(String),
}

impl core::fmt::Display for NotifierError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Http(err) => write!(f, "telegram http error: {err}"),
            Self::Api(message) => write!(f, "telegram api error: {message}"),
        }
    }
}

impl std::error::Error for NotifierError {}

impl From<reqwest::Error> for NotifierError {
    fn from(value: reqwest::Error) -> Self {
        Self::Http(value)
    }
}

pub trait AlertNotifier {
    fn send_risk_alert(&mut self, alert: &RiskAlert) -> Result<(), NotifierError>;
}

#[derive(Debug, Clone)]
pub struct TelegramNotifierConfig {
    pub bot_token: String,
    pub chat_id: String,
}

pub struct TelegramNotifier {
    client: reqwest::blocking::Client,
    config: TelegramNotifierConfig,
}

impl TelegramNotifier {
    pub fn new(config: TelegramNotifierConfig) -> Self {
        Self {
            client: reqwest::blocking::Client::new(),
            config,
        }
    }

    fn endpoint(&self) -> String {
        format!(
            "https://api.telegram.org/bot{}/sendMessage",
            self.config.bot_token
        )
    }

    fn format_alert(alert: &RiskAlert) -> String {
        let kind = match alert.kind {
            RiskAlertKind::Paused => "PAUSED",
            RiskAlertKind::Resumed => "RESUMED",
        };
        let state = match alert.state {
            RiskState::Running => "RUNNING".to_string(),
            RiskState::Cooldown { until_ts } => format!("COOLDOWN(until={until_ts})"),
            RiskState::PausedManualConfirm { reason, since_ts } => {
                format!("PAUSED(reason={reason:?}, since={since_ts})")
            }
        };
        format!(
            "[RISK {kind}]\ntrigger={}\nstate={}\nmessage={}",
            alert.trigger, state, alert.message
        )
    }
}

impl AlertNotifier for TelegramNotifier {
    fn send_risk_alert(&mut self, alert: &RiskAlert) -> Result<(), NotifierError> {
        let endpoint = self.endpoint();
        let message = Self::format_alert(alert);
        let response = self
            .client
            .post(endpoint)
            .form(&[
                ("chat_id", self.config.chat_id.as_str()),
                ("text", message.as_str()),
            ])
            .send()?;
        let status = response.status();
        if !status.is_success() {
            return Err(NotifierError::Api(format!("status={status}")));
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct InMemoryNotifier {
    pub sent_alerts: Vec<RiskAlert>,
}

impl AlertNotifier for InMemoryNotifier {
    fn send_risk_alert(&mut self, alert: &RiskAlert) -> Result<(), NotifierError> {
        self.sent_alerts.push(alert.clone());
        Ok(())
    }
}
