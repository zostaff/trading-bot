use crate::risk::{RiskAlert, RiskAlertKind, RiskState};
use std::time::Duration;

#[derive(Debug)]
pub enum NotifierError {
    InvalidConfig(String),
    Http(reqwest::Error),
    Api(String),
}

impl core::fmt::Display for NotifierError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(f, "invalid notifier config: {message}"),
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

impl TelegramNotifierConfig {
    pub fn validate(&self) -> Result<(), NotifierError> {
        if self.bot_token.trim().is_empty() {
            return Err(NotifierError::InvalidConfig(
                "bot_token must not be empty".to_string(),
            ));
        }
        if self.chat_id.trim().is_empty() {
            return Err(NotifierError::InvalidConfig(
                "chat_id must not be empty".to_string(),
            ));
        }
        Ok(())
    }
}

pub struct TelegramNotifier {
    client: reqwest::blocking::Client,
    config: TelegramNotifierConfig,
}

impl TelegramNotifier {
    pub fn new(config: TelegramNotifierConfig) -> Result<Self, NotifierError> {
        config.validate()?;
        let client = reqwest::blocking::ClientBuilder::new()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self { client, config })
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

    fn parse_telegram_response(
        status: reqwest::StatusCode,
        body: &str,
    ) -> Result<(), NotifierError> {
        if !status.is_success() {
            return Err(NotifierError::Api(format!("status={status} body={body}")));
        }
        let payload: serde_json::Value = serde_json::from_str(body).map_err(|err| {
            NotifierError::Api(format!("invalid telegram response payload: {err}"))
        })?;
        if payload.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
            let description = payload
                .get("description")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("unknown");
            let error_code = payload
                .get("error_code")
                .and_then(serde_json::Value::as_i64)
                .map(|value| value.to_string())
                .unwrap_or_else(|| "unknown".to_string());
            return Err(NotifierError::Api(format!(
                "telegram api returned ok=false error_code={error_code} description={description}"
            )));
        }
        Ok(())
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
        let body = response.text()?;
        Self::parse_telegram_response(status, &body)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telegram_notifier_config_rejects_empty_fields() {
        let cfg = TelegramNotifierConfig {
            bot_token: " ".to_string(),
            chat_id: "123".to_string(),
        };
        let err = cfg.validate();
        assert!(matches!(err, Err(NotifierError::InvalidConfig(_))));
    }

    #[test]
    fn parse_telegram_response_accepts_ok_true_payload() {
        let result = TelegramNotifier::parse_telegram_response(
            reqwest::StatusCode::OK,
            "{\"ok\":true,\"result\":{}}",
        );
        assert!(result.is_ok());
    }

    #[test]
    fn parse_telegram_response_rejects_ok_false_payload() {
        let result = TelegramNotifier::parse_telegram_response(
            reqwest::StatusCode::OK,
            "{\"ok\":false,\"error_code\":400,\"description\":\"chat not found\"}",
        );
        assert!(matches!(result, Err(NotifierError::Api(_))));
    }

    #[test]
    fn parse_telegram_response_rejects_non_success_status() {
        let result = TelegramNotifier::parse_telegram_response(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            "{\"ok\":false}",
        );
        assert!(matches!(result, Err(NotifierError::Api(_))));
    }
}
