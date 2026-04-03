use crate::execution::{ExecutionReport, ExecutionStatus};
use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageBackendKind {
    Jsonl,
}

impl StorageBackendKind {
    fn parse(value: &str) -> Result<Self, StorageConfigError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "jsonl" => Ok(Self::Jsonl),
            other => Err(StorageConfigError::InvalidBackend(other.to_string())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageConfig {
    pub backend: StorageBackendKind,
    pub root_path: String,
    pub flush_interval_ms: u64,
    pub max_buffer_events: usize,
    pub retention_days: u32,
    pub archive_enabled: bool,
    pub archive_path: Option<String>,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            backend: StorageBackendKind::Jsonl,
            root_path: "./data/storage".to_string(),
            flush_interval_ms: 1_000,
            max_buffer_events: 20_000,
            retention_days: 30,
            archive_enabled: false,
            archive_path: None,
        }
    }
}

impl StorageConfig {
    pub fn from_env() -> Result<Self, StorageConfigError> {
        let mut cfg = Self::default();

        if let Ok(value) = std::env::var("STORAGE_BACKEND") {
            cfg.backend = StorageBackendKind::parse(&value)?;
        }
        if let Ok(value) = std::env::var("STORAGE_ROOT_PATH") {
            cfg.root_path = value;
        }
        if let Ok(value) = std::env::var("STORAGE_FLUSH_INTERVAL_MS") {
            cfg.flush_interval_ms =
                parse_env_numeric("STORAGE_FLUSH_INTERVAL_MS", &value, |v| v.parse::<u64>())?;
        }
        if let Ok(value) = std::env::var("STORAGE_MAX_BUFFER_EVENTS") {
            cfg.max_buffer_events =
                parse_env_numeric("STORAGE_MAX_BUFFER_EVENTS", &value, |v| v.parse::<usize>())?;
        }
        if let Ok(value) = std::env::var("STORAGE_RETENTION_DAYS") {
            cfg.retention_days =
                parse_env_numeric("STORAGE_RETENTION_DAYS", &value, |v| v.parse::<u32>())?;
        }
        if let Ok(value) = std::env::var("STORAGE_ARCHIVE_ENABLED") {
            cfg.archive_enabled = parse_env_bool("STORAGE_ARCHIVE_ENABLED", &value)?;
        }
        if let Ok(value) = std::env::var("STORAGE_ARCHIVE_PATH") {
            cfg.archive_path = Some(value);
        }

        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), StorageConfigError> {
        if self.root_path.trim().is_empty() {
            return Err(StorageConfigError::InvalidValue {
                field: "root_path",
                message: "must not be empty".to_string(),
            });
        }
        if self.flush_interval_ms == 0 {
            return Err(StorageConfigError::InvalidValue {
                field: "flush_interval_ms",
                message: "must be > 0".to_string(),
            });
        }
        if self.max_buffer_events == 0 {
            return Err(StorageConfigError::InvalidValue {
                field: "max_buffer_events",
                message: "must be > 0".to_string(),
            });
        }
        if self.retention_days == 0 {
            return Err(StorageConfigError::InvalidValue {
                field: "retention_days",
                message: "must be > 0".to_string(),
            });
        }
        if self.archive_enabled {
            let archive_path = self
                .archive_path
                .as_ref()
                .ok_or(StorageConfigError::MissingArchivePath)?;
            if archive_path.trim().is_empty() {
                return Err(StorageConfigError::InvalidValue {
                    field: "archive_path",
                    message: "must not be empty when archive_enabled=true".to_string(),
                });
            }
            if archive_path == &self.root_path {
                return Err(StorageConfigError::InvalidValue {
                    field: "archive_path",
                    message: "must differ from root_path".to_string(),
                });
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageConfigError {
    InvalidBackend(String),
    InvalidValue {
        field: &'static str,
        message: String,
    },
    ParseEnv {
        field: &'static str,
        value: String,
    },
    MissingArchivePath,
}

impl core::fmt::Display for StorageConfigError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidBackend(value) => write!(f, "invalid storage backend: {value}"),
            Self::InvalidValue { field, message } => {
                write!(f, "invalid value for {field}: {message}")
            }
            Self::ParseEnv { field, value } => {
                write!(f, "failed to parse env value for {field}: {value}")
            }
            Self::MissingArchivePath => {
                write!(f, "archive_path is required when archive_enabled=true")
            }
        }
    }
}

impl std::error::Error for StorageConfigError {}

fn parse_env_numeric<T, F>(
    field: &'static str,
    value: &str,
    parser: F,
) -> Result<T, StorageConfigError>
where
    F: FnOnce(&str) -> Result<T, std::num::ParseIntError>,
{
    parser(value).map_err(|_| StorageConfigError::ParseEnv {
        field,
        value: value.to_string(),
    })
}

fn parse_env_bool(field: &'static str, value: &str) -> Result<bool, StorageConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        _ => Err(StorageConfigError::ParseEnv {
            field,
            value: value.to_string(),
        }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageSubsystem {
    MarketData,
    Signal,
    Risk,
    Execution,
    TradingCycle,
    StorageMetrics,
}

impl StorageSubsystem {
    fn as_str(&self) -> &'static str {
        match self {
            Self::MarketData => "market_data",
            Self::Signal => "signal",
            Self::Risk => "risk",
            Self::Execution => "execution",
            Self::TradingCycle => "trading_cycle",
            Self::StorageMetrics => "storage_metrics",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "market_data" => Some(Self::MarketData),
            "signal" => Some(Self::Signal),
            "risk" => Some(Self::Risk),
            "execution" => Some(Self::Execution),
            "trading_cycle" => Some(Self::TradingCycle),
            "storage_metrics" => Some(Self::StorageMetrics),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageEventEnvelope {
    pub event_id: String,
    pub run_id: String,
    pub subsystem: StorageSubsystem,
    pub event_type: String,
    pub event_ts_ms: i64,
    pub ingest_ts_ms: i64,
    pub schema_version: u16,
    pub payload_json: String,
}

impl StorageEventEnvelope {
    pub fn validate(&self) -> Result<(), StorageEnvelopeError> {
        if self.event_id.trim().is_empty() {
            return Err(StorageEnvelopeError::MissingField("event_id"));
        }
        if self.run_id.trim().is_empty() {
            return Err(StorageEnvelopeError::MissingField("run_id"));
        }
        if self.event_type.trim().is_empty() {
            return Err(StorageEnvelopeError::MissingField("event_type"));
        }
        if self.schema_version == 0 {
            return Err(StorageEnvelopeError::InvalidSchemaVersion(
                self.schema_version,
            ));
        }
        serde_json::from_str::<serde_json::Value>(&self.payload_json)
            .map_err(|err| StorageEnvelopeError::InvalidPayload(err.to_string()))?;
        Ok(())
    }

    pub fn to_json_value(&self) -> Result<serde_json::Value, StorageEnvelopeError> {
        self.validate()?;
        let payload: serde_json::Value = serde_json::from_str(&self.payload_json)
            .map_err(|err| StorageEnvelopeError::InvalidPayload(err.to_string()))?;
        Ok(serde_json::json!({
            "event_id": self.event_id,
            "run_id": self.run_id,
            "subsystem": self.subsystem.as_str(),
            "event_type": self.event_type,
            "event_ts_ms": self.event_ts_ms,
            "ingest_ts_ms": self.ingest_ts_ms,
            "schema_version": self.schema_version,
            "payload": payload,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageEnvelopeError {
    MissingField(&'static str),
    InvalidSchemaVersion(u16),
    InvalidPayload(String),
}

impl core::fmt::Display for StorageEnvelopeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField(field) => write!(f, "missing envelope field: {field}"),
            Self::InvalidSchemaVersion(version) => {
                write!(f, "invalid schema_version: {version}")
            }
            Self::InvalidPayload(message) => write!(f, "invalid payload_json: {message}"),
        }
    }
}

impl std::error::Error for StorageEnvelopeError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StorageStream {
    Events,
    TradeLedger,
    Equity,
    Reports,
}

impl StorageStream {
    const ALL: [Self; 4] = [Self::Events, Self::TradeLedger, Self::Equity, Self::Reports];

    fn as_file_name(&self) -> &'static str {
        match self {
            Self::Events => "events.jsonl",
            Self::TradeLedger => "trade_ledger.jsonl",
            Self::Equity => "equity.jsonl",
            Self::Reports => "reports.jsonl",
        }
    }
}

fn classify_stream(event_type: &str) -> StorageStream {
    if event_type.starts_with("trade_ledger.") {
        StorageStream::TradeLedger
    } else if event_type.starts_with("equity.") {
        StorageStream::Equity
    } else if event_type.starts_with("report.") {
        StorageStream::Reports
    } else {
        StorageStream::Events
    }
}

#[derive(Debug)]
pub enum StorageBackendError {
    Io(std::io::Error),
    Serde(serde_json::Error),
    InvalidCheckpointName(String),
}

impl core::fmt::Display for StorageBackendError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "storage io error: {err}"),
            Self::Serde(err) => write!(f, "storage serialization error: {err}"),
            Self::InvalidCheckpointName(name) => {
                write!(f, "invalid checkpoint name: {name}")
            }
        }
    }
}

impl std::error::Error for StorageBackendError {}

impl From<std::io::Error> for StorageBackendError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<serde_json::Error> for StorageBackendError {
    fn from(value: serde_json::Error) -> Self {
        Self::Serde(value)
    }
}

pub trait AppendOnlyBackend {
    fn append(
        &mut self,
        stream: StorageStream,
        payload: &serde_json::Value,
    ) -> Result<(), StorageBackendError>;
    fn read_stream(
        &self,
        stream: StorageStream,
    ) -> Result<Vec<serde_json::Value>, StorageBackendError>;
    fn write_checkpoint(
        &mut self,
        name: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageBackendError>;
    fn read_checkpoint(&self, name: &str)
        -> Result<Option<serde_json::Value>, StorageBackendError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonlBackend {
    root_path: PathBuf,
}

impl JsonlBackend {
    pub fn new(config: &StorageConfig) -> Result<Self, StorageBackendError> {
        config.validate().map_err(|err| {
            StorageBackendError::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, err))
        })?;

        let root_path = PathBuf::from(&config.root_path);
        std::fs::create_dir_all(&root_path)?;
        std::fs::create_dir_all(root_path.join("checkpoints"))?;

        for stream in StorageStream::ALL {
            let path = root_path.join(stream.as_file_name());
            if !path.exists() {
                let _ = OpenOptions::new().create(true).append(true).open(path)?;
            }
        }

        Ok(Self { root_path })
    }

    fn stream_path(&self, stream: StorageStream) -> PathBuf {
        self.root_path.join(stream.as_file_name())
    }

    fn checkpoint_path(&self, name: &str) -> Result<PathBuf, StorageBackendError> {
        if name.trim().is_empty() || name.contains('/') || name.contains('\\') {
            return Err(StorageBackendError::InvalidCheckpointName(name.to_string()));
        }
        Ok(self
            .root_path
            .join("checkpoints")
            .join(format!("{name}.json")))
    }
}

impl AppendOnlyBackend for JsonlBackend {
    fn append(
        &mut self,
        stream: StorageStream,
        payload: &serde_json::Value,
    ) -> Result<(), StorageBackendError> {
        let path = self.stream_path(stream);
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        let mut line = serde_json::to_string(payload)?;
        line.push('\n');
        file.write_all(line.as_bytes())?;
        Ok(())
    }

    fn read_stream(
        &self,
        stream: StorageStream,
    ) -> Result<Vec<serde_json::Value>, StorageBackendError> {
        let path = self.stream_path(stream);
        if !path.exists() {
            return Ok(Vec::new());
        }
        let content = std::fs::read_to_string(path)?;
        let mut out = Vec::new();
        for line in content.lines() {
            if line.trim().is_empty() {
                continue;
            }
            out.push(serde_json::from_str::<serde_json::Value>(line)?);
        }
        Ok(out)
    }

    fn write_checkpoint(
        &mut self,
        name: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageBackendError> {
        let path = self.checkpoint_path(name)?;
        std::fs::write(path, serde_json::to_vec(payload)?)?;
        Ok(())
    }

    fn read_checkpoint(
        &self,
        name: &str,
    ) -> Result<Option<serde_json::Value>, StorageBackendError> {
        let path = self.checkpoint_path(name)?;
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read(path)?;
        Ok(Some(serde_json::from_slice(&raw)?))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupReserveOutcome {
    Reserved,
    Duplicate,
}

#[derive(Debug)]
pub enum DedupIndexError {
    Io(std::io::Error),
    Serde(serde_json::Error),
    CorruptedLine(String),
    InvalidEventId,
}

impl core::fmt::Display for DedupIndexError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "dedup io error: {err}"),
            Self::Serde(err) => write!(f, "dedup serialization error: {err}"),
            Self::CorruptedLine(line) => write!(f, "corrupted dedup index line: {line}"),
            Self::InvalidEventId => write!(f, "event_id must not be empty"),
        }
    }
}

impl std::error::Error for DedupIndexError {}

impl From<std::io::Error> for DedupIndexError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<serde_json::Error> for DedupIndexError {
    fn from(value: serde_json::Error) -> Self {
        Self::Serde(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupIndex {
    seen_event_ids: BTreeSet<String>,
    index_path: PathBuf,
    dedup_hits_total: u64,
}

impl DedupIndex {
    pub fn new(root_path: impl AsRef<Path>) -> Result<Self, DedupIndexError> {
        let index_path = root_path.as_ref().join("dedup_index.jsonl");
        if let Some(parent) = index_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let mut seen_event_ids = BTreeSet::new();
        if index_path.exists() {
            let content = std::fs::read_to_string(&index_path)?;
            for line in content.lines() {
                if line.trim().is_empty() {
                    continue;
                }
                let parsed: serde_json::Value = serde_json::from_str(line)?;
                let event_id = parsed
                    .get("event_id")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| DedupIndexError::CorruptedLine(line.to_string()))?;
                if event_id.trim().is_empty() {
                    return Err(DedupIndexError::CorruptedLine(line.to_string()));
                }
                seen_event_ids.insert(event_id.to_string());
            }
        }

        Ok(Self {
            seen_event_ids,
            index_path,
            dedup_hits_total: 0,
        })
    }

    pub fn reserve_event_id(
        &mut self,
        event_id: &str,
    ) -> Result<DedupReserveOutcome, DedupIndexError> {
        if event_id.trim().is_empty() {
            return Err(DedupIndexError::InvalidEventId);
        }
        if self.seen_event_ids.contains(event_id) {
            self.dedup_hits_total = self.dedup_hits_total.saturating_add(1);
            return Ok(DedupReserveOutcome::Duplicate);
        }

        let record = serde_json::json!({ "event_id": event_id });
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.index_path)?;
        let mut line = serde_json::to_string(&record)?;
        line.push('\n');
        file.write_all(line.as_bytes())?;
        self.seen_event_ids.insert(event_id.to_string());
        Ok(DedupReserveOutcome::Reserved)
    }

    pub fn dedup_hits_total(&self) -> u64 {
        self.dedup_hits_total
    }

    pub fn seen_event_ids_total(&self) -> usize {
        self.seen_event_ids.len()
    }
}

#[derive(Debug)]
pub enum StorageRouterError {
    Config(StorageConfigError),
    Envelope(StorageEnvelopeError),
    Dedup(DedupIndexError),
    Backend(StorageBackendError),
}

impl core::fmt::Display for StorageRouterError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Config(err) => write!(f, "storage config error: {err}"),
            Self::Envelope(err) => write!(f, "storage envelope error: {err}"),
            Self::Dedup(err) => write!(f, "storage dedup error: {err}"),
            Self::Backend(err) => write!(f, "storage backend error: {err}"),
        }
    }
}

impl std::error::Error for StorageRouterError {}

impl From<StorageConfigError> for StorageRouterError {
    fn from(value: StorageConfigError) -> Self {
        Self::Config(value)
    }
}

impl From<StorageEnvelopeError> for StorageRouterError {
    fn from(value: StorageEnvelopeError) -> Self {
        Self::Envelope(value)
    }
}

impl From<DedupIndexError> for StorageRouterError {
    fn from(value: DedupIndexError) -> Self {
        Self::Dedup(value)
    }
}

impl From<StorageBackendError> for StorageRouterError {
    fn from(value: StorageBackendError) -> Self {
        Self::Backend(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageAppendResult {
    pub stream: StorageStream,
    pub dedup_hit: bool,
}

pub struct StorageRouter<B: AppendOnlyBackend> {
    backend: B,
    dedup_index: DedupIndex,
}

impl<B: AppendOnlyBackend> StorageRouter<B> {
    pub fn with_backend(backend: B, dedup_index: DedupIndex) -> Self {
        Self {
            backend,
            dedup_index,
        }
    }

    pub fn append_event(
        &mut self,
        envelope: &StorageEventEnvelope,
    ) -> Result<StorageAppendResult, StorageRouterError> {
        envelope.validate()?;
        let stream = classify_stream(&envelope.event_type);
        match self.dedup_index.reserve_event_id(&envelope.event_id)? {
            DedupReserveOutcome::Duplicate => Ok(StorageAppendResult {
                stream,
                dedup_hit: true,
            }),
            DedupReserveOutcome::Reserved => {
                let payload = envelope.to_json_value()?;
                self.backend.append(stream, &payload)?;
                Ok(StorageAppendResult {
                    stream,
                    dedup_hit: false,
                })
            }
        }
    }

    pub fn dedup_hits_total(&self) -> u64 {
        self.dedup_index.dedup_hits_total()
    }

    pub fn seen_event_ids_total(&self) -> usize {
        self.dedup_index.seen_event_ids_total()
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }
}

impl StorageRouter<JsonlBackend> {
    pub fn from_config(config: &StorageConfig) -> Result<Self, StorageRouterError> {
        config.validate()?;
        let backend = JsonlBackend::new(config)?;
        let dedup_index = DedupIndex::new(Path::new(&config.root_path))?;
        Ok(Self {
            backend,
            dedup_index,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TradeLedgerRecord {
    pub trade_id: String,
    pub run_id: String,
    pub market_id: String,
    pub entry_ts_ms: i64,
    pub exit_ts_ms: i64,
    pub side: String,
    pub notional_usd: f64,
    pub realized_pnl_usd: f64,
    pub realized_fee_usd: f64,
    pub realized_slippage_bps: i64,
    pub mae_usd: f64,
    pub mfe_usd: f64,
    pub reconciliation_flag: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TradeLedgerProjectionInput {
    pub trade_id: String,
    pub run_id: String,
    pub side: String,
    pub notional_usd: f64,
    pub entry_ts_ms: i64,
    pub exit_ts_ms: i64,
    pub realized_pnl_usd: f64,
    pub mae_usd: f64,
    pub mfe_usd: f64,
    pub report: ExecutionReport,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TradeLedgerProjectorError {
    MissingField(&'static str),
    InvalidValue {
        field: &'static str,
        message: String,
    },
}

impl core::fmt::Display for TradeLedgerProjectorError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingField(field) => write!(f, "missing field: {field}"),
            Self::InvalidValue { field, message } => write!(f, "invalid {field}: {message}"),
        }
    }
}

impl std::error::Error for TradeLedgerProjectorError {}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct TradeLedgerProjector {
    records: Vec<TradeLedgerRecord>,
}

impl TradeLedgerProjector {
    pub fn apply_execution_report(
        &mut self,
        input: TradeLedgerProjectionInput,
    ) -> Result<TradeLedgerRecord, TradeLedgerProjectorError> {
        if input.trade_id.trim().is_empty() {
            return Err(TradeLedgerProjectorError::MissingField("trade_id"));
        }
        if input.run_id.trim().is_empty() {
            return Err(TradeLedgerProjectorError::MissingField("run_id"));
        }
        if input.side.trim().is_empty() {
            return Err(TradeLedgerProjectorError::MissingField("side"));
        }
        if input.notional_usd <= 0.0 || !input.notional_usd.is_finite() {
            return Err(TradeLedgerProjectorError::InvalidValue {
                field: "notional_usd",
                message: "must be finite and > 0".to_string(),
            });
        }
        if input.exit_ts_ms < input.entry_ts_ms {
            return Err(TradeLedgerProjectorError::InvalidValue {
                field: "exit_ts_ms",
                message: "must be >= entry_ts_ms".to_string(),
            });
        }

        let reconciliation_flag = if input.report.final_status.is_terminal() {
            None
        } else {
            Some("non_terminal_report".to_string())
        };

        let record = TradeLedgerRecord {
            trade_id: input.trade_id,
            run_id: input.run_id,
            market_id: input.report.market_id,
            entry_ts_ms: input.entry_ts_ms,
            exit_ts_ms: input.exit_ts_ms,
            side: input.side,
            notional_usd: input.notional_usd,
            realized_pnl_usd: input.realized_pnl_usd,
            realized_fee_usd: input.report.realized_fee_usd,
            realized_slippage_bps: input.report.realized_slippage_bps,
            mae_usd: input.mae_usd,
            mfe_usd: input.mfe_usd,
            reconciliation_flag,
        };
        self.records.push(record.clone());
        Ok(record)
    }

    pub fn records(&self) -> &[TradeLedgerRecord] {
        &self.records
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EquityTimelinePoint {
    pub run_id: String,
    pub ts_ms: i64,
    pub equity_usd: f64,
    pub peak_equity_usd: f64,
    pub drawdown_pct: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EquityTimelineError {
    MissingRunId,
    InvalidEquity,
    OutOfOrderTs {
        previous_ts_ms: i64,
        current_ts_ms: i64,
    },
}

impl core::fmt::Display for EquityTimelineError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::MissingRunId => write!(f, "run_id must not be empty"),
            Self::InvalidEquity => write!(f, "equity_usd must be finite"),
            Self::OutOfOrderTs {
                previous_ts_ms,
                current_ts_ms,
            } => write!(
                f,
                "equity timeline out-of-order: previous={previous_ts_ms} current={current_ts_ms}"
            ),
        }
    }
}

impl std::error::Error for EquityTimelineError {}

#[derive(Debug, Clone, PartialEq)]
struct EquityRunState {
    last_ts_ms: i64,
    peak_equity_usd: f64,
    max_drawdown_pct: f64,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct EquityTimelineProjector {
    points: Vec<EquityTimelinePoint>,
    per_run_state: std::collections::BTreeMap<String, EquityRunState>,
}

impl EquityTimelineProjector {
    pub fn apply_equity_point(
        &mut self,
        run_id: &str,
        ts_ms: i64,
        equity_usd: f64,
    ) -> Result<EquityTimelinePoint, EquityTimelineError> {
        if run_id.trim().is_empty() {
            return Err(EquityTimelineError::MissingRunId);
        }
        if !equity_usd.is_finite() {
            return Err(EquityTimelineError::InvalidEquity);
        }

        let state = self
            .per_run_state
            .entry(run_id.to_string())
            .or_insert(EquityRunState {
                last_ts_ms: i64::MIN,
                peak_equity_usd: equity_usd,
                max_drawdown_pct: 0.0,
            });

        if ts_ms < state.last_ts_ms {
            return Err(EquityTimelineError::OutOfOrderTs {
                previous_ts_ms: state.last_ts_ms,
                current_ts_ms: ts_ms,
            });
        }

        state.last_ts_ms = ts_ms;
        if equity_usd > state.peak_equity_usd {
            state.peak_equity_usd = equity_usd;
        }

        let drawdown_pct = if state.peak_equity_usd > 0.0 {
            ((state.peak_equity_usd - equity_usd) / state.peak_equity_usd).max(0.0)
        } else {
            0.0
        };
        if drawdown_pct > state.max_drawdown_pct {
            state.max_drawdown_pct = drawdown_pct;
        }

        let point = EquityTimelinePoint {
            run_id: run_id.to_string(),
            ts_ms,
            equity_usd,
            peak_equity_usd: state.peak_equity_usd,
            drawdown_pct,
        };
        self.points.push(point.clone());
        Ok(point)
    }

    pub fn max_drawdown_pct(&self, run_id: &str) -> Option<f64> {
        self.per_run_state
            .get(run_id)
            .map(|state| state.max_drawdown_pct)
    }

    pub fn points(&self) -> &[EquityTimelinePoint] {
        &self.points
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PaperPerformanceMetrics {
    pub run_id: String,
    pub trades_total: usize,
    pub wins_total: usize,
    pub losses_total: usize,
    pub win_rate: f64,
    pub profit_factor: f64,
    pub expectancy_usd: f64,
    pub avg_hold_secs: f64,
    pub mae_usd: f64,
    pub mfe_usd: f64,
    pub total_pnl_usd: f64,
    pub insufficient_sample: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaperMetricsConfig {
    pub min_trades_for_reporting: usize,
}

impl Default for PaperMetricsConfig {
    fn default() -> Self {
        Self {
            min_trades_for_reporting: 30,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PaperMetricsEngine {
    config: PaperMetricsConfig,
}

impl PaperMetricsEngine {
    pub fn new(config: PaperMetricsConfig) -> Self {
        Self { config }
    }

    pub fn recompute(
        &self,
        run_id: &str,
        records: &[TradeLedgerRecord],
    ) -> PaperPerformanceMetrics {
        let filtered = records
            .iter()
            .filter(|record| record.run_id == run_id && record.reconciliation_flag.is_none())
            .collect::<Vec<_>>();

        let trades_total = filtered.len();
        let wins_total = filtered
            .iter()
            .filter(|record| record.realized_pnl_usd > 0.0)
            .count();
        let losses_total = filtered
            .iter()
            .filter(|record| record.realized_pnl_usd < 0.0)
            .count();

        let gross_profit = filtered
            .iter()
            .filter(|record| record.realized_pnl_usd > 0.0)
            .map(|record| record.realized_pnl_usd)
            .sum::<f64>();
        let gross_loss_abs = filtered
            .iter()
            .filter(|record| record.realized_pnl_usd < 0.0)
            .map(|record| record.realized_pnl_usd.abs())
            .sum::<f64>();
        let total_pnl_usd = filtered
            .iter()
            .map(|record| record.realized_pnl_usd)
            .sum::<f64>();

        let win_rate = if trades_total > 0 {
            wins_total as f64 / trades_total as f64
        } else {
            0.0
        };
        let profit_factor = if gross_loss_abs > 0.0 {
            gross_profit / gross_loss_abs
        } else if gross_profit > 0.0 {
            f64::INFINITY
        } else {
            0.0
        };
        let expectancy_usd = if trades_total > 0 {
            total_pnl_usd / trades_total as f64
        } else {
            0.0
        };
        let avg_hold_secs = if trades_total > 0 {
            filtered
                .iter()
                .map(|record| ((record.exit_ts_ms - record.entry_ts_ms) as f64) / 1_000.0)
                .sum::<f64>()
                / trades_total as f64
        } else {
            0.0
        };
        let mae_usd = if trades_total > 0 {
            filtered.iter().map(|record| record.mae_usd).sum::<f64>() / trades_total as f64
        } else {
            0.0
        };
        let mfe_usd = if trades_total > 0 {
            filtered.iter().map(|record| record.mfe_usd).sum::<f64>() / trades_total as f64
        } else {
            0.0
        };

        PaperPerformanceMetrics {
            run_id: run_id.to_string(),
            trades_total,
            wins_total,
            losses_total,
            win_rate,
            profit_factor,
            expectancy_usd,
            avg_hold_secs,
            mae_usd,
            mfe_usd,
            total_pnl_usd,
            insufficient_sample: trades_total < self.config.min_trades_for_reporting,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionDiagnosticsSnapshot {
    pub run_id: String,
    pub market_id: String,
    pub requests_total: usize,
    pub retries_total: usize,
    pub retry_rate: f64,
    pub expired_total: usize,
    pub expired_rate: f64,
    pub failed_total: usize,
    pub failed_rate: f64,
    pub submit_latency_p50_ms: Option<i64>,
    pub submit_latency_p95_ms: Option<i64>,
    pub fill_latency_p50_ms: Option<i64>,
    pub fill_latency_p95_ms: Option<i64>,
    pub slippage_bps_p50: Option<i64>,
    pub slippage_bps_p95: Option<i64>,
}

#[derive(Debug, Default, Clone, PartialEq)]
struct ExecutionDiagnosticsAccumulator {
    requests_total: usize,
    retries_total: usize,
    expired_total: usize,
    failed_total: usize,
    submit_latencies_ms: Vec<i64>,
    fill_latencies_ms: Vec<i64>,
    slippage_bps: Vec<i64>,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct ExecutionDiagnosticsAggregator {
    by_run_market: std::collections::BTreeMap<(String, String), ExecutionDiagnosticsAccumulator>,
}

impl ExecutionDiagnosticsAggregator {
    pub fn observe_report(&mut self, run_id: &str, report: &ExecutionReport) {
        let key = (run_id.to_string(), report.market_id.clone());
        let bucket = self.by_run_market.entry(key).or_default();
        bucket.requests_total = bucket.requests_total.saturating_add(1);
        bucket.retries_total = bucket
            .retries_total
            .saturating_add((report.attempts_total.saturating_sub(1)) as usize);
        if matches!(report.final_status, ExecutionStatus::Expired) {
            bucket.expired_total = bucket.expired_total.saturating_add(1);
        }
        if matches!(
            report.final_status,
            ExecutionStatus::Failed
                | ExecutionStatus::FailedRetryExhausted
                | ExecutionStatus::Rejected
        ) {
            bucket.failed_total = bucket.failed_total.saturating_add(1);
        }
        if report.submit_latency_ms >= 0 {
            bucket.submit_latencies_ms.push(report.submit_latency_ms);
        }
        if let Some(fill_latency_ms) = report.fill_latency_ms {
            if fill_latency_ms >= 0 {
                bucket.fill_latencies_ms.push(fill_latency_ms);
            }
        }
        bucket.slippage_bps.push(report.realized_slippage_bps);
    }

    pub fn snapshot(&self, run_id: &str, market_id: &str) -> Option<ExecutionDiagnosticsSnapshot> {
        let key = (run_id.to_string(), market_id.to_string());
        let bucket = self.by_run_market.get(&key)?;
        let total = bucket.requests_total.max(1) as f64;

        Some(ExecutionDiagnosticsSnapshot {
            run_id: run_id.to_string(),
            market_id: market_id.to_string(),
            requests_total: bucket.requests_total,
            retries_total: bucket.retries_total,
            retry_rate: bucket.retries_total as f64 / total,
            expired_total: bucket.expired_total,
            expired_rate: bucket.expired_total as f64 / total,
            failed_total: bucket.failed_total,
            failed_rate: bucket.failed_total as f64 / total,
            submit_latency_p50_ms: percentile_i64(&bucket.submit_latencies_ms, 0.50),
            submit_latency_p95_ms: percentile_i64(&bucket.submit_latencies_ms, 0.95),
            fill_latency_p50_ms: percentile_i64(&bucket.fill_latencies_ms, 0.50),
            fill_latency_p95_ms: percentile_i64(&bucket.fill_latencies_ms, 0.95),
            slippage_bps_p50: percentile_i64(&bucket.slippage_bps, 0.50),
            slippage_bps_p95: percentile_i64(&bucket.slippage_bps, 0.95),
        })
    }
}

fn percentile_i64(input: &[i64], percentile: f64) -> Option<i64> {
    if input.is_empty() {
        return None;
    }
    let mut values = input.to_vec();
    values.sort_unstable();
    let clamped = percentile.clamp(0.0, 1.0);
    let index = ((values.len() - 1) as f64 * clamped).round() as usize;
    values.get(index).copied()
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GoLiveGateCriteria {
    pub min_trades: usize,
    pub min_expectancy_usd: f64,
    pub max_drawdown_pct: f64,
    pub max_failed_rate: f64,
    pub max_expired_rate: f64,
    pub require_zero_critical_incidents: bool,
}

impl Default for GoLiveGateCriteria {
    fn default() -> Self {
        Self {
            min_trades: 30,
            min_expectancy_usd: 0.0,
            max_drawdown_pct: 0.10,
            max_failed_rate: 0.02,
            max_expired_rate: 0.05,
            require_zero_critical_incidents: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoLiveGateResult {
    pub pass: bool,
    pub insufficient_sample: bool,
    pub failed_checks: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GoLiveGateEvaluator;

impl GoLiveGateEvaluator {
    pub fn evaluate(
        &self,
        performance: &PaperPerformanceMetrics,
        execution: &ExecutionDiagnosticsSnapshot,
        max_drawdown_pct: f64,
        critical_incidents: usize,
        criteria: GoLiveGateCriteria,
    ) -> GoLiveGateResult {
        let mut failed_checks = Vec::new();
        if performance.trades_total < criteria.min_trades {
            failed_checks.push(format!(
                "trades_total={} below min_trades={}",
                performance.trades_total, criteria.min_trades
            ));
        }
        if performance.expectancy_usd < criteria.min_expectancy_usd {
            failed_checks.push(format!(
                "expectancy_usd={:.6} below min_expectancy_usd={:.6}",
                performance.expectancy_usd, criteria.min_expectancy_usd
            ));
        }
        if max_drawdown_pct > criteria.max_drawdown_pct {
            failed_checks.push(format!(
                "max_drawdown_pct={:.6} exceeds limit={:.6}",
                max_drawdown_pct, criteria.max_drawdown_pct
            ));
        }
        if execution.failed_rate > criteria.max_failed_rate {
            failed_checks.push(format!(
                "failed_rate={:.6} exceeds limit={:.6}",
                execution.failed_rate, criteria.max_failed_rate
            ));
        }
        if execution.expired_rate > criteria.max_expired_rate {
            failed_checks.push(format!(
                "expired_rate={:.6} exceeds limit={:.6}",
                execution.expired_rate, criteria.max_expired_rate
            ));
        }
        if criteria.require_zero_critical_incidents && critical_incidents > 0 {
            failed_checks.push(format!(
                "critical_incidents={} must be 0",
                critical_incidents
            ));
        }

        let insufficient_sample = performance.insufficient_sample;
        if insufficient_sample {
            failed_checks.push("insufficient_sample=true".to_string());
        }

        GoLiveGateResult {
            pass: failed_checks.is_empty(),
            insufficient_sample,
            failed_checks,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DailySummaryReport {
    pub report_id: String,
    pub report_version: u16,
    pub generated_ts_ms: i64,
    pub run_id: String,
    pub date_utc: String,
    pub trades_total: u32,
    pub pnl_usd: f64,
    pub expectancy_usd: f64,
    pub max_drawdown_pct: f64,
    pub execution_failed_rate: f64,
    pub critical_incidents: usize,
    pub gate_passed: bool,
    pub failed_gate_checks: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DailySummaryBuilder {
    pub report_version: u16,
}

impl Default for DailySummaryBuilder {
    fn default() -> Self {
        Self { report_version: 1 }
    }
}

impl DailySummaryBuilder {
    pub fn build(
        &self,
        report_id: &str,
        run_id: &str,
        date_utc: &str,
        generated_ts_ms: i64,
        performance: &PaperPerformanceMetrics,
        execution: &ExecutionDiagnosticsSnapshot,
        max_drawdown_pct: f64,
        critical_incidents: usize,
        gate: &GoLiveGateResult,
    ) -> DailySummaryReport {
        DailySummaryReport {
            report_id: report_id.to_string(),
            report_version: self.report_version,
            generated_ts_ms,
            run_id: run_id.to_string(),
            date_utc: date_utc.to_string(),
            trades_total: performance.trades_total as u32,
            pnl_usd: performance.total_pnl_usd,
            expectancy_usd: performance.expectancy_usd,
            max_drawdown_pct,
            execution_failed_rate: execution.failed_rate,
            critical_incidents,
            gate_passed: gate.pass,
            failed_gate_checks: gate.failed_checks.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplayQueryFilter {
    pub run_id: Option<String>,
    pub subsystem: Option<StorageSubsystem>,
    pub event_type: Option<String>,
    pub ts_range_ms: Option<(i64, i64)>,
}

#[derive(Debug)]
pub enum ReplayQueryError {
    InvalidRange { start_ms: i64, end_ms: i64 },
    CorruptedRecord(String),
    Backend(StorageBackendError),
}

impl core::fmt::Display for ReplayQueryError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InvalidRange { start_ms, end_ms } => {
                write!(f, "invalid ts range: start={start_ms} end={end_ms}")
            }
            Self::CorruptedRecord(message) => write!(f, "corrupted replay record: {message}"),
            Self::Backend(err) => write!(f, "replay backend error: {err}"),
        }
    }
}

impl std::error::Error for ReplayQueryError {}

impl From<StorageBackendError> for ReplayQueryError {
    fn from(value: StorageBackendError) -> Self {
        Self::Backend(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReplayQueryService;

impl ReplayQueryService {
    pub fn read_filtered<B: AppendOnlyBackend>(
        &self,
        backend: &B,
        stream: StorageStream,
        filter: &ReplayQueryFilter,
    ) -> Result<Vec<StorageEventEnvelope>, ReplayQueryError> {
        if let Some((start_ms, end_ms)) = filter.ts_range_ms {
            if start_ms > end_ms {
                return Err(ReplayQueryError::InvalidRange { start_ms, end_ms });
            }
        }

        let mut selected = Vec::new();
        for raw in backend.read_stream(stream)? {
            let envelope = parse_replay_envelope(&raw)?;
            if let Some(run_id) = &filter.run_id {
                if &envelope.run_id != run_id {
                    continue;
                }
            }
            if let Some(subsystem) = filter.subsystem {
                if envelope.subsystem != subsystem {
                    continue;
                }
            }
            if let Some(event_type) = &filter.event_type {
                if &envelope.event_type != event_type {
                    continue;
                }
            }
            if let Some((start_ms, end_ms)) = filter.ts_range_ms {
                if envelope.event_ts_ms < start_ms || envelope.event_ts_ms > end_ms {
                    continue;
                }
            }
            selected.push(envelope);
        }

        selected.sort_by(|left, right| {
            left.event_ts_ms
                .cmp(&right.event_ts_ms)
                .then(left.ingest_ts_ms.cmp(&right.ingest_ts_ms))
                .then(left.event_id.cmp(&right.event_id))
        });

        Ok(selected)
    }
}

fn parse_replay_envelope(
    raw: &serde_json::Value,
) -> Result<StorageEventEnvelope, ReplayQueryError> {
    let event_id = raw
        .get("event_id")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing event_id".to_string()))?;
    let run_id = raw
        .get("run_id")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing run_id".to_string()))?;
    let subsystem_raw = raw
        .get("subsystem")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing subsystem".to_string()))?;
    let subsystem = StorageSubsystem::parse(subsystem_raw).ok_or_else(|| {
        ReplayQueryError::CorruptedRecord(format!("unknown subsystem: {subsystem_raw}"))
    })?;
    let event_type = raw
        .get("event_type")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing event_type".to_string()))?;
    let event_ts_ms = raw
        .get("event_ts_ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing event_ts_ms".to_string()))?;
    let ingest_ts_ms = raw
        .get("ingest_ts_ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing ingest_ts_ms".to_string()))?;
    let schema_version = raw
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing schema_version".to_string()))?;
    let payload = raw
        .get("payload")
        .ok_or_else(|| ReplayQueryError::CorruptedRecord("missing payload".to_string()))?;
    let payload_json = serde_json::to_string(payload)
        .map_err(|err| ReplayQueryError::CorruptedRecord(err.to_string()))?;

    Ok(StorageEventEnvelope {
        event_id: event_id.to_string(),
        run_id: run_id.to_string(),
        subsystem,
        event_type: event_type.to_string(),
        event_ts_ms,
        ingest_ts_ms,
        schema_version: schema_version as u16,
        payload_json,
    })
}

#[derive(Debug)]
pub enum ReportExportError {
    Envelope(StorageEnvelopeError),
    Backend(StorageBackendError),
}

impl core::fmt::Display for ReportExportError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Envelope(err) => write!(f, "report envelope error: {err}"),
            Self::Backend(err) => write!(f, "report backend error: {err}"),
        }
    }
}

impl std::error::Error for ReportExportError {}

impl From<StorageEnvelopeError> for ReportExportError {
    fn from(value: StorageEnvelopeError) -> Self {
        Self::Envelope(value)
    }
}

impl From<StorageBackendError> for ReportExportError {
    fn from(value: StorageBackendError) -> Self {
        Self::Backend(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReportArtifactExporter;

impl ReportArtifactExporter {
    pub fn export_daily_summary<B: AppendOnlyBackend>(
        &self,
        backend: &mut B,
        report: &DailySummaryReport,
    ) -> Result<StorageEventEnvelope, ReportExportError> {
        let payload = serde_json::json!({
            "report_id": report.report_id,
            "report_version": report.report_version,
            "date_utc": report.date_utc,
            "trades_total": report.trades_total,
            "pnl_usd": report.pnl_usd,
            "expectancy_usd": report.expectancy_usd,
            "max_drawdown_pct": report.max_drawdown_pct,
            "execution_failed_rate": report.execution_failed_rate,
            "critical_incidents": report.critical_incidents,
            "gate_passed": report.gate_passed,
            "failed_gate_checks": report.failed_gate_checks,
        });
        let envelope = StorageEventEnvelope {
            event_id: format!("report:{}:{}", report.run_id, report.generated_ts_ms),
            run_id: report.run_id.clone(),
            subsystem: StorageSubsystem::StorageMetrics,
            event_type: "report.daily_summary".to_string(),
            event_ts_ms: report.generated_ts_ms,
            ingest_ts_ms: report.generated_ts_ms,
            schema_version: report.report_version,
            payload_json: payload.to_string(),
        };
        let serialized = envelope.to_json_value()?;
        backend.append(StorageStream::Reports, &serialized)?;
        Ok(envelope)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageHealthState {
    Bootstrapping,
    Collecting,
    Degraded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageHealthTransition {
    pub from: StorageHealthState,
    pub to: StorageHealthState,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StorageHealthConfig {
    pub min_events_for_assessment: usize,
    pub degraded_error_rate: f64,
    pub recovery_error_rate: f64,
}

impl Default for StorageHealthConfig {
    fn default() -> Self {
        Self {
            min_events_for_assessment: 20,
            degraded_error_rate: 0.20,
            recovery_error_rate: 0.05,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StorageHealthSnapshot {
    pub state: StorageHealthState,
    pub total_writes: usize,
    pub write_failures: usize,
    pub total_reads: usize,
    pub read_failures: usize,
    pub dropped_events: usize,
    pub degraded_transitions: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StorageHealthMonitor {
    config: StorageHealthConfig,
    snapshot: StorageHealthSnapshot,
}

impl StorageHealthMonitor {
    pub fn new(config: StorageHealthConfig) -> Self {
        Self {
            config,
            snapshot: StorageHealthSnapshot {
                state: StorageHealthState::Bootstrapping,
                total_writes: 0,
                write_failures: 0,
                total_reads: 0,
                read_failures: 0,
                dropped_events: 0,
                degraded_transitions: 0,
            },
        }
    }

    pub fn on_write_result(&mut self, success: bool) -> Option<StorageHealthTransition> {
        self.snapshot.total_writes = self.snapshot.total_writes.saturating_add(1);
        if !success {
            self.snapshot.write_failures = self.snapshot.write_failures.saturating_add(1);
        }
        self.evaluate_state("write")
    }

    pub fn on_read_result(&mut self, success: bool) -> Option<StorageHealthTransition> {
        self.snapshot.total_reads = self.snapshot.total_reads.saturating_add(1);
        if !success {
            self.snapshot.read_failures = self.snapshot.read_failures.saturating_add(1);
        }
        self.evaluate_state("read")
    }

    pub fn record_dropped_events(&mut self, dropped: usize) {
        self.snapshot.dropped_events = self.snapshot.dropped_events.saturating_add(dropped);
    }

    pub fn snapshot(&self) -> StorageHealthSnapshot {
        self.snapshot
    }

    fn total_ops(&self) -> usize {
        self.snapshot.total_writes + self.snapshot.total_reads
    }

    fn error_rate(&self) -> f64 {
        let total_ops = self.total_ops();
        if total_ops == 0 {
            return 0.0;
        }
        (self.snapshot.write_failures + self.snapshot.read_failures) as f64 / total_ops as f64
    }

    fn evaluate_state(&mut self, reason: &str) -> Option<StorageHealthTransition> {
        let total_ops = self.total_ops();
        if total_ops == 0 {
            return None;
        }

        if matches!(self.snapshot.state, StorageHealthState::Bootstrapping) {
            self.snapshot.state = StorageHealthState::Collecting;
        }

        if total_ops < self.config.min_events_for_assessment {
            return None;
        }

        let error_rate = self.error_rate();
        if !matches!(self.snapshot.state, StorageHealthState::Degraded)
            && error_rate > self.config.degraded_error_rate
        {
            let from = self.snapshot.state;
            self.snapshot.state = StorageHealthState::Degraded;
            self.snapshot.degraded_transitions =
                self.snapshot.degraded_transitions.saturating_add(1);
            return Some(StorageHealthTransition {
                from,
                to: StorageHealthState::Degraded,
                reason: format!("{reason}_error_rate_breach"),
            });
        }

        if matches!(self.snapshot.state, StorageHealthState::Degraded)
            && error_rate <= self.config.recovery_error_rate
        {
            return Some(self.transition_to_collecting(format!("{reason}_recovered")));
        }

        None
    }

    fn transition_to_collecting(&mut self, reason: String) -> StorageHealthTransition {
        let transition = StorageHealthTransition {
            from: self.snapshot.state,
            to: StorageHealthState::Collecting,
            reason,
        };
        self.snapshot.state = StorageHealthState::Collecting;
        transition
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageAlertKind {
    Degraded,
    Recovered,
    SummaryBuildFailed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageAlert {
    pub kind: StorageAlertKind,
    pub ts_ms: i64,
    pub message: String,
}

pub trait StorageAlertNotifier {
    fn send_storage_alert(&mut self, alert: &StorageAlert) -> Result<(), String>;
}

const STORAGE_ALERT_FAILURE_LOG_LIMIT: usize = 500;

pub struct StorageAlertDispatcher<N: StorageAlertNotifier> {
    notifier: N,
    alert_failures: Vec<String>,
}

impl<N: StorageAlertNotifier> StorageAlertDispatcher<N> {
    pub fn new(notifier: N) -> Self {
        Self {
            notifier,
            alert_failures: Vec::new(),
        }
    }

    pub fn on_health_transition(&mut self, transition: &StorageHealthTransition, ts_ms: i64) {
        let maybe_alert = match transition.to {
            StorageHealthState::Degraded => Some(StorageAlert {
                kind: StorageAlertKind::Degraded,
                ts_ms,
                message: format!("storage degraded: {}", transition.reason),
            }),
            StorageHealthState::Collecting
                if matches!(transition.from, StorageHealthState::Degraded) =>
            {
                Some(StorageAlert {
                    kind: StorageAlertKind::Recovered,
                    ts_ms,
                    message: format!("storage recovered: {}", transition.reason),
                })
            }
            _ => None,
        };
        if let Some(alert) = maybe_alert {
            self.send_alert(alert);
        }
    }

    pub fn on_summary_build_failed(&mut self, ts_ms: i64, reason: &str) {
        self.send_alert(StorageAlert {
            kind: StorageAlertKind::SummaryBuildFailed,
            ts_ms,
            message: format!("storage summary build failed: {reason}"),
        });
    }

    pub fn alert_failures(&self) -> &[String] {
        &self.alert_failures
    }

    pub fn notifier(&self) -> &N {
        &self.notifier
    }

    fn send_alert(&mut self, alert: StorageAlert) {
        if let Err(err) = self.notifier.send_storage_alert(&alert) {
            self.push_alert_failure(format!(
                "kind={:?} ts={} err={err}",
                alert.kind, alert.ts_ms
            ));
        }
    }

    fn push_alert_failure(&mut self, failure: String) {
        if self.alert_failures.len() >= STORAGE_ALERT_FAILURE_LOG_LIMIT {
            self.alert_failures.remove(0);
        }
        self.alert_failures.push(failure);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageRecoverySnapshot {
    pub last_event_ts_ms: Option<i64>,
    pub last_run_id: Option<String>,
    pub seen_event_ids_total: usize,
}

#[derive(Debug)]
pub enum StorageRecoveryError {
    Backend(StorageBackendError),
    CorruptedCheckpoint(String),
}

impl core::fmt::Display for StorageRecoveryError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Backend(err) => write!(f, "storage recovery backend error: {err}"),
            Self::CorruptedCheckpoint(message) => {
                write!(f, "storage recovery corrupted checkpoint: {message}")
            }
        }
    }
}

impl std::error::Error for StorageRecoveryError {}

impl From<StorageBackendError> for StorageRecoveryError {
    fn from(value: StorageBackendError) -> Self {
        Self::Backend(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StorageRecoveryCoordinator;

impl StorageRecoveryCoordinator {
    pub fn recover_on_startup<B: AppendOnlyBackend>(
        &self,
        backend: &B,
        dedup_index: &DedupIndex,
    ) -> Result<StorageRecoverySnapshot, StorageRecoveryError> {
        let checkpoint = backend.read_checkpoint("storage_recovery")?;
        let mut last_event_ts_ms = None;
        let mut last_run_id = None;

        if let Some(payload) = checkpoint {
            last_event_ts_ms = payload
                .get("last_event_ts_ms")
                .and_then(serde_json::Value::as_i64);
            if payload.get("last_event_ts_ms").is_some() && last_event_ts_ms.is_none() {
                return Err(StorageRecoveryError::CorruptedCheckpoint(
                    "last_event_ts_ms must be integer".to_string(),
                ));
            }
            last_run_id = payload
                .get("last_run_id")
                .and_then(serde_json::Value::as_str)
                .map(|value| value.to_string());
            if payload.get("last_run_id").is_some() && last_run_id.is_none() {
                return Err(StorageRecoveryError::CorruptedCheckpoint(
                    "last_run_id must be string".to_string(),
                ));
            }
        }

        Ok(StorageRecoverySnapshot {
            last_event_ts_ms,
            last_run_id,
            seen_event_ids_total: dedup_index.seen_event_ids_total(),
        })
    }

    pub fn persist_checkpoint<B: AppendOnlyBackend>(
        &self,
        backend: &mut B,
        last_event_ts_ms: i64,
        last_run_id: &str,
    ) -> Result<(), StorageRecoveryError> {
        backend.write_checkpoint(
            "storage_recovery",
            &serde_json::json!({
                "last_event_ts_ms": last_event_ts_ms,
                "last_run_id": last_run_id,
            }),
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RetentionCycleSummary {
    pub archived_records: usize,
    pub deleted_records: usize,
    pub skipped_active_records: usize,
    pub audit_records_written: usize,
}

#[derive(Debug)]
pub enum RetentionExecutorError {
    Config(StorageConfigError),
    Io(std::io::Error),
    Serde(serde_json::Error),
    MissingReportArtifact(String),
}

impl core::fmt::Display for RetentionExecutorError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Config(err) => write!(f, "retention config error: {err}"),
            Self::Io(err) => write!(f, "retention io error: {err}"),
            Self::Serde(err) => write!(f, "retention serialization error: {err}"),
            Self::MissingReportArtifact(run_id) => {
                write!(f, "missing report artifact for run_id={run_id}")
            }
        }
    }
}

impl std::error::Error for RetentionExecutorError {}

impl From<StorageConfigError> for RetentionExecutorError {
    fn from(value: StorageConfigError) -> Self {
        Self::Config(value)
    }
}

impl From<std::io::Error> for RetentionExecutorError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<serde_json::Error> for RetentionExecutorError {
    fn from(value: serde_json::Error) -> Self {
        Self::Serde(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionExecutor {
    config: StorageConfig,
}

impl RetentionExecutor {
    pub fn new(config: StorageConfig) -> Result<Self, RetentionExecutorError> {
        config.validate()?;
        Ok(Self { config })
    }

    pub fn run_cycle(
        &self,
        active_run_ids: &BTreeSet<String>,
        now_ts_ms: i64,
    ) -> Result<RetentionCycleSummary, RetentionExecutorError> {
        let root = PathBuf::from(&self.config.root_path);
        std::fs::create_dir_all(&root)?;
        let archive_root = self
            .config
            .archive_path
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| root.join("archive"));
        if self.config.archive_enabled {
            std::fs::create_dir_all(&archive_root)?;
        }

        let cutoff_ts_ms =
            now_ts_ms.saturating_sub(self.config.retention_days as i64 * 24 * 60 * 60 * 1_000);

        let reports_path = root.join(StorageStream::Reports.as_file_name());
        let report_records = read_jsonl_values(&reports_path)?;
        let runs_with_reports = report_records
            .iter()
            .filter_map(|record| {
                let run_id = record.get("run_id").and_then(serde_json::Value::as_str)?;
                let event_type = record
                    .get("event_type")
                    .and_then(serde_json::Value::as_str)?;
                if event_type.starts_with("report.") {
                    Some(run_id.to_string())
                } else {
                    None
                }
            })
            .collect::<BTreeSet<String>>();

        let mut summary = RetentionCycleSummary::default();
        for stream in StorageStream::ALL {
            let stream_path = root.join(stream.as_file_name());
            let current_records = read_jsonl_values(&stream_path)?;
            if current_records.is_empty() {
                continue;
            }

            let mut kept = Vec::new();
            let mut removed = Vec::new();
            for record in current_records {
                let event_ts_ms = record
                    .get("event_ts_ms")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(i64::MAX);
                let run_id = record
                    .get("run_id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .to_string();

                if event_ts_ms > cutoff_ts_ms {
                    kept.push(record);
                    continue;
                }
                if !run_id.is_empty() && active_run_ids.contains(&run_id) {
                    summary.skipped_active_records =
                        summary.skipped_active_records.saturating_add(1);
                    kept.push(record);
                    continue;
                }
                if !run_id.is_empty() && !runs_with_reports.contains(&run_id) {
                    return Err(RetentionExecutorError::MissingReportArtifact(run_id));
                }
                removed.push(record);
            }

            if removed.is_empty() {
                continue;
            }
            if self.config.archive_enabled {
                let archive_path = archive_root.join(stream.as_file_name());
                append_jsonl_values(&archive_path, &removed)?;
                summary.archived_records = summary.archived_records.saturating_add(removed.len());
            }
            write_jsonl_values(&stream_path, &kept)?;
            summary.deleted_records = summary.deleted_records.saturating_add(removed.len());
        }

        append_retention_audit(&root.join("retention_audit.jsonl"), now_ts_ms, &summary)?;
        summary.audit_records_written = 1;
        Ok(summary)
    }
}

fn read_jsonl_values(path: &Path) -> Result<Vec<serde_json::Value>, RetentionExecutorError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let content = std::fs::read_to_string(path)?;
    let mut out = Vec::new();
    for line in content.lines() {
        if line.trim().is_empty() {
            continue;
        }
        out.push(serde_json::from_str::<serde_json::Value>(line)?);
    }
    Ok(out)
}

fn write_jsonl_values(
    path: &Path,
    values: &[serde_json::Value],
) -> Result<(), RetentionExecutorError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut body = String::new();
    for value in values {
        body.push_str(&serde_json::to_string(value)?);
        body.push('\n');
    }
    std::fs::write(path, body)?;
    Ok(())
}

fn append_jsonl_values(
    path: &Path,
    values: &[serde_json::Value],
) -> Result<(), RetentionExecutorError> {
    if values.is_empty() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    for value in values {
        let mut line = serde_json::to_string(value)?;
        line.push('\n');
        file.write_all(line.as_bytes())?;
    }
    Ok(())
}

fn append_retention_audit(
    path: &Path,
    ts_ms: i64,
    summary: &RetentionCycleSummary,
) -> Result<(), RetentionExecutorError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    let record = serde_json::json!({
        "ts_ms": ts_ms,
        "archived_records": summary.archived_records,
        "deleted_records": summary.deleted_records,
        "skipped_active_records": summary.skipped_active_records,
    });
    let mut line = serde_json::to_string(&record)?;
    line.push('\n');
    file.write_all(line.as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct InMemoryBackend {
        streams: BTreeMap<StorageStream, Vec<serde_json::Value>>,
        checkpoints: BTreeMap<String, serde_json::Value>,
    }

    impl AppendOnlyBackend for InMemoryBackend {
        fn append(
            &mut self,
            stream: StorageStream,
            payload: &serde_json::Value,
        ) -> Result<(), StorageBackendError> {
            self.streams
                .entry(stream)
                .or_default()
                .push(payload.clone());
            Ok(())
        }

        fn read_stream(
            &self,
            stream: StorageStream,
        ) -> Result<Vec<serde_json::Value>, StorageBackendError> {
            Ok(self.streams.get(&stream).cloned().unwrap_or_default())
        }

        fn write_checkpoint(
            &mut self,
            name: &str,
            payload: &serde_json::Value,
        ) -> Result<(), StorageBackendError> {
            self.checkpoints.insert(name.to_string(), payload.clone());
            Ok(())
        }

        fn read_checkpoint(
            &self,
            name: &str,
        ) -> Result<Option<serde_json::Value>, StorageBackendError> {
            Ok(self.checkpoints.get(name).cloned())
        }
    }

    #[derive(Default)]
    struct InMemoryStorageAlertNotifier {
        sent_alerts: Vec<StorageAlert>,
        fail_on_send: bool,
    }

    impl StorageAlertNotifier for InMemoryStorageAlertNotifier {
        fn send_storage_alert(&mut self, alert: &StorageAlert) -> Result<(), String> {
            if self.fail_on_send {
                return Err("forced_failure".to_string());
            }
            self.sent_alerts.push(alert.clone());
            Ok(())
        }
    }

    fn temp_storage_root(label: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!("trading-bot-storage-{label}-{nonce}"))
    }

    fn sample_envelope(event_id: &str, event_type: &str) -> StorageEventEnvelope {
        StorageEventEnvelope {
            event_id: event_id.to_string(),
            run_id: "paper-run-1".to_string(),
            subsystem: StorageSubsystem::Signal,
            event_type: event_type.to_string(),
            event_ts_ms: 1000,
            ingest_ts_ms: 1001,
            schema_version: 1,
            payload_json: "{\"edge_bps\":15}".to_string(),
        }
    }

    fn sample_execution_report(
        final_status: ExecutionStatus,
        attempts_total: u32,
        submit_latency_ms: i64,
        fill_latency_ms: Option<i64>,
        market_id: &str,
        realized_fee_usd: f64,
        realized_slippage_bps: i64,
    ) -> ExecutionReport {
        ExecutionReport {
            execution_id: format!("exec-{market_id}-{submit_latency_ms}"),
            intent_id: format!("intent-{market_id}-{submit_latency_ms}"),
            market_id: market_id.to_string(),
            signal_id: format!("signal-{market_id}"),
            final_status,
            attempts_total,
            submit_latency_ms,
            ack_latency_ms: Some(submit_latency_ms / 2),
            fill_latency_ms,
            estimated_cost_bps: 20,
            realized_fee_usd,
            realized_slippage_bps,
            fail_reason: None,
        }
    }

    fn approx_eq(actual: f64, expected: f64, epsilon: f64) {
        assert!(
            (actual - expected).abs() <= epsilon,
            "actual={actual} expected={expected} epsilon={epsilon}"
        );
    }

    #[test]
    fn storage_config_validate_rejects_empty_root_and_zero_limits() {
        let mut cfg = StorageConfig {
            root_path: " ".to_string(),
            ..StorageConfig::default()
        };
        let err = cfg.validate();
        assert!(matches!(err, Err(StorageConfigError::InvalidValue { .. })));

        cfg.root_path = "./data/storage".to_string();
        cfg.flush_interval_ms = 0;
        let err = cfg.validate();
        assert!(matches!(err, Err(StorageConfigError::InvalidValue { .. })));
    }

    #[test]
    fn storage_config_validate_requires_archive_path_when_archive_enabled() {
        let cfg = StorageConfig {
            archive_enabled: true,
            archive_path: None,
            ..StorageConfig::default()
        };
        let err = cfg.validate();
        assert!(matches!(err, Err(StorageConfigError::MissingArchivePath)));
    }

    #[test]
    fn storage_config_validate_rejects_archive_path_equal_root_path() {
        let cfg = StorageConfig {
            root_path: "/tmp/storage-root".to_string(),
            archive_enabled: true,
            archive_path: Some("/tmp/storage-root".to_string()),
            ..StorageConfig::default()
        };
        let err = cfg.validate();
        assert!(matches!(
            err,
            Err(StorageConfigError::InvalidValue {
                field: "archive_path",
                ..
            })
        ));
    }

    #[test]
    fn storage_event_envelope_validate_rejects_invalid_payload() {
        let invalid = StorageEventEnvelope {
            payload_json: "{".to_string(),
            ..sample_envelope("evt-1", "signal.decision")
        };
        let err = invalid.validate();
        assert!(matches!(err, Err(StorageEnvelopeError::InvalidPayload(_))));
    }

    #[test]
    fn storage_event_envelope_validate_rejects_missing_fields_and_zero_schema() {
        let missing_event_id = sample_envelope(" ", "signal.decision");
        assert!(matches!(
            missing_event_id.validate(),
            Err(StorageEnvelopeError::MissingField("event_id"))
        ));

        let missing_event_type = sample_envelope("evt-1", " ");
        assert!(matches!(
            missing_event_type.validate(),
            Err(StorageEnvelopeError::MissingField("event_type"))
        ));

        let zero_schema = StorageEventEnvelope {
            schema_version: 0,
            ..sample_envelope("evt-2", "signal.decision")
        };
        assert!(matches!(
            zero_schema.validate(),
            Err(StorageEnvelopeError::InvalidSchemaVersion(0))
        ));
    }

    #[test]
    fn jsonl_backend_appends_reads_and_checkpoints() {
        let root = temp_storage_root("jsonl-backend");
        let cfg = StorageConfig {
            root_path: root.display().to_string(),
            ..StorageConfig::default()
        };
        let mut backend = JsonlBackend::new(&cfg).expect("backend init");

        backend
            .append(StorageStream::Events, &serde_json::json!({"id":"evt-1"}))
            .expect("append first");
        backend
            .append(StorageStream::Events, &serde_json::json!({"id":"evt-2"}))
            .expect("append second");
        backend
            .append(
                StorageStream::Reports,
                &serde_json::json!({"report":"daily"}),
            )
            .expect("append report");

        let event_lines = backend
            .read_stream(StorageStream::Events)
            .expect("read events");
        let report_lines = backend
            .read_stream(StorageStream::Reports)
            .expect("read reports");
        assert_eq!(event_lines.len(), 2);
        assert_eq!(report_lines.len(), 1);

        backend
            .write_checkpoint("cursor", &serde_json::json!({"offset":2}))
            .expect("write checkpoint");
        let checkpoint = backend.read_checkpoint("cursor").expect("read checkpoint");
        assert_eq!(checkpoint, Some(serde_json::json!({"offset":2})));

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn dedup_index_restores_seen_ids_after_restart() {
        let root = temp_storage_root("dedup");
        let mut first = DedupIndex::new(&root).expect("create index");
        assert_eq!(
            first
                .reserve_event_id("evt-1")
                .expect("reserve first event id"),
            DedupReserveOutcome::Reserved
        );
        assert_eq!(
            first.reserve_event_id("evt-1").expect("reserve duplicate"),
            DedupReserveOutcome::Duplicate
        );
        assert_eq!(first.dedup_hits_total(), 1);

        let mut restarted = DedupIndex::new(&root).expect("reload index");
        assert_eq!(
            restarted
                .reserve_event_id("evt-1")
                .expect("duplicate after restart"),
            DedupReserveOutcome::Duplicate
        );
        assert_eq!(
            restarted
                .reserve_event_id("evt-2")
                .expect("new id after restart"),
            DedupReserveOutcome::Reserved
        );
        assert_eq!(restarted.seen_event_ids_total(), 2);

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn dedup_index_rejects_invalid_event_id_and_corrupted_snapshot() {
        let root = temp_storage_root("dedup-edge-cases");
        let mut dedup = DedupIndex::new(&root).expect("create dedup");
        let invalid_id = dedup.reserve_event_id("   ");
        assert!(matches!(invalid_id, Err(DedupIndexError::InvalidEventId)));

        std::fs::write(
            root.join("dedup_index.jsonl"),
            "{\"event_id\":\"evt-ok\"}\n{\"event_id\":\"\"}\n",
        )
        .expect("write corrupted dedup snapshot");
        let restarted = DedupIndex::new(&root);
        assert!(matches!(restarted, Err(DedupIndexError::CorruptedLine(_))));

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn storage_router_routes_streams_and_skips_duplicate_writes() {
        let root = temp_storage_root("router");
        let dedup = DedupIndex::new(&root).expect("create dedup");
        let backend = InMemoryBackend::default();
        let mut router = StorageRouter::with_backend(backend, dedup);

        let report_event = sample_envelope("evt-r1", "report.daily_summary");
        let report_result = router
            .append_event(&report_event)
            .expect("append report event");
        assert_eq!(report_result.stream, StorageStream::Reports);
        assert!(!report_result.dedup_hit);

        let duplicate_result = router
            .append_event(&report_event)
            .expect("append duplicate report");
        assert!(duplicate_result.dedup_hit);

        let equity_event = sample_envelope("evt-e1", "equity.point");
        let equity_result = router
            .append_event(&equity_event)
            .expect("append equity event");
        assert_eq!(equity_result.stream, StorageStream::Equity);

        let trade_event = sample_envelope("evt-t1", "trade_ledger.closed");
        let trade_result = router.append_event(&trade_event).expect("append trade");
        assert_eq!(trade_result.stream, StorageStream::TradeLedger);

        let generic_event = sample_envelope("evt-g1", "signal.decision");
        let generic_result = router.append_event(&generic_event).expect("append generic");
        assert_eq!(generic_result.stream, StorageStream::Events);

        let reports = router
            .backend()
            .read_stream(StorageStream::Reports)
            .expect("read report stream");
        let equities = router
            .backend()
            .read_stream(StorageStream::Equity)
            .expect("read equity stream");
        let trades = router
            .backend()
            .read_stream(StorageStream::TradeLedger)
            .expect("read trade stream");
        let events = router
            .backend()
            .read_stream(StorageStream::Events)
            .expect("read events stream");

        assert_eq!(reports.len(), 1);
        assert_eq!(equities.len(), 1);
        assert_eq!(trades.len(), 1);
        assert_eq!(events.len(), 1);
        assert_eq!(router.dedup_hits_total(), 1);

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn trade_ledger_projector_applies_execution_report_to_record() {
        let mut projector = TradeLedgerProjector::default();
        let report =
            sample_execution_report(ExecutionStatus::Filled, 1, 15, Some(40), "btc-5m", 0.25, 6);
        let input = TradeLedgerProjectionInput {
            trade_id: "trade-1".to_string(),
            run_id: "run-1".to_string(),
            side: "LONG_YES".to_string(),
            notional_usd: 100.0,
            entry_ts_ms: 1_000,
            exit_ts_ms: 1_030,
            realized_pnl_usd: 4.75,
            mae_usd: -2.0,
            mfe_usd: 6.0,
            report,
        };
        let record = projector
            .apply_execution_report(input)
            .expect("project trade ledger record");
        assert_eq!(record.trade_id, "trade-1");
        assert_eq!(record.market_id, "btc-5m");
        assert_eq!(record.realized_fee_usd, 0.25);
        assert!(record.reconciliation_flag.is_none());
        assert_eq!(projector.records().len(), 1);
    }

    #[test]
    fn equity_timeline_projector_tracks_peak_drawdown_and_ordering() {
        let mut projector = EquityTimelineProjector::default();
        let first = projector
            .apply_equity_point("run-1", 1_000, 1_000.0)
            .expect("first point");
        assert_eq!(first.drawdown_pct, 0.0);

        let second = projector
            .apply_equity_point("run-1", 2_000, 900.0)
            .expect("second point");
        approx_eq(second.drawdown_pct, 0.10, 1e-9);
        approx_eq(
            projector.max_drawdown_pct("run-1").expect("max drawdown"),
            0.10,
            1e-9,
        );

        let err = projector.apply_equity_point("run-1", 1_500, 950.0);
        assert!(matches!(err, Err(EquityTimelineError::OutOfOrderTs { .. })));
    }

    #[test]
    fn paper_metrics_engine_recompute_calculates_expected_metrics() {
        let records = vec![
            TradeLedgerRecord {
                trade_id: "t1".to_string(),
                run_id: "run-1".to_string(),
                market_id: "btc-5m".to_string(),
                entry_ts_ms: 1_000,
                exit_ts_ms: 11_000,
                side: "LONG_YES".to_string(),
                notional_usd: 100.0,
                realized_pnl_usd: 20.0,
                realized_fee_usd: 0.2,
                realized_slippage_bps: 4,
                mae_usd: -3.0,
                mfe_usd: 8.0,
                reconciliation_flag: None,
            },
            TradeLedgerRecord {
                trade_id: "t2".to_string(),
                run_id: "run-1".to_string(),
                market_id: "btc-5m".to_string(),
                entry_ts_ms: 2_000,
                exit_ts_ms: 8_000,
                side: "LONG_NO".to_string(),
                notional_usd: 100.0,
                realized_pnl_usd: -5.0,
                realized_fee_usd: 0.2,
                realized_slippage_bps: 6,
                mae_usd: -4.0,
                mfe_usd: 3.0,
                reconciliation_flag: None,
            },
            TradeLedgerRecord {
                trade_id: "t3".to_string(),
                run_id: "run-1".to_string(),
                market_id: "btc-5m".to_string(),
                entry_ts_ms: 5_000,
                exit_ts_ms: 17_000,
                side: "LONG_YES".to_string(),
                notional_usd: 100.0,
                realized_pnl_usd: 10.0,
                realized_fee_usd: 0.2,
                realized_slippage_bps: 5,
                mae_usd: -2.0,
                mfe_usd: 5.0,
                reconciliation_flag: None,
            },
        ];
        let engine = PaperMetricsEngine::new(PaperMetricsConfig {
            min_trades_for_reporting: 5,
        });
        let metrics = engine.recompute("run-1", &records);

        assert_eq!(metrics.trades_total, 3);
        assert_eq!(metrics.wins_total, 2);
        assert_eq!(metrics.losses_total, 1);
        approx_eq(metrics.win_rate, 2.0 / 3.0, 1e-9);
        approx_eq(metrics.profit_factor, 6.0, 1e-9);
        approx_eq(metrics.expectancy_usd, 25.0 / 3.0, 1e-9);
        approx_eq(metrics.avg_hold_secs, (10.0 + 6.0 + 12.0) / 3.0, 1e-9);
        assert!(metrics.insufficient_sample);
    }

    #[test]
    fn execution_diagnostics_aggregator_computes_rates_and_percentiles() {
        let mut aggregator = ExecutionDiagnosticsAggregator::default();
        let market_id = "btc-5m";
        aggregator.observe_report(
            "run-1",
            &sample_execution_report(ExecutionStatus::Filled, 1, 10, Some(25), market_id, 0.2, 3),
        );
        aggregator.observe_report(
            "run-1",
            &sample_execution_report(ExecutionStatus::Expired, 2, 30, None, market_id, 0.0, 8),
        );
        aggregator.observe_report(
            "run-1",
            &sample_execution_report(ExecutionStatus::Failed, 3, 50, None, market_id, 0.0, -1),
        );

        let snapshot = aggregator
            .snapshot("run-1", market_id)
            .expect("diagnostics snapshot");
        assert_eq!(snapshot.requests_total, 3);
        assert_eq!(snapshot.retries_total, 3);
        approx_eq(snapshot.retry_rate, 1.0, 1e-9);
        assert_eq!(snapshot.expired_total, 1);
        approx_eq(snapshot.expired_rate, 1.0 / 3.0, 1e-9);
        assert_eq!(snapshot.failed_total, 1);
        approx_eq(snapshot.failed_rate, 1.0 / 3.0, 1e-9);
        assert_eq!(snapshot.submit_latency_p50_ms, Some(30));
        assert_eq!(snapshot.submit_latency_p95_ms, Some(50));
        assert_eq!(snapshot.slippage_bps_p50, Some(3));
        assert_eq!(snapshot.slippage_bps_p95, Some(8));
    }

    #[test]
    fn go_live_gate_and_daily_summary_capture_failed_checks() {
        let performance = PaperPerformanceMetrics {
            run_id: "run-1".to_string(),
            trades_total: 10,
            wins_total: 5,
            losses_total: 5,
            win_rate: 0.5,
            profit_factor: 0.8,
            expectancy_usd: -0.4,
            avg_hold_secs: 9.0,
            mae_usd: -3.0,
            mfe_usd: 4.0,
            total_pnl_usd: -4.0,
            insufficient_sample: true,
        };
        let execution = ExecutionDiagnosticsSnapshot {
            run_id: "run-1".to_string(),
            market_id: "btc-5m".to_string(),
            requests_total: 10,
            retries_total: 5,
            retry_rate: 0.5,
            expired_total: 2,
            expired_rate: 0.2,
            failed_total: 2,
            failed_rate: 0.2,
            submit_latency_p50_ms: Some(20),
            submit_latency_p95_ms: Some(80),
            fill_latency_p50_ms: Some(30),
            fill_latency_p95_ms: Some(120),
            slippage_bps_p50: Some(7),
            slippage_bps_p95: Some(15),
        };

        let evaluator = GoLiveGateEvaluator;
        let gate = evaluator.evaluate(
            &performance,
            &execution,
            0.15,
            2,
            GoLiveGateCriteria::default(),
        );
        assert!(!gate.pass);
        assert!(gate.insufficient_sample);
        assert!(!gate.failed_checks.is_empty());

        let report = DailySummaryBuilder::default().build(
            "summary-1",
            "run-1",
            "2026-03-28",
            1_717_000_000_000,
            &performance,
            &execution,
            0.15,
            2,
            &gate,
        );
        assert_eq!(report.report_id, "summary-1");
        assert_eq!(report.report_version, 1);
        assert!(!report.gate_passed);
        assert_eq!(report.critical_incidents, 2);
        assert!(!report.failed_gate_checks.is_empty());
    }

    #[test]
    fn replay_query_service_filters_and_orders_deterministically() {
        let mut backend = InMemoryBackend::default();

        let mut first = sample_envelope("evt-b", "signal.decision");
        first.run_id = "run-1".to_string();
        first.event_ts_ms = 3_000;
        first.ingest_ts_ms = 3_001;

        let mut second = sample_envelope("evt-a", "signal.decision");
        second.run_id = "run-1".to_string();
        second.event_ts_ms = 1_000;
        second.ingest_ts_ms = 2_500;

        let mut third = sample_envelope("evt-c", "signal.decision");
        third.run_id = "run-1".to_string();
        third.event_ts_ms = 1_000;
        third.ingest_ts_ms = 2_000;

        let mut fourth = sample_envelope("evt-d", "signal.decision");
        fourth.run_id = "run-2".to_string();
        fourth.event_ts_ms = 1_000;
        fourth.ingest_ts_ms = 2_100;

        backend
            .append(
                StorageStream::Events,
                &first.to_json_value().expect("serialize first"),
            )
            .expect("append first");
        backend
            .append(
                StorageStream::Events,
                &second.to_json_value().expect("serialize second"),
            )
            .expect("append second");
        backend
            .append(
                StorageStream::Events,
                &third.to_json_value().expect("serialize third"),
            )
            .expect("append third");
        backend
            .append(
                StorageStream::Events,
                &fourth.to_json_value().expect("serialize fourth"),
            )
            .expect("append fourth");

        let service = ReplayQueryService;
        let filtered = service
            .read_filtered(
                &backend,
                StorageStream::Events,
                &ReplayQueryFilter {
                    run_id: Some("run-1".to_string()),
                    subsystem: Some(StorageSubsystem::Signal),
                    event_type: Some("signal.decision".to_string()),
                    ts_range_ms: Some((900, 2_500)),
                },
            )
            .expect("query filtered replay");

        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0].event_id, "evt-c");
        assert_eq!(filtered[1].event_id, "evt-a");
    }

    #[test]
    fn storage_pipeline_integration_builds_trade_equity_and_summary_artifacts() {
        let root = temp_storage_root("storage-pipeline-integration");
        let cfg = StorageConfig {
            root_path: root.display().to_string(),
            ..StorageConfig::default()
        };
        let run_id = "run-storage-int";
        let mut router = StorageRouter::from_config(&cfg).expect("create storage router");

        let domain_seed = [
            (
                "evt-market-data",
                StorageSubsystem::MarketData,
                "market_data.quality",
                1_000,
            ),
            (
                "evt-signal",
                StorageSubsystem::Signal,
                "signal.decision",
                1_010,
            ),
            ("evt-risk", StorageSubsystem::Risk, "risk.decision", 1_020),
            (
                "evt-execution",
                StorageSubsystem::Execution,
                "execution.final_report",
                1_030,
            ),
            (
                "evt-trading-cycle",
                StorageSubsystem::TradingCycle,
                "trading_cycle.force_exit",
                1_040,
            ),
        ];
        for (event_id, subsystem, event_type, ts_ms) in domain_seed {
            let append_result = router
                .append_event(&StorageEventEnvelope {
                    event_id: event_id.to_string(),
                    run_id: run_id.to_string(),
                    subsystem,
                    event_type: event_type.to_string(),
                    event_ts_ms: ts_ms,
                    ingest_ts_ms: ts_ms + 1,
                    schema_version: 1,
                    payload_json: serde_json::json!({ "event_type": event_type }).to_string(),
                })
                .expect("append domain event");
            assert_eq!(append_result.stream, StorageStream::Events);
            assert!(!append_result.dedup_hit);
        }

        let filled_reports = vec![
            sample_execution_report(ExecutionStatus::Filled, 1, 12, Some(24), "btc-5m", 0.2, 4),
            sample_execution_report(ExecutionStatus::Filled, 1, 18, Some(33), "btc-5m", 0.2, 6),
        ];
        let mut trade_ledger = TradeLedgerProjector::default();
        for (idx, report) in filled_reports.iter().enumerate() {
            let record = trade_ledger
                .apply_execution_report(TradeLedgerProjectionInput {
                    trade_id: format!("trade-{}", idx + 1),
                    run_id: run_id.to_string(),
                    side: "LONG_YES".to_string(),
                    notional_usd: 100.0,
                    entry_ts_ms: 1_100 + idx as i64 * 100,
                    exit_ts_ms: 1_150 + idx as i64 * 100,
                    realized_pnl_usd: if idx == 0 { 4.0 } else { 2.0 },
                    mae_usd: -1.0,
                    mfe_usd: 5.0,
                    report: report.clone(),
                })
                .expect("project trade");
            let append_result = router
                .append_event(&StorageEventEnvelope {
                    event_id: format!("{run_id}:trade:{}", idx + 1),
                    run_id: run_id.to_string(),
                    subsystem: StorageSubsystem::StorageMetrics,
                    event_type: "trade_ledger.closed".to_string(),
                    event_ts_ms: record.exit_ts_ms,
                    ingest_ts_ms: record.exit_ts_ms + 1,
                    schema_version: 1,
                    payload_json: serde_json::json!({
                        "trade_id": record.trade_id,
                        "market_id": record.market_id,
                        "realized_pnl_usd": record.realized_pnl_usd,
                        "realized_fee_usd": record.realized_fee_usd,
                        "realized_slippage_bps": record.realized_slippage_bps
                    })
                    .to_string(),
                })
                .expect("append trade ledger event");
            assert_eq!(append_result.stream, StorageStream::TradeLedger);
            assert!(!append_result.dedup_hit);
        }

        let mut equity_timeline = EquityTimelineProjector::default();
        let equity_seed = [(1_120, 1_000.0), (1_220, 1_010.0), (1_320, 1_005.0)];
        for (idx, (ts_ms, equity_usd)) in equity_seed.into_iter().enumerate() {
            let point = equity_timeline
                .apply_equity_point(run_id, ts_ms, equity_usd)
                .expect("project equity point");
            let append_result = router
                .append_event(&StorageEventEnvelope {
                    event_id: format!("{run_id}:equity:{idx}"),
                    run_id: run_id.to_string(),
                    subsystem: StorageSubsystem::StorageMetrics,
                    event_type: "equity.point".to_string(),
                    event_ts_ms: point.ts_ms,
                    ingest_ts_ms: point.ts_ms + 1,
                    schema_version: 1,
                    payload_json: serde_json::json!({
                        "equity_usd": point.equity_usd,
                        "peak_equity_usd": point.peak_equity_usd,
                        "drawdown_pct": point.drawdown_pct
                    })
                    .to_string(),
                })
                .expect("append equity point");
            assert_eq!(append_result.stream, StorageStream::Equity);
            assert!(!append_result.dedup_hit);
        }

        let performance = PaperMetricsEngine::new(PaperMetricsConfig {
            min_trades_for_reporting: 1,
        })
        .recompute(run_id, trade_ledger.records());
        assert_eq!(performance.trades_total, 2);
        assert!(!performance.insufficient_sample);

        let mut execution_aggregator = ExecutionDiagnosticsAggregator::default();
        for report in &filled_reports {
            execution_aggregator.observe_report(run_id, report);
        }
        let execution_snapshot = execution_aggregator
            .snapshot(run_id, "btc-5m")
            .expect("snapshot execution diagnostics");

        let max_drawdown_pct = equity_timeline
            .max_drawdown_pct(run_id)
            .expect("max drawdown");
        let gate = GoLiveGateEvaluator.evaluate(
            &performance,
            &execution_snapshot,
            max_drawdown_pct,
            0,
            GoLiveGateCriteria {
                min_trades: 1,
                min_expectancy_usd: -10.0,
                max_drawdown_pct: 0.5,
                max_failed_rate: 0.5,
                max_expired_rate: 0.5,
                require_zero_critical_incidents: true,
            },
        );
        assert!(gate.pass);
        assert!(gate.failed_checks.is_empty());

        let summary = DailySummaryBuilder::default().build(
            "summary-storage-int",
            run_id,
            "2026-04-03",
            1_500,
            &performance,
            &execution_snapshot,
            max_drawdown_pct,
            0,
            &gate,
        );
        let append_result = router
            .append_event(&StorageEventEnvelope {
                event_id: format!("{run_id}:report:daily"),
                run_id: run_id.to_string(),
                subsystem: StorageSubsystem::StorageMetrics,
                event_type: "report.daily_summary".to_string(),
                event_ts_ms: summary.generated_ts_ms,
                ingest_ts_ms: summary.generated_ts_ms + 1,
                schema_version: summary.report_version,
                payload_json: serde_json::json!({
                    "report_id": summary.report_id,
                    "trades_total": summary.trades_total,
                    "pnl_usd": summary.pnl_usd,
                    "max_drawdown_pct": summary.max_drawdown_pct,
                    "gate_passed": summary.gate_passed,
                })
                .to_string(),
            })
            .expect("append summary report event");
        assert_eq!(append_result.stream, StorageStream::Reports);

        let replay = ReplayQueryService;
        let filter = ReplayQueryFilter {
            run_id: Some(run_id.to_string()),
            ..ReplayQueryFilter::default()
        };
        let domain_events = replay
            .read_filtered(router.backend(), StorageStream::Events, &filter)
            .expect("query domain events");
        let trade_events = replay
            .read_filtered(router.backend(), StorageStream::TradeLedger, &filter)
            .expect("query trade events");
        let equity_events = replay
            .read_filtered(router.backend(), StorageStream::Equity, &filter)
            .expect("query equity events");
        let report_events = replay
            .read_filtered(router.backend(), StorageStream::Reports, &filter)
            .expect("query report events");

        assert_eq!(domain_events.len(), domain_seed.len());
        assert_eq!(trade_events.len(), trade_ledger.records().len());
        assert_eq!(equity_events.len(), equity_seed.len());
        assert_eq!(report_events.len(), 1);
        assert_eq!(summary.gate_passed, gate.pass);

        let summary_payload: serde_json::Value =
            serde_json::from_str(&report_events[0].payload_json).expect("parse summary payload");
        assert_eq!(
            summary_payload
                .get("trades_total")
                .and_then(serde_json::Value::as_u64),
            Some(performance.trades_total as u64)
        );
        assert_eq!(
            summary_payload
                .get("gate_passed")
                .and_then(serde_json::Value::as_bool),
            Some(gate.pass)
        );

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn storage_recovery_restart_preserves_dedup_and_replay_determinism() {
        let root = temp_storage_root("storage-recovery-replay");
        let cfg = StorageConfig {
            root_path: root.display().to_string(),
            ..StorageConfig::default()
        };
        let run_id = "run-recovery";
        let replay = ReplayQueryService;
        let filter = ReplayQueryFilter {
            run_id: Some(run_id.to_string()),
            ..ReplayQueryFilter::default()
        };

        let mut first_router = StorageRouter::from_config(&cfg).expect("create first router");
        let seeded_events = [
            ("evt-c", 3_000, 3_003),
            ("evt-a", 1_000, 1_001),
            ("evt-b", 1_000, 1_002),
        ];
        for (event_id, event_ts_ms, ingest_ts_ms) in seeded_events {
            first_router
                .append_event(&StorageEventEnvelope {
                    event_id: event_id.to_string(),
                    run_id: run_id.to_string(),
                    subsystem: StorageSubsystem::Signal,
                    event_type: "signal.decision".to_string(),
                    event_ts_ms,
                    ingest_ts_ms,
                    schema_version: 1,
                    payload_json: serde_json::json!({ "event_id": event_id }).to_string(),
                })
                .expect("append seeded event");
        }

        let before_restart_ids = replay
            .read_filtered(first_router.backend(), StorageStream::Events, &filter)
            .expect("replay before restart")
            .into_iter()
            .map(|envelope| envelope.event_id)
            .collect::<Vec<String>>();
        assert_eq!(before_restart_ids, vec!["evt-a", "evt-b", "evt-c"]);

        let coordinator = StorageRecoveryCoordinator;
        let mut checkpoint_backend = JsonlBackend::new(&cfg).expect("open checkpoint backend");
        coordinator
            .persist_checkpoint(&mut checkpoint_backend, 3_000, run_id)
            .expect("persist checkpoint");
        drop(first_router);

        let restored_dedup = DedupIndex::new(&root).expect("restore dedup state");
        let snapshot = coordinator
            .recover_on_startup(&checkpoint_backend, &restored_dedup)
            .expect("recover checkpoint");
        assert_eq!(snapshot.last_event_ts_ms, Some(3_000));
        assert_eq!(snapshot.last_run_id.as_deref(), Some(run_id));
        assert_eq!(snapshot.seen_event_ids_total, seeded_events.len());

        let mut restarted_router =
            StorageRouter::from_config(&cfg).expect("create restarted router");
        let duplicate_append = restarted_router
            .append_event(&StorageEventEnvelope {
                event_id: "evt-a".to_string(),
                run_id: run_id.to_string(),
                subsystem: StorageSubsystem::Signal,
                event_type: "signal.decision".to_string(),
                event_ts_ms: 1_500,
                ingest_ts_ms: 1_501,
                schema_version: 1,
                payload_json: serde_json::json!({ "duplicate": true }).to_string(),
            })
            .expect("append duplicate event after restart");
        assert!(duplicate_append.dedup_hit);
        assert_eq!(duplicate_append.stream, StorageStream::Events);

        let after_restart_ids = replay
            .read_filtered(restarted_router.backend(), StorageStream::Events, &filter)
            .expect("replay after restart")
            .into_iter()
            .map(|envelope| envelope.event_id)
            .collect::<Vec<String>>();
        assert_eq!(after_restart_ids, before_restart_ids);
        assert_eq!(restarted_router.seen_event_ids_total(), seeded_events.len());
        assert_eq!(restarted_router.dedup_hits_total(), 1);

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn report_artifact_exporter_writes_daily_summary_to_reports_stream() {
        let mut backend = InMemoryBackend::default();
        let exporter = ReportArtifactExporter;
        let report = DailySummaryReport {
            report_id: "summary-42".to_string(),
            report_version: 1,
            generated_ts_ms: 1_700_000_000_000,
            run_id: "run-42".to_string(),
            date_utc: "2026-03-29".to_string(),
            trades_total: 12,
            pnl_usd: 18.0,
            expectancy_usd: 1.5,
            max_drawdown_pct: 0.04,
            execution_failed_rate: 0.01,
            critical_incidents: 0,
            gate_passed: true,
            failed_gate_checks: Vec::new(),
        };

        let envelope = exporter
            .export_daily_summary(&mut backend, &report)
            .expect("export daily summary");
        assert_eq!(envelope.event_type, "report.daily_summary");
        assert_eq!(envelope.run_id, "run-42");

        let reports = backend
            .read_stream(StorageStream::Reports)
            .expect("read reports");
        assert_eq!(reports.len(), 1);
        assert_eq!(
            reports[0]
                .get("payload")
                .and_then(|payload| payload.get("report_id"))
                .and_then(serde_json::Value::as_str),
            Some("summary-42")
        );
    }

    #[test]
    fn storage_health_monitor_transitions_degraded_then_recovers() {
        let mut monitor = StorageHealthMonitor::new(StorageHealthConfig {
            min_events_for_assessment: 4,
            degraded_error_rate: 0.25,
            recovery_error_rate: 0.10,
        });

        assert!(monitor.on_write_result(true).is_none());
        assert!(monitor.on_write_result(true).is_none());
        assert!(monitor.on_write_result(false).is_none());
        let degraded = monitor
            .on_write_result(false)
            .expect("degraded transition expected");
        assert_eq!(degraded.to, StorageHealthState::Degraded);

        let mut recovered = None;
        for _ in 0..50 {
            if let Some(transition) = monitor.on_read_result(true) {
                recovered = Some(transition);
                break;
            }
        }
        let recovered = recovered.expect("recovery transition expected");
        assert_eq!(recovered.to, StorageHealthState::Collecting);
        assert_eq!(monitor.snapshot().degraded_transitions, 1);
    }

    #[test]
    fn storage_alert_dispatcher_emits_alerts_and_tracks_failures() {
        let notifier = InMemoryStorageAlertNotifier::default();
        let mut dispatcher = StorageAlertDispatcher::new(notifier);

        dispatcher.on_health_transition(
            &StorageHealthTransition {
                from: StorageHealthState::Collecting,
                to: StorageHealthState::Degraded,
                reason: "write_error_rate_breach".to_string(),
            },
            1_000,
        );
        dispatcher.on_health_transition(
            &StorageHealthTransition {
                from: StorageHealthState::Degraded,
                to: StorageHealthState::Collecting,
                reason: "write_recovered".to_string(),
            },
            2_000,
        );
        dispatcher.on_summary_build_failed(3_000, "missing_data");

        assert_eq!(dispatcher.notifier().sent_alerts.len(), 3);
        assert!(dispatcher.alert_failures().is_empty());

        let notifier_fail = InMemoryStorageAlertNotifier {
            sent_alerts: Vec::new(),
            fail_on_send: true,
        };
        let mut fail_dispatcher = StorageAlertDispatcher::new(notifier_fail);
        fail_dispatcher.on_summary_build_failed(4_000, "forced");
        assert_eq!(fail_dispatcher.alert_failures().len(), 1);
    }

    #[test]
    fn storage_recovery_coordinator_persists_and_recovers_checkpoint() {
        let mut backend = InMemoryBackend::default();
        let root = temp_storage_root("recovery");
        let mut dedup = DedupIndex::new(&root).expect("create dedup");
        let coordinator = StorageRecoveryCoordinator;

        dedup.reserve_event_id("evt-1").expect("reserve evt-1");
        dedup.reserve_event_id("evt-2").expect("reserve evt-2");
        coordinator
            .persist_checkpoint(&mut backend, 9_999, "run-recovery")
            .expect("persist recovery checkpoint");

        let snapshot = coordinator
            .recover_on_startup(&backend, &dedup)
            .expect("recover startup snapshot");
        assert_eq!(snapshot.last_event_ts_ms, Some(9_999));
        assert_eq!(snapshot.last_run_id.as_deref(), Some("run-recovery"));
        assert_eq!(snapshot.seen_event_ids_total, 2);

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn retention_executor_archives_and_prunes_old_non_active_records() {
        let root = temp_storage_root("retention");
        let archive = root.join("archive");
        let cfg = StorageConfig {
            root_path: root.display().to_string(),
            retention_days: 30,
            archive_enabled: true,
            archive_path: Some(archive.display().to_string()),
            ..StorageConfig::default()
        };
        let executor = RetentionExecutor::new(cfg).expect("create retention executor");

        let day_ms = 24_i64 * 60 * 60 * 1_000;
        let now_ts_ms = 100 * day_ms;
        let old_ts_ms = 50 * day_ms;
        let recent_ts_ms = 95 * day_ms;

        let events_path = root.join("events.jsonl");
        let reports_path = root.join("reports.jsonl");
        write_jsonl_values(
            &events_path,
            &[
                serde_json::json!({
                    "event_id":"evt-old",
                    "run_id":"run-old",
                    "subsystem":"signal",
                    "event_type":"signal.decision",
                    "event_ts_ms":old_ts_ms,
                    "ingest_ts_ms":old_ts_ms + 1,
                    "schema_version":1,
                    "payload":{"v":1}
                }),
                serde_json::json!({
                    "event_id":"evt-active",
                    "run_id":"run-active",
                    "subsystem":"signal",
                    "event_type":"signal.decision",
                    "event_ts_ms":old_ts_ms,
                    "ingest_ts_ms":old_ts_ms + 2,
                    "schema_version":1,
                    "payload":{"v":2}
                }),
                serde_json::json!({
                    "event_id":"evt-recent",
                    "run_id":"run-recent",
                    "subsystem":"signal",
                    "event_type":"signal.decision",
                    "event_ts_ms":recent_ts_ms,
                    "ingest_ts_ms":recent_ts_ms + 1,
                    "schema_version":1,
                    "payload":{"v":3}
                }),
            ],
        )
        .expect("seed events");

        write_jsonl_values(
            &reports_path,
            &[
                serde_json::json!({
                    "event_id":"report-old",
                    "run_id":"run-old",
                    "subsystem":"storage_metrics",
                    "event_type":"report.daily_summary",
                    "event_ts_ms":old_ts_ms,
                    "ingest_ts_ms":old_ts_ms + 1,
                    "schema_version":1,
                    "payload":{"report_id":"r-old"}
                }),
                serde_json::json!({
                    "event_id":"report-active",
                    "run_id":"run-active",
                    "subsystem":"storage_metrics",
                    "event_type":"report.daily_summary",
                    "event_ts_ms":old_ts_ms,
                    "ingest_ts_ms":old_ts_ms + 1,
                    "schema_version":1,
                    "payload":{"report_id":"r-active"}
                }),
            ],
        )
        .expect("seed reports");

        let mut active_run_ids = BTreeSet::new();
        active_run_ids.insert("run-active".to_string());
        let summary = executor
            .run_cycle(&active_run_ids, now_ts_ms)
            .expect("run retention cycle");

        assert!(summary.deleted_records >= 1);
        assert!(summary.archived_records >= 1);
        assert!(summary.skipped_active_records >= 1);
        assert_eq!(summary.audit_records_written, 1);

        let pruned_events = read_jsonl_values(&events_path).expect("read pruned events");
        assert_eq!(pruned_events.len(), 2);
        assert!(!pruned_events
            .iter()
            .any(
                |value| value.get("run_id").and_then(serde_json::Value::as_str) == Some("run-old")
            ));

        let archived_events =
            read_jsonl_values(&archive.join("events.jsonl")).expect("read archived events");
        assert!(archived_events
            .iter()
            .any(
                |value| value.get("run_id").and_then(serde_json::Value::as_str) == Some("run-old")
            ));

        let audit_records =
            read_jsonl_values(&root.join("retention_audit.jsonl")).expect("read retention audit");
        assert_eq!(audit_records.len(), 1);

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn retention_executor_rejects_prune_without_report_artifact() {
        let root = temp_storage_root("retention-missing-report");
        let cfg = StorageConfig {
            root_path: root.display().to_string(),
            retention_days: 30,
            archive_enabled: false,
            archive_path: None,
            ..StorageConfig::default()
        };
        let executor = RetentionExecutor::new(cfg).expect("create retention executor");

        let day_ms = 24_i64 * 60 * 60 * 1_000;
        let now_ts_ms = 100 * day_ms;
        let old_ts_ms = 10 * day_ms;
        write_jsonl_values(
            &root.join("events.jsonl"),
            &[serde_json::json!({
                "event_id":"evt-no-report",
                "run_id":"run-no-report",
                "subsystem":"signal",
                "event_type":"signal.decision",
                "event_ts_ms":old_ts_ms,
                "ingest_ts_ms":old_ts_ms + 1,
                "schema_version":1,
                "payload":{"v":1}
            })],
        )
        .expect("seed events without report artifact");

        let err = executor
            .run_cycle(&BTreeSet::new(), now_ts_ms)
            .expect_err("retention must fail without report artifact");
        assert!(matches!(
            err,
            RetentionExecutorError::MissingReportArtifact(run_id) if run_id == "run-no-report"
        ));

        let _ = std::fs::remove_dir_all(root);
    }
}
