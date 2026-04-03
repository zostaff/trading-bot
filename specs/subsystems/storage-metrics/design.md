# Storage & Metrics Design

Status: `approved`  
Subsystem: `storage-metrics`  
Updated: `2026-03-28`

## 1. Design Goals
- Централизовать append-only хранение событий торгового цикла с детерминированным replay.
- Построить проверяемый trade/equity ledger и расчет paper-метрик для go-live gate.
- Сделать деградацию хранилища явной (без silent-failure) с alerting и audit следом.

Не цель MVP:
- Data warehouse/BI-интеграции.
- Мульти-тенантное хранение и кросс-стратегийная агрегация.

## 2. Traceability (Requirements -> Design)

| Requirement | Реализация |
|---|---|
| REQ-STOR-001 | `StorageRouter::append_event()` + `StorageEventEnvelope` |
| REQ-STOR-002 | `StorageConfigLoader::load_and_validate()` + backend adapters |
| REQ-STOR-003 | `DedupIndex::reserve_event_id()` + persisted dedup snapshot |
| REQ-STOR-004 | `TradeLedgerProjector::apply_execution_report()` |
| REQ-STOR-005 | `EquityTimelineProjector::apply_equity_point()` + drawdown tracker |
| REQ-STOR-006 | `PaperMetricsEngine::recompute()` |
| REQ-STOR-007 | `ExecutionDiagnosticsAggregator::observe_report()` |
| REQ-STOR-008 | `DailySummaryBuilder::build()` + `GoLiveGateEvaluator::evaluate()` |
| REQ-STOR-009 | `ReplayQueryService::read_filtered()` |
| REQ-STOR-010 | `StorageHealthMonitor` + `StorageAlertDispatcher` |
| REQ-STOR-011 | `RetentionExecutor::run_cycle()` |

## 3. Components

- `StorageConfigLoader`
  - Загружает/валидирует backend, пути, лимиты буфера, retention/archive параметры.
- `StorageEventEnvelope`
  - Нормализованный формат записи (`event_id`, `run_id`, `subsystem`, `event_type`, timestamps, payload, schema_version).
- `StorageRouter`
  - Единая точка приема событий от `market_data`, `signal`, `risk`, `execution`, `trading_cycle`.
- `AppendOnlyBackend` (trait)
  - Контракт `append/read/checkpoint` для разных backend реализаций.
- `JsonlBackend`
  - Базовый MVP backend c append-only JSONL файлами по stream-типам.
- `DedupIndex`
  - Идемпотентность по `event_id` и восстановление на рестарте.
- `TradeLedgerProjector`
  - Проецирует terminal execution reports в trade ledger.
- `EquityTimelineProjector`
  - Поддерживает equity-тimeline и расчет drawdown.
- `PaperMetricsEngine`
  - Считает `win_rate/profit_factor/expectancy/MAE/MFE/avg_hold`.
- `ExecutionDiagnosticsAggregator`
  - Считает latency/slippage/retry/failure агрегаты.
- `DailySummaryBuilder`
  - Собирает ежедневный отчет (performance + execution + incidents).
- `GoLiveGateEvaluator`
  - Выставляет `pass/fail` и список нарушенных критериев.
- `ReplayQueryService`
  - Возвращает детерминированный поток событий/ledger records по фильтрам.
- `StorageHealthMonitor`
  - Следит за write/read fail rate и переводит subsystem state в `DEGRADED`.
- `StorageAlertDispatcher`
  - Отправляет alert-события `STORAGE_DEGRADED` и `STORAGE_RECOVERED`.
- `RetentionExecutor`
  - Выполняет retention/archive с обязательным аудитом операций.

## 4. Data Model (Rust-level)

```rust
enum StorageSubsystem {
    MarketData,
    Signal,
    Risk,
    Execution,
    TradingCycle,
    StorageMetrics,
}

struct StorageEventEnvelope {
    event_id: String,
    run_id: String,
    subsystem: StorageSubsystem,
    event_type: String,
    event_ts_ms: i64,
    ingest_ts_ms: i64,
    schema_version: u16,
    payload_json: String,
}

struct TradeLedgerRecord {
    trade_id: String,
    run_id: String,
    market_id: String,
    entry_ts_ms: i64,
    exit_ts_ms: i64,
    side: String,
    notional_usd: f64,
    realized_pnl_usd: f64,
    realized_fee_usd: f64,
    realized_slippage_bps: i64,
    reconciliation_flag: Option<String>,
}

struct DailySummaryReport {
    report_id: String,
    run_id: String,
    date_utc: String,
    trades_total: u32,
    pnl_usd: f64,
    expectancy_usd: f64,
    max_drawdown_pct: f64,
    execution_failed_rate: f64,
    gate_passed: bool,
    failed_gate_checks: Vec<String>,
}
```

## 5. Runtime Data Flow

1. `TradingCycle` и смежные подсистемы отправляют доменные события в `StorageRouter`.
2. `StorageRouter` валидирует envelope и вызывает `DedupIndex::reserve_event_id`.
3. Уникальные события append-ятся в backend stream (`events`, `trade_ledger`, `equity_timeline`, `reports`).
4. Terminal execution reports передаются в `TradeLedgerProjector`.
5. Equity события передаются в `EquityTimelineProjector`.
6. `PaperMetricsEngine` и `ExecutionDiagnosticsAggregator` обновляют агрегаты по `run_id`.
7. По расписанию/сигналу конца дня `DailySummaryBuilder` создает отчет.
8. `GoLiveGateEvaluator` рассчитывает `pass/fail` и причины провала.
9. `ReplayQueryService` читает данные в детерминированном порядке для paper/regression сценариев.

## 6. Storage Subsystem State Machine

Состояния:
- `BOOTSTRAPPING` - загрузка конфига, backend и dedup индекса.
- `COLLECTING` - нормальная запись событий и обновление метрик.
- `READY_FOR_SUMMARY` - минимальная выборка выполнена, можно публиковать дневной отчет.
- `SUMMARY_PUBLISHED` - отчет и gate-результат сохранены.
- `DEGRADED` - превышены пороги write/read ошибок.

Переходы:
- `BOOTSTRAPPING -> COLLECTING` при успешной инициализации.
- `COLLECTING -> READY_FOR_SUMMARY` при достижении минимальной выборки и завершении торгового окна.
- `READY_FOR_SUMMARY -> SUMMARY_PUBLISHED` после успешной записи summary/gate отчета.
- Любое состояние `-> DEGRADED` при breach health-порогов.
- `DEGRADED -> COLLECTING` после стабильного recovery и записи `STORAGE_RECOVERED`.

## 7. Error Handling

- Невалидный конфиг:
  - fail-fast на старте, без автозамены путей/порогов.
- Ошибка append/read backend:
  - bounded retry;
  - при исчерпании retry перевод в `DEGRADED` и alert.
- Ошибка dedup восстановления:
  - блокировка публикации summary;
  - обязательный деградационный alert.
- Ошибка построения метрик:
  - отчет помечается `validation_passed=false` с явным `failed_reason`.
- Ошибка retention/archive:
  - операция прерывается и пишется audit-событие с причиной.

## 8. Observability

Structured logging fields:
- `run_id`, `event_id`, `subsystem`, `event_type`, `storage_stream`,
- `backend`, `dedup_hit`, `write_latency_ms`, `retry_attempt`,
- `storage_state`, `degraded_reason`, `report_id`, `gate_passed`.

Метрики:
- `storage_events_written_total{subsystem,event_type}`
- `storage_write_failures_total{stream}`
- `storage_read_failures_total{stream}`
- `storage_dedup_hits_total`
- `storage_dropped_events_total`
- `storage_state_transitions_total{from,to}`
- `paper_trades_total`
- `paper_expectancy_usd`
- `paper_max_drawdown_pct`
- `execution_failed_rate`
- `go_live_gate_pass_total`

Алерты:
- `storage_degraded`
- `storage_recovered`
- `storage_summary_build_failed`
- `storage_retention_failed`

## 9. Test Strategy

- Unit:
  - валидация storage-конфига и envelope schema;
  - dedup/idempotency логика;
  - формулы performance/execution метрик;
  - go-live gate evaluator pass/fail ветки.
- Integration:
  - сквозной поток `signal -> risk -> execution -> storage`;
  - формирование trade/equity ledger из terminal execution reports;
  - daily summary сборка и сохранение.
- Recovery:
  - рестарт процесса с восстановлением dedup и продолжением append без дублей;
  - переход `DEGRADED -> COLLECTING` после recovery.
- Replay/Paper:
  - детерминированность replay query;
  - идентичный summary результат на одинаковом input.

## 10. Dependencies & Assumptions

- Подсистема опирается на уже реализованные audit/metrics контракты `market-data`, `signal-engine`, `risk-engine`, `execution-engine`.
- MVP backend по умолчанию: append-only JSONL; адаптер расширяем под SQLite без изменения контрактов.
- Пороги go-live gate задаются конфигом и подтверждаются отдельно до запуска real-money.
