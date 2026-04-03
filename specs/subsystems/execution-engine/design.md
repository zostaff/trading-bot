# Execution Engine Design

Status: `approved`  
Subsystem: `execution-engine`  
Updated: `2026-03-26`

## 1. Design Goals
- Исполнять `entry/exit` intent детерминированно и только в `taker-only` режиме.
- Минимизировать риск повторной отправки, stale-исполнения и “зависших” ордеров.
- Обеспечить полную трассируемость исполнения для paper-аналитики и операционного контроля.

Не цель MVP:
- Оптимизация маршрутизации между несколькими площадками.
- Smart order routing и продвинутая inventory-оптимизация.

## 2. Traceability (Requirements -> Design)

| Requirement | Реализация |
|---|---|
| REQ-EXEC-001 | `OrderPlanner::build_taker_order()` + `ExecutionConfig.taker_only=true` guard |
| REQ-EXEC-002 | `ExecutionIntentValidator::validate()` |
| REQ-EXEC-003 | `ExecutionStateStore::reserve_intent()` + stable idempotency key |
| REQ-EXEC-004 | `ExecutionStateMachine` + transition journal |
| REQ-EXEC-005 | `FillMonitor` + `CancelCoordinator` + `RetryController` |
| REQ-EXEC-006 | `SlippageGuard::check_before_submit()` + cost accounting in report |
| REQ-EXEC-007 | `FreshnessGuard::check_deadline()` + latency timers |
| REQ-EXEC-008 | `IntentPriorityQueue` (exit > entry) + `RiskFeedbackAdapter` |
| REQ-EXEC-009 | `RecoveryReconciler::reconcile_on_startup()` |
| REQ-EXEC-010 | `ExecutionAuditWriter` + execution metrics emitter |
| REQ-EXEC-011 | `ExecutionConfigLoader` + `ExecutionGateway` backend switch (`paper/polymarket`) |

## 3. Components

- `ExecutionConfigLoader`
  - Загружает `ExecutionConfig` и проводит strict validation.
- `ExecutionIntentInlet`
  - Принимает `ExecutionRequest` из `TradingCycle` и `force_exit`/exit intents из risk/signal.
- `IntentPriorityQueue`
  - Две очереди (`exit`, `entry`) с приоритетом `exit`.
- `ExecutionIntentValidator`
  - Проверяет обязательные поля, notional, дедлайн и целостность контракта.
- `FreshnessGuard`
  - Блокирует просроченные intents (`EXPIRED`) до отправки на площадку.
- `SlippageGuard`
  - Проверяет допустимую цену/издержки перед submit.
- `OrderPlanner`
  - Маппит intent в venue-order (только taker semantics).
- `ExecutionGateway` (trait)
  - Абстракция над backend:
  - `PaperExecutionGateway` для paper-режима.
  - `PolymarketExecutionGateway` для live-режима.
- `ExecutionStateStore`
  - Хранит lifecycle intent, dedup и attempt history (persisted).
- `ExecutionOrchestrator`
  - Координирует submit, monitor, cancel, retry, completion.
- `FillMonitor`
  - Отслеживает ack/fill/update события и таймауты.
- `CancelCoordinator`
  - Гарантирует корректный cancel-flow перед retry.
- `RetryController`
  - Применяет bounded retry policy и финализирует `FAILED_RETRY_EXHAUSTED`.
- `RecoveryReconciler`
  - На старте сверяет in-flight состояние между storage и venue.
- `ExecutionAuditWriter`
  - Append-only аудит intent/attempt/report.
- `RiskFeedbackAdapter`
  - Отправляет сигнал блокировки новых входов при критичных exit-сбоях.

## 4. Data Model (Rust-level)

```rust
enum ExecutionIntentKind {
    Entry,
    Exit,
}

enum ExecutionStatus {
    Received,
    Rejected,
    Submitted,
    Acked,
    PartiallyFilled,
    Filled,
    CancelRequested,
    Canceled,
    Expired,
    Failed,
    FailedRetryExhausted,
    Reconciling,
}

struct ExecutionIntent {
    execution_id: String,
    intent_id: String,
    signal_id: String,
    market_id: String,
    kind: ExecutionIntentKind,
    notional_usd: f64,
    max_slippage_bps: i64,
    created_ts_ms: i64,
    deadline_ts_ms: i64,
}

struct ExecutionAttempt {
    attempt_no: u32,
    venue_order_id: Option<String>,
    submit_ts_ms: i64,
    ack_ts_ms: Option<i64>,
    fill_ts_ms: Option<i64>,
    filled_notional_usd: f64,
    realized_fee_usd: f64,
    realized_slippage_bps: i64,
}

struct ExecutionReport {
    execution_id: String,
    intent_id: String,
    final_status: ExecutionStatus,
    attempts_total: u32,
    submit_latency_ms: i64,
    ack_latency_ms: Option<i64>,
    fill_latency_ms: Option<i64>,
    estimated_cost_bps: i64,
    realized_fee_usd: f64,
    realized_slippage_bps: i64,
    fail_reason: Option<String>,
}
```

## 5. Runtime Data Flow

1. `TradingCycle::take_pending_execution()` и exit-события формируют intents в `ExecutionIntentInlet`.
2. `IntentPriorityQueue` выбирает следующий intent (`exit` перед `entry`).
3. `ExecutionIntentValidator` + `FreshnessGuard` + `SlippageGuard` выполняют pre-submit checks.
4. `ExecutionStateStore::reserve_intent` применяет dedup и выставляет статус `Received`.
5. `OrderPlanner` строит taker-order, `ExecutionGateway::submit` отправляет ордер.
6. `FillMonitor` получает ack/fill статусы, обновляет state machine и latency.
7. При таймауте `CancelCoordinator` инициирует cancel; `RetryController` решает retry/finish.
8. На терминальном статусе `ExecutionAuditWriter` пишет `ExecutionReport`, затем уведомления/метрики уходят в notifier/storage.
9. Для критичных exit-сбоев `RiskFeedbackAdapter` блокирует новые entry через existing risk guard.

## 6. Execution State Machine

Состояния:
- `Received`
- `Rejected`
- `Submitted`
- `Acked`
- `PartiallyFilled`
- `CancelRequested`
- `Canceled`
- `Filled`
- `Expired`
- `Failed`
- `FailedRetryExhausted`
- `Reconciling`

Основные переходы:
- `Received -> Rejected` (invalid intent / slippage guard block).
- `Received -> Expired` (deadline exceeded до submit).
- `Received -> Submitted` (успешный submit).
- `Submitted -> Acked` (venue ack).
- `Acked -> PartiallyFilled` (частичное исполнение).
- `Acked|PartiallyFilled -> Filled` (полное исполнение).
- `Submitted|Acked|PartiallyFilled -> CancelRequested` (timeout/cancel policy).
- `CancelRequested -> Canceled` (venue cancel confirmed).
- `Canceled -> Submitted` (retry attempt, если лимит не исчерпан).
- Любое non-terminal -> `Failed` (необрабатываемая ошибка gateway/state).
- `Failed` при исчерпании попыток -> `FailedRetryExhausted`.
- На старте in-flight intents входят в `Reconciling`, затем переходят в terminal состояние.

## 7. Error Handling

- Невалидный `ExecutionConfig`:
  - fail-fast при старте.
- Ошибка submit/cancel/fetch статуса (transient):
  - bounded retry с backoff и аудитом попыток.
- Ошибка submit/cancel/fetch статуса (permanent):
  - немедленный `Failed` + alert.
- Неизвестный/неполный ответ venue:
  - `Failed` + execution alert + запрет silent-успеха.
- Ошибка `ExecutionStateStore` или audit writer:
  - bounded retry;
  - при длительном сбое блокировать новые entry-intent и поднять алерт деградации.

## 8. Observability

Structured logging fields:
- `execution_id`, `intent_id`, `signal_id`, `market_id`, `intent_kind`,
- `status_from`, `status_to`, `attempt_no`, `venue_order_id`,
- `submit_latency_ms`, `ack_latency_ms`, `fill_latency_ms`,
- `estimated_cost_bps`, `realized_slippage_bps`, `realized_fee_usd`,
- `fail_reason`, `risk_state`.

Метрики:
- `execution_requests_total{intent_kind,status}`
- `execution_attempts_total{result}`
- `execution_retries_total{reason}`
- `execution_submit_latency_ms`
- `execution_fill_latency_ms`
- `execution_slippage_bps`
- `execution_expired_total`

Алерты:
- `execution_retry_exhausted`
- `execution_exit_failed_critical`
- `execution_audit_degraded`
- `execution_latency_breach`

## 9. Test Strategy

- Unit:
  - валидация intent/config,
  - dedup/idempotency,
  - slippage guard и freshness guard,
  - state machine переходы и запрет невалидных переходов.
- Integration:
  - `TradingCycle -> ExecutionEngine` happy path (entry filled),
  - partial fill -> cancel -> retry -> filled/failed,
  - timeout path -> retry exhausted -> risk feedback block.
- Recovery:
  - restart + reconciliation in-flight intents,
  - отсутствие дубликатов после рестарта.
- Paper validation:
  - контроль метрик latency/slippage/retry в paper-run,
  - проверка полноты execution audit trail.

## 10. Dependencies & Assumptions

- Точный fee schedule и нюансы taker исполнения на Polymarket остаются внешним блокером и должны быть подтверждены до live-rollout.
- До подтверждения fee/venue деталей дефолтный backend для MVP остается `paper`.
- Контракт `TradingCycle` на `ExecutionRequest` уже доступен и используется как вход в execution-engine.
