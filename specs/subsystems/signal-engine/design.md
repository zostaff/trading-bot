# Signal Engine Design

Status: `approved`  
Subsystem: `signal-engine`  
Updated: `2026-03-20`

## 1. Design Goals
- Формировать однозначные торговые решения (`LONG_YES/LONG_NO/SKIP`) по fair-value логике.
- Безопасно деградировать в `SKIP` при плохом качестве данных.
- Давать воспроизводимый output в live и replay режимах.

Не цель MVP:
- ML/online-learning в проде.
- Оптимизация по нескольким активам/рынкам одновременно.

## 2. Traceability (Requirements -> Design)

| Requirement | Реализация |
|---|---|
| REQ-SIG-001 | `FairValueEstimator::estimate_probability()` |
| REQ-SIG-002 | `EdgeEvaluator::compute_edge_bps()` + `cost_buffer_bps` |
| REQ-SIG-003 | `SignalDecision` контракт + `DecisionAction` enum |
| REQ-SIG-004 | `MarketQualityFilters` (`spread/liquidity/volatility/stale`) |
| REQ-SIG-005 | `SizingPolicy::suggest_notional()` |
| REQ-SIG-006 | `ExitProfileBuilder` + `signal_flip` rule |
| REQ-SIG-007 | `SignalEngine::on_event()` deterministic state update |
| REQ-SIG-008 | `SignalConfigLoader` + strict validation |
| REQ-SIG-009 | `SignalAuditWriter` + `skips_by_reason` metrics |
| REQ-SIG-010 | `OrderIntentMapper` -> `TradingCycle::process_entry_signal` |

## 3. Components

- `SignalConfigLoader`
  - Загружает и валидирует пороги/буферы/лимиты.
- `FeatureBuilder`
  - Строит признаки из `NormalizedEvent` потока (`market + reference`).
- `FairValueEstimator`
  - Рассчитывает `p_up_fair` и derived fair price.
- `EdgeEvaluator`
  - Вычитает `fees/slippage/spread` буфер и вычисляет `edge_bps`.
- `MarketQualityFilters`
  - Блокирует вход при деградации качества входных данных.
- `SignalDecisionEngine`
  - Выдает `LONG_YES/LONG_NO/SKIP` + reason + sizing hint.
- `ExitProfileBuilder`
  - Формирует профиль выхода для последующего execution слоя.
- `SignalAuditWriter`
  - Пишет decision-аудит и агрегаты по skip-причинам.

## 4. Data Model (Rust-level)

```rust
enum DecisionAction {
    LongYes,
    LongNo,
    Skip,
}

enum SkipReason {
    Warmup,
    EdgeTooSmall,
    WideSpread,
    LowLiquidity,
    HighVolatility,
    StaleFeed,
    InvalidFeatures,
}

struct SignalDecision {
    decision_id: String,
    signal_ts_ms: i64,
    market_id: String,
    action: DecisionAction,
    reason: Option<SkipReason>,
    fair_prob_up: f64,
    market_prob_up: f64,
    edge_bps: i64,
    suggested_notional_usd: f64,
    confidence: f64,
    features_json: String,
}

struct ExitProfile {
    take_profit_bps: i64,
    stop_loss_bps: i64,
    signal_flip_exit: bool,
    max_hold_secs_hint: u64,
}
```

## 5. Runtime Flow

1. `MarketData` публикует `NormalizedEvent` в `SignalEngine`.
2. `FeatureBuilder` обновляет rolling state и формирует feature snapshot.
3. `FairValueEstimator` рассчитывает `p_up_fair`.
4. `EdgeEvaluator` вычисляет `edge_bps` с учетом cost-buffer.
5. `MarketQualityFilters` проверяют качество рынка/данных.
6. `SignalDecisionEngine` возвращает `LONG_YES/LONG_NO/SKIP`.
7. `OrderIntentMapper` маппит `LONG_*` в `OrderIntent` для `TradingCycle`.
8. `SignalAuditWriter` пишет decision и skip-метрики.

## 6. Signal State Machine

Состояния:
- `WARMUP` (недостаточно данных, только `SKIP`).
- `ACTIVE` (данных достаточно, решения разрешены).
- `DEGRADED` (плохое качество потока, только `SKIP`).

Переходы:
- `WARMUP -> ACTIVE` при заполнении минимального окна признаков.
- `ACTIVE -> DEGRADED` при срабатывании quality filters/stale.
- `DEGRADED -> ACTIVE` после стабилизации входного потока.

## 7. Error Handling

- Невалидный `SignalConfig` -> fail-fast при старте.
- Ошибка парсинга входного payload -> decision=`SKIP`, reason=`InvalidFeatures` + structured log.
- Ошибка записи аудита -> retry (bounded) + error metric.
- Ошибка маппинга в `OrderIntent` -> fail-fast для конкретного decision (без crash процесса).

## 8. Observability

Structured fields:
- `decision_id`, `market_id`, `action`, `skip_reason`, `edge_bps`,
- `fair_prob_up`, `market_prob_up`, `cost_buffer_bps`,
- `confidence`, `suggested_notional_usd`, `signal_state`.

Метрики:
- `signal_decisions_total{action}`
- `signal_skips_total{reason}`
- `signal_edge_bps_histogram`
- `signal_latency_ms`

## 9. Test Strategy

- Unit:
  - fair-value расчет,
  - edge threshold и cost buffer,
  - quality filters и skip reasons,
  - sizing policy limits.
- Integration:
  - market_data stream -> signal decisions -> `TradingCycle` input,
  - деградация данных -> `SKIP`-режим без входов,
  - recovery -> решения снова разрешены.
- Replay:
  - одинаковый replay input дает идентичную последовательность `SignalDecision`.
