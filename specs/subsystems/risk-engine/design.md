# Risk Engine Design

Status: `approved`  
Subsystem: `risk-engine`  
Updated: `2026-03-15`

## 1. Design Goals
- Гарантированно применять risk-лимиты перед каждым новым входом.
- Блокировать торговлю при stop-событиях до ручного подтверждения.
- Делать все risk-решения аудируемыми и воспроизводимыми.

Не цель MVP:
- Портфельная оптимизация по нескольким рынкам.
- Адаптивные ML-лимиты.

## 2. Traceability (Requirements -> Design)

| Requirement | Реализация |
|---|---|
| REQ-RISK-001 | `check_per_trade_risk(intent, snapshot)` |
| REQ-RISK-002 | `check_exposure_limit(intent, snapshot)` |
| REQ-RISK-003 | `check_daily_stop(snapshot)`, state transition to `PAUSED_MANUAL_CONFIRM` |
| REQ-RISK-004 | `on_timer_tick()` -> `force_exit(position_id, TIME_STOP_30S)` |
| REQ-RISK-005 | `on_trade_closed()` обновляет loss streak, триггер блокировки |
| REQ-RISK-006 | `resume_trading(command)` c audit-log |
| REQ-RISK-007 | Явный enum state + transition map |
| REQ-RISK-008 | `risk_decisions` + `risk_transitions` журналы |
| REQ-RISK-009 | `RiskConfig` из файла/ENV, fail-fast при невалидности |

## 3. Components

- `RiskConfigLoader`
  - Загружает лимиты и валидирует их на старте.
- `RiskStateStore`
  - Хранит текущее состояние (`RUNNING/COOLDOWN/PAUSED_MANUAL_CONFIRM`) и counters.
- `RiskEvaluator`
  - Выполняет pre-trade проверки и выдает `ALLOW/REJECT`.
- `RiskEventHandler`
  - Обрабатывает post-trade события, обновляет streak/PnL и инициирует переходы.
- `TimeGuard`
  - Проверяет открытые позиции и генерирует `force_exit` по `30s`.
- `RiskAudit`
  - Пишет риск-решения и state transitions.

## 4. Data Model (Rust-level)

```rust
enum RiskState {
    Running,
    Cooldown { until_ts: i64 },
    PausedManualConfirm { reason: PauseReason, since_ts: i64 },
}

struct RiskConfig {
    max_exposure_pct: f64,        // default 0.20
    per_trade_risk_pct: f64,      // default 0.0025
    daily_stop_pct: f64,          // default 0.10
    max_holding_secs: u64,        // default 30
    max_consecutive_losses: u32,  // default 3
    cooldown_secs: u64,           // default 900
    require_manual_resume: bool,  // default true
}

struct AccountSnapshot {
    equity_usd: f64,
    day_start_equity_usd: f64,
    open_exposure_usd: f64,
}

struct OrderIntent {
    intent_id: String,
    market_id: String,
    estimated_loss_usd: f64,
    notional_usd: f64,
    signal_id: String,
}
```

## 5. Decision Pipeline

### Pre-trade (`evaluate_pre_trade`)
Порядок проверок:
1. Проверка состояния: если не `RUNNING` -> `REJECT`.
2. `daily_stop_usd = day_start_equity_usd * daily_stop_pct`.
3. `per_trade_limit_usd = equity_usd * per_trade_risk_pct`.
4. `max_exposure_usd = equity_usd * max_exposure_pct`.
5. Проверка `estimated_loss_usd <= per_trade_limit_usd`.
6. Проверка `(open_exposure_usd + notional_usd) <= max_exposure_usd`.
7. Итог: `ALLOW` или `REJECT` с reason code.

### Runtime/Post-trade
- `on_trade_closed`:
  - обновляет realized PnL;
  - обновляет `consecutive_losses`;
  - при `consecutive_losses >= max_consecutive_losses` переводит в `PAUSED_MANUAL_CONFIRM`.
- `on_equity_update`:
  - если просадка дня `>= daily_stop_pct` -> `PAUSED_MANUAL_CONFIRM`.
- `on_timer_tick`:
  - проверяет возраст позиций;
  - если `age > max_holding_secs` -> `force_exit`.

## 6. State Machine

Состояния:
- `RUNNING`: новые входы разрешены.
- `COOLDOWN`: новые входы запрещены, выходы/управление позицией разрешены.
- `PAUSED_MANUAL_CONFIRM`: новые входы запрещены до ручного `resume`.

Переходы MVP:
- `RUNNING -> PAUSED_MANUAL_CONFIRM` (daily stop breach).
- `RUNNING -> PAUSED_MANUAL_CONFIRM` (loss streak breach).
- `RUNNING -> COOLDOWN` (soft guard, например аномальная волатильность; опционально).
- `COOLDOWN -> PAUSED_MANUAL_CONFIRM` (если требуется ручное подтверждение).
- `COOLDOWN -> RUNNING` (если soft guard снят и manual не требуется).
- `PAUSED_MANUAL_CONFIRM -> RUNNING` (только `resume` от оператора).

## 7. Observability & Audit

Минимальные поля для `risk_decisions`:
- `ts`, `intent_id`, `signal_id`, `market_id`, `risk_state`,
- `equity_usd`, `open_exposure_usd`, `per_trade_limit_usd`, `max_exposure_usd`,
- `decision`, `reason_code`.

Минимальные поля для `risk_transitions`:
- `ts`, `from_state`, `to_state`, `trigger`, `operator_note`.

## 8. Failure Handling
- Не удалось загрузить/провалидировать конфиг -> fail-fast при старте.
- Ошибка RiskStateStore -> перевод в `PAUSED_MANUAL_CONFIRM`.
- Неуспех записи audit-лога -> retry + alert в Telegram; новые входы блокируются при длительном сбое.

## 9. Test Strategy
- Unit:
  - лимиты per-trade/exposure/daily stop.
  - переходы state machine и недопустимые переходы.
- Integration:
  - сценарий дня с достижением daily stop.
  - сценарий серии убыточных сделок.
  - сценарий force-exit по `30s`.
- Replay:
  - проверка стабильности решения на исторических данных paper-режима.
