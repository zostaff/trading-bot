# Risk Engine Requirements

Status: `approved`  
Subsystem: `risk-engine`  
Updated: `2026-03-15`

## Scope
Risk-engine для MVP бота на `BTC 5m` в режиме `taker-only` и `paper-first`.

## Requirements

### REQ-RISK-001 Hard Risk Per Trade
Система должна отклонять новый вход, если расчетный риск сделки превышает `0.25%` текущего equity.

Acceptance criteria:
- При `equity=1000` лимит на сделку равен `2.5 USD`.
- `pre_trade_check` возвращает `REJECT` и reason code `RISK_PER_TRADE_EXCEEDED`, если лимит нарушен.

### REQ-RISK-002 Max Market Exposure
Система должна ограничивать суммарную открытую экспозицию значением `20%` текущего equity.

Acceptance criteria:
- При `equity=1000` лимит экспозиции равен `200 USD`.
- Новый вход блокируется с reason code `EXPOSURE_LIMIT_EXCEEDED`, если суммарная экспозиция превысит лимит.

### REQ-RISK-003 Daily Stop
Система должна прекращать открытие новых позиций при дневной просадке `>=10%` от стартового equity дня.

Acceptance criteria:
- При `day_start_equity=1000` дневной стоп равен `100 USD`.
- При достижении стопа состояние меняется на `PAUSED_MANUAL_CONFIRM`.
- В состоянии `PAUSED_MANUAL_CONFIRM` любые новые входы отклоняются.

### REQ-RISK-004 Max Holding Time Guard
Система должна принудительно инициировать выход, если позиция открыта дольше `30s`.

Acceptance criteria:
- Для каждой позиции хранится `opened_at`.
- При превышении `30s` генерируется `force_exit` событие с reason `TIME_STOP_30S`.

### REQ-RISK-005 Consecutive Loss Guard
Система должна поддерживать защиту от серии убыточных сделок через настраиваемый порог.

Acceptance criteria:
- Значение `max_consecutive_losses` конфигурируемое (MVP default: `3`).
- После достижения порога включается блокировка новых входов и требуется ручное подтверждение продолжения.

### REQ-RISK-006 Manual Resume
Возобновление торговли после stop/guard-событий должно быть только ручным действием оператора.

Acceptance criteria:
- Поддерживается отдельная команда/действие `resume`.
- До `resume` состояние остается `PAUSED_MANUAL_CONFIRM`.
- Событие resume логируется с операторским reason/comment.

### REQ-RISK-007 Deterministic Risk State Machine
Переходы risk-state должны быть явными и детерминированными.

Acceptance criteria:
- Допустимые состояния: `RUNNING`, `COOLDOWN`, `PAUSED_MANUAL_CONFIRM`.
- Не существует невалидных/неописанных переходов.
- Для каждого перехода пишется audit event.

### REQ-RISK-008 Full Auditability
Каждое риск-решение должно быть трассируемым.

Acceptance criteria:
- Для каждого `ALLOW/REJECT` пишутся: timestamp, state, limits snapshot, reason code, order/signal id.
- Для каждого state transition пишутся: from, to, trigger, context.

### REQ-RISK-009 Config-Driven Limits
Все risk-пороги должны задаваться конфигом, без hardcode в runtime-логике.

Acceptance criteria:
- Пороговые значения загружаются из конфигурации.
- При отсутствии валидного конфига подсистема не стартует.
