# Risk Engine Tasks

Status: `completed`  
Subsystem: `risk-engine`  
Updated: `2026-03-16`

## 0) Spec Stage
- [x] `TASK-RISK-001` Создать `requirements.md` с ID требований и acceptance criteria. (`REQ-RISK-001..009`)
- [x] `TASK-RISK-002` Создать `design.md` с трассировкой требований и state machine. (`REQ-RISK-001..009`)
- [x] `TASK-RISK-003` Провести ревью и перевести спеку в `approved`.

## 1) Core Implementation
- [x] `TASK-RISK-004` Реализовать `RiskConfig` + валидацию порогов (fail-fast). (`REQ-RISK-009`)
- [x] `TASK-RISK-005` Реализовать `RiskState` и transition map с защитой от невалидных переходов. (`REQ-RISK-007`)
- [x] `TASK-RISK-006` Реализовать pre-trade check per-trade risk. (`REQ-RISK-001`)
- [x] `TASK-RISK-007` Реализовать pre-trade check max exposure. (`REQ-RISK-002`)
- [x] `TASK-RISK-008` Реализовать daily stop check и авто-переход в `PAUSED_MANUAL_CONFIRM`. (`REQ-RISK-003`)
- [x] `TASK-RISK-009` Реализовать consecutive loss guard. (`REQ-RISK-005`)
- [x] `TASK-RISK-010` Реализовать time-stop guard `30s` и событие `force_exit`. (`REQ-RISK-004`)
- [x] `TASK-RISK-011` Реализовать ручной `resume` API/command с аудитом. (`REQ-RISK-006`)

## 2) Audit & Observability
- [x] `TASK-RISK-012` Добавить журнал `risk_decisions` (ALLOW/REJECT + reason codes). (`REQ-RISK-008`)
- [x] `TASK-RISK-013` Добавить журнал `risk_transitions` (from/to/trigger/context). (`REQ-RISK-008`)
- [x] `TASK-RISK-014` Добавить Telegram-алерты для стопов и переходов в pause. (`REQ-RISK-003`, `REQ-RISK-006`)

## 3) Tests
- [x] `TASK-RISK-015` Unit-тесты лимитов и reason codes. (`REQ-RISK-001`, `REQ-RISK-002`, `REQ-RISK-003`)
- [x] `TASK-RISK-016` Unit-тесты state machine переходов. (`REQ-RISK-007`)
- [x] `TASK-RISK-017` Интеграционный сценарий: daily stop -> pause -> manual resume. (`REQ-RISK-003`, `REQ-RISK-006`)
- [x] `TASK-RISK-018` Интеграционный сценарий: loss streak -> pause -> manual resume. (`REQ-RISK-005`, `REQ-RISK-006`)
- [x] `TASK-RISK-019` Интеграционный сценарий: time-stop `30s` и force-exit. (`REQ-RISK-004`)

## 4) Integration & Rollout
- [x] `TASK-RISK-020` Подключить risk-engine в основной торговый цикл перед execution. (`REQ-RISK-001..007`)
- [x] `TASK-RISK-021` Прогон в paper-режиме и валидация аудита. (`REQ-RISK-008`)
- [x] `TASK-RISK-022` Обновить статус спеки и чеклист готовности подсистемы.

## 5) Reliability Hardening (Alerts & Delivery)
- [x] `TASK-RISK-023` Добавить fail-fast валидацию `TelegramNotifierConfig` и таймауты HTTP-клиента. (`REQ-RISK-006`, `REQ-RISK-009`) Результат: невалидный notifier не стартует, вызовы уведомлений ограничены по времени. Done: unit-тесты конфигурации/ошибок + `cargo test` зеленый.
- [x] `TASK-RISK-024` Добавить обработку Telegram API `ok=false` при HTTP 200. (`REQ-RISK-006`) Результат: недоставленные алерты не считаются успешными. Done: unit-тест на ветку API-error.
- [x] `TASK-RISK-025` Убрать silent-failure в `TradingCycle`: пробрасывать число ошибок доставки алертов из `on_trade_closed/on_equity_update/on_timer_tick/resume_trading`. (`REQ-RISK-006`, `REQ-RISK-008`) Результат: вызывающий слой получает признак деградации alerting. Done: тесты проверяют propagation во всех критичных путях.
- [x] `TASK-RISK-026` Добавить bounded retry для недоставленных алертов и ограничение роста `alert_failures`. (`REQ-RISK-006`, `REQ-RISK-008`) Результат: алерты не теряются мгновенно при временных сбоях, память защищена от неограниченного роста. Done: unit-тесты retry/лимита буфера ошибок.

Результат paper-run:
- `paper_run.validation_passed=true`
- `paper_run.decisions_total=2`
- `paper_run.transitions_total=5`
- `paper_run.alerts_total=4`
- `paper_run.force_exits_total=1`

## Definition of Done
- Все задачи разделов `1-3` закрыты.
- Risk checks применяются до отправки ордера.
- При daily stop/loss streak новые входы блокируются до ручного resume.
- Все решения/переходы присутствуют в audit-логах и проверены тестами.
