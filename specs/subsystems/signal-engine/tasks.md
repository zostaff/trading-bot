# Signal Engine Tasks

Status: `in_progress`  
Subsystem: `signal-engine`  
Updated: `2026-03-20`

## 0) Spec Stage
- [x] `TASK-SIG-001` Создать `requirements.md` с ID требований и acceptance criteria. (`REQ-SIG-001..010`)
- [x] `TASK-SIG-002` Создать `design.md` с трассировкой требований и state model. (`REQ-SIG-001..010`)
- [x] `TASK-SIG-003` Провести ревью и перевести спеку в `approved`.

## 1) Core Signal Model
- [x] `TASK-SIG-004` Реализовать `SignalConfig` + строгую валидацию порогов/буферов. (`REQ-SIG-002`, `REQ-SIG-008`) Результат: fail-fast на невалидных параметрах. Done: добавлен `src/signal/mod.rs` c `SignalConfig::from_env/validate` и unit-тестами диапазонов.
- [x] `TASK-SIG-005` Реализовать `FeatureBuilder` для market/reference событий. (`REQ-SIG-001`) Результат: детерминированный feature snapshot для decision tick. Done: добавлены `FeatureBuilder/FeatureSnapshot` и unit-тесты warmup, payload parsing, momentum/volatility и валидации reference-price.
- [ ] `TASK-SIG-006` Реализовать `FairValueEstimator` и расчет `p_up_fair`. (`REQ-SIG-001`) Результат: числовая fair-value оценка `[0,1]` на каждом tick. Done: unit-тесты крайних случаев.
- [ ] `TASK-SIG-007` Реализовать `EdgeEvaluator` с `cost_buffer_bps` и `min_edge_bps`. (`REQ-SIG-002`) Результат: корректный `edge_bps` и `SKIP` при недостаточном edge. Done: unit-тесты порогов.

## 2) Decision & Safety
- [ ] `TASK-SIG-008` Реализовать `SignalDecisionEngine` (`LONG_YES/LONG_NO/SKIP`). (`REQ-SIG-003`) Результат: единый decision contract с reason-кодами. Done: unit-тесты action mapping.
- [ ] `TASK-SIG-009` Реализовать `MarketQualityFilters` и degrade-to-skip логику. (`REQ-SIG-004`) Результат: при плохих данных только `SKIP` с явным `skip_reason`. Done: unit-тесты по каждому фильтру.
- [ ] `TASK-SIG-010` Реализовать `SizingPolicy` + `ExitProfileBuilder`. (`REQ-SIG-005`, `REQ-SIG-006`) Результат: bounded sizing и exit hints для execution. Done: unit-тесты лимитов/флагов.

## 3) Integration
- [ ] `TASK-SIG-011` Реализовать `OrderIntentMapper` и интеграцию в `TradingCycle`. (`REQ-SIG-010`) Результат: `LONG_*` -> `OrderIntent`, `SKIP` без execution request. Done: интеграционный тест входов.
- [ ] `TASK-SIG-012` Интегрировать signal-state с market-data quality событиями. (`REQ-SIG-004`, `REQ-SIG-010`) Результат: stale/degraded автоматически переводит signal-engine в `SKIP`-режим. Done: интеграционный тест recovery.
- [ ] `TASK-SIG-013` Добавить `SignalAuditWriter` и счетчики `skips_by_reason`. (`REQ-SIG-009`) Результат: решения трассируемы, причины skip наблюдаемы. Done: тесты на полноту полей аудита.

## 4) Determinism & Tests
- [ ] `TASK-SIG-014` Unit-тесты fair-value/edge/filters/sizing. (`REQ-SIG-001..005`)
- [ ] `TASK-SIG-015` Интеграционный тест `market_data -> signal -> trading_cycle` c блокировкой плохих входов. (`REQ-SIG-004`, `REQ-SIG-010`)
- [ ] `TASK-SIG-016` Replay determinism тест на идентичность решений. (`REQ-SIG-007`)

## 5) Rollout
- [ ] `TASK-SIG-017` Прогон signal-engine в paper-режиме и валидация метрик качества решений.
- [ ] `TASK-SIG-018` Обновить статус подсистемы и чеклист готовности.

## Definition of Done
- Решения `LONG_YES/LONG_NO/SKIP` детерминированы и трассируемы.
- При плохом качестве данных сигнал деградирует в безопасный `SKIP`.
- Интеграция с `TradingCycle` и risk-gate работает без silent-failure.
- Replay детерминирован и совпадает с live decision contract.
