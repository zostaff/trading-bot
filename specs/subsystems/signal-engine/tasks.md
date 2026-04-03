# Signal Engine Tasks

Status: `completed`  
Subsystem: `signal-engine`  
Updated: `2026-03-26`

## 0) Spec Stage
- [x] `TASK-SIG-001` Создать `requirements.md` с ID требований и acceptance criteria. (`REQ-SIG-001..010`)
- [x] `TASK-SIG-002` Создать `design.md` с трассировкой требований и state model. (`REQ-SIG-001..010`)
- [x] `TASK-SIG-003` Провести ревью и перевести спеку в `approved`.

## 1) Core Signal Model
- [x] `TASK-SIG-004` Реализовать `SignalConfig` + строгую валидацию порогов/буферов. (`REQ-SIG-002`, `REQ-SIG-008`) Результат: fail-fast на невалидных параметрах. Done: добавлен `src/signal/mod.rs` c `SignalConfig::from_env/validate` и unit-тестами диапазонов.
- [x] `TASK-SIG-005` Реализовать `FeatureBuilder` для market/reference событий. (`REQ-SIG-001`) Результат: детерминированный feature snapshot для decision tick. Done: добавлены `FeatureBuilder/FeatureSnapshot` и unit-тесты warmup, payload parsing, momentum/volatility и валидации reference-price.
- [x] `TASK-SIG-006` Реализовать `FairValueEstimator` и расчет `p_up_fair`. (`REQ-SIG-001`) Результат: числовая fair-value оценка `[0,1]` на каждом tick. Done: добавлены `FairValueEstimator/FairValueEstimate` (logit+feature adjustments), config-driven коэффициенты fair-value и unit-тесты warmup/missing-feature/экстремумов.
- [x] `TASK-SIG-007` Реализовать `EdgeEvaluator` с `cost_buffer_bps` и `min_edge_bps`. (`REQ-SIG-002`) Результат: корректный `edge_bps` и `SKIP` при недостаточном edge. Done: добавлены `EdgeEvaluator/EdgeEvaluation` с формулой `fair-market-cost_buffer`, маппингом `LongYes/LongNo/Skip` и unit-тестами порогов/границ.

## 2) Decision & Safety
- [x] `TASK-SIG-008` Реализовать `SignalDecisionEngine` (`LONG_YES/LONG_NO/SKIP`). (`REQ-SIG-003`) Результат: единый decision contract с reason-кодами. Done: добавлены `DecisionAction/SkipReason/SignalDecision/SignalDecisionEngine`, детерминированный `decision_id`, mapping `fair+edge -> action/reason` и unit-тесты action mapping.
- [x] `TASK-SIG-009` Реализовать `MarketQualityFilters` и degrade-to-skip логику. (`REQ-SIG-004`) Результат: при плохих данных только `SKIP` с явным `skip_reason`. Done: добавлены `MarketQualityFilters` (`spread/liquidity/volatility/stale`), интеграция gate в `SignalDecisionEngine` и unit-тесты по каждому фильтру + stale degrade.
- [x] `TASK-SIG-010` Реализовать `SizingPolicy` + `ExitProfileBuilder`. (`REQ-SIG-005`, `REQ-SIG-006`) Результат: bounded sizing и exit hints для execution. Done: добавлены `SizingPolicy` (bounded `suggested_notional_usd`), `ExitProfileBuilder` (`take_profit/stop_loss/signal_flip/time_guard`) и интеграция в `SignalDecisionEngine` с unit-тестами лимитов/flip-флага.

## 3) Integration
- [x] `TASK-SIG-011` Реализовать `OrderIntentMapper` и интеграцию в `TradingCycle`. (`REQ-SIG-010`) Результат: `LONG_*` -> `OrderIntent`, `SKIP` без execution request. Done: добавлены `OrderIntentMapper`/валидация intent-полей, `TradingCycle::process_signal_decision` и интеграционные тесты `LONG`/`SKIP`.
- [x] `TASK-SIG-012` Интегрировать signal-state с market-data quality событиями. (`REQ-SIG-004`, `REQ-SIG-010`) Результат: stale/degraded автоматически переводит signal-engine в `SKIP`-режим. Done: добавлены `SignalState` + `SignalDecisionEngine::on_quality_signal`, деградация в `SKIP(StaleFeed)` и интеграционный recovery-тест (`StaleFeed -> FeedRecovered -> Active`).
- [x] `TASK-SIG-013` Добавить `SignalAuditWriter` и счетчики `skips_by_reason`. (`REQ-SIG-009`) Результат: решения трассируемы, причины skip наблюдаемы. Done: добавлены `SignalAuditWriter/SignalAuditRecord`, интеграция в `SignalDecisionEngine`, методы `decision_audit/skips_by_reason/audit_failures` и тесты на полноту полей аудита + skip-метрики.

## 4) Determinism & Tests
- [x] `TASK-SIG-014` Unit-тесты fair-value/edge/filters/sizing. (`REQ-SIG-001..005`) Done: покрыты warmup/missing/invalid/extreme кейсы fair-value, пороги и cost-buffer для edge, positive/negative/invalid/healthy пути market-quality filters и bounded sizing (включая `SKIP` и `NaN` confidence).
- [x] `TASK-SIG-015` Интеграционный тест `market_data -> signal -> trading_cycle` c блокировкой плохих входов. (`REQ-SIG-004`, `REQ-SIG-010`) Done: добавлен сквозной тест ingest-пайплайна (`quality + market events`), проверка `SKIP(StaleFeed)` и отсутствия execution при деградации, а также recovery (`FeedRecovered`) с `LONG_YES -> process_signal_decision -> execution_queued`.
- [x] `TASK-SIG-016` Replay determinism тест на идентичность решений. (`REQ-SIG-007`) Done: добавлен replay unit/integration test для `SignalDecisionEngine` на одинаковой последовательности `NormalizedEvent` (включая `STALE_FEED/FEED_RECOVERED`) с проверкой идентичности `decision_id/action/reason` между прогонами.

## 5) Rollout
- [x] `TASK-SIG-017` Прогон signal-engine в paper-режиме и валидация метрик качества решений. Done: добавлен `run_signal_paper_validation` + тест `signal_paper_run_validates_decision_quality_metrics` с replay-прогоном `SignalDecisionEngine`, проверкой action-метрик (`LONG_YES/LONG_NO/SKIP`), `skips_by_reason`, согласованности `decision_audit` и отсутствия audit-failures.
- [x] `TASK-SIG-018` Обновить статус подсистемы и чеклист готовности. Done: статус подсистемы переведен в `completed`, readiness-checklist синхронизирован с фактическим покрытием unit/integration/replay/paper.

## Readiness Checklist
- [x] Decision contract (`LONG_YES/LONG_NO/SKIP`) реализован и покрыт unit/integration тестами.
- [x] Market-quality деградация (`WideSpread/LowLiquidity/HighVolatility/StaleFeed`) приводит к безопасному `SKIP` и корректно восстанавливается.
- [x] Интеграция с `TradingCycle` подтверждена: `LONG_*` маппится в execution-путь, `SKIP` не порождает execution request.
- [x] Replay детерминирован: одинаковый input дает идентичные `decision_id/action/reason`.
- [x] Paper-run валидация signal-метрик проходит (`action` counters, `skips_by_reason`, `decision_audit` consistency, no audit failures).

## Definition of Done
- Решения `LONG_YES/LONG_NO/SKIP` детерминированы и трассируемы.
- При плохом качестве данных сигнал деградирует в безопасный `SKIP`.
- Интеграция с `TradingCycle` и risk-gate работает без silent-failure.
- Replay детерминирован и совпадает с live decision contract.
