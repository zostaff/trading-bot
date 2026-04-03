# Storage & Metrics Tasks

Status: `done`  
Subsystem: `storage-metrics`  
Updated: `2026-04-03`

## 0) Spec Stage
- [x] `TASK-STOR-001` Создать `requirements.md` с ID требований и секциями Goal/Acceptance/Risk. (`REQ-STOR-001..011`) Ожидаемый результат: формальный контракт storage-metrics подсистемы. Done: файл создан в `specs/subsystems/storage-metrics/requirements.md`.
- [x] `TASK-STOR-002` Создать `design.md` с трассировкой требований, data flow, state machine, error/observability/test strategy. (`REQ-STOR-001..011`) Ожидаемый результат: технический план реализации без рассинхрона с requirements. Done: файл создан в `specs/subsystems/storage-metrics/design.md`.
- [x] `TASK-STOR-003` Провести ревью и перевести `requirements/design` в статус `approved`. (`REQ-STOR-001..011`) Ожидаемый результат: разрешение на переход к реализации. Done: `requirements.md` и `design.md` переведены в `Status: approved`.

## 1) Core Storage Contracts & Config
- [x] `TASK-STOR-004` Реализовать `StorageConfig` + strict validation (`backend/root_path/flush_interval/max_buffer/retention/archive`). (`REQ-STOR-002`, `REQ-STOR-011`) Ожидаемый результат: fail-fast при невалидном storage-конфиге. Done: в `src/storage/mod.rs` добавлены `StorageConfig`, `StorageConfigError`, `from_env/validate`; unit-тесты `storage_config_validate_*` проходят.
- [x] `TASK-STOR-005` Реализовать `StorageEventEnvelope` и валидацию обязательных полей/schema version. (`REQ-STOR-001`) Ожидаемый результат: единый типизированный контракт хранения событий. Done: добавлены `StorageEventEnvelope`, `StorageEnvelopeError`, `validate/to_json_value`; unit-тест `storage_event_envelope_validate_rejects_invalid_payload` зеленый.
- [x] `TASK-STOR-006` Реализовать `StorageRouter` для маршрутизации событий по stream-ам (`events/trade_ledger/equity/reports`). (`REQ-STOR-001`, `REQ-STOR-002`) Ожидаемый результат: централизованный ingestion без дублирования логики в подсистемах. Done: добавлен `StorageRouter` с routing по `event_type` и `StorageAppendResult`; тест `storage_router_routes_streams_and_skips_duplicate_writes` подтверждает корректный routing.
- [x] `TASK-STOR-007` Реализовать `DedupIndex` и идемпотентный путь записи по `event_id`. (`REQ-STOR-003`) Ожидаемый результат: retry/restart не создают дубликаты в журнале. Done: добавлен `DedupIndex` с persisted `dedup_index.jsonl`; тест `dedup_index_restores_seen_ids_after_restart` подтверждает duplicate guard после рестарта.
- [x] `TASK-STOR-008` Реализовать `AppendOnlyBackend` + MVP `JsonlBackend` адаптер. (`REQ-STOR-002`, `REQ-STOR-003`) Ожидаемый результат: backend абстракция без изменения доменных контрактов. Done: добавлены `AppendOnlyBackend`, `JsonlBackend`, checkpoint API; тест `jsonl_backend_appends_reads_and_checkpoints` подтверждает append/read/checkpoint.

## 2) Ledger & Analytics
- [x] `TASK-STOR-009` Реализовать `TradeLedgerProjector` из terminal execution reports. (`REQ-STOR-004`) Ожидаемый результат: восстановимый trade ledger с PnL/fee/slippage полями. Done: в `src/storage/mod.rs` добавлены `TradeLedgerProjector`, `TradeLedgerProjectionInput`, `TradeLedgerRecord`; unit-тест `trade_ledger_projector_applies_execution_report_to_record` зеленый.
- [x] `TASK-STOR-010` Реализовать `EquityTimelineProjector` + `max_drawdown` tracking. (`REQ-STOR-005`) Ожидаемый результат: детерминированный equity/drawdown ряд. Done: добавлены `EquityTimelineProjector`, `EquityTimelinePoint`, `EquityTimelineError`; unit-тест `equity_timeline_projector_tracks_peak_drawdown_and_ordering` покрывает drawdown и out-of-order guard.
- [x] `TASK-STOR-011` Реализовать `PaperMetricsEngine` (`win_rate`, `profit_factor`, `expectancy`, `avg_hold`, `MAE`, `MFE`). (`REQ-STOR-006`) Ожидаемый результат: формализованные paper performance метрики. Done: добавлены `PaperMetricsEngine`, `PaperMetricsConfig`, `PaperPerformanceMetrics`; unit-тест `paper_metrics_engine_recompute_calculates_expected_metrics` проверяет формулы на фиксированной выборке.
- [x] `TASK-STOR-012` Реализовать `ExecutionDiagnosticsAggregator` (`latency/slippage/retry/expired/failed`). (`REQ-STOR-007`) Ожидаемый результат: прозрачная диагностика execution-качества. Done: добавлены `ExecutionDiagnosticsAggregator` и `ExecutionDiagnosticsSnapshot` с p50/p95 percentile агрегацией; unit-тест `execution_diagnostics_aggregator_computes_rates_and_percentiles` подтверждает агрегаты.
- [x] `TASK-STOR-013` Реализовать `DailySummaryBuilder` и `GoLiveGateEvaluator`. (`REQ-STOR-008`) Ожидаемый результат: daily summary + формальный `pass/fail` отчет gate. Done: добавлены `DailySummaryBuilder`, `DailySummaryReport`, `GoLiveGateEvaluator`, `GoLiveGateCriteria`, `GoLiveGateResult`; unit-тест `go_live_gate_and_daily_summary_capture_failed_checks` покрывает fail-ветку и структуру summary.

## 3) Query & Replay
- [x] `TASK-STOR-014` Реализовать `ReplayQueryService` с фильтрами (`run_id/subsystem/event_type/ts_range`) и детерминированной сортировкой. (`REQ-STOR-009`) Ожидаемый результат: стабильный replay-интерфейс для аналитики и регрессий. Done: добавлены `ReplayQueryService`, `ReplayQueryFilter`, `ReplayQueryError` с сортировкой `event_ts -> ingest_ts -> event_id`; unit-тест `replay_query_service_filters_and_orders_deterministically` подтверждает фильтрацию и порядок.
- [x] `TASK-STOR-015` Добавить экспорт summary/gate отчета в артефактный stream (`reports`). (`REQ-STOR-008`, `REQ-STOR-009`) Ожидаемый результат: отчеты доступны для оффлайн review без прямого доступа к runtime состоянию. Done: добавлен `ReportArtifactExporter::export_daily_summary` (append в `reports` stream) и unit-тест `report_artifact_exporter_writes_daily_summary_to_reports_stream`.

## 4) Observability, Reliability & Retention
- [x] `TASK-STOR-016` Реализовать `StorageHealthMonitor` и пороги деградации по write/read failure rate. (`REQ-STOR-010`) Ожидаемый результат: явный transition в `DEGRADED` при проблемах хранилища. Done: добавлены `StorageHealthMonitor`, `StorageHealthConfig`, `StorageHealthTransition`; unit-тест `storage_health_monitor_transitions_degraded_then_recovers` покрывает `COLLECTING -> DEGRADED -> COLLECTING`.
- [x] `TASK-STOR-017` Реализовать `StorageAlertDispatcher` (`storage_degraded/storage_recovered/summary_failed`). (`REQ-STOR-010`) Ожидаемый результат: операционные сбои storage не остаются silent. Done: добавлены `StorageAlertDispatcher`, `StorageAlert`, `StorageAlertKind`, `StorageAlertNotifier`; unit-тест `storage_alert_dispatcher_emits_alerts_and_tracks_failures` подтверждает эмиссию и failure-log.
- [x] `TASK-STOR-018` Реализовать startup recovery для dedup/checkpoint состояния. (`REQ-STOR-003`, `REQ-STOR-010`) Ожидаемый результат: корректное продолжение append после рестарта без дублей и потерь. Done: добавлен `StorageRecoveryCoordinator` (`persist_checkpoint/recover_on_startup`) и unit-тест `storage_recovery_coordinator_persists_and_recovers_checkpoint`.
- [x] `TASK-STOR-019` Реализовать `RetentionExecutor` с archive policy и audit-log операций. (`REQ-STOR-011`) Ожидаемый результат: управляемый рост хранения без потери критичных артефактов. Done: добавлены `RetentionExecutor`, `RetentionCycleSummary`, retention-аудит (`retention_audit.jsonl`); unit-тест `retention_executor_archives_and_prunes_old_non_active_records` подтверждает archive+prune+active-run protection.

## 5) System Integration
- [x] `TASK-STOR-020` Подключить storage-router в `TradingCycle`/`paper` поток для записи доменных событий всех подсистем. (`REQ-STOR-001`, `REQ-STOR-004`, `REQ-STOR-005`) Ожидаемый результат: сквозная запись полного pipeline без ручных прокидок. Done: integration-тест `signal -> risk -> execution -> storage` зеленый.
- [x] `TASK-STOR-021` Добавить `run_storage_metrics_paper_validation` и `PaperStorageMetricsReport`. (`REQ-STOR-006`, `REQ-STOR-007`, `REQ-STOR-008`) Ожидаемый результат: формальный paper-check подсистемы storage-metrics. Done: отчет валидирует ключевые метрики и gate consistency.
- [x] `TASK-STOR-022` Добавить CLI smoke-check `src/bin/paper_storage_check.rs` для отчета storage-metrics. (`REQ-STOR-008`) Ожидаемый результат: быстрый локальный запуск валидации без полного test-suite. Done: бинарь печатает `validation_passed=true/false` и причины.

## 6) Tests
- [x] `TASK-STOR-023` Unit-тесты config/envelope/dedup/retention edge-cases. (`REQ-STOR-002`, `REQ-STOR-003`, `REQ-STOR-011`) Ожидаемый результат: fail-fast и safety guard покрыты крайними сценариями. Done: добавлены unit-тесты `storage_config_validate_rejects_archive_path_equal_root_path`, `storage_event_envelope_validate_rejects_missing_fields_and_zero_schema`, `dedup_index_rejects_invalid_event_id_and_corrupted_snapshot`, `retention_executor_rejects_prune_without_report_artifact`.
- [x] `TASK-STOR-024` Интеграционный тест полной цепочки с построением trade/equity ledger и summary. (`REQ-STOR-004`, `REQ-STOR-005`, `REQ-STOR-008`) Ожидаемый результат: подтверждение end-to-end согласованности ledger и отчета. Done: добавлен e2e тест `storage_pipeline_integration_builds_trade_equity_and_summary_artifacts` с проверкой replay, ledger, equity и summary artifacts.
- [x] `TASK-STOR-025` Recovery-тест рестарта с dedup и replay детерминизмом. (`REQ-STOR-003`, `REQ-STOR-009`, `REQ-STOR-010`) Ожидаемый результат: идентичный output до/после рестарта. Done: добавлен тест `storage_recovery_restart_preserves_dedup_and_replay_determinism` с checkpoint recovery и duplicate guard после рестарта.
- [x] `TASK-STOR-026` Paper validation тест метрик и go-live gate критериев. (`REQ-STOR-006`, `REQ-STOR-007`, `REQ-STOR-008`) Ожидаемый результат: корректная проверка `pass/fail` с explainable причинами. Done: в `src/paper/mod.rs` добавлены pass/fail тесты `storage_metrics_paper_run_validates_pipeline_and_gate_consistency` и `storage_metrics_paper_run_exposes_gate_fail_branch_with_reasons`; `PaperStorageMetricsReport` включает `gate_failed_checks`.

## 7) Rollout
- [x] `TASK-STOR-027` Выполнить paper soak-run и зафиксировать baseline метрики в docs. (`REQ-STOR-006`, `REQ-STOR-007`, `REQ-STOR-008`) Ожидаемый результат: baseline для сравнения следующих итераций. Done: выполнен soak-run `20` прогонов `cargo run --quiet --bin paper_storage_check`, baseline зафиксирован в `docs/storage_metrics_soak_baseline.md`.
- [x] `TASK-STOR-028` Обновить статус подсистемы и readiness-checklist после завершения реализации. (`REQ-STOR-001..011`) Ожидаемый результат: спека и фактическое состояние синхронизированы. Done: `Status=done`, checklist полностью отмечен, ключевые тесты (`storage::tests`, `paper::tests`) и локальные проверки green.

## Readiness Checklist
- [x] Append-only журнал покрывает все ключевые подсистемы без потери событий.
- [x] Trade ledger и equity timeline детерминированно восстанавливаются из storage.
- [x] Paper performance/execution diagnostics метрики считаются и валидируются тестами.
- [x] Daily summary и go-live gate report формируются с explainable `pass/fail`.
- [x] Degradation/recovery storage имеют метрики, алерты и test coverage.

## Definition of Done
- Все задачи разделов `1-7` закрыты.
- Unit + integration + recovery + paper validation тесты проходят.
- Daily summary и go-live gate отчет доступны как артефакты.
- Спека и статусы задач актуализированы без расхождений с кодом.
