# Storage & Metrics Requirements

Status: `approved`  
Subsystem: `storage-metrics`  
Updated: `2026-03-28`

## Scope
Подсистема `storage-metrics` централизует append-only хранение торговых событий и расчет paper-метрик для `BTC 5m` MVP. Цель: обеспечить детерминированный post-trade анализ, ежедневные отчеты качества и формальный `go-live gate`.

## Requirements

### REQ-STOR-001 Unified Append-Only Event Journal
Система должна сохранять все ключевые события trading pipeline в единый append-only журнал.

Goal:
- Получить полную трассировку `market -> signal -> risk -> execution -> outcome` без потери контекста.

Acceptance criteria:
- Для каждого события сохраняются: `event_id`, `run_id`, `subsystem`, `event_type`, `event_ts_ms`, `ingest_ts_ms`, `payload_json`.
- Журнал покрывает как минимум: signal decisions, risk decisions/transitions, execution transitions/final reports, quality signals.
- Любая запись добавляется только append-only (без update/delete существующих строк).

Risk/Safety constraints:
- Потеря события недопустима без явного error-сигнала.
- Запрещено silently перезаписывать существующие записи.

### REQ-STOR-002 Config-Driven Storage Backend & Fail-Fast Startup
Подсистема должна запускаться только с валидным storage-конфигом.

Goal:
- Управлять путями/порогами/бэкендом без изменения кода.

Acceptance criteria:
- Конфиг включает как минимум: `backend`, `root_path`, `flush_interval_ms`, `max_buffer_events`, `retention_days`.
- При невалидном конфиге подсистема не стартует.
- При валидном конфиге необходимые директории/таблицы создаются автоматически.

Risk/Safety constraints:
- Нельзя fallback-иться на временные или неявные пути хранения.
- Нельзя стартовать с отключенной валидацией retention/flush-лимитов.

### REQ-STOR-003 Idempotent Persistence & Dedup Guard
Подсистема должна быть идемпотентной при повторной доставке одних и тех же событий.

Goal:
- Исключить дубликаты в журналах и искажение метрик при retry/restart.

Acceptance criteria:
- Повторная запись того же `event_id` не создает вторую запись.
- На рестарте dedup-индекс восстанавливается из persisted состояния.
- В метриках есть счетчик `storage_dedup_hits_total`.

Risk/Safety constraints:
- Запрещено считать дубли уникальными событиями.
- Ошибка dedup-восстановления должна переводить подсистему в безопасный degraded-state.

### REQ-STOR-004 Trade Ledger Projection
Подсистема должна строить trade ledger из execution terminal reports.

Goal:
- Получить проверяемую историю сделок с PnL и cost breakdown.

Acceptance criteria:
- Для каждой закрытой сделки фиксируются: `trade_id`, `entry_ts_ms`, `exit_ts_ms`, `side`, `notional_usd`, `realized_pnl_usd`, `realized_fee_usd`, `realized_slippage_bps`.
- Для неразрешенных пар entry/exit пишется reconciliation-флаг и причина.
- Trade ledger можно восстановить полностью из append-only журнала.

Risk/Safety constraints:
- Нельзя публиковать сделку как корректную при незавершенной reconciliation.
- Нельзя скрывать fee/slippage при расчете `realized_pnl_usd`.

### REQ-STOR-005 Equity Timeline & Drawdown Tracking
Подсистема должна строить временной ряд equity и drawdown.

Goal:
- Контролировать устойчивость стратегии и соблюдение risk-рамок.

Acceptance criteria:
- Поддерживаются минимум поля: `ts_ms`, `equity_usd`, `peak_equity_usd`, `drawdown_pct`.
- Максимальная просадка (`max_drawdown_pct`) пересчитывается детерминированно на каждом обновлении equity.
- Данные доступны для daily summary и replay-аналитики.

Risk/Safety constraints:
- Нельзя обновлять equity out-of-order без явной маркировки нарушения порядка.
- Нельзя занижать drawdown из-за пропущенных точек.

### REQ-STOR-006 Paper Performance Metrics
Подсистема должна рассчитывать ключевые метрики качества стратегии в paper-режиме.

Goal:
- Формализовать качество стратегии перед go-live решением.

Acceptance criteria:
- Рассчитываются минимум: `win_rate`, `profit_factor`, `expectancy_usd`, `avg_hold_secs`, `mae_usd`, `mfe_usd`.
- Формулы расчета фиксированы в коде и покрыты unit-тестами.
- Метрики пересчитываются одинаково для live-потока и replay-режима.

Risk/Safety constraints:
- Нельзя публиковать метрики при недостаточном числе сделок без флага `insufficient_sample`.
- Нельзя смешивать выборки разных `run_id` в одном отчете.

### REQ-STOR-007 Execution Quality Diagnostics
Подсистема должна считать метрики качества исполнения для post-trade диагностики.

Goal:
- Обнаруживать деградацию исполнения (latency/slippage/retry/failure) до real-money.

Acceptance criteria:
- Рассчитываются минимум: `submit_latency_p50/p95`, `fill_latency_p50/p95`, `retry_rate`, `expired_rate`, `failed_rate`, `slippage_bps_p50/p95`.
- Метрики агрегируются по `market_id` и по `run_id`.
- Для breach порогов формируется execution-quality warning.

Risk/Safety constraints:
- Нельзя скрывать failed/expired исполнения из агрегатов.
- Нельзя считать отчет валидным при отсутствующих latency/slippage данных.

### REQ-STOR-008 Daily Summary & Go-Live Gate Report
Подсистема должна формировать ежедневный summary-отчет и pass/fail оценку `go-live gate`.

Goal:
- Перевести решение о переходе к real-money в формальный checklist.

Acceptance criteria:
- Daily summary содержит: trade count, PnL, expectancy, drawdown, execution diagnostics, critical incidents.
- Go-live gate явно возвращает `pass/fail` + список проваленных критериев.
- Отчет сохраняется как отдельный артефакт с `generated_ts_ms` и `report_version`.

Risk/Safety constraints:
- Gate не может вернуть `pass` при `insufficient_sample=true`.
- Gate не может вернуть `pass` при наличии критичных сбоев risk/execution/storage.

### REQ-STOR-009 Replay Query Interface
Подсистема должна предоставлять детерминированный интерфейс чтения данных для replay и анализа.

Goal:
- Сравнивать результаты между прогонами и делать регрессионные проверки.

Acceptance criteria:
- Поддержаны фильтры минимум по `run_id`, `subsystem`, `event_type`, `ts_range`.
- Порядок чтения детерминирован (`event_ts_ms`, затем `ingest_ts_ms`, затем `event_id`).
- Интерфейс совместим с существующими paper validation сценариями.

Risk/Safety constraints:
- Нельзя возвращать частично поврежденные записи как валидные без маркировки ошибки.
- Нельзя нарушать порядок событий при replay.

### REQ-STOR-010 Storage Degradation Signaling
Подсистема должна явно сигнализировать деградацию записи/чтения и переходить в безопасный режим.

Goal:
- Исключить silent-failure хранилища и потерю доверия к отчетам.

Acceptance criteria:
- Ведутся счетчики: `write_failures_total`, `read_failures_total`, `degraded_transitions_total`, `dropped_events_total`.
- При превышении порога ошибок подсистема переходит в `DEGRADED` и отправляет alert.
- При восстановлении стабильной записи формируется `STORAGE_RECOVERED` событие.

Risk/Safety constraints:
- Нельзя продолжать публикацию `validation_passed=true` при активном degraded-state.
- Нельзя терять причину деградации в audit trail.

### REQ-STOR-011 Retention & Archive Policy
Подсистема должна поддерживать управляемую политику retention/archive без нарушения воспроизводимости.

Goal:
- Ограничивать рост данных и при этом сохранять необходимые артефакты для проверки результатов.

Acceptance criteria:
- Retention политика задается конфигом (`retention_days`, `archive_enabled`, `archive_path`).
- Перед удалением/архивацией выполняется проверка наличия daily summary и gate-report за период.
- Все операции retention логируются с количеством затронутых записей.

Risk/Safety constraints:
- Нельзя удалять данные активного или незавершенного `run_id`.
- Нельзя выполнять destructive retention без audit-log записи.
