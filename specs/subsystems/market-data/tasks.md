# Market Data Tasks

Status: `done`  
Subsystem: `market-data`  
Updated: `2026-03-20`

## 0) Spec Stage
- [x] `TASK-MDATA-001` Создать `requirements.md` c ID и acceptance criteria. (`REQ-MDATA-001..010`)
- [x] `TASK-MDATA-002` Создать `design.md` c трассировкой требований. (`REQ-MDATA-001..010`)
- [x] `TASK-MDATA-003` Провести ревью спеки и перевести в `approved`.

## 1) Core Data Pipeline
- [x] `TASK-MDATA-004` Реализовать `MarketDataConfig` + strict validation. (`REQ-MDATA-008`)
- [x] `TASK-MDATA-005` Реализовать `MarketCatalogService` с фильтром `BTC 5m`. (`REQ-MDATA-001`)
- [x] `TASK-MDATA-006` Реализовать `PolymarketStreamClient` (live ingestion + reconnect). (`REQ-MDATA-002`)
- [x] `TASK-MDATA-023` Усилить reconnect/backoff guard в `PolymarketStreamClient` и валидации конфига (bounded conversion `u64->i64`, strict URL parse). (`REQ-MDATA-002`, `REQ-MDATA-008`) Результат: некорректные URL/границы backoff отсекаются fail-fast. Done: edge-case тесты и `cargo test` зеленый.
- [x] `TASK-MDATA-024` Добавить явный сигнал разрыва при `update_subscriptions` на активном соединении. (`REQ-MDATA-002`, `REQ-MDATA-009`) Результат: downstream видит причину data gap при смене подписок. Done: unit-тест проверяет `ConnectionLost` с причиной `subscription_update`.
- [x] `TASK-MDATA-007` Реализовать `ReferencePriceClient` для BTC feed. (`REQ-MDATA-003`)
- [x] `TASK-MDATA-008` Реализовать `EventNormalizer` и `NormalizedEvent`. (`REQ-MDATA-004`)
- [x] `TASK-MDATA-009` Реализовать `SequenceAssigner` и timestamp annotation. (`REQ-MDATA-005`)

## 2) Data Quality & Safety
- [x] `TASK-MDATA-010` Реализовать `DataQualityMonitor` (stale/recovered). (`REQ-MDATA-006`) Результат: per-source мониторинг `STALE_FEED`/`FEED_RECOVERED` + health-state (`bootstrapping/healthy/degraded/unhealthy`). Done: добавлен `DataQualityMonitor` и проверки переходов состояния.
- [x] `TASK-MDATA-011` Реализовать health-state и quality events в downstream. (`REQ-MDATA-009`) Результат: `TradingCycle` принимает `market-data` health updates и quality signals, хранит downstream журнал quality events и текущее health состояние источников.

## 3) Storage & Replay
- [x] `TASK-MDATA-012` Добавить append-only запись raw/normalized/quality в storage. (`REQ-MDATA-007`) Результат: добавлен `StorageWriter` (JSONL append-only) для `raw`, `normalized`, `quality` с автосозданием директорий и unit-тестами на запись.
- [x] `TASK-MDATA-013` Реализовать `ReplayReader` с тем же интерфейсом, что live stream. (`REQ-MDATA-010`) Результат: добавлен `MarketEventStream` trait и `ReplayReader` для чтения `normalized` JSONL в том же `poll_next` интерфейсе + тесты на порядок replay и ошибки парсинга.

## 4) Integration
- [x] `TASK-MDATA-014` Интегрировать normalised stream в trading-cycle вход. (`REQ-MDATA-004`, `REQ-MDATA-009`) Результат: `TradingCycle::ingest_market_stream` принимает `MarketEventStream`, направляет non-quality `NormalizedEvent` в pending-буфер и применяет quality-события к health/risk-gate.
- [x] `TASK-MDATA-015` Интегрировать quality events с risk-gate блокировкой новых входов. (`REQ-MDATA-006`, `REQ-MDATA-009`) Результат: при `FeedHealthState::Unhealthy` включается внешний risk-guard с reject по `ExternalGuardBlocked`; после recovery входы автоматически разблокируются.

## 5) Tests
- [x] `TASK-MDATA-016` Unit-тесты фильтра рынков и нормализации. (`REQ-MDATA-001`, `REQ-MDATA-004`)
- [x] `TASK-MDATA-017` Unit-тесты staleness/recovery. (`REQ-MDATA-006`) Результат: покрыты stale threshold crossing, recovery после нового события и независимость источников.
- [x] `TASK-MDATA-018` Интеграционный тест reconnect после обрыва. (`REQ-MDATA-002`) Результат: добавлен `integration_polymarket_reconnect_pipeline_preserves_stream_after_disconnect` с проверкой reconnect-сигналов и непрерывной записи нормализованных событий после восстановления.
- [x] `TASK-MDATA-025` Unit-тесты reconnect edge-cases: overflow guard и signaling при смене подписок. (`REQ-MDATA-002`, `REQ-MDATA-008`, `REQ-MDATA-009`) Результат: покрыты failure-сценарии без regressions. Done: добавлены тесты на валидацию и `update_subscriptions`.
- [x] `TASK-MDATA-019` Интеграционный тест live->storage->replay совместимости. (`REQ-MDATA-007`, `REQ-MDATA-010`) Результат: добавлен round-trip тест `integration_live_storage_replay_roundtrip_preserves_normalized_order` для пайплайна normalizer -> storage -> replay reader с проверкой порядка и payload.
- [x] `TASK-MDATA-020` Интеграционный тест quality event -> trade blocking. (`REQ-MDATA-009`) Результат: добавлены тесты `trading_cycle` на блокировку входа при `Unhealthy`, корректный `FeedRecovered` recovery и multi-source gate поведение.

## 6) Rollout
- [x] `TASK-MDATA-021` Прогон paper ingestion (без real orders) и валидация метрик качества потока. Результат: добавлен `run_market_data_paper_validation` и тест `market_data_paper_run_validates_quality_metrics` с проверкой stale/recovered, risk-gate block/recovery и replay-forwarded метрик.
- [x] `TASK-MDATA-022` Обновить статус подсистемы и чеклист готовности. Результат: статус подсистемы переведен в `done`, readiness-checklist синхронизирован с фактическим покрытием.

## Readiness Checklist
- [x] Ingestion/reconnect поведение проверено unit + integration тестами (`Polymarket` и `Reference` потоки).
- [x] Append-only storage для raw/normalized/quality реализован и проверен.
- [x] Replay (`MarketEventStream`) совместим с тем же downstream входом `TradingCycle`.
- [x] Quality events интегрированы в risk-gate с блокировкой новых входов до recovery.
- [x] Paper ingestion валидация метрик качества добавлена и проходит.

## Definition of Done
- Stable live ingestion для `BTC 5m` + reference BTC price.
- Доступны raw + normalized + quality записи для replay.
- При деградации потока новые входы блокируются через downstream risk/trading интеграцию.
- Тесты (unit + integration ключевых сценариев) проходят стабильно.
