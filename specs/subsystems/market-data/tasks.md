# Market Data Tasks

Status: `in_progress`  
Subsystem: `market-data`  
Updated: `2026-03-15`

## 0) Spec Stage
- [x] `TASK-MDATA-001` Создать `requirements.md` c ID и acceptance criteria. (`REQ-MDATA-001..010`)
- [x] `TASK-MDATA-002` Создать `design.md` c трассировкой требований. (`REQ-MDATA-001..010`)
- [x] `TASK-MDATA-003` Провести ревью спеки и перевести в `approved`.

## 1) Core Data Pipeline
- [x] `TASK-MDATA-004` Реализовать `MarketDataConfig` + strict validation. (`REQ-MDATA-008`)
- [x] `TASK-MDATA-005` Реализовать `MarketCatalogService` с фильтром `BTC 5m`. (`REQ-MDATA-001`)
- [x] `TASK-MDATA-006` Реализовать `PolymarketStreamClient` (live ingestion + reconnect). (`REQ-MDATA-002`)
- [ ] `TASK-MDATA-007` Реализовать `ReferencePriceClient` для BTC feed. (`REQ-MDATA-003`)
- [ ] `TASK-MDATA-008` Реализовать `EventNormalizer` и `NormalizedEvent`. (`REQ-MDATA-004`)
- [ ] `TASK-MDATA-009` Реализовать `SequenceAssigner` и timestamp annotation. (`REQ-MDATA-005`)

## 2) Data Quality & Safety
- [ ] `TASK-MDATA-010` Реализовать `DataQualityMonitor` (stale/recovered). (`REQ-MDATA-006`)
- [ ] `TASK-MDATA-011` Реализовать health-state и quality events в downstream. (`REQ-MDATA-009`)

## 3) Storage & Replay
- [ ] `TASK-MDATA-012` Добавить append-only запись raw/normalized/quality в storage. (`REQ-MDATA-007`)
- [ ] `TASK-MDATA-013` Реализовать `ReplayReader` с тем же интерфейсом, что live stream. (`REQ-MDATA-010`)

## 4) Integration
- [ ] `TASK-MDATA-014` Интегрировать normalised stream в trading-cycle вход. (`REQ-MDATA-004`, `REQ-MDATA-009`)
- [ ] `TASK-MDATA-015` Интегрировать quality events с risk-gate блокировкой новых входов. (`REQ-MDATA-006`, `REQ-MDATA-009`)

## 5) Tests
- [ ] `TASK-MDATA-016` Unit-тесты фильтра рынков и нормализации. (`REQ-MDATA-001`, `REQ-MDATA-004`)
- [ ] `TASK-MDATA-017` Unit-тесты staleness/recovery. (`REQ-MDATA-006`)
- [ ] `TASK-MDATA-018` Интеграционный тест reconnect после обрыва. (`REQ-MDATA-002`)
- [ ] `TASK-MDATA-019` Интеграционный тест live->storage->replay совместимости. (`REQ-MDATA-007`, `REQ-MDATA-010`)
- [ ] `TASK-MDATA-020` Интеграционный тест quality event -> trade blocking. (`REQ-MDATA-009`)

## 6) Rollout
- [ ] `TASK-MDATA-021` Прогон paper ingestion (без real orders) и валидация метрик качества потока.
- [ ] `TASK-MDATA-022` Обновить статус подсистемы и чеклист готовности.

## Definition of Done
- Stable live ingestion для `BTC 5m` + reference BTC price.
- Доступны raw + normalized + quality записи для replay.
- При деградации потока новые входы блокируются через downstream risk/trading интеграцию.
- Тесты (unit + integration ключевых сценариев) проходят стабильно.
