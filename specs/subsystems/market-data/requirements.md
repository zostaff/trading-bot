# Market Data Requirements

Status: `approved`  
Subsystem: `market-data`  
Updated: `2026-03-15`

## Scope
Подсистема сбора и нормализации рыночных данных для `BTC 5m UP/DOWN` на Polymarket и референсной цены BTC.

## Requirements

### REQ-MDATA-001 Market Discovery (BTC 5m Only)
Система должна обнаруживать и поддерживать список активных рынков `BTC 5m UP/DOWN` для подписки.

Acceptance criteria:
- Из всего каталога выбираются только активные `BTC 5m` рынки.
- Изменения статуса рынка (open/closed) обновляют подписки без рестарта процесса.

### REQ-MDATA-002 Polymarket Stream Ingestion
Система должна получать market data Polymarket (стакан/сделки или эквивалентные события API) в near real-time.

Acceptance criteria:
- Для активных рынков поступают потоковые события.
- При временном обрыве соединения поток восстанавливается автоматически.

### REQ-MDATA-003 Reference BTC Price Feed
Система должна получать референсную цену BTC из внешнего источника (для fair-value расчетов).

Acceptance criteria:
- Поток референсной цены идет независимо от Polymarket-потока.
- События референсной цены доступны в едином нормализованном формате.

### REQ-MDATA-004 Normalized Event Schema
Все входящие данные должны приводиться к единому внутреннему формату событий.

Acceptance criteria:
- Каждое событие содержит `source`, `market_id/symbol`, `event_ts`, `ingest_ts`, `payload`.
- Формат единый для Polymarket и reference-price потоков.

### REQ-MDATA-005 Time & Ordering Metadata
Система должна проставлять метаданные времени и порядка доставки.

Acceptance criteria:
- Для каждого события хранится `event_ts_ms` и `ingest_ts_ms`.
- Для каждого источника есть монотонный `ingest_seq`.

### REQ-MDATA-006 Data Quality Guards
Система должна выявлять деградацию потока (stale/gap/anomaly) и сигнализировать об этом.

Acceptance criteria:
- При отсутствии новых событий дольше порога формируется `STALE_FEED` сигнал.
- При восстановлении потока формируется `FEED_RECOVERED` сигнал.

### REQ-MDATA-007 Storage for Raw + Normalized Data
Система должна сохранять и сырые, и нормализованные события для replay/backtest.

Acceptance criteria:
- Есть отдельные хранилища/таблицы для raw и normalized.
- События сохраняются append-only.

### REQ-MDATA-008 Config-Driven Integration
Эндпоинты, фильтры рынков и пороги quality-check должны задаваться конфигом.

Acceptance criteria:
- При невалидном конфиге подсистема не стартует.
- Изменение конфигов не требует изменения кода.

### REQ-MDATA-009 Graceful Degradation
При сбоях источников система должна переходить в безопасный режим вместо silent-failure.

Acceptance criteria:
- Ошибки потоков логируются с reason и источником.
- При критичной деградации отправляется событие для risk/trading слоя (чтобы не открывать новые сделки на плохих данных).

### REQ-MDATA-010 Replay Support
Система должна уметь воспроизводить записанные данные для paper/research прогонов.

Acceptance criteria:
- Есть режим чтения из хранилища с сохранением порядка событий.
- Replay-поток совместим с тем же интерфейсом, что и live-поток.
