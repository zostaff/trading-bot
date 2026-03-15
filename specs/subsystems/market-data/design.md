# Market Data Design

Status: `approved`  
Subsystem: `market-data`  
Updated: `2026-03-15`

## 1. Design Goals
- Надежно и непрерывно доставлять данные для стратегии и risk-gates.
- Давать единый внутренний формат событий независимо от источника.
- Быть пригодным для replay/paper в том же интерфейсе, что и live.

Не цель MVP:
- Мульти-asset/multi-exchange оптимизация.
- Сложные распределенные очереди (Kafka/Redpanda) на старте.

## 2. Traceability (Requirements -> Design)

| Requirement | Реализация |
|---|---|
| REQ-MDATA-001 | `MarketCatalogService` + фильтр `BTC 5m` |
| REQ-MDATA-002 | `PolymarketStreamClient` + reconnect supervisor |
| REQ-MDATA-003 | `ReferencePriceClient` (BTC feed adapter) |
| REQ-MDATA-004 | `EventNormalizer` + `NormalizedEvent` |
| REQ-MDATA-005 | `SequenceAssigner` + timestamp annotator |
| REQ-MDATA-006 | `DataQualityMonitor` (`STALE_FEED`, `FEED_RECOVERED`) |
| REQ-MDATA-007 | `RawWriter` + `NormalizedWriter` |
| REQ-MDATA-008 | `MarketDataConfigLoader` + strict validation |
| REQ-MDATA-009 | `HealthState` + quality events -> trading/risk |
| REQ-MDATA-010 | `ReplayReader` implementing same `MarketEventStream` trait |

## 3. Components

- `MarketCatalogService`
  - Подтягивает список рынков и оставляет активные `BTC 5m`.
- `PolymarketStreamClient`
  - Live-подписка на события выбранных рынков.
- `ReferencePriceClient`
  - Поток референсной BTC-цены.
- `EventNormalizer`
  - Приводит raw payload к `NormalizedEvent`.
- `SequenceAssigner`
  - Назначает `ingest_seq` по источнику.
- `DataQualityMonitor`
  - Отслеживает staleness/gaps и эмитит quality-сигналы.
- `StorageWriter`
  - Append-only запись raw + normalized.
- `ReplayReader`
  - Читает normalized из хранилища и воспроизводит как live stream.

## 4. Data Model (Rust-level)

```rust
enum FeedSource {
    Polymarket,
    BtcReference,
    Replay,
}

enum MarketEventKind {
    OrderBook,
    Trade,
    MidPrice,
    ReferencePrice,
    QualitySignal,
}

struct NormalizedEvent {
    source: FeedSource,
    kind: MarketEventKind,
    market_id: Option<String>,
    symbol: Option<String>,      // e.g. BTCUSDT
    event_ts_ms: i64,
    ingest_ts_ms: i64,
    ingest_seq: u64,
    payload_json: String,
}

enum QualitySignal {
    StaleFeed { source: FeedSource, stale_for_ms: u64 },
    FeedRecovered { source: FeedSource },
}
```

## 5. Runtime Flow

1. `MarketCatalogService` формирует набор активных `BTC 5m` рынков.
2. `PolymarketStreamClient` и `ReferencePriceClient` запускаются параллельно.
3. Raw-события идут в `EventNormalizer` + `SequenceAssigner`.
4. `DataQualityMonitor` отслеживает lag/staleness и эмитит quality-события.
5. `StorageWriter` сохраняет:
   - raw stream,
   - normalized events,
   - quality signals.
6. Нормализованный поток публикуется в торговый цикл.
7. В replay-режиме тот же consumer получает события из `ReplayReader`.

## 6. Health Model

Состояния источника:
- `HEALTHY`
- `DEGRADED` (временная потеря/редкие события)
- `UNHEALTHY` (stale > hard threshold)

Правило интеграции:
- При `UNHEALTHY` подсистема шлет quality event в trading/risk слой.
- Trading/risk слой обязан блокировать новые входы до recovery (уточним в следующей спеке интеграции).

## 7. Storage Plan (MVP)

- `raw_events`:
  - `id`, `source`, `received_at_ms`, `raw_payload`
- `normalized_events`:
  - `id`, `source`, `kind`, `market_id`, `symbol`, `event_ts_ms`, `ingest_ts_ms`, `ingest_seq`, `payload_json`
- `quality_events`:
  - `id`, `source`, `signal_type`, `signal_ts_ms`, `details_json`

## 8. Failure Handling

- Ошибка stream-подключения -> экспоненциальный reconnect + лог.
- Длительный stale -> quality event + сигнал в trading/risk.
- Ошибка записи в storage -> retry; при длительном сбое перевод источника в `DEGRADED`.

## 9. Test Strategy

- Unit:
  - фильтрация `BTC 5m` рынков,
  - нормализация raw -> normalized,
  - staleness detection.
- Integration:
  - reconnect сценарий после обрыва,
  - live -> storage -> replay совместимость,
  - quality signals влияют на consumer-поток.
- Replay:
  - deterministic прогон одинакового набора событий дает одинаковую последовательность решений downstream.
