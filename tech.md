# Tech

## Стек MVP
- Язык: `Rust` (stable).
- Async runtime: `tokio`.
- HTTP/WebSocket: `reqwest`, `tokio-tungstenite`.
- Сериализация: `serde`, `serde_json`.
- Конфиг и секреты: `dotenvy`, `.env` (dev), отдельный trading wallet с лимитированным балансом.
- Логирование: `tracing`, `tracing-subscriber`.
- Хранилище: `SQLite` (`sqlx` или `rusqlite`) для локального paper-этапа.
- Время и типы: `time`/`chrono`, `rust_decimal`.
- Ошибки: `thiserror`, `anyhow`.
- Telegram: `teloxide` (или прямой Telegram Bot API через `reqwest`).

## Архитектура (MVP)
Сервисная модульная архитектура с единым event loop и жестким risk-gate перед исполнением.

`Market Data -> Signal Engine -> Risk Engine -> Execution -> Storage/Metrics -> Telegram Notifier`

### Подсистемы
- `data`: подписки/опрос market data, референс BTC-цены, нормализация событий.
- `signal`: расчет fair value, edge и торгового решения.
- `risk`: проверка лимитов (`20% exposure`, `0.25% per trade`, `10% daily stop`), state machine.
- `execution`: taker-only исполнение, контроль fill/cancel/retry.
- `storage`: сделки, решения, рыночные срезы, метрики.
- `notifier`: отправка всех сделок + risk alerts в Telegram.

## Предлагаемая структура репозитория
```text
src/
  main.rs
  config/
  data/
  signal/
  risk/
  execution/
  storage/
  notifier/
  metrics/
  types/
docs/
  strategy_prompt_log.md
product.md
implementation_priority.md
tech.md
```

## Style Guide
- Версионирование: small, atomic commits; один логический change-set на PR.
- Код-стиль: `cargo fmt` + `clippy` без предупреждений в критичных модулях.
- Конфиг: все параметры стратегии/риска только через конфиг, без magic numbers в коде.
- Ошибки: не паниковать в runtime-пути; фатальные ошибки переводить систему в безопасное состояние (`PAUSED_MANUAL_CONFIRM`).
- Логи: structured logs с `order_id`, `market_id`, `signal_id`, `latency_ms`, `risk_state`.
- Тесты:
  - unit-тесты на risk checks и sizing;
  - интеграционные тесты на торговый цикл;
  - replay-тесты на исторических данных для регрессии стратегии.

## Фреймворки и подходы
- Архитектурный подход: event-driven + explicit state machine.
- Стратегический подход MVP: `fair-value scalping`, `taker-only`, `max hold 30s`.
- Операционный подход: `paper-first`, затем staged rollout в real-money только после прохождения KPI-gate.

## Нефункциональные требования
- Приоритет `reliability-first`: корректность риск-логики важнее минимальной задержки на этапе MVP.
- Идемпотентность ордерных действий и восстановление после рестарта процесса.
- Полная трассируемость: каждое решение и каждая сделка должны быть объяснимы по логам.
