# Execution Engine Requirements

Status: `approved`  
Subsystem: `execution-engine`  
Updated: `2026-03-26`

## Scope
Подсистема исполнения ордеров для MVP-бота на `BTC 5m` в режиме `taker-only` и `paper-first`, принимающая `OrderIntent` после risk-gate и завершающая их подтвержденными execution-результатами.

## Requirements

### REQ-EXEC-001 Taker-Only Order Placement
Система должна отправлять входы/выходы только как `taker`-исполнение.

Goal:
- Исключить maker-поведение и зависание пассивных ордеров вне модели MVP.

Acceptance criteria:
- Каждый order request строится как marketable taker (или эквивалент IOC/FOK механики площадки).
- Если обеспечить taker-only невозможно, intent отклоняется с reason code `TAKER_ONLY_NOT_POSSIBLE`.
- В аудит пишется признак `taker_only=true` для каждого отправленного ордера.

Risk/Safety constraints:
- Запрещено выставлять resting maker-ордера.
- Запрещено “молча” менять режим исполнения без явной ошибки.

### REQ-EXEC-002 Execution Intent Contract Validation
Система должна валидировать входной контракт execution-intent до отправки на площадку.

Goal:
- Гарантировать детерминированный и безопасный вход в execution-слой.

Acceptance criteria:
- Для обработки обязательны поля: `intent_id`, `market_id`, `signal_id`, `notional_usd`, `created_ts_ms`, `deadline_ts_ms`.
- Невалидный intent переводится в `REJECTED` с reason code `INVALID_INTENT`.
- Для `SKIP`-решений signal-engine не создается execution-intent.

Risk/Safety constraints:
- Нельзя подставлять значения по умолчанию для отсутствующих критичных полей.
- Нельзя отправлять intent с `notional_usd <= 0`.

### REQ-EXEC-003 Idempotent Submission & Deduplication
Система должна быть идемпотентной по `intent_id` и защищенной от повторной отправки.

Goal:
- Исключить двойные входы из-за retry/дубликатов событий/рестартов.

Acceptance criteria:
- Повторная обработка того же `intent_id` не приводит к созданию второго активного ордера.
- В каждый вызов venue API передается стабильный idempotency key.
- Для `intent_id` хранится финальный статус, доступный после рестарта.

Risk/Safety constraints:
- Сетевые retry не должны увеличивать открытую экспозицию сверх исходного intent.
- Гонки между параллельными воркерами не должны создавать дубликаты.

### REQ-EXEC-004 Fill Lifecycle State Tracking
Система должна отслеживать полный lifecycle исполнения до терминального статуса.

Goal:
- Обеспечить прозрачность и управляемость каждого ордерного действия.

Acceptance criteria:
- Поддерживаются состояния: `RECEIVED`, `SUBMITTED`, `ACKED`, `PARTIALLY_FILLED`, `FILLED`, `CANCEL_REQUESTED`, `CANCELED`, `REJECTED`, `EXPIRED`, `FAILED`.
- Для каждого перехода сохраняются `ts`, `from`, `to`, `trigger`, `attempt`.
- Для каждого intent существует ровно один терминальный статус.

Risk/Safety constraints:
- Запрещены неявные переходы между состояниями.
- Неизвестный ответ площадки переводится в безопасный `FAILED` + alert.

### REQ-EXEC-005 Timeout, Cancel, Retry Policy (Bounded)
Система должна ограниченно ретраить исполнение при задержках/частичном исполнении.

Goal:
- Сохранять шанс исполнения, не раздувая риск и не зависая в бесконечных ретраях.

Acceptance criteria:
- При превышении `ack_timeout_ms` или `fill_timeout_ms` инициируется cancel-flow.
- Повторные попытки ограничены `max_submit_retries`.
- После исчерпания попыток intent завершается как `FAILED_RETRY_EXHAUSTED`.

Risk/Safety constraints:
- Retry не может увеличивать `notional_usd` выше исходного значения.
- Бесконечные retry запрещены.

### REQ-EXEC-006 Slippage & Cost Guard
Система должна проверять границы проскальзывания и учитывать стоимость исполнения.

Goal:
- Не исполнять сделки с ожидаемо плохой ценой после `fees + slippage`.

Acceptance criteria:
- До отправки вычисляется допустимая price boundary из `max_slippage_bps` и fee-buffer.
- При нарушении границы intent отклоняется с reason code `SLIPPAGE_GUARD_BLOCKED`.
- В execution-report пишутся `estimated_cost_bps`, `realized_slippage_bps`, `realized_fee_usd`.

Risk/Safety constraints:
- Нельзя отправлять ордер при нарушенном slippage-guard.
- Нельзя скрывать фактические издержки в отчете.

### REQ-EXEC-007 Intent Freshness & Latency Guard
Система должна блокировать устаревшие intent и измерять критичные задержки исполнения.

Goal:
- Сохранить актуальность решения в горизонте скальпинга `<=30s`.

Acceptance criteria:
- Если `now_ts_ms > deadline_ts_ms`, intent завершается как `EXPIRED` без отправки ордера.
- Для каждого intent измеряются минимум: `submit_latency_ms`, `ack_latency_ms`, `fill_latency_ms`.
- При превышении latency-threshold генерируется alert/метрика деградации.

Risk/Safety constraints:
- Просроченный intent нельзя отправлять “на всякий случай”.
- Превышения latency не должны проходить без observability-сигнала.

### REQ-EXEC-008 Exit Intent Priority & Safety
Система должна обрабатывать exit-intent (risk/signal) с приоритетом над новыми входами.

Goal:
- Быстро снижать риск и корректно закрывать позиции при стоп/flip/time-guard событиях.

Acceptance criteria:
- Поддерживаются exit-trigger типы: `TIME_STOP_30S`, `RISK_STOP`, `SIGNAL_FLIP`.
- Очередь exit-intent обслуживается приоритетно перед entry-intent.
- При критическом сбое exit после исчерпания retry отправляется сигнал в risk-layer для блокировки новых входов.

Risk/Safety constraints:
- Нельзя продолжать открывать новые позиции при неразрешенном критическом exit-сбое.
- Нельзя терять trigger-причину выхода.

### REQ-EXEC-009 Recovery & Reconciliation After Restart
Система должна восстанавливать execution-state после рестарта процесса.

Goal:
- Избежать orphaned-ордеров и недетерминированного поведения после падений.

Acceptance criteria:
- На старте выполняется reconciliation открытых ордеров/позиций между storage и venue.
- До завершения reconciliation новые entry-intent не отправляются.
- По результату reconciliation пишется audit summary с числом `resolved/failed`.

Risk/Safety constraints:
- Если reconciliation не завершен корректно, система должна перейти в безопасную паузу.
- Нельзя игнорировать неизвестные in-flight ордера.

### REQ-EXEC-010 Full Auditability & Metrics
Система должна обеспечивать полную трассируемость execution-решений и попыток.

Goal:
- Сделать каждое исполнение объяснимым для paper-анализов и post-mortem.

Acceptance criteria:
- Для каждого intent сохраняются: идентификаторы, status transitions, attempt history, venue response, latency, costs.
- Доступны метрики: `execution_requests_total{status}`, `execution_retries_total`, `execution_latency_ms`, `execution_slippage_bps`.
- Ошибка записи аудита не silent: выполняется bounded retry и выставляется error metric.

Risk/Safety constraints:
- Потеря аудита критична и должна иметь явный сигнал деградации.
- Нельзя считать intent успешно завершенным без записи финального execution-report.

### REQ-EXEC-011 Config-Driven Backend & Fail-Fast Startup
Все execution-параметры и выбор backend должны задаваться конфигом с fail-fast валидацией.

Goal:
- Управлять execution-поведением без правки кода и безопасно разделять `paper`/`live`.

Acceptance criteria:
- Конфиг включает: `backend`, `timeouts`, `retry`, `slippage`, `fee_model`, `taker_only`.
- При невалидном конфиге execution-engine не стартует.
- В режиме `paper` отсутствуют реальные вызовы торгового API.

Risk/Safety constraints:
- Автопереключение backend без явного конфига запрещено.
- Режим `live` не может стартовать с неполным/невалидным risk-связанным конфигом.
