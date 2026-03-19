# Signal Engine Requirements

Status: `approved`  
Subsystem: `signal-engine`  
Updated: `2026-03-20`

## Scope
Подсистема вычисления торгового сигнала для `BTC 5m UP/DOWN` на основе нормализованного market-data потока и референсной BTC-цены.

## Requirements

### REQ-SIG-001 Fair Value Estimate
Система должна вычислять `p_up_fair` (оценка вероятности роста BTC на горизонте 5 минут) из потоковых признаков.

Goal:
- Получать числовую fair-value оценку в realtime для принятия решения.

Acceptance criteria:
- Для каждого decision-tick публикуется `p_up_fair` в диапазоне `[0.0, 1.0]`.
- Если входных данных недостаточно (warmup), decision помечается как `SKIP`.

Risk/Safety constraints:
- При отсутствии валидной оценки запрещено генерировать вход в рынок.

### REQ-SIG-002 Edge Threshold With Costs
Система должна учитывать издержки (`fees + slippage + spread buffer`) и торговать только при положительном edge выше порога.

Goal:
- Избежать сделок с отрицательным expectancy после издержек.

Acceptance criteria:
- Вычисляется `edge_bps = fair_price_bps - market_price_bps - cost_buffer_bps`.
- При `|edge_bps| < min_edge_bps` возвращается `SKIP`.

Risk/Safety constraints:
- Значения издержек и порогов не могут быть отрицательными.

### REQ-SIG-003 Decision Output Contract
Система должна возвращать решение только из множества `{LONG_YES, LONG_NO, SKIP}` с явной причиной и метриками.

Goal:
- Обеспечить детерминированный и аудируемый контракт для downstream.

Acceptance criteria:
- Каждое решение содержит `decision_id`, `signal_ts_ms`, `market_id`, `action`, `edge_bps`, `reason`.
- Для `SKIP` поле `reason` обязательно.

Risk/Safety constraints:
- Нельзя возвращать пустую причину для `SKIP` и невалидный `decision_id`.

### REQ-SIG-004 Market-Quality Filters
Система должна применять фильтры “не торговать” при плохом качестве рынка.

Goal:
- Снизить число ложных входов на шумном/плохом рынке.

Acceptance criteria:
- Вход блокируется при нарушении минимум одного фильтра: широкий спред, низкая ликвидность, всплеск волатильности, stale market-data.
- В решении фиксируется конкретный `skip_reason`.

Risk/Safety constraints:
- При деградации данных решение должно быть только `SKIP`.

### REQ-SIG-005 Suggested Sizing Hint
Система должна выдавать рекомендованный размер позиции (`suggested_notional_usd`) на основе confidence и лимитов сигнала.

Goal:
- Передавать в risk/execution обоснованный и ограниченный размер входа.

Acceptance criteria:
- Размер ограничен конфигом: `min_notional_usd <= suggested_notional_usd <= max_notional_usd`.
- При `SKIP` размер всегда `0`.

Risk/Safety constraints:
- Нельзя выдавать отрицательный или NaN размер.

### REQ-SIG-006 Exit Intent Support
Система должна формировать сигналы управления выходом: `take_profit`, `stop_loss`, `signal_flip`, `time_guard_hint`.

Goal:
- Обеспечить единую точку логики входа/выхода стратегии.

Acceptance criteria:
- Для активного входа доступны параметры exit-профиля.
- При смене направления edge (`signal_flip`) формируется соответствующий флаг.

Risk/Safety constraints:
- Exit-параметры не должны ослаблять hard-ограничения risk-engine.

### REQ-SIG-007 Deterministic Replay Behavior
На одинаковой последовательности normalized событий подсистема должна выдавать одинаковую последовательность решений.

Goal:
- Гарантировать воспроизводимость в replay/paper.

Acceptance criteria:
- Replay-прогон с тем же input дает идентичные `decision_id/action/reason`.
- Порядок решений соответствует порядку событий.

Risk/Safety constraints:
- Запрещены скрытые источники nondeterminism (рандом без seed, system-time без фиксации).

### REQ-SIG-008 Config-Driven Strategy Parameters
Все пороги/фильтры/буферы должны задаваться конфигом, а не быть зашиты в runtime-коде.

Goal:
- Быстро и безопасно калибровать стратегию без правки кода.

Acceptance criteria:
- При невалидном конфиге signal-engine не стартует (fail-fast).
- Любой используемый порог присутствует в `SignalConfig`.

Risk/Safety constraints:
- Конфиг обязан проходить строгую валидацию диапазонов.

### REQ-SIG-009 Signal Audit Trail
Система должна писать аудит решений и ключевых признаков.

Goal:
- Обеспечить наблюдаемость и разбор причин каждого входа/пропуска.

Acceptance criteria:
- Для каждого decision пишутся поля: `ts`, `action`, `reason`, `edge_bps`, `features_snapshot`.
- Доступен отдельный счетчик `skips_by_reason`.

Risk/Safety constraints:
- Ошибка аудита не должна silently теряться; требуется явный error/log-path.

### REQ-SIG-010 Downstream Compatibility
Выход signal-engine должен быть совместим с текущим `TradingCycle` входом и риск-гейтом.

Goal:
- Интегрировать сигналы без ломки контракта risk/trading слоя.

Acceptance criteria:
- Решения `LONG_YES/LONG_NO` маппятся в `OrderIntent`.
- При `SKIP` в `TradingCycle` не создается execution request.

Risk/Safety constraints:
- При несовместимом формате downstream-интеграция fail-fast.
