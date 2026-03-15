# AGENTS.md

## Режим разработки
Работаем в `spec-first` парадигме (Kiro-style):
`requirements -> design -> tasks -> implementation`.

Код пишем только после того, как подсистема прошла этапы `requirements/design/tasks` и согласована.

## Куда смотреть в первую очередь
- `/Users/admin/Desktop/trading-bot/product.md` — бизнес-контекст и рамки MVP.
- `/Users/admin/Desktop/trading-bot/tech.md` — стек, архитектура, инженерные стандарты.
- `/Users/admin/Desktop/trading-bot/implementation_priority.md` — блокеры, приоритеты, статус.
- `/Users/admin/Desktop/trading-bot/docs/strategy_prompt_log.md` — реестр гипотез и промптов по стратегии.
- `/Users/admin/Desktop/trading-bot/specs/subsystems/` — рабочие спеки подсистем.

## Структура спеков подсистем
Для каждой подсистемы создаем отдельную папку:

`/Users/admin/Desktop/trading-bot/specs/subsystems/<subsystem-name>/`

Внутри обязательно 3 файла:
- `requirements.md`
- `design.md`
- `tasks.md`

Пример: `.../specs/subsystems/risk-engine/{requirements.md,design.md,tasks.md}`.

## Правила оформления
1. `requirements.md`
- Коротко и проверяемо.
- Каждый requirement с ID: `REQ-<SUBSYSTEM>-001`.
- Для каждого requirement: цель, критерий приемки, ограничения риска/безопасности.

2. `design.md`
- Техническое решение только под утвержденные requirements.
- Явная трассировка к requirement ID.
- Описать: компоненты, потоки данных, state machine, ошибки, наблюдаемость, тест-стратегию.

3. `tasks.md`
- Только атомарные задачи (малые и выполнимые).
- Формат чекбоксов: `[ ]` / `[x]`.
- Для каждой задачи: ссылка на `REQ-*`, ожидаемый результат, критерий done.

## Процесс статусов
- Статусы спеков: `draft -> in_review -> approved`.
- Статусы задач: `todo -> in_progress -> done`.
- Без статуса `approved` у `requirements/design` реализация не начинается.

## Definition of Done (для подсистемы)
- Реализация завершена по `tasks.md`.
- Тесты добавлены и проходят (unit + интеграционные по необходимости).
- Логи/метрики добавлены в соответствии с `design.md`.
- Спека и статус задач обновлены (актуальное состояние без расхождений).
