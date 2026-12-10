# Реестр ADR — GenAI Tech Copilot 
по архитекторному решению - документ [GenAI_Tech_Copilot_Solution_v1_9.pdf](DOC/GenAI_Tech_Copilot_Solution_v1_9.pdf)

Всего ADR: **28**. Обновлено: 2026-12-06. Полнота трассировки — см. [TRACEABILITY.md](DOC/TRACEABILITY.md). Аудит рисков по ADR — см. [RISK_AUDIT.md](RISK_AUDIT.md) (14 новых рисков R-27…R-40, из них 4 подняты из открытых вопросов).
Обновлённый реестр открытых вопросов (32 шт., со связями на ADR/Gate/риски) — см. [OPEN_QUESTIONS_v5.md](DOC/OPEN_QUESTIONS_v5.md).
Чек-лист для защиты перед стейкхолдерами — см. [STAKEHOLDER_CHECKLIST.md](DOC/STAKEHOLDER_CHECKLIST.md).

## Правила ведения реестра

- **Proposed** — предложено; до утверждения заказчиком и архитектурным комитетом (Приложение З) решения не считаются принятыми.
- **Accepted** — только после явного утверждения; пока таких нет.
- **Pending** — решение будет принято по триггеру (gate/замер/результат этапа 0), ADR создан как заготовка.
- **Deferred** — решение «не делать сейчас» с обязательным триггером активации.
- **Superseded** — при ревизии номер ADR сохраняется, создаётся новая ревизия со ссылкой на старую; старая получает статус Superseded (либо храним все в Git).
- Каждый ADR содержит: дату, ревизию, deciders, владельца, gates, ссылки на строки матрицы К, зависимости, триггер (для Pending/Deferred).
- В таблицах вариантов вердикт «Выбрано» означает выбор среди вариантов, а не утверждение решения.

## Реестр 

| №__ADR | Решение | Статус | Дата | Deciders | Владелец | Gates | Трассировка | Зависимости | Триггер |
|----|---|---|---|---|---|---|---|---|---|
| [ADR-001](ADL/ADR-001.md) | On-prem LLM в закрытом контуре | Proposed | 2026-12-05 | Solution Architect, Security Architect | Solution Architect | G2, G3 | T-06 | ADR-002, ADR-010, ADR-011 | — |
| [ADR-002](ADL/ADR-002.md) | Policy Evaluator — единственная граница авторизации | Proposed | 2026-12-05 | Security Architect, Solution Architect | Security Architect | G1, G3 | T-05, T-12 | ADR-001, ADR-003, ADR-004, ADR-009, ADR-010 | — |
| [ADR-003](ADL/ADR-003.md) | PostgreSQL — источник истины по ACL | Proposed | 2026-12-05 | Solution Architect, Data Owner | Solution Architect | G1, G3 | T-05 | ADR-002, ADR-004, ADR-009 | — |
| [ADR-004](ADL/ADR-004.md) | Qdrant — только поисковый индекс | Proposed | 2026-12-05 | Solution Architect, Platform Owner | Solution Architect | G2, G3 | T-06, T-16 | ADR-002, ADR-003, ADR-005 | — |
| [ADR-005](ADL/ADR-005.md) | Гибридный поиск dense + BM25 с RRF | Proposed | 2026-12-05 | ML Lead, Solution Architect | ML Lead | G1 | T-11 | ADR-002, ADR-004, ADR-014 | — |
| [ADR-006](ADL/ADR-006.md) | Модульный монолит Copilot Backend | Proposed | 2026-12-05 | Solution Architect, Backend Lead | Solution Architect | G3 | — (структурное решение, прямого T нет) | ADR-001, ADR-002, ADR-007, ADR-013 | — |
| [ADR-007](ADL/ADR-007.md) | История диалогов — append-only без LangGraph checkpoint | Proposed | 2026-12-05 | Solution Architect, Backend Lead | Solution Architect | G3 | — (разд. 15.5, прямого T нет) | ADR-003, ADR-006, ADR-008 | — |
| [ADR-008](ADL/ADR-008.md) | Evidence manifest — обязательный для каждого ответа | Proposed | 2026-12-05 | Solution Architect, ML Lead | Solution Architect | G1, G3 | T-10 | ADR-002, ADR-007, ADR-012, ADR-026 | — |
| [ADR-009](ADL/ADR-009.md) | Суррогатные метки вместо реальных имён | Proposed | 2026-12-05 | Security Architect, Data Owner | Security Architect | G1, G3 | T-05 | ADR-002, ADR-003, ADR-004 | — |
| [ADR-010](ADL/ADR-010.md) | Fail-closed деградация | Proposed | 2026-12-05 | Solution Architect, Security Architect | Solution Architect | G1, G3 | T-13 | ADR-001, ADR-002, ADR-004, ADR-027 | — |
| [ADR-011](ADL/ADR-011.md) | Поэтапный rollout через gates G0–G5 | Proposed | 2026-12-05 | Product Owner, Delivery PM, Solution Architect | Product Owner | G0–G5 | T-20 | ADR-001, ADR-012 | — |
| [ADR-012](ADL/ADR-012.md) | Golden Set как основа оценки качества | Proposed | 2026-12-05 | Evaluation Owner, ML Lead | Evaluation Owner | G0, G1, G3 | T-08, T-24 | ADR-005, ADR-008, ADR-011, ADR-026 | — |
| [ADR-013](ADL/ADR-013.md) | LLM Gateway: абстракция моделей, очередь, лимиты, DLP, deadline | Proposed | 2026-12-06 | Solution Architect, Backend Lead, Security Architect (на согласовании) | Solution Architect | G1, G2, G3 | T-14, T-17 | ADR-001, ADR-002, ADR-006, ADR-010 | — |
| [ADR-014](ADL/ADR-014.md) | Выбор лексического backend (BM25/sparse) | Pending | 2026-12-06 | ML Lead, Solution Architect (решение после baseline) | ML Lead | G1 | T-11 | ADR-004, ADR-005 | — |
| [ADR-015](ADL/ADR-015.md) | Матрица энкодер ↔ реранкер ↔ размерность Qdrant | Pending | 2026-12-06 | ML Lead, Solution Architect | ML Lead | G1, G3 | T-21 | ADR-004, ADR-005, ADR-016 | — |
| [ADR-016](ADL/ADR-016.md) | Реранкеры (специализированные) | Deferred | 2026-12-06 | ML Lead | ML Lead | G1, G3 | T-11, T-21 | ADR-004, ADR-005, ADR-015 | — |
| [ADR-017](ADL/ADR-017.md) | Graph RAG | Deferred | 2026-12-06 | ML Lead, Solution Architect | ML Lead | G3, G4 | T-11, T-21 | ADR-004, ADR-005 | — |
| [ADR-018](ADL/ADR-018.md) | Семантический кэш | Deferred | 2026-12-06 | Solution Architect, ML Lead | Solution Architect | G3 | T-11, T-17 | ADR-002, ADR-004, ADR-010 | — |
| [ADR-019](ADL/ADR-019.md) | Кэш ответов (exact-response) | Deferred | 2026-12-06 | Solution Architect | Solution Architect | G3 | T-11, T-17 | ADR-002, ADR-010 | — |
| [ADR-020](ADL/ADR-020.md) | Выбор RAG-фреймворка / реализации конвейера | Pending | 2026-12-06 | Solution Architect, Backend Lead | Solution Architect | G1, G3 | T-22 | ADR-005, ADR-006 | — |
| [ADR-021](ADL/ADR-021.md) | DR-стратегия индекса (Qdrant + PostgreSQL) | Proposed | 2026-12-06 | Platform Owner, Solution Architect | Platform Owner | G3, G4 | T-16 | ADR-003, ADR-004, ADR-010 | — |
| [ADR-022](ADL/ADR-022.md) | Выбор LLM и инференс-движка | Pending | 2026-12-06 | ML Lead, Solution Architect, Platform Owner | ML Lead | G2 | T-06, T-18 | ADR-001, ADR-013 | — |
| [ADR-023](ADL/ADR-023.md) | Модель угроз и классификация ПДн | Proposed | 2026-12-06 | Security Architect, ИБ / ответственный за ПДн | Security Architect | G0, G1, G3 | T-04 | ADR-001, ADR-009, ADR-028 | Этап 0.3 (G0) |
| [ADR-024](ADL/ADR-024.md) | Схема прав источников (Confluence, трекер, Oracle/Git) | Pending | 2026-12-06 | Security Architect, Data Owners, владельцы источников | Security Architect | G0, G1, G3 | T-05 | ADR-002, ADR-003, ADR-009 | Результаты этапа 0.1 (аудит источников и прав) |
| [ADR-025](ADL/ADR-025.md) | SLO отзыва доступа по типам событий | Pending | 2026-12-06 | Security, Platform Owner, Product Owner | Security Architect | G3 | T-09 | ADR-002, ADR-003, ADR-027 | Согласование значений с Security; тест в MVP (G3) |
| [ADR-026](ADR-026.md) | Честный отказ и обработка неопределённости | Proposed | 2026-12-06 | ML Lead, Evaluation Owner, Product Owner | ML Lead | G1, G3 | T-10, T-24 | ADR-008, ADR-012 | — |
| [ADR-027](ADL/ADR-027.md) | Ревокация доступа во время стриминга | Proposed | 2026-12-06 | Security Architect, Backend Lead | Security Architect | G3 | T-13 | ADR-002, ADR-010, ADR-025 | — |
| [ADR-028](ADL/ADR-028.md) | Безопасность коллекции CODE (EXECUTE IMMEDIATE, embedded-строки) | Proposed | 2026-12-06 | Security Architect, ML Lead | Security Architect | G1, G3 | T-15 | ADR-023, ADR-002 | — |
