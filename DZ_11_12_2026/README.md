## ДЗ "Проектирование Data Pipelines и интеграционных шлюзов"

- 🎯 Домашнее задание [Постановка](Домашнее_задание.md)
- 🧩 Решение:
     - Краткое описание архитектуры [тут](TechnoMart_architecture_summary.pdf)
     - Архитектурная диаграмма С4 [тут](diagrams/ws6.dsl)
- 📄 Проект [Рекомендательная система компании "Техномарт"](architectural_solution_v9.pdf)

### Ключевые решения

| Область | Решение |
|---|---|
| Приём данных | Клики, просмотры, корзина, поиск идут потоком через API Gateway в Kafka; каталог ERP раз в сутки, заказы 1С каждые 15 минут, чеки T+1 через Airbyte |
| Хранение | Lakehouse S3 + Iceberg: Bronze, Silver, Gold; ClickHouse для аналитики |
| Качество | DQ-гейты: на входе в Bronze, после очистки перед Silver, перед Gold; брак уходит в DLQ |
| Фичи | Feast задаёт определения и PIT join, вычисляет Spark; горячие фичи идут в Redis только через Feast push |
| Векторы | Qdrant: ежедневный инкремент и полная пересборка с атомарным переключением alias |
| Эксперименты | Сплит по хэшу user_id + experiment_id; SRM в ходе эксперимента (первые 48 часов, затем ежедневно); автоматический откат |
| ПДн (152-ФЗ) | Обезличивание всех источников до Bronze, ключ в Vault; удаление по отзыву согласия через `gdpr_deletion_job` |
| Выдача | Воронка 500 → 350 → топ-100 → 20, цель p95 менее 200 мс, fallback из Response Cache |
| Надёжность | DR-площадка в РФ: асинхронная репликация, RPO до 15 минут (не 0); RTO задаётся планом DR |
| Доступы | Keycloak: роли и сервисные токены (Client Credentials), секреты в Vault |

#### End - to - end


```mermaid
flowchart TD
    subgraph SRC["Источники"]
        SITE["Web / Mobile TechnoMart<br/>клики, просмотры, корзина, поиск"]
        ERP["ERP / Bitrix<br/>каталог 50 000+ SKU"]
        ONEC["1С<br/>онлайн-заказы, ПДн"]
        POS["POS / Loyalty<br/>офлайн-чеки, ПДн карты"]
    end

    SITE -->|HTTPS| GW["API Gateway<br/>токен, rate limit, валидация схемы"]
    GW -->|"события; невалидные уходят в топик dlq"| KAFKA["Kafka<br/>events.raw, purchases, dlq<br/>retention 7 дней"]
    KAFKA -->|"топик dlq"| DLQH["DLQ Handler<br/>алерт, повторная обработка"]

    ERP -->|"XML, раз в сутки"| AB["Airbyte / CDC"]
    ONEC -->|"CDC, каждые 15 минут"| AB
    POS -->|"batch, T+1"| AB

    KAFKA -->|"чтение"| PSEUDO["Pseudonymization Service<br/>HMAC-токенизация идентификаторов"]
    AB --> PSEUDO
    PSEUDO --> GI["Входной DQ-гейт<br/>схема, обязательные поля"]
    GI -->|"прошли"| BRONZE["Bronze<br/>S3 + Apache Iceberg"]
    GI -->|"брак"| KAFKA

    KAFKA --> SPARKST["Spark Streaming<br/>горячие фичи, окно 1 минута"]
    SPARKST -->|"Feast push"| REDISHOT["Redis<br/>горячие фичи"]

    BRONZE -->|"очистка и DQ-гейт"| SILVER["Silver"]
    SILVER -->|"витрины и датасеты"| GOLD["Gold"]

    GOLD --> FEAST["Feast<br/>offline / online"]
    SILVER --> EMB["Embedding Job<br/>векторы товаров"]
    EMB --> QDR["Qdrant<br/>Vector DB"]
    GOLD --> CH["ClickHouse<br/>парные покупки, популярное"]
```


### MLFlow

```mermaid
flowchart TD
    subgraph ML["ML-контур"]
        TRAIN["Training<br/>PIT join, temporal split"]
        MLFLOW["MLflow + DVC<br/>реестр моделей и датасетов"]
        STORE["Model Artifact Store<br/>S3, веса моделей"]
        EXP["Experiment Service<br/>A/B и feature flags"]
    end

    TRAIN -->|"offline-гейт пройден: регистрация"| MLFLOW
    TRAIN -->|"загрузка весов"| STORE
    MLFLOW -->|"версия модели"| EXP

    subgraph SERVING["Онлайн-выдача"]
        RECO["Recommender Service<br/>воронка 500 → 350 → топ-100 → 20"]
        RANK["Ranker"]
        CACHE["Response Cache<br/>Redis: stale-while-revalidate"]
    end

    MLFLOW -->|"метаданные: версия"| RANK
    STORE -->|"веса нужной версии"| RANK
    EXP -->|"вариант A/B"| RECO
    RECO --> RANK
    RECO <-->|"сохраняет удачную выдачу,<br/>читает при сбое"| CACHE
    SITE2["Сайт / приложение"] --> RECO
```

#### Медальонная архитектура хранения



```mermaid
flowchart TD
    RAW["Обезличенные сырые данные<br/>события, заказы, чеки, каталог"] --> IN["Входной DQ-гейт<br/>схема, обязательные поля, формат"]
    IN -->|"прошли"| BRONZE["Bronze — S3 + Iceberg<br/>неизменяемая история,<br/>replay и time travel"]
    IN -->|"брак"| DLQ["Kafka: топик dlq + алерт<br/>DLQ Handler"]

    BRONZE --> CLEAN["Очистка, Spark Batch:<br/>дедупликация по event_id,<br/>фильтр ботов, сессии,<br/>нормализация каталога"]
    CLEAN --> MAIN["Основной DQ-гейт<br/>NULL, остаточные дубли,<br/>freshness, целостность SKU"]
    MAIN -->|"прошли"| SILVER["Silver — S3 + Iceberg<br/>очищенные данные"]
    MAIN -->|"брак"| DLQ

    SILVER --> AGG["Агрегаты 7/30 дней,<br/>user-item таблицы,<br/>обучающие датасеты"]
    AGG --> SG["Гейт витрин<br/>распределения, объёмы, PSI"]
    SG -->|"прошли"| GOLD["Gold — S3 + Iceberg<br/>витрины для Feast, ML, ClickHouse"]
    SG -->|"брак"| DLQ

    DLQ -.->|"повтор после исправления:<br/>входной брак"| IN
    DLQ -.->|"повтор: брак очистки"| CLEAN
    DLQ -.->|"повтор: брак витрин"| AGG
```

#### Единый источник определения фичей

```mermaid
flowchart TD
    subgraph BATCH["Пакетный путь"]
        GOLD["Gold, Spark Batch"] -->|"вычисление фичей"| OFF["Offline Store<br/>S3 Parquet"]
        OFF --> PIT["Training:<br/>point-in-time join<br/>+ temporal split"]
    end

    subgraph STREAM["Потоковый путь"]
        SPARKST["Spark Streaming,<br/>горячие фичи, окно 1 минута"] -->|"Feast push,<br/>единственный путь в Redis"| REDIS["Online Store: Redis"]
    end

    subgraph DEFS["Единые определения фичей"]
        FV["Feast feature views:<br/>user_features, item_features, session_features"]
    end

    FV --> OFF
    FV --> REDIS

    OFF --> MAT["Feast materialize,<br/>DAG features_nightly"] --> REDIS

    REDIS -->|"онлайн-фичи"| RECO["Recommender Service"]
    PIT -->|"обучающая выборка"| TRAIN["Обучение модели,<br/>MLflow"]
    TRAIN -->|"модель через MLflow<br/>и Model Artifact Store"| RECO

    subgraph GUARD["Контроль дрейфа"]
        PSI["PSI-проверка фичей,<br/>DAG features_nightly"]
    end
    OFF --> PSI
```

#### A/B тестирование


```mermaid
flowchart TD
    REQ["Запрос рекомендаций"] --> ROUTER["Request Router"]
    ROUTER -->|"user_id + experiment_id"| ASSIGN["Variant Assigner<br/>детерминированный хэш,<br/>доля трафика"]
    ASSIGN -->|"override, закрепление,<br/>кэш конфигурации"| REDIS["Redis<br/>не обязателен: без него<br/>сплит работает по хэшу"]
    ASSIGN -->|"control / treatment"| RANK["Ranker"]
    RANK --> RES["Выдача пользователю"]
    ROUTER --> ELOG["Exposure Logger<br/>experiment_id, variant,<br/>позиции и scores"]
    ELOG --> KAFKA["Kafka: exposure log"]

    KAFKA --> SRM["SRM Checker<br/>хи-квадрат, p < 0.01<br/>первые 48 ч, далее ежедневно"]
    PROM["Prometheus<br/>p95, error rate, CTR, конверсия"] --> GUARD["Guardrail Monitor"]
    SRM -->|"нарушение"| RB["Rollback Controller<br/>возврат control или пауза,<br/>причина в журнале"]
    GUARD -->|"регрессия"| RB
    RB -->|"отключает treatment"| ASSIGN
```

#### Контур поставки (GitOps) и DR


```mermaid
flowchart TD
    PE["Platform Engineer"] -->|"merge request"| GIT["Git: platform-gitops<br/>Helm-чарты, values dev / stage / prod, DAG, код"]
    GIT -->|"webhook"| CI["CI<br/>lint, unit, DQ-тесты, тест импорта DAG"]
    CI --> REG["Container Registry<br/>образы хранятся в РФ"]
    CI -->|"обновляет тег образа"| GIT
    ARG["Argo CD<br/>app-of-apps, sync waves, selfHeal, prune"] -->|"читает желаемое состояние;<br/>откат через revert в Git"| GIT
    ARG --> OPS["Kubernetes Operators<br/>Strimzi, Spark Operator, ClickHouse"]
    ARG -->|"dev → stage → prod,<br/>проверка здоровья"| PLAT["Recommendation Data Platform"]

    PLAT -->|"S3 + Iceberg, Kafka,<br/>артефакты моделей"| DRSITE
    subgraph DR["DR-площадка, РФ"]
        DRSITE["Реплики данных<br/>асинхронно, RPO до 15 минут"]
        REBUILD["Qdrant и кэши:<br/>пересборка из реплики Silver<br/>после failover"]
        DRSITE -->|"после failover"| REBUILD
    end
```

#### Инференс


```mermaid
sequenceDiagram
    autonumber
    participant U as Покупатель
    participant G as API Gateway
    participant KC as Keycloak
    participant R as Recommender
    participant E as Experiment Service
    participant F as Feast Online
    participant Q as Qdrant
    participant C as ClickHouse
    participant D as Redis
    participant K as Kafka

    U->>G: запрос рекомендаций
    G->>KC: проверка токена и роли
    G->>R: запрос и контекст
    R->>E: вариант A/B
    E-->>R: control или treatment
    R->>F: онлайн-фичи пользователя
    R->>Q: поиск ANN, топ-200, похожие товары
    R->>C: совместные покупки, популярное
    Note over R: объединение кандидатов — около 500
    R->>D: suppression купленного, наличие
    Note over R: бизнес-фильтры — около 350
    R->>R: Ranker — топ-100, Re-ranker — 20
    Note over R: при ошибке или таймауте — fallback из Response Cache
    R-->>G: 20 товаров, цель p95 менее 200 мс
    G-->>U: рекомендации
    R->>K: exposure log для SRM и обучения
```

#### Архитектура по слоям


```mermaid
flowchart TD
    subgraph L1["1. Приём и интеграция"]
        GW["API Gateway"]
        KAFKA["Kafka"]
        AB["Airbyte / CDC"]
    end
    subgraph L2["2. Обезличивание ПДн"]
        PSEUDO["Pseudonymization Service"]
        REID["De-identification Service"]
    end
    subgraph L3["3. Оркестрация"]
        AF["Airflow: 9 DAG"]
    end
    subgraph L4["4. Обработка и качество"]
        SPS["Spark Streaming"]
        SPB["Spark Batch"]
        DQ["DQ Gates, Great Expectations"]
    end
    subgraph L5["5. Хранение, Lakehouse"]
        BR["Bronze"]
        SI["Silver"]
        GO["Gold"]
        CH["ClickHouse"]
    end
    subgraph L6["6. Фичи и ML"]
        FE["Feast, Offline / Online Store"]
        EM["Embedding Job"]
        QD["Qdrant"]
        TR["Training, MLflow"]
        MS["Model Artifact Store"]
    end
    subgraph L7["7. Serving и эксперименты"]
        RS["Recommender Service"]
        EX["Experiment Service"]
        RC["Response Cache, Redis"]
    end
    subgraph L8["8. Наблюдаемость и governance"]
        PROM["Prometheus, Grafana, Alertmanager"]
        DH["DataHub, OpenLineage"]
        VA["Vault, Keycloak"]
    end

    L1 --> L2
    L2 --> L4
    L3 -.->|"запускает задачи"| L4
    L4 --> L5
    L5 --> L6
    L6 --> L7
    L4 --> L8
    L7 --> L8
```

### Обезличивание

```mermaid
flowchart TD
    subgraph PDN["Обезличивание до записи в Bronze"]
        SRC["События сайта, заказы 1С,<br/>чеки POS"] --> PSEUDO["Pseudonymization Service<br/>HMAC-токенизация"]
        VAULT["Vault:<br/>ключ HMAC и соль, ротация"] --> PSEUDO
        PSEUDO --> GI["Входной DQ-гейт"]
        GI --> BRONZE["Bronze:<br/>в Lake только псевдонимы"]
    end

    subgraph DEL["Право на удаление"]
        REQ["Запрос субъекта,<br/>отзыв согласия"] -->|"согласует Data Steward"| REID["De-identification Service:<br/>псевдоним по роли Keycloak,<br/>журнал аудита"]
        VAULT --> REID
        REID --> DAG["DAG gdpr_deletion_job"]
        DAG --> EJ["Erasure Job, Spark Batch"]
        EJ --> DEL1["DELETE в Bronze, Silver, Gold"]
        DEL1 --> DEL2["Переписывание файлов,<br/>expire_snapshots,<br/>remove_orphan_files"]
        DEL2 --> DEL3["Очистка Offline Store,<br/>Redis, ClickHouse"]
        DEL3 --> AUD["Отчёт в аудит;<br/>DR получает удаление<br/>репликацией"]
    end
```

### Допущения

- Числа (объёмы, пороги, окна, TTL, RPO, воронка) являются ориентирами учебного кейса.
- RPO Lake до 15 минут, RTO задаётся планом DR и в проекте не фиксируется.
- События в Kafka содержат идентификатор пользователя до обезличивания: хранение ограничено retention 7 дней.
