/*
 * TechnoMart: Data Pipeline и рекомендательная система (C4, Structurizr DSL)
 *
 * Состав модели:
 *   1. Контекст: люди и внешние системы вокруг платформы (включая DR-площадку).
 *   2. Контейнеры: Kafka, Spark, Lakehouse, Feast, Redis, Qdrant, контур обезличивания и др.
 *   3. Компоненты: API Gateway, Airflow, Spark, Embedding Job, Experiment Service, Training, DQ Gates, Feast, Recommender.
 *   4. Контур поставки (GitOps).
 *   5. Динамические виды: онлайн-запрос, инкремент и пересборка векторов, путь изменения до production.
 *
 * Развёртывание (деплой) в модель не входит.
 *
 * Правила:
 *   - Текст после # и внутри блока комментария не попадает на диаграмму; описания в кавычках попадают.
 *   - Каждая связь описана ОДИН раз, на уровне компонентов. Связи между контейнерами
 *     строятся автоматически (!impliedRelationships). Не добавляйте их вручную
 *     между контейнерами, если связь уже описана на уровне компонентов.
 *   - Повторяющиеся числа и тексты вынесены в константы ниже: меняйте их только там.
 *   - Числа, TTL, окна и размерности векторов — ориентиры учебного кейса.
 */
workspace "TechnoMart: Data Pipeline и рекомендации" "Приём событий, ELT, Feature Store, Vector DB, воронка инференса, A/B-тесты, оркестрация, обезличивание ПДн, DR и GitOps" {

    !identifiers flat
    !impliedRelationships true

    # ---------------------------------------------------------------------
    # Константы: единственное место для повторяющихся значений
    # ---------------------------------------------------------------------
    !const FUNNEL        "около 500 → 350 → топ-100 → 20"
    !const CAND_MERGED   "около 500"
    !const CAND_FILTERED "около 350"
    !const CAND_RANKED   "топ-100"
    !const CAND_FINAL    "20"
    !const P95           "p95 менее 200 мс"
    !const ALIAS         "products_current"
    !const WATERMARK     "30 минут"
    !const SESSION_GAP   "30 минут"
    !const HOT_WINDOW    "1 минута"
    !const OWNER_DE      "Data Engineering"
    !const OWNER_ML      "ML Engineering"
    !const ZONE_RF       "РФ"
    !const RPO_LAKE      "до 15 минут (репликация между ЦОД асинхронна)"
    !const SRM_RULE      "первая проверка в первые 48 часов после запуска, далее ежедневно; критерий хи-квадрат, порог p < 0.01; при срабатывании эксперимент приостанавливается, анализ результатов блокируется"

    model {

        # =====================================================================
        # 1. ЛЮДИ
        # =====================================================================
        customer    = person "Покупатель" "Просматривает товары, кладёт в корзину, покупает и видит персональные рекомендации"
        ds          = person "Data Scientist / ML Engineer" "Готовит датасеты, обучает модели, анализирует A/B-эксперименты"
        de          = person "Data Engineer" "Пишет и сопровождает DAG Airflow, Spark-задачи и DQ-проверки, разбирает инциденты данных"
        steward     = person "Data Steward" "Отвечает за каталог данных, владельцев датасетов, политики качества и доступа, согласует запросы на деобезличивание"
        sre         = person "SRE / On-call" "Следит за SLA и алертами, реагирует на инциденты, проводит DR-учения"
        platformEng = person "Platform Engineer" "Поддерживает Helm-чарты, GitOps-репозиторий, операторы Kubernetes и окружения dev/stage/prod"

        # =====================================================================
        # 2. ВНЕШНИЕ СИСТЕМЫ
        # =====================================================================
        erp    = softwareSystem "ERP / Bitrix" "Каталог 50 000+ SKU: цены, остатки, атрибуты. Выгрузка XML раз в сутки" "External"
        onec   = softwareSystem "1С" "Онлайн-заказы и статусы. Синхронизация каждые 15 минут (CDC или микробатч). Содержит ПДн клиента" "External"
        pos    = softwareSystem "POS / Loyalty" "Офлайн-чеки 150 магазинов по карте лояльности, задержка до суток (T+1). Содержит ПДн (номер карты)" "External"
        site   = softwareSystem "Web / Mobile TechnoMart" "Сайт и приложение. JS-трекер отправляет клики, просмотры, корзину и поиск" "External"

        # DR-площадка: реплики хранятся в РФ (152-ФЗ). RPO не равен 0: репликация объектных хранилищ асинхронна.
        drSite = softwareSystem "DR-площадка (РФ)" "Резервный ЦОД в РФ. Асинхронная репликация Lake (S3 + метаданные Iceberg) и Kafka. RPO Lake ${RPO_LAKE}. Qdrant и кэши не реплицируются: восстанавливаются пересборкой из Silver. RTO задаётся планом DR" "External"

        # =====================================================================
        # 3. ОСНОВНАЯ СИСТЕМА
        # =====================================================================
        platform = softwareSystem "Recommendation Data Platform" "ELT-платформа, Feature Store, Vector DB, serving рекомендаций, A/B-эксперименты и контур обезличивания ПДн" {

            # ---------------- 3.1 Приём и интеграция ----------------
            group "Приём и интеграция" {

                gw = container "API Gateway" "Единая точка входа: авторизация, rate limit, валидация событий, маршрутизация запросов рекомендаций" "Kong / NGINX" {
                    authPlugin      = component "Auth Plugin" "Проверяет токен и роль запроса" "Kong plugin"
                    rateLimit       = component "Rate Limiter" "Ограничивает частоту запросов по клиенту и источнику" "Kong plugin"
                    schemaValidator = component "Schema Validator" "Проверяет события по схеме из Schema Registry, невалидные отправляет в DLQ" "Kong plugin"
                    routeMapper     = component "Route Mapper" "Разделяет путь событий (в Kafka) и путь запросов рекомендаций (в Recommender)" "Kong routes"
                }

                kafka = container "Kafka" "Шина событий: топики events.raw, purchases, dlq. Буфер пиков (порядка 60 млн событий в сутки), replay, retention 7 дней. В events.raw ещё есть идентификаторы пользователя: обезличивание выполняется при чтении" "Apache Kafka (Strimzi)" "Queue" {
                    properties {
                        "Владелец" "${OWNER_DE}"
                        "Класс данных" "События с идентификатором пользователя (хранение ограничено retention)"
                        "Зона хранения" "${ZONE_RF}"
                    }
                }

                schemaReg = container "Schema Registry" "Контракты событий (Avro/Protobuf) и версии схем, проверка обратной совместимости" "Avro / Protobuf"
                iam       = container "Identity & RBAC" "Аутентификация и роли: токены для API Gateway, права команд на датасеты, роль деобезличивания и сервисные токены (OAuth2 Client Credentials) для межсервисного взаимодействия Airflow, Recommender и Feast. Секреты клиентов и ключи подписи хранятся в Vault" "Keycloak"

                airbyte   = container "Airbyte / CDC" "Коннекторы для ERP (XML), 1С (CDC, 15 минут) и офлайн-чеков. Передаёт данные на обезличивание, затем в Bronze" "Airbyte, CDC"
            }

            # ---------------- 3.2 Контур обезличивания ПДн ----------------
            group "Контур обезличивания ПДн" {

                # Единая точка обезличивания для ВСЕХ источников: события сайта, заказы 1С, чеки POS.
                pseudo = container "Pseudonymization Service" "Единая точка обезличивания: HMAC-токенизация user_id, номера карты лояльности и идентификатора клиента 1С. Ключ и соль берёт из Vault. Применяется ко всем источникам до записи в Bronze: в Lake попадают только псевдонимы" "Spark / Python library" {
                    properties {
                        "Владелец" "${OWNER_DE}"
                        "Класс данных" "Обработка ПДн (152-ФЗ)"
                        "Зона хранения" "${ZONE_RF}"
                    }
                }

                # Обратного хранилища ПДн нет: псевдоним вычисляется повторно из известного идентификатора.
                reid = container "De-identification Service" "Ограниченный по ролям сервис: по известному идентификатору субъекта вычисляет псевдоним для запросов субъекта и удаления данных. Доступ только по роли из Keycloak, все обращения пишутся в журнал аудита, запросы согласует Data Steward" "Python API"
            }

            # ---------------- 3.3 Оркестрация ----------------
            group "Оркестрация" {

                airflow = container "Airflow" "Оркестратор batch и ML-задач: расписание, зависимости через Datasets, повторы, backfill, SLA. Задачи запускаются в отдельных pod (KubernetesExecutor)" "Apache Airflow" {
                    dagCatalog  = component "catalog_daily" "02:00. ERP XML -> обезличивание/проверка на входе -> Bronze -> очистка -> проверка -> Silver -> Gold. Цель: до 04:00" "DAG"
                    dagEmbInc   = component "embeddings_incremental" "Ежедневно после catalog_daily. Только SKU с новым хешем контента: эмбеддинги и upsert в текущую коллекцию, снятые с продажи удаляются по фильтру. Цель: до 05:30" "DAG"
                    dagEmbFull  = component "embeddings_full_rebuild" "По требованию или раз в неделю. Все SKU -> новая коллекция -> проверка -> смена alias ${ALIAS} -> отложенное удаление старой коллекции" "DAG"
                    dagFeat     = component "features_nightly" "Старт по Dataset Gold. Агрегаты 7/30 дней -> Feast materialize -> проверка PSI. Цель: до 05:00" "DAG"
                    dagOrders   = component "orders_15min" "Каждые 15 минут. CDC 1С -> обезличивание -> Bronze -> purchased_items -> инвалидация кэша. Задержка менее 20 минут" "DAG"
                    dagReceipts = component "offline_receipts_daily" "05:00. Чеки T+1 -> обезличивание -> дедупликация -> пересчёт поздних партиций -> purchased_items. Цель: до 07:00" "DAG"
                    dagTrain    = component "training_weekly" "Воскресенье 01:00. Датасет с PIT join -> обучение -> offline-гейт -> регистрация в MLflow -> запуск эксперимента" "DAG"
                    dagChecks   = component "experiment_checks_daily" "09:00 ежедневно и в первые 48 часов после запуска. SRM-проверка и guardrails по активным экспериментам, приостановка при нарушении" "DAG"
                    dagDeletion = component "gdpr_deletion_job" "По запросу (отзыв согласия, запрос субъекта) и контрольный прогон раз в сутки. Псевдоним субъекта от De-identification Service -> удаление в Bronze/Silver/Gold -> Offline Store, Redis, ClickHouse -> физическая очистка -> отчёт в аудит. Срок исполнения задаётся требованиями 152-ФЗ" "DAG"

                }
            }

            # ---------------- 3.4 Обработка и качество ----------------
            group "Обработка и качество" {

                sparkStream = container "Spark Structured Streaming" "Читает события из Kafka, передаёт их на обезличивание, считает горячие фичи в окне ${HOT_WINDOW}" "Spark on K8s" {
                    streamReader = component "Stream Reader" "Читает топик events.raw, checkpoint в S3, watermark ${WATERMARK} для опоздавших событий" "Structured Streaming"
                    hotFeatures  = component "Hot Feature Builder" "Считает свежие фичи в окнах ${HOT_WINDOW} и передаёт их в Feast push (путь в Redis единственный: через Feast)" "Spark"
                }

                sparkBatch = container "Spark Batch" "Строит Silver и Gold. Базовая очистка и дедупликация выполняются ДО слоя Silver, запись в Silver только после DQ-гейта. Работает на spot-узлах" "Spark on K8s, spot" {
                    dedup       = component "Deduplicator" "Удаляет дубликаты СОБЫТИЙ по event_id через MERGE, повторный запуск не создаёт дублей" "Spark SQL"
                    botFilter   = component "Bot Filter" "Фильтрует ботов по user-agent и правилам частоты запросов" "Spark"
                    sessionizer = component "Sessionizer" "Собирает события в сессии, окно неактивности ${SESSION_GAP}" "Spark"
                    catalogNorm = component "Catalog Normalizer" "Склеивает дубли товаров из разных источников, приводит категории, обогащает атрибутами" "Spark"
                    aggregator  = component "Aggregator" "Агрегаты за 7 и 30 дней, таблицы user-item, сессионные витрины" "Spark"
                    eraser      = component "Erasure Job" "Удаляет строки субъекта по псевдониму в Bronze, Silver и Gold, затем физически очищает хранилище: DELETE -> переписывание затронутых файлов (rewrite_data_files) -> expire_snapshots -> remove_orphan_files. Удаляет ключи в Offline Store, Redis и ClickHouse. Удаление на DR-площадке выполняется репликацией после очистки" "Spark / Iceberg procedures"

                }

                dlqHandler = container "DLQ Handler" "Читает брак из DLQ, группирует причины, поднимает алерт при росте и запускает повторную обработку после исправления" "Python"

                dq = container "DQ Gates" "Проверки между слоями. Входной гейт: схема и обязательные поля перед Bronze. Основной гейт: после очистки и дедупликации, перед Silver. При провале пайплайн останавливается, записи уходят в DLQ" "Great Expectations" {
                    gateIngest = component "Gate Ingest to Bronze" "Лёгкая проверка на входе в Bronze: схема, обязательные поля, формат, размер записи" "Great Expectations"
                    gateBS     = component "Gate Bronze to Silver" "Выполняется ПОСЛЕ дедупликации, фильтра ботов и сессионизации: схема, NULL, остаточные дубликаты, freshness, ссылочная целостность SKU" "Great Expectations"
                    gateSG     = component "Gate Silver to Gold" "Проверки витрин: распределения, объёмы, PSI ключевых признаков" "Great Expectations"
                    dlqRouter  = component "Bad Record Router" "Направляет непрошедшие записи в DLQ с причиной, останавливает зависимые DAG" "Python"
                }
            }

            # ---------------- 3.5 Хранилище ----------------
            group "Хранилище данных" {

                bronze = container "Bronze" "Обезличенные сырые данные без изменений. Неизменяемая история для replay и воспроизводимости, time travel" "S3 + Apache Iceberg" "Database" {
                    properties {
                        "Владелец" "${OWNER_DE}"
                        "Класс данных" "Обезличенные сырые данные"
                        "Зона хранения" "${ZONE_RF}"
                    }
                }
                silver = container "Silver" "Очищенные данные: без дублей и ботов, с сессиями и нормализованным каталогом" "S3 + Apache Iceberg" "Database" {
                    properties {
                        "Владелец" "${OWNER_DE}"
                        "Класс данных" "Обезличенные очищенные данные"
                        "Зона хранения" "${ZONE_RF}"
                    }
                }
                gold = container "Gold" "Витрины: сессионные агрегаты, user-item, товарные атрибуты, обучающие датасеты" "S3 + Apache Iceberg" "Database" {
                    properties {
                        "Владелец" "${OWNER_DE}"
                        "Класс данных" "Обезличенные витрины"
                        "Зона хранения" "${ZONE_RF}"
                    }
                }
                ch = container "ClickHouse" "Аналитические витрины: популярное по категориям, co-purchase, отчёты" "ClickHouse" "Database" {
                    properties {
                        "Владелец" "${OWNER_DE}"
                        "Класс данных" "Агрегаты без персональных данных"
                    }
                }
            }

            # ---------------- 3.6 Фичи и векторы ----------------
            group "Фичи и векторы" {

                feast = container "Feast" "Определения фичей (feature views), point-in-time join, публикация и выдача. Сам фичи не вычисляет: вычисления делает Spark" "Feast Feature Store" {
                    fvUser       = component "user_features" "Feature view пользователя: агрегаты 7/30 дней, категории интереса. Источник: Gold" "Feast feature view"
                    fvItem       = component "item_features" "Feature view товара: цена, популярность, остатки, атрибуты. Источник: Gold" "Feast feature view"
                    fvSession    = component "session_features" "Горячие фичи сессии: последние просмотры, корзина. Источник: Spark Streaming (единственный путь горячих фичей в Redis)" "Feast push"
                    materializer = component "Materializer" "Переносит свежие значения из offline в online, запускается DAG features_nightly" "Feast materialize"
                    onlineServer = component "Online Feature Server" "Отдаёт онлайн-фичи Recommender Service" "Feast serving"
                }

                offline = container "Offline Store" "Исторические значения фичей для обучения и point-in-time join" "S3 Parquet" "Database"

                redis = container "Online Store" "Горячие фичи пользователя, suppression купленного, закреплённые назначения и override экспериментов. Чтение менее 5 мс, TTL 24 часа. Восстанавливаемый: при потере наполняется из Feast и DAG" "Redis" "Database" {
                    properties {
                        "Владелец" "${OWNER_ML}"
                        "Класс данных" "Псевдонимизированные фичи пользователя"
                    }
                }

                embed = container "Embedding Job" "Считает векторы товаров (768-1024 измерений). Режим 1: инкремент по хешу изменений SKU. Режим 2: полная пересборка при смене модели. Версия модели и content_hash пишутся в payload" "Python, encoder-модель" {
                    changeDetector    = component "Change Detector" "Сравнивает content_hash SKU в Silver с hash в payload Qdrant, выбирает новые и изменённые товары, находит снятые с продажи" "Spark / Python"
                    encoder           = component "Encoder" "Строит эмбеддинг товара из названия, описания и атрибутов" "encoder-модель"
                    writer            = component "Qdrant Writer" "Батчевый upsert векторов, удаление по фильтру, wait=true для подтверждения записи" "qdrant-client"
                    payloadSync       = component "Payload Sync" "Обновляет цену, наличие и категорию через set_payload, не трогая вектор" "qdrant-client"
                    collectionBuilder = component "Collection Builder" "Создаёт новую коллекцию products_vN и заливает все SKU при смене модели или расхождении с каталогом" "qdrant-client"
                    validator         = component "Rebuild Validator" "Сверяет число точек с активными SKU в Silver, прогоняет smoke-запросы и выборочное качество поиска" "Python"
                    aliasSwitcher     = component "Alias Switcher" "Атомарно переключает alias ${ALIAS} на новую коллекцию, старую хранит для отката до закрытия окна" "qdrant-client"
                }

                qdrant = container "Qdrant" "Векторный индекс HNSW и payload-фильтры. Не реплицируется на DR: восстанавливается пересборкой из Silver" "Qdrant Vector DB" "Database" {
                    properties {
                        "Владелец" "${OWNER_ML}"
                        "Класс данных" "Векторы товаров, без персональных данных"
                    }
                }
            }

            # ---------------- 3.7 ML и эксперименты ----------------
            group "ML и эксперименты" {

                train = container "Training" "Собирает датасет с point-in-time join, обучает ranking и two-tower модели, temporal split (обучение до даты T, оценка после)" "Spark / Python" {
                    datasetBuilder = component "Dataset Builder" "Собирает датасет через PIT join и temporal split, версию фиксирует DVC" "Spark / Feast"
                    trainer        = component "Trainer" "Обучает ranking и two-tower модели" "Python"
                    evaluator      = component "Offline Evaluator" "Считает метрики на отложенном периоде и сравнивает с моделью в проде: offline-гейт" "Python"
                    registrar      = component "Model Registrar" "Регистрирует модель и датасет в MLflow,, если она прошла A/B , ставит статус staging" "MLflow client"
                }

                mlflow     = container "MLflow + DVC" "Реестр моделей и версий датасетов: staging, canary, production, archived" "MLflow, DVC"
                modelStore = container "Model Artifact Store" "Веса моделей и артефакты MLflow: версии, чек-суммы. Ranker скачивает отсюда веса нужной версии при старте и при смене версии" "S3 (Object Storage)" "Database" {
                    properties {
                        "Владелец" "${OWNER_ML}"
                        "Класс данных" "Веса моделей, без персональных данных"
                        "Зона хранения" "${ZONE_RF}"
                    }
                }


                exp = container "Experiment Service" "A/B-тесты и feature flags: детерминированное назначение варианта, контроль SRM в ходе эксперимента, guardrails, автоматический откат" "Unleash / custom" {
                    assigner = component "Variant Assigner" "Основной механизм: детерминированный хэш user_id + experiment_id и доля трафика. Redis используется только для override, закрепления назначения при смене доли трафика и кэша конфигурации; при недоступности Redis сплит продолжает работать по хэшу" "Feature flags"
                    srm      = component "SRM Checker" "Читает exposure log и сравнивает фактическое деление трафика с планом: ${SRM_RULE}. До запуска выполняется только A/A-проверка назначения" "Python"
                    guard    = component "Guardrail Monitor" "Следит за p95, error rate, CTR и конверсией: нарушение запускает откат" "Python"
                    rollback = component "Rollback Controller" "Отключает treatment и возвращает control либо приостанавливает эксперимент, пишет причину в журнал" "Python"
                }
            }

            

            # ---------------- 3.8 Выдача рекомендаций ----------------
            group "Выдача рекомендаций" {

                reco = container "Recommender Service" "Воронка: retrieval -> фильтры -> ranking -> re-ranking (${FUNNEL}). Целевая задержка ${P95}, при сбое работает fallback" "Python / Go" {
                    router      = component "Request Router" "Принимает запрос, управляет таймаутами и circuit breaker, держит бюджет задержки по стадиям" "Python / Go"
                    profile     = component "User Profile Builder" "Собирает фичи пользователя из Feast и контекст сессии: последние просмотры, корзина" "Python"
                    annGen      = component "ANN Generator" "Поиск по вектору пользователя в Qdrant, топ-200 кандидатов" "Qdrant client"
                    similarGen  = component "Similar Items Generator" "Товары, похожие на просмотренные (item-to-item)" "Qdrant client"
                    coGen       = component "Co-purchase Generator" "Товары, которые часто покупают вместе с товарами из корзины." "ClickHouse client"
                    popGen      = component "Popular Generator" "Популярное и тренды по категории и контексту, защита от холодного старта" "ClickHouse client"
                    merger      = component "Candidate Merger" "Объединяет и дедуплицирует кандидатов из всех источников: ${CAND_MERGED}" "Python"
                    filters     = component "Business Filters" "Убирает недоступные, купленные и уже показанные товары, стоп-листы, ограничения региона: ${CAND_MERGED} -> ${CAND_FILTERED}" "Python"
                    ranker      = component "Ranker" "Оценивает кандидатов моделью (control или treatment): вероятность клика и покупки. ${CAND_FILTERED} -> ${CAND_RANKED}" "Model runtime"
                    reranker    = component "Re-ranker" "Собирает финальную страницу: разнообразие (MMR, квоты категорий), бизнес-правила, доля новых товаров. ${CAND_RANKED} -> ${CAND_FINAL}" "Python"
                    fallback    = component "Fallback Handler" "Резервные ответы при ошибках: популярное, кэш последней выдачи, холодный старт" "Python"
                    exposureLog = component "Exposure Logger" "Асинхронно пишет в Kafka: experiment_id, variant, позиции и scores показанных товаров" "Kafka producer"
                }

                respCache = container "Response Cache" "Последняя успешная выдача по пользователю, TTL 1 час плюс grace-период. Используется Fallback Handler при ошибке или таймауте. Защита от cache stampede: stale-while-revalidate (устаревшая запись отдаётся в grace-период, обновляется в фоне), блокировка single-flight на ключ (SET NX EX), чтобы пересчёт запускал один запрос, случайный разброс (jitter) TTL. Отдельный namespace, физически может быть общим кластером Redis с Online Store" "Redis" "Database"

            }

            # ---------------- 3.9 Наблюдаемость ----------------
            group "Наблюдаемость" {
                prom    = container "Prometheus" "Метрики сервисов, Kafka, Spark, Redis, Qdrant. Латентность по стадиям воронки, SLO" "Prometheus"
                grafana = container "Grafana" "Дашборды: SLA, PSI и дрейф фичей, SRM экспериментов, состояние DAG" "Grafana"
                alerts  = container "Alertmanager" "Маршрутизация алертов дежурным: p95, error rate, провал DQ, SRM, PSI, SLA miss" "Alertmanager"
                logs    = container "Loki / ELK" "Централизованные логи сервисов, DQ-проверок, задач Airflow и журнал аудита деобезличивания" "Loki"
                otel    = container "OpenTelemetry Collector" "Сбор трейсов запросов для поиска узких мест по стадиям" "OpenTelemetry"
            }

            # ---------------- 3.10 Governance ----------------
            group "Governance и безопасность" {
                datahub = container "DataHub" "Каталог данных: датасеты, владельцы, зоны Lake, фичи Feast, мастер-данные SKU" "DataHub"
                lineage = container "OpenLineage" "Lineage: источник -> Kafka -> Silver -> фича Feast -> датасет обучения" "OpenLineage / Marquez"
                vault   = container "Vault" "Секреты и ключи: ключ и соль обезличивания (с ротацией), учётные данные источников, секреты сервисов" "HashiCorp Vault"
            }
        }

        # =====================================================================
        # 4. КОНТУР ПОСТАВКИ (GitOps)
        # =====================================================================
        delivery = softwareSystem "Delivery Platform (GitOps)" "CI, реестр образов, Argo CD и операторы Kubernetes: путь изменения от коммита до production" {
            git         = container "Git: platform-gitops" "Единственный источник правды: Helm-чарты, values для dev/stage/prod, DAG, код сервисов" "Git"
            ci          = container "CI" "Проверки: lint, unit, DQ-тесты, тест импорта DAG; сборка и сканирование образов" "CI runner"
            imgRegistry = container "Container Registry" "Образы Spark, Airflow, Recommender и других сервисов, хранится в РФ" "Registry"
            argocd      = container "Argo CD" "App-of-apps, sync waves, health-check, selfHeal, prune, откат через Git" "Argo CD"
            operators   = container "Kubernetes Operators" "Strimzi для Kafka, Spark Operator, оператор ClickHouse: управляют stateful-компонентами" "Kubernetes Operators"
        }

        # =====================================================================
        # 5. СВЯЗИ (каждая описана один раз; связи между контейнерами строятся автоматически)
        # =====================================================================

        # ---- Люди и внешние системы ----
        customer -> site "Просматривает товары и получает рекомендации"
        site     -> authPlugin "Отправляет события трекера и запрашивает рекомендации" "HTTPS"
        gw       -> site "Возвращает рекомендации" "HTTPS / JSON"
        erp      -> airbyte "Выгружает каталог" "XML, раз в сутки"
        onec     -> airbyte "Передаёт онлайн-заказы" "CDC, каждые 15 минут"
        pos      -> airbyte "Присылает офлайн-чеки" "Batch, T+1"
        ds       -> train "Запускает эксперименты и обучение"
        de       -> airflow "Пишет и сопровождает DAG и DQ-проверки"
        steward  -> datahub "Ведёт каталог, владельцев и политики"
        steward  -> iam "Управляет ролями и доступами"
        steward  -> reid "Согласует запросы на деобезличивание"
        sre      -> grafana "Следит за SLA и инцидентами"

        # ---- API Gateway ----
        authPlugin      -> iam "Проверяет токен и роль"
        authPlugin      -> rateLimit "Передаёт проверенный запрос"
        rateLimit       -> schemaValidator "Передаёт события"
        rateLimit       -> routeMapper "Передаёт запросы рекомендаций"
        schemaValidator -> schemaReg "Сверяет событие со схемой"
        schemaValidator -> kafka "Публикует валидные события" "Kafka producer"
        routeMapper     -> router "Передаёт запрос рекомендаций" "gRPC"
        router          -> gw "Отдаёт ответ" "gRPC"

        # ---- Что запускает каждый DAG ----
        dagCatalog  -> airbyte "Запускает выгрузку каталога ERP"
        dagCatalog  -> sparkBatch "Строит Silver и Gold, запускает SparkApplication"
        dagEmbInc   -> changeDetector "Запускает поиск изменившихся SKU"
        dagEmbFull  -> collectionBuilder "Запускает создание новой коллекции"
        dagFeat     -> materializer "Запускает materialize фичей по расписанию"
        dagOrders   -> airbyte "Запускает CDC заказов"
        dagOrders   -> redis "Обновляет purchased_items для suppression"
        dagReceipts -> sparkBatch "Пересчитывает поздние партиции чеков"
        dagReceipts -> redis "Обновляет purchased_items по офлайн-чекам"
        dagTrain    -> datasetBuilder "Запускает сборку датасета и обучение"
        dagChecks   -> srm "Запускает проверку SRM"
        dagChecks   -> guard "Запускает проверку guardrails"

        # ---- Контур обезличивания ПДн ----
        airbyte       -> pseudo "Передаёт батчи с ПДн (заказы 1С, чеки, карта лояльности)"
        streamReader  -> pseudo "Передаёт события на обезличивание"
        pseudo        -> gateIngest "Передаёт обезличенные записи на входную проверку"
        gateIngest    -> bronze "Пропускает записи с валидной схемой"
        gateIngest    -> dlqRouter "Передаёт брак"
        pseudo        -> vault "Получает ключ HMAC и соль"
        reid          -> vault "Получает ключ и соль для вычисления псевдонима"
        reid          -> pseudo "Вычисляет псевдоним для известного идентификатора"
        reid          -> iam "Проверяет роль деобезличивания"
        reid          -> logs "Пишет журнал аудита обращений"

        # ---- Удаление данных субъекта (152-ФЗ) ----
        reid        -> dagDeletion "Передаёт псевдоним субъекта для удаления"
        dagDeletion -> eraser "Запускает удаление и физическую очистку"
        eraser      -> bronze "Удаляет строки субъекта, затем compaction и expire_snapshots"
        eraser      -> silver "Удаляет строки субъекта, затем compaction и expire_snapshots"
        eraser      -> gold "Удаляет строки субъекта, затем compaction и expire_snapshots"
        eraser      -> offline "Удаляет исторические фичи субъекта"
        eraser      -> redis "Удаляет онлайн-фичи и purchased_items субъекта"
        eraser      -> ch "Удаляет строки субъекта из витрин"
        eraser      -> logs "Пишет журнал аудита удаления"

        # ---- Обработка данных ----
        kafka         -> streamReader "Отдаёт поток событий"
        streamReader  -> hotFeatures "Передаёт события для горячих фичей"
        hotFeatures   -> fvSession "Передаёт горячие значения" "Feast push"
        bronze        -> dedup "Отдаёт обезличенные данные"
        bronze        -> catalogNorm "Отдаёт сырой каталог ERP"
        dedup         -> botFilter "Передаёт данные без дублей"
        botFilter     -> sessionizer "Передаёт данные без ботов"
        sessionizer   -> gateBS "Отправляет очищенные сессии на проверку"
        catalogNorm   -> gateBS "Отправляет нормализованный каталог на проверку"
        gateBS        -> silver "Пропускает проверенные данные (единственный путь записи в Silver)"
        gateBS        -> dlqRouter "Передаёт брак"
        silver        -> aggregator "Отдаёт очищенные данные"
        aggregator    -> gateSG "Отправляет витрины на проверку"
        gateSG        -> gold "Пропускает проверенные витрины"
        gateSG        -> dlqRouter "Передаёт брак"
        dlqRouter     -> kafka "Публикует брак в DLQ с причиной"
        kafka         -> dlqHandler "Отдаёт брак из DLQ"
        dlqHandler    -> alerts "Поднимает алерт при росте DLQ"
        dlqHandler    -> airflow "Запускает повторную обработку после исправления"
        gold          -> ch "Загружает аналитические витрины"

        # ---- Эмбеддинги ----
        silver            -> changeDetector "Отдаёт каталог и content_hash"
        silver            -> collectionBuilder "Отдаёт весь каталог для пересборки"
        silver            -> payloadSync "Отдаёт актуальные цену и наличие"
        qdrant            -> changeDetector "Отдаёт hash уже записанных векторов"
        changeDetector    -> encoder "Передаёт новые и изменённые SKU"
        collectionBuilder -> encoder "Запрашивает векторы для всех SKU"
        encoder           -> writer "Передаёт векторы"
        writer            -> qdrant "Upsert и удаление по фильтру, запись в новую коллекцию" "qdrant-client"
        payloadSync       -> qdrant "Обновляет payload без пересчёта вектора" "set_payload"
        collectionBuilder -> validator "Передаёт новую коллекцию на проверку"
        validator         -> qdrant "Сверяет число точек и качество поиска"
        validator         -> aliasSwitcher "Разрешает переключение"
        aliasSwitcher     -> qdrant "Атомарно переключает alias ${ALIAS}" "alias"

        # ---- Фичи, обучение, эксперименты ----
        gold           -> fvUser "Источник агрегатов пользователя"
        gold           -> fvItem "Источник атрибутов товара"
        fvUser         -> offline "Исторические значения"
        fvItem         -> offline "Исторические значения"
        fvUser         -> materializer "Определяет, какие фичи публиковать"
        fvItem         -> materializer "Определяет, какие фичи публиковать"
        offline        -> materializer "Отдаёт актуальные значения для публикации" "Feast materialize"
        materializer   -> redis "Публикует свежие значения" "materialize"
        fvSession      -> redis "Хранит горячие значения сессии"
        onlineServer   -> redis "Читает онлайн-фичи"
        offline        -> datasetBuilder "Даёт фичи на момент события" "point-in-time join"
        datasetBuilder -> trainer "Передаёт обучающую выборку"
        trainer        -> evaluator "Передаёт обученную модель"
        evaluator      -> registrar "Передаёт модель, прошедшую offline-гейт"
        registrar      -> mlflow "Регистрирует модель и датасет"
        mlflow         -> assigner "Передаёт версию модели для эксперимента"
        mlflow         -> ranker "Отдаёт версию модели (метаданные); веса скачиваются из Model Artifact Store"

        registrar      -> modelStore "Загружает артефакты и веса модели"
        mlflow         -> modelStore "Хранит артефакты моделей (artifact store)" "S3"
        ranker         -> modelStore "Скачивает веса выбранной версии и держит их в памяти" "S3 API"
        modelStore     -> drSite "Асинхронная репликация артефактов"


        assigner       -> redis "Читает override и закреплённые назначения, кэш конфигурации"
        srm            -> rollback "Приостанавливает эксперимент при SRM"
        guard          -> rollback "Запускает откат при нарушении"
        rollback       -> assigner "Отключает treatment"
        prom           -> guard "Передаёт метрики guardrails"

        # ---- Воронка рекомендаций ----
        router      -> assigner "Запрашивает вариант A/B" "gRPC"
        router      -> profile "Запускает сбор признаков"
        profile     -> onlineServer "Читает онлайн-фичи" "gRPC"
        profile     -> annGen "Передаёт вектор пользователя"
        profile     -> similarGen "Передаёт последние просмотры"
        profile     -> coGen "Передаёт корзину и покупки"
        profile     -> popGen "Передаёт категорию и контекст"
        annGen      -> qdrant "Ищет ближайшие векторы" "gRPC"
        similarGen  -> qdrant "Ищет похожие товары"
        coGen       -> ch "Читает пары совместных покупок"
        popGen      -> ch "Читает популярное и тренды"
        annGen      -> merger "Отдаёт кандидатов"
        similarGen  -> merger "Отдаёт кандидатов"
        coGen       -> merger "Отдаёт кандидатов"
        popGen      -> merger "Отдаёт кандидатов"
        merger      -> filters "Передаёт ${CAND_MERGED} кандидатов"
        filters     -> redis "Проверяет suppression купленного и наличие"
        filters     -> ranker "Передаёт ${CAND_FILTERED} допустимых кандидатов"
        ranker      -> reranker "Передаёт ${CAND_RANKED} с оценками"
        reranker    -> router "Возвращает итоговые ${CAND_FINAL} товаров"
        router      -> fallback "Включает резервный ответ при ошибке или таймауте"
        router      -> respCache "Сохраняет последнюю удачную выдачу"
        fallback    -> respCache "Читает последнюю выдачу пользователя"
        router      -> exposureLog "Передаёт данные о показе"
        exposureLog -> kafka "Пишет exposure log для SRM и обучения"
        exposureLog -> srm "Данные показов для проверки SRM" "через Kafka"

        # ---- Наблюдаемость и governance ----
        router     -> prom "Отдаёт метрики латентности по стадиям"
        router     -> otel "Отдаёт трейсы запросов"
        otel       -> logs "Передаёт трейсы и логи"
        prom       -> grafana "Питает дашборды"
        prom       -> alerts "Передаёт сработавшие алерты"
        sparkBatch -> lineage "Отправляет события lineage"
        lineage    -> datahub "Передаёт метаданные происхождения"
        sparkBatch -> vault "Получает секреты"
        airflow    -> vault "Получает секреты подключений"
        airbyte    -> vault "Получает учётные данные источников"
        reco       -> vault "Получает секреты сервисов"
        airflow      -> iam "Получает сервисный токен для вызовов сервисов" "OAuth2 Client Credentials"
        router       -> iam "Получает сервисный токен для вызовов Feast, Qdrant и Experiment Service" "OAuth2 Client Credentials"
        onlineServer -> iam "Получает сервисный токен и проверяет токены вызывающих" "OAuth2 Client Credentials"
        iam          -> vault "Получает ключи подписи токенов и секреты клиентов"


        # ---- DR-площадка (асинхронная репликация, RPO не равен 0) ----
        bronze -> drSite "Асинхронная репликация объектов и метаданных Iceberg, RPO ${RPO_LAKE}"
        silver -> drSite "Асинхронная репликация объектов и метаданных Iceberg, RPO ${RPO_LAKE}"
        gold   -> drSite "Асинхронная репликация объектов и метаданных Iceberg, RPO ${RPO_LAKE}"
        kafka  -> drSite "Асинхронная репликация топиков (MirrorMaker 2)"

        # ---- Контур поставки (GitOps) ----
        platformEng -> git "Создаёт merge request с Helm, DAG и кодом"
        git         -> ci "Запускает проверки по webhook"
        ci          -> imgRegistry "Публикует собранные образы"
        ci          -> git "Обновляет тег образа в values"
        argocd      -> git "Читает желаемое состояние кластера"
        argocd      -> operators "Устанавливает и обновляет операторы"
        argocd      -> platform "Применяет манифесты по волнам и проверяет здоровье"
        argocd      -> airflow "Проверяет health: Deployment и Job миграции"
        operators   -> kafka "Управляет кластером Kafka" "Strimzi"
        operators   -> sparkStream "Запускает SparkApplication" "Spark Operator"
        operators   -> sparkBatch "Запускает SparkApplication" "Spark Operator"
        operators   -> ch "Управляет кластером ClickHouse" "ClickHouse operator"
    }

    # =========================================================================
    # ВИДЫ
    # =========================================================================
    views {

        systemContext platform "SystemContext" "Контекст: кто и что взаимодействует с платформой рекомендаций" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.de" "19,668,216,244"
                "c4modeler.element.delivery" "480,1344,240,215"
                "c4modeler.element.drSite" "945,1312,240,303"
                "c4modeler.element.ds" "19,379,216,264"
                "c4modeler.element.erp" "945,1132"
                "c4modeler.element.onec" "945,912,240,190"
                "c4modeler.element.platform" "480,760,240,226"
                "c4modeler.element.pos" "945,685,240,199"
                "c4modeler.element.site" "945,445"
                "c4modeler.element.sre" "3,959"
                "c4modeler.element.steward" "19,1278,216,269"
                "c4modeler.relationship.implied:platform->site" "852,776"
                "c4modeler.relationship.implied:site->platform" "783,694"
            }
        }

        systemContext delivery "Delivery-Context" "Контекст контура поставки: как изменения попадают в production" {
            include *
            autolayout lr
        }

        # Обзорный вид. Airflow, GitOps, наблюдаемость, governance и DR вынесены на отдельные виды.
        container platform "Containers" "Контейнеры: приём, обезличивание, обработка, хранилище, фичи, ML и выдача рекомендаций" {
            include *
            exclude delivery platformEng drSite
            exclude airflow
            exclude prom grafana alerts logs otel
            exclude datahub lineage vault
            exclude ds de steward sre
            autolayout lr 300 150
            properties {
                "c4modeler.element.airbyte" "837,258,240,186"
                "c4modeler.element.bronze" "1891,1041,240,183"
                "c4modeler.element.ch" "2054,1936"
                "c4modeler.element.dlqHandler" "1362,779,240,187"
                "c4modeler.element.dq" "1362,1243,240,259"
                "c4modeler.element.embed" "2442,1845,240,251"
                "c4modeler.element.erp" "875,-139"
                "c4modeler.element.exp" "2885,593,240,212"
                "c4modeler.element.feast" "2425,1421,240,227"
                "c4modeler.element.gold" "1881,1609,240,199"
                "c4modeler.element.gw" "1582,258,240,186"
                "c4modeler.element.iam" "965,457,372,203"
                "c4modeler.element.kafka" "1991,244,340,213"
                "c4modeler.element.mlflow" "2755,248"
                "c4modeler.element.modelStore" "3312,680,240,214"
                "c4modeler.element.offline" "3180,1455"
                "c4modeler.element.onec" "1176,-139,313,160"
                "c4modeler.element.pos" "1560,-139,305,160"
                "c4modeler.element.pseudo" "829,1261,240,262"
                "c4modeler.element.qdrant" "3180,1857,240,227"
                "c4modeler.element.reco" "2425,840,240,184"
                "c4modeler.element.redis" "2752,1158,505,168"
                "c4modeler.element.reid" "1031,850,240,291"
                "c4modeler.element.respCache" "2425,248,240,403"
                "c4modeler.element.schemaReg" "1174,258,240,186"
                "c4modeler.element.silver" "1891,1341,240,188"
                "c4modeler.element.site" "1987,-139"
                "c4modeler.element.sparkBatch" "1362,2033,240,228"
                "c4modeler.element.sparkStream" "1362,1013,240,178"
                "c4modeler.element.train" "3180,248"
                "c4modeler.relationship.gw->site" "1807,153"
                "c4modeler.relationship.implied:bronze->sparkBatch" "1621,1543"
                "c4modeler.relationship.implied:dq->silver" "1669,1350"
                "c4modeler.relationship.implied:silver->sparkBatch" "1794,1626"
                "c4modeler.relationship.implied:site->gw" "2001,121"
                "c4modeler.relationship.implied:sparkBatch->bronze" "1639,1641"
                "c4modeler.relationship.implied:sparkBatch->redis" "3030,2147"
            }
        }

        container platform "Containers-ELT" "Контейнеры: от источников до Lakehouse (приём, обезличивание, оркестрация, обработка, качество, хранилище)" {
            include erp onec pos site
            include gw kafka schemaReg iam airbyte pseudo
            include airflow
            include sparkStream sparkBatch dlqHandler dq
            include bronze silver gold ch
            autolayout lr
        }

        container platform "Containers-FeaturesML" "Контейнеры: фичи, эмбеддинги, Qdrant, обучение и эксперименты" {
            include silver gold ch kafka airflow
            include feast offline redis embed qdrant
            include train mlflow exp
            autolayout lr
        }

        container platform "Containers-Serving" "Контейнеры: онлайн-выдача рекомендаций и горячий путь" {
            include site gw kafka ch exp qdrant redis feast iam vault prom
            include reco respCache
            autolayout lr
        }

        container platform "Containers-OpsGovernance" "Контейнеры: наблюдаемость, каталог данных, lineage, секреты и контур обезличивания" {
            include reco sparkBatch airflow exp dq
            include prom grafana alerts logs otel
            include datahub lineage vault
            include pseudo reid iam
            include steward sre
            autolayout lr
        }

        container platform "Containers-DR" "Контейнеры: что реплицируется на DR-площадку и что восстанавливается пересборкой" {
            include bronze silver gold kafka qdrant redis
            include drSite
            autolayout lr
        }

        container delivery "Delivery-Containers" "Контейнеры контура поставки: Git, CI, реестр образов, Argo CD, операторы" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.argocd" "512,412"
                "c4modeler.element.ci" "944,652"
                "c4modeler.element.git" "512,637,240,189"
                "c4modeler.element.imgRegistry" "1366,652"
                "c4modeler.element.operators" "71,412"
                "c4modeler.element.platform" "249,43,283,179"
                "c4modeler.element.platformEng" "518,916,228,277"
            }
        }

        component airflow "Components-Airflow" "Карта DAG Airflow: расписание и запускаемые задачи" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airbyte" "914,34,240,194"
                "c4modeler.element.dagCatalog" "64,37,240,187"
                "c4modeler.element.dagChecks" "64,1680,240,193"
                "c4modeler.element.dagEmbFull" "64,1023,240,201"
                "c4modeler.element.dagEmbInc" "64,524,240,194"
                "c4modeler.element.dagFeat" "64,1279"
                "c4modeler.element.dagOrders" "64,284,240,204"
                "c4modeler.element.dagReceipts" "64,770,240,202"
                "c4modeler.element.dagTrain" "64,1480"
                "c4modeler.element.embed" "914,735,240,225"
                "c4modeler.element.exp" "914,1682,240,190"
                "c4modeler.element.feast" "914,1264,240,190"
                "c4modeler.element.redis" "624,1056"
                "c4modeler.element.sparkBatch" "624,385,240,217"
                "c4modeler.element.train" "624,1580,240,182"
            }
        }

        component sparkBatch "Components-SparkBatch" "Пакетная обработка: дедупликация, боты, сессии, нормализация каталога, агрегаты" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.aggregator" "2262,336"
                "c4modeler.element.botFilter" "1199,322"
                "c4modeler.element.bronze" "791,973,240,210"
                "c4modeler.element.catalogNorm" "1950,322"
                "c4modeler.element.dedup" "791,322"
                "c4modeler.element.dq" "1913,649,313,203"
                "c4modeler.element.sessionizer" "1618,322"
                "c4modeler.element.silver" "2262,973,240,210"
            }
        }

        component sparkStream "Components-SparkStream" "Потоковая обработка: чтение Kafka, передача на обезличивание, горячие фичи" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.feast" "1416,88,240,232"
                "c4modeler.element.hotFeatures" "994,121"
                "c4modeler.element.kafka" "182,72,266,258"
                "c4modeler.element.pseudo" "624,-326,240,286"
                "c4modeler.element.streamReader" "624,124"
            }
        }

        component embed "Components-Embedding" "Embedding Job: инкремент и безопасная пересборка коллекции Qdrant" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "149,245,240,220"
                "c4modeler.element.aliasSwitcher" "1584,644"
                "c4modeler.element.changeDetector" "624,261,240,187"
                "c4modeler.element.collectionBuilder" "624,499"
                "c4modeler.element.encoder" "1104,275"
                "c4modeler.element.payloadSync" "1584,864"
                "c4modeler.element.qdrant" "2144,474,240,220"
                "c4modeler.element.silver" "149,694,240,212"
                "c4modeler.element.validator" "1104,499"
                "c4modeler.element.writer" "1592,275"
            }
        }

        component exp "Components-Experiment" "Experiment Service: назначение вариантов, SRM в ходе эксперимента, guardrails, откат" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "2829,1107,406,160"
                "c4modeler.element.assigner" "2791,370,313,205"
                "c4modeler.element.guard" "1908,384"
                "c4modeler.element.mlflow" "2212,1097"
                "c4modeler.element.prom" "1908,1405"
                "c4modeler.element.reco" "2350,1405,394,160"
                "c4modeler.element.redis" "3267,1383,387,203"
                "c4modeler.element.rollback" "2276,384"
                "c4modeler.element.srm" "2841,694,276,287"
            }
        }

        component train "Components-Training" "Training: датасет с PIT join, обучение, offline-гейт, регистрация модели" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "632,-135,240,214"
                "c4modeler.element.datasetBuilder" "624,246"
                "c4modeler.element.evaluator" "895,246"
                "c4modeler.element.mlflow" "1268,517"
                "c4modeler.element.modelStore" "1268,835,240,221"
                "c4modeler.element.offline" "1029,-135"
                "c4modeler.element.registrar" "895,509"
                "c4modeler.element.trainer" "624,509"
            }
        }

        component dq "Components-DQ" "DQ Gates: входной гейт, гейт после очистки, гейт витрин и маршрутизация брака в DLQ" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.bronze" "624,912,240,193"
                "c4modeler.element.dlqRouter" "1501,64"
                "c4modeler.element.gateBS" "1057,262,269,189"
                "c4modeler.element.gateIngest" "624,64"
                "c4modeler.element.gateSG" "1501,324"
                "c4modeler.element.gold" "1501,912,240,193"
                "c4modeler.element.kafka" "1469,-338,303,258"
                "c4modeler.element.pseudo" "624,-322,240,254"
                "c4modeler.element.silver" "1072,912,240,193"
                "c4modeler.element.sparkBatch" "1273,593,313,200"
                "c4modeler.relationship.implied:silver->sparkBatch" "1263,862"
                "c4modeler.relationship.implied:sparkBatch->silver" "1355,880"
            }
        }

        component gw "Components-Gateway" "API Gateway: авторизация, лимиты, валидация схем, маршрутизация" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.authPlugin" "615,64"
                "c4modeler.element.iam" "615,577"
                "c4modeler.element.kafka" "1131,589,240,292"
                "c4modeler.element.rateLimit" "1075,64"
                "c4modeler.element.reco" "1522,622,240,226"
                "c4modeler.element.routeMapper" "1522,64"
                "c4modeler.element.schemaReg" "873,655"
                "c4modeler.element.schemaValidator" "1075,297"
                "c4modeler.element.site" "615,-214"
            }
        }

        component feast "Components-Feast" "Feast: feature views, materialize и онлайн-выдача" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "1862,711,240,200"
                "c4modeler.element.fvItem" "1011,64"
                "c4modeler.element.fvSession" "1425,84"
                "c4modeler.element.fvUser" "779,291"
                "c4modeler.element.gold" "779,-259,240,197"
                "c4modeler.element.materializer" "1160,291"
                "c4modeler.element.offline" "779,687,240,247"
                "c4modeler.element.onlineServer" "1500,291"
                "c4modeler.element.reco" "1862,399,240,192"
                "c4modeler.element.redis" "1160,687,240,247"
                "c4modeler.element.sparkStream" "1862,50,240,227"
            }
        }

        component reco "Components-Recommender" "Воронка Recommender Service: кандидаты, фильтры, ranking, re-ranking, fallback, логирование" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.annGen" "3371,1182"
                "c4modeler.element.ch" "2702,592,301,224"
                "c4modeler.element.coGen" "2542,1182"
                "c4modeler.element.exp" "1067,418,240,211"
                "c4modeler.element.exposureLog" "1525,1195"
                "c4modeler.element.fallback" "2104,1195"
                "c4modeler.element.feast" "3699,2091,240,214"
                "c4modeler.element.filters" "2932,2304"
                "c4modeler.element.gw" "1950,613,275,186"
                "c4modeler.element.kafka" "1497,592,296,227"
                "c4modeler.element.merger" "2932,1623"
                "c4modeler.element.mlflow" "1067,875"
                "c4modeler.element.otel" "686,1169"
                "c4modeler.element.popGen" "2803,1182"
                "c4modeler.element.profile" "2188,1623"
                "c4modeler.element.prom" "686,875"
                "c4modeler.element.qdrant" "3818,1600,240,206"
                "c4modeler.element.ranker" "1067,2292"
                "c4modeler.element.redis" "4148,2252,240,264"
                "c4modeler.element.reranker" "1525,1913"
                "c4modeler.element.respCache" "2332,592,284,224"
                "c4modeler.element.router" "1525,1623"
                "c4modeler.element.similarGen" "3080,1182"
                "c4modeler.relationship.implied:exp->redis" "3863,526"
                "c4modeler.relationship.implied:gw->router" "1885,1084"
                "c4modeler.relationship.router->gw" "1902,1249"
            }
        }

        systemLandscape "SystemLandscape" {
            include *
            autoLayout tb 300 160
            properties {
                "c4modeler.element.customer" "1379,80,216,285"
                "c4modeler.element.de" "653,529,216,252"
                "c4modeler.element.delivery" "1367,1170"
                "c4modeler.element.drSite" "1682,1142,240,262"
                "c4modeler.element.ds" "653,246,216,263"
                "c4modeler.element.erp" "2049,1178"
                "c4modeler.element.onec" "2049,560,240,189"
                "c4modeler.element.platform" "1367,760,240,248"
                "c4modeler.element.platformEng" "987,1115,216,243"
                "c4modeler.element.pos" "2049,852,240,189"
                "c4modeler.element.site" "2049,298"
                "c4modeler.element.sre" "653,1142"
                "c4modeler.element.steward" "653,819,216,255"
            }
        }

        dynamic reco "InferenceFunnel" "Онлайн-запрос рекомендаций: ${FUNNEL}, от клика до ответа и логирования показа" {
            1: site -> gw "Запрашивает рекомендации"
            2: gw -> router "Передаёт запрос и контекст"
            3: router -> assigner "Получает вариант A/B"
            4: router -> profile "Запускает сбор признаков"
            5: profile -> feast "Читает онлайн-фичи"
            6: profile -> annGen "Передаёт вектор пользователя"
            7: annGen -> qdrant "Ищет топ-200 ближайших товаров"
            8: annGen -> merger "Отдаёт кандидатов"
            9: profile -> popGen "Передаёт категорию и контекст"
            10: popGen -> ch "Читает популярное"
            11: popGen -> merger "Отдаёт кандидатов"
            12: merger -> filters "${CAND_MERGED} кандидатов после дедупликации"
            13: filters -> redis "Проверяет купленное и наличие"
            14: filters -> ranker "${CAND_FILTERED} кандидатов"
            15: ranker -> reranker "${CAND_RANKED} с оценками"
            16: reranker -> router "${CAND_FINAL} товаров после diversity и правил"
            17: router -> gw "Отдаёт ответ"
            18: gw -> site "Показывает рекомендации"
            19: router -> exposureLog "Передаёт данные о показе"
            20: exposureLog -> kafka "Пишет exposure log"
            21: router -> respCache "Сохраняет последнюю удачную выдачу"
            autolayout lr
        }

        dynamic embed "EmbeddingIncremental" "Ежедневный инкремент: только изменившиеся и новые товары, без смены коллекции" {
            1: silver -> changeDetector "Отдаёт каталог и content_hash"
            2: qdrant -> changeDetector "Отдаёт hash записанных векторов"
            3: changeDetector -> encoder "Передаёт новые и изменённые SKU"
            4: encoder -> writer "Передаёт векторы"
            5: writer -> qdrant "Upsert и удаление по фильтру"
            6: silver -> payloadSync "Отдаёт цену и наличие"
            7: payloadSync -> qdrant "Обновляет payload"
            autolayout lr
        }

        dynamic embed "EmbeddingFullRebuild" "Полная пересборка: новая коллекция, проверка, атомарное переключение alias" {
            1: silver -> collectionBuilder "Отдаёт весь каталог"
            2: collectionBuilder -> encoder "Запрашивает векторы для всех SKU"
            3: encoder -> writer "Передаёт векторы"
            4: writer -> qdrant "Заливает в новую коллекцию"
            5: collectionBuilder -> validator "Передаёт коллекцию на проверку"
            6: validator -> qdrant "Сверяет число точек и качество"
            7: validator -> aliasSwitcher "Разрешает переключение"
            8: aliasSwitcher -> qdrant "Атомарно переключает alias ${ALIAS}"
            autolayout lr
        }

        dynamic delivery "GitOpsDeploy" "Путь изменения: от merge request до применения в кластере" {
            1: platformEng -> git "Создаёт merge request"
            2: git -> ci "Запускает проверки"
            3: ci -> imgRegistry "Публикует образ"
            4: ci -> git "Обновляет тег образа"
            5: argocd -> git "Читает изменения"
            6: argocd -> operators "Обновляет операторы"
            7: argocd -> platform "Применяет по волнам и проверяет здоровье"
            autolayout lr
        }

        styles {
            relationship "Relationship" {
                color #1A1A1A
                thickness 3
                style solid
            }
            element "Person" {
                shape person
                background #1F4E79
                color #ffffff
            }
            element "External" {
                background #6B6B6B
                color #ffffff
            }
            element "Software System" {
                background #1F4E79
                color #ffffff
            }
            element "Container" {
                background #1168BD
                color #ffffff
            }
            element "Component" {
                background #85C1E9
                color #0F2444
            }
            element "Database" {
                shape cylinder
                background #2E7D32
                color #ffffff
            }
            element "Queue" {
                shape pipe
                background #E67E22
                color #1d1d1d
            }
            element "Group" {
                stroke #1F4E79
                strokeWidth 6
                color #1F4E79
                border solid
            }
        }
    }
}
