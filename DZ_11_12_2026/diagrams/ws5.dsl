/*
 * TechnoMart: Data Pipeline и рекомендательная система (C4, Structurizr DSL)
 *
 * Что описывает файл:
 *   1. Контекст: кто пользуется системой и с какими внешними системами она связана.
 *   2. Контейнеры: сервисы, очереди и хранилища платформы (Kafka, Spark, Lakehouse, Feast, Redis, Qdrant и др.).
 *   3. Компоненты: Airflow, Spark, Recommender, Embedding Job, Experiment Service, Training, DQ Gates, API Gateway, Feast.
 *   4. Контур поставки (GitOps): Git, CI, реестр образов, Argo CD, операторы Kubernetes.
 *   5. Динамические виды: путь онлайн-запроса рекомендаций, инкремент и пересборка векторов, путь изменения до production.
 *
 * Развёртывание (деплой) намеренно НЕ описано: оно вынесено в отдельный файл,
 * чтобы модель оставалась читаемой.
 *
 * Правила чтения:
 *   - Текст после # или внутри блока комментария не попадает на диаграмму.
 *   - Описания в кавычках и технологии попадают на диаграмму.
 *   - Числа (500 -> 350 -> 100 -> 20, 50 000 SKU и т.п.) являются ориентирами учебного кейса.
 *   - TTL, retention, размерности векторов, окна watermark и сессий — иллюстративные значения, сверяйте с документом.
 *   - Контейнеры сгруппированы (group) по доменам: на виде это рамки.
 *   - Общий вид Containers не показывает Airflow, GitOps, наблюдаемость и governance: они на отдельных видах.
 *
 * Правило связей (чтобы не было повторов на разных уровнях):
 *   - Если у контейнера есть компоненты, связи с ним описаны ТОЛЬКО на уровне компонентов.
 *     На уровень контейнера они поднимаются автоматически (!impliedRelationships).
 *   - Связи с одним и тем же контейнером, которые должны слиться в одну стрелку,
 *     имеют одинаковый текст.
 */
workspace "TechnoMart: Data Pipeline и рекомендации" "Приём событий, ELT, Feature Store, Vector DB, воронка инференса, A/B-тесты, оркестрация и GitOps" {

    # Плоские идентификаторы: на любой элемент можно ссылаться по короткому имени.
    !identifiers flat

    # Создавать неявные связи между родителями, если связаны их дочерние элементы
    # (например, компонент -> контейнер даст связь контейнер -> контейнер).
    !impliedRelationships true

    model {

        # =====================================================================
        # 1. ЛЮДИ (роли)
        # =====================================================================

        # Конечный пользователь сайта и приложения TechnoMart.
        customer    = person "Покупатель" "Просматривает товары, кладёт в корзину, покупает и видит персональные рекомендации"

        # Команда, которая строит фичи, обучает модели и запускает A/B-эксперименты.
        ds          = person "Data Scientist / ML Engineer" "Готовит датасеты, обучает модели, анализирует A/B-эксперименты, отвечает за качество модели"

        # Команда, которая поддерживает пайплайны, DAG и проверки качества данных.
        de          = person "Data Engineer" "Пишет и сопровождает DAG Airflow, Spark-задачи и DQ-проверки, разбирает инциденты данных"

        # Владелец качества и доступов к данным.
        steward     = person "Data Steward" "Отвечает за каталог данных, владельцев датасетов, политики качества и доступа"

        # Дежурный инженер эксплуатации.
        sre         = person "SRE / On-call" "Следит за SLA и алертами, реагирует на инциденты, проводит DR-учения"

        # Инженер платформы: Helm-чарты, GitOps, операторы, окружения.
        platformEng = person "Platform Engineer" "Поддерживает Helm-чарты, GitOps-репозиторий, операторы Kubernetes и окружения dev/stage/prod"

        # =====================================================================
        # 2. ВНЕШНИЕ СИСТЕМЫ (источники и потребители вне платформы)
        # =====================================================================

        # Источник каталога товаров: цены, остатки, атрибуты. Выгрузка XML раз в сутки.
        erp  = softwareSystem "ERP / Bitrix" "Каталог 50 000+ SKU: цены, остатки, атрибуты. Выгрузка в XML раз в сутки" "External"

        # Источник онлайн-заказов. Синхронизация через CDC или микробатч каждые 15 минут.
        onec = softwareSystem "1С" "Онлайн-заказы и их статусы. Синхронизация каждые 15 минут" "External"

        # Источник офлайн-чеков 150 магазинов по карте лояльности. Задержка до суток.
        pos  = softwareSystem "POS / Loyalty" "Офлайн-чеки 150 магазинов по карте лояльности. Данные приходят с задержкой до суток (T+1)" "External"

        # Витрина, где пользователь видит рекомендации и где работает JS-трекер событий.
        site = softwareSystem "Web / Mobile TechnoMart" "Сайт и мобильное приложение. JS-трекер отправляет клики, просмотры, корзину и поиск" "External"

        # =====================================================================
        # 3. ОСНОВНАЯ СИСТЕМА: Recommendation Data Platform
        # =====================================================================
        platform = softwareSystem "Recommendation Data Platform" "ELT-платформа, Feature Store, Vector DB, serving рекомендаций и A/B-эксперименты" {

            # ---------------------------------------------------------------
            # 3.1 Приём и интеграция
            # ---------------------------------------------------------------

            group "Приём и интеграция" {
                # Единая точка входа: проверяет авторизацию, ограничивает частоту, валидирует события.
                gw        = container "API Gateway" "Единая точка входа для событий и запросов рекомендаций (детали в компонентах)" "Kong / NGINX" {

                    authPlugin      = component "Auth Plugin" "Проверяет токен и роль запроса" "Kong plugin"
                    rateLimit       = component "Rate Limiter" "Ограничивает частоту запросов по клиенту и источнику" "Kong plugin"
                    schemaValidator = component "Schema Validator" "Проверяет события по схеме из Schema Registry, невалидные отправляет в DLQ" "Kong plugin"
                    routeMapper     = component "Route Mapper" "Разделяет путь событий (в Kafka) и путь запросов рекомендаций (в Recommender)" "Kong routes"
                }

                # Шина событий: буфер пиков нагрузки, replay, отделение приёма от обработки.
                kafka     = container "Kafka" "Шина событий: топики events.raw, purchases, dlq. Буфер пиков (порядка 60 млн событий в сутки), replay, retention 7 дней" "Apache Kafka (Strimzi)" "Queue" {
                    properties {
                        "Владелец" "Data Engineering"
                        "Класс данных" "Обезличенные события"
                    }
                }

                # Контракты событий и версии схем.
                schemaReg = container "Schema Registry" "Хранит контракты событий (Avro/Protobuf) и версии схем, проверяет обратную совместимость" "Avro / Protobuf"

                # Идентификация и права доступа (RBAC) для сервисов, команд и API.
                iam       = container "Identity & RBAC" "Аутентификация и роли: токены для API Gateway, права команд на датасеты, сервисные учётные записи" "Keycloak"

                # Загрузка батчевых источников в Lake.
                airbyte   = container "Airbyte / CDC" "Коннекторы для ERP (XML), 1С (CDC, 15 минут) и офлайн-чеков. Загружает данные в Bronze" "Airbyte, CDC"
            }

            # ---------------------------------------------------------------
            # 3.2 Оркестрация: Airflow и его DAG
            # ---------------------------------------------------------------

            group "Оркестрация" {
                # Оркестратор: запускает задачи по расписанию и Dataset-зависимостям, сам данные не обрабатывает.
                airflow = container "Airflow" "Оркестратор batch и ML-задач: расписание, зависимости через Datasets, повторы, backfill, SLA. Задачи запускаются в отдельных pod (KubernetesExecutor)" "Apache Airflow" {

                    # Ежесуточная загрузка каталога из ERP и построение слоёв.
                    dagCatalog  = component "catalog_daily" "02:00. ERP XML -> Bronze -> проверка -> Silver (нормализация каталога) -> проверка -> Gold. Цель: готово до 04:00" "DAG"

                    # Ежедневный инкремент: только изменившиеся и новые товары.
                    dagEmbInc   = component "embeddings_incremental" "Ежедневно после catalog_daily. Берёт из Silver только SKU с новым хешем текста/атрибутов, считает эмбеддинги и делает upsert в текущую коллекцию. Удалённые и снятые с продажи SKU удаляет по фильтру. Цель: до 05:30" "DAG"

                    # Полная пересборка: смена модели эмбеддингов или расхождение с каталогом.
                    dagEmbFull  = component "embeddings_full_rebuild" "По требованию или раз в неделю. Все SKU -> новая коллекция -> проверка полноты и качества -> смена alias products_current -> отложенное удаление старой коллекции" "DAG"

                    # Ночные агрегаты и публикация фичей.
                    dagFeat     = component "features_nightly" "Старт по Dataset Gold. Агрегаты 7/30 дней -> Feast materialize -> проверка PSI. Цель: до 05:00" "DAG"

                    # Онлайн-заказы из 1С каждые 15 минут.
                    dagOrders   = component "orders_15min" "Каждые 15 минут. CDC 1С -> Bronze -> purchased_items -> инвалидация кэша. Задержка менее 20 минут" "DAG"

                    # Офлайн-чеки с задержкой до суток.
                    dagReceipts = component "offline_receipts_daily" "05:00. Чеки T+1 -> дедупликация -> пересчёт поздних партиций -> purchased_items. Цель: до 07:00" "DAG"

                    # Еженедельное обучение и запуск эксперимента.
                    dagTrain    = component "training_weekly" "Воскресенье 01:00. Датасет с PIT join -> обучение -> регистрация в MLflow -> offline-гейт -> запуск эксперимента" "DAG"

                    # Ежедневный контроль валидности экспериментов.
                    dagChecks   = component "experiment_checks_daily" "09:00. SRM-проверка и guardrails по активным экспериментам, уведомление или остановка" "DAG"
                }
            }

            # ---------------------------------------------------------------
            # 3.3 Обработка: Spark
            # ---------------------------------------------------------------

            group "Обработка и качество" {
                # Потоковая обработка: долгоживущее приложение вне Airflow.
                sparkStream = container "Spark Structured Streaming" "Читает события из Kafka, псевдонимизирует user_id, пишет Bronze, считает горячие фичи в окне 1 минута" "Spark on K8s" {

                    # Чтение из Kafka с контролем прогресса.
                    streamReader  = component "Stream Reader" "Читает топик events.raw, checkpoint в S3, watermark 30 минут для опоздавших событий" "Structured Streaming"

                    # Защита персональных данных до записи в Lake.
                    pseudonymizer = component "Pseudonymizer" "Заменяет user_id на псевдоним до записи в Lake: в хранилище попадают только обезличенные события" "Spark UDF"

                    # Горячие фичи для онлайн-инференса.
                    hotFeatures   = component "Hot Feature Builder" "Считает свежие фичи в окнах 1 минута и передаёт их в Feast (push)" "Spark"
                }

                # Пакетная обработка: Silver и Gold, запускается из Airflow.
                sparkBatch = container "Spark Batch" "Строит Silver и Gold: дедупликация, фильтр ботов, сессии, нормализация каталога, агрегаты. Работает на spot-узлах" "Spark on K8s, spot" {

                    # Идемпотентная запись без дублей.
                    dedup       = component "Deduplicator" "Удаляет дубликаты по event_id и SKU через MERGE, повторный запуск не создаёт дублей" "Spark SQL"

                    # Исключает трафик ботов.
                    botFilter   = component "Bot Filter" "Фильтрует ботов по user-agent и правилам частоты запросов" "Spark"

                    # Собирает события в сессии.
                    sessionizer = component "Sessionizer" "Собирает события в пользовательские сессии, окно неактивности 30 минут" "Spark"

                    # Приводит каталог к единому виду.
                    catalogNorm = component "Catalog Normalizer" "Дедупликация SKU, приведение категорий, обогащение атрибутами" "Spark"

                    # Считает витрины для обучения и фичей.
                    aggregator  = component "Aggregator" "Агрегаты за 7 и 30 дней, таблицы user-item, сессионные витрины" "Spark"
                }

                # Разбор брака из DLQ.
                dlqHandler = container "DLQ Handler" "Читает брак из DLQ, группирует причины, поднимает алерт при росте и запускает повторную обработку после исправления" "Python"

                # Проверки качества между слоями.
                dq = container "DQ Gates" "Проверки качества между слоями Bronze-Silver и Silver-Gold. Брак уходит в DLQ, зависимые DAG останавливаются" "Great Expectations" {

                    gateBS    = component "Gate Bronze to Silver" "Схема, NULL, дубликаты, freshness, ссылочная целостность SKU" "Great Expectations"
                    gateSG    = component "Gate Silver to Gold" "Проверки витрин: распределения, объёмы, PSI ключевых признаков" "Great Expectations"
                    dlqRouter = component "DLQ Router" "Направляет непрошедшие записи в DLQ с причиной, останавливает зависимые DAG" "Python"
                }
            }

            # ---------------------------------------------------------------
            # 3.4 Хранение: Lakehouse и витрины
            # ---------------------------------------------------------------

            group "Хранилище данных" {
                # Сырые данные, неизменяемая история.
                bronze = container "Bronze" "Сырые события и выгрузки без изменений. Неизменяемая история для replay и воспроизводимости, time travel" "S3 + Apache Iceberg" "Database" {
                    properties {
                        "Владелец" "Data Engineering"
                        "Класс данных" "Обезличенные сырые данные"
                        "Зона хранения" "РФ"
                    }
                }

                # Очищенные данные.
                silver = container "Silver" "Очищенные данные: без дублей и ботов, с сессиями и нормализованным каталогом" "S3 + Apache Iceberg" "Database" {
                    properties {
                        "Владелец" "Data Engineering"
                        "Класс данных" "Обезличенные очищенные данные"
                        "Зона хранения" "РФ"
                    }
                }

                # Витрины для обучения и фичей.
                gold   = container "Gold" "Витрины: сессионные агрегаты, user-item, товарные атрибуты, обучающие датасеты" "S3 + Apache Iceberg" "Database" {
                    properties {
                        "Владелец" "Data Engineering"
                        "Класс данных" "Обезличенные витрины"
                        "Зона хранения" "РФ"
                    }
                }

                # Аналитика и кандидаты для retrieval.
                ch     = container "ClickHouse" "Аналитические витрины: популярное по категориям, co-purchase, отчёты. Агрегаты за секунды на миллиардах событий" "ClickHouse" "Database" {
                    properties {
                        "Владелец" "Data Engineering"
                        "Класс данных" "Агрегаты без персональных данных"
                    }
                }
            }

            # ---------------------------------------------------------------
            # 3.5 Фичи, эмбеддинги, векторы
            # ---------------------------------------------------------------

            group "Фичи и векторы" {
                # Единый слой фичей для обучения и инференса.
                feast = container "Feast" "Определения фичей (feature views), point-in-time join, публикация и выдача. Сам фичи не вычисляет: вычисления делает Spark" "Feast Feature Store" {

                    fvUser        = component "user_features" "Feature view пользователя: агрегаты 7/30 дней, категории интереса. Источник: Gold" "Feast feature view"
                    fvItem        = component "item_features" "Feature view товара: цена, популярность, остатки, атрибуты. Источник: Gold" "Feast feature view"
                    fvSession     = component "session_features" "Горячие фичи сессии: последние просмотры, корзина. Источник: Spark Streaming" "Feast push"
                    materializer  = component "Materializer" "Переносит свежие значения из offline в online, запускается DAG features_nightly" "Feast materialize"
                    onlineServer  = component "Online Feature Server" "Отдаёт онлайн-фичи Recommender Service" "Feast serving"
                }

                # Исторические фичи для обучения.
                offline = container "Offline Store" "Исторические значения фичей для обучения и point-in-time join" "S3 Parquet" "Database"

                # Горячие фичи и suppression.
                redis   = container "Online Store" "Горячие фичи пользователя, suppression купленного. Чтение менее 5 мс, TTL 24 часа" "Redis" "Database" {
                    properties {
                        "Владелец" "ML Engineering"
                        "Класс данных" "Псевдонимизированные фичи пользователя"
                    }
                }

                # Эмбеддинги товаров: два режима работы.
                embed   = container "Embedding Job" "Векторы товаров: ежедневный инкремент по хешу изменений SKU и полная пересборка при смене модели (детали в компонентах)" "Python, encoder-модель" {

                    # Находит SKU, у которых изменился контент.
                    changeDetector = component "Change Detector" "Сравнивает content_hash SKU в Silver с hash в payload Qdrant, выбирает только новые и изменённые товары, находит удалённые и снятые с продажи" "Spark / Python"

                    # Превращает тексты и атрибуты в векторы.
                    encoder        = component "Encoder" "Строит эмбеддинг товара из названия, описания и атрибутов (768-1024 измерений). Версия модели записывается в payload" "encoder-модель"

                    # Единственный компонент, который обращается к Qdrant.
                    writer         = component "Qdrant Writer" "Единственная точка обращения к Qdrant: batch upsert, удаление по фильтру, set_payload, создание коллекций, переключение alias" "qdrant-client"

                    # Обновляет метаданные без пересчёта вектора.
                    payloadSync    = component "Payload Sync" "Готовит обновления цены, наличия и категории без пересчёта вектора" "Python"

                    # Создаёт новую коллекцию при полной пересборке.
                    collectionBuilder = component "Collection Builder" "Запускает полную пересборку: все SKU уходят в новую коллекцию products_vN при смене модели или расхождении с каталогом" "Python"

                    # Проверяет новую коллекцию до переключения.
                    validator      = component "Rebuild Validator" "Сверяет число точек с активными SKU в Silver, прогоняет smoke-запросы и выборочное качество поиска" "Python"

                    # Атомарно переключает чтение.
                    aliasSwitcher  = component "Alias Switcher" "Готовит переключение alias products_current на новую коллекцию, старую хранит для отката до закрытия окна" "Python"
                }

                # Поиск похожих товаров.
                qdrant  = container "Qdrant" "Векторный индекс HNSW и payload-фильтры. Виды загрузки:\n1 - Инкремент через upsert\n2 - полная пересборка через новую коллекцию \nalias products_current" "Qdrant Vector DB" "Database" {
                    properties {
                        "Владелец" "ML Engineering"
                        "Класс данных" "Векторы товаров, без персональных данных"
                    }
                }
            }

            # ---------------------------------------------------------------
            # 3.6 Обучение и эксперименты
            # ---------------------------------------------------------------

            group "ML и эксперименты" {
                # Обучение моделей.
                train  = container "Training" "Собирает датасет с point-in-time join, обучает ranking и two-tower модели, temporal split (обучение до даты T, оценка после)" "Spark / Python" {

                    datasetBuilder = component "Dataset Builder" "Собирает обучающий датасет через point-in-time join, temporal split, версию фиксирует DVC" "Spark / Feast"
                    trainer        = component "Trainer" "Обучает ranking и two-tower модели" "Python"
                    evaluator      = component "Offline Evaluator" "Считает метрики на отложенном периоде и сравнивает с моделью в проде: offline-гейт" "Python"
                    registrar      = component "Model Registrar" "Регистрирует модель и датасет в MLflow, ставит статус staging" "MLflow client"
                }

                # Реестр моделей и датасетов.
                mlflow = container "MLflow + DVC" "Реестр моделей и версий датасетов: staging, canary, production, archived" "MLflow, DVC"

                # A/B-эксперименты.
                exp    = container "Experiment Service" "A/B-тесты и feature flags: sticky-назначение по user_id, контроль SRM, guardrails, автоматический откат" "Unleash / custom" {

                    assigner = component "Variant Assigner" "Sticky-назначение варианта (control/treatment) по user_id, учёт доли трафика" "Feature flags"
                    srm      = component "SRM Checker" "Проверяет, что фактическое деление трафика совпадает с планом, читает exposure log" "Python"
                    guard    = component "Guardrail Monitor" "Следит за p95, error rate, CTR и конверсией: нарушение запускает откат" "Python"
                    rollback = component "Rollback Controller" "Отключает treatment и возвращает control, пишет причину в журнал эксперимента" "Python"
                }
            }

            # ---------------------------------------------------------------
            # 3.7 Serving: выдача рекомендаций
            # ---------------------------------------------------------------

            group "Выдача рекомендаций" {
                # Сервис выдачи. Модель — лишь одна из стадий воронки.
                reco = container "Recommender Service" "Воронка рекомендаций: retrieval -> фильтры -> ranking -> re-ranking. Целевая задержка p95 менее 200 мс, при сбое работает fallback" "Python / Go" {

                    # Управляет запросом и временем.
                    router      = component "Request Router" "Принимает запрос, управляет таймаутами и circuit breaker, держит бюджет задержки по стадиям" "Python / Go"

                    # Собирает признаки.
                    profile     = component "User Profile Builder" "Собирает фичи пользователя из Feast и контекст сессии: последние просмотры, корзина" "Python"

                    # Генераторы кандидатов (retrieval).
                    annGen      = component "ANN Generator" "Поиск по вектору пользователя в Qdrant, топ-200 кандидатов" "Qdrant client"
                    similarGen  = component "Similar Items Generator" "Товары, похожие на просмотренные (item-to-item)" "Qdrant client"
                    coGen       = component "Co-purchase Generator" "Товары, которые часто покупают вместе с товарами из корзины" "ClickHouse client"
                    popGen      = component "Popular Generator" "Популярное и тренды по категории и контексту, защита от холодного старта" "ClickHouse client"

                    # Объединение кандидатов.
                    merger      = component "Candidate Merger" "Объединяет и дедуплицирует кандидатов из всех источников, около 500 штук" "Python"

                    # Фильтры.
                    filters     = component "Business Filters" "Убирает недоступные товары, купленные и уже показанные, стоп-листы, ограничения региона. Около 500 -> 350" "Python"

                    # Ranking.
                    ranker      = component "Ranker" "Оценивает кандидатов моделью (control или treatment): вероятность клика и покупки. Около 350 -> топ-100" "Model runtime"

                    # Re-ranking.
                    reranker    = component "Re-ranker" "Собирает финальную страницу: разнообразие (MMR, квоты категорий), бизнес-правила, доля новых товаров. Топ-100 -> 20" "Python"

                    # Деградация.
                    fallback    = component "Fallback Handler" "Резервные ответы при ошибках: популярное, кэш последней выдачи, холодный старт" "Python"

                    # Логирование показов.
                    exposureLog = component "Exposure Logger" "Асинхронно пишет в Kafka: experiment_id, variant, позиции и scores показанных товаров" "Kafka producer"
                }

                # Кэш последней удачной выдачи для fallback.
                respCache = container "Response Cache" "Последняя успешная выдача по пользователю, TTL 1 час. Используется Fallback Handler при ошибке или таймауте" "Redis" "Database"
            }

            # ---------------------------------------------------------------
            # 3.8 Наблюдаемость
            # ---------------------------------------------------------------

            group "Наблюдаемость" {
                prom    = container "Prometheus" "Собирает метрики сервисов, Kafka, Spark, Redis, Qdrant. Латентность по стадиям воронки, SLO" "Prometheus"
                grafana = container "Grafana" "Дашборды: SLA, PSI и дрейф фичей, SRM экспериментов, состояние DAG" "Grafana"
                alerts  = container "Alertmanager" "Маршрутизация алертов дежурным: p95, error rate, провал DQ, SRM, PSI, SLA miss" "Alertmanager"
                logs    = container "Loki / ELK" "Централизованные логи сервисов, DQ-проверок и задач Airflow" "Loki"
                otel    = container "OpenTelemetry Collector" "Сбор трейсов запросов для поиска узких мест по стадиям" "OpenTelemetry"
            }

            # ---------------------------------------------------------------
            # 3.9 Governance и безопасность
            # ---------------------------------------------------------------

            group "Governance и безопасность" {
                datahub = container "DataHub" "Каталог данных: датасеты, владельцы, зоны Lake, фичи Feast, мастер-данные SKU" "DataHub"
                lineage = container "OpenLineage" "Lineage: источник -> Kafka -> Silver -> фича Feast -> датасет обучения" "OpenLineage / Marquez"
                vault   = container "Vault" "Хранение секретов и ключей, выдача секретов сервисам" "HashiCorp Vault"
            }
        }

        # =====================================================================
        # 4. КОНТУР ПОСТАВКИ (GitOps)
        # =====================================================================
        delivery = softwareSystem "Delivery Platform (GitOps)" "CI, реестр образов, Argo CD и операторы Kubernetes: путь изменения от коммита до production" {

            git         = container "Git: platform-gitops" "Единственный источник правды: Helm-чарты, values для dev/stage/prod, DAG, код сервисов" "Git"
            ci          = container "CI" "Проверки: lint, unit, DQ-тесты, тест импорта DAG; сборка и сканирование образов" "CI runner"
            imgRegistry = container "Container Registry" "Образы Spark, Airflow, Recommender и других сервисов, хранится в РФ" "Registry"
            argocd      = container "Argo CD" "App-of-apps, волны sync waves, health-check, selfHeal, prune, откат через Git" "Argo CD"
            operators   = container "Kubernetes Operators" "Strimzi для Kafka, Spark Operator, оператор ClickHouse: управляют stateful-компонентами" "Kubernetes Operators"
        }

        # =====================================================================
        # 5. СВЯЗИ
        # =====================================================================

        # ---- 5.1 Люди и внешние системы ----
        customer    -> site "Просматривает товары и получает рекомендации"
        site        -> authPlugin "Отправляет события трекера и запрашивает рекомендации" "HTTPS"
        routeMapper -> site "Возвращает рекомендации" "HTTPS / JSON"
        erp         -> airbyte "Выгружает каталог" "XML, раз в сутки"
        onec        -> airbyte "Передаёт онлайн-заказы" "CDC, каждые 15 минут"
        pos         -> airbyte "Присылает офлайн-чеки" "Batch, T+1"
        ds          -> train "Запускает эксперименты и обучение"
        de          -> dagCatalog "Пишет и сопровождает DAG и DQ-проверки"
        steward     -> datahub "Ведёт каталог, владельцев и политики"
        sre         -> grafana "Следит за SLA и инцидентами"

        # ---- 5.2 Приём и интеграция ----
        kafka       -> schemaReg "Проверяет события по контракту"
        airbyte     -> bronze "Загружает сырые батчевые данные"
        kafka       -> streamReader "Отдаёт поток событий"

        # ---- 5.3 Что запускает каждый DAG (одинаковый текст = одна стрелка на контейнерном виде) ----
        dagCatalog  -> airbyte "Запускает выгрузку"
        dagOrders   -> airbyte "Запускает выгрузку"
        dagCatalog  -> sparkBatch "Запускает Spark-задачу"
        dagReceipts -> sparkBatch "Запускает Spark-задачу"
        dagEmbInc   -> changeDetector "Запускает загрузку эмбеддингов"
        dagEmbFull  -> collectionBuilder "Запускает загрузку эмбеддингов"
        dagFeat     -> materializer "Запускает публикацию фичей"
        dagOrders   -> redis "Обновляет purchased_items"
        dagReceipts -> redis "Обновляет purchased_items"
        dagTrain    -> datasetBuilder "Запускает обучение"
        dagChecks   -> srm "Запускает проверку эксперимента"
        dagChecks   -> guard "Запускает проверку эксперимента"

        # ---- 5.4 Обработка данных ----
        streamReader  -> pseudonymizer "Передаёт события на обезличивание"
        streamReader  -> hotFeatures "Передаёт события для горячих фичей"
        pseudonymizer -> bronze "Пишет обезличенные события"
        hotFeatures   -> fvSession "Передаёт горячие значения" "Feast push"
        bronze        -> dedup "Отдаёт сырые данные"
        bronze        -> catalogNorm "Отдаёт сырые данные"
        dedup         -> botFilter "Передаёт данные без дублей"
        botFilter     -> sessionizer "Передаёт данные без ботов"
        silver        -> aggregator "Отдаёт очищенные данные"
        gold          -> ch "Загружает аналитические витрины"

        # ---- 5.4а Проверки качества (DQ Gates) ----
        sessionizer   -> gateBS "Отдаёт данные на проверку"
        catalogNorm   -> gateBS "Отдаёт данные на проверку"
        aggregator    -> gateSG "Отдаёт данные на проверку"
        gateBS        -> silver "Пропускает проверенные данные"
        gateSG        -> gold "Пропускает проверенные данные"
        gateBS        -> dlqRouter "Передаёт брак"
        gateSG        -> dlqRouter "Передаёт брак"
        dlqRouter     -> kafka "Публикует брак в DLQ"
        kafka         -> dlqHandler "Отдаёт брак из DLQ"
        dlqHandler    -> alerts "Поднимает алерт при росте DLQ"
        dlqHandler    -> airflow "Запускает повторную обработку после исправления"

        # ---- 5.5 Эмбеддинги, фичи, обучение ----
        # Embedding Job: в Qdrant обращается только Qdrant Writer
        silver  -> changeDetector "Отдаёт данные каталога"
        silver  -> collectionBuilder "Отдаёт данные каталога"
        silver  -> payloadSync "Отдаёт данные каталога"
        qdrant  -> changeDetector "Отдаёт hash уже записанных векторов"
        changeDetector    -> encoder "Передаёт новые и изменённые SKU"
        collectionBuilder -> encoder "Запрашивает векторы для всех SKU"
        encoder           -> writer "Передаёт векторы"
        payloadSync       -> writer "Передаёт обновления payload"
        collectionBuilder -> validator "Передаёт новую коллекцию на проверку"
        validator         -> writer "Запрашивает проверку коллекции"
        validator         -> aliasSwitcher "Разрешает переключение"
        aliasSwitcher     -> writer "Передаёт команду переключения alias"
        writer            -> qdrant "Пишет векторы и payload, управляет коллекциями и alias" "qdrant-client"

        # Training и MLflow
        offline        -> datasetBuilder "Даёт фичи на момент события" "point-in-time join"
        datasetBuilder -> trainer "Передаёт обучающую выборку"
        trainer        -> evaluator "Передаёт обученную модель"
        evaluator      -> registrar "Передаёт модель, прошедшую гейт"
        registrar      -> mlflow "Регистрирует модель и датасет"
        mlflow         -> assigner "Передаёт версию модели для эксперимента"
        mlflow         -> ranker "Отдаёт версию модели для ранжирования"

        # Feast
        gold         -> fvUser "Источник фичей"
        gold         -> fvItem "Источник фичей"
        fvUser       -> offline "Исторические значения"
        fvItem       -> offline "Исторические значения"
        fvUser       -> materializer "Определяет, какие фичи публиковать"
        fvItem       -> materializer "Определяет, какие фичи публиковать"
        offline      -> materializer "Отдаёт актуальные значения фичей" "Feast materialize"
        materializer -> redis "Публикует свежие значения" "materialize"
        fvSession    -> redis "Публикует свежие значения" "Feast push"
        onlineServer -> redis "Читает онлайн-фичи"

        # ---- 5.6 Воронка рекомендаций ----
        routeMapper -> router "Передаёт запрос рекомендаций" "gRPC"
        router      -> routeMapper "Отдаёт ответ" "gRPC"
        router      -> assigner "Запрашивает вариант A/B" "gRPC"
        router      -> profile "Запускает сбор признаков"
        profile     -> onlineServer "Читает онлайн-фичи" "gRPC"
        profile     -> annGen "Передаёт вектор пользователя"
        profile     -> similarGen "Передаёт последние просмотры"
        profile     -> coGen "Передаёт корзину и покупки"
        profile     -> popGen "Передаёт категорию и контекст"
        annGen      -> qdrant "Ищет ближайшие векторы" "gRPC"
        similarGen  -> qdrant "Ищет ближайшие векторы" "gRPC"
        coGen       -> ch "Читает витрины кандидатов"
        popGen      -> ch "Читает витрины кандидатов"
        annGen      -> merger "Отдаёт кандидатов"
        similarGen  -> merger "Отдаёт кандидатов"
        coGen       -> merger "Отдаёт кандидатов"
        popGen      -> merger "Отдаёт кандидатов"
        merger      -> filters "Передаёт около 500 кандидатов"
        filters     -> redis "Проверяет suppression купленного и наличие"
        filters     -> ranker "Передаёт около 350 допустимых кандидатов"
        ranker      -> reranker "Передаёт топ-100 с оценками"
        reranker    -> router "Возвращает итоговые 20 товаров"
        router      -> fallback "Включает резервный ответ при ошибке или таймауте"
        router      -> respCache "Сохраняет и читает последнюю выдачу"
        fallback    -> respCache "Сохраняет и читает последнюю выдачу"
        router      -> exposureLog "Передаёт данные о показе"
        exposureLog -> kafka "Пишет exposure log для SRM и обучения"
        kafka       -> srm "Отдаёт exposure log для проверки SRM"
        prom        -> guard "Передаёт метрики guardrails"
        guard       -> rollback "Запускает откат при нарушении"
        rollback    -> assigner "Отключает treatment"

        # ---- 5.7 API Gateway, наблюдаемость и governance ----
        authPlugin  -> iam "Проверяет токен и роль"
        authPlugin  -> rateLimit "Передаёт проверенный запрос"
        rateLimit   -> schemaValidator "Передаёт события"
        rateLimit   -> routeMapper "Передаёт запросы рекомендаций"
        schemaValidator -> schemaReg "Сверяет событие со схемой"
        schemaValidator -> kafka "Публикует валидные события" "Kafka producer"
        steward     -> iam "Управляет ролями и доступами"
        router      -> prom "Отдаёт метрики латентности по стадиям"
        router      -> otel "Отдаёт трейсы запросов"
        otel        -> logs "Передаёт трейсы и логи"
        prom        -> grafana "Питает дашборды"
        prom        -> alerts "Передаёт сработавшие алерты"
        sparkBatch  -> lineage "Отправляет события lineage"
        lineage     -> datahub "Передаёт метаданные происхождения"
        sparkBatch  -> vault "Получает секреты"
        airflow     -> vault "Получает секреты подключений"
        airbyte     -> vault "Получает учётные данные источников"
        reco        -> vault "Получает секреты сервисов"
        pseudonymizer -> vault "Получает ключ псевдонимизации"

        # ---- 5.8 Контур поставки (GitOps) ----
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
    # ВИДЫ (какие диаграммы строить)
    # =========================================================================
    views {

        # Контекст платформы: люди и внешние системы вокруг неё.
        systemContext platform "SystemContext" "Контекст: кто и что взаимодействует с платформой рекомендаций" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.de" "64,1252"
                "c4modeler.element.delivery" "967,938"
                "c4modeler.element.ds" "362,1252"
                "c4modeler.element.erp" "307,485"
                "c4modeler.element.onec" "645,485"
                "c4modeler.element.platform" "480,938"
                "c4modeler.element.pos" "967,485"
                "c4modeler.element.site" "-7,485"
                "c4modeler.element.sre" "979,1252"
                "c4modeler.element.steward" "646,1252"
            }
        }

        # Контекст контура поставки.
        systemContext delivery "Delivery-Context" "Контекст контура поставки: как изменения попадают в production" {
            include *
            autolayout lr
        }

        # Ландшафт: все системы и роли на одной схеме.
        systemLandscape "SystemLandscape" "Ландшафт: все системы и роли" {
            include *
            autolayout tb 300 160
            properties {
                "c4modeler.element.customer" "1379,-5,216,252"
                "c4modeler.element.de" "926,696,254,247"
                "c4modeler.element.delivery" "1367,1089"
                "c4modeler.element.ds" "926,370,254,235"
                "c4modeler.element.erp" "1806,848"
                "c4modeler.element.onec" "1797,1098"
                "c4modeler.element.platform" "1367,808,240,200"
                "c4modeler.element.platformEng" "1379,1346,216,240"
                "c4modeler.element.pos" "1806,1369,240,194"
                "c4modeler.element.site" "1806,482"
                "c4modeler.element.sre" "932,1370,241,216"
                "c4modeler.element.steward" "932,1045,241,236"
            }
        }

        # Контейнеры платформы: основной обзорный вид.
        # Airflow, GitOps, наблюдаемость и governance вынесены на отдельные виды.
        container platform "Containers" "Контейнеры: приём, обработка, хранилище, фичи, ML и выдача рекомендаций (без Airflow, GitOps, наблюдаемости и governance)" {
            include *
            exclude delivery platformEng
            exclude airflow
            exclude prom grafana alerts logs otel
            exclude datahub lineage vault
            exclude ds de steward sre
            autolayout lr 300 150
            properties {
                "c4modeler.element.airbyte" "4000,214"
                "c4modeler.element.bronze" "4000,1581,240,201"
                "c4modeler.element.ch" "5059,1195,289,195"
                "c4modeler.element.dlqHandler" "5239,894,240,172"
                "c4modeler.element.dq" "4545,894,240,187"
                "c4modeler.element.embed" "5741,1584,240,196"
                "c4modeler.element.erp" "4000,-374"
                "c4modeler.element.exp" "6049,214,240,182"
                "c4modeler.element.feast" "5741,1349,240,196"
                "c4modeler.element.gold" "4595,1399,240,182"
                "c4modeler.element.gw" "5416,214"
                "c4modeler.element.iam" "4949,205,240,191"
                "c4modeler.element.kafka" "5433,537,240,209"
                "c4modeler.element.mlflow" "6459,214,240,182"
                "c4modeler.element.offline" "6848,1129"
                "c4modeler.element.onec" "4384,-374"
                "c4modeler.element.pos" "4786,-374"
                "c4modeler.element.qdrant" "6634,1349,280,196"
                "c4modeler.element.reco" "6049,577,240,195"
                "c4modeler.element.redis" "6634,884,258,182"
                "c4modeler.element.respCache" "6643,577,240,187"
                "c4modeler.element.schemaReg" "4949,436,240,213"
                "c4modeler.element.silver" "4322,1590,240,183"
                "c4modeler.element.site" "5198,-374"
                "c4modeler.element.sparkBatch" "4173,894,240,187"
                "c4modeler.element.sparkStream" "4922,894,240,172"
                "c4modeler.element.train" "6848,214,240,182"
                "c4modeler.relationship.implied:gw->site" "5537,93"
                "c4modeler.relationship.implied:site->gw" "5310,-104"
            }
        }

        # Контейнеры: приём, оркестрация, обработка и хранилище данных.
        container platform "Containers-ELT" "Контейнеры: от источников до Lakehouse (приём, оркестрация, обработка, качество, хранилище)" {
            include erp onec pos site
            include gw kafka schemaReg iam airbyte
            include airflow
            include sparkStream sparkBatch dlqHandler dq
            include bronze silver gold ch
            autolayout lr
        }

        # Контейнеры: фичи, векторы, обучение и эксперименты.
        container platform "Containers-FeaturesML" "Контейнеры: фичи, эмбеддинги, Qdrant, обучение и эксперименты" {
            include silver gold ch kafka airflow
            include feast offline redis embed qdrant
            include train mlflow exp
            autolayout lr
        }

        # Контейнеры: онлайн-выдача рекомендаций.
        container platform "Containers-Serving" "Контейнеры: онлайн-выдача рекомендаций и всё, что нужно ей на горячем пути" {
            include site gw kafka ch exp qdrant redis feast iam vault prom
            include reco respCache
            autolayout lr
        }

        # Контейнеры: наблюдаемость и governance.
        container platform "Containers-OpsGovernance" "Контейнеры: наблюдаемость, каталог данных, lineage и секреты" {
            include reco sparkBatch airflow exp dq
            include prom grafana alerts logs otel
            include datahub lineage vault
            include steward sre
            autolayout lr
        }

        # Контейнеры контура поставки.
        container delivery "Delivery-Containers" "Контейнеры контура поставки: Git, CI, реестр образов, Argo CD, операторы" {
            include *
            autolayout lr
        }

        # Компоненты Airflow: какие DAG есть и что они запускают.
        component airflow "Components-Airflow" "Карта DAG Airflow: расписание и запускаемые задачи" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airbyte" "-678,203"
                "c4modeler.element.dagCatalog" "-677,-299,240,208"
                "c4modeler.element.dagChecks" "1781,-297"
                "c4modeler.element.dagEmbFull" "1063,-311,240,188"
                "c4modeler.element.dagEmbInc" "679,-310,240,229"
                "c4modeler.element.dagFeat" "365,-275"
                "c4modeler.element.dagOrders" "-354,-275"
                "c4modeler.element.dagReceipts" "-17,-275"
                "c4modeler.element.dagTrain" "1416,-297"
                "c4modeler.element.de" "-168,-754,216,265"
                "c4modeler.element.embed" "887,206,240,204"
                "c4modeler.element.exp" "1780,203"
                "c4modeler.element.feast" "365,205,240,206"
                "c4modeler.element.redis" "-18,198,240,220"
                "c4modeler.element.sparkBatch" "-355,203"
                "c4modeler.element.train" "1415,203"
            }
        }

        # Компоненты пакетной обработки.
        component sparkBatch "Components-SparkBatch" "Пакетная обработка: дедупликация, боты, сессии, нормализация каталога, агрегаты" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.aggregator" "2161,80"
                "c4modeler.element.botFilter" "952,64"
                "c4modeler.element.bronze" "1094,363,240,181"
                "c4modeler.element.catalogNorm" "1657,80"
                "c4modeler.element.dedup" "584,64"
                "c4modeler.element.dq" "1627,-330,299,196"
                "c4modeler.element.sessionizer" "1334,64"
                "c4modeler.element.silver" "2161,363,240,181"
            }
        }

        # Компоненты потоковой обработки.
        component sparkStream "Components-SparkStream" "Потоковая обработка: чтение Kafka, обезличивание, горячие фичи" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.bronze" "1431,792,240,207"
                "c4modeler.element.feast" "1431,195,240,193"
                "c4modeler.element.hotFeatures" "1019,212"
                "c4modeler.element.kafka" "196,392,240,231"
                "c4modeler.element.pseudonymizer" "1019,610"
                "c4modeler.element.streamReader" "624,428"
                "c4modeler.element.vault" "1431,499"
            }
        }

        # Компоненты Embedding Job: инкремент и полная пересборка.
        component embed "Components-Embedding" "Embedding Job: инкрементальная загрузка векторов и безопасная пересборка коллекции Qdrant" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "211,24,240,211"
                "c4modeler.element.aliasSwitcher" "1571,50"
                "c4modeler.element.changeDetector" "757,691"
                "c4modeler.element.collectionBuilder" "649,37,240,185"
                "c4modeler.element.encoder" "881,347"
                "c4modeler.element.payloadSync" "1316,595"
                "c4modeler.element.qdrant" "1980,653,240,235"
                "c4modeler.element.silver" "211,567,240,215"
                "c4modeler.element.validator" "1104,50"
                "c4modeler.element.writer" "1316,328,240,197"
            }
        }

        # Компоненты Experiment Service.
        component exp "Components-Experiment" "Experiment Service: назначение вариантов, SRM, guardrails, откат" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "1219,344,370,174"
                "c4modeler.element.assigner" "2130,485"
                "c4modeler.element.guard" "1744,208"
                "c4modeler.element.kafka" "1104,648,320,190"
                "c4modeler.element.mlflow" "2130,1021"
                "c4modeler.element.prom" "872,190,240,195"
                "c4modeler.element.reco" "872,991,240,219"
                "c4modeler.element.rollback" "2130,208"
                "c4modeler.element.srm" "1744,453"
            }
        }

        # Компоненты Training.
        component train "Components-Training" "Training: датасет с PIT join, обучение, offline-гейт, регистрация модели" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "64,64,240,202"
                "c4modeler.element.datasetBuilder" "594,84"
                "c4modeler.element.evaluator" "594,336"
                "c4modeler.element.mlflow" "1401,336"
                "c4modeler.element.offline" "64,386"
                "c4modeler.element.registrar" "1001,336"
                "c4modeler.element.trainer" "1001,84"
            }
        }

        # Компоненты DQ Gates.
        component dq "Components-DQ" "DQ Gates: проверки между слоями и маршрутизация брака в DLQ" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.dlqRouter" "1066,64"
                "c4modeler.element.gateBS" "499,64"
                "c4modeler.element.gateSG" "1066,280"
                "c4modeler.element.gold" "1066,580"
                "c4modeler.element.kafka" "1485,44,240,200"
                "c4modeler.element.silver" "499,580"
                "c4modeler.element.sparkBatch" "64,249,240,249"
            }
        }

        # Компоненты API Gateway.
        component gw "Components-Gateway" "API Gateway: авторизация, лимиты, валидация схем, маршрутизация" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.authPlugin" "569,468"
                "c4modeler.element.iam" "1774,435,240,193"
                "c4modeler.element.kafka" "1774,-322,240,209"
                "c4modeler.element.rateLimit" "969,251"
                "c4modeler.element.reco" "1095,-334,240,233"
                "c4modeler.element.routeMapper" "560,64"
                "c4modeler.element.schemaReg" "1774,230,240,202"
                "c4modeler.element.schemaValidator" "1351,251"
                "c4modeler.element.site" "44,251"
            }
        }

        # Компоненты Feast.
        component feast "Components-Feast" "Feast: feature views, materialize и онлайн-выдача" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.airflow" "1172,658,300,176"
                "c4modeler.element.fvItem" "393,164"
                "c4modeler.element.fvSession" "1588,164"
                "c4modeler.element.fvUser" "739,386"
                "c4modeler.element.gold" "393,674,240,186"
                "c4modeler.element.materializer" "1198,164"
                "c4modeler.element.offline" "739,950,240,192"
                "c4modeler.element.onlineServer" "1966,164"
                "c4modeler.element.reco" "1926,666,280,168"
                "c4modeler.element.redis" "1598,950,240,192"
                "c4modeler.element.sparkStream" "1588,-205,240,190"
            }
        }

        # Компоненты Recommender Service: воронка выдачи.
        component reco "Components-Recommender" "Воронка Recommender Service: кандидаты, фильтры, ranking, re-ranking, fallback, логирование" {
            include *
            autolayout lr
            properties {
                "c4modeler.element.annGen" "2830,1378"
                "c4modeler.element.ch" "3801,2496,240,200"
                "c4modeler.element.coGen" "2830,1814"
                "c4modeler.element.exp" "2140,2549"
                "c4modeler.element.exposureLog" "2208,2159"
                "c4modeler.element.fallback" "2198,1945"
                "c4modeler.element.feast" "2208,791"
                "c4modeler.element.filters" "3801,1533"
                "c4modeler.element.gw" "1244,816"
                "c4modeler.element.kafka" "1658,804,266,184"
                "c4modeler.element.merger" "3382,1521"
                "c4modeler.element.mlflow" "2830,2549"
                "c4modeler.element.otel" "1285,2549"
                "c4modeler.element.popGen" "2830,1594"
                "c4modeler.element.profile" "2198,1334"
                "c4modeler.element.prom" "1671,2549"
                "c4modeler.element.qdrant" "3374,903"
                "c4modeler.element.ranker" "2830,2037"
                "c4modeler.element.redis" "3801,803"
                "c4modeler.element.reranker" "2198,1646"
                "c4modeler.element.respCache" "3374,2496,240,200"
                "c4modeler.element.router" "1667,2200"
                "c4modeler.element.similarGen" "2830,1175"
            }
        }

        # Динамический вид: путь одного онлайн-запроса рекомендаций.
        dynamic reco "InferenceFunnel" "Онлайн-запрос рекомендаций: от клика пользователя до ответа и логирования показа" {
            1: site -> gw "Запрашивает рекомендации"
            2: gw -> router "Передаёт запрос и контекст"
            3: router -> exp "Получает вариант A/B"
            4: router -> profile "Запускает сбор признаков"
            5: profile -> feast "Читает онлайн-фичи"
            6: profile -> annGen "Передаёт вектор пользователя"
            7: annGen -> qdrant "Ищет топ-200 ближайших товаров"
            8: annGen -> merger "Отдаёт кандидатов"
            9: profile -> popGen "Передаёт категорию и контекст"
            10: popGen -> ch "Читает популярное"
            11: popGen -> merger "Отдаёт кандидатов"
            12: merger -> filters "Около 500 кандидатов после дедупликации"
            13: filters -> redis "Проверяет купленное и наличие"
            14: filters -> ranker "Около 350 кандидатов"
            15: ranker -> reranker "Топ-100 с оценками"
            16: reranker -> router "20 товаров после diversity и правил"
            17: router -> gw "Отдаёт ответ"
            18: gw -> site "Показывает рекомендации"
            19: router -> exposureLog "Передаёт данные о показе"
            20: exposureLog -> kafka "Пишет exposure log"
            21: router -> respCache "Сохраняет последнюю удачную выдачу"
            autolayout lr
        }

        # Динамический вид: инкрементальная загрузка векторов.
        dynamic embed "EmbeddingIncremental" "Ежедневный инкремент: только изменившиеся и новые товары, без смены коллекции" {
            1: silver -> changeDetector "Отдаёт каталог и content_hash"
            2: qdrant -> changeDetector "Отдаёт hash записанных векторов"
            3: changeDetector -> encoder "Передаёт новые и изменённые SKU"
            4: encoder -> writer "Передаёт векторы"
            5: writer -> qdrant "Upsert и удаление по фильтру"
            6: silver -> payloadSync "Отдаёт цену и наличие"
            7: payloadSync -> writer "Передаёт обновления payload"
            8: writer -> qdrant "Обновляет payload"
            autolayout lr
        }

        # Динамический вид: полная пересборка коллекции.
        dynamic embed "EmbeddingFullRebuild" "Полная пересборка: новая коллекция, проверка, атомарное переключение alias" {
            1: silver -> collectionBuilder "Отдаёт весь каталог"
            2: collectionBuilder -> encoder "Запрашивает векторы для всех SKU"
            3: encoder -> writer "Передаёт векторы"
            4: writer -> qdrant "Заливает в новую коллекцию"
            5: collectionBuilder -> validator "Передаёт коллекцию на проверку"
            6: validator -> writer "Запрашивает проверку коллекции"
            7: writer -> qdrant "Сверяет число точек и качество"
            8: validator -> aliasSwitcher "Разрешает переключение"
            9: aliasSwitcher -> writer "Передаёт команду переключения alias"
            10: writer -> qdrant "Атомарно переключает alias"
            autolayout lr
        }

        # Динамический вид: путь изменения до production.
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

        # Оформление: цвета и формы по типам элементов.
        styles {

            # --- Линии (связи): тёмные, толстые, сплошные ---
            relationship "Relationship" {
                color #1A1A1A
                thickness 3
                style solid
            }

            # --- Элементы ---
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
                color #ffffff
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
