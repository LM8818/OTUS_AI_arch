// ============================================================
// C4-ДИАГРАММА: GenAI Tech Copilot
// Уровни: System Context → Containers → Components → Dynamic
// ============================================================

workspace "GenAI Tech Copilot" "Логическая архитектура" {

  // ==========================================================
  // УРОВЕНЬ 1: SYSTEM CONTEXT
  // Кто взаимодействует с системой (персоны + внешние системы)
  // ==========================================================
  model {

    // --- Персоны (пользователи системы) ---
    user = person "Пользователь" "Аналитик, разработчик или специалист сопровождения"
    secAdmin = person "Security Admin (ИБ)" "Управляет политиками ACL, просматривает audit-логи, реагирует на security-алерты"
    mlEngineer = person "ML Engineer / Data Scientist" "Запускает regression, анализирует метрики, обновляет golden set"
    annotator = person "Аннотатор / Domain Expert" "Размечает golden set, валидирует ответы, пополняет regression set"

    // --- Внешние системы ---
    idp = softwareSystem "Identity Provider" "SSO, JWT, группы, события отзыва" "External"
    confluence = softwareSystem "Confluence" "Документация и вложения" "External"
    tracker = softwareSystem "Tracker" "YouTrack или Jira: задачи, комментарии, согласования" "External"
    git = softwareSystem "Git Repository" "PL/SQL и DDL" "External"
    oracle = softwareSystem "Oracle Database" "Гранты, роли, политика видимости кода" "External"
    observability = softwareSystem "Observability Platform" "Метрики, трейсы, логи, алерты (платформенная зависимость)" "External"

    // ========================================================
    // УРОВЕНЬ 2: CONTAINERS
    // Логические единицы внутри системы GenAI Tech Copilot
    // ========================================================
    copilot = softwareSystem "GenAI Tech Copilot" "RAG-ассистент в закрытом контуре" {

      // --- Контейнеры ---
      web = container "Web Portal" "Чат, история, обратная связь, SSO" "Web"
      backend = container "Copilot Backend" "API, оркестрация, retrieval, история, телеметрия" "Модульный backend" {

        // ====================================================
        // УРОВЕНЬ 3: COMPONENTS
        // Модули внутри Copilot Backend
        // ====================================================
        chatApi = component "Chat API" "Приём запросов, проверка JWT, формирование ответа"
        orchestrator = component "RAG Orchestrator" "Router, сборка контекста, проверка ссылок, политика отказа"
        retrieval = component "Retrieval Service" "Гибридный поиск, слияние RRF, реранкинг"
        policyClient = component "Policy Client" "Резолв меток и проверка кандидатов"
        history = component "History Module" "Снимки ответов, evidence manifest, экспорт"
        feedback = component "Feedback Module" "Обратная связь и кандидаты в regression set"
        telemetry = component "Telemetry Instrumentation" "Метрики и технические трейсы"
      }

      // --- Остальные контейнеры ---
      policy = container "Policy Evaluator and ACL Registry" "Эффективные политики, версии, суррогатные метки, события" "Сервис"
      ingest = container "Ingest Worker" "Коннекторы, парсеры, сканер секретов, очередь, reconciliation" "Worker"
      embedding = container "Embedding and Rerank" "Векторизация и реранкинг" "Inference"
      llm = container "LLM Gateway and Inference" "Очередь, лимиты, DLP, версии моделей, on-prem inference" "GPU"
      qdrant = container "Qdrant" "Коллекции DOCS, TASKS, CODE" "Vector DB"
      postgres = container "PostgreSQL" "Пользователи, политики, manifests, история, feedback, jobs" "SQL" {
        // C4 L3 / ER: схема хранения истории диалогов
        chatThread = component "chat_thread" "PK thread_id; tenant_id; user_id; created_at; last_seen_at; status" "Table"
        chatMessage = component "chat_message" "PK (id, created_at); thread_id; role; content; policy_version; PARTITION BY created_at" "Table, partitioned"
        messageEvidence = component "chat_message_evidence" "PK (message_id, evidence_id); resource_id; chunk_id; policy_version" "Table"
        chatFeedback = component "chat_feedback" "PK feedback_id; message_id; rating; idempotency_key" "Table"
        threadSummary = component "thread_summary" "PK thread_id; covered_until_message_id; summary; tokens" "Table"
        memoryStore = component "memory_store" "PK (prefix, key); value; expires_at; ttl_minutes" "Table"
        memoryVectors = component "memory_vectors" "PK (prefix, key, field_name); vector(1536); FK memory_store" "Table, pgvector"
        agentTask = component "agent_task" "PK id; thread_id; status; run_at; attempts; locked_until" "Table"
      }
      objectStore = container "Object Storage" "Backup и защищённый content trace" "S3-compatible"
      evaluation = container "Evaluation Pipeline" "Эталонные наборы, регрессия, human review" "Batch"
    }

    // ==========================================================
    // СВЯЗИ: персоны ↔ система, система ↔ внешние системы
    // ==========================================================

    // --- Пользователь ↔ Web Portal ---
    user -> web "Задаёт вопросы, читает ответы, историю и отправляет feedback" "HTTPS"
    web -> user "Показывает ответы с источниками и историю" "HTTPS"
    web -> idp "Аутентифицирует пользователя" "OIDC"
    web -> backend "Передаёт запрос и JWT" "HTTPS"
    backend -> web "Возвращает ответ и ссылки" "HTTPS"
    backend -> idp "Проверяет JWT и статус пользователя" "OIDC"
    backend -> policy "Резолвит метки и проверяет кандидатов" "gRPC"
    backend -> qdrant "Выполняет гибридный поиск с префильтром" "gRPC"
    backend -> embedding "Векторизует запрос и реранжирует разрешённых кандидатов" "gRPC"
    backend -> llm "Отправляет один промпт с разрешённым контекстом" "HTTP"
    llm -> backend "Возвращает ответ" "HTTP"
    backend -> postgres "Сохраняет диалог, evidence manifest и feedback" "SQL"
    backend -> objectStore "Формирует экспорт и content trace по политике" "S3"
    backend -> observability "Отправляет метрики и технические трейсы" "OTLP"

    // --- Security Admin ↔ Policy Evaluator ---
    secAdmin -> policy "Управляет политиками ACL, просматривает audit-логи" "Admin UI / API"
    policy -> secAdmin "Отправляет security-алерты" "Alert"

    // --- ML Engineer ↔ Evaluation Pipeline ---
    mlEngineer -> evaluation "Запускает regression, анализирует метрики" "UI / API"
    evaluation -> mlEngineer "Возвращает результаты оценки" "Report"

    // --- Аннотатор ↔ Feedback Module ---
    annotator -> feedback "Размечает golden set, валидирует ответы" "UI"
    feedback -> annotator "Предоставляет кандидатов в regression set" "UI"

    // --- Внешние системы ↔ Ingest Worker ---
    confluence -> ingest "Публикует изменения и права" "Webhook / API"
    tracker -> ingest "Публикует изменения и права" "Webhook / API"
    git -> ingest "Публикует коммиты" "Git"
    oracle -> ingest "Предоставляет гранты и политику видимости" "SQL"
    ingest -> policy "Запрашивает эффективную политику и суррогаты" "gRPC"
    ingest -> embedding "Запрашивает векторы чанков" "gRPC"
    ingest -> qdrant "Записывает чанки, векторы и payload" "gRPC"
    ingest -> postgres "Сохраняет manifests, checkpoints и lineage" "SQL"
    ingest -> observability "Отправляет lag, DLQ и reconciliation" "OTLP"

    // --- Policy Evaluator ↔ хранилища ---
    policy -> postgres "Хранит политики, версии и события" "SQL"
    policy -> idp "Получает членства и события отзыва" "OIDC / webhook"
    llm -> observability "Отправляет метрики очереди, токенов и GPU" "OTLP"

    // --- Evaluation Pipeline ↔ Backend / хранилища ---
    evaluation -> backend "Запускает тестовые запросы" "HTTPS"
    evaluation -> postgres "Читает regression set и пишет результаты" "SQL"
    evaluation -> observability "Публикует результаты оценки" "OTLP"

    // --- Backup ---
    postgres -> objectStore "Выгружает backup" "S3"
    qdrant -> objectStore "Выгружает snapshots" "S3"

    // --- Внутренние связи внутри Backend ---
    chatApi -> orchestrator "Передаёт проверенный запрос"
    orchestrator -> retrieval "Запрашивает кандидатов"
    orchestrator -> policyClient "Запрашивает проверку"
    retrieval -> policyClient "Фильтрует кандидатов"
    orchestrator -> history "Сохраняет ответ и manifest"
    chatApi -> feedback "Передаёт обратную связь"
    orchestrator -> telemetry "Публикует метрики"
    // --- ER: история диалогов ---
    chatThread -> chatMessage "1:N"
    chatMessage -> messageEvidence "1:N"
    chatMessage -> chatFeedback "1:N"
    chatThread -> threadSummary "1:1"
    threadSummary -> memoryStore "1:N"
    memoryStore -> memoryVectors "1:N"
    chatThread -> agentTask "1:N"


    // ==========================================================
    // ФИЗИЧЕСКАЯ АРХИТЕКТУРА (Deployment)
    // Логическая модель не зависит от инфраструктуры;
    // здесь — размещение контейнеров, GPU-пул и домены отказа.
    // ==========================================================
    deploymentEnvironment "Production" {

      deploymentNode "Kubernetes: app pool" "2+ worker nodes" {
        infrastructureNode "Ingress / WAF" "TLS, rate limiting"
        containerInstance web
        containerInstance backend
        containerInstance policy
        containerInstance ingest
        containerInstance evaluation
      }

      deploymentNode "Kubernetes: GPU pool" "N+1 GPU nodes (L40S class)" {
        containerInstance llm
        containerInstance embedding
      }

      deploymentNode "Data zone" "Отдельный домен отказа" {
        containerInstance qdrant
        containerInstance postgres
        containerInstance objectStore
      }

      deploymentNode "Platform services" "Managed observability" {
        infrastructureNode "Observability stack" "Prometheus, Loki, Tempo, Grafana"
      }
    }

  }

  // ============================================================
  // ПРЕДСТАВЛЕНИЯ (VIEWS)
  // ============================================================
  views {

    // --- Вью 1: System Context (Уровень 1) ---
    systemContext copilot "SystemContext" {
      include *
      autolayout lr
      properties {
        "c4modeler.element.annotator" "972,-25,216,250"
        "c4modeler.element.confluence" "0,304"
        "c4modeler.element.copilot" "480,580"
        "c4modeler.element.git" "0,744"
        "c4modeler.element.idp" "341,1132"
        "c4modeler.element.mlEngineer" "972,276,216,239"
        "c4modeler.element.observability" "660,1132"
        "c4modeler.element.oracle" "0,964"
        "c4modeler.element.secAdmin" "1056,552,216,257"
        "c4modeler.element.tracker" "0,524"
        "c4modeler.element.user" "972,894"
        "c4modeler.relationship.implied:annotator->copilot" "717,273"
        "c4modeler.relationship.implied:copilot->annotator" "849,375"
      }
    }

    // --- Вью 2: Containers (Уровень 2) ---
    container copilot "Containers" {
      include *
      autolayout tb
      properties {
        "c4modeler.element.annotator" "4723,385,216,265"
        "c4modeler.element.backend" "3292,1151"
        "c4modeler.element.confluence" "1191,480"
        "c4modeler.element.embedding" "2583,480"
        "c4modeler.element.evaluation" "3090,480"
        "c4modeler.element.git" "1191,898"
        "c4modeler.element.idp" "4726,1324"
        "c4modeler.element.ingest" "2181,825"
        "c4modeler.element.llm" "3887,1357"
        "c4modeler.element.mlEngineer" "3102,0"
        "c4modeler.element.objectStore" "2181,2000"
        "c4modeler.element.observability" "4726,943"
        "c4modeler.element.oracle" "1191,1092"
        "c4modeler.element.policy" "3228,1791"
        "c4modeler.element.postgres" "2181,1620"
        "c4modeler.element.qdrant" "1609,1238"
        "c4modeler.element.secAdmin" "3240,2275,216,259"
        "c4modeler.element.tracker" "1191,696"
        "c4modeler.element.user" "3625,0"
        "c4modeler.element.web" "3613,480"
      }
    }


    // --- Вью 2a: Containers — ядро обработки запроса ---
    container copilot "ContainersCore" "L2: ядро обработки запроса" {
      include user
      include web
      include backend
      include policy
      include qdrant
      include embedding
      include llm
      include postgres
      include idp
      include observability
      autolayout lr
    }

    // --- Вью 2b: Containers — ингест, оценка и данные ---
    container copilot "ContainersData" "L2: ингест, оценка и данные" {
      include ingest
      include policy
      include qdrant
      include postgres
      include objectStore
      include evaluation
      include confluence
      include tracker
      include git
      include oracle
      include mlEngineer
      include observability
      autolayout lr
    }

    // --- Вью 3: Components (Уровень 3) ---
    component backend "BackendComponents" {
      include *
      autolayout tb
    }

    // --- Вью 4: Dynamic — AnswerFlow (порядок вызовов) ---
    dynamic copilot "AnswerFlow" "Ответ на вопрос" {
      user -> web "1. Задаёт вопрос"
      web -> backend "2. Передаёт запрос и JWT"
      backend -> idp "3. Проверяет identity и статус"
      backend -> policy "4. Резолвит метки пользователя"
      backend -> qdrant "5. Выполняет гибридный поиск с префильтром"
      backend -> policy "6. Проверяет каждого кандидата"
      backend -> embedding "7. Реранжирует разрешённых кандидатов"
      backend -> llm "8. Отправляет один промпт с разрешённым контекстом"
      llm -> backend "9. Возвращает ответ"
      backend -> postgres "10. Сохраняет ответ и evidence manifest"
      backend -> web "11. Возвращает ответ с цитатами"
      web -> user "12. Показывает ответ"
      autolayout lr
    }

    // --- Вью 5: Dynamic — IngestionFlow (порядок вызовов) ---
    dynamic copilot "IngestionFlow" "Ингест и обновление" {
      confluence -> ingest "1. Публикует изменение страницы"
      tracker -> ingest "2. Публикует изменение задачи"
      git -> ingest "3. Публикует коммит"
      ingest -> policy "4. Запрашивает политику и суррогатные метки"
      ingest -> embedding "5. Запрашивает векторы чанков"
      ingest -> qdrant "6. Записывает чанки и payload"
      ingest -> postgres "7. Сохраняет manifest и checkpoint"
      ingest -> observability "8. Отправляет lag, DLQ и reconciliation"
      autolayout lr
    }

    // --- Вью 6: Dynamic — HistoryAccessFlow (порядок вызовов) ---
    dynamic copilot "HistoryAccessFlow" "Доступ к истории" {
      user -> web "1. Открывает историю"
      web -> backend "2. Запрашивает диалог"
      backend -> policy "3. Проверяет права пользователя и evidence"
      backend -> postgres "4. Читает снимок и manifest, скрывает отозванное"
      backend -> web "5. Возвращает доступную историю"
      web -> user "6. Показывает историю"
      autolayout lr
    }

    // --- Вью 7: Deployment (физическое размещение) ---
    component postgres "HistorySchema" "C4 L3 / ER: хранение истории диалогов" {
      include *
      autolayout tb
    }

    deployment copilot "Production" "Deployment" {
      include *
      autolayout tb
    }

    // --- Стили ---
    styles {
      element "Person" {
        shape person
        background #0b5394
        color #ffffff
      }
      element "External" {
        background #999999
        color #ffffff
      }
      element "Container" {
        background #2e75b6
        color #ffffff
      }
      element "Component" {
        background #85bbf0
        color #000000
      }
    }
  }
}
