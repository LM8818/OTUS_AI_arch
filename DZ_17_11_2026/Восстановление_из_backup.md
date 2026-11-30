```mermaid
sequenceDiagram
 autonumber
 participant Op as Оператор
 participant O as Object Storage
 participant D as PostgreSQL
 participant Q as Qdrant
 participant P as Policy Evaluator
 participant B as Copilot Backend
 Op->>O: Запрос snapshots
 O-->>Op: Snapshots PostgreSQL и Qdrant
 Op->>D: Восстановление
 Op->>Q: Восстановление
 Op->>P: Актуализация прав и событий
 P->>D: Применение tombstones и актуальных политик
 Op->>B: Smoke-тест качества и прав
 B-->>Op: Результат
 Note over Op,B: Доступ пользователям открывается только после актуализации прав и проверок
```