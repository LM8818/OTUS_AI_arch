### **VECTOR_DATABASE_STRUCTURE.md**  
**Структура записи в векторной базе данных (v3 — FINAL)**  

---

#### 🎯 Цель
Создать семантически точную, масштабируемую и контекстно-насыщенную индексацию Oracle-кода, оптимизированную под RAG.  
Поддержка: **Qdrant с named vectors**

✅ **Структура векторных чанков для Oracle PL/SQL** 
✅ **Примеры JSON для всех типов объектов Oracle**  
✅ **Подробный Python-код для сбора зависимостей через `ALL_DEPENDENCIES`** 


---

# 📄 Структура векторных чанков для Oracle PL/SQL

> **Цель**: Описать структуру векторных чанков для Oracle PL/SQL кода при построении RAG-системы.  
> Используется **Qdrant с named vectors**: `code` и `doc`.  

---

## 🧩 Общая концепция

- **Один файл** = один логический объект(кроме пакетов .pck - разбивается на несколько логических блоков) → может породить **множество чанков** , если превышает установленный размер  `max_chunk_size` в конфигурационном файле vectorizer/config.yaml
- **Чанкирование** по:
  - Логическим блокам 
  - Размеру: если блок > `max_chunk_size`
  - **Перекрытие (overlap)**: `overlap_size` процент от `max_chunk_size` → только внутри одного логического блока
- **Векторы**:
  - `code`: по коду
  - `doc`: по описательным комментариям

---

## 🏷️ Формат чанка (Qdrant Point)

### 🎯 `id` — уникальный идентификатор

Формат: UUID от `{prefix}_{object_name}_{chunk_index:03d}_{postfix}`

- `prefix` = расширение файла + тип блока (только для `.pck`)
- `object_name` = имя объекта Oracle → **UPPERCASE**  = наименованию файла (кроме .sql)
- `chunk_index` = глобальный индекс чанка (сквозная нумерация по всему проекту)
- `postfix` = имя процедуры/функции (Если type_pck в ["Body_prc", "Body_fnc"] → postfix = name_block
Иначе → postfix = "" или null)

**Пример**: str(uuid.uuid5(`pck_body_fnc_CRYPTO_UTIL_PKG_002_ENCRYPT_AES256`))

---

---

### 🌐 `vectors` — векторные представления

| Вектор | Источник | Примечание |
|-------|---------|-----------|
| `code` | `text_code` | код до сжатия|
| `doc` | `text_doc` | коментарии к коду (не сжимаем)|

---

---

### 📦 `payload` — метаданные и сжатые данные

| Поле | Тип | Обяз. | Описание | Логика заполнения |
|------|-----|-------|----------|-------------------|
| `payload_id` | string | ✅ | Человекочитаемый ID | `pck_body_fnc_PKG_002_ENCRYPT` |
| `text_code` | base64(gzip) | ✅ | Сжатый код чанка | Содержит код строго по диапазону  chunk_line_range |
| `text_doc` | string | ❌ | Полный текст комментария | Хранится в несжатом виде только в первом чанке блока.|
| `total_chunks` | int | ✅ | Всего чанков в блоке | |
| `chunk_index_in_block` | int | ✅ | Индекс чанка в блоке | |
| `file_path` | string | ✅ | Абсолютный путь в Git |
  `chunk_line_range` | [int, int] | ✅ | номер начальной и конечной строки чанка`[start, end]` (включительно) |
  `block_line_range` | [int, int] | ✅ | номер начальной и конечной строки логического блока`[start, end]` (включительно). |
| `object_name` | string | ✅ | имя объекта в Oracle |
| `object_type` | string | ✅ | тип объекта в Oracle |
| `is_public`   | boolean |✅  |  Если он  true , код видят все |
| `schema` | string | ✅ | Имя схемы Oracle | Приоритет: 1. `manual_schema` в конфиге, 2. Из пути файла. |
| `pck` | object | ✅(для пакета) | Метаданные пакета , включает в себя - `type_pck`, `type_block`,`name_block`,`spec_block`|
| `vectorization` | object | ✅ | Информация о векторизации, включает в себя - `vector_size`, `model_name`,`vectorized_at`|
| `commit_hash` | string | ✅ | Хеш коммита Git |
| `file_hash` | string | ✅ | Хеш содержимого файла (SHA-256) |
| `last_modified_at` | string (ISO) | ✅ | Дата последнего изменения файла |
| `tags` | string[] | ❌ | Автоматически извлечённые теги (если есть) |
| `dependencies` | string[] | ❌ | Зависимые объекты Oracle (если есть)|

---

### 🧩 `payload.pck` (только для `object_type = package`) для раздела метаданных `pck` 

| Поле | Значение | Описание |
|------|--------|--------|
| `type_pck` | `Spec`, `Body_var`, `Body_prc` , `Body_fnc`, `Body_init` | Тип логического блока |
| `type_block` | `procedure`, `function`, `null` | Тип блока в `Body_prc` или `Body_fnc` - также является отдельным логическим блоком|
| `name_block` | имя пр-ры или ф-ции в пакете | имя блока в `Body_prc` или `Body_fnc` - также является отдельным логическим блоком|
| `spec_block` | [0,1] | видимость процедуры или функции , есть ли в спецификации пакета|

---


---

## 📦 Логические блоки , Типы файлов и префиксы для id

| Файл | `object_type` | `prefix` | postfix | Особенность | 
|------|--------------|----------|-----------|------------|
| `.pck` | `package` | `pck_spec` | не заполняется | 1-ый логический блок — вся спецификация |
| `.pck` | `package` | `pck_body_var` | не заполняется | 2-ой логический блок — переменные до первой пр-ры |
| `.pck` | `package` | `pck_body_prc` | имя процедуры в пакете| каждая пр-ра — отдельный логический блок |
| `.pck` | `package` | `pck_body_fnc` | имя функции в пакете| каждая функция — отдельный логический блок |
| `.pck` | `package` | `pck_body_init` | не заполняется | последний логический блок — инициализация |
| `.prc` | `procedure` | `prc` | не заполняется | Один логический блок |
| `.fnc` | `function` | `fnc` | не заполняется | Один логический блок |
| `.trg` | `trigger` | `trg` | не заполняется | Один логический блок |
| `.vw` | `view` | `vw` | не заполняется | Один логический блок |
| `.typ` | `type` | `typ` | не заполняется | Один логический блок |
| `.tpb` | `type` | `tps` | не заполняется | Один логический блок |
| `.tpb` | `type` | `tpb` | не заполняется | Один логический блок |
| `.tbl` | `table` | `tbl` | не заполняется | Один логический блок |
> ❌ `.sql` — **пока не поддерживается**
---

## 🔤 Структура пакета (.pck)

Пакет делится на **логические блоки**:

| `type_pck` | Диапазон кода | Когда используется | Диапазон коментариев |
|-----------|---------------|-------------------|-----------------------|
| `Spec` | от `CREATE OR REPLACE PACKAGE` до `CREATE OR REPLACE PACKAGE BODY` | Обязателен | коментарии сразу после объявления пакета , если есть, берем все  после строки - `create or replace package body` <имя_спецификации_пакета> is , если это комментарии вида  вида `JSDoc` , `/* */` или `--` |
| `Body_var` | от `PACKAGE BODY` до первой `FUNCTION`/`PROCEDURE` | Если есть переменные/константы в теле | Комментарии не выделяем |
| `Body_prc` | каждая `PROCEDURE` в пакете | Обязателен — каждая процедура пакета — это отдельный логический блок | перед словом procedure  вырезаем все комментариии вида  `JSDoc` | 
| `Body_fnc` | каждая `FUNCTION` в пакете | Обязателен — каждая  функция пакета — это отдельный логический блок | перед словом  function вырезаем все комментариии вида  `JSDoc` | 
| `Body_init` | от `BEGIN` после последней пакетной пр-ры или ф-ции до конца пакета | Только если есть исполняемый код ( в большнстве случаем его нет)|коментарии сразу после объявления `BEGIN` ,   вида `JSDoc` , `/* */` или `--`|

> Перекрытие выполняется только внутри отдельного логического блока, чтобы не было смешивания логики.

---

## Диапазон коментариев для логических блоков не типа `package`

| расширение файла | Диапазон коментариев |
|------------------|-------------------------------------------------------------------|
| `.prc` | перед объявлением процедуры `create or replace procedure`,  комментарии вида `/* */` или `--`|
| `.fnc` | перед объявлением функции `create or replace function`,  комментарии вида `/* */` или `--` |
| `.trg` | перед объявлением `CREATE OR REPLACE TRIGGER` ,  комментарии вида `/* */` или `--` |
| `.vw`  | берем все строки , которые начинаются с  `comment on table` или `comment on column` |
| `.tbl` | берем все строки , которые начинаются с  `comment on table` или `comment on column`  |
| `.typ` | перед объявлением  `create or replace type` ,  комментарии вида `/* */` или `--` |
| `.tps` | перед объявлением  `create or replace type` ,  комментарии вида `/* */` или `--` |
| `.tpb` | перед объявлением  `create or replace type` ,  комментарии вида `/* */` или `--`  |

---


> все вырезанные комментарии хранятся в виде вектора в `doc` и в виде текста в `text_doc` в первом чанке своего логического блока

---

## ✅ Стратегия векторизации длинных комментариев

Для предотвращения потери смысла в длинных комментариях (более 1500 символов) применяется стратегия сегментации при генерации векторов:

1.  **Хранение текста**:
    *   Поле `text_doc` заполняется **только в первом чанке** логического блока (`chunk_index_in_block = 0`).
    *   В остальных чанках `text_doc` равен `null` для экономии места в базе.

2.  **Генерация векторов (`doc`)**:
    *   При векторизации блок чанков обрабатывается целиком.
    *   Для каждого чанка берется сегмент из полного текста комментария, соответствующий его индексу.
    *   **Важно**: Сегментация текста комментария происходит **строго по границам строк** (\n), чтобы не разрывать слова и логические предложения. Лимит одного сегмента определяется параметром `max_doc_chunk_size` в `config.yaml` (рекомендуется ~1500 символов). «умное» разбиение комментариев по границам строк
    *   Полученный сегмент превращается в вектор `doc` для этого конкретного чанка.

3.  **Поиск**: Поиск по смыслу (Vector Search) находит конкретный чанк. Механизм Context Expansion восстанавливает весь блок, обеспечивая LLM доступ к полной документации из первого чанка.

---

## 🛠️ Алгоритм реконструкции объекта из чанков

Для восстановления исходного кода (логического блока или всего файла) из векторной базы используется следующий процесс:

1.  **Сбор данных**:
    *   **Для блока**: Поиск всех чанков с идентичным `payload_id`.
    *   **Для всего файла**: Поиск всех чанков с одинаковым `file_path` или `object_name`.

2.  **Сортировка и декомпрессия**:
    *   Чанки сортируются по возрастанию `chunk_line_range[0]`.
    *   Поле `text_code` каждого чанка проходит процесс декомпрессии: `base64` -> `gunzip` -> `UTF-8 string`.

3.  **Склеивание (Merging)**:
    *   Поскольку между чанками одного блока существует перекрытие (`overlap_size`), при склейке используется логика "deduplication by lines": строки из начала следующего чанка, которые уже присутствуют в конце текущего, игнорируются.
    *   Логические блоки склеиваются в порядке их следования в исходном файле (Spec -> Body_var -> Body_fnc/prc -> Body_init).

4.  **Восстановление контекста для LLM**:
    *   Финальный контекст для модели формируется как комбинация документации и кода: `[text_doc из первого чанка]` + `\n` + `[объединенный text_code]`.
    *   **Важно**: Поле `text_doc` в первом чанке содержит **полный** текст документации логического блока, даже если она была сегментирована для генерации векторов.

## ⚠️ Управление объемом контекста (Context Window Management)

При работе с крупными объектами (более 1000 строк) применяются следующие правила:

1.  **Selective Reconstruction**: По умолчанию восстанавливается только конкретный логический блок (`Body_prc`, `Body_fnc`), а не весь файл. 
2.  **Context Truncation**: Если объем реконструированного кода превышает лимит (настраивается в `config.yaml`, обычно 4000 токенов), система переключается с "Full Block" на "Window expansion": берутся только `N` соседних чанков вокруг найденного.
3.  **Spec Injection**: Для любого тела функции/процедуры в контекст всегда добавляется `Spec` (спецификация пакета), так как она содержит объявления типов и констант, необходимых для понимания кода.

---

## ✅ Правила парсинга и логика работы фабрики парсинга

1. Определить тип файла → `object_type`, `prefix`
2. Извлечь `object_name` и `schema` из пути
3. Разбить `.pck` на логические блоки
4. Найти комментарии для логических блоков 
  `@purpose` - если есть , размещается в коде сразу после объявления объекта / коментарии к таблице или представлению - начинаются с "comment on table " или "comment on column" => для векторов `doc`
5. Дробить блок, если > `max_chunk_size`, с перекрытием
6. Сжать `text_code`  → `base64(gzip(...))`  text_doc - храним не сжимая 
7. Сгенерировать `id`, заполнить `payload`, `vectors`
8. Глобальный индекс `chunk_index` увеличивается на каждый чанк
9. Добавить `commit_hash`, `file_hash`, `last_modified_at`, `chunk_index_in_block`, `tags`, `dependencies`

---


---

## ✅ Примеры чанков (JSON)

### 1. Пакет — `Spec` (`type_pck = Spec`)

```json
{
  "id": str(uuid.uuid5("pck_spec_CRYPTO_UTIL_PKG_000")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "pck_spec_CRYPTO_UTIL_PKG_000"
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": "purpose: автор ...",
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/packages/crypto_util_pkg.pck",
    "chunk_line_range": [1, 20],
    "block_line_range": [1, 30],
    "object_name": "CRYPTO_UTIL_PKG",
    "object_type": "package",
    "schema": "hd",
    "pck": {
      "type_pck": "Spec",
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["security", "crypto"],
    "dependencies": ["LOGGING_PKG"]
  }
}
```

---

### 2. Пакет — `Body_var` (`type_pck = Body_var`)

```json
{
  "id": str(uuid.uuid5("pck_body_var_CRYPTO_UTIL_PKG_001")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "ck_body_var_CRYPTO_UTIL_PKG_001"
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": null,
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/packages/crypto_util_pkg.pck",
    "chunk_line_range": [31, 50],
    "block_line_range": [31, 50],
    "object_name": "CRYPTO_UTIL_PKG",
    "object_type": "package",
    "schema": "hd",
    "pck": {
      "type_pck": "Body_var",
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["crypto", "vars"],
    "dependencies": []
  }
}
```

---

### 3. Пакет — `Body_fnc` (`type_pck = Body_fnc`, `type_block = function`, `name_block` = "ENCRYPT_AES256")

```json
{
  "id": str(uuid.uuid5("pck_body_fnc_CRYPTO_UTIL_PKG_002_ENCRYPT_AES256")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "pck_body_fnc_CRYPTO_UTIL_PKG_002_ENCRYPT_AES256",
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": "назначение функции и ее параматры в виде JSDoc",
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/packages/crypto_util_pkg.pck",
    "chunk_line_range": [51, 60],
    "block_line_range": [51, 80],
    "object_name": "CRYPTO_UTIL_PKG",
    "object_type": "package",
    "schema": "hd",
    "pck": {
      "type_pck": "Body_fnc",
      "type_block": "function",
      "name_block": "ENCRYPT_AES256",
      "spec_block": 1
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["security", "encryption", "aes256"],
    "dependencies": ["CRYPTO_UTIL_PKG", "LOGGING_PKG"]
  }
}
```

---

### 4. Пакет — `Body_init` (`type_pck = Body_init`)

```json
{
  "id": str(uuid.uuid5("pck_body_init_CRYPTO_UTIL_PKG_003")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id":  "pck_body_init_CRYPTO_UTIL_PKG_003",
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": null,
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/packages/crypto_util_pkg.pck",
    "chunk_line_range": [100, 110],
    "block_line_range": [100, 120],
    "object_name": "CRYPTO_UTIL_PKG",
    "object_type": "package",
    "schema": "hd",
    "pck": {
      "type_pck": "Body_init",
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["init", "startup"],
    "dependencies": []
  }
}
```

---

### 5. Отдельная процедура (`.prc`)

```json
{
  "id": str(uuid.uuid5("prc_CALCULATE_BONUS_004")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "prc_CALCULATE_BONUS_004",
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": "назначение пр-ры",
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/procedure/CALCULATE_BONUS.prc",
    "chunk_line_range": [1, 30],
    "block_line_range": [1, 300],
    "object_name": "CALCULATE_BONUS",
    "object_type": "procedure",
    "schema": "hd",
    "pck": {
      "type_pck": null,
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["bonus", "calculation"],
    "dependencies": ["EMPLOYEES", "SALARY_PKG"]
  }
}
```

---

### 6. Отдельная функция (`.fnc`)

```json
{
  "id": str(uuid.uuid5("fnc_FORMAT_SSN_005")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "fnc_FORMAT_SSN_005",
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": "назначение ф-ции",
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/function/FORMAT_SSN.fnc",
    "chunk_line_range": [1, 30],
    "block_line_range": [1, 100],
    "object_name": "FORMAT_SSN",
    "object_type": "function",
    "schema": "hd",
    "pck": {
      "type_pck": null,
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["format", "ssn", "validation"],
    "dependencies": []
  }
}
```

---

### 7. Представление (`.vw`)

```json
{
  "id": str(uuid.uuid5("vw_sales_summary_006")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "vw_sales_summary_006",
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": "коментарии в вью",
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/views/sales_summary.vw",
    "chunk_line_range": [1, 40],
    "block_line_range": [1, 200],
    "object_name": "sales_summary",
    "object_type": "view",
    "schema": "hd",
    "pck": {
      "type_pck": null,
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["sales", "summary", "report"],
    "dependencies": ["ORDERS", "CUSTOMERS"]
  }
}
```

---

### 8. Таблица (`.tbl`)

```json
{
  "id": str(uuid.uuid5("tbl_invoices_007"),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "tbl_invoices_007",
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": "коментарии  к таблице",
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/tables/invoices.tbl",
    "chunk_line_range": [10, 25],
    "block_line_range": [1, 250],
    "object_name": "invoices",
    "object_type": "table",
    "schema": "hd",
    "pck": {
      "type_pck": null,
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["invoice", "finance", "billing"],
    "dependencies": []
  }
}
```

---

### 9. Триггер (`.trg`)

```json
{
  "id": str(uuid.uuid5("trg_log_008")),
  "vectors": {
    "code": [0.1, 0.2, ...],
    "doc": [0.15, -0.3, ...]
  },
  "payload": {
    "payload_id": "trg_log_008",
    "text_code": "H4sIAAAAAAAA/...",
    "text_doc": "коментарии к триггеру",
    "total_chunks": 1,
    "chunk_index_in_block": 0,
    "file_path": "/repo/hd/trogger/log.trg",
    "chunk_line_range": [1, 25],
    "block_line_range": [1, 250],
    "object_name": "log",
    "object_type": "trigger",
    "schema": "hd",
    "pck": {
      "type_pck": null,
      "type_block": null,
      "name_block": null,
      "spec_block": null
    },
    "vectorization": {
      "vector_size": 768,
      "model_name": "microsoft/codebert-base",
      "vectorized_at": "2025-09-12T16:54:14Z"
    },
    "commit_hash": "a1b2c3d4e5f6...",
    "file_hash": "sha256:9f86d081...",
    "last_modified_at": "2025-09-12T16:54:14Z",
    "tags": ["invoice", "finance", "billing"],
    "dependencies": []
  }
}
```

---

## 🔍 Поиск в API

### По смыслу кода:
```json
{ "using": "code" }
```

### По описанию:
```json
{ "using": "doc" }
```



---

### Примеры фильтрации и поиска для RAG (на основе Qdrant + Oracle PL/SQL):
>  Все примеры работают с payload, где поля из id (prefix, object_name, postfix) дублируются для фильтрации в метаданных.

#### 1. Найти спецификацию пакета

```json
{
  "using": "code",
  "filter": {
    "must": [
      { "key": "object_name", "match": { "value": "CRYPTO_UTIL_PKG" } },
      { "key": "schema", "match": { "value": "HD" } },
      { "key": "pck.type_pck", "match": { "value": "Spec" } }
    ]
  }
}
```
> Вернёт чанк с Spec — где объявлены все публичные функции и типы.


#### 2. Найти тело функции в пакете

```json
{
  "using": "code",
  "filter": {
    "must": [
      { "key": "object_name", "match": { "value": "CRYPTO_UTIL_PKG" } },
      { "key": "pck.type_block", "match": { "value": "function" } },
      { "key": "pck.name_block", "match": { "value": "ENCRYPT_AES256" } }
    ]
  }
}
```
> Вернёт тело функции ENCRYPT_AES256.


#### 3. Найти всё, что связано с шифрованием

```json
{
  "using": "doc",
  "filter": {
    "must": [
      { "key": "tags", "match": { "value": "security" } },
      { "key": "tags", "match": { "value": "crypto" } }
    ],
    "should": [
      { "key": "object_name", "match": { "pattern": "CRYPTO.*" } }
    ]
  }
}
```
> По doc — ищет по описанию 
tags и pattern усиливают точность


#### 4. Найти все пакетные процедуры, использующие логгирование

```json
{
  "using": "code",
  "filter": {
    "must": [
      { "key": "dependencies", "match": { "value": "LOGGING_PKG" } },
      { "key": "type_block", "match": { "pattern": "^procedure$" } }
    ],
    "should": [
      { "key": "schema", "match": { "value": "HD" } }
    ]
  }
}
```
> Поле dependencies — критично для анализа использования сервисов

#### 5. Семантический поиск: "процедура, которая загружает данные из файла"

```json
{
  "using": "doc",
  "filter": {
    "should": [
      { "key": "tags", "match": { "value": "load" } },
      { "key": "tags", "match": { "value": "file" } },
      { "key": "tags", "match": { "value": "import" } }
    ]
  }
}
```
> Или по using: "code" — если важна структура реализации (например, чтение CLOB)

---
## 🛠️ vectorizer/config.yaml (пример)

```yaml
# ============================================================================
# Oracle PL/SQL Vectorization - OPTIMIZED Config v3.0
# КРИТИЧНЫЕ НАСТРОЙКИ ДЛЯ ПОВЫШЕНИЯ SCORE
# ============================================================================

# Qdrant векторная БД
# Настройки Qdrant
qdrant:
  # host: "localhost"
  collection: "oracle_code"
  host: "localhost" # "172.17.0.2"  # IP из вывода docker inspect
  port: 6333
  timeout: 60

# Источник Oracle файлов  
source:
  path: "C:/GIT/hddwh-oracle-db/hd/database/hd"  # Путь к исходникам
  extensions: [".pck", ".prc", ".fnc", ".trg", ".typ", ".vw", ".tps",".tpb",".job",".syn"]
  recursive: true
  encode: "win1251"

# Эмбеддер - ОПТИМИЗИРОВАННАЯ МОДЕЛЬ ДЛЯ КОДА
embedder:
  models_path: "./models/hf_models"

  # 🔥 РЕКОМЕНДУЕМЫЕ МОДЕЛИ (в порядке приоритета):

  # ВАРИАНТ 1: CodeBERT - ЛУЧШИЙ для кода (если доступен)
  # model_name: "microsoft/codebert-base"

  # ВАРИАНТ 2: Multilingual BERT - для кода + русские комментарии
  # model_name: "bert-base-multilingual-cased"

  # вариант 3
  model_name: "xlm-roberta-base"

  # ВАРИАНТ 3: GraphCodeBERT - продвинутый для кода
  # model_name: "microsoft/graphcodebert-base"

# Обработка - ОПТИМИЗИРОВАННЫЕ ПАРАМЕТРЫ
processing:
  batch_size: 100  # Размер батча для Qdrant
  max_files: null  # null = все файлы, число = лимит для тестирования

  # 🎯 КРИТИЧНО ДЛЯ КАЧЕСТВА ВЕКТОРОВ:
  min_chunk_size: 5   # Минимум 100 символов (фильтрация коротких)
  max_chunk_size: 2000  # Максимум 2000 символов (обрезка длинных)
  overlap_size: 20      # Перекрытие для контекста в процентах от max_chunk_size
  del_JSDoc: "Y"   # удалить все JSDoc из логического блока (если коменты не правильно оформлены мы можем сохранить все)
  del_Purpose: "Y" # удалить все Purpose из логического блока (если коменты не правильно оформлены мы можем сохранить все)

# Поиск - НАСТРОЙКИ ДЛЯ ВЫСОКОГО SCORE  
search:
  # Веса для hybrid reranking
  vector_weight: 0.7    # Семантический поиск (70%)
  keyword_weight: 0.2   # Совпадение ключевых слов (20%)
  exact_weight: 0.1     # Точное вхождение (10%)

  # Параметры поиска
  default_top_k: 10     # По умолчанию возвращать 10 результатов
  rerank_candidates: 50 # Кандидатов для переранжирования
```


## ✅ Логические блоки для таблиц и представлений Oracle
для раздела `text_doc`
| `.vw`  | берем все строки , которые начинаются с  `comment on table` или `comment on column` |
| `.tbl` | берем все строки , которые начинаются с  `comment on table` или `comment on column`  |
для раздела `text_cod` берем все строки без строк с коментариями



# PckParser — Логика разбора пакетов Oracle PL/SQL

Цель: точная и последовательная разбивка `.pck`-файла на структурированные логические блоки в соответствии с `VECTOR_DATABASE_STRUCTURE_v5.md`.

Обработка выполняется **строго сверху вниз**, без возвратов.  
Регистр сохраняется — **не нормализуется**. Ожидается, что входной код соответствует стандарту в нижнем регистре. Нормализуем непосредственно в условии сравнения и перед векторизацией

---



## 1. Логический блок: `Spec` (Спецификация пакета)

### Диапазон
- От **начала файла**
- До `CREATE OR REPLACE PACKAGE BODY` (невключительно)

### Цель
1. Извлечь весь блок `Spec` как единый логический фрагмент из спецификации пакета plsql
2. Найти и сохранить `purpose` — не-JSDoc комментарии в начале блока:
   - `-- ...` — захватить полную строку
   - `/* ... */` — захватить весь блок
3. Выделить объявления: типы .
4. Из блока вырезать `purpose` и сохранить его в `text_doc`.
5. Построить `spec_dict`:
   - **Ключ**: сигнатура `PROCEDURE` / `FUNCTION` (включая параметры, т.к. наименования могут быть не уникальны без параметров )
   - **Значение**: соответствующий `JSDoc` (`/** ... */`), **если он расположен непосредственно перед объявлением**
   - Метод: разбить `Spec` по `PROCEDURE ` и `FUNCTION `, затем для каждого:
     - Найти JSDoc, расположенный **непосредственно перед** объявлением (без кода между ними)
     - Прикрепить к ключу в `spec_dict`

### Шаги
1. от первой строки до `CREATE OR REPLACE PACKAGE BODY` (не включительно) выделить логический блок `Spec`
2. Извлечь `purpose` из начала блока (до любых объявлений типов и подпрограмм, т.е. до любой не закоментаринной строки кода) , сохранить в `text_doc` без нормализации
3. Вырезать  `text_doc` из `text_code`
4. Построить `spec_dict`:
   - `re.split(r'\b(PROCEDURE|FUNCTION)\s+', spec_content)`
   - Для каждого элемента:
     - Проверить наличие `/** ... */` сразу перед `PROCEDURE`/`FUNCTION`
     - Если есть — сохранить полностью (с `/**` и `*/`)
5. Удалить все JSDoc из `text_code` перед чанкингом

### Чанкинг
- `type_pck = "Spec"`
- `text_doc = purpose`
- Если размер > `max_chunk_size` → разбить по `;`, не разрывая оператор
- Перекрытие: `overlap_size` (20%, минимум 100 символов)
- `id` формируется как: `pck_{type_pck}_{pkg_name}_NNN` (где `NNN` — глобальный индекс)

---

## 2. Логический блок: `Body_var` (Переменные тела пакета)

### Диапазон
- От `CREATE OR REPLACE PACKAGE BODY` (включительно)
- До **первого вхождения** `PROCEDURE ` / `FUNCTION ` с их JSDoc

### Цель
1. Извлеч объявления спецификации пакета , переменных и констант из тела пакета plsql
2. Извлеч Purpose
3. Извлеч позицию вхождения следующего логического блока 
4. если в vectorizer/config.yaml установлен   del_Purpose: "Y" , удаляем из `Body_var` `purpose`
 
### Шаги

1. Извлечь  весь текст  от `CREATE OR REPLACE PACKAGE BODY`(включительно) до первого вхождения `PROCEDURE|FUNCTION` (позиция с новой строки , после PROCEDURE|FUNCTION идет пробел), Зафиксировать позицию в переменную `var_last_pos`, как начало парсинга следующего логического блока. для дальнейшего использования. Нашли PROCEDURE|FUNCTION , если перед этой позицией есть JSDoc удаляем его из извлеченного текста, т.к. он относится к другому логическому блоку
   - Используется для `text_code`
2. Извлечь из полученого текста `purpose`: `--` и `/* */` блоки, начинающиеся **непосредственно после `CREATE OR REPLACE PACKAGE BODY <имя> is`**
   - Пустая строка после `CREATE OR REPLACE PACKAGE BODY <имя> is` → считается разрывом, `purpose` отсутствует
   - Поддерживаются: `-- ...` и `/* ... */` (не `/** ... */`)
   - Используется для `text_doc`
3. если в vectorizer/config.yaml установлен   del_Purpose: "Y" , удаляем из текста полученного в п.1 `purpose`

### Чанкинг
- `type_pck = "Body_var"`
- `text_doc = purpose`
- Если `len(text_code) > max_chunk_size` — разбить по `;` с перекрытием
- `id`: `pck_{type_pck}_{pkg_name}_NNN`
- `spec_block = null`

---

## 3. Логический блок: `Body_prc` / `Body_fnc` (процедуры и функции тела пакета plsql)

### Диапазон
- Каждая подпрограмма `PROCEDURE`/`FUNCTION` с его JSDoc — отдельный логический блок `Body_prc` / `Body_fnc`   

### Цель
1. Извлечь логические блоки (`PROCEDURE`/`FUNCTION` + JSDoc) из тела пакета plsql.
5. Сформировать чанки по логическим блокам.

> Правило: Если перед PROCEDURE/FUNCTION непосредственно (без кода и пустых строк) находится JSDoc,
то начало block_line_range логического блока (Body_fnc, Body_prc) должно начинаться с первой строки JSDoc. 

### Шаги

1. Создать словарь **subprg_dict** =>  
        [ **ключ** - [диапазон строк вхождения кода ]
          **: значение** - код отдельной пакетной `PROCEDURE`/`FUNCTION` без JSDoc]
  > subprg_dict определяется по балансу `BEGIN `/` END;` учитывая семантику пакета plsql (`CASE `/`END;`, внутренние пр-ры и ф-ции, динамический sql и т.д.).
2. В цикле для каждого элемента словаря **subprg_dict**
     - определить **JSDoc**(с позиции выше от верхнего диапазона ключа substr_dict) , если JSDoc к блоку есть, смещаем верхную границу ключа subprg_spec на строку вхождения JSDoc, если его нет ищем JSDoc по вхождению нормализованного(без пробелов , в одном регистре, без `;`) ключа spec_dict(сигнатура с параметрами пр-ры или ф-ции в спецификафии) в значение Subprg_dict. 
3. Найденный JSDoc сохраняем в `Text_doc`. 
4. Сохраняем ключ subprg_dict в поле `block_line_range`      
5. Сохраняем код по диапазону `block_line_range` в `Texc_code` 
6. `spec_block = 1` при совпадении в Spec_dict
7. сохранить нижную границу последнего ключа `subprg_dict` в `last_line_subprg` для определения верхней границы логического блока `Body_init` 

### Чанкинг
- `type_pck = "Body_prc"` или `"Body_fnc"`
- `type_block = "procedure"` / `"function"`
- `name_block = имя_подпрограммы` (в **нижнем регистре**)
- `spec_block = 1` или `0`
- Разбивка чанков: сверху вниз, по `;`, не разрывая операторы
- Перекрытие: `overlap_size`
- `id`: `pck_{type_pck}_{pkg_name}_NNN_{name_block}`
- `block_line_range`  ключ `SubPrg_dict`

---

## 4. Логический блок: `Body_init` (Инициализация пакета)

### Диапазон
- От `last_line_subprg` + 1  до конца файла

### Цель
1. Извлечь исполняемый код инициализации пакета plsql и конец пакета.
2. Найти `purpose` — комментарии на следующей строке сразу после строки с  `BEGIN` .
3. удалить из извлеченного кода `purpose` , если в vectorizer/config.yaml установлен   del_Purpose: "Y"  
4. Сформировать чанки.

### Шаги
1. выделить блок `Body_init` с сохраненной позиции в пердыдущем шаге + 1 до конца файла , сохранить диапазон в `block_line_range`
2. сохранить код по диаппазону строк в `text_code`
2. Извлечь `purpose`  Найти `purpose` — комментарии на следующей строке сразу после строки с  `BEGIN` .:
   - `--` строки
   - `/* */` комментарии в начале
   Сохранить в `Text_doc`
5. Удалить `purpose` из `text_code`, если в vectorizer/config.yaml установлен   del_Purpose: "Y"  
6. Нарезать чанки

### Чанкинг
- `type_pck = "Body_init"`
- `type_block = null`
- `name_block = null`
- `spec_block = null`
- `text_doc = purpose`
- Разбивка при `len > max_chunk_size` с перекрытием
- `id`: `pck_{type_pck}_{pkg_name}_NNN`

---

## Общие правила

| Параметр | Значение / Условие |
|--------|------------------|
| `max_chunk_size` | Берётся из `vectorizer/config.yaml`, ни один чанк не превышает |
| `overlap_size` | 20% от `max_chunk_size`, минимум 50 символов |
| `split_by` | Только по `;` или границам строк, **не рвать операторы** |
| `id` | Формируется строго по шаблону: `pck_{type_pck}_{pkg_name}_NNN` или `{type}_{pkg_name}_NNN_{name}` |
| `global_chunk_index` | Управляется из модуля векторизации, инкрементируется через `increment_global_index()` |
| `Chunk` | Единый `@dataclass` из `parser_factory.py`, используется всеми парсерами |
| `text_doc` | Содержит исходный текст комментария с сохранением форматирования |
| `text_code` | Содержит код пакета .Очищён от **всех** описанных комментариев расположенных в определенном месте перед чанкингом, если  del_Purpose: "Y" , del_JSDoc: "Y" |
| `purpose` обработка | Только `--` и `/* */`, **не включая `/** */`** |
| `JSDoc` извлечение | Только `/** ... */`, **полностью**, с `/**` и `*/` |
| `del_JSDoc` в обработке | Если `"Y"` — удаляет JSDoc из `text_code` всех блоков |
| `del_Purpose` в обработке | Если `"Y"` — удаляет `purpose` из `text_code` каждого блока |

---

## Порядок обработки — строго последовательный

1. `Spec`
2. `Body_var`
3. `Body_prc` / `Body_fnc` (по очереди)
4. `Body_init`

На каждом этапе:
- Сохраняется `last_end_pos`
- Генерируются чанки с корректным `payload`
- Выполняется логирование: путь, размер, кол-во чанков, статус

---

по параметрам в vectorizer/config.yaml
  del_JSDoc: "Y"   # удалить все JSDoc из логического блока 
  del_Purpose: "Y" # удалить все Purpose из логического блока 
определяем в методах обработки блоков , удаляем извлечекнные коментрарии или нет


## Вывод

`PckParser` должен:
- Обеспечить семантическую целостность блоков
- Сохранить контекст и документацию
- Точно соответствовать `VECTOR_DATABASE_STRUCTURE_v5.md`
- Быть устойчивым к вложенным `BEGIN`/`END`
- Не дублировать и не терять комментарии
- не сохранять пустые чанки

---

## 🔁 Перекрытие при чанкировании (Overlap)

> Чтобы **сохранить контекст** на границах фрагментов и улучшить **семантический поиск** в RAG, между чанками одного логического блока применяется **перекрытие (`overlap`)**.

#### 🎯 Цель:
- Не терять ключевую логику на границе двух чанков
- Увеличить **recall** при поиске
- Позволить векторам «видеть» один и тот же контекст в двух соседних чанках

---

#### 📏 Параметры (из `vectorizer/config.yaml`):
```yaml
max_chunk_size: 2000      # Максимальный размер чанка в символах
overlap_percent: 20        # Перекрытие: 20% от max_chunk_size = 400 символов
```

→ Таким образом:  
`overlap_size = max_chunk_size * (overlap_percent / 100)` → **400 символов**

---

#### 🧮 Расчёт перекрытия в **строках**:

Так как нарезка выполняется **по полным строкам**, чтобы не рвать операторы, перекрытие пересчитывается из **символов** в **количество строк**:

```python
avg_line_length = (сумма длин строк в текущем чанке) / (количество строк в чанке)
overlap_lines = overlap_size / avg_line_length
```

**Пример**:
- Чанк: 6 строк, 960 символов
- `avg_line_length = 160`
- `overlap_size = 400` символов → `overlap_lines = 400 / 160 = 2.5` → округляем до `2 строк`

---

#### 🔗 Применение перекрытия:

При переходе от одного чанка к следующему:
1. Следующий чанк начинается с позиции:
   ```python
   current_pos = pos - overlap_lines
   ```
2. Соответственно:
   ```python
   current_line = chunk_end_line - overlap_lines + 1
   ```

**Результат**:
```
Чанк 1: [90, 120]
Чанк 2: [109, 141]  ← начинается с перекрытием 12 строк
```

> Это обеспечивает **плавное перекрытие контекста**, даже если строки разной длины.

---

#### ⚠️ Важные особенности:
- Перекрытие применяется **только внутри одного логического блока**
  - ❌ Не может "перешагивать" из `Spec` → `Body_var`
  - ❌ Не применяется между блоками `Body_fnc` и `Body_prc`
- Реализовано только при `len(text_code) > max_chunk_size`
- Если чанк короче, `overlap = 0`
- `overlap_lines` всегда ≥ 1 → минимально одна строка перекрывается

---

#### ✅ Преимущества:
| Параметр | Эффект |
|--------|-------|
| Без резки строк | Код не разрывается на `SELECT `, `INTO `, `DBMS_OUTPUT` и т.д. |
| Сохранение контекста | Переменная, объявленная в конце одного чанка — «видна» в начале следующего |
| Поддержка RAG | Увеличивает шансы находить семантические фрагменты на границах |
| Адаптивность | Более длинные строки — меньше строк на перекрытие, короткие — больше |

> Это сузит зазоры между чанками, значительно улучшит контекст при семантическом поиске в RAG-системе и полностью соответствует требованиям `VECTOR_DATABASE_STRUCTURE_v5.md`. 


### ИНДЕКСАЦИЯ


#### Рекомендуемая конфигурация индексов Qdrant

Для обеспечения высокой скорости фильтрации и точности гибридного поиска необходимо создать следующие индексы на полях полезной нагрузки (payload)  

| Поле Payload | Тип индекса | Назначение и обоснование |
| :--- | :--- | :--- |
| **`schema`** | **Keyword** | **Безопасность (RBAC)**: Обеспечивает мгновенную фильтрацию по «белому списку» схем пользователя. Основа ролевой модели [6][7]. |
| **`object_type`** | **Keyword** | **Структурная фильтрация**: Позволяет сузить поиск до конкретных типов (например, искать только внутри `PACKAGE BODY` или `TRIGGER`) [8]. |
| **`object_name`** | **Keyword** | **Точная навигация**: Используется для мгновенного нахождения конкретного объекта, когда пользователь знает его имя, минуя векторный поиск [4]. |
| **`payload_id`** | **Keyword** | **Управление данными**: Технический индекс для быстрого обновления или удаления отдельных чанков кода без переиндексации всей базы [1]. |
| **`tags`** | **Keyword** | **Тематический поиск**: Позволяет фильтровать код по пользовательским меткам |
| **`dependencies`** | **Keyword** | **Анализ связей**: Критичен для RAG, чтобы быстро находить и подтягивать в контекст связанные пакеты и функции |
| **`text_doc`** | **Full-Text** | **Техническая точность**: Реализует BM25 поиск по комментариям(храним в разжитом виде). Находит точные вхождения имен параметров и кодов ошибок |


#### Техническая реализация

Индексы создаются один раз после инициализации коллекции. Это гарантирует, что Qdrant будет использовать оптимизированный алгоритм **Pre-filtering**  

```python
# Пример создания базовых индексов через Python SDK
from qdrant_client import QdrantClient, models

client = QdrantClient(config['qdrant']['url'])

# Индекс для ролевой модели (схемы)
client.create_payload_index(
    collection_name="oracle_code",
    field_name="schema",
    field_schema=models.PayloadSchemaType.KEYWORD
)

# Полнотекстовый индекс для BM25 поиска по комментариям
client.create_payload_index(
    collection_name="oracle_code",
    field_name="text_doc",
    field_schema=models.TextIndexParams(
        type="text",
        tokenizer=models.TokenizerType.MULTILINGUAL, # Важно для поддержки русского и англ.
        lowercase=True
    )
)
```

#### Рекомендации по эксплуатации

1.  **Порядок создания**: Создавайте индексы **до** загрузки основного массива данных. Это позволит базе данных эффективнее распределить ресурсы при индексации [2].
2.  **Тип токенизатора**: Для поля `text_doc` используйте `MULTILINGUAL`, так как комментарии в Oracle часто содержат смесь русского и английского языков.
3.  **Мониторинг**: Keyword-индексы практически не занимают память, в то время как Full-Text индекс может увеличить размер коллекции на 5-10%. Это оправданная плата за точность поиска.
   


## УПРАВЛЕНИЕ ПОИСКОМ (РОЛЕВАЯ МОДЕЛЬ)


Добавление параметра в конфигурацию позволит гибко переключать режим безопасности в зависимости от среды (например, «мягкий» режим для разработки и «строгий» для продакшена) без изменения кода.

Вот как это стоит реализовать в ваших файлах:

### 1. Конфигурация API (`API/config.yaml`)
Добавим секцию `security`, где укажем режим фильтрации.

```yaml
search:
  security:
    # Режимы: 
    # 'none' - фильтрация отключена (для тестов)
    # 'schema' - фильтрация только по имени схемы (owner)
    # 'object' - строгая фильтрация по SCHEMA + OBJECT_NAME
    mode: "schema" 
    cache_ttl: 3600  # Время жизни списка прав пользователя в секундах
```

### 2. Изменение логики в `searcher.py`
В классе `CodeSearcher` при инициализации считываем этот параметр и используем его в методе построения фильтров.
 

### 3. Преимущества такого подхода

- **Гибкость**: Вы можете начать с режима `schema`, а если служба безопасности потребует большего — просто переключить на `object` и переиндексировать одно поле в Qdrant.
- **Универсальность**: Если вы захотите добавить новую роль (например, `AUDITOR`, который видит всё), вы просто добавите это правило в логику формирования списка `allowed_entities`.
- **Производительность**: При значении `none` система не тратит ресурсы на лишние проверки, что удобно для локальной отладки на вашем компьютере.

```














