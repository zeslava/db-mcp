# db-mcp

**Русский** | [English](./README.en.md)

MCP-сервер для SQL-баз с read-only доступом через stdio или HTTP (Streamable HTTP). Один бинарник со всеми движками — выбор по схеме URL.

Поддерживаемые движки:

| Схема URL | Движок | Драйвер |
|-----------|--------|---------|
| `postgres://` / `postgresql://` | PostgreSQL | `tokio-postgres` |
| `mysql://` | MySQL / MariaDB | `mysql_async` |
| `sqlite://` / `sqlite:` | SQLite | `rusqlite` (bundled) |
| `clickhouse://` / `clickhouses://` | ClickHouse | native protocol (`klickhouse`) |
| `clickhouse+http://` / `clickhouse+https://` | ClickHouse | HTTP (`reqwest`) |

## Настройка

Сервер подключается через конфиг MCP-клиента. Нужны путь к бинарнику (см. [Установку](#установка)) и URL базы (см. [Запуск](#запуск)).

### Claude Code (CLI)

```bash
claude mcp add db \
  --env DATABASE_URL=postgres://user:pass@localhost:5432/mydb \
  -- /absolute/path/to/db-mcp
```

Или вручную в `~/.claude.json` (секция `mcpServers`):

```json
{
  "mcpServers": {
    "db": {
      "command": "/absolute/path/to/db-mcp",
      "args": [],
      "env": {
        "DATABASE_URL": "postgres://user:pass@localhost:5432/mydb"
      }
    }
  }
}
```

Для HTTP-режима (сервер запущен отдельно):

```bash
claude mcp add --transport http db http://127.0.0.1:8080/mcp
```

### Claude Desktop

`~/Library/Application Support/Claude/claude_desktop_config.json` (macOS) или
`%APPDATA%\Claude\claude_desktop_config.json` (Windows):

```json
{
  "mcpServers": {
    "db": {
      "command": "/absolute/path/to/db-mcp",
      "env": {
        "DATABASE_URL": "postgres://user:pass@localhost:5432/mydb"
      }
    }
  }
}
```

### Cursor / Windsurf / Zed

```json
{
  "db-mcp": {
    "command": "/absolute/path/to/db-mcp",
    "env": { "DATABASE_URL": "sqlite:///absolute/path/to/data.db" }
  }
}
```

### OpenCode

`~/.config/opencode/opencode.json` (глобально) или `opencode.json` в корне проекта:

```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "db": {
      "type": "local",
      "command": ["/absolute/path/to/db-mcp"],
      "environment": {
        "DATABASE_URL": "postgres://user:pass@localhost:5432/mydb"
      }
    }
  }
}
```

Для HTTP-режима (сервер запущен отдельно):

```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "db": {
      "type": "remote",
      "url": "http://127.0.0.1:8080/mcp"
    }
  }
}
```

### Несколько баз

Либо один сервер с `--config` (см. [ниже](#несколько-баз-в-одном-процессе)), либо отдельный сервер на каждую БД:

```json
{
  "mcpServers": {
    "pg-prod": {
      "command": "/path/to/db-mcp",
      "env": { "DATABASE_URL": "postgres://ro:***@prod-host/app" }
    },
    "sqlite-local": {
      "command": "/path/to/db-mcp",
      "env": { "DATABASE_URL": "sqlite:///home/me/notes.db" }
    }
  }
}
```

## Установка

### Быстрая установка (Linux и macOS Apple Silicon)

```bash
curl --proto '=https' --tlsv1.2 -sSf https://raw.githubusercontent.com/zeslava/db-mcp/main/install.sh | sh
```

Скрипт автоматически определяет ОС и архитектуру, скачивает последний релиз, проверяет контрольную сумму и по умолчанию устанавливает бинарник в `~/.local/bin` (без `sudo`). Переопределить путь установки можно переменной `INSTALL_DIR`:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://raw.githubusercontent.com/zeslava/db-mcp/main/install.sh \
  | INSTALL_DIR=/usr/local/bin sh
```

### Из релизов вручную

Готовые бинарники для Linux (x86_64, aarch64), macOS (arm64) и Windows (x86_64) публикуются на [странице Releases](https://github.com/zeslava/db-mcp/releases).

```bash
TARGET=x86_64-unknown-linux-gnu
curl -sSL "https://github.com/zeslava/db-mcp/releases/latest/download/db-mcp-${TARGET}.tar.gz" \
  | tar -xz
install -m 755 "db-mcp-${TARGET}/db-mcp" "$HOME/.local/bin/db-mcp"
```

Проверка контрольной суммы:

```bash
curl -sSL -O "https://github.com/zeslava/db-mcp/releases/latest/download/db-mcp-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "db-mcp-${TARGET}.tar.gz.sha256"
```

Старые релизы остаются на странице Releases как история, но ассеты у них удаляются — используйте `latest/download/...`.

### Из исходников

```bash
cargo build --release
# бинарник: ./target/release/db-mcp
```

## Запуск

URL передаётся флагом `--database-url` или переменной `DATABASE_URL`. Схема URL определяет, какой адаптер инициализируется.

```bash
db-mcp --database-url postgres://user:pass@localhost:5432/mydb
db-mcp --database-url mysql://user:pass@localhost:3306/mydb
db-mcp --database-url sqlite:///absolute/path/to/data.db
db-mcp --database-url clickhouse://default:pass@localhost:9000/default
db-mcp --database-url clickhouses://user:pass@host.cloud:9440/default
db-mcp --database-url clickhouse+http://default:pass@localhost:8123/default
db-mcp --database-url clickhouse+https://user:pass@host.cloud:8443/default
DATABASE_URL=sqlite::memory: db-mcp
```

Чтобы не держать креденшелы в конфиге клиента, URL можно положить в env-файл и передать его через `--env-file` или `ENV_FILE`:

```bash
echo 'DATABASE_URL=postgres://user:pass@localhost:5432/mydb' > ~/.config/db-mcp.env
db-mcp --env-file ~/.config/db-mcp.env
ENV_FILE=~/.config/db-mcp.env db-mcp
```

Переменные, уже заданные в окружении, приоритетнее значений из файла.

Проверить подключение ко всем базам без запуска MCP-сервера (`SELECT 1`, код выхода 0 или 1):

```bash
db-mcp --env-file ~/.config/db-mcp.env --check
```

### Несколько баз в одном процессе

Через JSON-конфиг (`--config` / `DB_MCP_CONFIG`, взаимоисключающе с `DATABASE_URL`):

```json
{
  "databases": {
    "billing": {
      "url": "postgres://ro:${BILLING_PASS}@billing-db:5432/billing",
      "description": "платежи, инвойсы, подписки"
    },
    "auth": {
      "url_env": "AUTH_DATABASE_URL",
      "description": "пользователи, сессии, роли"
    }
  }
}
```

```bash
db-mcp --config db-mcp.json --env-file .env
```

- `url` поддерживает подстановку `${VAR}`; `url_env` берёт URL целиком из переменной. Нужно ровно одно из двух. Секреты можно держать в `--env-file`, а конфиг — коммитить.
- `description` попадает в instructions сервера и в `list_databases` — по нему модель выбирает, куда идти с запросом. Пишите, какие данные лежат в базе.
- Ко всем базам сервер подключается при старте; если хоть одна недоступна, он не запускается.
- Если баз больше одной, параметр `database` в тулзах обязателен; без него или с неизвестным именем вернётся ошибка со списком доступных.
- При `DATABASE_URL` база одна и называется `default`; `database` можно не передавать.

### HTTP-режим

По умолчанию сервер работает через stdio. Для Streamable HTTP:

```bash
db-mcp --transport http --bind 127.0.0.1:8080
# или MCP_TRANSPORT=http MCP_BIND=127.0.0.1:8080
```

Эндпоинт — `http://<bind>/mcp`. Подключение к каждой базе одно на процесс и общее для всех сессий; при `--config` любой клиент видит все сконфигурированные базы.

Сервер проверяет заголовок `Host` (защита от DNS rebinding): по умолчанию принимаются только `localhost`, `127.0.0.1`, `::1`. При прослушивании внешнего интерфейса задайте свои хосты через `--allowed-hosts` / `MCP_ALLOWED_HOSTS` (через запятую, допускается `host:port`).

Аутентификации в HTTP-режиме нет — не открывайте порт наружу без reverse proxy с авторизацией.

Логи — в stderr, JSON-RPC — в stdout. Уровень логов через `RUST_LOG` (например, `RUST_LOG=debug`).

## Tools

Тулзы общие для всех движков. Все, кроме `list_databases`, принимают `database?: string` — обязателен, если баз больше одной.

| Tool | Параметры | Описание |
|------|-----------|----------|
| `list_databases` | — | Сконфигурированные базы: `name`, `engine`, `description`. |
| `query` | `sql: string` | Выполняет SELECT, возвращает JSON-массив строк. Не-SELECT запросы отклоняются. |
| `explain` | `sql: string`, `analyze?: bool` | План выполнения SELECT. `analyze=true` → `EXPLAIN ANALYZE` (реально выполняет запрос): PG и MySQL 8.0.18+; ClickHouse отдаёт ошибку, SQLite игнорирует (всегда `EXPLAIN QUERY PLAN`). |
| `list_tables` | — | Список пользовательских таблиц. |
| `describe_table` | `table: string`, `schema?: string` | Колонки, типы, nullability. Дефолт `schema`: PG → `public`, MySQL → текущая БД, SQLite → не используется. |

### Преобразование типов

#### PostgreSQL

`query` использует текстовый протокол PostgreSQL (`simple_query`), поэтому поддерживается любой тип. Пост-обработка:

- `bool` → JSON `true` / `false`
- `int2` / `int4` / `int8` / `oid` → JSON number
- `float4` / `float8` → JSON number
- `json` / `jsonb` → распарсенный JSON
- остальное (`uuid`, `numeric`, `date`, `time`, `timestamp[tz]`, `interval`, `inet`, `cidr`, `macaddr`, `bytea`, массивы, `range`, композитные типы, `enum`, геометрические, `tsvector`, `hstore`, …) — строка в каноническом представлении PostgreSQL.
- `NULL` → JSON `null`.

#### MySQL

- `TINYINT`/`SMALLINT`/`MEDIUMINT`/`INT`/`BIGINT` → JSON number (signed/unsigned по типу)
- `FLOAT`/`DOUBLE` → JSON number (NaN/Inf → `null`)
- `DECIMAL`/`NUMERIC` → строка (точность сохраняется)
- `JSON` → распарсенный JSON
- `CHAR`/`VARCHAR`/`TEXT`/`ENUM`/`SET` → строка
- `BINARY`/`VARBINARY`/`BLOB` → строка `\x<hex>` если не валидный UTF-8
- `DATE` → `YYYY-MM-DD`
- `DATETIME`/`TIMESTAMP` → `YYYY-MM-DD HH:MM:SS[.ffffff]`
- `TIME` → `[-]HH:MM:SS[.ffffff]`
- `NULL` → JSON `null`.

#### SQLite

- `INTEGER` → JSON number
- `REAL` → JSON number (NaN/Inf → `null`)
- `TEXT` → JSON string
- `BLOB` → строка `\x<hex>`
- `NULL` → JSON `null`.

`describe_table` для SQLite использует `PRAGMA table_info`; параметр `schema` игнорируется (SQLite оперирует базами через `ATTACH`, а не схемами).

#### ClickHouse

Два транспорта:

| Схема | Транспорт | Порт по умолчанию |
|-------|-----------|-------------------|
| `clickhouse://`, `clickhouse+native://`, `ch://` | native | 9000 |
| `clickhouses://`, `clickhouse+natives://`, `chs://` | native + TLS | 9440 |
| `clickhouse+http://` | HTTP | 8123 |
| `clickhouse+https://` | HTTPS | 8443 |

Native-бэкенд (`klickhouse`) собирается под фичей `clickhouse-native` (включена по умолчанию); при сборке без неё схемы `clickhouse://` / `ch://` / `chs://` уходят в HTTP-бэкенд, как раньше. HTTP-бэкенд использует формат `JSONEachRow` с `output_format_json_quote_64bit_integers=0`. Тип-маппинг — родной для ClickHouse:

- `Int*` / `UInt*` (включая 64-битные) → JSON number
- `Float32` / `Float64` → JSON number (NaN/Inf → строка)
- `Decimal*` → JSON number
- `String` / `FixedString` / `UUID` / `Enum*` → строка
- `Date` / `DateTime[64]` → строка в каноническом формате CH
- `Array(T)` → JSON array, `Map(K,V)` / `Tuple(...)` / `JSON` → JSON object/array
- `Nullable(T)` → значение либо `null`; в `describe_table` колонка помечается `nullable=true`, тип отдаётся как `Nullable(T)`.

`describe_table` читает `system.columns`; `schema` опционален — без него используется текущая БД из `currentDatabase()`. `list_tables` исключает `system`, `information_schema`, `INFORMATION_SCHEMA`.

### Примеры

```jsonc
// query
{ "sql": "SELECT id, email FROM users WHERE created_at > now() - interval '7 days' LIMIT 10" }

// describe_table (PG)
{ "table": "orders", "schema": "public" }

// describe_table (MySQL — schema опционален, по умолчанию текущая БД)
{ "table": "orders" }

// describe_table (SQLite)
{ "table": "orders" }
```

## Рекомендации по безопасности

- Для PostgreSQL — отдельная роль с правами только `SELECT`:
  ```sql
  CREATE ROLE mcp_ro LOGIN PASSWORD '***';
  GRANT CONNECT ON DATABASE mydb TO mcp_ro;
  GRANT USAGE ON SCHEMA public TO mcp_ro;
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO mcp_ro;
  ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO mcp_ro;
  ```
- Для SQLite — открывайте read-only копию файла или используйте файловые права; серверная фильтрация по `SELECT` — защита от случайностей, не от обхода (CTE с `INSERT ... RETURNING` отклоняются, но полагаться только на это не стоит).
- HTTP-режим не аутентифицирует клиентов — слушайте `127.0.0.1` или ставьте перед ним прокси с авторизацией.
- Не коммитьте `DATABASE_URL` с реальными креденшелами в конфиги клиентов, попадающие в git.

## Интеграционные тесты

E2E-тесты поднимают контейнер с БД через [`testcontainers`](https://crates.io/crates/testcontainers), накатывают миграцию, запускают `db-mcp` как stdio-сервис и дёргают tools через MCP-клиента. Требуется работающий Docker (для SQLite контейнер не нужен).

```bash
cargo test --test integration -- --ignored
# отдельный движок:
cargo test --test integration postgres -- --ignored
```

Тесты помечены `#[ignore]`, поэтому обычный `cargo test` их не запускает.

## Отладка

```bash
RUST_LOG=debug DATABASE_URL=postgres://... db-mcp
```

Из клиента смотрите его логи (Claude Desktop: `~/Library/Logs/Claude/mcp*.log`).
