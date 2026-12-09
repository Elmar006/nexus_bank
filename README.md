# NEXUS

## Backend Architecture & Engineering Specification

> Микросервисное транзакционное ядро для виртуальных денежных средств.  
> **Редакция:** 1.0 · **Статус:** проект архитектуры · **Язык:** Go  
> **Назначение:** самостоятельная реализация, проверка конкурентной корректности и устойчивости к отказам.

| Архитектурный параметр | Решение |
| :--- | :--- |
| Топология | 4 доменных микросервиса + API Gateway |
| Синхронный транспорт | gRPC / Protocol Buffers |
| Публичный интерфейс | REST / JSON over HTTP |
| Источник финансовой истины | PostgreSQL, принадлежащая Ledger Service |
| Асинхронный транспорт | Redis Streams, восстановление из PostgreSQL |
| Модель финансов | Double-entry ledger, одна валюта, целочисленные суммы |
| Модель согласованности | ACID внутри Ledger; eventual consistency между сервисами |
| Модель доставки событий | At-least-once, дедупликация на стороне потребителей |
| Развёртывание | Docker Compose, один PostgreSQL, один Redis |

**Главный принцип:** деньги изменяются только в Ledger Service. Остальная система может временно не знать о результате операции, но не имеет права самостоятельно интерпретировать отсутствие ответа как отсутствие списания.

---

## Содержание

1. [Границы проекта и архитектурные решения](#01--границы-проекта-и-архитектурные-решения)
2. [Топология и границы сервисов](#02--топология-и-границы-сервисов)
3. [Доменная модель и финансовые инварианты](#03--доменная-модель-и-финансовые-инварианты)
4. [Ledger Service](#04--ledger-service)
5. [Transfer Service](#05--transfer-service)
6. [Событийная шина, Outbox и Inbox](#06--событийная-шина-outbox-и-inbox)
7. [Statement Service](#07--statement-service)
8. [Notification Service](#08--notification-service)
9. [API Gateway и контракты](#09--api-gateway-и-контракты)
10. [Хранилища, индексы и миграции](#10--хранилища-индексы-и-миграции)
11. [Go: конкурентность и производительность](#11--go-конкурентность-и-производительность)
12. [Безопасность](#12--безопасность)
13. [Отказоустойчивость и восстановление](#13--отказоустойчивость-и-восстановление)
14. [Наблюдаемость и нагрузочные испытания](#14--наблюдаемость-и-нагрузочные-испытания)
15. [Репозиторий и развёртывание](#15--репозиторий-и-развёртывание)
16. [Каталог паттернов и алгоритмов](#16--каталог-паттернов-и-алгоритмов)
17. [План реализации и критерии приёмки](#17--план-реализации-и-критерии-приёмки)
18. [Технические источники](#18--технические-источники)

---

## 01 / Границы проекта и архитектурные решения

### 1.1. Функциональная область

NEXUS предоставляет создание виртуальных счетов, тестовое пополнение, переводы между счетами, получение баланса, выписки, агрегированную статистику и асинхронные уведомления. Каждый перевод имеет устойчивый идентификатор и прослеживаемый жизненный цикл.

| Входит в реализацию | Не входит в реализацию |
| :--- | :--- |
| Внутренние переводы между счетами | Реальные деньги, эквайринг, банковские интеграции |
| Виртуальное пополнение через системный счёт | Конвертация валют, проценты, комиссии, кредитование |
| Блокировка счёта, контроль доступности средств | Резервирование средств и частичное исполнение |
| Журнал проводок, история и сверка | Отмена завершённого перевода, возвраты и chargeback |
| Идемпотентность, повторные попытки, восстановление | Двухфазный commit, распределённые транзакции |
| Изолированные БД и независимые сервисы | Kubernetes, service mesh, отдельный Identity Service |
| Тестовый JWT и HTTP-webhook | Полноценная IAM-платформа, KYC/AML, frontend |

Это учебная финансовая система, не готовая к эксплуатации с реальными денежными средствами. Масштабирование до банковской инфраструктуры потребует отдельного проектирования безопасности, аудита, репликации, регулирования и эксплуатации.

### 1.2. Архитектурные решения (ADR)

| ADR | Выбранное решение | Причина / компромисс |
| :--- | :--- | :--- |
| 001 | Single Writer для финансового домена | Один владелец денег; Ledger может иметь несколько реплик процесса с общей БД, а не один поток исполнения |
| 002 | Database per Service | Независимость данных и миграций. На старте один физический PostgreSQL, четыре логические базы и отдельные роли |
| 003 | REST снаружи, gRPC внутри | Удобный клиентский API и типизированные внутренние контракты |
| 004 | Асинхронный перевод | HTTP `202` после durable acceptance, затем исполнение; клиенту доступен статус |
| 005 | Локальная ACID-транзакция для проводок | Нет распределённого списания по двум сервисам, нет Saga для перемещения денег |
| 006 | Signed double-entry ledger | Каждая финансовая операция порождает уравновешенную пару проводок |
| 007 | PostgreSQL row locks | Простая проверяемая сериализация конфликтующих операций без Redis-lock |
| 008 | Durable Outbox + подтверждения потребителей | События восстанавливаются даже после потери Redis; повышенная надёжность ценой дополнительной таблицы и RPC |
| 009 | CQRS-проекция Statement | Чтение истории не нагружает таблицы финансового ядра; допускается задержка проекции |
| 010 | Bounded concurrency | Ограничение пулов, очередей, таймаутов и retry; отказ от неограниченного числа горутин |
| 011 | Модульный монорепозиторий | Один репозиторий, независимые бинарники, Go-модули и циклы миграций |

Не использовать Event Sourcing как обязательную архитектуру всего проекта: журнал проводок является неизменяемым финансовым журналом, а баланс — транзакционно поддерживаемым агрегатом. Сервис Transfer хранит обычную state machine.

### 1.3. Нефункциональные требования

- Ни один повтор команды с тем же идентификатором не создаёт второе денежное движение.
- Принятая команда сохраняется до её исполнения или явного разрешения результата.
- Финансовое ядро работает при недоступности Redis, Statement и Notification.
- Порядок блокировок един для всех финансовых операций.
- Базы данных сервисов недоступны другим сервисам напрямую.
- Все очереди, размеры входных сообщений и число фоновых исполнителей ограничены.
- Деградация читающих и уведомительных сервисов не вызывает каскадного отказа Ledger.

---

## 02 / Топология и границы сервисов

```mermaid
flowchart TB
    C[Client / CLI] -->|REST JSON| G[API Gateway]
    G -->|gRPC| T[Transfer Service]
    G -->|gRPC| L[Ledger Service]
    G -->|gRPC| S[Statement Service]
    G -->|gRPC| N[Notification Service]
    T -->|Execute / GetOperation| L
    S -->|CheckAccountAccess / AckEvent| L
    N -->|AckEvent| L
    T --- TD[(transfer_db)]
    L --- LD[(ledger_db)]
    S --- SD[(statement_db)]
    N --- ND[(notification_db)]
    L -->|Outbox relay| R[(Redis Streams)]
    R -->|statement-v1 group| S
    R -->|notification-v1 group| N
    S <-->|Versioned cache| RC[(Redis Cache)]
    N -->|Signed HTTP webhook| W[Test receiver]
```

Redis Cache и Redis Streams — разные логические назначения одного Redis в локальной инфраструктуре, не обязательные отдельные серверы.

### 2.1. Владение данными

| Сервис | Источник истины | Запрещённая ответственность |
| :--- | :--- | :--- |
| Gateway | Нет доменной БД | Балансы, финансовые решения, хранение переводов |
| Ledger | Счета, операции, проводки, баланс, финансовые события | Доставка webhook, внешняя аналитика |
| Transfer | Команды перевода, workflow, состояния, lease | Самостоятельное изменение баланса |
| Statement | Производная история и агрегаты, версия проекции | Авторизация по устаревшим данным, изменение средств |
| Notification | Уведомления, задачи доставки, попытки | Принятие финансовых решений |

**Правило границы:** межсервисный доступ только по контракту. Не допускаются общие ORM-модели, прямые SQL-запросы в чужую базу, cross-service foreign keys и shared repositories.

### 2.2. Dependency direction

```text
transport / worker
        |
        v
application (use cases)
        |
        v
domain (invariants, types, state machine)
        ^
        |
infrastructure (PostgreSQL, Redis, gRPC clients)
```

Репозиторные интерфейсы объявляются там, где они потребляются; реализация находится в инфраструктурном слое. Не создавать отдельный interface для каждого struct без необходимости подмены или архитектурной границы. Domain не импортирует pgx, Redis, generated protobuf или HTTP.

---

## 03 / Доменная модель и финансовые инварианты

### 3.1. Базовые типы

| Тип | Представление | Ограничение |
| :--- | :--- | :--- |
| `AccountID` | UUID | Неизменяемый идентификатор счёта |
| `TransferID` | UUID | Выдаётся Transfer при приёме команды |
| `OperationID` | UUID | Устойчивый ID результата Ledger; для перевода равен `TransferID` |
| `EventID` | UUID | Стабилен при любом replay; не равен Redis stream ID |
| `PrincipalID` | UUID | Идентификатор владельца/инициатора |
| `AmountMinor` | Go `int64`, PostgreSQL `BIGINT` | Положительная сумма в копейках; никаких `float32/64` |
| `Currency` | `RUB` | Одна валюта; межвалютные операции запрещены |
| `AccountVersion` | `BIGINT` | Возрастает на единицу при каждой финансовой проводке по счёту |
| `Timestamp` | UTC, `TIMESTAMPTZ` | Серверное время; не использовать как доказательство порядка commit |

Публичный JSON передаёт `amount_minor` и `balance_minor` десятичными строками, внутренний protobuf — `int64`. Это сохраняет точность независимо от клиентского языка.

Для учебного профиля: максимум одной операции `1_000_000_000_000` копеек, клиентского баланса `1_000_000_000_000_000` копеек. Системный счёт допускает отрицательный баланс в пределах симметричной границы. Проверять переполнение до сложения/вычитания; при вычислении сумм множества проводок в SQL использовать `NUMERIC` (`SUM(BIGINT)` в PostgreSQL возвращает `NUMERIC`). Все числовые лимиты конфигурируемы лишь в рамках представимого диапазона и не изменяются произвольно после запуска.

### 3.2. Double-entry ledger

Ledger использует знаковые изменения баланса в единой валюте, а не универсальный бухгалтерский план счетов. `delta_minor < 0` уменьшает баланс, `delta_minor > 0` увеличивает. Термины «дебет» и «кредит» не используются как синонимы произвольного знака.

| Счёт | До перевода | Проводка | После перевода |
| :--- | ---: | ---: | ---: |
| A | 1 000 000 | −250 000 | 750 000 |
| B | 500 000 | +250 000 | 750 000 |
| **Сумма** | **1 500 000** | **0** | **1 500 000** |

```text
For every posted journal J:
    count(entries(J)) = 2
    sum(entry.delta_minor for entry in entries(J)) = 0
    abs(entry.delta_minor) = J.amount_minor
    entry.currency = J.currency

For every account A:
    A.balance_minor = sum(entry.delta_minor where account_id = A.id)
    A.kind == CUSTOMER  => A.balance_minor >= 0

For every currency C:
    sum(account.balance_minor where currency = C) = 0
```

Последний инвариант включает системный счёт эмиссии. Например, тестовое пополнение на 10 000 копеек создаёт `ISSUANCE: -10000` и `CUSTOMER: +10000`, а не деньги из неучтённого источника. При обычном переводе сумма клиентских балансов сохраняется. Начальные балансы всех счетов равны нулю.

### 3.3. Инварианты и механизмы защиты

| ID | Инвариант | Механизм |
| :--- | :--- | :--- |
| F-01 | Нулевая сумма проводок и ровно две записи на операцию | Одна SQL-транзакция; deferred constraint triggers на journal/entries |
| F-02 | Нет отрицательного клиентского остатка | Проверка под row lock + DB CHECK |
| F-03 | Баланс совпадает с суммой проводок | Атомарное обновление + периодическая сверка |
| F-04 | Одна операция — не более одного журнала | `UNIQUE(operation_id)` |
| F-05 | Проводки не изменяются и не удаляются | Ограниченные grants, append-only таблицы |
| F-06 | Только допустимый владелец инициирует списание | Проверка субъекта под блокировкой счёта |
| F-07 | Запрещены self-transfer, смешение валют и нулевые суммы | Доменная валидация + CHECK, FK и проверка при commit |
| F-08 | Повтор команды не меняет её зафиксированный результат | Durable idempotency key + fingerprint |
| F-09 | Блокировка счёта исключает новые движения по нему | Единый протокол блокировки строк при смене статуса и переводе |
| F-10 | Каждое проведённое движение имеет durable event | Transactional Outbox в той же транзакции |

Обычный `CHECK` не может надёжно проверять сумму нескольких строк. Для межстрочных инвариантов использовать deferred constraint triggers, проверяющие итоговое состояние журнала на commit, включая существование двух строк, соответствие счетов, валюты, типа и суммы. Создание журнала без проводок также должно активировать проверку. Материализованный баланс защищается протоколом единственной записи и сверкой, а не декларацией `CHECK` на другой таблице.

---

## 04 / Ledger Service

### 4.1. Ответственность

Ledger — единственный authoritative writer для счетов и финансовых записей. Он создаёт и блокирует счета, проводит тестовые пополнения и внутренние переводы, возвращает их окончательный результат и актуальный баланс, хранит события для восстановления.

```text
LedgerService
  CreateAccount
  GetAccount / GetBalance
  SetAccountStatus
  Deposit
  ExecuteTransfer
  GetOperation
  CheckAccountAccess
  AckEvent
  ReadEventArchive        # внутренний административный replay
```

`ExecuteTransfer` доступен только Transfer Service. `Deposit` доступен оператору тестовой среды. История публичного пользователя читается из Statement; Ledger не превращается в отчётный сервис. `GetAccount` возвращает `status_version` для условного операторского изменения.

### 4.2. Модель хранения

| Таблица | Ключевые поля |
| :--- | :--- |
| `accounts` | `id PK`, `owner_id`, `kind`, `currency`, `status`, `balance_minor`, `posting_version`, `status_version`, `created_at`, `updated_at` |
| `ledger_operations` | `id PK`, `actor_id`, `kind`, `idempotency_key`, `request_hash`, `outcome`, `result_code`, `result_payload`, `created_at`, `decided_at` |
| `journal_transactions` | `id PK`, `operation_id UNIQUE FK`, `kind`, `currency`, `amount_minor`, `source_account_id FK`, `target_account_id FK`, `recorded_at` |
| `ledger_entries` | `journal_id FK`, `account_id FK`, `delta_minor`, `account_version`, `recorded_at`; PK `(journal_id, account_id)` |
| `outbox_events` | `event_id PK`, `journal_id UNIQUE FK`, `event_type`, `schema_version`, `payload`, `created_at`, `next_publish_at`, `lease_until`, `lease_token`, `publish_attempts` |
| `outbox_deliveries` | `event_id FK`, `consumer_name`, `state`, `acked_at`, `last_error`; PK `(event_id, consumer_name)` |

Для `ledger_operations` дополнительно `UNIQUE(actor_id, kind, idempotency_key)`; для `ledger_entries` — `UNIQUE(account_id, account_version)`. `recorded_at` — время записи, а не строгое глобальное время commit. `owner_id` клиентского счёта неизменяем; системный счёт не имеет клиентского владельца. Удаление счетов запрещено.

Состояния счёта: `ACTIVE`, `BLOCKED`. `BLOCKED` запрещает как входящие, так и исходящие движения в этой модели; чтение владельцем остаётся доступным. Управление статусом — операторская функция с аудитом. Системный счёт эмиссии создаётся миграцией/seed и не блокируется обычным API.

### 4.3. Durable idempotency

Идемпотентность действует на двух независимых уровнях: Transfer защищает приём пользовательской команды; Ledger защищает само финансовое исполнение.

1. Нормализовать команду: тип операции, `actor_id`, исходный/целевой счёт, валюта, целочисленная сумма и иные семантические параметры.
2. Вычислить SHA-256 от канонического, версионированного представления; не включать timestamp, trace ID, случайный request ID.
3. В локальной транзакции Ledger вставить строку `ledger_operations` с уникальным ключом. Для внутренних переводов `id` и ключ — стабильный `TransferID`; для пополнения/создания счёта — ключ клиента в области субъекта и типа, ID сохраняется при первой вставке.
4. При конфликте выполнить отдельный `SELECT` в той же `READ COMMITTED` транзакции. Совпадающий fingerprint возвращает сохранённый outcome и payload; несовпадающий — конфликт ключа. Коллизия UUID с другим scope также является конфликтом, а не разрешением выполнить чужую команду.
5. Новая запись имеет промежуточное состояние только внутри незавершённой SQL-транзакции. Commit допускается только с финальным `POSTED`, `REJECTED` либо `SUCCEEDED` для нефинансового создания счёта или установки статуса.
6. Для бизнес-отказа сохранить причину и commit без проводок. Для инфраструктурной ошибки откатить всю транзакцию.

При отказе из-за недостатка средств тот же ключ всегда возвращает тот же отказ, даже если счёт впоследствии пополнен. Новая пользовательская попытка — новая команда с новым ключом. Не удалять ключи в период, когда возможен повтор. В учебном проекте хранить финансовые ключи бессрочно.

### 4.4. Алгоритм исполнения финансовой операции

**Isolation level:** `READ COMMITTED`. Все денежные изменения сериализуются по конфликтующим счетам через row locks; отдельные операции на непересекающихся счетах могут выполняться параллельно.

```text
POST_TRANSFER(command):
    validate canonical payload and authenticated caller
    BEGIN
    reserve idempotency operation
    if existing:
        return stored decision or key conflict

    ids = sort_unique(source_id, target_id)
    lock account rows in ascending id order (FOR UPDATE)
    validate existence, currency, active status, source ownership
    validate amount, source funds and destination balance limit
    if deterministic business rejection:
        persist immutable REJECTED decision
        COMMIT
        return rejection

    insert journal(operation_id, amount, source, target)
    debit source; increment its posting_version
    credit target; increment its posting_version
    insert two immutable ledger entries with new versions
    insert outbox event and expected consumer delivery rows
    persist immutable POSTED decision
    COMMIT
    return decision
```

Критические требования:

- Все шаги, изменяющие финансовое состояние, выполняются через один `pgx.Tx`.
- Не выполнять сетевые RPC, Redis, HTTP и публикацию событий внутри финансовой транзакции.
- Сначала блокировка, затем чтение/проверка баланса: никаких проверок «достаточно средств» по данным, полученным до блокировки.
- Блокировать обе строки, даже если ожидается отказ по недостатку средств. Все изменения статуса и баланса используют тот же порядок получения блокировок.
- После получения блокировок проверить наличие обеих строк и все доменные условия; `SKIP LOCKED` на финансовых счетах запрещён.
- SQL-ошибка, нарушающая ограничения, означает rollback. Не пытаться продолжать прерванную PostgreSQL-транзакцию.
- Отрицательные балансы допустимы только для `ISSUANCE` при тестовом пополнении. Другие сценарии использования системного счёта отклоняются.

Пример получения блокировок (SQL-эскиз, не готовый репозиторий):

```sql
SELECT id, owner_id, kind, currency, status, balance_minor, posting_version
FROM accounts
WHERE id = ANY($1::uuid[])
ORDER BY id
FOR UPDATE;
```

Встречные операции A → B и B → A берут блокировки в одинаковом порядке. Это устраняет типовой цикл между двумя счетами, но не доказывает невозможность любых deadlock: учитывать дополнительные FK, ограничения и другие пути записи. Обрабатывать `40P01` и при необходимости `40001` повтором **всей** транзакции с тем же идентификатором, ограниченным числом попыток и jitter.

### 4.5. Неопределённый исход commit

```mermaid
sequenceDiagram
    participant W as Transfer Worker
    participant L as Ledger
    participant P as PostgreSQL
    W->>L: ExecuteTransfer(transfer_id=X)
    L->>P: BEGIN + journal + balances + outbox
    L->>P: COMMIT
    P-->>L: Committed
    Note over W,L: Ответ RPC потерян / deadline
    W->>L: GetOperation(X)
    alt Результат существует
        L-->>W: POSTED / REJECTED
    else Не найден или недоступен
        W->>L: ExecuteTransfer(X, тот же payload)
        L-->>W: Durable decision
    end
```

Если PostgreSQL commit вернул неоднозначную сетевую ошибку, исход выясняется новым соединением по `operation_id`. `NOT_FOUND` не доказывает rollback: исходный запрос может ещё выполняться. Повтор с тем же ключом сериализуется уникальным ограничением. Нельзя генерировать новый `OperationID`, менять сумму или возвращать окончательный отказ только из-за таймаута.

### 4.6. Сверка балансов (Reconciliation)

Фоновая административная проверка читает согласованный snapshot Ledger (`REPEATABLE READ`, read-only) и сравнивает:

- `accounts.balance_minor` с суммой `ledger_entries.delta_minor` по каждому счёту;
- нулевую сумму и две проводки для каждого журнала;
- количество и непрерывность версий проводок каждого счёта (`1..posting_version`);
- наличие ровно одного журнала и одного outbox event для каждого `POSTED` результата;
- отсутствие журналов у `REJECTED` результатов;
- наличие записи доставки для каждой обязательной группы потребителей.

При расхождении — ошибка целостности, алерт и диагностика. Не «ремонтировать» баланс автоматическим безусловным `UPDATE`; восстановление требует отдельной контролируемой процедуры. Для учебного объёма достаточно полной сверки по расписанию и команды CLI.

---

## 05 / Transfer Service

### 5.1. Приём команды

Transfer хранит намерение пользователя и отвечает за его исполнение. Сервис не принимает решения о наличии средств на основании кэша или собственной БД.

`POST /v1/transfers`:

1. Проверить аутентификацию и формат запроса, потребовать `Idempotency-Key`.
2. В одной транзакции создать `transfers` со статусом `PENDING`, `transfer_id`, fingerprint и `available_at`.
3. Повтор с тем же `(principal_id, key)` и payload возвращает тот же `transfer_id`; другой payload — HTTP `409`.
4. Вернуть `202 Accepted` только после commit. При неизвестном исходе клиент повторяет исходный запрос с тем же ключом.
5. Worker исполняет сохранённую команду независимо от времени жизни HTTP-запроса.

### 5.2. Finite State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> PROCESSING: claim
    RETRY_WAIT --> PROCESSING: next_attempt_at reached
    PROCESSING --> PROCESSING: expired lease / reclaim
    PROCESSING --> COMPLETED: durable POSTED
    PROCESSING --> REJECTED: durable REJECTED
    PROCESSING --> RETRY_WAIT: transient / unknown result
    PROCESSING --> NEEDS_RECONCILIATION: retry budget exhausted
    NEEDS_RECONCILIATION --> PROCESSING: slow recovery / operator retry
    COMPLETED --> [*]
    REJECTED --> [*]
```

| Состояние | Семантика |
| :--- | :--- |
| `PENDING` | Команда сохранена, исполнение ещё не захвачено |
| `PROCESSING` | Worker владеет временным lease, исход может быть неизвестен |
| `RETRY_WAIT` | Ожидание следующей попытки; отсутствие результата не означает отказ |
| `NEEDS_RECONCILIATION` | Быстрый бюджет исчерпан или контракт нарушен; не финальный финансовый результат |
| `COMPLETED` | Ledger вернул сохранённый `POSTED` |
| `REJECTED` | Ledger вернул сохранённый бизнес-отказ |

Терминальные состояния неизменяемы. Отмена, частичное исполнение и перевод `COMPLETED → REJECTED` запрещены. При нарушении внутреннего контракта (`request_hash` conflict) — блокировка workflow для ручной диагностики, а не ложный финансовый отказ.

### 5.3. Данные и DB-backed queue

`transfers`: `id PK`, `principal_id`, `idempotency_key`, `request_hash`, `source_account_id`, `target_account_id`, `amount_minor`, `currency`, `state`, `attempts`, `available_at`, `lease_owner`, `lease_until`, `lease_token`, `ledger_operation_id`, `result_code`, `created_at`, `updated_at`, `completed_at`.

Уникальность `(principal_id, idempotency_key)` обеспечивает дедупликацию при приёме. Очередь — собственная PostgreSQL Transfer, а не Redis. Отдельная таблица задач для этого workflow не обязательна: одна строка перевода — одна исполняемая команда.

### 5.4. Claim, Lease, Fencing

```sql
WITH picked AS (
    SELECT id
    FROM transfers
    WHERE (state IN ('PENDING', 'RETRY_WAIT', 'NEEDS_RECONCILIATION')
           AND available_at <= clock_timestamp())
       OR (state = 'PROCESSING' AND lease_until <= clock_timestamp())
    ORDER BY available_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $1
)
UPDATE transfers t
SET state = 'PROCESSING',
    lease_owner = $2,
    lease_until = clock_timestamp() + $3::interval,
    lease_token = lease_token + 1,
    attempts = attempts + 1,
    updated_at = clock_timestamp()
FROM picked
WHERE t.id = picked.id
RETURNING t.*;
```

`NEEDS_RECONCILIATION` с нарушенным контрактом получает `available_at = 'infinity'` до вмешательства оператора; неопределённые сетевые исходы переводятся на редкие автоматические попытки. Claim фиксируется короткой транзакцией **до** gRPC-вызова.

Финализация выполняется compare-and-set:

```sql
UPDATE transfers
SET state = $3, result_code = $4, updated_at = clock_timestamp(),
    lease_owner = NULL, lease_until = NULL
WHERE id = $1 AND lease_token = $2 AND state = 'PROCESSING';
```

Это сокращённый эскиз: при успехе дополнительно записать `completed_at` и `ledger_operation_id`; при повторе — `available_at`. Если обновлено `0` строк, worker утратил право изменять workflow и отбрасывает локальный результат. `lease_token` — монотонный fencing token; lease не гарантирует, что старый worker прекратил работу. Двойной вызов Ledger безопасен за счёт устойчивого идентификатора операции, а не lease.

### 5.5. Retry policy

| Причина | Действие |
| :--- | :--- |
| Durable `POSTED` | `COMPLETED` |
| Durable `REJECTED` | `REJECTED` с бизнес-кодом |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, разрыв соединения | Уточнить `GetOperation`; при необходимости повторить ту же команду |
| `RESOURCE_EXHAUSTED` | Backoff, учитывать перегрузку и общий бюджет |
| Непредвиденный `INTERNAL`, ошибка commit | Неопределённый результат; reconciliation |
| Нарушение контракта, несовпадение fingerprint | Операторская диагностика; не повторять изменённую команду |
| Недоступность Transfer DB после ответа Ledger | Оставить операцию для reclaim; повтор вернёт сохранённое решение |

Full jitter для задержки попытки `n`:

```text
cap_n = min(max_delay, base_delay * 2^min(n, safe_exponent))
delay = random_uniform(0, cap_n)
```

Стартовый профиль: `base_delay=250ms`, `max_delay=30s`, до 8 быстрых попыток; далее неопределённые исходы сверяются раз в 60 секунд. Это настройки лаборатории, не SLO. Retry loop находится в Transfer Worker; не включать параллельно бесконтрольные автоматические повторы в gRPC, Gateway и клиентских обёртках.

---
## 06 / Событийная шина, Outbox и Inbox

### 6.1. Семантика доставки

Redis Streams — транспорт, PostgreSQL Ledger — долговременный архив событий. `XADD` не является доказательством обработки потребителем. `XACK` подтверждает сообщение внутри Redis, но не заменяет durable acknowledgement в архитектуре NEXUS.

**Гарантия:** при сохранности PostgreSQL, восстановлении связи и доступности исправных потребителей все необработанные события могут быть повторно доставлены. Доставка допускает дубликаты, не гарантирует глобальный порядок и не обещает exactly-once для внешних эффектов.

### 6.2. Контракт события

Один проведённый журнал порождает одно событие `ledger.posted.v1`. Тип операции (`TRANSFER` или `DEPOSIT`) входит в payload. Отклонённые переводы не создают финансовых событий. `Transfer` хранит собственный результат отказа.

```json
{
  "event_id": "78fc3d05-7d9d-4e8a-a5de-71f7d8bd789b",
  "event_type": "ledger.posted.v1",
  "schema_version": 1,
  "producer": "ledger",
  "occurred_at": "2026-12-09T00:00:00Z",
  "correlation_id": "fbc80f4c-f823-4a01-8771-76bc114739ef",
  "payload": {
    "operation_id": "fbc80f4c-f823-4a01-8771-76bc114739ef",
    "journal_id": "085dfd54-ab5c-4ddb-9b3a-49a677cfedfe",
    "kind": "TRANSFER",
    "currency": "RUB",
    "amount_minor": "250000",
    "entries": [
      {"account_id": "00000000-0000-4000-8000-000000000001", "account_kind": "CUSTOMER", "owner_id": "00000000-0000-4000-8000-000000000011", "delta_minor": "-250000", "account_version": "7"},
      {"account_id": "00000000-0000-4000-8000-000000000002", "account_kind": "CUSTOMER", "owner_id": "00000000-0000-4000-8000-000000000022", "delta_minor": "250000", "account_version": "3"}
    ]
  }
}
```

Пример иллюстративный. Внутренний event payload не содержит JWT, паролей, банковских реквизитов или пользовательских текстов. Поле `owner_id` отсутствует для системного счёта. Время не является глобальной последовательностью событий. Вариант транспорта: JSON-строка с проверяемой схемой, protobuf для внутренних RPC.

Правила эволюции:

- Новые необязательные поля допускаются в рамках `v1` при сохранении прежней семантики.
- Несовместимое изменение — `v2`; миграция потребителей выполняется до прекращения публикации старого контракта.
- Неизвестная версия или некорректный payload отправляется в durable quarantine, а не silently dropped.
- Event ID и исходный payload неизменны при всех попытках доставки; Redis stream ID может меняться.
- Событие является фактом уже проведённой операции, а не командой на списание средств.

### 6.3. Transactional Outbox + durable consumer receipts

```mermaid
sequenceDiagram
    participant L as Ledger
    participant P as ledger_db
    participant R as Redis Streams
    participant S as Statement
    participant D as statement_db
    L->>P: Commit ledger + event + expected receipts
    L->>P: Claim unpublished / unacknowledged events
    L->>R: XADD stable event_id + payload
    R-->>S: XREADGROUP
    S->>D: BEGIN, inbox + projection + receipt job
    S->>D: COMMIT
    S->>L: AckEvent(event_id, statement-v1)
    L->>P: Mark durable receipt ACKED
    L-->>S: OK
    S->>R: XACK
```

В момент commit Ledger создаёт `outbox_events` и две строки `outbox_deliveries`: `statement-v1`, `notification-v1`. Состояния доставки: `PENDING`, `ACKED`. Quarantine остаётся необработанным `PENDING` с отдельным признаком/алертом и управляемым расписанием replay.

Алгоритм relay:

1. Найти события, у которых есть неподтверждённые потребители, наступил `next_publish_at`, а lease свободен или истёк.
2. Захватить небольшой batch через `FOR UPDATE SKIP LOCKED`; увеличить `lease_token`, зафиксировать транзакцию.
3. Выполнить `XADD nexus:ledger:events:v1 * event_id ... payload ...` вне SQL-транзакции.
4. При успехе обновить `next_publish_at` на интервал повторного контроля, например 60 секунд; при ошибке — backoff. Обновлять только при совпадении fencing token.
5. Пока есть неподтверждённые receipts, событие остаётся кандидатом на повторную публикацию. `ACKED` всех обязательных групп прекращает обычный retry.

Если relay упал после `XADD`, повторная публикация создаёт новый Redis ID с тем же event ID. Если Redis потерял весь stream, неподтверждённые события будут опубликованы вновь. Если Redis потерял уже подтверждённое сообщение, повторная доставка не нужна: проекция/уведомление были сохранены в собственной PostgreSQL до подтверждения.

Один stream и две независимые consumer groups. Повтор из-за одной группы может быть получен другой группой; это допустимо, Inbox отфильтрует дубликат. Для учебной нагрузки предпочтительнее такой простой протокол, чем отдельная маршрутизация на каждого подписчика.

### 6.4. Transactional Inbox

Для каждой группы используется собственный consumer process с уникальным instance ID. Новые записи читаются через `XREADGROUP ... STREAMS key >`; зависшие — через `XAUTOCLAIM` с порогом простоя больше ожидаемого времени обработки.

```text
CONSUME(event):
    validate envelope and payload
    BEGIN consumer_db
    inserted = INSERT inbox(event_id, payload_hash) ON CONFLICT DO NOTHING
    if inserted:
        apply durable local effect
        enqueue durable ack_job(event_id)
    else:
        verify stored payload_hash
        ensure receipt retry if not already confirmed
    COMMIT
    try AckEvent(event_id, group)
    if ack succeeded: XACK stream message
    else: leave pending; ack_job retries independently
```

Внутри одной транзакции фиксируются Inbox, локальный эффект и задача отправки receipt. После подтверждения job можно удалить: повторно доставленное событие безопасно создаёт её заново. Если транзакция не зафиксирована, `XACK` запрещён. Если receipt был потерян после commit, независимый receipt worker и повторная доставка завершат протокол. Повтор `AckEvent` идемпотентен. После durable ack допустим сбой перед `XACK`: следующая доставка только подтвердит уже обработанное событие.

`AckEvent` проверяет identity вызывающего сервиса и разрешённое имя группы; Statement не может подтверждать Notification. Неизвестный event ID или группа — ошибка контракта. При разном payload для одного event ID — сигнал повреждения, не молчаливая дедупликация.

### 6.5. Pending, quarantine и replay

| Сценарий | Реакция |
| :--- | :--- |
| Worker умер до commit | PEL reclaim, полная повторная обработка |
| Worker умер после commit | Inbox блокирует повтор эффекта; receipt и XACK восстанавливаются |
| Неизвестная версия события | Сохранить оригинал и ошибку в `quarantined_events`; не отправлять успешный receipt |
| Poison event | Ограничить частоту обработки в consumer DB; после durable quarantine разрешён XACK конкретного сообщения, но не durable success receipt |
| Redis stream исчез | Пересоздать группы с `0-0`; relay публикует события с незакрытыми receipts |
| Проекция потеряна | Административная пересборка из полного архива Ledger, не из усечённого stream |

Для poison event сохраняются количество попыток, причина, первое и последнее время ошибки, `next_retry_at`. Повторные публикации не запускают дорогую обработку до наступления этого времени. Алерт обязателен; окончательная обработка после исправления должна завершиться нормальным Inbox и receipt.

В базовом профиле архив outbox и Inbox хранится бессрочно. Не включать агрессивный `MAXLEN` на `XADD`: усечение stream может затронуть ещё не обработанные записи. При необходимости ограничить объём Redis — обслуживаемое trimming по политике хранения, независимо от восстановления из архива; мониторить pending, незакрытые receipts и потерянные Redis IDs. `AOF` с `appendfsync everysec` уменьшает риск потери транспорта, но не гарантирует сохранение каждого последнего `XADD`.

Для административного replay Ledger предоставляет пагинируемый архив с неизменяемым event ID. Не считать sequence или timestamp глобальным порядком commit. Для гарантированного полного rebuild минимальной реализации: приостановить финансовые записи в maintenance mode, дождаться текущих commit, прочитать фиксированный архив, построить новую проекцию, переключить поколение, возобновить запись. Более сложный онлайн-rebuild с CDC и согласованным watermark оставляется за границами проекта.

---

## 07 / Statement Service

### 7.1. CQRS read model

Statement обрабатывает факты `ledger.posted.v1` и создаёт индексированную историю для каждого клиентского счёта. Системные счета не отображаются в пользовательской выписке. Проекция никогда не становится источником авторитетного баланса.

| Таблица | Ключевые поля |
| :--- | :--- |
| `account_projections` | `account_id PK`, `revision`, `inflow_minor NUMERIC`, `outflow_minor NUMERIC`, `operations_count` |
| `transaction_history` | `account_id`, `journal_id`, `operation_id`, `kind`, `delta_minor`, `counterparty_account_id`, `ledger_version`, `projection_revision`, `recorded_at`; PK `(account_id, journal_id)` |
| `processed_events` | `event_id PK`, `payload_hash`, `processed_at` |
| `receipt_jobs` | `event_id PK`, `next_attempt_at`, `attempts`, `lease_until`, `lease_token` |
| `quarantined_events` | `event_id PK`, `payload`, `reason`, `attempts`, `next_retry_at` |

Применение события — одна локальная SQL-транзакция. Создать проекции отсутствующих счетов, заблокировать затронутые строки в порядке account ID, вставить immutable history, обновить агрегаты и инкрементировать `revision` для каждого счёта. Использовать `NUMERIC` для накопительных оборотов, поскольку оборот за длительный период может превышать размер остатка `int64`.

**Устойчивость к перестановке событий:** использовать аддитивные изменения и уникальные записи журнала, не перезаписывать итоговое состояние абсолютным балансом из последнего пришедшего события. `ledger_version` позволяет обнаруживать пропуски; `projection_revision` — локальная последовательность вставки, независимая от порядка Ledger. Наличие версии 7 при отсутствии версии 6 не блокирует запись 7. При появлении 6 она дополняет проекцию. Контроль полноты сравнивает множество/число версий с текущим `posting_version` Ledger.

### 7.2. Авторизация и консистентность

Перед возвратом выписки Statement обращается в Ledger `CheckAccountAccess` с доверенным субъектом. Владение счётом неизменяемо. Не разрешать запрос на основании того, что в Redis найдено значение. Ledger недоступен — вернуть временную ошибку доступа к сервису, не обходить проверку.

Публичная история и статистика eventually consistent: успешный перевод может уже отображаться в `GetTransfer` и актуальном Ledger balance, но ещё отсутствовать в выписке. Возвращать `projection_revision`, время формирования и явное `consistency=eventual`; не выдавать его за подтверждённый watermark всех финансовых операций. При необходимости клиент сравнивает конкретную операцию по ID.

### 7.3. Keyset pagination и стабильный snapshot

Для первого запроса фиксируется верхняя локальная версия `upper_revision`. Дальнейшие страницы читают только записи с `projection_revision <= upper_revision`; поздно поступившие события с новой ревизией не сдвинут уже начатую выборку. История сортируется по `(recorded_at DESC, journal_id DESC)`.

```sql
SELECT journal_id, operation_id, kind, delta_minor, recorded_at
FROM transaction_history
WHERE account_id = $1
  AND projection_revision <= $2
  AND (recorded_at, journal_id) < ($3, $4)
ORDER BY recorded_at DESC, journal_id DESC
LIMIT $5;
```

Первую страницу выполнять без условия последней пары. В запросе `LIMIT + 1` для определения `has_more`. Курсор подписан HMAC, содержит account ID, principal ID, фильтры, `upper_revision`, последнюю пару, generation проекции, срок действия и версию формата. При смене поколения после rebuild старый курсор отклоняется. Максимум 100 строк на страницу. `OFFSET` не используется в публичной истории.

### 7.4. Cache-aside с версионированными ключами

Кэшируются ограниченные по размеру агрегаты и первая страница популярных запросов; глубокие страницы не кэшируются без доказанной пользы. Баланс для принятия решений не кэшируется.

```text
nexus:statement:v1:{generation}:{account_id}:{revision}:{query_hash}
```

Алгоритм чтения:

1. Авторизовать субъекта через Ledger.
2. Получить текущую `revision` и generation из PostgreSQL Statement.
3. Найти Redis key для этой версии и нормализованных параметров запроса.
4. При cache miss собрать данные и их версию в одном read-only `REPEATABLE READ` snapshot; записать результат в key именно полученной версии.
5. При недоступности Redis читать PostgreSQL напрямую.

Параллельная запись нового события изменяет `revision`; старый кэш больше не будет выбран запросом, прочитавшим новую версию. Это исключает типовую гонку «read stale → invalidate → refill stale» для новых версий. Запрос, начавшийся до изменения версии, может вернуть предшествующий snapshot. Гарантия относится только к состоянию проекции, не к мгновенному состоянию Ledger.

TTL 30–60 секунд с jitter; старые версии удаляются естественным истечением. `singleflight` локально объединяет одинаковые cache misses; контекст первого ожидающего не должен безусловно отменять общий запрос для остальных. Ввести лимит одновременных cache fill. Цена решения — один короткий запрос версии в PostgreSQL на cache hit, осознанный компромисс ради предсказуемой инвалидации. Не использовать Redis для durable `revision`.

---

## 08 / Notification Service

### 8.1. Назначение

Notification принимает финансовые события, формирует локальное уведомление для каждого клиентского счёта и создаёт durable задачу отправки webhook. Получение события и фактический внешний HTTP-запрос — разные стадии.

| Таблица | Ключевые поля |
| :--- | :--- |
| `notifications` | `id PK`, `event_id`, `account_id`, `recipient_id`, `channel`, `payload`, `created_at`, `read_at`; UNIQUE `(event_id, account_id, channel)` |
| `delivery_jobs` | `notification_id PK FK`, `state`, `attempts`, `available_at`, `lease_until`, `lease_token`, `last_error` |
| `delivery_attempts` | `id PK`, `notification_id FK`, `attempt_no`, `lease_token`, `http_status`, `outcome`, `duration_ms`, `created_at` |
| `processed_events` / `receipt_jobs` / `quarantined_events` | Общая семантика Inbox, durable receipts и quarantine |

В одной транзакции Inbox создаёт уведомления и задачи. Успешный `AckEvent` означает, что Notification сохранил ответственность за доставку, а не то, что внешний адресат уже получил webhook.

### 8.2. Delivery worker

Использовать DB-backed очередь с `SKIP LOCKED`, lease, fencing, bounded worker pool и backoff. Сетевые вызовы выполняются вне SQL-транзакций. Статусы: `PENDING`, `PROCESSING`, `RETRY_WAIT`, `DELIVERED`, `DEAD`. Фиксировать итог попытки и новый статус одной локальной транзакцией с проверкой lease token. Старые попытки не могут перезаписать состояние нового владельца.

| Результат | Действие |
| :--- | :--- |
| HTTP `2xx` | `DELIVERED` |
| Сетевая ошибка, timeout, `408`, `429`, `5xx` | Retry с jitter; учитывать разумный ограниченный `Retry-After` |
| Остальные `4xx`, redirect | Permanent delivery failure (`DEAD`) |
| Исчерпан лимит (например, 8 попыток) | `DEAD`; сохранить причину; ручной replay с тем же notification ID |

`DEAD` относится только к уведомлению. Финансовая транзакция не откатывается, даже если все попытки webhook неудачны.

### 8.3. Подпись webhook

```text
X-Nexus-Delivery-Id: <stable notification UUID>
X-Nexus-Timestamp: <unix seconds>
X-Nexus-Signature: v1=<hex HMAC-SHA256>

signed_bytes = ascii(timestamp) + "." + delivery_id + "." + raw_http_body
```

Использовать `hmac.Equal` при проверке MAC, секрет не логировать. Приёмник проверяет допустимое отклонение timestamp (например, 300 секунд) и durable дедупликацию `Delivery-Id`. При повторе ID и смысл payload неизменны; timestamp и подпись вычисляются заново. Если первый HTTP-запрос был обработан, но его ответ потерялся, внешний получатель может увидеть дубликат. Без его собственной идемпотентности exactly-once внешнего эффекта недостижим.

В первой версии URL webhook задаётся конфигурацией для локального тестового получателя, недоступен произвольный пользовательский URL. Разрешить только явно указанный адрес/схему, отключить HTTP redirects, ограничить body ответа, выставить timeout. Для будущих динамических URL обязательна отдельная защита от SSRF, включая DNS rebinding и повторную проверку IP в dialer; простого фильтра строки URL недостаточно.

---

## 09 / API Gateway и контракты

### 9.1. Public REST API

| HTTP | Route | Upstream | Успешный ответ |
| :--- | :--- | :--- | :--- |
| POST | `/v1/accounts` | Ledger | `201` + account |
| GET | `/v1/accounts/{id}` | Ledger | `200` + metadata |
| GET | `/v1/accounts/{id}/balance` | Ledger | `200` + authoritative balance |
| POST | `/v1/accounts/{id}/deposit` | Ledger | `200` + durable POSTED outcome |
| POST | `/v1/accounts/{id}/block` | Ledger | `200` (operator only) |
| POST | `/v1/accounts/{id}/unblock` | Ledger | `200` (operator only) |
| POST | `/v1/transfers` | Transfer | `202` + transfer ID |
| GET | `/v1/transfers/{id}` | Transfer | `200` + state/outcome |
| GET | `/v1/accounts/{id}/transactions` | Statement | `200` + cursor page |
| GET | `/v1/accounts/{id}/statistics` | Statement | `200` + aggregates |
| GET | `/v1/notifications` | Notification | `200` + cursor page |

Создание счёта, пополнение, перевод и изменение статуса требуют `Idempotency-Key`. Block/unblock устанавливает конкретное состояние, а не toggle, и принимает ожидаемую `status_version` (например, через `If-Match`). Ledger сначала проверяет durable idempotency, затем блокирует счёт и сравнивает версию. При несовпадении — durable rejection `STALE_ACCOUNT_STATUS` / HTTP 409; при совпадении — установка состояния и увеличение версии при фактическом изменении. Повтор старого принятого ключа возвращает сохранённый результат, не изменяя более новое состояние.

```http
POST /v1/transfers HTTP/1.1
Authorization: Bearer <access_token>
Idempotency-Key: 72392663-8749-4b89-862c-ebf338b6e012
Content-Type: application/json

{
  "source_account_id": "00000000-0000-4000-8000-000000000001",
  "target_account_id": "00000000-0000-4000-8000-000000000002",
  "amount_minor": "250000",
  "currency": "RUB"
}
```

```http
HTTP/1.1 202 Accepted
Location: /v1/transfers/fbc80f4c-f823-4a01-8771-76bc114739ef
Content-Type: application/json

{
  "transfer_id": "fbc80f4c-f823-4a01-8771-76bc114739ef",
  "status": "PENDING"
}
```

Повтор уже принятого запроса возвращает тот же идентификатор и актуальный статус, даже если операция завершена. Не обещать, что `202` означает успешное списание. Клиент опрашивает `Location`; завершённый отказ возвращается через status resource (`200` + `REJECTED`), не через ошибку чтения.

### 9.2. gRPC contracts

```proto
syntax = "proto3";
package nexus.ledger.v1;

service LedgerService {
  rpc ExecuteTransfer(ExecuteTransferRequest) returns (OperationDecision);
  rpc GetOperation(GetOperationRequest) returns (OperationDecision);
  rpc AckEvent(AckEventRequest) returns (AckEventResponse);
  // Other RPCs defined in separate request/response messages.
}

message ExecuteTransferRequest {
  string operation_id = 1;
  string source_account_id = 2;
  string target_account_id = 3;
  int64 amount_minor = 4;
  string currency = 5;
  string principal_id = 6;
}

message GetOperationRequest { string operation_id = 1; }

message OperationDecision {
  string operation_id = 1;
  Outcome outcome = 2;
  string reason_code = 3;
  string journal_id = 4;
}

enum Outcome {
  OUTCOME_UNSPECIFIED = 0;
  OUTCOME_POSTED = 1;
  OUTCOME_REJECTED = 2;
  OUTCOME_SUCCEEDED = 3;
}

message AckEventRequest {
  string event_id = 1;
  string consumer_name = 2;
}
message AckEventResponse {}
```

Это фрагмент внутреннего контракта, а не полный compilable API всех сервисов. Отдельные `.proto` для `ledger/v1`, `transfer/v1`, `statement/v1`, `notification/v1`; объявить `go_package`, импортировать `google.protobuf.Timestamp` для времени, использовать типизированные enums для стабильных статусов. Удалённые номера и имена полей помечать `reserved`. `UNSPECIFIED` не является валидным бизнес-состоянием.

`principal_id` в ExecuteTransfer берётся из durable команды доверенного Transfer Service, не из произвольного клиентского поля. Ledger самостоятельно проверяет полномочия над исходным счётом. `GetOperation` доступен только разрешённому сервису/субъекту; его данные нельзя выдавать по одному знанию UUID.

### 9.3. Ошибки

| Условие | gRPC | HTTP |
| :--- | :--- | :--- |
| Некорректный формат | `INVALID_ARGUMENT` | 400 |
| Нет/невалидный токен | `UNAUTHENTICATED` | 401 |
| Недостаточно полномочий | `PERMISSION_DENIED` | 403 |
| Ресурс отсутствует или скрыт от субъекта | `NOT_FOUND` | 404 |
| Несовпадение payload при том же key | `ALREADY_EXISTS` + domain code | 409 |
| Синхронная операция не удовлетворяет бизнес-условиям | `FAILED_PRECONDITION` или durable rejection payload | 422; 409 для конфликта версии |
| Исчерпание quota | `RESOURCE_EXHAUSTED` | 429 либо 503 для перегрузки backend |
| Backend недоступен | `UNAVAILABLE` | 503 |
| Deadline upstream | `DEADLINE_EXCEEDED` | 504 |
| Непредвиденная ошибка | `INTERNAL` | 500 |

Для `ExecuteTransfer` детерминированный бизнес-отказ передаётся успешным RPC с durable `REJECTED` и стабильным `reason_code`, не произвольным gRPC status. `INSUFFICIENT_FUNDS`, `ACCOUNT_BLOCKED`, `ACCOUNT_NOT_FOUND`, `SOURCE_FORBIDDEN`, `BALANCE_LIMIT_EXCEEDED` — примеры кодов. Во внешнем API не раскрывать лишние сведения о чужих счетах. Ошибку commit/транспорта не превращать в `REJECTED`.

Стандарт внешней ошибки: `code`, `message`, `request_id`, без внутренних SQL, stack traces и секретов. Один HTTP → gRPC adapter на Gateway, явный маппинг, единая валидация транспорта; повторная доменная валидация обязательна в сервисе-владельце.

### 9.4. Middleware pipeline

```text
Recovery -> Request ID / tracing -> Body and header limits
    -> Authentication -> Rate limiting / overload protection
    -> Route-specific validation -> gRPC upstream -> Response mapping
```

Gateway stateless. Переиспользовать gRPC ClientConn на upstream; не создавать соединение на каждый запрос. Публичные deadlines ограничены, worker использует собственный контекст выполнения. Не переносить отменённый HTTP context в уже принятую durable фоновую задачу.

---

## 10 / Хранилища, индексы и миграции

### 10.1. Physical deployment / logical isolation

Один экземпляр PostgreSQL, четыре отдельные базы: `ledger_db`, `transfer_db`, `statement_db`, `notification_db`. Для каждой БД отдельная migration role и runtime role; `REVOKE CONNECT ... FROM PUBLIC` для доменных баз с явным выдаваемым доступом. Runtime role не владеет таблицами, не создаёт схемы и не отключает constraints/triggers. Ledger journal и event payload доступны только на вставку/чтение через соответствующие grants; изменяемые служебные колонки outbox получают отдельные UPDATE grants.

Физический PostgreSQL остаётся общей точкой отказа и конкуренции за ресурсы. Логическая изоляция — не независимый fault domain. В дальнейшем сервисы можно перемещать на отдельные экземпляры без изменения контрактов.

### 10.2. Индексы

| БД / таблица | Индекс | Назначение |
| :--- | :--- | :--- |
| Ledger `accounts` | `(owner_id, id)` | Списки счетов владельца |
| Ledger `ledger_operations` | UNIQUE `(actor_id, kind, idempotency_key)` | Durable idempotency |
| Ledger `ledger_entries` | UNIQUE `(account_id, account_version)` | Порядок проводок счёта и сверка |
| Ledger `journal_transactions` | UNIQUE `(operation_id)` | Один журнал на операцию |
| Ledger `outbox_events` | `(next_publish_at, event_id)` | Claim relay |
| Ledger `outbox_deliveries` | `(event_id) WHERE state = 'PENDING'` | Проверка незакрытых receipts |
| Transfer `transfers` | UNIQUE `(principal_id, idempotency_key)` | Приём команды |
| Transfer `transfers` | `(available_at, id) WHERE state IN ('PENDING','RETRY_WAIT','NEEDS_RECONCILIATION')` | Очередь готовых задач |
| Transfer `transfers` | `(lease_until, id) WHERE state = 'PROCESSING'` | Reclaim |
| Statement `transaction_history` | `(account_id, recorded_at DESC, journal_id DESC)` | Keyset history |
| Statement `transaction_history` | UNIQUE `(account_id, ledger_version)` | Контроль уникальности версии Ledger |
| Notification `notifications` | `(recipient_id, created_at DESC, id DESC)` | Выборка пользователя |
| Notification `delivery_jobs` | Partial indexes по `available_at` и `lease_until` | Retry и reclaim |

Измерить `EXPLAIN (ANALYZE, BUFFERS)` на синтетических данных. PK/UNIQUE уже создают индексы; не дублировать их. Индексировать FK на дочерней стороне там, где это необходимо для запросов/проверок. Для Statement не вводить BRIN, partitioning, covering indexes до появления обоснования измерениями. При необходимости разделить claim на две индексируемые выборки вместо одного `OR`.

### 10.3. Ограничения SQL

Эскиз базовых ограничений, дополнительно к FK, уникальности и deferred triggers:

```sql
CHECK (currency = 'RUB')
CHECK (kind IN ('CUSTOMER', 'ISSUANCE'))
CHECK (status IN ('ACTIVE', 'BLOCKED'))
CHECK (balance_minor BETWEEN -1000000000000000 AND 1000000000000000)
CHECK (kind <> 'CUSTOMER' OR balance_minor >= 0)
CHECK ((kind = 'CUSTOMER' AND owner_id IS NOT NULL)
    OR (kind = 'ISSUANCE' AND owner_id IS NULL))
CHECK (posting_version >= 0)
CHECK (status_version >= 0)
```

Для journal: `amount_minor > 0`, верхняя граница, `source_account_id <> target_account_id`. Для entries: `delta_minor <> 0`, `account_version > 0`; для системного счёта — единственность по валюте (partial unique index). Все `CHECK`, использующие обязательное поле, сопровождаются `NOT NULL`, иначе SQL `UNKNOWN` может пропустить проверку. Поля неизменяемых команд и результатов защищаются также application write protocol и grants; deferred trigger проверяет, что ни одна новая operation не останется в промежуточном состоянии при commit.

### 10.4. Миграции

- Версионированные SQL migration files отдельно для каждого сервиса, без общей доменной миграции.
- Migration runner выполняется отдельным job до запуска сервисов; runtime не запускает DDL конкурентно на каждой реплике.
- Порядок: базы и роли → таблицы → constraints/triggers → индексы → seed системного счёта.
- Деструктивные изменения — expand/contract; protobuf и события эволюционируют независимо от SQL.
- Seed идемпотентен. Integration tests поднимают пустую БД и выполняют реальные миграции.

---

## 11 / Go: конкурентность и производительность

### 11.1. Базовый стек

| Компонент | Реализация |
| :--- | :--- |
| HTTP | `net/http`, стандартный `ServeMux` или компактный router |
| RPC | `google.golang.org/grpc`, generated protobuf |
| PostgreSQL | `pgx/v5`, `pgxpool`, явные SQL-запросы |
| Redis | `go-redis/v9`, Streams и cache-aside |
| Logging | `log/slog`, JSON handler |
| Context / concurrency | `context`, `sync`, `golang.org/x/sync/errgroup`, `singleflight` |
| Metrics / tracing | Prometheus client, OpenTelemetry |
| Migrations | SQL + выбранный migration runner |

Фиксировать версии Go, образов и зависимостей в `go.mod`, `go.sum`, Dockerfile и Compose; не использовать плавающий `latest`. Выбор конкретных patch-версий оставить на начало реализации. ORM не нужен: критические транзакции должны быть явно читаемы и проверяемы.

### 11.2. Worker pool / bounded execution

```text
scheduler -> claim up to free worker slots -> bounded channel -> N workers
                     ^                                       |
                     +--------------- capacity ---------------+
```

- Размер claim batch не превышает доступную исполнительную ёмкость; задача не должна провести весь lease в локальной очереди.
- Ограниченный buffered channel, фиксированное число workers. Не создавать `go func` для каждого сообщения без admission control.
- `errgroup.WithContext` управляет жизненным циклом компонентов; обычная ошибка отдельной задачи не завершает весь процесс.
- Каждый claim, RPC, DB operation и HTTP request ограничен контекстом; таймеры очищаются, блокирующие receive/select учитывают shutdown.
- `pgxpool` создаётся один раз на сервис; суммарный размер пулов всех реплик должен укладываться в лимит PostgreSQL с резервом для миграций/операторов.
- Не удерживать connection во время внешних RPC, backoff или блокирующего чтения Redis. У Redis Streams выделить пул для блокирующих операций либо обеспечить резерв соединений для обычных команд.

### 11.3. Стартовый профиль ресурсов

| Параметр | Начальное значение | Ограничение / обоснование |
| :--- | ---: | :--- |
| Ledger `pgxpool.MaxConns` | 12 | Конкурентные финансовые транзакции + relay |
| Transfer / Statement / Notification | 8 на сервис | Суммарно 36 runtime connections при одной реплике каждого |
| Transfer workers | 4 | Не создавать чрезмерный contention на Ledger |
| Ledger relay workers | 2 | Batch до 16 с учётом длительности lease |
| Statement consumers | 2 | Обработка независимых счетов; `COUNT` ограничен свободными слотами |
| Notification delivery workers | 4 | Отдельно от event consumer |
| DB statement timeout | 2 s | Настраивать после load test |
| DB lock timeout для posting | 500 ms | При перегрузке возвращаться к retry, не ждать бесконечно |
| Worker gRPC deadline | 3 s | Оставляет запас сверх server DB budget |
| Gateway upstream deadline | 3 s | Внешний HTTP budget больше внутреннего |
| Transfer lease | 15 s | Выше бюджета RPC и финализации; reclaim безопасен даже при паузе |
| Notification HTTP timeout | 5 s | Ограничить время внешней доставки |
| Poll interval | 100–250 ms | Пустые циклы с jitter и backoff |

Это стартовые настройки локальной разработки, а не результаты бенчмарка. Таймауты согласовываются по критическому пути; не суммировать retry без общего бюджета. При необходимости lease renewal выполняется условным UPDATE по token, но на коротких задачах достаточно lease с запасом и корректного fencing. Долгий stop-the-world/сетевой сбой не должен нарушать денежную идемпотентность.

### 11.4. Backpressure и алгоритмические оптимизации

| Узел | Подход | Ограничение |
| :--- | :--- | :--- |
| Gateway | Bounded in-flight requests, token bucket per principal | Квота не гарантирует авторизацию и корректность денег |
| Ledger | Короткие row-lock transactions | Hot account ограничивает throughput конфликтующих операций |
| Transfer | Indexed claim batch + worker pool | FIFO лишь приблизительный; контролировать возраст старых задач |
| Outbox | Batch claim, bounded publish pipeline | Не принимать pipeline за транзакцию PostgreSQL + Redis |
| Statement | Keyset, materialized aggregates, cache-aside, singleflight | Не читать кэш как финансовую истину |
| Notification | Reused HTTP Transport, bounded per-destination concurrency | Slow receivers изолировать от других задач |

Для token bucket использовать монотонное время процесса, ограничивать размер map ключей, удалять истёкшие записи. Локальный limiter действует на реплику; глобальная строгая квота потребует распределённого алгоритма (например, атомарного Redis script), но не нужна в первоначальном профиле. Если сервис перегружен — быстрый контролируемый отказ, а не бесконечная очередь запросов.

Не использовать `unsafe`, `fasthttp`, custom allocators, lock-free структуры, ручное pooling protobuf-объектов и `sync.Pool` без профиля. Основная стоимость денежного пути — DB round trips, ожидание row locks, durable commit и конкуренция за горячие счета. Сначала оптимизировать эти факторы. Не выключать `fsync`, `synchronous_commit` или ограничения целостности ради красивого RPS.

### 11.5. Graceful shutdown

1. Получить `SIGTERM`, снять readiness и остановить приём новых запросов/claim.
2. Завершить HTTP через `Server.Shutdown`, gRPC через `GracefulStop` с ограниченным fallback на `Stop`.
3. Дать уже захваченным задачам ограниченный grace period; durable pending/lease должны восстанавливаться после принудительного завершения.
4. Остановить consumer loops, не подтверждать незакоммиченные события.
5. Закрыть gRPC clients, Redis clients и pgxpool после завершения работников.

---
## 12 / Безопасность

### 12.1. Trust boundaries

```mermaid
flowchart LR
    U[Untrusted client] -->|User access token| G[Public Gateway]
    subgraph Internal[Private service network]
        G -->|Service identity + verified user token| T[Transfer]
        G -->|Service identity + verified user token| L[Ledger]
        G -->|Service identity + verified user token| S[Statement]
        G -->|Service identity + verified user token| N[Notification]
        T -->|Service identity + durable actor| L
        S -->|Service identity + user token or receipt| L
        N -->|Service identity + receipt| L
    end
    subgraph Data[Private data network]
        P[(PostgreSQL)]
        R[(Redis)]
    end
    T --- P
    L --- P
    S --- P
    N --- P
    L --- R
    S --- R
    N --- R
```

Только Gateway публикуется на host. PostgreSQL, Redis и внутренние gRPC endpoints доступны в изолированной сети Compose. Для локальной лаборатории допустим plaintext внутри приватной сети с отдельными service credentials; за пределами локальной машины требуется TLS, предпочтительно mTLS для межсервисных соединений.

### 12.2. Аутентификация и авторизация

- Тестовые пользовательские JWT подписываются отдельным dev CLI ключом RS256. Gateway и сервисы, обрабатывающие пользовательские запросы, проверяют алгоритм по allowlist, подпись, `iss`, `aud`, `exp`, `nbf`, `sub`; `role` берётся только из доверенного токена. Private signing key не входит в runtime-образы. Не принимать `alg=none`, произвольные ключи или URL из JWT header.
- Gateway передаёт оригинальный проверяемый user token и отдельное удостоверение сервиса. В локальной среде допустимы отдельные случайные service tokens, provisioned через secrets; сравнение с ожидаемым значением выполняется constant-time. Каждый принимающий сервис ограничивает допустимых callers и методы. Не использовать один общий секрет для всех сервисов.
- Входящие клиентские `X-Principal-ID`, `X-Role`, внутренние metadata и подобные headers игнорируются. Identity не выводится из пользовательского JSON.
- `CUSTOMER`: создание собственных счетов, чтение собственных счетов/переводов/уведомлений, перевод с принадлежащего ему счёта. Получатель может быть другим клиентом; данные чужого счёта не раскрываются.
- `OPERATOR`: тестовое пополнение, блокировка/разблокировка, контролируемый replay и reconciliation. System accounts недоступны как обычные клиентские ресурсы.
- Ledger повторно проверяет владельца списываемого счёта внутри финансовой транзакции. Transfer `GetTransfer` проверяет `principal_id`; Statement — право чтения через Ledger; Notification фильтрует данные по проверенному `recipient_id`.
- Worker Transfer использует actor ID из ранее принятой durable команды. Истечение первоначального JWT после `202` не отменяет уже принятое намерение. Отзыв сессии и отмена принятых команд — отдельные задачи, исключённые из текущего scope.
- `ExecuteTransfer` разрешён только Transfer; `AckEvent` — только конкретной группе сервиса; `ReadEventArchive` и операторские действия — по отдельной allowlist. Запросы между сервисами не получают автоматически все права.

### 12.3. Defensive defaults

| Область | Требование |
| :--- | :--- |
| Input | Max body 64 KiB, лимиты строк и заголовков, строгое декодирование JSON, reject trailing JSON, UUID validation |
| gRPC | Max receive/send message size, deadlines, auth interceptors, recovery interceptor |
| SQL | Параметризованные запросы; никакой конкатенации пользовательских SQL fragments |
| Idempotency | Ключ 1–128 ASCII символов, scope по субъекту и операции, бессрочное хранение для финансовых команд |
| Rate limits | Ограничение по субъекту и на неавторизованном ingress, bounded map, 429 при исчерпании |
| Secrets | Отдельные DB credentials, Redis ACL по префиксам и командам, service tokens и HMAC keys вне Git |
| Redis | Не хранить JWT, credentials или финансовые ключи идемпотентности; сериализация и лимит размера значений |
| Network | Не доверять proxy headers без явно настроенного trusted proxy; не включать reflection на публичном интерфейсе |
| Logs | Без raw JWT, service token, secret, полного event payload и чувствительных headers |
| Webhook | Фиксированный allowlisted endpoint, no redirects, timeout, HMAC + stable delivery ID |
| Operator audit | Кто, когда, каким request ID изменил статус счёта, пополнил счёт или запустил replay |

Операторские изменения статуса и их durable idempotency result сохранять вместе с записью аудита в той же Ledger-транзакции (`account_status_audit`: actor, account, previous/new status, request ID, changed_at). Изменение статуса использует тот же row-lock protocol, что и финансовые операции. Секреты в `.env.example` — только имена переменных и безопасные placeholders.

---

## 13 / Отказоустойчивость и восстановление

### 13.1. Матрица отказов

| Отказ | Наблюдаемое поведение | Восстановление / инвариант |
| :--- | :--- | :--- |
| Gateway упал до commit команды | Клиент не знает, принята ли команда | Повтор с тем же ключом; единственная durable команда |
| Gateway упал после commit Transfer | Клиент не получил `202` | Повтор возвращает прежний transfer ID |
| Ledger упал до commit | Финансовые изменения отсутствуют | PostgreSQL rollback; worker повторяет исходный ID |
| Ledger упал после commit | Ответ может быть потерян | `GetOperation` и повтор с тем же ID; никакого повторного списания |
| Transfer worker завис | `PROCESSING`, истекает lease | Reclaim + fencing; прежний worker не перезапишет новое состояние |
| Transfer DB недоступна | Новые команды не принимаются; статусы недоступны | Не выдавать `202` без commit; существующие операции восстановятся после DB recovery |
| Redis недоступен | Ledger продолжает commit, Statement/Notification отстают | Outbox сохраняет события; relay возобновляет публикацию |
| Redis потерял данные после `XADD` | Часть событий/PEL исчезла | Незакрытые durable receipts инициируют повторную доставку |
| Statement недоступен | История задерживается, баланс Ledger доступен | Independent consumer group, backlog и replay |
| Statement потерял БД | История и Inbox потеряны | Rebuild из архива Ledger; смена поколения кэша и курсоров |
| Notification упал после HTTP-отправки | Внешний результат неоднозначен | Повтор того же delivery ID; дедупликация получателем |
| Webhook receiver отвечает 500 | Повторные попытки / DEAD | Не влияет на деньги или статус перевода |
| PostgreSQL физически недоступен | Зависимые сервисы временно неработоспособны | Не обещать высокую доступность при одном экземпляре |
| Клиент повторил ключ с другой суммой | Конфликт команды | Ни одного дополнительного списания |

### 13.2. Recovery policy

- PostgreSQL — критический источник истины. В локальной среде использовать именованные persistent volumes; `docker compose down -v` удаляет данные, это не обычный restart.
- Настроить backup каждого DB и протестировать restore. `pg_dump` отдельных баз не является автоматически согласованным межсервисным snapshot. Для согласованной лабораторной резервной копии остановить записи и workers, дождаться завершения транзакций, затем выполнить backups.
- Восстановление всех БД из разных точек времени может нарушить межсервисные assumptions. Нельзя запускать Transfer workers после потери более новых Ledger commits без сверки и решения оператора: старые команды могут быть исполнены повторно относительно утраченного внешнего мира.
- После восстановления Redis из нуля: создать stream и группы с начала, включить relay, дождаться закрытия receipts; не использовать `$` для новой группы при наличии backlog.
- После rebuild Statement: пересоздать immutable history и Inbox из архива, обновить generation, выполнить сверку проекции, затем resume. Ledger receipts не являются backup потребителя. Для Notification аналогичный replay не должен автоматически отправлять все исторические webhooks заново; восстановить delivery state из backup либо явно решить, какие эффекты допустимо повторить.
- RPO/RTO не объявлять без измеренного backup/restore теста. Нулевая потеря средств при падении процесса не равнозначна нулевой потере при разрушении диска или восстановлении старого backup.

### 13.3. Health and degradation

`/livez` проверяет жизнеспособность процесса; `/readyz` — возможность обслуживать его ключевые функции. gRPC health service используется для upstream health checks. Readiness не должен зависеть от всех сервисов системы одновременно.

| Компонент | Критичная зависимость | Допустимая деградация |
| :--- | :--- | :--- |
| Ledger | Собственная PostgreSQL | Redis отключён: backlog увеличивается, финансовый API работает |
| Transfer | Собственная PostgreSQL | Ledger недоступен: принимает durable команды до заданного backlog limit |
| Statement | Собственная PostgreSQL, Ledger для проверки доступа | Redis cache отключён: DB fallback; stream lag явно виден |
| Notification | Собственная PostgreSQL | Redis/Webhook недоступны: очередь и retry сохраняют задания |
| Gateway | Собственная конфигурация, возможность принимать HTTP | Ошибка отдельного upstream не делает все маршруты недоступными |

Для Transfer ввести configurable high-water mark backlog. При превышении — отклонять новые команды с `503`, но сохранять доступ к уже принятым transfer ID. Если нужна строгая верхняя граница, проверка приёма должна быть атомарной с созданием команды; обычный приблизительный count — лишь сигнал backpressure. Аналогично контролировать размер outbox и свободный диск, заранее алертить. При исчерпании ресурса нельзя гарантировать успешную запись новых операций.

---

## 14 / Наблюдаемость и нагрузочные испытания

### 14.1. Structured logging

Каждая запись содержит `service`, `level`, `ts`, `msg`, а в контексте — `request_id`, `trace_id`, `transfer_id`, `operation_id`, `event_id`, `attempt`, `outcome`, `error_code`. Не логировать каждый успешный heartbeat или каждый poll пустой очереди. Для ожидаемых бизнес-отказов не использовать уровень ERROR; неопределённый финансовый исход и нарушение инварианта требуют отдельного уровня/события диагностики.

OpenTelemetry: пробрасывать W3C Trace Context в HTTP/gRPC; для асинхронного workflow хранить correlation ID и при необходимости исходный trace context, создавать новые spans с links для worker/retry вместо искусственного непрерывного многочасового span.

### 14.2. Metrics

| Метрика (предлагаемое имя) | Тип | Назначение |
| :--- | :--- | :--- |
| `nexus_http_requests_total` | Counter | Route template, method, status |
| `nexus_grpc_duration_seconds` | Histogram | Upstream/method/code |
| `nexus_ledger_posting_duration_seconds` | Histogram | Время выполнения денежной транзакции |
| `nexus_ledger_operations_total` | Counter | Outcome и bounded domain code |
| `nexus_ledger_lock_timeouts_total` | Counter | Contention / lock budget |
| `nexus_ledger_tx_retries_total` | Counter | Deadlock / retryable SQLSTATE |
| `nexus_ledger_reconciliation_mismatches` | Gauge | Число найденных нарушений при последней сверке |
| `nexus_transfer_pending` | Gauge | Backlog по bounded state |
| `nexus_transfer_oldest_pending_age_seconds` | Gauge | Возраст старейшей неисполненной команды |
| `nexus_outbox_unacked_deliveries` | Gauge | Необработанные receipts по consumer group |
| `nexus_outbox_oldest_unacked_age_seconds` | Gauge | Задержка доставки по группе |
| `nexus_consumer_duplicates_total` | Counter | Дедупликация Inbox |
| `nexus_consumer_quarantined` | Gauge | Необработанные poison events |
| `nexus_statement_cache_requests_total` | Counter | Hit/miss/error |
| `nexus_notification_delivery_total` | Counter | Outcomes попыток |
| `nexus_notification_dead_jobs` | Gauge | Недоставленные уведомления |
| `nexus_db_pool_acquired_connections` | Gauge | Использование DB pool |

Никогда не использовать account ID, transfer ID, event ID, URL получателя и пользовательские строки как labels: это создаёт неограниченную cardinality. Prometheus `/metrics` и pprof доступны только на внутреннем административном listener. Алерты: нарушение финансового инварианта, рост возраста pending/outbox, quarantine, saturation DB pool, низкий свободный диск.

### 14.3. Benchmark methodology

Измерять отдельно:

1. **Acceptance throughput:** `POST /v1/transfers` до durable `202`, не до списания.
2. **Posting throughput:** число новых `POSTED` журналов/секунду.
3. **End-to-end latency:** от commit принятой команды до durable `COMPLETED`/`REJECTED` в Transfer.
4. **Projection lag:** от финансовой записи до её отражения и подтверждения Statement; фиксировать метод измерения и допустимую неточность времени записи относительно commit.
5. **Delivery latency:** до первого успешного внешнего HTTP-ответа.

Нагрузочный сценарий: seed не менее 1 000 клиентских счетов, заранее пополнить их; сравнить случайные непересекающиеся переводы, 90/10 skew и один hot source. Отдельно запускать встречные переводы и повтор одинакового ключа. Warm-up 30 секунд, затем одинаковые окна измерения, например 60 секунд, concurrency 1/8/32/64/128; результаты повторить минимум 3 раза. Записать CPU, RAM, SSD, версии зависимостей, параметры БД, размер датасета и число успешных **новых** операций. Не засчитывать дубликаты и бизнес-отказы в posting throughput.

Измерять p50/p95/p99, error rate, backlog growth, CPU, allocs/op, GC, DB wait time и lock contention. Инструменты: Go benchmarks для чистых функций, `go test -race`, pprof CPU/heap/block/mutex, `pg_stat_activity`, `pg_stat_statements` (если включено), `EXPLAIN (ANALYZE, BUFFERS)`, k6/vegeta для REST и отдельный Go load generator для gRPC/конкурентных сценариев. Не задавать заявленный RPS до реального измерения.

### 14.4. Test pyramid

| Уровень | Что проверять |
| :--- | :--- |
| Unit | Money bounds, canonical fingerprint, FSM, backoff cap, cursor, HMAC, error mapping |
| Property-based / fuzz | Генерация сумм и операций, неизменность инвариантов, malformed JSON/protobuf, replay/cursor/signature parsing |
| Integration | Настоящий PostgreSQL и Redis, миграции, ограничения, concurrent transactions, Inbox/Outbox |
| Contract | Совместимость protobuf, event fixtures, gateway mapping, identity propagation |
| E2E | Полный путь REST → Transfer → Ledger → Statement/Notification |
| Fault injection | Drop reply after commit, kill worker, Redis data loss, stale lease, DB unavailable, duplicate/reordered event |
| Load | Throughput, latency, saturation, hot-account fairness, graceful degradation |

Не заменять тесты финансовой конкурентности mock-репозиториями: они не проверяют реальные row locks, уникальные ограничения и commit semantics. `go test -race` обнаруживает гонки памяти в Go, но не доказывает отсутствие бизнес-гонок в PostgreSQL.

---

## 15 / Репозиторий и развёртывание

### 15.1. Repository layout

```text
nexus/
├── api/
│   ├── go.mod
│   ├── proto/nexus/
│   │   ├── ledger/v1/ledger.proto
│   │   ├── transfer/v1/transfer.proto
│   │   ├── statement/v1/statement.proto
│   │   └── notification/v1/notification.proto
│   ├── gen/
│   ├── events/v1/
│   └── openapi/nexus.yaml
├── services/
│   ├── gateway/
│   ├── ledger/
│   ├── transfer/
│   ├── statement/
│   └── notification/
├── pkg/
│   ├── go.mod
│   ├── grpcutil/
│   ├── telemetry/
│   └── configutil/
├── deployments/
│   ├── postgres/init/
│   └── redis/redis.conf
├── tests/
│   ├── go.mod
│   ├── integration/
│   ├── e2e/
│   └── load/
├── tools/
│   └── devctl/              # seed, JWT, reconciliation, test commands
├── docs/
│   └── BACKEND_ARCHITECTURE.md
├── .env.example
├── .gitignore
├── compose.yaml
├── go.work
├── Makefile
└── README.md
```

`api` — отдельный Go module с generated contracts; `pkg` — только небольшие инфраструктурные библиотеки, без общих финансовых моделей. Каждый сервис имеет собственный `go.mod` и `go.sum`. `go.work` объединяет локальную разработку, но не заменяет фиксированные зависимости модулей. CI проверяет сборку всего workspace; при независимой сборке использовать согласованные версии внутренних модулей либо явно задокументированный workspace build из корня репозитория.

### 15.2. Layout отдельного сервиса

```text
services/ledger/
├── cmd/
│   ├── server/main.go
│   └── migrate/main.go
├── internal/
│   ├── domain/              # account, money, operation, invariants
│   ├── application/         # use cases, ports, transaction boundaries
│   ├── infrastructure/
│   │   ├── postgres/        # pgx repositories, transaction runner
│   │   └── redis/           # publisher only
│   ├── transport/grpc/      # adapters, validation, protobuf mapping
│   ├── worker/              # outbox, reconciliation
│   └── config/
├── migrations/
│   ├── 000001_accounts.up.sql
│   ├── 000002_ledger.up.sql
│   └── 000003_outbox.up.sql
├── Dockerfile
├── go.mod
└── go.sum
```

`main.go` — composition root: config, logger, metrics, DB pool, repositories, use cases, transport, workers, shutdown. Не размещать бизнес-логику в `main`, HTTP/gRPC handler или generic repository. Transaction boundary принадлежит application use case; все изменения одного posting используют один transaction-scoped repository/`pgx.Tx`.

### 15.3. Docker Compose

| Контейнер | Внутренний порт (пример) | Хранилище / зависимость |
| :--- | ---: | :--- |
| `gateway` | 8080 HTTP | Internal gRPC clients |
| `ledger` | 50051 gRPC | `ledger_db`, Redis publisher |
| `transfer` | 50052 gRPC | `transfer_db`, Ledger |
| `statement` | 50053 gRPC | `statement_db`, Redis, Ledger auth/receipts |
| `notification` | 50054 gRPC | `notification_db`, Redis, test receiver |
| `postgres` | 5432 | Persistent volume, 4 databases |
| `redis` | 6379 | Persistent volume, AOF |

Семь постоянно работающих контейнеров; одноразовые migration jobs и опциональный тестовый receiver не учитываются. На host публикуется только Gateway, например `127.0.0.1:8080:8080` для локального профиля. gRPC, DB и Redis — internal network. Healthchecks и `depends_on` упрощают startup, но сервисы должны выдерживать недоступность зависимостей после запуска, включая reconnect.

Redis config для лаборатории: `appendonly yes`, `appendfsync everysec`, `maxmemory-policy noeviction`, разумный `maxmemory`, ACL. `noeviction` предотвращает произвольное вытеснение stream вместе с кэшем, но при заполнении памяти новые записи могут завершиться ошибкой. Outbox relay обрабатывает такую ошибку как retry; Statement при cache set error продолжает работать. Для production-like разделения cache/broker использовать разные экземпляры Redis, а не только разные DB numbers.

Dockerfiles: multi-stage build, non-root runtime, минимальный образ с CA certificates при TLS, pinned versions, корректная обработка signal, read-only filesystem там, где возможно. Go workspace собирается из repository root, чтобы разрешались внутренние зависимости; не копировать секреты в build context. PostgreSQL и Redis не запускаются с отключённой персистентностью ради производительности.

### 15.4. Developer workflow

```text
make proto           # генерация контрактов
make infra-up        # PostgreSQL + Redis
make migrate         # отдельные migration jobs
make up              # запуск всех сервисов
make seed            # тестовый оператор, счета и виртуальные средства
make lint            # gofmt, go vet, staticcheck/golangci-lint
make test            # unit tests всех модулей
make test-race       # race detector
make test-integration
make test-e2e
make load            # контролируемый synthetic load
make reconcile       # проверка финансовых инвариантов
make down            # остановка без удаления volumes
```

Команды — требуемый интерфейс будущего Makefile, не утверждение о существующей реализации. Для удобства `devctl` может генерировать локальные тестовые JWT, вызывать публичный API, запускать seed и сверку без написания frontend.

---

## 16 / Каталог паттернов и алгоритмов

| Паттерн / алгоритм | Где | Применение |
| :--- | :--- | :--- |
| Bounded Context | Все сервисы | Самостоятельные области ответственности и модели данных |
| Database per Service | PostgreSQL | Изолированное владение схемой и ролями |
| API Gateway | Gateway | REST → gRPC, единый ingress |
| Dependency Inversion / Ports & Adapters | Go application | Изоляция домена от транспорта и инфраструктуры |
| Single Writer | Ledger | Единственный сервис, уполномоченный менять деньги |
| Double-entry Ledger | Ledger | Взаимно компенсирующие signed entries |
| Fixed-point / integer arithmetic | Ledger | Точные суммы в минимальных единицах |
| ACID / Unit of Work | Ledger | Journal + entries + balances + outcome + outbox атомарны |
| Pessimistic Locking | Ledger | Блокировки затронутых счетов до проверки средств |
| Deterministic Lock Ordering | Ledger, Statement | Снижение риска циклической взаимной блокировки |
| Unique Constraint Deduplication | Ledger, Transfer, Inbox | Атомарная дедупликация конкурентных запросов |
| Durable Idempotency + Fingerprint | Ledger, Transfer | Повтор результата, обнаружение key reuse с другим payload |
| Finite State Machine | Transfer, Notification | Разрешённые состояния и переходы |
| DB-backed Queue | Transfer, Notification, relay | Персистентные задачи без dual write при приёме |
| `SKIP LOCKED` Claim | Workers | Конкурентный выбор независимых задач, не блокировка денежных счетов |
| Lease + Fencing Token | Workers | Восстановление задач и защита от stale write |
| Compare-and-Set | Workers | Условная финализация по текущему token/state |
| Exponential Backoff + Full Jitter | Workers | Декоррелированные повторные попытки |
| Retry Budget | Transfer, Notification | Ограничение частоты и числа быстрых повторов |
| Reconciliation | Ledger, Transfer | Разрешение неопределённого исхода и поиск расхождений |
| Transactional Outbox | Ledger | Атомарная запись финансового факта и события |
| Durable Consumer Receipts | Ledger + consumers | Восстановление доставки после потери транспорта |
| Transactional Inbox | Statement, Notification | Одна локальная обработка события при at-least-once |
| Consumer Groups / PEL recovery | Redis Streams | Независимые подписчики, reclaim после падения |
| Dead Letter / Quarantine | Consumers, Notification | Изоляция poison events и недоставляемых эффектов |
| CQRS / Materialized Read Model | Statement | Отдельная модель чтения и готовые агрегаты |
| Additive Projection | Statement | Независимость суммы оборотов от порядка доставки |
| Keyset Pagination + snapshot revision | Statement | Стабильная навигация без глубокого OFFSET |
| Versioned Cache-aside | Statement | Безопасное разделение старых и новых версий кэша |
| TTL + Jitter / Singleflight | Statement | Ограничение stale lifetime и локального cache stampede |
| Worker Pool / Semaphore | Все workers | Ограничение параллелизма |
| Token Bucket | Gateway | Защита ingress от bursts и злоупотребления |
| Bulkhead / Bounded queues | Сервисы | Изоляция медленных и перегруженных компонентов |
| Deadline Propagation | gRPC/HTTP | Ограниченный бюджет времени на критическом пути |
| HMAC-SHA256 | Notification, cursors | Аутентичность сообщения и защита от подмены |
| Graceful Shutdown | Все процессы | Управляемая остановка и восстановление in-flight задач |

**Не применять в первой версии:** distributed lock для баланса, Redis как financial source of truth, 2PC/XA, Saga для атомарного списания между двумя счетами, глобальный Event Sourcing, Kafka только ради количества технологий, premature sharding, микросервис на каждую таблицу. Наличие паттерна в проекте оправдывается конкретным инвариантом или измеряемым bottleneck.

---

## 17 / План реализации и критерии приёмки

### 17.1. Порядок самостоятельного написания

| Этап | Результат | Условие завершения |
| :--- | :--- | :--- |
| A. Foundations | Workspace, Compose, БД/роли, миграции, proto | Все сервисы могут собираться и подключаться только к своим данным |
| B. Ledger | Accounts, journal, idempotency, row locks, outbox | Финансовые инварианты проходят integration tests |
| C. Transfer | Durable acceptance, FSM, claim, retry, gRPC | Повтор запроса и потеря ответа не создают двойную запись |
| D. Event delivery | Relay, groups, Inbox, durable receipts | Сбой/потеря Redis не приводит к необратимой потере финансового события |
| E. Statement | Projection, pagination, cache | Дубликаты/перестановки не меняют итоговые агрегаты |
| F. Notification | Jobs, подписанный webhook, retry | Падение worker восстанавливает задачу; результат Ledger неизменен |
| G. Gateway | Public REST, auth, limits, contracts | Полный API работает через один ingress |
| H. Verification | Fault tests, load tests, tracing, reconciliation | Матрица приёмки пройдена и результаты зафиксированы |

**Первый вечер:** A → B → C, включая конкурентные тесты Ledger. Это самостоятельный завершённый вертикальный сценарий с реальным финансовым ядром. Остальные сервисы и отказовые тесты — следующий объём работ. Полную спецификацию не следует считать реалистичным обязательством на 3–5 часов ручного кодинга: устойчивые микросервисы требуют нескольких самостоятельных сессий разработки и проверки. Сокращение времени достигается узким доменом, а не отказом от инвариантов.

### 17.2. Acceptance matrix

Каждый сценарий предполагает настоящий PostgreSQL, фиксированный seed и проверку состояния после стабилизации системы. Не считать тест пройденным только по HTTP status.

| ID | Сценарий | Проверяемый результат |
| :--- | :--- | :--- |
| A-01 | Пополнение на 100 000 копеек, перевод 30 000 | Customer balances изменились правильно, системный счёт компенсирует эмиссию, каждый journal сбалансирован |
| A-02 | 1 000 разных переводов по 100 копеек с баланса 50 000 | Ровно 500 POSTED, 500 durable REJECTED при отсутствии иных операций; остаток 0; никаких отрицательных остатков |
| A-03 | 100 одновременных identical requests с одним key | Один transfer ID, один journal, две entries, один outbox event |
| A-04 | Повтор того же ключа с другой суммой | 409 / key conflict; исходная команда не изменена |
| A-05 | Недостаточно средств, затем пополнение, повтор старого ключа | Исходный отказ неизменен; новая операция требует нового key |
| A-06 | 100 встречных переводов A ↔ B, достаточные остатки | Все исполнимые команды завершаются; нет необработанного deadlock; balances согласованы |
| A-07 | Отключение Ledger до commit | Нет частичных entries/balances; повтор восстанавливает исполнение |
| A-08 | Искусственно потерян ответ после commit | Один journal; Transfer позднее фиксирует COMPLETED |
| A-09 | Устаревший worker финализирует после reclaim | CAS обновляет 0 строк; устойчивый outcome Ledger не меняется |
| A-10 | Redis остановлен до commit и восстановлен позже | Ledger продолжает запись; оба consumers получают факт после восстановления |
| A-11 | Удаление Redis stream/PEL после XADD до receipt | Outbox заново публикует неподтверждённый event; projection появляется один раз |
| A-12 | Consumer умер после локального commit до AckEvent/XACK | Повтор не дублирует историю/notifications; receipt закрывается |
| A-13 | События версий 3, 1, 2, 2 для одного счёта | Три уникальные записи; правильные обороты; нет пропуска после доставки всех версий |
| A-14 | Read miss одновременно с обновлением проекции | Старый cache key не выбирается читателем новой revision |
| A-15 | Позднее событие между страницами выписки | Фиксированный upper_revision не создаёт пропусков/дубликатов внутри выбранного snapshot |
| A-16 | Webhook получил запрос, но ответ потерялся | Повтор с тем же delivery ID; при идемпотентном receiver один внешний эффект |
| A-17 | Неавторизованный GET чужого transfer/account | 403/404 без раскрытия данных; знание UUID недостаточно |
| A-18 | Попытка списать с чужого счёта, пополнить без роли | Durable rejection или access denial; нет финансового изменения |
| A-19 | Перевод конкурирует с блокировкой счёта | Результат соответствует одному из допустимых порядков сериализации; после блокировки новые движения запрещены |
| A-20 | Сумма 0, отрицательная, overflow, self-transfer | Валидация / отказ без движения средств |
| A-21 | Рестарт Transfer при PROCESSING и рестарт Notification при delivery | Expired lease reclaim; принятые задачи не теряются |
| A-22 | Некорректное событие / неизвестная версия | Durable quarantine, алерт, остальные события продолжают обрабатываться |
| A-23 | Полная сверка после нагрузочного теста | Ноль расхождений journal/balance/outbox; каждое состояние согласовано с durable outcome после convergence |
| A-24 | Shutdown под нагрузкой | Новые запросы прекращены; committed операции сохранены; незавершённые задачи recoverable |
| A-25 | Backup/restore в maintenance mode и rebuild Statement | Сверка Ledger проходит, выписка восстанавливается, старые курсоры отклоняются |
| A-26 | Старый повтор block после более нового unblock | Повтор старого ключа возвращает исходный outcome; статус не меняется; новая команда со старой версией отклоняется |

Для A-02 использовать отдельный исходный счёт, разные idempotency keys, неограничивающие балансы получателей, отсутствие иных списаний/пополнений и лимит retries, достаточный для завершения workflow. Для A-06 не считать каждый транзитный DB deadlock нарушением целостности: критичны корректный retry, терминальный исход и отсутствие зависших операций.

### 17.3. Definition of Done

- [ ] Все четыре доменных сервиса и Gateway запускаются независимо.
- [ ] Ни один сервис не имеет прямого доступа к чужой БД.
- [ ] Ledger сохраняет F-01…F-10 на конкурентных и отказовых тестах.
- [ ] HTTP 202 выдаётся только после durable acceptance.
- [ ] Неопределённый RPC/commit outcome не конвертируется в ложный отказ.
- [ ] История и уведомления обрабатываются без повторных локальных эффектов.
- [ ] Восстановление после потери Redis протестировано, receipts сходятся.
- [ ] Кэш не используется для авторизации или принятия финансовых решений.
- [ ] Auth, scope, rate limits, webhook signature и SQL grants проверены.
- [ ] Graceful shutdown, bounded workers, deadlines и retry budget работают.
- [ ] `go test -race`, integration tests и финансовая сверка проходят.
- [ ] Сняты фактические метрики производительности; никаких неподтверждённых заявлений о RPS.
- [ ] README содержит команды запуска, seed, пример перевода и диагностику ошибок.

---

## 18 / Технические источники

Ссылки на документацию механизмов, на которых основаны ключевые решения. Архитектурные лимиты, таблицы, workflow и протокол durable receipts — проектные решения NEXUS, а не готовые гарантии используемых библиотек.

- [PostgreSQL — Explicit Locking](https://www.postgresql.org/docs/current/explicit-locking.html): блокировки строк, deadlocks и порядок захвата.
- [PostgreSQL — SELECT](https://www.postgresql.org/docs/current/sql-select.html): locking clauses, `SKIP LOCKED`, упорядоченная выборка.
- [Redis — Streams](https://redis.io/docs/latest/develop/data-types/streams/): consumer groups, pending entries и ограничения персистентности транспорта.
- [Redis — XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/): восстановление сообщений зависшего consumer.
- [Redis — Persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/): AOF, RDB и компромиссы durability.
- [gRPC — Deadlines](https://grpc.io/docs/guides/deadlines/): ограничение времени RPC и cancellation.
- [AWS Prescriptive Guidance — Transactional Outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html): устранение dual-write и необходимость идемпотентного потребителя.

---

**NEXUS / Engineering specification — end of document.**
