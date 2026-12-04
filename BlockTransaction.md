# Управление конкурентным доступом

## Навигация

* [1. Блокировки на уровне строк](#1-блокировки-на-уровне-строк)
* [2. Атомарные операции и ограничения БД](#2-атомарные-операции-и-ограничения-бд)
  * [Атомарный `UPDATE` с условием](#атомарный-update-с-условием)
  * [Ограничения `CHECK` и `EXCLUDE`](#ограничения-check-и-exclude)
* [3. Блокировки и очереди на стороне приложения](#3-блокировки-и-очереди-на-стороне-приложения)
  * [PostgreSQL Advisory Locks](#postgresql-advisory-locks)
* [Краткая шпаргалка по выбору](#краткая-шпаргалка-по-выбору)

---

Postgres по стандарту имеет три уровня изоляции `Read Committed`, `Repeatable Read` и `Serializable`. Эти три уровня предлагают разную защиту от гонок, но в мире корпоративного программирования есть различные ограничения изменения базы данных в силу дороговизны изменений и их неуместности. Так, например, менять уровень изоляции транзакций БД с `Read Committed` на `Repeatable Read` или `Serializable` для одного метода может быть дорого и архитектурно неуместно. Вместо перевода транзакций в `Repeatable Read` или `Serializable`, конкурентный доступ можно контролировать точечно поверх стандартного `Read Committed`, используя EF Core и фабрику `IDbContextFactory`.

---

## 1. Блокировки на уровне строк

Используется при высокой конкуренции за одни и те же строки, когда конфликты происходят постоянно и ретраи обходятся дорого.
Блокирует выбранные строки до конца транзакции (`tx.CommitAsync`). Остальные поды ждут её завершения.

* `FOR UPDATE` — полная блокировка строки.
* `FOR NO KEY UPDATE` — блокирует изменение строки, но разрешает другим транзакциям вставлять дочерние записи по `FOREIGN KEY`.
* `SKIP LOCKED` — позволяет воркерам забирать свободные строки, пропуская те, которые уже заблокированы другими подами.

```csharp
await using var db = await _contextFactory.CreateDbContextAsync(ct);
await using var tx = await db.Database.BeginTransactionAsync(ct); // транзакция здесь необходима для работы FOR UPDATE SKIP LOCKED

var events = await db.Database.SqlQuery<EventRow>(\$"""
    SELECT "Id", "EntityId"
    FROM event.entity_event
    WHERE "SentDate" IS NULL
    ORDER BY "Id"
    FOR UPDATE SKIP LOCKED
    LIMIT {_batchSize}
    """).ToListAsync(ct);

if (events.Count == 0)
{
    await tx.CommitAsync(ct);
    return 0;
}

// ... обработка батча (например, отправка в Kafka) ...

var eventIds = events.Select(e => e.Id).ToArray();
var now = DateTimeOffset.UtcNow;

await db.Database.ExecuteSqlInterpolatedAsync(\$"""
    UPDATE event.entity_event
    SET "SentDate" = {now}
    WHERE "Id" = ANY({eventIds})
    """, ct);

await tx.CommitAsync(ct);
```

---

## 2. Атомарные операции и ограничения БД

Вместо паттерна *«прочитать в C# -> проверить -> записать»* бизнес-правило переносится в один SQL-запрос или схему таблицы.

### Атомарный `UPDATE` с условием
PostgreSQL сам накладывает строковую блокировку на время выполнения одного `UPDATE`. Если в коде несколько `UPDATE` или `INSERT`, то такой вариант уже не защитит от гонок, если не задать транзакцию явно — но даже явно заданная транзакция не гарантия защиты от гонок. Явно заданная транзакция обеспечивает атомарность изменений, но не защищает от гонок.

```csharp
await using var db = await _contextFactory.CreateDbContextAsync(ct);

var rowsAffected = await db.Database.ExecuteSqlInterpolatedAsync(\$"""
    UPDATE public.accounts
    SET "Balance" = "Balance" - {amount}
    WHERE "Id" = {accountId} AND "Balance" >= {amount}
    """, ct);
```

### Ограничения `CHECK` и `EXCLUDE`
Защита целостности данных на уровне ядра СУБД.

**Пример `CHECK` (запрет отрицательного баланса):**
```sql
ALTER TABLE public.accounts ADD CONSTRAINT chk_balance_non_negative CHECK ("Balance" >= 0);
```

**Пример `EXCLUDE` (защита от двойного бронирования интервалов):**
```sql
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE public.room_bookings (
    "RoomId" INT,
    "During" TSRANGE,
    -- Запрещает пересечение интервалов времени для одной комнаты
    EXCLUDE USING gist ("RoomId" WITH =, "During" WITH &&)
);
```

**Обработка в C#:**
```csharp
await using var db = await _contextFactory.CreateDbContextAsync(ct);

try
{
    db.RoomBookings.Add(new Booking { RoomId = roomId, During = range });
    await db.SaveChangesAsync(ct);
}
catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: "23P01" or "23514" })
{
    // 23P01 — нарушение EXCLUDE (интервал занят)
    // 23514 — нарушение CHECK (нарушен инвариант)
}
```

---

## 3. Блокировки и очереди на стороне приложения

Применяются, когда нужно синхронизировать доступ к ещё не существующим строкам, внешним API или между несколькими подами сервиса.

### PostgreSQL Advisory Locks
Легковесные транзакционные блокировки в памяти Postgres по произвольному ключу (`bigint`). Не привязаны к конкретным строкам таблиц.

```csharp
await using var db = await _contextFactory.CreateDbContextAsync(ct);
await using var tx = await db.Database.BeginTransactionAsync(ct);

// Блокируем выполнение для конкретного EntityId до конца транзакции.
// Другой под с тем же EntityId будет ждать вызова tx.CommitAsync()
await db.Database.ExecuteSqlInterpolatedAsync(
    \$"SELECT pg_advisory_xact_lock({entityId})", 
    ct);

// Безопасно проверяем наличие записи и создаём её без риска дубликатов
var exists = await db.Wallets.AnyAsync(w => w.EntityId == entityId, ct);
if (!exists)
{
    db.Wallets.Add(new Wallet { EntityId = entityId, Balance = 0 });
    await db.SaveChangesAsync(ct);
}

await tx.CommitAsync(ct);
```

## Краткая шпаргалка по выбору

| Подход | Когда выбирать |
| :--- | :--- |
| **Пессимистичная блокировка (`FOR UPDATE`)** | Высокая конкуренция за одну строку, важен строгий порядок обработки. |
| **Атомарный SQL / `CHECK`, `EXCLUDE`** | Простая математика (счетчики, балансы) или строгие инварианты данных. |
| **Блокировки и очереди на стороне приложения** | Строки еще нет в БД, или внутри транзакции есть вызовы внешних HTTP API. |
