# Альтернативы высоким уровням изоляции в C# + PostgreSQL

Вместо перевода транзакций в `Repeatable Read` или `Serializable` (и борьбы с ошибками сериализации `40001`), конкурентный доступ можно контролировать точечно поверх стандартного `Read Committed` через `IDbContextFactory`.

---

## 1. Пессимистичная блокировка (Pessimistic Locking)

Используется при высокой конкуренции за одни и те же строки, когда конфликты происходят постоянно и ретраи обходятся дорого.

### `SELECT ... FOR UPDATE` и `FOR NO KEY UPDATE`
Блокирует выбранные строки до конца транзакции (`tx.CommitAsync`). Остальные поды ждут её завершения.
* `FOR UPDATE` — полная блокировка строки.
* `FOR NO KEY UPDATE` — блокирует изменение строки, но разрешает другим транзакциям вставлять дочерние записи по `FOREIGN KEY`.

```csharp
await using var db = await _contextFactory.CreateDbContextAsync(ct);
await using var tx = await db.Database.BeginTransactionAsync(ct);

// Блокируем строку до завершения транзакции
var account = await db.Accounts
    .FromSqlInterpolated($"""
        SELECT * FROM public.accounts
        WHERE "Id" = {accountId}
        FOR NO KEY UPDATE
        """)
    .SingleAsync(ct);

if (account.Balance >= amount)
{
    account.Balance -= amount;
    await db.SaveChangesAsync(ct);
}

await tx.CommitAsync(ct);
```

### `SKIP LOCKED` (Очередь / Outbox без гонки подов)
Позволяет воркерам забирать свободные строки, пропуская те, которые уже заблокированы другими подами.

```csharp
await using var db = await _contextFactory.CreateDbContextAsync(ct);
await using var tx = await db.Database.BeginTransactionAsync(ct);

var events = await db.Database.SqlQuery<EventRow>($"""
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

await db.Database.ExecuteSqlInterpolatedAsync($"""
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
PostgreSQL сам накладывает строковую блокировку на время выполнения одного `UPDATE`.

```csharp
await using var db = await _contextFactory.CreateDbContextAsync(ct);
await using var tx = await db.Database.BeginTransactionAsync(ct);

var rowsAffected = await db.Database.ExecuteSqlInterpolatedAsync($"""
    UPDATE public.accounts
    SET "Balance" = "Balance" - {amount}
    WHERE "Id" = {accountId} AND "Balance" >= {amount}
    """, ct);

if (rowsAffected == 0)
{
    await tx.RollbackAsync(ct);
    throw new InvalidOperationException("Недостаточно средств или счет не найден.");
}

await tx.CommitAsync(ct);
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
await using var tx = await db.Database.BeginTransactionAsync(ct);

try
{
    db.RoomBookings.Add(new Booking { RoomId = roomId, During = range });
    await db.SaveChangesAsync(ct);
    await tx.CommitAsync(ct);
}
catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: "23P01" or "23514" })
{
    await tx.RollbackAsync(ct);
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
    $"SELECT pg_advisory_xact_lock({entityId})", 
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

### Распределенные блокировки (библиотека `DistributedLock`)
Используется, когда критическая секция включает походы во внешние API (например, платежный шлюз) и нельзя долго держать открытую транзакцию в БД.

```csharp
// NuGet: DistributedLock.Postgres (или DistributedLock.Redis)
var lockProvider = new PostgresDistributedSynchronizationProvider(connectionString);

await using (var handle = await lockProvider.TryAcquireLockAsync($"entity-sync-{entityId}", TimeSpan.FromSeconds(5), ct))
{
    if (handle is null)
    {
        throw new TimeoutException($"Не удалось захватить блокировку для EntityId={entityId}");
    }

    // 1. Вызов внешнего API вне транзакции БД
    var externalData = await _externalClient.GetDataAsync(entityId, ct);

    // 2. Короткая транзакция на запись в БД
    await using var db = await _contextFactory.CreateDbContextAsync(ct);
    await using var tx = await db.Database.BeginTransactionAsync(ct);
    
    // ... обновление сущностей ...
    
    await db.SaveChangesAsync(ct);
    await tx.CommitAsync(ct);
}
```

### Последовательная обработка через `System.Threading.Channels`
Убирает гонку данных внутри одного инстанса приложения, выстраивая конкурирующие запросы в последовательную очередь в памяти.

```csharp
public class EntityWorker(
    Channel<ProcessCommand> channel,
    IDbContextFactory<ServiceDbContext> contextFactory) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var cmd in channel.Reader.ReadAllAsync(stoppingToken))
        {
            await using var db = await contextFactory.CreateDbContextAsync(stoppingToken);
            await using var tx = await db.Database.BeginTransactionAsync(stoppingToken);

            // Обработка идет строго последовательно в одном потоке воркера
            await ProcessCommandAsync(db, cmd, stoppingToken);

            await tx.CommitAsync(stoppingToken);
        }
    }
}
```

---

## Краткая шпаргалка по выбору

| Подход | Когда выбирать |
| :--- | :--- |
| **Пессимистичная блокировка (`FOR UPDATE`)** | Высокая конкуренция за одну строку, важен строгий порядок обработки. |
| **Атомарный SQL / `CHECK`, `EXCLUDE`** | Простая математика (счетчики, балансы) или строгие инварианты данных. |
| **Блокировки и очереди на стороне приложения** | Строки еще нет в БД, или внутри транзакции есть вызовы внешних HTTP API. |
