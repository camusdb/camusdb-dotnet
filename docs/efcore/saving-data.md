# EF Core: saving data

Writing entities with `SaveChanges`, and bulk writes with `ExecuteUpdate`/`ExecuteDelete`.

## Insert

```csharp
await using var ctx = new AppDbContext();

ctx.Robots.Add(new Robot
{
    Name    = "T-800",
    Type    = "cyborg",
    Year    = 1984,
    Price   = 10.0,
    Enabled = true
});

await ctx.SaveChangesAsync(); // Id is generated automatically
```

`INSERT … RETURNING` reads back server-generated values, such as `HasDefaultValue` or `HasDefaultValueSql` properties the entity did not set:

```csharp
modelBuilder.Entity<Robot>(b =>
{
    b.Property(e => e.CreatedAt).HasDefaultValueSql("now()");
    b.Property(e => e.Serial).HasDefaultValueSql("nextval('robot_serial')").ValueGeneratedOnAdd();
});

ctx.Robots.Add(robot);
await ctx.SaveChangesAsync(); // robot.CreatedAt and robot.Serial now have the stored values
```

`UseSequence` and `UseHiLo` draw the value on the client when the entity is added. For a server-drawn value, use `HasDefaultValueSql("nextval('…')")`.

## Update

```csharp
await using var ctx = new AppDbContext();

Robot robot = await ctx.Robots.FindAsync(id)
    ?? throw new InvalidOperationException("Not found");

robot.Price = 99.0;
await ctx.SaveChangesAsync();
```

An update reads back unwritten `ValueGeneratedOnAddOrUpdate()` properties; with no `ON UPDATE` defaults, they keep their stored value.

## Delete

```csharp
await using var ctx = new AppDbContext();

Robot robot = await ctx.Robots.FindAsync(id)
    ?? throw new InvalidOperationException("Not found");

ctx.Robots.Remove(robot);
await ctx.SaveChangesAsync();
```

## Batching

`SaveChanges` sends the rows it writes in batches. In a transaction, a batch of more than one row is one [pipeline](../client/transactions.md#pipelined-transactions) send: each row is its own statement, with its own parameters, and over gRPC the whole batch is one round trip to the server. EF Core begins a transaction for a `SaveChanges` that writes more than one row, so this is the usual case.

```csharp
await using var ctx = new AppDbContext();

for (int i = 0; i < 100; i++)
    ctx.Logs.Add(new Log { Message = $"event {i}" });

await ctx.SaveChangesAsync(); // BEGIN, one exchange with 100 INSERT statements, COMMIT
```

- A batch holds at most 128 rows. Set `MaxBatchSize` to change it (see [Configuration](configuration.md#batch-size)). A value above 255 is read as 255, because one pipeline frame carries no more.
- A batch also stops before its statements and parameter values pass about 768 KiB, so that it fits in one 1 MiB frame. A row that is larger is a batch of its own.
- A batch of one row is one command. With no transaction (`AutoTransactionBehavior.Never`, or an ambient `TransactionScope`), each row is one command, as before.
- Over REST, or to a server that does not read the pipeline contract, the pipeline sends one statement at a time. The results are the same.
- Each row keeps its own result. The values that the server generates (`RETURNING`) go to the entity of their row. A stale concurrency token throws `DbUpdateConcurrencyException` for its own entity. A failed row throws `DbUpdateException` whose `Entries` holds its own entity, and the server rolls back the transaction, so nothing of the batch commits. A failure of the exchange itself (a lost connection) names every entity of the batch.
- A failure that EF can retry (`CADB0502`, `CADB0504`, `CADB0505`, `CADB0520`) throws `DbUpdateConcurrencyException`, as for one row. `CADB0520` means that the server did not know the prepared statement of a row. That row did not run.
- EF Core logs and intercepts the batch as one command. Its text is the text of all its statements. A `DbCommandInterceptor` that changes that text owns it: the batch then runs the command as written, as one statement.

## Bulk Update and Delete

These run one `UPDATE`/`DELETE` without loading entities:

```csharp
int paid = await ctx.Orders
    .Where(o => o.Status == "open" && o.Total > 100)
    .ExecuteUpdateAsync(s => s
        .SetProperty(o => o.Status, "paid")
        .SetProperty(o => o.Total, o => o.Total * 2));

int removed = await ctx.Orders
    .Where(o => ctx.Customers.Any(c => c.Id == o.CustomerId && c.Name == "bob"))
    .ExecuteDeleteAsync();
```

- A filter on the target table alone becomes the `WHERE`. Any other filter (navigation, `Any(...)`, join, `OrderBy`/`Take`/`Skip`) becomes `WHERE <pk> IN (SELECT ...)` when the table has a single-column primary key. Every server version runs these two forms.
- A `SetProperty` value can read another table: a column of a joined table, or a subquery on the row. The provider then writes `UPDATE t AS a SET ... FROM ... WHERE ...` (server 2026-11-14 or later):

```csharp
await (from o in ctx.Orders
       join c in ctx.Customers on o.CustomerId equals c.Id
       where c.Region == "eu"
       select new { o, c })
    .ExecuteUpdateAsync(s => s.SetProperty(x => x.o.Region, x => x.c.Region));
// UPDATE `orders` AS `o` SET `region` = `c`.`region` FROM `customers` AS `c` WHERE `o`.`customerid` = `c`.`id` AND `c`.`region` = 'eu'
```

- With `FROM`, a target row that two or more joined rows match fails with `CamusException` `CADB0400`, and nothing is written. SQL Server and PostgreSQL update such a row with one of the matches. Group the other table first, so that each target row matches one row.
- A table with a composite primary key uses the same alias form for a filter that needs a subquery: `UPDATE t AS a ... FROM ...` or `DELETE FROM t AS a WHERE EXISTS (...)` (server 2026-11-14 or later).
- An outer join in such a statement throws `InvalidOperationException`.
- Tracked entities and `[Timestamp]` row versions are not updated; set the version in `SetProperty` if needed.

## Empty a table

`Database.TruncateTable` and `Database.TruncateTableAsync` run `TRUNCATE TABLE` on one table. The server drops all rows at once and reads or deletes no row, so the cost does not depend on the table size. Use it instead of `RemoveRange` on a whole table: `RemoveRange` loads every row and can go over the mutation limit of a transaction.

```csharp
await ctx.Database.TruncateTableAsync("orders");   // the driver quotes the name
ctx.ChangeTracker.Clear();                         // tracked entities do not change
```

- The table keeps its columns, indexes and grants.
- Call it outside `BeginTransaction`. In an explicit transaction it throws `CADB0538`, because a rollback cannot undo a truncate.
- It returns no row count.
- The server keeps the old rows for its retention period. `SHOW ORPHAN TABLES` lists them, and `CREATE TABLE t_before RELINK TO '<id>'` restores them as a different table.

