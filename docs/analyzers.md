# Analyzers

`CamusDB.Client` contains Roslyn analyzers that find unsafe transaction code when you compile. You get them in each project that references `CamusDB.Client`, `CamusDB.EntityFrameworkCore`, `CamusDB.Dapper` or `CamusDB.OpenTelemetry`. They need no setup.

| Rule | Default | Finds |
| --- | --- | --- |
| [CAMUS004](#camus004) | Warning | A side effect outside the database in a delegate that a retry runs again |
| [CAMUS005](#camus005) | Error | An isolation level that CamusDB does not support |
| [CAMUS014](#camus014) | Warning | A catch clause that hides a database failure in a transaction |
| [CAMUS015](#camus015) | Warning | CamusDB commands in a `TransactionScope` |
| [CAMUS016](#camus016) | Warning | A retry loop that uses a transaction which begins outside the loop |
| [CAMUS017](#camus017) | Warning | A commit of a transaction that a pipeline already committed |

The rules analyze one method at a time. They do not follow a call into another method. Each rule reports only code that is almost always wrong. Thus a rule can miss unsafe code, but a diagnostic is rarely wrong.

The analyzers need a C# compiler from the .NET 8 SDK or later.

## Configure the rules

Set the severity of a rule in `.editorconfig`:

```ini
[*.cs]
dotnet_diagnostic.CAMUS015.severity = error
dotnet_diagnostic.CAMUS004.severity = suggestion
```

Set the severity of all the rules with their category, `CamusDB`. The value `none` turns them off:

```ini
[*.cs]
dotnet_analyzer_diagnostic.category-CamusDB.severity = none
```

To suppress one diagnostic, use `#pragma warning disable CAMUS014` or `[SuppressMessage("CamusDB", "CAMUS014")]`.

## CAMUS004

**Side effect in a retried transaction delegate**

`SerializableRetryHelper.ExecuteAutocommitAsync` and the EF Core execution strategy run the full delegate again after a transaction conflict. The EF Core methods are `Execute`, `ExecuteAsync`, `ExecuteInTransaction` and `ExecuteInTransactionAsync`. A call that changes something outside the database runs one time for each attempt. The rollback of the transaction does not undo it.

```csharp
await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
{
    await using CamusTransaction tx = await connection.BeginTransactionAsync(ct);
    // ... writes ...
    await http.PostAsync("https://example.com/orders", content, ct);   // CAMUS004
    await tx.CommitAsync(ct);
});
```

The rule reports a side effect when a database operation can fail after it:

- A database operation comes later in the delegate.
- A loop around the call contains a database operation.
- The method is `ExecuteInTransaction` or `ExecuteInTransactionAsync`, which commit after the delegate returns.

A call after the last database operation runs only in the attempt that succeeded. The rule does not report it.

**Fix:** Move the call after the commit, or out of the delegate. If a message must go out only after a successful commit, use an outbox. Write the message to a table in the same transaction. Let a different process send it.

The rule knows these side effects:

- HTTP requests that can change data: `HttpClient.PostAsync`, `PutAsync`, `PatchAsync`, `DeleteAsync`, `Send`, `SendAsync`, and the `PostAsJsonAsync`, `PutAsJsonAsync` and `PatchAsJsonAsync` extensions. A GET request is not a side effect.
- Email: `System.Net.Mail.SmtpClient`, MailKit and SendGrid.
- Messages: Azure Service Bus, Event Hubs, Event Grid and Storage Queues, Amazon SQS and SNS, Google Pub/Sub, Kafka, RabbitMQ and Redis publish.
- Background jobs: Hangfire.

Add the APIs of your project with the `camusdb.side_effect_apis` key. The value is a comma-separated list. An entry is a type, which includes all its methods, or a `Type.Method` name. Use the metadata name of a generic type, for example ``Contoso.IBus`1``. A `T:` or `M:` prefix, as in documentation IDs, makes an entry a type or a method only.

```ini
[*.cs]
camusdb.side_effect_apis = Contoso.Mail.IMailer, M:Contoso.Billing.PaymentGateway.Charge
```

The rule analyzes a lambda or an anonymous method in the call. It does not analyze a method group, such as `ExecuteAutocommitAsync(SaveOrderAsync)`.

## CAMUS005

**Unsupported transaction isolation level**

`CamusConnection` supports `ReadCommitted`, `Serializable`, `Snapshot` and `Unspecified`. For `RepeatableRead`, `ReadUncommitted` and `Chaos`, it throws `NotSupportedException` when the transaction begins.

```csharp
connection.BeginTransaction(IsolationLevel.RepeatableRead);              // CAMUS005
await db.Database.BeginTransactionAsync(IsolationLevel.ReadUncommitted); // CAMUS005
```

**Fix:** Use `Serializable` (the server default) or `ReadCommitted`. See [Isolation level, mode, and optimistic locking](https://github.com/camusdb/camusdb-dotnet/blob/main/docs/client/transactions.md#isolation-level-mode-and-optimistic-locking).

The rule checks an isolation level that is a constant. It always checks a call on a `CamusConnection`. It checks a call on `DbConnection`, `IDbConnection` or EF Core (`Database.BeginTransaction`, `ExecuteInTransaction`) only when the project references no other ADO.NET provider. Examples of other providers are Npgsql, SqlClient, SQLite and MySqlConnector.

## CAMUS014

**Exception caught and not rethrown in a transaction**

A catch clause that does not rethrow hides a failed database operation. The rule reports it in two places.

In a retried delegate, the retry helper does not see the conflict, so no retry occurs:

```csharp
await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
{
    await using CamusTransaction tx = await connection.BeginTransactionAsync(ct);
    try
    {
        // ... writes ...
        await tx.CommitAsync(ct);
    }
    catch (Exception ex)   // CAMUS014: the conflict does not reach the retry
    {
        logger.LogError(ex, "Order failed");
    }
});
```

Before a commit, the code continues to the commit. Then the commit fails, or it commits only part of the work:

```csharp
foreach (Order order in orders)
{
    try
    {
        await Insert(tx, order);
    }
    catch (CamusException)   // CAMUS014
    {
    }
}
await tx.CommitAsync();
```

**Fix:** Rethrow the exception, or roll back the transaction. In a retried delegate, let the conflict go out of the delegate.

The rule reports a catch clause that can catch a `CamusException` (or the `DbUpdateException` of EF Core) when the try block has a database operation. It does not report these clauses:

- A clause with a `when` filter.
- A clause that throws, or that calls a method marked `[DoesNotReturn]`.
- A clause that keeps the exception in a variable, for example `error = ex`.
- Outside a retried delegate: a clause that rolls back, that records the failure in a variable (`failed = true`), or that returns.

## CAMUS015

**CamusDB commands do not join a TransactionScope**

`CamusDB.Client` does not enlist in `System.Transactions`. A command in a `TransactionScope` runs outside the scope. It commits when it runs. A scope that you dispose without `Complete()` does not roll it back. EF Core on CamusDB does the same, and it gives no error.

```csharp
using (TransactionScope scope = new())   // CAMUS015
{
    await insertOrder.ExecuteNonQueryAsync();
    await insertInvoice.ExecuteNonQueryAsync();
    scope.Complete();
}
```

**Fix:** Use a CamusDB transaction: `connection.BeginTransactionAsync()`, or `db.Database.BeginTransactionAsync()` in EF Core. See [Transactions](https://github.com/camusdb/camusdb-dotnet/blob/main/docs/client/transactions.md).

The scope is the body of a `using` statement, or the statements after a `using` declaration in the same block. The rule does not report `TransactionScopeOption.Suppress`. A database operation counts when it is a call on a CamusDB.Client type. When CamusDB is the only ADO.NET provider of the project, EF Core, Dapper and ADO.NET calls also count.

## CAMUS016

**Retry loop uses a transaction that begins outside the loop**

After a conflict, the server aborts the transaction. A retry must replay the work from `BEGIN` in a new transaction. A loop that retries on the same transaction sends the statements again on a transaction that no longer exists.

```csharp
CamusTransaction tx = await connection.BeginTransactionAsync();
for (int attempt = 0; attempt < 5; attempt++)
{
    try
    {
        command.Transaction = tx;   // CAMUS016
        await command.ExecuteNonQueryAsync();
        await tx.CommitAsync();
        break;
    }
    catch (CamusException ex) when (SerializableRetryHelper.IsRetryable(ex))
    {
    }
}
```

**Fix:** Begin the transaction in the loop, or use `SerializableRetryHelper.ExecuteAutocommitAsync`. See [Serializable isolation and retries](https://github.com/camusdb/camusdb-dotnet/blob/main/docs/client/transactions.md#serializable-isolation--retries).

A loop is a retry loop when a catch clause in its body calls `SerializableRetryHelper.IsRetryable`, or compares with `CADB0502`, `CADB0504` or `CADB0505`. The rule then reports each transaction variable that the loop uses but does not declare or assign. A transaction variable is a local or a parameter of type `DbTransaction`, `IDbTransaction` or `IDbContextTransaction`.

## CAMUS017

**Transaction committed after its pipeline committed it**

`CamusPipeline.CommitAsync` sends the queued statements and the commit in one exchange. A later `Commit` or `CommitAsync` on the same transaction throws `InvalidOperationException`.

```csharp
CamusPipeline pipeline = tx.CreatePipeline();
// ... queue statements ...
await pipeline.CommitAsync();
await tx.CommitAsync();   // CAMUS017
```

**Fix:** Remove the second commit. A `RollbackAsync` after the pipeline commit does nothing, so the rule does not report it. See [Pipelined transactions](https://github.com/camusdb/camusdb-dotnet/blob/main/docs/client/transactions.md#pipelined-transactions).

The rule reports the commit when it runs after the pipeline commit on the same path. Two branches of one `if`, `switch` or `try` statement do not count.
