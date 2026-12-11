# C# extensions: procedures, triggers and functions

The server can run C# from an extension assembly that the operator deploys, or from an [inline function](#inline-functions) or an [inline procedure](#inline-procedures) whose C# body is in the SQL. The driver needs no setup.

## Procedures

`CALL` runs a procedure. `ExecuteNonQueryAsync` returns the rows it changed:

```csharp
await using CamusCommand call = connection.CreateCamusCommand("CALL transfer(@from, @to, @amount)");
call.Parameters.Add("@from", ColumnType.String, "alice");
call.Parameters.Add("@to", ColumnType.String, "bob");
call.Parameters.Add("@amount", ColumnType.Integer64, 30L);

int changedRows = await call.ExecuteNonQueryAsync();
```

With `CommandType.StoredProcedure`, `CommandText` is the name. Parameters pass by position, in collection order:

```csharp
await using CamusCommand call = connection.CreateCamusCommand("transfer");
call.CommandType = CommandType.StoredProcedure;
call.Parameters.Add("from", ColumnType.String, "alice");
call.Parameters.Add("to", ColumnType.String, "bob");
call.Parameters.Add("amount", ColumnType.Integer64, 30L);

await call.ExecuteNonQueryAsync();
```

- The name is letters, digits and `_`, and it does not start with a digit. Put a name that is a keyword between backticks: `` "`order`" `` sends ``CALL `order`(...)`` (server 0.20.1 and later). Other text throws `InvalidOperationException`.
- Input parameters only; no output or return value.
- A reader gets no rows; `RecordsAffected` is the count.
- `CALL` is never prepared. It joins the current transaction. An error rolls back its writes.
- `CALL` needs the `EXECUTE` privilege (see [Who can call](#who-can-call)). Another user gets `CADB0517`.
- `CommandType.TableDirect` throws `NotSupportedException`.

## Triggers and functions

A trigger runs on row insert, update or delete. `CREATE TRIGGER` and `DROP TRIGGER` are DDL:

```csharp
await using CamusCommand create = connection.CreateCamusCommand(
    "CREATE TRIGGER audit ON orders AFTER INSERT, UPDATE, DELETE EXTERNAL NAME 'MyCompany.Ext.AuditTrigger'");
await create.ExecuteNonQueryAsync();
```

Call a function like a built-in: `SELECT slugify(title) FROM posts`. `SHOW EXTENSIONS` (superuser) lists loaded assemblies. `CREATE EXTENSION`, `ALTER EXTENSION` and `DROP EXTENSION` are DDL.

## Inline functions

An inline function is a scalar function whose C# body is dollar-quoted text in `CREATE FUNCTION`. No DLL is deployed, and the user needs the `CREATE` privilege on the database, not superuser. The server setting `inline_functions_enabled` must be `true`:

```csharp
await using CamusCommand create = connection.CreateCamusCommand("""
    CREATE OR REPLACE FUNCTION slugify(s STRING) RETURNS STRING LANGUAGE csharp AS $$
        return s.Trim().ToLowerInvariant().Replace(' ', '-');
    $$
    """);
await create.ExecuteNonQueryAsync();

await using CamusCommand query = connection.CreateCamusCommand("SELECT slugify(title) FROM posts");
```

- `CREATE [OR REPLACE] FUNCTION`, `DROP FUNCTION` and `ALTER FUNCTION ... OWNER TO` are DDL. Send them with `ExecuteNonQueryAsync`.
- The driver sends the body as written. A body that holds `$$` takes a tagged quote: `$fn$ ... $fn$`.
- `SHOW FUNCTIONS` and `SHOW CREATE FUNCTION name` return rows.
- With `TraceQueryText=Sanitized`, the body is a literal: `db.query.text` shows `AS ?`.
- Types: `INT64`, `FLOAT64`, `FLOAT32`, `BOOL`, `STRING`, `UUID`, `BYTES`, `DATETIME`, `NUMERIC` and `ARRAY(E)`. Read the result with the usual getters ([Data types](data-types.md)).

## Inline procedures

An inline procedure is a procedure whose C# body is dollar-quoted text in `CREATE PROCEDURE`. It needs server 0.20.1 or later. No DLL is deployed, and the user needs the `CREATE` privilege on the database. The server setting `inline_procedures_enabled` must be `true`:

```csharp
await using CamusCommand create = connection.CreateCamusCommand("""
    CREATE OR REPLACE PROCEDURE transfer(source STRING, target STRING, amount INT64) LANGUAGE csharp AS $$
        await Sql.Set("n", source).Set("a", amount)
                 .ExecuteAsync("UPDATE accounts SET balance = balance - @a WHERE name = @n");
        await Sql.Set("n", target).Set("a", amount)
                 .ExecuteAsync("UPDATE accounts SET balance = balance + @a WHERE name = @n");
    $$
    """);
await create.ExecuteNonQueryAsync();
```

Call it as in [Procedures](#procedures). `CALL` returns the number of rows that the SQL of the body changed.

- `CREATE [OR REPLACE] PROCEDURE`, `DROP PROCEDURE` and `ALTER PROCEDURE ... OWNER TO` are DDL. Send them with `ExecuteNonQueryAsync`.
- The driver sends the body as written. The `@a` and `@n` names in the body belong to the SQL of the body, not to the command. A body that holds `$$` takes a tagged quote: `$p$ ... $p$`.
- The SQL of the body runs with the rights of the procedure's owner, for each caller.
- `SHOW PROCEDURES` and `SHOW CREATE PROCEDURE name` return rows.
- The name is a plain identifier, as for a function. Functions and procedures share one name space.

## Who can call

The `EXECUTE` privilege controls who can call C# code. A superuser, and the owner of an inline function or inline procedure, can always call it. These are the defaults:

| Object | Who can call it before a `GRANT` or a `REVOKE` |
| --- | --- |
| Inline function | Every user |
| Function, aggregate or table function of an extension | Every user |
| Inline procedure | Its owner and superusers |
| Procedure of an extension | Superusers |

Grant or revoke it with SQL. `PUBLIC` is every user:

```sql
GRANT EXECUTE ON PROCEDURE transfer TO teller;
GRANT EXECUTE ON EXTENSION geo TO app;              -- all members of the extension
REVOKE EXECUTE ON FUNCTION slugify FROM PUBLIC;     -- close a function
```

- A call without the privilege gets `CADB0517`, and the message names the object.
- `ALL PRIVILEGES` does not include `EXECUTE`.
- A `REVOKE` that leaves the user able to call the object succeeds with a warning. Read it in `CamusCommand.LastWarning`.
- A statement whose function or procedure changed between the privilege check and the call gets `CADB0504`. `SerializableRetryHelper.IsRetryable` is `true` for it, so the [retry helpers](transactions.md) run it again.

Servers before 0.20.1 have no `EXECUTE` privilege: there, `CALL` needs a superuser, and each user can call each function. Full rules: "EXECUTE on functions and procedures" in `docs/sql-authentication.md` in the server repository.

## Errors

`CamusException.Code` is `CADB08xx`: `CADB0822` a procedure threw, `CADB0818` a trigger threw, `CADB0817` the node lacks that extension build (not retried). After a serializable conflict, a procedure or trigger can run again. Full rules: `docs/csharp-extensions.md` in the server repository.

Inline functions: `CADB0838` the body does not compile, `CADB0839` the body uses a type or member that is not allowed, `CADB0840` a call went over its time, memory, array or stack budget, `CADB0841` the feature is off, `CADB0842` the name is taken, `CADB0843` no function has that name, `CADB0844` a view, a CHECK or a procedure body uses the function, `CADB0845` this node cannot compile it, and `CADB0809` the body threw. The driver retries none of them.

Inline procedures use the same compile and budget codes (`CADB0838` to `CADB0841`). Also: `CADB0822` the body threw, `CADB0823` the body caught an error of its own SQL and returned, `CADB0851` the name is taken, and `CADB0852` the owner of the procedure does not exist. A superuser fixes `CADB0852` with `ALTER PROCEDURE ... OWNER TO`. The driver retries none of them.
