# EF Core: extension functions and limitations

Calling server-side C# extensions from EF Core, and what the provider does not support.

## Extension functions

Map a C# function that the server loads ([C# extensions](../client/csharp-extensions.md)), or an [inline function](../client/csharp-extensions.md#inline-functions), with `HasDbFunction`:

```csharp
public class AppDbContext : DbContext
{
    public static string Slugify(string value) => throw new NotSupportedException();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDbFunction(typeof(AppDbContext).GetMethod(nameof(Slugify))!).HasName("slugify");
    }
}

List<Post> posts = await ctx.Posts.Where(p => AppDbContext.Slugify(p.Title) == "hello-world").ToListAsync();
// WHERE slugify(`p`.`title`) = 'hello-world'
```

The server has no schemas, so the name is written bare. It must be a plain identifier (a letter or `_`, then letters, digits or `_`), or translation throws `InvalidOperationException`.

Run a procedure with `ctx.Database.ExecuteSqlAsync($"CALL transfer({from}, {to}, {amount})")`. Create a trigger or an inline function with `migrationBuilder.Sql("CREATE TRIGGER ...")` or `migrationBuilder.Sql("CREATE FUNCTION ... AS $$ ... $$")` (no model API). The migration sends the text as one command, so the `;` characters in a body are safe.

## Provider Limitations

- No computed columns.
- Keys must be `string`, `int`, `long`, `short` or `Guid`.
- `[ConcurrencyCheck]` works on `short`/`int`/`long`; `[Timestamp]`/`IsRowVersion()` on `byte[]` (provider-generated). A stale write throws `DbUpdateConcurrencyException`.
- Foreign keys run only `NO ACTION`/`RESTRICT` on the server; `Cascade`, `SetNull` and `SetDefault` affect tracked dependents only ([Relationships](relationships-and-concurrency.md#relationships-and-foreign-keys)). No foreign-key cycles.
- `ALTER COLUMN` changes only nullability, storage strategy and comment. A migration that changes a column type throws `NotSupportedException`, unless the step is in a [schema edition](migrations.md#schema-editions). Without an edition, drop and recreate the column.
- `CHECK` must be a deterministic single-row predicate: no subqueries, aggregates or volatile functions (`now()`, `gen_uuid_v4/v7()`). A violation throws `CamusException` `CADB0303` (in `DbUpdateException`). A `NULL` operand passes.
- `array(T)` maps `long[]`, `string[]`, `double[]`, `bool[]`. It is written whole only, and has no default or seed data. A query can use `Contains`, `Count`, `Any` and `Length` on it, and no other element query ([Arrays](model-and-types.md#arrays)).
- A `NUMERIC` with more than 28–29 significant digits throws `InvalidCastException` when read into a `decimal`.
- A correlated `SelectMany` or a per-row `Take`/`Skip` needs `LATERAL` (server 2026-11-15 or later) or `ROW_NUMBER()` (server 2026-10-30 or later). An inline or parameter array that a query uses for more than `Contains` needs a `VALUES` list (server 2026-11-16 or later), and `Math.Max`/`Math.Min` need `greatest`/`least` (server 2026-11-17 or later) ([Joins](querying.md#joins), [Inline and parameter collections](querying.md#inline-and-parameter-collections)).
- `WithCache(...)` has no effect on a join, a view, or a query in an explicit transaction. A materialized view caches.
- Views are read-only and not scaffolded. A materialized view changes only by `REFRESH`.
- An `ExecuteUpdate` that sets a value from another table, and an `ExecuteUpdate`/`ExecuteDelete` with a join, correlated subquery or `Take`/`Skip` on a composite key, need a server from 2026-11-14 or later. With `UPDATE ... FROM`, a target row that two joined rows match fails with `CADB0400` ([Bulk Update and Delete](saving-data.md#bulk-update-and-delete)).
- `Math.Round` translates only with `MidpointRounding.AwayFromZero`, and `MathF` does not translate ([Math functions](querying.md#math-functions)).
- `string.Join` and `string.Concat` over a group do not translate: the server has no `string_agg` or `group_concat` aggregate.
- `decimal.ToString()`, `float.ToString()` and the `ToString()` of the date types do not translate ([Query](querying.md#query)).
