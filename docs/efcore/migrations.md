# EF Core: migrations

Supported migration operations and their SQL, schema editions, comments, column storage, and the rights a migrator needs.

## Migrations

A migration is a C# class EF Core generates from a model change. The EF tools need no extra flags:

```shell
dotnet ef migrations add InitialCreate
dotnet ef database update
```

| Operation | Generated SQL |
| --- | --- |
| Create table | `CREATE TABLE t (col TYPE [NOT NULL], ..., PRIMARY KEY (col1, ...))` |
| Drop / rename table | `DROP TABLE t` / `ALTER TABLE t RENAME TO new_name` |
| Add column | `ALTER TABLE t ADD COLUMN col TYPE [NOT NULL] [DEFAULT (value)]` |
| Drop / rename column | `ALTER TABLE t DROP COLUMN col` / `RENAME COLUMN old TO new` |
| Alter column nullability | `ALTER TABLE t ALTER COLUMN col SET NOT NULL` / `DROP NOT NULL` |
| Add check constraint / foreign key | `ALTER TABLE t ADD CONSTRAINT name CHECK (expr)` / `FOREIGN KEY (col) REFERENCES p (col) [ON DELETE RESTRICT]` |
| Drop check constraint or foreign key | `ALTER TABLE t DROP CONSTRAINT name` |
| Create index, unique index, or unique constraint (alternate key) | `CREATE [UNIQUE] INDEX name ON t (col1, ...)` |
| Drop index or unique constraint | `ALTER TABLE t DROP INDEX name` |
| Rename index | `ALTER TABLE t RENAME INDEX old TO new` |
| Table / column / index comment | `COMMENT ON TABLE t` / `COLUMN t.col` / `INDEX t.name IS '...'` |
| Column storage strategy | inline `STORAGE X` on create / add column; `ALTER TABLE t ALTER COLUMN col SET STORAGE X` |
| Rewrite stored rows (`migrationBuilder.RewriteStorage`) | `ALTER TABLE t REWRITE STORAGE [INLINE]` |
| Empty a table (`migrationBuilder.TruncateTable`) | `TRUNCATE TABLE t` |
| Start a schema edition (`migrationBuilder.BeginEdition`) | `BEGIN EDITION 'name' [WITH (DEADLINE = '...')]` |
| Raw SQL | passed through as-is |

`AlterColumn` can change only nullability, storage strategy or comment. It can change the type of a column only in a [schema edition](#schema-editions).

`migrationBuilder.TruncateTable("t")` runs outside the migration transaction, because CamusDB refuses `TRUNCATE` in a transaction (`CADB0538`). If a later step fails, the table stays empty. A truncate has no automatic reverse, so write `Down` for it yourself (see [Empty a table](saving-data.md#empty-a-table)). Run `ANALYZE` on the table after you fill it again, because the optimizer has no statistics for the new rows.

`HasCheckConstraint` emits `CONSTRAINT name CHECK (expr)` inside `CREATE TABLE`. `DropCheckConstraint` also drops a named `NOT NULL` constraint.

```csharp
public partial class AddStockColumn : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.AddColumn<int>(
            name: "Stock",
            table: "products",
            type: "int64",
            nullable: false,
            defaultValue: 0);

        migrationBuilder.CreateIndex(
            name: "idx_products_name",
            table: "products",
            column: "Name",
            unique: true);

        migrationBuilder.AddCheckConstraint(
            name: "ck_products_stock",
            table: "products",
            sql: "Stock >= 0");
    }

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropCheckConstraint(name: "ck_products_stock", table: "products");
        migrationBuilder.DropIndex(name: "idx_products_name", table: "products");
        migrationBuilder.DropColumn(name: "Stock", table: "products");
    }
}
```

## The migration transaction

EF Core runs the commands of a migration in a transaction. A command that suppresses the transaction runs outside it: EF Core commits the open transaction before the command and begins a new one after it.

The server setting `transactional_ddl_enabled` decides what a schema statement does in that transaction. The server got this setting on 2026-11-22, and it is on by default since 2026-11-29:

- **Setting off, or an older server.** Each schema statement commits at once. A failed migration keeps the schema statements that ran before the failure.
- **Setting on.** The schema statements that stay in the transaction roll back with it. A failed migration undoes them, together with the rows it wrote.

With the setting on, the server refuses some statements in a transaction (`CADB0538`). With the setting off, a schema statement on a table that the open transaction wrote makes the commit fail (`CADB0502`). The provider runs these commands outside the migration transaction:

| Command | Outside the transaction |
| --- | --- |
| Restart sequence, `TruncateTable`, `RewriteStorage` | Always |
| Create index, unique index or unique constraint; add column with `NOT NULL` or a default; add check constraint; `SET NOT NULL`; add foreign key | When the transaction wrote rows to the table. Also when the transaction changed the table before, unless it created the table |
| Add foreign key | Also when the transaction wrote rows to the referenced table. On an existing table, also when the transaction created or changed the referenced table |
| Drop foreign key, drop check constraint, `DROP NOT NULL`, `SET STORAGE` | When the transaction wrote rows to the table |

Every other command stays in the transaction. This includes create, drop and rename table, a nullable add column with no default, drop and rename column, drop and rename index, comments, the other sequence commands and raw SQL. A raw SQL step keeps its own `suppressTransaction` value.

Thus one command that reads the rows of an existing table (for example a new index) stays in the transaction, and the next such command on the same table runs outside. To keep a migration atomic, make that command the first one on its table.

The provider forgets what the transaction created, changed and wrote at each command that runs outside, because that command ends the transaction. A raw SQL step can change any table, so after it the next command in the table above runs outside.

With the setting on, a check constraint, a `SET NOT NULL` and a foreign key on an existing table hold for every transaction from the command on, before the migration commits. A rollback removes them.

A server from before this rule (the first version of the setting) refuses more statements. With the setting on, use a server that is as new as the provider.

EF Core logs `NonTransactionalMigrationOperationWarning` for each command that runs outside the transaction. The warning is correct for every server: a failure after such a command leaves the migration partly applied. EF Core also refuses to run a migration with such a command inside a transaction that you began yourself.

With the setting off, a command that runs outside the transaction changes nothing for the schema statement itself, because the statement commits at once in both cases. The only difference is for the rows of `InsertData` and raw SQL steps before the command: they commit before the command, not at the end of the migration.

## Schema editions

A schema edition is a named version of the schema. The old version of the application uses the old names and types with `Database=shop`, and the new version uses the new ones with `Database=shop@v2`. For the deploy sequence and the error codes, see [Schema editions and database aliases](../client/schema-editions.md).

`dotnet ef migrations add` does not generate an edition. Change the generated `Up` by hand:

1. Add `BeginEdition` before the steps of the edition.
2. Add `Using` and `DownUsing` to the steps that need an expression.
3. Put the steps that add a column to a table before the other steps on that table.

```csharp
protected override void Up(MigrationBuilder migrationBuilder)
{
    migrationBuilder.BeginEdition("v2", deadline: TimeSpan.FromDays(2));

    migrationBuilder.AddColumn<string>("region", "orders", "string", nullable: false)
        .Using("'unknown'");

    migrationBuilder.AlterColumn<long>("total", "orders", "int64", nullable: false, oldClrType: typeof(double), oldType: "float64")
        .Using("CAST(total * 100 AS int64)")
        .DownUsing("CAST(total AS float64) / 100");

    migrationBuilder.DropColumn("legacy_flag", "orders")
        .DownUsing("false");

    migrationBuilder.RenameColumn("note", "orders", "remark");
    migrationBuilder.RenameTable("orders", newName: "customer_orders");
}

protected override void Down(MigrationBuilder migrationBuilder)
    => migrationBuilder.Sql("ALTER DATABASE shop ROLLBACK EDITION 'v2'", suppressTransaction: true);
```

`Using` computes the new column when the old application writes a row. `DownUsing` computes the old column when the new application writes a row. The text goes to the server as it is.

| Step | `Using` | `DownUsing` |
| --- | --- | --- |
| `AddColumn` | Optional. A `NOT NULL` column needs it or a default | - |
| `AlterColumn` that changes the type | Required | Required |
| `AlterColumn` that sets `NOT NULL` | Required in an edition | Optional. Without it, the old column takes the new value |
| `DropColumn` | - | Optional. A `NOT NULL` column needs it or a default |

The rules of the provider:

- The edition block starts at `BeginEdition` and ends at the end of the migration. The steps before `BeginEdition` commit first. A migration can have one `BeginEdition`.
- The block is one transaction. If a step fails, nothing of the block applies.
- EF Core commits the block, and then it writes the row in `__EFMigrationsHistory`. The server refuses a row write in the block.
- A step that suppresses the transaction (`TruncateTable`, `RewriteStorage`, or `Sql` with `suppressTransaction: true`) throws `InvalidOperationException` in the block. It would commit the block too early.
- `Using` and `DownUsing` without `BeginEdition` throw `InvalidOperationException`.
- A step that changes the type of a column can change nothing else of that column.
- Use `BeginEdition`, not `migrationBuilder.Sql("BEGIN EDITION ...")`. With raw SQL, the provider does not know the block, and the migration fails.

The server refuses other steps in the block, such as `InsertData`, and `CreateIndex` on an existing table (`CADB0538`). Put them in another migration.

Before you run the migration:

- Use the database name alone in the connection string of the migrator. After the deadline, use the new edition name.
- Raise `Database.SetCommandTimeout(...)`. A column with `Using` and a change of type fill the column of each row that exists.
- Complete the edition after the deploy, with `ALTER DATABASE shop COMPLETE EDITION 'v2'`. Do not put this statement in the same `MigrateAsync` run, because the old application still uses the old edition at that time.

`Down` works until you complete the edition. The server never uses the name of an edition again, so the same `Up` fails with `CADB0854` after a `Down`. Change the name in `BeginEdition` before you run it again.

EF Core logs `NonTransactionalMigrationOperationWarning` for the comment line that starts the block. If the process stops between the commit of the block and the history row, the edition exists and the history row does not. The next run then fails with `CADB0854`. Read `SHOW EDITIONS` to make sure that the edition is `Active`. Then add the row:

```sql
INSERT INTO `__EFMigrationsHistory` (`MigrationId`, `ProductVersion`) VALUES ('20261215000000_OrdersV2', '10.0.13');
```

## Comments

`HasComment` (or `[Comment]`) works on tables, columns and indexes:

```csharp
modelBuilder.Entity<User>(b =>
{
    b.ToTable("users", t => t.HasComment("Application users"));
    b.Property(u => u.Id).HasComment("Internal user identifier");
    b.Property(u => u.Email).HasComment("Unique login email address");
    b.HasIndex(u => u.Email, "email_idx").IsUnique().HasComment("Lookup by login email");
});
```

```sql
CREATE TABLE IF NOT EXISTS `users` (
`id` OID NOT NULL COMMENT 'Internal user identifier',
`email` STRING NOT NULL COMMENT 'Unique login email address',
PRIMARY KEY (`id`)
) COMMENT 'Application users';
CREATE UNIQUE INDEX IF NOT EXISTS `email_idx` ON `users` (`email`);
COMMENT ON INDEX `users`.`email_idx` IS 'Lookup by login email';
```

Removing a comment emits `IS NULL` (not `IS ''`). Generation fails on a comment with a control character, a backslash before a quote, a trailing backslash, or over 65 535 characters.

The primary key index cannot have a comment. A database comment needs raw SQL: `migrationBuilder.Sql("COMMENT ON DATABASE app IS '...'")`.

## Descending index columns

`IsDescending` sets the direction of each index column:

```csharp
modelBuilder.Entity<AuditEntry>(b =>
{
    b.HasIndex(e => new { e.TenantId, e.CreatedAt, e.Id }).IsDescending(false, true, true);
});
```

```sql
CREATE INDEX IF NOT EXISTS `IX_audit_TenantId_CreatedAt_Id` ON `audit` (`TenantId`, `CreatedAt` DESC, `Id` DESC);
```

The server has no backward index scan. An ascending index cannot give `ORDER BY CreatedAt DESC`, so such a query reads and sorts every match. With the index above, `WHERE TenantId = @t ORDER BY CreatedAt DESC, Id DESC LIMIT 50` reads the first 50 index entries and stops.

- `IsDescending()` with no arguments makes every column descending.
- With no `IsDescending`, every column is ascending.
- The server refuses `DESC` on a `STRING`, `BYTES` or `ARRAY` column.
- A GIN index has no key order, so generation fails on a GIN index with a descending column.
- `EnsureCreated` creates no index of the model, so it has no directions to apply. Use a migration.

Releases before 0.19.12 ignored `IsDescending`, and wrote every column ascending with no error. Indexes made by those releases are ascending in the database. Drop and create such an index again to get its directions.

## Large values

`HasStorage` sets the [storage strategy](../client/data-types.md#large-values) (how a large value is stored) of a `string`, `byte[]` or array property:

```csharp
modelBuilder.Entity<Doc>(b =>
{
    b.Property(d => d.Body);                                                  // EXTENDED, the default
    b.Property(d => d.Thumbnail).HasStorage(CamusColumnStorage.External);
    b.Property(d => d.Embedding).HasMaxLength(3072).HasStorage(CamusColumnStorage.Plain);
});
```

```sql
CREATE TABLE IF NOT EXISTS `docs` (
`Id` OID NOT NULL,
`Body` STRING NOT NULL,
`Thumbnail` BYTES STORAGE EXTERNAL,
`Embedding` BYTES(3072) STORAGE PLAIN,
PRIMARY KEY (`Id`)
);
```

- `IsVector` sets `STORAGE PLAIN`, the size and a dimension check in one call. See [Vector search](querying.md#vector-search).
- No `HasStorage` means no clause.
- Removing a strategy emits `SET STORAGE EXTENDED`.
- `HasStorage` on another column type fails model validation (server code `CADB0414`).

`SET STORAGE` affects future writes only. To convert stored rows, add `RewriteStorage` by hand. It runs outside the migration transaction:

```csharp
protected override void Up(MigrationBuilder migrationBuilder)
{
    migrationBuilder.AlterColumn<byte[]>(
        name: "Embedding", table: "docs", type: "bytes", maxLength: 3072, nullable: true,
        oldClrType: typeof(byte[]), oldType: "bytes", oldMaxLength: 3072, oldNullable: true)
        .Annotation("Camus:ColumnStorage", CamusColumnStorage.Plain)
        .OldAnnotation("Camus:ColumnStorage", CamusColumnStorage.Extended);

    migrationBuilder.RewriteStorage("docs");            // ALTER TABLE `docs` REWRITE STORAGE
}
```

Outside a migration, use `context.Database.RewriteStorageAsync("docs")` (`inline: true` reverts to inline). Raise `Database.SetCommandTimeout(...)` for a large table.

## Migrating without superuser rights

`MigrateAsync()` and `EnsureCreatedAsync()` send `CREATE DATABASE IF NOT EXISTS` only if `SHOW DATABASE` returns `CADB0010` (does not exist). So an account without superuser rights (the right to create databases) can migrate an existing database:

```sql
GRANT SELECT, INSERT, CREATE TABLE, ALTER, INDEX ON shop.* TO migrator;
```

- Add `DROP`, `UPDATE` or `DELETE` if a migration drops objects or changes rows.
- If the database does not exist, `CREATE DATABASE` fails with `CADB0517`. Create it as a superuser first.
- Other errors from the check, such as a failed login, propagate.

The provider takes no migration lock. Run one migrator at a time.
