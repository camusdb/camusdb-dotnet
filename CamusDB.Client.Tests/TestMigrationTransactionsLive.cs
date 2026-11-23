/**
 * This file is part of CamusDB
 *
 * Live coverage for the migration transaction. The generated commands run through EF Core's
 * IMigrationCommandExecutor, which is the path MigrateAsync takes, so the transaction that EF Core
 * begins, commits and suppresses is the real one. Each test works in a database of its own, which it
 * drops at the end. TestMigrationTransactions pins which command suppresses the transaction.
 *
 * TestMixedMigrationApplies runs against the shared instance, with transactional_ddl_enabled on or
 * off. TestFailedMigrationRollsBackItsSchema and TestMigrationOfExistingTablesIsAtomic need the setting
 * on, so they are opt-in:
 *   start the server with transactional_ddl_enabled: true in its YAML config
 *   export CAMUSDB_TEST_TRANSACTIONAL_DDL=true
 *   export CAMUSDB_TEST_ENDPOINT=http://host:port   (default http://localhost:5095)
 *   dotnet test --filter FullyQualifiedName~TestMigrationTransactionsLive
 */

using System.Data.Common;
using CamusDB.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.EntityFrameworkCore.Storage;

namespace CamusDB.Client.Tests;

public class TestMigrationTransactionsLive
{
    private static bool TransactionalDdl =>
        string.Equals(Environment.GetEnvironmentVariable("CAMUSDB_TEST_TRANSACTIONAL_DDL"), "true", StringComparison.OrdinalIgnoreCase);

    private static string Endpoint => Environment.GetEnvironmentVariable("CAMUSDB_TEST_ENDPOINT") ?? "http://localhost:5095";

    private static DbContext NewContext(string database)
        => new(new DbContextOptionsBuilder()
            .UseCamusDB($"Endpoint={Endpoint};Database={database}")
            .Options);

    private static async Task<string> CreatedDatabaseAsync()
    {
        string database = "mtx" + Guid.NewGuid().ToString("n")[..12];
        await using DbContext ctx = NewContext(database);
        await ctx.Database.EnsureCreatedAsync();
        return database;
    }

    private static async Task DropAsync(string database)
    {
        await using DbContext ctx = NewContext(database);
        await ctx.Database.EnsureDeletedAsync();
    }

    private static async Task ExecuteAsync(DbContext ctx, string sql)
        => await ctx.Database.ExecuteSqlRawAsync(sql);

    private static async Task<object?> ScalarAsync(DbContext ctx, string sql)
    {
        DbConnection connection = ctx.Database.GetDbConnection();
        if (connection.State != System.Data.ConnectionState.Open)
            await connection.OpenAsync();

        await using DbCommand command = connection.CreateCommand();
        command.CommandText = sql;
        return await command.ExecuteScalarAsync();
    }

    private static async Task MigrateAsync(DbContext ctx, params MigrationOperation[] operations)
    {
        IReadOnlyList<MigrationCommand> commands = ctx.GetService<IMigrationsSqlGenerator>().Generate(operations, null);
        await ctx.GetService<IMigrationCommandExecutor>()
            .ExecuteNonQueryAsync(commands, ctx.GetService<IRelationalConnection>());
    }

    private static AddColumnOperation Column(string table, string name, Type clrType, string type, bool nullable, object? defaultValue = null)
        => new() { Table = table, Name = name, ClrType = clrType, ColumnType = type, IsNullable = nullable, DefaultValue = defaultValue };

    private static CreateTableOperation CreateTable(string name, params AddColumnOperation[] extra)
    {
        CreateTableOperation table = new() { Name = name };
        table.Columns.Add(Column(name, "Id", typeof(long), "int64", nullable: false));
        foreach (AddColumnOperation column in extra)
            table.Columns.Add(column);
        table.PrimaryKey = new AddPrimaryKeyOperation { Table = name, Name = "PK_" + name, Columns = ["Id"] };
        return table;
    }

    /// <summary>
    /// One migration that mixes the statements that stay in the transaction with the statements that
    /// the server refuses there when <c>transactional_ddl_enabled</c> is on. Every step applies.
    /// </summary>
    [Fact]
    public async Task TestMixedMigrationApplies()
    {
        string database = await CreatedDatabaseAsync();
        try
        {
            await using DbContext ctx = NewContext(database);
            await ExecuteAsync(ctx, "CREATE TABLE `existing` (`Id` INT64 NOT NULL, `V` STRING, PRIMARY KEY (`Id`))");
            await ExecuteAsync(ctx, "INSERT INTO `existing` (`Id`, `V`) VALUES (1, 'a')");
            await ExecuteAsync(ctx, "INSERT INTO `existing` (`Id`, `V`) VALUES (2, 'b')");

            await MigrateAsync(ctx,
                CreateTable("child", Column("child", "ParentId", typeof(long), "int64", nullable: true)),
                new CreateIndexOperation { Table = "child", Name = "ix_child_parent", Columns = ["ParentId"] },
                new InsertDataOperation { Table = "child", Columns = ["Id", "ParentId"], Values = new object?[,] { { 10L, 1L } } },
                new CreateIndexOperation { Table = "existing", Name = "ix_existing_v", Columns = ["V"] },
                Column("existing", "Score", typeof(long), "int64", nullable: false, defaultValue: 0L),
                Column("existing", "Note", typeof(string), "string", nullable: true),
                new AddCheckConstraintOperation { Table = "existing", Name = "ck_existing_score", Sql = "`Score` >= 0" },
                new AddForeignKeyOperation
                {
                    Table = "child",
                    Name = "fk_child_parent",
                    Columns = ["ParentId"],
                    PrincipalTable = "existing",
                    PrincipalColumns = ["Id"],
                },
                new CreateSequenceOperation { Name = "s_child", ClrType = typeof(long), StartValue = 100 });

            Assert.Equal(1L, Convert.ToInt64(await ScalarAsync(ctx, "SELECT COUNT(*) FROM `child`")));
            Assert.Equal(0L, Convert.ToInt64(await ScalarAsync(ctx, "SELECT SUM(`Score`) FROM `existing`")));
            Assert.Equal(2L, Convert.ToInt64(await ScalarAsync(ctx, "SELECT COUNT(*) FROM `existing` WHERE `Note` IS NULL")));
            Assert.Equal(100L, Convert.ToInt64(await ScalarAsync(ctx, "SELECT nextval('s_child')")));

            CamusException fk = await Assert.ThrowsAsync<CamusException>(
                () => ExecuteAsync(ctx, "INSERT INTO `child` (`Id`, `ParentId`) VALUES (11, 999)"));
            Assert.Equal("CADB0304", fk.Code);
        }
        finally
        {
            await DropAsync(database);
        }
    }

    /// <summary>
    /// With <c>transactional_ddl_enabled</c> on, a migration that fails rolls back the schema statements
    /// that ran in its transaction. Before the server setting, the table stayed behind.
    /// </summary>
    [Fact]
    public async Task TestFailedMigrationRollsBackItsSchema()
    {
        if (!TransactionalDdl)
            return;

        string database = await CreatedDatabaseAsync();
        try
        {
            await using DbContext ctx = NewContext(database);

            await Assert.ThrowsAsync<CamusException>(() => MigrateAsync(ctx,
                CreateTable("gone"),
                new CreateIndexOperation { Table = "gone", Name = "ix_gone", Columns = ["Id"] },
                new SqlOperation { Sql = "INSERT INTO `no_such_table` (`Id`) VALUES (1)" }));

            await Assert.ThrowsAsync<CamusException>(() => ScalarAsync(ctx, "SELECT COUNT(*) FROM `gone`"));
        }
        finally
        {
            await DropAsync(database);
        }
    }

    /// <summary>
    /// With <c>transactional_ddl_enabled</c> on, a migration that creates and seeds a table, indexes a table
    /// that holds rows, adds a constraint and a sequence is atomic: a failure of its last step leaves
    /// nothing, and without the failure every step is there.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TestMigrationOfExistingTablesIsAtomic(bool fails)
    {
        if (!TransactionalDdl)
            return;

        string database = await CreatedDatabaseAsync();
        try
        {
            await using DbContext ctx = NewContext(database);
            await ExecuteAsync(ctx, "CREATE TABLE `existing` (`Id` INT64 NOT NULL, `V` STRING, PRIMARY KEY (`Id`))");
            await ExecuteAsync(ctx, "CREATE TABLE `checked` (`Id` INT64 NOT NULL, `V` INT64, PRIMARY KEY (`Id`))");
            await ExecuteAsync(ctx, "CREATE TABLE `wide` (`Id` INT64 NOT NULL, PRIMARY KEY (`Id`))");
            await ExecuteAsync(ctx, "CREATE SEQUENCE `kept`");
            await ExecuteAsync(ctx, "INSERT INTO `existing` (`Id`, `V`) VALUES (1, 'a')");
            await ExecuteAsync(ctx, "INSERT INTO `checked` (`Id`, `V`) VALUES (1, 5)");
            await ExecuteAsync(ctx, "INSERT INTO `wide` (`Id`) VALUES (1)");

            List<MigrationOperation> operations =
            [
                CreateTable("child", Column("child", "ParentId", typeof(long), "int64", nullable: true)),
                new CreateIndexOperation { Table = "child", Name = "ix_child_parent", Columns = ["ParentId"] },
                new InsertDataOperation { Table = "child", Columns = ["Id", "ParentId"], Values = new object?[,] { { 10L, 1L } } },
                new CreateIndexOperation { Table = "existing", Name = "ix_existing_v", Columns = ["V"] },
                new AddCheckConstraintOperation { Table = "checked", Name = "ck_v", Sql = "`V` > 0" },
                Column("wide", "Score", typeof(long), "int64", nullable: false, defaultValue: 7L),
                new CreateSequenceOperation { Name = "s_child", ClrType = typeof(long), StartValue = 100 },
                new RenameSequenceOperation { Name = "kept", NewName = "moved" },
            ];

            if (fails)
                operations.Add(new InsertDataOperation { Table = "child", Columns = ["Id", "ParentId"], Values = new object?[,] { { 10L, 2L } } });

            IReadOnlyList<MigrationCommand> commands = ctx.GetService<IMigrationsSqlGenerator>().Generate(operations, null);
            Assert.All(commands, command => Assert.False(command.TransactionSuppressed, command.CommandText));

            if (fails)
                await Assert.ThrowsAsync<CamusException>(() => MigrateAsync(ctx, [.. operations]));
            else
                await MigrateAsync(ctx, [.. operations]);

            Assert.Equal(!fails, await SucceedsAsync(ctx, "SELECT COUNT(*) FROM `child`"));
            Assert.Equal(!fails, await SucceedsAsync(ctx, "SELECT COUNT(`Score`) FROM `wide`"));
            Assert.Equal(!fails, await SucceedsAsync(ctx, "SELECT nextval('s_child')"));
            Assert.Equal(!fails, await SucceedsAsync(ctx, "SELECT nextval('moved')"));
            Assert.Equal(fails, await SucceedsAsync(ctx, "INSERT INTO `checked` (`Id`, `V`) VALUES (2, -1)"));
            Assert.Equal(!fails, await SucceedsAsync(ctx, "ALTER TABLE `existing` DROP INDEX `ix_existing_v`"));
        }
        finally
        {
            await DropAsync(database);
        }
    }

    private static async Task<bool> SucceedsAsync(DbContext ctx, string sql)
    {
        try
        {
            if (sql.StartsWith("SELECT", StringComparison.Ordinal))
                await ScalarAsync(ctx, sql);
            else
                await ExecuteAsync(ctx, sql);

            return true;
        }
        catch (CamusException)
        {
            return false;
        }
    }
}
