/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;

namespace CamusDB.Client.Tests;

/// <summary>
/// Which migration commands run in the migration transaction. With <c>transactional_ddl_enabled</c> on,
/// the server refuses with <c>CADB0538</c> each schema statement that it cannot yet run in an explicit
/// transaction, so the generator must suppress the transaction for those commands. No server is needed:
/// these assert <see cref="MigrationCommand.TransactionSuppressed"/> on each generated command.
/// </summary>
public class TestMigrationTransactions
{
    private const string ConnString = "Endpoint=http://localhost:5095;Database=test";

    private static IReadOnlyList<MigrationCommand> Generate(bool foreignKeys, params MigrationOperation[] operations)
    {
        DbContextOptions options = new DbContextOptionsBuilder()
            .UseCamusDB(ConnString, o => o.UseForeignKeyConstraints(foreignKeys)).Options;

        using DbContext ctx = new(options);
        return ctx.GetService<IMigrationsSqlGenerator>().Generate(operations, null);
    }

    private static IReadOnlyList<MigrationCommand> Generate(params MigrationOperation[] operations)
        => Generate(foreignKeys: true, operations);

    /// <summary>The commands as (SQL start, suppressed) pairs, for one readable assertion.</summary>
    private static List<(string Sql, bool Suppressed)> Shape(IReadOnlyList<MigrationCommand> commands)
        => commands.Select(c => (c.CommandText.Trim().Split('\n')[0].Trim(), c.TransactionSuppressed)).ToList();

    private static CreateTableOperation CreateTable(string name)
    {
        CreateTableOperation table = new() { Name = name };
        table.Columns.Add(new AddColumnOperation { Table = name, Name = "Id", ClrType = typeof(long), ColumnType = "int64", IsNullable = false });
        table.PrimaryKey = new AddPrimaryKeyOperation { Table = name, Name = "PK_" + name, Columns = ["Id"] };
        return table;
    }

    private static CreateIndexOperation Index(string table, string name, bool unique = false)
        => new() { Table = table, Name = name, Columns = ["Id"], IsUnique = unique };

    private static AddColumnOperation Column(string table, string name, bool nullable, object? defaultValue = null, string? defaultSql = null)
        => new()
        {
            Table = table,
            Name = name,
            ClrType = typeof(long),
            ColumnType = "int64",
            IsNullable = nullable,
            DefaultValue = defaultValue,
            DefaultValueSql = defaultSql,
        };

    [Fact]
    public void TestMetadataOnlyStatementsStayInTransaction()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            CreateTable("a"),
            new DropTableOperation { Name = "b" },
            new RenameTableOperation { Name = "c", NewName = "d" },
            new RenameColumnOperation { Table = "d", Name = "x", NewName = "y" },
            new RenameIndexOperation { Table = "d", Name = "i", NewName = "j" },
            new DropColumnOperation { Table = "d", Name = "y" },
            new DropIndexOperation { Table = "d", Name = "j" },
            new DropUniqueConstraintOperation { Table = "d", Name = "u" },
            new AlterTableOperation { Name = "d", Comment = "new", OldTable = new AlterTableOperation { Name = "d" } });

        Assert.NotEmpty(commands);
        Assert.All(commands, c => Assert.False(c.TransactionSuppressed, c.CommandText));
    }

    [Fact]
    public void TestIndexOnExistingTableRunsOutsideTransaction()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            Index("existing", "ix_plain"),
            new AddUniqueConstraintOperation { Table = "existing", Name = "ak_existing", Columns = ["Id"] });

        Assert.All(commands, c => Assert.True(c.TransactionSuppressed, c.CommandText));
    }

    [Fact]
    public void TestIndexOnTableCreatedInSameTransactionStays()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            CreateTable("t"),
            Index("t", "ix_t"),
            new AddUniqueConstraintOperation { Table = "t", Name = "ak_t", Columns = ["Id"] },
            Column("t", "Required", nullable: false, defaultValue: 0L));

        Assert.All(commands, c => Assert.False(c.TransactionSuppressed, c.CommandText));
    }

    [Fact]
    public void TestIndexCommentStaysInTransactionAfterSuppressedIndex()
    {
        CreateIndexOperation index = Index("existing", "ix_comment");
        index.AddAnnotation(CamusAnnotationNames.IndexComment, "lookup");

        Assert.Equal(
            [
                ("CREATE INDEX IF NOT EXISTS `ix_comment` ON `existing` (`Id`)", true),
                ("COMMENT ON INDEX `existing`.`ix_comment` IS 'lookup'", false),
            ],
            Shape(Generate(index)));
    }

    [Fact]
    public void TestRowsWrittenToNewTableEndTheException()
    {
        InsertDataOperation insert = new()
        {
            Table = "t",
            Columns = ["Id"],
            Values = new object?[,] { { 1L } },
        };

        Assert.Equal(
            [
                ("CREATE TABLE IF NOT EXISTS `t` (", false),
                ("INSERT INTO `t` (`Id`) VALUES (1)", false),
                ("CREATE INDEX IF NOT EXISTS `ix_t` ON `t` (`Id`)", true),
            ],
            Shape(Generate(CreateTable("t"), insert, Index("t", "ix_t"))));
    }

    [Fact]
    public void TestSuppressedCommandEndsTheException()
    {
        // EF Core commits the migration transaction before the sequence statement and begins a new one
        // after it, so the new transaction did not create the table.
        IReadOnlyList<MigrationCommand> commands = Generate(
            CreateTable("t"),
            new CreateSequenceOperation { Name = "s", ClrType = typeof(long) },
            Index("t", "ix_t"));

        Assert.Equal(3, commands.Count);
        Assert.False(commands[0].TransactionSuppressed);
        Assert.StartsWith("CREATE SEQUENCE", commands[1].CommandText.Trim(), StringComparison.Ordinal);
        Assert.True(commands[1].TransactionSuppressed);
        Assert.True(commands[2].TransactionSuppressed);
    }

    [Fact]
    public void TestRawSqlEndsTheException()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            CreateTable("t"),
            new SqlOperation { Sql = "INSERT INTO `t` (`Id`) VALUES (1)" },
            Index("t", "ix_t"));

        Assert.False(commands[0].TransactionSuppressed);
        Assert.False(commands[1].TransactionSuppressed);
        Assert.True(commands[2].TransactionSuppressed);
    }

    [Fact]
    public void TestRenamedNewTableKeepsTheException()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            CreateTable("t"),
            new RenameTableOperation { Name = "t", NewName = "u" },
            Index("u", "ix_u"));

        Assert.All(commands, c => Assert.False(c.TransactionSuppressed, c.CommandText));
    }

    [Theory]
    [InlineData(true, null, null, false)]
    [InlineData(false, null, null, true)]
    [InlineData(true, 0L, null, true)]
    [InlineData(true, null, "now()", true)]
    public void TestAddColumnOnExistingTable(bool nullable, object? defaultValue, string? defaultSql, bool suppressed)
    {
        MigrationCommand command = Assert.Single(Generate(Column("existing", "c", nullable, defaultValue, defaultSql)));
        Assert.Equal(suppressed, command.TransactionSuppressed);
    }

    [Fact]
    public void TestConstraintsAndSequencesRunOutsideTransaction()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            new AddForeignKeyOperation { Table = "c", Name = "fk", Columns = ["PId"], PrincipalTable = "p", PrincipalColumns = ["Id"] },
            new DropForeignKeyOperation { Table = "c", Name = "fk" },
            new AddCheckConstraintOperation { Table = "c", Name = "ck", Sql = "Id > 0" },
            new DropCheckConstraintOperation { Table = "c", Name = "ck" },
            new CreateSequenceOperation { Name = "s", ClrType = typeof(long) },
            new AlterSequenceOperation { Name = "s", IncrementBy = 2, OldSequence = new CreateSequenceOperation { Name = "s", ClrType = typeof(long) } },
            new RenameSequenceOperation { Name = "s", NewName = "s2" },
            new RestartSequenceOperation { Name = "s2" },
            new DropSequenceOperation { Name = "s2" });

        Assert.Equal(9, commands.Count);
        Assert.All(commands, c => Assert.True(c.TransactionSuppressed, c.CommandText));
    }

    [Fact]
    public void TestAlterColumnSuppressesNullabilityAndStorageButNotComment()
    {
        AlterColumnOperation operation = new()
        {
            Table = "docs",
            Name = "body",
            ClrType = typeof(string),
            ColumnType = "string",
            IsNullable = false,
            Comment = "text",
            OldColumn = new AddColumnOperation
            {
                Table = "docs",
                Name = "body",
                ClrType = typeof(string),
                ColumnType = "string",
                IsNullable = true,
            },
        };
        operation.AddAnnotation(CamusAnnotationNames.ColumnStorage, CamusColumnStorage.External);

        Assert.Equal(
            [
                ("ALTER TABLE `docs` ALTER COLUMN `body` SET NOT NULL", true),
                ("ALTER TABLE `docs` ALTER COLUMN `body` SET STORAGE EXTERNAL", true),
                ("COMMENT ON COLUMN `docs`.`body` IS 'text'", false),
            ],
            Shape(Generate(operation)));
    }

    [Fact]
    public void TestForeignKeysOffEmitNothingAndKeepTheException()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            foreignKeys: false,
            CreateTable("t"),
            new AddForeignKeyOperation { Table = "t", Name = "fk", Columns = ["Id"], PrincipalTable = "p", PrincipalColumns = ["Id"] },
            Index("t", "ix_t"));

        Assert.Equal(2, commands.Count);
        Assert.All(commands, c => Assert.False(c.TransactionSuppressed, c.CommandText));
    }

    [Fact]
    public void TestFoldedIndexesStayInCreateTable()
    {
        CreateTableOperation child = CreateTable("child");
        child.Columns.Add(new AddColumnOperation { Table = "child", Name = "PId", ClrType = typeof(long), ColumnType = "int64" });
        child.ForeignKeys.Add(new AddForeignKeyOperation { Table = "child", Name = "fk", Columns = ["PId"], PrincipalTable = "p", PrincipalColumns = ["Id"] });

        MigrationCommand command = Assert.Single(Generate(child, Index("child", "IX_child_PId")));
        Assert.False(command.TransactionSuppressed);
        Assert.Contains("KEY `IX_child_PId`", command.CommandText);
    }
}
