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
/// the server refuses with <c>CADB0538</c> each schema statement that it cannot run in an explicit
/// transaction, and with it off a statement on a table that the transaction wrote makes its commit fail, so
/// the generator must suppress the transaction for those commands. No server is needed: these assert
/// <see cref="MigrationCommand.TransactionSuppressed"/> on each generated command.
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

    /// <summary>
    /// The server takes one statement that reads every row of an existing table into a transaction. After
    /// it, the transaction changed the table, so the next one must run outside.
    /// </summary>
    [Fact]
    public void TestFirstIndexOfAnExistingTableStaysAndTheSecondRunsOutside()
    {
        Assert.Equal(
            [
                ("CREATE INDEX IF NOT EXISTS `ix_first` ON `existing` (`Id`)", false),
                ("CREATE INDEX IF NOT EXISTS `ix_other` ON `other` (`Id`)", false),
                ("CREATE UNIQUE INDEX `ak_existing` ON `existing` (`Id`)", true),
                ("CREATE INDEX IF NOT EXISTS `ix_third` ON `existing` (`Id`)", false),
            ],
            Shape(Generate(
                Index("existing", "ix_first"),
                Index("other", "ix_other"),
                new AddUniqueConstraintOperation { Table = "existing", Name = "ak_existing", Columns = ["Id"] },
                Index("existing", "ix_third"))));
    }

    [Theory]
    [InlineData("addcolumn")]
    [InlineData("dropcolumn")]
    [InlineData("renamecolumn")]
    [InlineData("dropindex")]
    [InlineData("renameindex")]
    [InlineData("comment")]
    [InlineData("renametable")]
    public void TestIndexAfterAChangeOfAnExistingTableRunsOutside(string change)
    {
        string table = change == "renametable" ? "renamed" : "existing";

        MigrationOperation first = change switch
        {
            "addcolumn" => Column("existing", "c", nullable: true),
            "dropcolumn" => new DropColumnOperation { Table = "existing", Name = "c" },
            "renamecolumn" => new RenameColumnOperation { Table = "existing", Name = "c", NewName = "d" },
            "dropindex" => new DropIndexOperation { Table = "existing", Name = "i" },
            "renameindex" => new RenameIndexOperation { Table = "existing", Name = "i", NewName = "j" },
            "comment" => new AlterTableOperation { Name = "existing", Comment = "new", OldTable = new AlterTableOperation { Name = "existing" } },
            _ => new RenameTableOperation { Name = "existing", NewName = "renamed" },
        };

        IReadOnlyList<MigrationCommand> commands = Generate(first, Index(table, "ix"));

        Assert.False(commands[0].TransactionSuppressed);
        Assert.True(commands[1].TransactionSuppressed);
    }

    /// <summary>
    /// With the setting off, a schema statement on a table that the open transaction wrote makes the commit
    /// of that transaction fail, so it runs outside on every server.
    /// </summary>
    [Fact]
    public void TestRowsWrittenToAnExistingTableSendItsStatementsOutside()
    {
        InsertDataOperation Insert() => new() { Table = "existing", Columns = ["Id"], Values = new object?[,] { { 1L } } };

        MigrationOperation[] statements =
        [
            Index("existing", "ix"),
            Column("existing", "c", nullable: false, defaultValue: 0L),
            new AddCheckConstraintOperation { Table = "existing", Name = "ck", Sql = "Id > 0" },
            new DropCheckConstraintOperation { Table = "existing", Name = "ck" },
            new AddForeignKeyOperation { Table = "existing", Name = "fk", Columns = ["PId"], PrincipalTable = "p", PrincipalColumns = ["Id"] },
            new AddForeignKeyOperation { Table = "c", Name = "fk", Columns = ["PId"], PrincipalTable = "existing", PrincipalColumns = ["Id"] },
            new DropForeignKeyOperation { Table = "existing", Name = "fk" },
        ];

        foreach (MigrationOperation statement in statements)
        {
            IReadOnlyList<MigrationCommand> commands = Generate(Insert(), statement);
            Assert.True(commands[^1].TransactionSuppressed, commands[^1].CommandText);
        }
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
                ("CREATE INDEX IF NOT EXISTS `ix_first` ON `existing` (`Id`)", false),
                ("CREATE INDEX IF NOT EXISTS `ix_comment` ON `existing` (`Id`)", true),
                ("COMMENT ON INDEX `existing`.`ix_comment` IS 'lookup'", false),
            ],
            Shape(Generate(Index("existing", "ix_first"), index)));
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
    public void TestSuppressedCommandForgetsTheTablesOfTheTransaction()
    {
        // EF Core commits the migration transaction before the restart and begins a new one after it, so
        // the new transaction neither created nor wrote the table.
        InsertDataOperation insert = new() { Table = "t", Columns = ["Id"], Values = new object?[,] { { 1L } } };

        Assert.Equal(
            [
                ("CREATE TABLE IF NOT EXISTS `t` (", false),
                ("INSERT INTO `t` (`Id`) VALUES (1)", false),
                ("ALTER SEQUENCE `s` RESTART", true),
                ("CREATE INDEX IF NOT EXISTS `ix_t` ON `t` (`Id`)", false),
            ],
            Shape(Generate(CreateTable("t"), insert, new RestartSequenceOperation { Name = "s" }, Index("t", "ix_t"))));
    }

    [Fact]
    public void TestRawSqlSendsTheNextStatementOutside()
    {
        Assert.Equal(
            [
                ("CREATE TABLE IF NOT EXISTS `t` (", false),
                ("INSERT INTO `t` (`Id`) VALUES (1)", false),
                ("CREATE INDEX IF NOT EXISTS `ix_t` ON `t` (`Id`)", true),
                ("CREATE INDEX IF NOT EXISTS `ix_u` ON `u` (`Id`)", false),
            ],
            Shape(Generate(
                CreateTable("t"),
                new SqlOperation { Sql = "INSERT INTO `t` (`Id`) VALUES (1)" },
                Index("t", "ix_t"),
                Index("u", "ix_u"))));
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
    [InlineData(true, null, null)]
    [InlineData(false, null, null)]
    [InlineData(true, 0L, null)]
    [InlineData(true, null, "now()")]
    public void TestAddColumnOnExistingTableStays(bool nullable, object? defaultValue, string? defaultSql)
    {
        MigrationCommand command = Assert.Single(Generate(Column("existing", "c", nullable, defaultValue, defaultSql)));
        Assert.False(command.TransactionSuppressed);
    }

    [Fact]
    public void TestConstraintsStayInTransactionOnTablesItDidNotChange()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            new AddForeignKeyOperation { Table = "c", Name = "fk", Columns = ["PId"], PrincipalTable = "p", PrincipalColumns = ["Id"] },
            new DropForeignKeyOperation { Table = "c", Name = "fk" },
            new AddCheckConstraintOperation { Table = "d", Name = "ck", Sql = "Id > 0" },
            new DropCheckConstraintOperation { Table = "d", Name = "ck" });

        Assert.Equal(4, commands.Count);
        Assert.All(commands, c => Assert.False(c.TransactionSuppressed, c.CommandText));
    }

    [Fact]
    public void TestForeignKeyToATableOfTheTransactionRunsOutsideForAnExistingChildOnly()
    {
        AddForeignKeyOperation ForeignKey(string child)
            => new() { Table = child, Name = "fk_" + child, Columns = ["Id"], PrincipalTable = "parent", PrincipalColumns = ["Id"] };

        Assert.False(Generate(CreateTable("parent"), CreateTable("child"), ForeignKey("child"))[^1].TransactionSuppressed);
        Assert.True(Generate(CreateTable("parent"), ForeignKey("existing"))[^1].TransactionSuppressed);
        Assert.True(Generate(Column("parent", "c", nullable: true), ForeignKey("existing"))[^1].TransactionSuppressed);
    }

    [Fact]
    public void TestSequencesStayInTransactionButRestartDoesNot()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(
            new CreateSequenceOperation { Name = "s", ClrType = typeof(long) },
            new AlterSequenceOperation { Name = "s", IncrementBy = 2, OldSequence = new CreateSequenceOperation { Name = "s", ClrType = typeof(long) } },
            new RenameSequenceOperation { Name = "s", NewName = "s2" },
            new DropSequenceOperation { Name = "s2" },
            new RestartSequenceOperation { Name = "s3" });

        Assert.Equal([false, false, false, false, true], commands.Select(c => c.TransactionSuppressed));
    }

    private static AlterColumnOperation AlterColumn(bool nullable)
    {
        AlterColumnOperation operation = new()
        {
            Table = "docs",
            Name = "body",
            ClrType = typeof(string),
            ColumnType = "string",
            IsNullable = nullable,
            Comment = "text",
            OldColumn = new AddColumnOperation
            {
                Table = "docs",
                Name = "body",
                ClrType = typeof(string),
                ColumnType = "string",
                IsNullable = !nullable,
            },
        };
        operation.AddAnnotation(CamusAnnotationNames.ColumnStorage, CamusColumnStorage.External);
        return operation;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestAlterColumnStaysInTransaction(bool nullable)
    {
        Assert.Equal(
            [
                ("ALTER TABLE `docs` ALTER COLUMN `body` " + (nullable ? "DROP NOT NULL" : "SET NOT NULL"), false),
                ("ALTER TABLE `docs` ALTER COLUMN `body` SET STORAGE EXTERNAL", false),
                ("COMMENT ON COLUMN `docs`.`body` IS 'text'", false),
            ],
            Shape(Generate(AlterColumn(nullable))));
    }

    [Fact]
    public void TestAlterColumnAfterAChangeSendsSetNotNullOutside()
    {
        Assert.Equal(
            [
                ("ALTER TABLE `docs` ADD COLUMN `c` INT64", false),
                ("ALTER TABLE `docs` ALTER COLUMN `body` SET NOT NULL", true),
                ("ALTER TABLE `docs` ALTER COLUMN `body` SET STORAGE EXTERNAL", false),
                ("COMMENT ON COLUMN `docs`.`body` IS 'text'", false),
            ],
            Shape(Generate(Column("docs", "c", nullable: true), AlterColumn(nullable: false))));
    }

    [Fact]
    public void TestAlterColumnAfterRowsSendsTheFirstCommandOutside()
    {
        InsertDataOperation insert = new() { Table = "docs", Columns = ["Id"], Values = new object?[,] { { 1L } } };

        // The command that runs outside commits the rows, so the storage command after it can stay.
        Assert.Equal(
            [true, false, false],
            Generate(insert, AlterColumn(nullable: true)).Skip(1).Select(c => c.TransactionSuppressed));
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
