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
/// The commands that the provider generates for an edition block, and the refusal of a
/// <c>database@edition</c> name in the calls that create or drop a database. No server is needed.
/// <see cref="TestSchemaEditionsLive"/> runs the same steps against a server.
/// </summary>
public class TestSchemaEditions
{
    private static IReadOnlyList<MigrationCommand> Generate(Action<MigrationBuilder> steps)
    {
        DbContextOptions options = new DbContextOptionsBuilder()
            .UseCamusDB("Endpoint=http://localhost:5095;Database=shop").Options;

        MigrationBuilder builder = new(activeProvider: null);
        steps(builder);

        using DbContext ctx = new(options);
        return ctx.GetService<IMigrationsSqlGenerator>().Generate(builder.Operations, null);
    }

    private static string[] Sql(Action<MigrationBuilder> steps)
        => Generate(steps).Where(c => !c.CommandText.StartsWith("--", StringComparison.Ordinal)).Select(c => c.CommandText.Trim()).ToArray();

    /// <summary>Each command as its first word or two, with a mark when it runs outside the transaction.</summary>
    private static string[] Shape(Action<MigrationBuilder> steps)
        => Generate(steps).Select(c => (c.TransactionSuppressed ? "outside: " : "") + c.CommandText.Trim().Split('\n')[0].Trim()).ToArray();

    [Fact]
    public void TestBlockIsATransactionOfItsOwn()
    {
        Assert.Equal(
            [
                "ALTER TABLE `audit` ADD COLUMN `note` STRING",
                "outside: -- An edition block starts: it is a transaction of its own",
                "BEGIN EDITION 'v2'",
                "ALTER TABLE `orders` RENAME TO `customer_orders`",
            ],
            Shape(b =>
            {
                b.AddColumn<string>("note", "audit", "string", nullable: true);
                b.BeginEdition("v2");
                b.RenameTable("orders", newName: "customer_orders");
            }));
    }

    /// <summary>
    /// Outside a block, each of these steps leaves the transaction after an earlier change of its table. In a
    /// block that would commit the half-built edition.
    /// </summary>
    [Fact]
    public void TestNoStepLeavesTheBlock()
    {
        IReadOnlyList<MigrationCommand> commands = Generate(b =>
        {
            b.BeginEdition("v2");
            b.Sql("ALTER VIEW v RENAME TO w");
            b.AddColumn<string>("region", "orders", "string", nullable: false, defaultValue: "eu");
            b.CreateIndex("ix", "orders", "region");
            b.AddUniqueConstraint("ak", "orders", "region");
            b.AddCheckConstraint("ck", "orders", "region <> ''");
            b.DropCheckConstraint("ck", "orders");
            b.AlterColumn<string>("note", "orders", "string", nullable: false, oldClrType: typeof(string), oldType: "string", oldNullable: true);
            b.InsertData("orders", "id", 1L);
            b.RestartSequence("s", 10);
        });

        Assert.Equal(11, commands.Count);
        Assert.True(commands[0].TransactionSuppressed);
        Assert.All(commands.Skip(1), c => Assert.False(c.TransactionSuppressed, c.CommandText));
    }

    /// <summary>
    /// EF Core writes the history row, not the provider. The server refuses a row write in the block, so EF Core
    /// must commit the block first. The script shows the order without a server.
    /// </summary>
    [Fact]
    public void TestHistoryRowIsWrittenAfterTheBlockCommits()
    {
        using ScriptContext ctx = new();
        IMigrator migrator = ctx.GetService<IMigrator>();

        foreach (string script in new[] { migrator.GenerateScript(), migrator.GenerateScript("20261215000000_Edition", Migration.InitialDatabase) })
        {
            int begin = script.IndexOf("BEGIN EDITION", StringComparison.Ordinal);
            int commit = script.IndexOf("COMMIT", begin, StringComparison.Ordinal);
            int history = script.IndexOf("`__EFMigrationsHistory`", begin, StringComparison.Ordinal);

            Assert.InRange(begin, 0, commit);
            Assert.InRange(commit, begin, history);
        }
    }

    private sealed class ScriptContext : DbContext
    {
        protected override void OnConfiguring(DbContextOptionsBuilder options)
            => options.UseCamusDB("Endpoint=http://localhost:5095;Database=shop");
    }

    [DbContext(typeof(ScriptContext))]
    [Migration("20261215000000_Edition")]
    private sealed class ScriptEdition : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.BeginEdition("v2");
            migrationBuilder.RenameTable("orders", newName: "customer_orders");
        }

        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.BeginEdition("v3");
            migrationBuilder.RenameTable("customer_orders", newName: "orders");
        }
    }

    [Fact]
    public void TestMigrationWithNoBlockHasNoBoundary()
        => Assert.Equal(["ALTER TABLE `orders` RENAME TO `customer_orders`"], Shape(b => b.RenameTable("orders", newName: "customer_orders")));

    [Fact]
    public void TestColumnStepsWithExpressions()
    {
        Assert.Equal(
            [
                "BEGIN EDITION 'v2' WITH (DEADLINE = '2 days')",
                "ALTER TABLE `orders` ADD COLUMN `region` STRING NOT NULL DEFAULT ('eu') USING ('unknown')",
                "ALTER TABLE `orders` ALTER COLUMN `total` TYPE INT64 USING (CAST(total * 100 AS int64)) DOWN USING (CAST(total AS float64) / 100)",
                "ALTER TABLE `customers` ALTER COLUMN `email` SET NOT NULL USING (coalesce(email, '')) DOWN USING (email)",
                "ALTER TABLE `people` ALTER COLUMN `name` SET NOT NULL USING (coalesce(name, ''))",
                "ALTER TABLE `orders` DROP COLUMN `legacy_flag` DOWN USING (false)",
                "ALTER TABLE `orders` DROP COLUMN `other`",
            ],
            Sql(b =>
            {
                b.BeginEdition("v2", TimeSpan.FromDays(2));
                b.AddColumn<string>("region", "orders", "string", nullable: false, defaultValue: "eu").Using("'unknown'");
                b.AlterColumn<long>("total", "orders", "int64", nullable: false, oldClrType: typeof(double), oldType: "float64")
                    .Using("CAST(total * 100 AS int64)")
                    .DownUsing("CAST(total AS float64) / 100");
                b.AlterColumn<string>("email", "customers", "string", nullable: false, oldClrType: typeof(string), oldType: "string", oldNullable: true)
                    .Using("coalesce(email, '')")
                    .DownUsing("email");
                b.AlterColumn<string>("name", "people", "string", nullable: false, oldClrType: typeof(string), oldType: "string", oldNullable: true)
                    .Using("coalesce(name, '')");
                b.DropColumn("legacy_flag", "orders").DownUsing("false");
                b.DropColumn("other", "orders");
            }));
    }

    public static TheoryData<TimeSpan, string> Deadlines => new()
    {
        { TimeSpan.FromDays(1), "1 day" },
        { TimeSpan.FromDays(30), "30 days" },
        { TimeSpan.FromHours(36), "36 hours" },
        { TimeSpan.FromMinutes(90), "90 minutes" },
        { TimeSpan.FromSeconds(61), "61 seconds" },
        { TimeSpan.FromMilliseconds(1500), "1500000 microseconds" },
    };

    [Theory]
    [MemberData(nameof(Deadlines))]
    public void TestDeadlineText(TimeSpan deadline, string text)
        => Assert.Equal($"BEGIN EDITION 'v2' WITH (DEADLINE = '{text}')", Sql(b => b.BeginEdition("v2", deadline))[0]);

    [Theory]
    [InlineData("")]
    [InlineData("v2'")]
    [InlineData("shop@v2")]
    [InlineData("v 2")]
    [InlineData("versión")]
    public void TestInvalidEditionNameIsRefused(string name)
        => Assert.ThrowsAny<ArgumentException>(() => Sql(b => b.BeginEdition(name)));

    [Fact]
    public void TestDeadlineOfZeroIsRefused()
        => Assert.Throws<ArgumentOutOfRangeException>(() => Sql(b => b.BeginEdition("v2", TimeSpan.Zero)));

    /// <summary>A step that suppresses the transaction would commit the block before it is complete.</summary>
    [Fact]
    public void TestSuppressedStepInABlockIsRefused()
    {
        InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => Sql(b =>
        {
            b.BeginEdition("v2");
            b.RenameTable("orders", newName: "customer_orders");
            b.TruncateTable("audit");
        }));

        Assert.Contains("TRUNCATE TABLE `audit`", ex.Message);
        Assert.Contains("'v2'", ex.Message);

        Assert.NotEmpty(Sql(b =>
        {
            b.TruncateTable("audit");
            b.BeginEdition("v2");
        }));
    }

    [Fact]
    public void TestSecondBlockInAMigrationIsRefused()
        => Assert.Throws<InvalidOperationException>(() => Sql(b =>
        {
            b.BeginEdition("v2");
            b.BeginEdition("v3");
        }));

    /// <summary>The server accepts the clauses only in an edition block.</summary>
    [Fact]
    public void TestExpressionOutsideABlockIsRefused()
    {
        Action<MigrationBuilder>[] migrations =
        [
            b => b.AddColumn<string>("region", "orders", "string", nullable: false).Using("'x'"),
            b => b.DropColumn("flag", "orders").DownUsing("false"),
            b => b.AlterColumn<string>("note", "orders", "string", nullable: false, oldClrType: typeof(string), oldType: "string", oldNullable: true).Using("''"),
            b =>
            {
                b.AddColumn<string>("region", "orders", "string", nullable: false).Using("'x'");
                b.BeginEdition("v2");
            },
        ];

        Assert.All(migrations, m => Assert.Contains("BeginEdition", Assert.Throws<InvalidOperationException>(() => Sql(m)).Message));
    }

    /// <summary>A change of type needs the block and both expressions, and the message names them.</summary>
    [Theory]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    [InlineData(false, false, false)]
    public void TestTypeChangeNeedsABlockAndBothExpressions(bool block, bool up, bool down)
    {
        NotSupportedException ex = Assert.Throws<NotSupportedException>(() => Sql(b =>
        {
            if (block)
                b.BeginEdition("v2");

            var step = b.AlterColumn<long>("total", "orders", "int64", nullable: false, oldClrType: typeof(double), oldType: "float64");
            if (up)
                step.Using("1");
            if (down)
                step.DownUsing("1");
        }));

        Assert.Contains("orders.total", ex.Message);
        Assert.Contains("BeginEdition", ex.Message);
        Assert.Contains("DownUsing", ex.Message);
    }

    [Fact]
    public void TestTypeChangeWithAnotherChangeIsRefused()
        => Assert.Throws<NotSupportedException>(() => Sql(b =>
        {
            b.BeginEdition("v2");
            b.AlterColumn<long>("total", "orders", "int64", nullable: false, oldClrType: typeof(double), oldType: "float64", oldNullable: true)
                .Using("1").DownUsing("1");
        }));

    /// <summary>An expression that no clause takes is refused, so it is never dropped without a word.</summary>
    [Theory]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    public void TestExpressionWithNoClauseIsRefused(bool nullable, bool up, bool down)
        => Assert.Throws<NotSupportedException>(() => Sql(b =>
        {
            b.BeginEdition("v2");
            var step = b.AlterColumn<string>("note", "orders", "string", nullable: nullable, oldClrType: typeof(string), oldType: "string", oldNullable: !nullable);
            if (up)
                step.Using("''");
            if (down)
                step.DownUsing("''");
        }));

    // The endpoint is not in use: the calls must throw before they send anything.
    private static CamusConnection Connection(string database)
        => new(new CamusConnectionStringBuilder($"Endpoint=http://localhost:1;Database={database}"));

    public static TheoryData<Func<CamusConnection, Task>> CallsThatNameADatabase => new()
    {
        c => c.CreateDatabaseAsync(),
        c => c.CreateDatabaseAsync(ifNotExists: true),
        c => c.CreateDatabaseAsync("shop@v2", ifNotExists: true),
        c => c.DropDatabaseAsync(),
        c => c.DropDatabaseAsync("shop@v2"),
        c => c.CreateBranchDatabaseAsync("shop@v2", "other"),
        c => c.CreateBranchDatabaseAsync("other", "shop@v2"),
    };

    [Theory]
    [MemberData(nameof(CallsThatNameADatabase))]
    public async Task TestCreateAndDropRefuseAnEditionName(Func<CamusConnection, Task> call)
    {
        await using CamusConnection connection = Connection("shop@v2");
        await connection.OpenAsync();

        CamusException ex = await Assert.ThrowsAsync<CamusException>(() => call(connection));

        Assert.Equal("CADB0400", ex.Code);
        Assert.Contains("'shop@v2' names a schema edition", ex.Message);
        Assert.Contains("Use the database name 'shop'", ex.Message);
    }
}
