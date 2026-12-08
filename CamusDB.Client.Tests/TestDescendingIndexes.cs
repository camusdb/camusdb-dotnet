/**
 * This file is part of CamusDB
 *
 * Index column directions in migrations. The generator used to drop CreateIndexOperation.IsDescending,
 * so a model index declared IsDescending(false, true) came out all ascending with no error. The planner
 * has no backward scan, so only a descending index serves ORDER BY ... DESC LIMIT n without reading and
 * sorting every row.
 *
 * The generator tests need no server. The live test creates its own database and drops it.
 */

using CamusDB.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.EntityFrameworkCore.Storage;

namespace CamusDB.Client.Tests;

public class TestDescendingIndexes
{
    private const string ConnString = "Endpoint=http://localhost:5095;Database=test";

    private static List<string> Sql(bool foreignKeys, params MigrationOperation[] operations)
    {
        DbContextOptions options = new DbContextOptionsBuilder()
            .UseCamusDB(ConnString, o => o.UseForeignKeyConstraints(foreignKeys)).Options;

        using DbContext ctx = new(options);
        return ctx.GetService<IMigrationsSqlGenerator>().Generate(operations, null).Select(c => c.CommandText).ToList();
    }

    private static string IndexSql(bool[]? descending, params string[] columns)
        => Assert.Single(Sql(false, new CreateIndexOperation
        {
            Name = "IX_events_feed",
            Table = "events",
            Columns = columns,
            IsDescending = descending
        }));

    [Fact]
    public void AnIndexWithNoDirectionsStaysAscending()
    {
        string sql = IndexSql(null, "studio_id", "created_at");

        Assert.Contains("ON `events` (`studio_id`, `created_at`)", sql);
        Assert.DoesNotContain("DESC", sql);
    }

    [Fact]
    public void AnAllFalseDirectionListStaysAscending()
    {
        string sql = IndexSql([false, false], "studio_id", "created_at");

        Assert.Contains("ON `events` (`studio_id`, `created_at`)", sql);
        Assert.DoesNotContain("DESC", sql);
    }

    [Fact]
    public void EachDescendingColumnIsWrittenDesc()
    {
        string sql = IndexSql([false, true, true], "studio_id", "created_at", "id");

        Assert.Contains("ON `events` (`studio_id`, `created_at` DESC, `id` DESC)", sql);
    }

    [Fact]
    public void AnEmptyDirectionListMeansEveryColumnDescending()
    {
        // EF Core's rule: IsDescending() with no arguments stores an empty array, which means all descending.
        string sql = IndexSql([], "studio_id", "created_at");

        Assert.Contains("ON `events` (`studio_id` DESC, `created_at` DESC)", sql);
    }

    [Fact]
    public void AGinIndexWithADescendingColumnIsRefused()
    {
        CreateIndexOperation index = new() { Name = "IX_docs_body", Table = "docs", Columns = ["body"], IsDescending = [true] };
        index.AddAnnotation(CamusAnnotationNames.IndexMethod, "gin");

        InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() => Sql(false, index));

        Assert.Contains("GIN index", ex.Message);
    }

    [Fact]
    public void AnIndexFoldedIntoCreateTableKeepsItsDirections()
    {
        CreateTableOperation orders = new()
        {
            Name = "orders",
            Columns =
            {
                new AddColumnOperation { Name = "Id", Table = "orders", ClrType = typeof(long), ColumnType = "int64", IsNullable = false },
                new AddColumnOperation { Name = "CustomerId", Table = "orders", ClrType = typeof(long), ColumnType = "int64", IsNullable = false },
                new AddColumnOperation { Name = "CreatedAt", Table = "orders", ClrType = typeof(long), ColumnType = "int64", IsNullable = false }
            },
            PrimaryKey = new AddPrimaryKeyOperation { Name = "PK_orders", Table = "orders", Columns = ["Id"] }
        };
        orders.ForeignKeys.Add(new AddForeignKeyOperation
        {
            Name = "FK_orders_customers_CustomerId",
            Table = "orders",
            Columns = ["CustomerId"],
            PrincipalTable = "customers",
            PrincipalColumns = ["Id"]
        });
        CreateIndexOperation index = new()
        {
            Name = "IX_orders_CustomerId_CreatedAt",
            Table = "orders",
            Columns = ["CustomerId", "CreatedAt"],
            IsDescending = [false, true]
        };

        string sql = Assert.Single(Sql(true, orders, index));

        Assert.Contains("KEY `IX_orders_CustomerId_CreatedAt` (`CustomerId`, `CreatedAt` DESC)", sql);
    }

    [Fact]
    public void AModelIndexDeclaredDescendingReachesTheSql()
    {
        using FeedContext ctx = new(new DbContextOptionsBuilder<FeedContext>().UseCamusDB(ConnString).Options);
        IModel model = ctx.GetService<IDesignTimeModel>().Model;

        IReadOnlyList<MigrationOperation> operations = ctx.GetService<IMigrationsModelDiffer>()
            .GetDifferences(null, model.GetRelationalModel());
        List<string> sql = ctx.GetService<IMigrationsSqlGenerator>().Generate(operations, model)
            .Select(c => c.CommandText).ToList();

        Assert.Contains(sql, s => s.Contains("(`StudioId`, `CreatedAt` DESC, `Id` DESC)", StringComparison.Ordinal));
    }

    /// <summary>
    /// The model's migration, applied the way MigrateAsync applies it. EnsureCreated creates no index
    /// of the model, so it cannot show this.
    /// </summary>
    [Fact]
    public async Task TheServerStoresTheDirectionsTheModelDeclares()
    {
        string database = "dix" + Guid.NewGuid().ToString("n")[..12];
        string connString = $"Endpoint=http://localhost:5095;Database={database}";
        await using (DbContext empty = new(new DbContextOptionsBuilder().UseCamusDB(connString).Options))
            await empty.Database.EnsureCreatedAsync();

        try
        {
            await using (FeedContext ctx = new(new DbContextOptionsBuilder<FeedContext>().UseCamusDB(connString).Options))
            {
                IModel model = ctx.GetService<IDesignTimeModel>().Model;
                IReadOnlyList<MigrationOperation> operations = ctx.GetService<IMigrationsModelDiffer>()
                    .GetDifferences(null, model.GetRelationalModel());
                IReadOnlyList<MigrationCommand> commands = ctx.GetService<IMigrationsSqlGenerator>().Generate(operations, model);
                await ctx.GetService<IMigrationCommandExecutor>()
                    .ExecuteNonQueryAsync(commands, ctx.GetService<IRelationalConnection>());
            }

            await using CamusConnection connection = new(new CamusConnectionStringBuilder(connString));
            await connection.OpenAsync();

            await using CamusCommand command = connection.CreateCamusCommand("SHOW INDEXES FROM feed_events");
            await using var reader = await command.ExecuteReaderAsync();

            Dictionary<string, string> directions = [];
            while (await reader.ReadAsync())
                directions[reader.GetString(reader.GetOrdinal("Key_name"))] = reader.GetString(reader.GetOrdinal("Directions"));

            Assert.Equal("ASC,DESC,DESC", directions["IX_feed_events_StudioId_CreatedAt_Id"]);
            Assert.Equal("ASC,ASC", directions["IX_feed_events_StudioId_Kind"]);
        }
        finally
        {
            await using DbContext empty = new(new DbContextOptionsBuilder().UseCamusDB(connString).Options);
            await empty.Database.EnsureDeletedAsync();
        }
    }

    public class FeedEvent
    {
        public Guid StudioId { get; set; }

        public Guid Id { get; set; }

        public long CreatedAt { get; set; }

        public long Kind { get; set; }
    }

    public class FeedContext(DbContextOptions<FeedContext> options) : DbContext(options)
    {
        public DbSet<FeedEvent> Events => Set<FeedEvent>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<FeedEvent>(entity =>
            {
                entity.ToTable("feed_events");
                entity.HasKey(e => new { e.StudioId, e.Id });
                entity.HasIndex(e => new { e.StudioId, e.CreatedAt, e.Id }).IsDescending(false, true, true);
                entity.HasIndex(e => new { e.StudioId, e.Kind });
            });
        }
    }
}
