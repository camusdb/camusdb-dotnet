/**
 * This file is part of CamusDB
 *
 * Live coverage for schema editions and database aliases on both transports. Opt-in, because it needs a
 * server that has schema editions (2026-12-11 or later) and database aliases (2026-12-14 or later):
 *   export CAMUSDB_TEST_EDITIONS=true
 *   export CAMUSDB_TEST_ENDPOINT=http://host:port        (default http://localhost:5095)
 *   export CAMUSDB_TEST_GRPC_ENDPOINT=http://host:port   (default http://localhost:5096)
 *   dotnet test --filter FullyQualifiedName~TestSchemaEditionsLive
 *
 * Each test works in a database of its own, which it drops at the end.
 */

using CamusDB.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace CamusDB.Client.Tests;

public class TestSchemaEditionsLive
{
    private static bool Enabled
        => string.Equals(Environment.GetEnvironmentVariable("CAMUSDB_TEST_EDITIONS"), "true", StringComparison.OrdinalIgnoreCase);

    private static string ConnString(string protocol, string database) => protocol == "grpc"
        ? $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_GRPC_ENDPOINT") ?? "http://localhost:5096"};Protocol=grpc;Database={database};Timeout=30"
        : $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_ENDPOINT") ?? "http://localhost:5095"};Database={database};Timeout=30";

    private static async Task<CamusConnection> OpenAsync(string protocol, string database)
    {
        CamusConnection connection = new(new CamusConnectionStringBuilder(ConnString(protocol, database)));
        await connection.OpenAsync();
        return connection;
    }

    private static async Task ExecuteAsync(string protocol, string database, string sql)
    {
        await using CamusConnection connection = await OpenAsync(protocol, database);
        using CamusCommand command = connection.CreateCamusCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>The rows as text, one <c>name=value</c> list for each row.</summary>
    private static async Task<string[]> RowsAsync(string protocol, string database, string sql)
    {
        await using CamusConnection connection = await OpenAsync(protocol, database);
        using CamusCommand command = connection.CreateCamusCommand(sql);
        await using CamusDataReader reader = await command.ExecuteReaderAsync();

        List<string> rows = [];
        while (await reader.ReadAsync())
            rows.Add(string.Join(", ", Enumerable.Range(0, reader.FieldCount)
                .Select(i => FormattableString.Invariant($"{reader.GetName(i)}={(reader.IsDBNull(i) ? "NULL" : reader.GetValue(i))}"))));
        return [.. rows];
    }

    private static string NewDatabase() => "ed" + Guid.NewGuid().ToString("n")[..12];

    private static async Task DropAsync(string protocol, string database)
    {
        await using CamusConnection connection = await OpenAsync(protocol, database);
        await connection.DropDatabaseAsync();
    }

    /// <summary>
    /// Three migrations in one <c>MigrateAsync</c>: EF Core holds one transaction over all of them, so the block
    /// must leave it on both sides. Then the old and the new model use the database at the same time.
    /// </summary>
    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task TestMigrationCreatesAnEditionThatBothModelsUse(string protocol)
    {
        if (!Enabled)
            return;

        string database = NewDatabase();
        try
        {
            await using (MigratedContext migrator = new(ConnString(protocol, database)))
                await migrator.Database.MigrateAsync();

            Assert.Equal(
                ["MigrationId=20261215000001_Init", "MigrationId=20261215000002_Edition", "MigrationId=20261215000003_After"],
                await RowsAsync(protocol, database, "SELECT `MigrationId` FROM `__EFMigrationsHistory` ORDER BY `MigrationId`"));
            string[] editions = await RowsAsync(protocol, database, "SHOW EDITIONS");
            Assert.Contains("name=v2, state=Active", editions[0]);
            Assert.DoesNotContain("deadline=NULL", editions[0]);
            Assert.Equal(["id=7"], await RowsAsync(protocol, database, "SELECT id FROM audit"));
            Assert.Equal(["id=1, email=NULL, phone=NULL"], await RowsAsync(protocol, database, "SELECT id, email, phone FROM customers"));
            Assert.Equal(["id=1, email=none, phone=NULL"], await RowsAsync(protocol, database + "@v2", "SELECT id, email, phone FROM customers"));

            await using (OldContext old = new(ConnString(protocol, database)))
            {
                old.Orders.Add(new OldOrder { Id = 2, Total = 3.25, Note = "old", LegacyFlag = true });
                await old.SaveChangesAsync();
            }

            await using (NewContext @new = new(ConnString(protocol, database + "@v2")))
            {
                @new.Orders.Add(new NewOrder { Id = 3, Total = 990, Remark = "new", Region = "eu" });
                await @new.SaveChangesAsync();

                Assert.Equal(
                    ["1/1250/first/unknown", "2/325/old/unknown", "3/990/new/eu"],
                    (await @new.Orders.OrderBy(o => o.Id).ToListAsync()).Select(o => $"{o.Id}/{o.Total}/{o.Remark}/{o.Region}"));
            }

            await using (OldContext old = new(ConnString(protocol, database + "@base")))
            {
                Assert.Equal(
                    ["1/12.5/first/True", "2/3.25/old/True", "3/9.9/new/False"],
                    (await old.Orders.OrderBy(o => o.Id).ToListAsync())
                        .Select(o => FormattableString.Invariant($"{o.Id}/{o.Total}/{o.Note}/{o.LegacyFlag}")));
            }

            // A second run has nothing to do, with the new name and with the plain one.
            await using (MigratedContext again = new(ConnString(protocol, database + "@v2")))
                await again.Database.MigrateAsync();

            // Down rolls the edition back. The old columns keep what the new application wrote.
            DownDatabase.Value = database;
            await using (MigratedContext down = new(ConnString(protocol, database)))
                await down.GetService<IMigrator>().MigrateAsync("Init");

            Assert.Equal(
                ["MigrationId=20261215000001_Init"],
                await RowsAsync(protocol, database, "SELECT `MigrationId` FROM `__EFMigrationsHistory`"));
            Assert.Equal(["id=1, email=NULL"], await RowsAsync(protocol, database, "SELECT * FROM customers"));
            Assert.Equal(
                ["id=1, total=12.5, note=first", "id=2, total=3.25, note=old", "id=3, total=9.9, note=new"],
                await RowsAsync(protocol, database, "SELECT id, total, note FROM orders ORDER BY id"));

            // The name of an edition is never used again, so the same Up fails.
            await using (MigratedContext up = new(ConnString(protocol, database)))
                Assert.Equal("CADB0854", (await Assert.ThrowsAsync<CamusException>(() => up.Database.MigrateAsync())).Code);

            await using CamusConnection retired = await OpenAsync(protocol, database + "@v2");
            CamusException ex = await Assert.ThrowsAsync<CamusException>(
                async () => await retired.CreateCamusCommand("SELECT * FROM customer_orders").ExecuteReaderAsync());
            Assert.Equal("CADB0853", ex.Code);
            Assert.False(SerializableRetryHelper.IsRetryable(ex));
        }
        finally
        {
            await DropAsync(protocol, database);
        }
    }

    /// <summary>A step that the block does not accept fails the block: no edition, no change and no history row.</summary>
    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task TestRefusedStepAppliesNothingOfTheBlock(string protocol)
    {
        if (!Enabled)
            return;

        string database = NewDatabase();
        try
        {
            await using RefusedContext migrator = new(ConnString(protocol, database));
            CamusException ex = await Assert.ThrowsAsync<CamusException>(() => migrator.Database.MigrateAsync());

            Assert.Equal("CADB0538", ex.Code);
            Assert.Equal(
                ["MigrationId=20261215000001_Init"],
                await RowsAsync(protocol, database, "SELECT `MigrationId` FROM `__EFMigrationsHistory`"));
            Assert.Single(await RowsAsync(protocol, database, "SHOW EDITIONS"));
            Assert.Equal(["note=first"], await RowsAsync(protocol, database, "SELECT note FROM orders"));
        }
        finally
        {
            await DropAsync(protocol, database);
        }
    }

    /// <summary>
    /// <c>EnsureCreated</c> and <c>EnsureDeleted</c> name the cause when the connection string selects an
    /// edition, and they change nothing.
    /// </summary>
    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task TestEnsureCreatedAndEnsureDeletedRefuseAnEditionName(string protocol)
    {
        if (!Enabled)
            return;

        string database = NewDatabase();
        await using (OldContext missing = new(ConnString(protocol, database + "@v2")))
        {
            CamusException ex = await Assert.ThrowsAsync<CamusException>(() => missing.Database.EnsureCreatedAsync());
            Assert.Contains($"Use the database name '{database}'", ex.Message);
        }

        await using (OldContext context = new(ConnString(protocol, database)))
            Assert.True(await context.Database.EnsureCreatedAsync());

        try
        {
            await using OldContext named = new(ConnString(protocol, database + "@base"));
            CamusException ex = await Assert.ThrowsAsync<CamusException>(() => named.Database.EnsureDeletedAsync());
            Assert.Contains($"Use the database name '{database}'", ex.Message);
            Assert.Empty(await RowsAsync(protocol, database, "SELECT * FROM orders"));
        }
        finally
        {
            await DropAsync(protocol, database);
        }
    }

    /// <summary>A client with the old name of a renamed database works until the alias is removed.</summary>
    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task TestOldNameWorksWhileTheAliasExists(string protocol)
    {
        if (!Enabled)
            return;

        string oldName = NewDatabase(), newName = NewDatabase();
        string current = oldName;
        await using (OldContext context = new(ConnString(protocol, oldName)))
            await context.Database.EnsureCreatedAsync();

        try
        {
            await ExecuteAsync(protocol, oldName, $"RENAME DATABASE {oldName} TO {newName} WITH (ALIAS = true, DEADLINE = '7 days')");
            current = newName;

            await using OldContext client = new(ConnString(protocol, oldName));
            client.Orders.Add(new OldOrder { Id = 1, Total = 1, Note = "alias" });
            await client.SaveChangesAsync();
            Assert.Equal(["note=alias"], await RowsAsync(protocol, newName, "SELECT note FROM orders"));

            // The database exists under this name, so EnsureCreated does not create a second one.
            Assert.True(await client.Database.CanConnectAsync());

            // A drop names the database by its name.
            CamusException drop = await Assert.ThrowsAsync<CamusException>(() => DropAsync(protocol, oldName));
            Assert.Contains(newName, drop.Message);

            await ExecuteAsync(protocol, newName, $"ALTER DATABASE {newName} DROP ALIAS {oldName}");
            CamusException gone = await Assert.ThrowsAsync<CamusException>(() => RowsAsync(protocol, oldName, "SELECT note FROM orders"));
            Assert.Equal("CADB0010", gone.Code);
        }
        finally
        {
            await DropAsync(protocol, current);
        }
    }

    // ---- The model of each application version ----

    private sealed class OldOrder
    {
        public long Id { get; set; }
        public double Total { get; set; }
        public string? Note { get; set; }
        public bool LegacyFlag { get; set; }
    }

    private sealed class NewOrder
    {
        public long Id { get; set; }
        public long Total { get; set; }
        public string? Remark { get; set; }
        public string Region { get; set; } = "";
    }

    private sealed class OldContext(string connectionString) : DbContext
    {
        public DbSet<OldOrder> Orders => Set<OldOrder>();

        protected override void OnConfiguring(DbContextOptionsBuilder options) => options.UseCamusDB(connectionString);

        protected override void OnModelCreating(ModelBuilder model) => model.Entity<OldOrder>(b =>
        {
            b.ToTable("orders");
            b.Property(o => o.Id).HasColumnName("id").ValueGeneratedNever();
            b.Property(o => o.Total).HasColumnName("total");
            b.Property(o => o.Note).HasColumnName("note");
            b.Property(o => o.LegacyFlag).HasColumnName("legacy_flag");
        });
    }

    private sealed class NewContext(string connectionString) : DbContext
    {
        public DbSet<NewOrder> Orders => Set<NewOrder>();

        protected override void OnConfiguring(DbContextOptionsBuilder options) => options.UseCamusDB(connectionString);

        protected override void OnModelCreating(ModelBuilder model) => model.Entity<NewOrder>(b =>
        {
            b.ToTable("customer_orders");
            b.Property(o => o.Id).HasColumnName("id").ValueGeneratedNever();
            b.Property(o => o.Total).HasColumnName("total");
            b.Property(o => o.Remark).HasColumnName("remark");
            b.Property(o => o.Region).HasColumnName("region");
        });
    }

    // ---- The migrations. EF Core finds them by the attributes. ----

    /// <summary>The database that the <c>Down</c> of a test names. EF Core creates a migration with no argument.</summary>
    private static readonly AsyncLocal<string> DownDatabase = new();

    private sealed class MigratedContext(string connectionString) : DbContext
    {
        protected override void OnConfiguring(DbContextOptionsBuilder options) => options.UseCamusDB(connectionString);
    }

    private sealed class RefusedContext(string connectionString) : DbContext
    {
        protected override void OnConfiguring(DbContextOptionsBuilder options) => options.UseCamusDB(connectionString);
    }

    private static void CreateOrders(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "orders",
            columns: table => new
            {
                id = table.Column<long>("int64", nullable: false),
                total = table.Column<double>("float64", nullable: false),
                note = table.Column<string>("string", nullable: true),
                legacy_flag = table.Column<bool>("bool", nullable: false),
            },
            constraints: table => table.PrimaryKey("PK_orders", o => o.id));

        migrationBuilder.InsertData("orders", ["id", "total", "note", "legacy_flag"], new object[] { 1L, 12.5, "first", true });

        migrationBuilder.CreateTable(
            name: "customers",
            columns: table => new
            {
                id = table.Column<long>("int64", nullable: false),
                email = table.Column<string>("string", nullable: true),
            },
            constraints: table => table.PrimaryKey("PK_customers", c => c.id));

        migrationBuilder.InsertData("customers", "id", 1L);
    }

    [DbContext(typeof(MigratedContext))]
    [Migration("20261215000001_Init")]
    private sealed class MigratedInit : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder) => CreateOrders(migrationBuilder);
    }

    [DbContext(typeof(MigratedContext))]
    [Migration("20261215000002_Edition")]
    private sealed class MigratedEdition : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            // A step before the block commits first: BEGIN EDITION must be the first schema statement.
            migrationBuilder.AddColumn<string>("phone", "customers", "string", nullable: true);

            migrationBuilder.BeginEdition("v2", deadline: TimeSpan.FromDays(2));

            migrationBuilder.AddColumn<string>("region", "orders", "string", nullable: false).Using("'unknown'");
            migrationBuilder.AlterColumn<long>("total", "orders", "int64", nullable: false, oldClrType: typeof(double), oldType: "float64")
                .Using("CAST(total * 100 AS int64)")
                .DownUsing("CAST(total AS float64) / 100");
            migrationBuilder.AlterColumn<string>("email", "customers", "string", nullable: false, oldClrType: typeof(string), oldType: "string", oldNullable: true)
                .Using("coalesce(email, 'none')")
                .DownUsing("email");
            migrationBuilder.DropColumn("legacy_flag", "orders").DownUsing("false");
            migrationBuilder.RenameColumn("note", "orders", "remark");
            migrationBuilder.RenameTable("orders", newName: "customer_orders");
        }

        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql($"ALTER DATABASE {DownDatabase.Value} ROLLBACK EDITION 'v2'", suppressTransaction: true);
            migrationBuilder.DropColumn("phone", "customers");
        }
    }

    [DbContext(typeof(MigratedContext))]
    [Migration("20261215000003_After")]
    private sealed class MigratedAfter : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "audit",
                columns: table => new { id = table.Column<long>("int64", nullable: false) },
                constraints: table => table.PrimaryKey("PK_audit", a => a.id));
            migrationBuilder.InsertData("audit", "id", 7L);
        }

        protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.DropTable("audit");
    }

    [DbContext(typeof(RefusedContext))]
    [Migration("20261215000001_Init")]
    private sealed class RefusedInit : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder) => CreateOrders(migrationBuilder);
    }

    [DbContext(typeof(RefusedContext))]
    [Migration("20261215000002_Edition")]
    private sealed class RefusedEdition : Migration
    {
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            // Not a whole number of seconds, so the deadline goes in microseconds.
            migrationBuilder.BeginEdition("v2", deadline: TimeSpan.FromMilliseconds(90_500));
            migrationBuilder.RenameColumn("note", "orders", "remark");
            migrationBuilder.CreateIndex("ix_orders_total", "orders", "total");
        }
    }
}
