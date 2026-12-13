/**
 * This file is part of CamusDB
 *
 * Live coverage for the EF Core SaveChanges batch on both transports: the rows of one SaveChanges are
 * one pipeline send (one BATCH span, no span for each row), they commit together, the values that the
 * server generates go to the entity of their own row, and a stale concurrency token or a failed row
 * leaves nothing of the batch stored.
 *
 * Over gRPC, the count of exchanges of the send is 1 only on a server that reads the pipeline contract.
 * That check is opt-in, as in TestPipelineLive: set CAMUSDB_TEST_BATCH_FRAMES=true. The REST endpoint
 * comes from CAMUSDB_TEST_ENDPOINT (default localhost:5095), and the gRPC endpoint from
 * CAMUSDB_TEST_GRPC_ENDPOINT (default localhost:5096).
 */

using System.Collections.Concurrent;
using System.ComponentModel.DataAnnotations;
using System.Diagnostics;
using CamusDB.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace CamusDB.Client.Tests;

public sealed class TestEntityFrameworkBatchingLive : IDisposable
{
    private static bool FramesConfigured
        => string.Equals(Environment.GetEnvironmentVariable("CAMUSDB_TEST_BATCH_FRAMES"), "true", StringComparison.OrdinalIgnoreCase);

    private static string ConnString(string protocol) => protocol == "grpc"
        ? $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_GRPC_ENDPOINT") ?? "http://localhost:5096"};Database=test;Protocol=grpc"
        : $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_ENDPOINT") ?? "http://localhost:5095"};Database=test";

    private readonly string suffix = Guid.NewGuid().ToString("n")[..12];

    private readonly ConcurrentQueue<Activity> spans = new();

    private readonly ActivityListener listener;

    public TestEntityFrameworkBatchingLive()
    {
        // Other test classes emit on the same source at the same time; the summary of a span names
        // the table, and each table of this class has this instance's suffix.
        listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == CamusTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (activity.GetTagItem("db.query.summary") is string summary && summary.Contains(suffix, StringComparison.Ordinal))
                    spans.Enqueue(activity);
            },
        };
        ActivitySource.AddActivityListener(listener);
    }

    public void Dispose() => listener.Dispose();

    private DbContextOptions<LiveBatchContext> Options(string protocol) => new DbContextOptionsBuilder<LiveBatchContext>()
        .UseCamusDB(ConnString(protocol))
        .ReplaceService<IModelCacheKeyFactory, SuffixModelCacheKeyFactory>()
        .Options;

    private async Task<DbContextOptions<LiveBatchContext>> CreateAsync(string protocol)
    {
        DbContextOptions<LiveBatchContext> options = Options(protocol);
        await using LiveBatchContext setup = new(options, suffix);
        await setup.Database.EnsureCreatedAsync();
        return options;
    }

    private static string NewId() => new CamusObjectIdValueGenerator().Next(null!);

    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task TheRowsOfOneSaveChangesAreOneSendAndCommitTogether(string protocol)
    {
        DbContextOptions<LiveBatchContext> options = await CreateAsync(protocol);
        spans.Clear();

        List<LiveRow> rows = [];
        await using (LiveBatchContext ctx = new(options, suffix))
        {
            await using var transaction = await ctx.Database.BeginTransactionAsync();
            for (int i = 0; i < 50; i++)
            {
                LiveRow row = new() { Id = NewId(), Name = $"n{i}" };
                rows.Add(row);
                ctx.Rows.Add(row);
            }

            Assert.Equal(50, await ctx.SaveChangesAsync());
            await transaction.CommitAsync();
        }

        Activity batch = Assert.Single(spans, s => s.DisplayName == $"BATCH INSERT live_rows_{suffix}");
        Assert.Equal(50, batch.GetTagItem("db.operation.batch.size"));
        Assert.DoesNotContain(spans, s => s.DisplayName == $"INSERT live_rows_{suffix}");
        if (protocol == "grpc" && FramesConfigured)
            Assert.Equal(1, batch.GetTagItem("camusdb.pipeline.exchanges"));

        // The server generated each serial; each entity holds the serial of its own row.
        Assert.Equal(50, rows.Select(r => r.Serial).Distinct().Count());
        await using (LiveBatchContext ctx = new(options, suffix))
        {
            Dictionary<string, long> stored = await ctx.Rows.ToDictionaryAsync(r => r.Id, r => r.Serial);
            Assert.Equal(50, stored.Count);
            Assert.All(rows, row => Assert.Equal(row.Serial, stored[row.Id]));
        }
    }

    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task AStaleTokenInTheBatchStoresNothingOfTheBatch(string protocol)
    {
        DbContextOptions<LiveBatchContext> options = await CreateAsync(protocol);

        string[] ids = [NewId(), NewId(), NewId()];
        await using (LiveBatchContext ctx = new(options, suffix))
        {
            foreach (string id in ids)
                ctx.Docs.Add(new LiveDoc { Id = id, Body = "v1", Stamp = 1 });
            await ctx.SaveChangesAsync();
        }

        await using (LiveBatchContext ctx = new(options, suffix))
        {
            List<LiveDoc> docs = await ctx.Docs.ToListAsync();
            Assert.Equal(3, docs.Count);

            // Another context changes the second document after this one read it.
            await using (LiveBatchContext other = new(options, suffix))
            {
                LiveDoc changed = await other.Docs.SingleAsync(d => d.Id == ids[1]);
                changed.Body = "other";
                changed.Stamp = 2;
                await other.SaveChangesAsync();
            }

            foreach (LiveDoc doc in docs)
            {
                doc.Body = "v2";
                doc.Stamp++;
            }

            DbUpdateConcurrencyException ex = await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => ctx.SaveChangesAsync());
            Assert.Equal(ids[1], ((LiveDoc)Assert.Single(ex.Entries).Entity).Id);
        }

        await using (LiveBatchContext ctx = new(options, suffix))
        {
            Dictionary<string, string> bodies = await ctx.Docs.ToDictionaryAsync(d => d.Id, d => d.Body);
            Assert.Equal("v1", bodies[ids[0]]);
            Assert.Equal("other", bodies[ids[1]]);
            Assert.Equal("v1", bodies[ids[2]]);
        }
    }

    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task AFailedRowNamesItsEntityAndStoresNothingOfTheBatch(string protocol)
    {
        DbContextOptions<LiveBatchContext> options = await CreateAsync(protocol);

        string existing = NewId();
        await using (LiveBatchContext ctx = new(options, suffix))
        {
            ctx.Rows.Add(new LiveRow { Id = existing, Name = "first" });
            await ctx.SaveChangesAsync();
        }

        LiveRow before = new() { Id = NewId(), Name = "before" };
        LiveRow duplicate = new() { Id = existing, Name = "duplicate" };
        LiveRow after = new() { Id = NewId(), Name = "after" };
        await using (LiveBatchContext ctx = new(options, suffix))
        {
            ctx.Rows.AddRange(before, duplicate, after);
            DbUpdateException ex = await Assert.ThrowsAsync<DbUpdateException>(() => ctx.SaveChangesAsync());
            Assert.IsType<CamusException>(ex.InnerException);
            Assert.Same(duplicate, Assert.Single(ex.Entries).Entity);
        }

        await using (LiveBatchContext ctx = new(options, suffix))
        {
            List<string> names = await ctx.Rows.Select(r => r.Name).ToListAsync();
            Assert.Equal(["first"], names);
        }
    }

    public sealed class LiveRow
    {
        public string Id { get; set; } = "";

        public string Name { get; set; } = "";

        public long Serial { get; set; }
    }

    public sealed class LiveDoc
    {
        public string Id { get; set; } = "";

        public string Body { get; set; } = "";

        [ConcurrencyCheck]
        public long Stamp { get; set; }
    }

    /// <summary>EF caches one model for each context type. The model names its tables and sequence
    /// with the suffix, so each suffix needs its own model.</summary>
    private sealed class SuffixModelCacheKeyFactory : IModelCacheKeyFactory
    {
        public object Create(DbContext context, bool designTime)
            => (context.GetType(), ((LiveBatchContext)context).Suffix, designTime);
    }

    private sealed class LiveBatchContext(DbContextOptions options, string suffix) : DbContext(options)
    {
        public string Suffix => suffix;

        public DbSet<LiveRow> Rows => Set<LiveRow>();

        public DbSet<LiveDoc> Docs => Set<LiveDoc>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.HasSequence<long>("live_serial_" + suffix);
            modelBuilder.Entity<LiveRow>(b =>
            {
                b.ToTable("live_rows_" + suffix);
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).HasColumnType("id");
                b.Property(e => e.Serial).HasDefaultValueSql($"nextval('live_serial_{suffix}')");
            });

            modelBuilder.Entity<LiveDoc>(b =>
            {
                b.ToTable("live_docs_" + suffix);
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).HasColumnType("id");
            });
        }
    }
}
