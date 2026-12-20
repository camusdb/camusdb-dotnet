/**
 * This file is part of CamusDB
 *
 * Offline coverage for the EF Core SaveChanges batch (CamusModificationCommandBatch): in a transaction,
 * the rows of one batch go to the server as one pipeline exchange, each row its own statement with its
 * own parameters; a batch of one row, and a batch with no transaction, send one command per row; the
 * batch size follows MaxBatchSize and the frame limits; and each statement keeps its own result: values
 * read back, a stale concurrency token, and a failure name the entity of their own statement.
 *
 * A fake transport answers every pipeline as one exchange, as a gRPC server that reads the pipeline
 * contract does, and records each call.
 */

using System.ComponentModel.DataAnnotations;
using CamusDB.Client.Transport;
using CamusDB.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace CamusDB.Client.Tests;

public class TestEntityFrameworkBatching
{
    private const string ConnectionString = "Endpoint=http://localhost:9450;Database=test;MaxAutoPrepare=0";

    // ── One exchange ─────────────────────────────────────────────────────────

    [Fact]
    public async Task SaveChangesInAnExplicitTransactionSendsEveryRowInOnePipeline()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        await using (ctx)
        {
            await using var transaction = await ctx.Database.BeginTransactionAsync();
            for (int i = 0; i < 5; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            await ctx.SaveChangesAsync();
            await transaction.CommitAsync();
        }

        TransportPipelineRequest pipeline = Assert.Single(transport.Pipelines);
        Assert.Equal(5, pipeline.Statements.Count);
        Assert.Empty(transport.NonQueries);
        Assert.Equal(1, transport.Starts);
        Assert.Equal([true], transport.Finalizes);

        // Each statement carries its own parameters, and only those.
        for (int i = 0; i < 5; i++)
        {
            TransportPipelineStatement statement = pipeline.Statements[i];
            Assert.StartsWith("INSERT INTO `batch_rows`", statement.Sql);
            Assert.Equal(PipelineStatementKind.NonQuery, statement.Kind);
            Assert.NotNull(statement.Parameters);
            Assert.Equal(2, statement.Parameters!.Count);
            Assert.Contains(statement.Parameters.Values, value => value.StrValue == $"r{i}");
            Assert.Contains(statement.Parameters.Values, value => value.StrValue == $"n{i}");
        }
    }

    [Fact]
    public async Task SaveChangesWithoutATransactionBeginsOneAndSendsOnePipeline()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            Assert.Equal(3, await ctx.SaveChangesAsync());
        }

        Assert.Equal(1, transport.Starts);
        Assert.Equal(3, Assert.Single(transport.Pipelines).Statements.Count);
        Assert.Empty(transport.NonQueries);
        Assert.Equal([true], transport.Finalizes);
    }

    [Fact]
    public void SynchronousSaveChangesSendsOnePipeline()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        using (ctx)
        {
            for (int i = 0; i < 3; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            Assert.Equal(3, ctx.SaveChanges());
        }

        Assert.Equal(3, Assert.Single(transport.Pipelines).Statements.Count);
        Assert.Empty(transport.NonQueries);
        Assert.Equal([true], transport.Finalizes);
    }

    [Fact]
    public async Task TheBatchHasTheCommandTimeoutOfTheContext()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        await using (ctx)
        {
            ctx.Database.SetCommandTimeout(77);
            for (int i = 0; i < 3; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            await ctx.SaveChangesAsync();
        }

        Assert.Equal(77, Assert.Single(transport.Pipelines).TimeoutSeconds);
    }

    [Fact]
    public async Task OneRowIsOneCommandWithoutAPipeline()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        await using (ctx)
        {
            ctx.Rows.Add(new BatchRow { Id = "r0", Name = "n0" });
            await ctx.SaveChangesAsync();
        }

        Assert.Empty(transport.Pipelines);
        Assert.Single(transport.NonQueries);
        Assert.Equal(0, transport.Starts);
    }

    [Fact]
    public async Task WithoutATransactionEachRowIsItsOwnCommand()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        await using (ctx)
        {
            ctx.Database.AutoTransactionBehavior = AutoTransactionBehavior.Never;
            for (int i = 0; i < 3; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            Assert.Equal(3, await ctx.SaveChangesAsync());
        }

        Assert.Empty(transport.Pipelines);
        Assert.Equal(3, transport.NonQueries.Count);
        Assert.Equal(0, transport.Starts);
    }

    [Fact]
    public async Task EfLogsTheBatchAsOneCommand()
    {
        List<string> executed = [];
        (BatchContext ctx, _) = Create(options => options.LogTo(executed.Add, [RelationalEventId.CommandExecuted]));
        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            await ctx.SaveChangesAsync();
        }

        string message = Assert.Single(executed);
        Assert.Equal(3, message.Split("INSERT INTO `batch_rows`").Length - 1);
    }

    // ── Batch size ───────────────────────────────────────────────────────────

    [Fact]
    public async Task MaxBatchSizeSplitsTheRows()
    {
        (BatchContext ctx, BatchTransport transport) = Create(camus: camus => camus.MaxBatchSize(2));
        await using (ctx)
        {
            for (int i = 0; i < 5; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            await ctx.SaveChangesAsync();
        }

        // Two batches of two rows, then a batch of one, which is one command.
        Assert.Equal([2, 2], transport.Pipelines.Select(p => p.Statements.Count));
        Assert.Single(transport.NonQueries);
        Assert.Equal(1, transport.Starts);
    }

    [Fact]
    public async Task TheDefaultBatchHolds128Rows()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        await using (ctx)
        {
            for (int i = 0; i < 300; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            await ctx.SaveChangesAsync();
        }

        Assert.Equal([128, 128, 44], transport.Pipelines.Select(p => p.Statements.Count));
    }

    [Fact]
    public async Task AMaxBatchSizeAboveTheFrameLimitIsReadAs255()
    {
        (BatchContext ctx, BatchTransport transport) = Create(camus: camus => camus.MaxBatchSize(1000));
        await using (ctx)
        {
            for (int i = 0; i < 300; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            await ctx.SaveChangesAsync();
        }

        Assert.Equal([255, 45], transport.Pipelines.Select(p => p.Statements.Count));
    }

    [Fact]
    public void AMaxBatchSizeBelowOneIsRefused()
    {
        DbContextOptionsBuilder<BatchContext> builder = new();
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.UseCamusDB(ConnectionString, camus => camus.MaxBatchSize(0)));
    }

    [Fact]
    public async Task LargeRowsSplitTheBatchBeforeTheFrameByteLimit()
    {
        string large = new('x', 200 * 1024);
        (BatchContext ctx, BatchTransport transport) = Create();
        await using (ctx)
        {
            for (int i = 0; i < 10; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = large });

            await ctx.SaveChangesAsync();
        }

        // Three rows of 200 KiB fit in the 768 KiB budget, and a fourth does not. The last row is a
        // batch of one, which is one command.
        Assert.Equal([3, 3, 3], transport.Pipelines.Select(p => p.Statements.Count));
        Assert.Single(transport.NonQueries);
    }

    // ── Results of each statement ────────────────────────────────────────────

    [Fact]
    public async Task ValuesReadBackGoToTheEntityOfTheirStatement()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        transport.Returning = (index, statement) => CamusResultSet.FromRows(
        [
            new Dictionary<string, ColumnValue> { ["Serial"] = new() { Type = ColumnType.Integer64, LongValue = 100 + index } },
        ]);

        List<SerialRow> rows = [];
        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
            {
                SerialRow row = new() { Id = $"s{i}" };
                rows.Add(row);
                ctx.Serials.Add(row);
            }

            await ctx.SaveChangesAsync();
        }

        TransportPipelineRequest pipeline = Assert.Single(transport.Pipelines);
        Assert.All(pipeline.Statements, statement =>
        {
            Assert.Contains("RETURNING `Serial`", statement.Sql);
            Assert.False(statement.DiscardReturningRows);
        });
        Assert.Equal([100L, 101L, 102L], rows.Select(r => r.Serial));
    }

    [Fact]
    public async Task AStaleTokenInABatchThrowsForItsOwnEntityAndNothingCommits()
    {
        (BatchContext ctx, BatchTransport transport) = Create();
        transport.Affected = (index, statement) => statement.Parameters!.Values.Any(v => v.StrValue == "d1") ? 0 : 1;

        List<BatchDoc> docs = [];
        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
            {
                BatchDoc doc = new() { Id = $"d{i}", Body = "old", Stamp = 7 };
                ctx.Docs.Attach(doc);
                doc.Body = "new";
                docs.Add(doc);
            }

            DbUpdateConcurrencyException ex = await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => ctx.SaveChangesAsync());
            Assert.Same(docs[1], Assert.Single(ex.Entries).Entity);
        }

        Assert.Equal(3, Assert.Single(transport.Pipelines).Statements.Count);
        Assert.DoesNotContain(true, transport.Finalizes);
    }

    [Fact]
    public async Task AFailedStatementInTheMiddleNamesItsOwnEntity()
    {
        CamusException failure = new("CADB0416", "duplicate key");
        (BatchContext ctx, BatchTransport transport) = Create();
        transport.Failure = (index, statement) => index == 2 ? failure : null;

        List<BatchRow> rows = [];
        await using (ctx)
        {
            for (int i = 0; i < 4; i++)
            {
                BatchRow row = new() { Id = $"r{i}", Name = $"n{i}" };
                rows.Add(row);
                ctx.Rows.Add(row);
            }

            DbUpdateException ex = await Assert.ThrowsAsync<DbUpdateException>(() => ctx.SaveChangesAsync());
            Assert.IsNotType<DbUpdateConcurrencyException>(ex);
            Assert.Same(failure, ex.InnerException);
            Assert.Same(rows[2], Assert.Single(ex.Entries).Entity);
        }

        Assert.DoesNotContain(true, transport.Finalizes);
    }

    [Fact]
    public async Task AFailedFirstStatementNamesOnlyItsEntityWhenTheLaterOnesShareItsException()
    {
        // As over REST: the statements after a failed one are not sent, and they fail with the same
        // exception, so only the pipeline can tell which statement failed first.
        CamusException failure = new("CADB0416", "duplicate key");
        (BatchContext ctx, BatchTransport transport) = Create();
        transport.Failure = (index, statement) => index == 0 ? failure : null;
        transport.LaterFailuresShareTheException = true;

        List<BatchRow> rows = [];
        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
            {
                BatchRow row = new() { Id = $"r{i}", Name = $"n{i}" };
                rows.Add(row);
                ctx.Rows.Add(row);
            }

            DbUpdateException ex = await Assert.ThrowsAsync<DbUpdateException>(() => ctx.SaveChangesAsync());
            Assert.Same(failure, ex.InnerException);
            Assert.Same(rows[0], Assert.Single(ex.Entries).Entity);
        }
    }

    [Fact]
    public async Task ARetryableFailureIsAConcurrencyExceptionForItsOwnEntity()
    {
        CamusException conflict = new("CADB0502", "Range is exclusively locked by another transaction");
        (BatchContext ctx, BatchTransport transport) = Create();
        transport.Failure = (index, statement) => index == 1 ? conflict : null;

        List<BatchRow> rows = [];
        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
            {
                BatchRow row = new() { Id = $"r{i}", Name = $"n{i}" };
                rows.Add(row);
                ctx.Rows.Add(row);
            }

            DbUpdateConcurrencyException ex = await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => ctx.SaveChangesAsync());
            Assert.Same(conflict, ex.InnerException);
            Assert.Same(rows[1], Assert.Single(ex.Entries).Entity);
        }
    }

    [Fact]
    public async Task AnUnknownPreparedStatementInThePipelineIsRetriedByTheExecutionStrategy()
    {
        // Vorpal 91e9e0d0: the statement did not run, and the pipeline does not commit. The execution
        // strategy rolls the transaction back and runs the SaveChanges again on a new one.
        CamusException stale = new("CADB0520", "Unknown prepared statement id (not prepared on this stream); prepare the statement again and retry");
        (BatchContext ctx, BatchTransport transport) = Create(camus: camus => camus.EnableRetryOnFailure(
            maxRetryCount: 3, maxRetryDelay: TimeSpan.FromMilliseconds(5), medianFirstRetryDelay: TimeSpan.FromMilliseconds(1)));
        transport.Failure = (index, statement) => transport.Pipelines.Count == 1 && index == 1 ? stale : null;

        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            Assert.Equal(3, await ctx.SaveChangesAsync());
        }

        Assert.Equal(2, transport.Pipelines.Count);
        Assert.Equal(3, transport.Pipelines[1].Statements.Count);
        Assert.Equal([false, true], transport.Finalizes);
    }

    [Fact]
    public async Task AFailureOfTheExchangeNamesEveryEntity()
    {
        CamusException lost = new("CADB0000", "connection lost");
        (BatchContext ctx, BatchTransport transport) = Create();
        transport.ExchangeFailure = lost;

        await using (ctx)
        {
            for (int i = 0; i < 3; i++)
                ctx.Rows.Add(new BatchRow { Id = $"r{i}", Name = $"n{i}" });

            DbUpdateException ex = await Assert.ThrowsAsync<DbUpdateException>(() => ctx.SaveChangesAsync());
            Assert.Same(lost, ex.InnerException);
            Assert.Equal(3, ex.Entries.Count);
        }
    }

    // ── Reader over several statements ───────────────────────────────────────

    [Fact]
    public void AReaderOverSeveralResultsMovesFromOneToTheNext()
    {
        CamusDataReader first = new(CamusResultSet.FromRows(
            [new Dictionary<string, ColumnValue> { ["a"] = new() { Type = ColumnType.Integer64, LongValue = 1 } }]));
        CamusDataReader second = new(CamusResultSet.FromRows(
            [new Dictionary<string, ColumnValue> { ["b"] = new() { Type = ColumnType.String, StrValue = "x" } }]));

        using CamusDataReader reader = CamusDataReader.OfResults([first, second], recordsAffected: 5);

        Assert.Equal(5, reader.RecordsAffected);
        Assert.Equal("a", reader.GetName(0));
        Assert.True(reader.Read());
        Assert.Equal(1L, reader.GetInt64(0));
        Assert.False(reader.Read());

        Assert.True(reader.NextResult());
        Assert.Equal("b", reader.GetName(0));
        Assert.True(reader.Read());
        Assert.Equal("x", reader.GetString(0));

        Assert.False(reader.NextResult());
        Assert.Equal(5, reader.RecordsAffected);
    }

    [Fact]
    public void AReaderOverNoResultHasNoRowsAndReportsTheCount()
    {
        using CamusDataReader reader = CamusDataReader.OfResults([], recordsAffected: 3);

        Assert.Equal(0, reader.FieldCount);
        Assert.False(reader.Read());
        Assert.False(reader.NextResult());
        Assert.Equal(3, reader.RecordsAffected);
    }

    // ── Fixture ──────────────────────────────────────────────────────────────

    private static (BatchContext Context, BatchTransport Transport) Create(
        Action<DbContextOptionsBuilder>? options = null, Action<CamusDBDbContextOptionsBuilder>? camus = null)
    {
        DbContextOptionsBuilder<BatchContext> builder = new();
        builder.UseCamusDB(ConnectionString, camus);
        options?.Invoke(builder);

        BatchContext context = new(builder.Options);
        BatchTransport transport = new();
        ((CamusConnection)context.Database.GetDbConnection()).Builder.UseTransport(transport);
        return (context, transport);
    }

    /// <summary>
    /// Answers each pipeline as one exchange, statement by statement, as a server that reads the
    /// pipeline contract does: a failed statement ends the transaction, and each statement after it gets
    /// a failure of its own.
    /// </summary>
    private sealed class BatchTransport : ICamusTransport
    {
        public List<TransportPipelineRequest> Pipelines { get; } = [];

        public List<TransportSqlRequest> NonQueries { get; } = [];

        public int Starts { get; private set; }

        /// <summary>The finalize calls: true for a commit, false for a rollback.</summary>
        public List<bool> Finalizes { get; } = [];

        public Func<int, TransportPipelineStatement, int>? Affected { get; set; }

        public Func<int, TransportPipelineStatement, CamusResultSet?>? Returning { get; set; }

        public Func<int, TransportPipelineStatement, Exception?>? Failure { get; set; }

        public Exception? ExchangeFailure { get; set; }

        /// <summary>When set, the statements after a failed one fail with its exception, as the
        /// sequential pipeline of REST does, instead of with one of their own.</summary>
        public bool LaterFailuresShareTheException { get; set; }

        public CamusProtocol Protocol => CamusProtocol.Rest;

        public Task<StartTransactionResult> StartTransactionAsync(string endpoint, string database, CamusTransactionOptions options, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Starts++;
            return Task.FromResult(new StartTransactionResult(10, (uint)Starts));
        }

        public Task<CamusHlcTimestamp?> FinalizeTransactionAsync(bool commit, string endpoint, string database, long txnIdPT, uint txnIdCounter, int? streamSlot, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Finalizes.Add(commit);
            return Task.FromResult<CamusHlcTimestamp?>(null);
        }

        public Task<PipelineTransportResult> ExecutePipelineAsync(TransportPipelineRequest request, CancellationToken cancellationToken)
        {
            Pipelines.Add(request);
            if (ExchangeFailure is { } lost)
                return Task.FromException<PipelineTransportResult>(lost);

            StartTransactionResult? started = null;
            if (request.Start is not null)
            {
                Starts++;
                started = new StartTransactionResult(10, (uint)Starts);
            }

            PipelineStatementOutcome[] outcomes = new PipelineStatementOutcome[request.Statements.Count];
            Exception? failed = null;
            for (int i = 0; i < outcomes.Length; i++)
            {
                TransportPipelineStatement statement = request.Statements[i];
                if (failed is not null)
                {
                    outcomes[i] = PipelineStatementOutcome.Failed(LaterFailuresShareTheException
                        ? failed
                        : new CamusException("CADB0000", "The transaction was rolled back"));
                    continue;
                }

                if (Failure?.Invoke(i, statement) is { } failure)
                {
                    failed = failure;
                    outcomes[i] = PipelineStatementOutcome.Failed(failure);
                    continue;
                }

                outcomes[i] = new PipelineStatementOutcome { NonQuery = Answer(i, statement) };
            }

            return Task.FromResult(new PipelineTransportResult { Started = started, Statements = outcomes, Exchanges = 1 });
        }

        private NonQueryTransportResult Answer(int index, TransportPipelineStatement statement)
        {
            int affected = Affected?.Invoke(index, statement) ?? 1;
            CamusResultSet? returning = statement.DiscardReturningRows ? null : Returning?.Invoke(index, statement);
            return new NonQueryTransportResult(affected, returning: returning);
        }

        public Task<NonQueryTransportResult> ExecuteNonQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
        {
            NonQueries.Add(request);
            return Task.FromResult(new NonQueryTransportResult(1));
        }

        public Task<QueryTransportResult> ExecuteQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<CamusRowSource> ExecuteQueryStreamAsync(TransportSqlRequest request, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<int> InsertAsync(TransportInsertRequest request, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<DdlTransportResult> ExecuteDdlAsync(TransportSqlRequest request, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<PreparedStatementInfo> PrepareAsync(string endpoint, string database, string sql, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task ClosePreparedAsync(string endpoint, string database, string sql, CancellationToken cancellationToken)
            => Task.CompletedTask;

        public Task<bool> PingAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<CamusNodeStats> GetNodeStatsAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task CreateDatabaseAsync(string endpoint, string database, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task CreateBranchDatabaseAsync(string endpoint, string branchName, string sourceDatabaseName, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task DropDatabaseAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<IReadOnlyList<CamusBranchRow>> ShowBranchesAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<IReadOnlyList<CamusBranchRow>> ShowAncestorsAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();
    }

    public sealed class BatchRow
    {
        public string Id { get; set; } = "";

        public string Name { get; set; } = "";
    }

    public sealed class BatchDoc
    {
        public string Id { get; set; } = "";

        public string Body { get; set; } = "";

        [ConcurrencyCheck]
        public long Stamp { get; set; }
    }

    public sealed class SerialRow
    {
        public string Id { get; set; } = "";

        public long Serial { get; set; }
    }

    private sealed class BatchContext(DbContextOptions options) : DbContext(options)
    {
        public DbSet<BatchRow> Rows => Set<BatchRow>();

        public DbSet<BatchDoc> Docs => Set<BatchDoc>();

        public DbSet<SerialRow> Serials => Set<SerialRow>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<BatchRow>(b =>
            {
                b.ToTable("batch_rows");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).ValueGeneratedNever();
            });

            modelBuilder.Entity<BatchDoc>(b =>
            {
                b.ToTable("batch_docs");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).ValueGeneratedNever();
            });

            modelBuilder.Entity<SerialRow>(b =>
            {
                b.ToTable("serial_rows");
                b.HasKey(e => e.Id);
                b.Property(e => e.Id).ValueGeneratedNever();
                b.Property(e => e.Serial).HasDefaultValueSql("nextval('serials')");
            });
        }
    }
}
