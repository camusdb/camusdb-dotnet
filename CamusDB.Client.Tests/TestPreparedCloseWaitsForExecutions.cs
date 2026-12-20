/**
 * This file is part of CamusDB
 *
 * Offline coverage for Vorpal 91e9e0d0: an EF Core SaveChanges pipeline in a transaction failed with
 * "Unknown prepared statement id (not prepared on this stream)" (CADB0520), and the error was not
 * retryable.
 *
 * The cause was a CLOSE of a registration that a written statement still named. The driver evicts
 * registrations on its own (MaxAutoPrepare), and it sent the CLOSE at once. The server runs a CLOSE at
 * once too, outside every transaction chain, but it runs a statement of a transaction only after the
 * statements before it, and it resolves the statement id only then. So the CLOSE removed the id while
 * the statement waited.
 *
 * The fake stream here models those server rules: PREPARE and CLOSE run at once, and the statements of
 * a transaction wait until the test runs the chain.
 */

using System.Threading.Channels;
using CamusDB.Client.Auth;
using CamusDB.Client.Transport;
using CamusDB.Client.Transport.Batching;
using CamusDB.Grpc;

namespace CamusDB.Client.Tests;

public class TestPreparedCloseWaitsForExecutions
{
    private const string Endpoint = "http://127.0.0.1:1";

    private const string Statement = "UPDATE t SET a = 1 WHERE id = @p0";

    // ── PreparedUse ──────────────────────────────────────────────────────────

    [Fact]
    public void ACloseWithNoHolderIsSentAtOnce()
    {
        PreparedUse use = new();

        Assert.True(use.RequestClose());
        Assert.False(use.TryAcquire());
        Assert.False(use.RequestClose());
    }

    [Fact]
    public void ACloseWithHoldersIsSentByTheLastRelease()
    {
        PreparedUse use = new();
        Assert.True(use.TryAcquire());
        Assert.True(use.TryAcquire());

        Assert.False(use.RequestClose());
        Assert.False(use.TryAcquire());

        Assert.False(use.Release());
        Assert.True(use.Release());
        Assert.Equal(0, use.Holders);
        Assert.True(use.IsClosing);
    }

    [Fact]
    public void AReleaseWithNoCloseAskedSendsNothing()
    {
        PreparedUse use = new();
        Assert.True(use.TryAcquire());

        Assert.False(use.Release());
        Assert.True(use.RequestClose());
    }

    [Fact]
    public async Task ExactlyOneCallerSendsTheCloseUnderContention()
    {
        for (int round = 0; round < 200; round++)
        {
            PreparedUse use = new();
            int sends = 0;

            Task[] holders = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
            {
                for (int i = 0; i < 50; i++)
                {
                    if (!use.TryAcquire())
                        return;
                    if (use.Release())
                        Interlocked.Increment(ref sends);
                }
            })).ToArray();

            Task closer = Task.Run(() =>
            {
                if (use.RequestClose())
                    Interlocked.Increment(ref sends);
            });

            await Task.WhenAll([.. holders, closer]);

            Assert.Equal(1, sends);
            Assert.Equal(0, use.Holders);
        }
    }

    // ── Batcher ──────────────────────────────────────────────────────────────

    [Fact]
    public async Task WithoutAHoldTheCloseRemovesTheIdBeforeTheWaitingStatementRuns()
    {
        // The server race itself, so the tests below prove something: a CLOSE written after a
        // pipeline still runs before the pipeline's chained statement.
        ChainServer server = new();
        await using GrpcBatcher batcher = NewBatcher(server);

        PreparedSlotEntry entry = await batcher.EnsurePreparedAsync(0, "db", Statement, default);
        Task<object?>[] tasks = batcher.EnqueuePipeline(
            [Start(), Prepared(entry), CommitIfOk()], slotIndex: 0, default);
        Assert.True(await EventuallyAsync(() => server.Chained == 2));

        foreach ((int slot, PreparedSlotEntry taken) in batcher.TakePrepared("db", Statement))
            await batcher.ClosePreparedAsync(slot, taken, default);
        Assert.Equal([entry.StatementId], server.Closed);

        server.RunChain();
        await Task.WhenAll(tasks.Select(t => t.ContinueWith(_ => { })));

        CamusException failure = Assert.IsType<CamusException>(tasks[1].Exception!.InnerException);
        Assert.Equal("CADB0520", failure.Code);
        Assert.False(tasks[2].IsCompletedSuccessfully, "the conditional commit did not commit");
    }

    [Fact]
    public async Task AHeldRegistrationIsClosedOnlyAfterItsLastHolderIsReleased()
    {
        ChainServer server = new();
        await using GrpcBatcher batcher = NewBatcher(server);

        PreparedSlotEntry held = await batcher.HoldPreparedAsync(0, "db", Statement, default);
        Task<object?>[] tasks = batcher.EnqueuePipeline(
            [Start(), Prepared(held), CommitIfOk()], slotIndex: 0, default);
        Assert.True(await EventuallyAsync(() => server.Chained == 2));

        foreach ((int slot, PreparedSlotEntry taken) in batcher.TakePrepared("db", Statement))
            await batcher.ClosePreparedAsync(slot, taken, default);
        Assert.Empty(server.Closed);

        server.RunChain();
        await Task.WhenAll(tasks);
        Assert.Empty(server.Closed);

        batcher.ReleasePrepared(0, held);
        Assert.True(await EventuallyAsync(() => server.Closed.Length == 1));
        Assert.Equal([held.StatementId], server.Closed);
    }

    [Fact]
    public async Task ARegistrationWhoseCloseWasAskedIsNotHeldAgain()
    {
        ChainServer server = new();
        await using GrpcBatcher batcher = NewBatcher(server);

        PreparedSlotEntry first = await batcher.HoldPreparedAsync(0, "db", Statement, default);
        foreach ((int slot, PreparedSlotEntry taken) in batcher.TakePrepared("db", Statement))
            await batcher.ClosePreparedAsync(slot, taken, default);

        PreparedSlotEntry second = await batcher.HoldPreparedAsync(0, "db", Statement, default);

        Assert.NotEqual(first.StatementId, second.StatementId);
        Assert.False(first.Use.TryAcquire());

        batcher.ReleasePrepared(0, second);
        batcher.ReleasePrepared(0, first);
        Assert.True(await EventuallyAsync(() => server.Closed.Length == 1));
        Assert.Equal([first.StatementId], server.Closed);
    }

    // ── GrpcTransport ────────────────────────────────────────────────────────

    [Fact]
    public async Task AnEvictionDuringAPipelineDoesNotFailItsPreparedStatements()
    {
        // The Vlitz case: a SaveChanges pipeline of prepared statements waits in its transaction's chain,
        // and the auto-prepare policy evicts one of its statements meanwhile.
        ChainServer server = new();
        using GrpcTransport transport = NewTransport(server);

        Task<PipelineTransportResult> sent = transport.ExecutePipelineAsync(new TransportPipelineRequest
        {
            Endpoint = Endpoint,
            Database = "db",
            Start = CamusTransactionOptions.Default,
            Statements =
            [
                PipelineStatement("UPDATE t SET a = 1 WHERE id = @p0"),
                PipelineStatement(Statement),
                PipelineStatement("UPDATE t SET a = 3 WHERE id = @p0"),
            ],
            Commit = true,
            TimeoutSeconds = 30,
        }, default);
        Assert.True(await EventuallyAsync(() => server.Chained == 4));

        await transport.ClosePreparedAsync(Endpoint, "db", Statement, default);
        Assert.Empty(server.Closed);

        server.RunChain();
        PipelineTransportResult result = await sent;

        Assert.All(result.Statements, outcome => Assert.Null(outcome.Failure));
        Assert.True(result.Committed);
        Assert.Equal(3, server.PreparedExecutions);
        Assert.True(await EventuallyAsync(() => server.Closed.Length == 1), "the CLOSE was sent after the answers");
    }

    [Fact]
    public async Task AnEvictionDuringALoneStatementOfATransactionDoesNotFailIt()
    {
        ChainServer server = new();
        using GrpcTransport transport = NewTransport(server);

        StartTransactionResult txn = await transport.StartTransactionAsync(Endpoint, "db", CamusTransactionOptions.Default, 30, default);
        Task<NonQueryTransportResult> executed = transport.ExecuteNonQueryAsync(new TransportSqlRequest
        {
            Endpoint = Endpoint,
            Database = "db",
            Sql = Statement,
            Parameters = Parameters(),
            TxnIdPT = txn.TxnIdPT,
            TxnIdCounter = txn.TxnIdCounter,
            StreamSlot = txn.StreamSlot,
            Prepared = true,
            TimeoutSeconds = 30,
        }, default);
        Assert.True(await EventuallyAsync(() => server.Chained == 1));

        await transport.ClosePreparedAsync(Endpoint, "db", Statement, default);
        Assert.Empty(server.Closed);

        server.RunChain();
        Assert.Equal(1, (await executed).AffectedRows);
        Assert.True(await EventuallyAsync(() => server.Closed.Length == 1));
    }

    // ── Retry classification ─────────────────────────────────────────────────

    [Fact]
    public void AnUnknownPreparedStatementIsReplayRetryable()
    {
        CamusException stale = new("CADB0520", "Unknown prepared statement id (not prepared on this stream); prepare the statement again and retry");

        Assert.True(SerializableRetryHelper.IsRetryable(stale));
        Assert.True(SerializableRetryHelper.IsRetryable(new InvalidOperationException("wrapped", stale)));
    }

    // ── Fixture ──────────────────────────────────────────────────────────────

    private static GrpcBatcher NewBatcher(ChainServer server)
        => new(new GrpcBatchOptions { ChannelPoolSize = 1 }, server.Open);

    private static GrpcTransport NewTransport(ChainServer server)
    {
        CamusTokenProvider tokens = new(
            CamusCredentials.None,
            () => throw new NotSupportedException("no login"),
            () => Endpoint,
            () => 30);

        return new GrpcTransport(
            new CamusEndpointPool(Endpoint), tokens, new GrpcBatchOptions { ChannelPoolSize = 1 }, server.Open);
    }

    private static Dictionary<string, ColumnValue> Parameters() => new()
    {
        ["@p0"] = new ColumnValue { Type = ColumnType.Integer64, LongValue = 7 },
    };

    private static TransportPipelineStatement PipelineStatement(string sql) => new()
    {
        Kind = PipelineStatementKind.NonQuery,
        Sql = sql,
        Parameters = Parameters(),
        Prepared = true,
        DiscardReturningRows = true,
    };

    private static PipelineOp Start() => new(BatchStatementKind.Start, new SqlRequest { Database = "db" });

    private static PipelineOp Prepared(PreparedSlotEntry entry)
        => new(BatchStatementKind.NonQuery, new SqlRequest { StatementId = entry.StatementId }, entry.TransportId);

    private static PipelineOp CommitIfOk() => new(BatchStatementKind.CommitIfOk, new SqlRequest { Database = "db" });

    private static async Task<bool> EventuallyAsync(Func<bool> condition)
    {
        for (int i = 0; i < 500 && !condition(); i++)
            await Task.Delay(10);

        return condition();
    }

    /// <summary>The server side of every stream the batcher opens.</summary>
    private sealed class ChainServer
    {
        private readonly List<ChainStream> streams = [];

        public IBatchTransport Open(long id)
        {
            ChainStream stream = new(id);
            lock (streams)
                streams.Add(stream);
            return stream;
        }

        private ChainStream[] Streams
        {
            get { lock (streams) return [.. streams]; }
        }

        public int Chained => Streams.Sum(s => s.Chained);

        public int[] Closed => [.. Streams.SelectMany(s => s.Closed)];

        public int PreparedExecutions => Streams.Sum(s => s.PreparedExecutions);

        public void RunChain()
        {
            foreach (ChainStream stream in Streams)
                stream.RunChain();
        }
    }

    /// <summary>
    /// One stream, with the server's rules that matter here: PREPARE, CLOSE and START run at once; a
    /// statement or a commit of a transaction waits in the chain until <see cref="RunChain"/>, and only
    /// then resolves its statement id.
    /// </summary>
    private sealed class ChainStream(long id) : IBatchTransport
    {
        private readonly Channel<BatchExecuteResponse> answers = Channel.CreateUnbounded<BatchExecuteResponse>();
        private readonly object mutex = new();
        private readonly Dictionary<int, string> prepared = [];
        private readonly Dictionary<int, TxnHandle> startsById = [];
        private readonly Dictionary<long, BatchError?> transactions = [];
        private readonly List<BatchExecuteRequest> chain = [];
        private readonly List<int> closed = [];
        private int lastStatementId;
        private long nextPt = 100;
        private int preparedExecutions;

        public long Id { get; } = id;

        public int AnnouncedVersion => BatchFrames.Version;

        public int Chained
        {
            get { lock (mutex) return chain.Count; }
        }

        public int[] Closed
        {
            get { lock (mutex) return [.. closed]; }
        }

        public int PreparedExecutions
        {
            get { lock (mutex) return preparedExecutions; }
        }

        public Task SendAsync(BatchExecuteRequest request, CancellationToken cancellationToken)
        {
            BatchExecuteRequest[] ops = request.Kind == BatchStatementKind.Frame
                ? [.. request.Items.Select(item => item.Clone())]
                : [request.Clone()];

            lock (mutex)
            {
                foreach (BatchExecuteRequest op in ops)
                {
                    if (op.Kind is BatchStatementKind.Prepare or BatchStatementKind.Close or BatchStatementKind.Start
                        || (op.TxnStartRef == 0 && op.Request?.TxnHandle is null))
                        Answer(op);
                    else
                        chain.Add(op);
                }
            }

            return Task.CompletedTask;
        }

        public void RunChain()
        {
            lock (mutex)
            {
                foreach (BatchExecuteRequest op in chain)
                    Answer(op);
                chain.Clear();
            }
        }

        public IAsyncEnumerable<BatchExecuteResponse> ReadAllAsync(CancellationToken cancellationToken)
            => answers.Reader.ReadAllAsync(cancellationToken);

        public ValueTask DisposeAsync()
        {
            answers.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }

        private void Answer(BatchExecuteRequest op)
        {
            int requestId = op.RequestId;
            SqlRequest request = op.Request ?? new SqlRequest();

            switch (op.Kind)
            {
                case BatchStatementKind.Prepare:
                    prepared[++lastStatementId] = request.Sql;
                    PrepareReply reply = new() { StatementId = lastStatementId };
                    reply.ParameterNames.Add("@p0");
                    Write(new BatchExecuteResponse { RequestId = requestId, PrepareReply = reply });
                    return;

                case BatchStatementKind.Close:
                    if (prepared.Remove(request.StatementId))
                        closed.Add(request.StatementId);
                    Write(new BatchExecuteResponse { RequestId = requestId, CloseReply = new CloseReply() });
                    return;

                case BatchStatementKind.Start:
                    TxnHandle handle = new() { TxnIdPt = nextPt++, TxnIdCounter = 1 };
                    startsById[requestId] = handle;
                    transactions[handle.TxnIdPt] = null;
                    Write(new BatchExecuteResponse { RequestId = requestId, StartReply = handle });
                    return;
            }

            TxnHandle? txn = op.TxnStartRef != 0 ? startsById.GetValueOrDefault(op.TxnStartRef) : request.TxnHandle;

            if (op.Kind is BatchStatementKind.CommitIfOk or BatchStatementKind.Commit)
            {
                BatchError? failed = txn is null ? null : transactions.GetValueOrDefault(txn.TxnIdPt);
                Write(failed is not null
                    ? new BatchExecuteResponse { RequestId = requestId, Error = failed }
                    : new BatchExecuteResponse { RequestId = requestId, CommitReply = new CommitReply() });
                return;
            }

            if (op.Kind == BatchStatementKind.Rollback)
            {
                Write(new BatchExecuteResponse { RequestId = requestId, RollbackReply = new RollbackReply() });
                return;
            }

            // A statement resolves its id when it runs, as the server's ResolveStatement does.
            if (request.StatementId != 0 && !prepared.ContainsKey(request.StatementId))
            {
                BatchError error = new()
                {
                    Code = "CADB0520",
                    Message = "Unknown prepared statement id (not prepared on this stream); prepare the statement again and retry",
                };
                if (txn is not null)
                    transactions[txn.TxnIdPt] ??= error;
                Write(new BatchExecuteResponse { RequestId = requestId, Error = error });
                return;
            }

            if (request.StatementId != 0)
                preparedExecutions++;

            Write(new BatchExecuteResponse { RequestId = requestId, NonQuery = new NonQueryReply { AffectedRows = 1 } });
        }

        private void Write(BatchExecuteResponse response) => answers.Writer.TryWrite(response);
    }
}
