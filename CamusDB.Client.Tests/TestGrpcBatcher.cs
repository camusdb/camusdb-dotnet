/**
 * This file is part of CamusDB
 *
 * Offline coverage for the gRPC batcher (CamusDB.Client.Transport.Batching.GrpcBatcher): request/response
 * correlation, per-op response assembly (a QUERY accumulates schema + rows + terminator), the transaction
 * terminals, in-band error surfacing, and correct demultiplexing under concurrency. Driven by a fake
 * IBatchTransport, so no server is needed.
 */

using System.Threading.Channels;
using CamusDB.Client.Transport.Batching;
using CamusDB.Grpc;
using Grpc = CamusDB.Grpc;

namespace CamusDB.Client.Tests;

public class TestGrpcBatcher
{
    [Fact]
    public async Task NonQueryCompletesWithAffectedRowsAndToken()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new FakeTransport(id));

        BatchNonQueryResult result = await batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "u" }, slotIndex: null, default);

        Assert.Equal(3, result.AffectedRows);
        Assert.Equal(7, result.Token.N);
        Assert.Equal(5, result.Token.L);
    }

    // proto3 sends an unset warning as "", which the batcher reads as no warning.
    [Fact]
    public async Task NonQueryCarriesTheWarningOfTheReply()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new FakeTransport(id));

        BatchNonQueryResult warned = await batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "warn" }, slotIndex: null, default);
        BatchNonQueryResult plain = await batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "u" }, slotIndex: null, default);

        Assert.Equal("copy inserted no rows", warned.Warning);
        Assert.Null(plain.Warning);
    }

    [Fact]
    public async Task QueryAssemblesSchemaRowsAndTerminator()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new FakeTransport(id));

        BatchQueryResult result = await batcher.EnqueueQueryAsync(new SqlRequest { Sql = "echo-me" }, slotIndex: null, default);

        Assert.Single(result.Schema.Columns);
        Assert.Equal("echo", result.Schema.Columns[0].Name);
        Assert.Single(result.Rows);
        Assert.Equal("echo-me", result.Rows[0].Values[0].StringValue);
    }

    [Fact]
    public async Task StartReturnsHandle()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new FakeTransport(id));

        int slot = batcher.ReserveSlot();
        TxnHandle handle = await batcher.EnqueueStartAsync(new SqlRequest(), slot, default);

        Assert.Equal(111, handle.TxnIdPt);
        Assert.Equal(222u, handle.TxnIdCounter);
    }

    [Fact]
    public async Task CommitAndRollbackComplete()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new FakeTransport(id));

        int slot = batcher.ReserveSlot();
        BatchCommitResult result = await batcher.EnqueueCommitAsync(new SqlRequest(), slot, default);
        Assert.Equal(9, result.Token.L);
        Assert.Equal(new CamusHlcTimestamp { N = 2, L = 8, C = 3 }, result.CommitTimestamp);

        await batcher.EnqueueRollbackAsync(new SqlRequest(), slot, default);   // completes without throwing
    }

    [Fact]
    public async Task InBandErrorSurfacesAsCamusException()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new FakeTransport(id));

        CamusException ex = await Assert.ThrowsAsync<CamusException>(
            () => batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "boom" }, slotIndex: null, default));

        Assert.Equal("CADB0502", ex.Code);
    }

    [Fact]
    public async Task SequentialSingleOpsNeverPayTheCoalescingDelay()
    {
        // One caller in request/response lockstep: every drain writes exactly one item. With the old
        // rule the pump slept CoalescingDelayMs after each of them, adding the whole delay to every round
        // trip. With a deliberately huge delay, twenty sequential ops must still finish far inside it.
        await using GrpcBatcher batcher = new(
            new GrpcBatchOptions { ChannelPoolSize = 1, CoalescingDelayMs = 200, CoalescingThreshold = 10 },
            id => new FakeTransport(id));

        System.Diagnostics.Stopwatch sw = System.Diagnostics.Stopwatch.StartNew();
        for (int i = 0; i < 20; i++)
            await batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "u" }, slotIndex: null, default);
        sw.Stop();

        Assert.True(sw.ElapsedMilliseconds < 200,
            $"20 sequential single-op round trips took {sw.ElapsedMilliseconds} ms; a 200 ms coalescing delay was applied to single-item drains");
    }

    [Fact]
    public async Task DefaultOptionsDoNotCoalesce()
    {
        Assert.Equal(0, GrpcBatchOptions.Default.CoalescingDelayMs);
    }

    [Fact]
    public async Task ConcurrentQueriesEachGetTheirOwnResponse()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 2 }, id => new FakeTransport(id));

        // 100 concurrent queries; each echoes its own sql back. Correct demux means every task sees exactly
        // its own marker, never another op's — the core request_id correlation guarantee.
        BatchQueryResult[] results = await Task.WhenAll(
            Enumerable.Range(0, 100).Select(i => batcher.EnqueueQueryAsync(new SqlRequest { Sql = $"q{i}" }, slotIndex: null, default)));

        for (int i = 0; i < results.Length; i++)
            Assert.Equal($"q{i}", results[i].Rows[0].Values[0].StringValue);
    }

    [Fact]
    public async Task FaultedStreamReconnectsLazilyOnNextOp()
    {
        int factoryCalls = 0;
        FakeTransport? current = null;
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 },
            id => { Interlocked.Increment(ref factoryCalls); return current = new FakeTransport(id); });

        await batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "u" }, slotIndex: null, default);
        Assert.Equal(1, factoryCalls);

        current!.Fault(new IOException("stream reset"));

        // The batcher must not rebuild the transport on its own — an idle client against a dead
        // server would otherwise spin through connect attempts at full speed.
        await Task.Delay(200);
        Assert.Equal(1, factoryCalls);

        // An op that races the teardown may fault (callers see it and replay, per the contract);
        // a replay reconnects the slot and succeeds.
        BatchNonQueryResult? result = null;
        for (int attempt = 0; attempt < 50 && result is null; attempt++)
        {
            try { result = await batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "u" }, slotIndex: null, default); }
            catch (IOException) { await Task.Delay(20); }
        }

        Assert.NotNull(result);
        Assert.Equal(3, result.AffectedRows);
        Assert.Equal(2, factoryCalls);
    }

    /// <summary>An in-process <see cref="IBatchTransport"/> that answers each request deterministically by
    /// kind, echoing the request's SQL back for QUERY so correlation can be asserted under concurrency.
    /// <see cref="Fault"/> kills the stream the way a dropped connection would, for reconnect tests.</summary>
    private sealed class FakeTransport(long id) : IBatchTransport
    {
        private readonly Channel<BatchExecuteResponse> channel = Channel.CreateUnbounded<BatchExecuteResponse>();
        private Exception? fault;

        public long Id { get; } = id;

        public void Fault(Exception ex)
        {
            fault = ex;
            channel.Writer.TryComplete(ex);
        }

        public Task SendAsync(BatchExecuteRequest request, CancellationToken cancellationToken)
        {
            if (fault is not null)
                return Task.FromException(fault);
            foreach (BatchExecuteResponse response in Respond(request))
                channel.Writer.TryWrite(response);
            return Task.CompletedTask;
        }

        public IAsyncEnumerable<BatchExecuteResponse> ReadAllAsync(CancellationToken cancellationToken)
            => channel.Reader.ReadAllAsync(cancellationToken);

        public ValueTask DisposeAsync()
        {
            channel.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }

        private static IEnumerable<BatchExecuteResponse> Respond(BatchExecuteRequest request)
        {
            int id = request.RequestId;

            if (request.Request?.Sql == "boom")
            {
                yield return new BatchExecuteResponse { RequestId = id, Error = new BatchError { Code = "CADB0502", Message = "conflict" } };
                yield break;
            }

            switch (request.Kind)
            {
                case BatchStatementKind.Query:
                    ResultSchema schema = new();
                    schema.Columns.Add(new ColumnSchema { Name = "echo", Type = Grpc.ColumnType.String });
                    yield return new BatchExecuteResponse { RequestId = id, Schema = schema };

                    ResultRow row = new();
                    row.Values.Add(new Value { StringValue = request.Request?.Sql ?? "" });
                    yield return new BatchExecuteResponse { RequestId = id, Row = row };

                    yield return new BatchExecuteResponse
                    {
                        RequestId = id,
                        QueryComplete = new QueryComplete { Total = 1, CausalTokenN = 7, CausalTokenL = 5, CausalTokenC = 6 },
                    };
                    break;

                case BatchStatementKind.NonQuery:
                    yield return new BatchExecuteResponse
                    {
                        RequestId = id,
                        NonQuery = new NonQueryReply
                        {
                            AffectedRows = 3, CausalTokenN = 7, CausalTokenL = 5, CausalTokenC = 6,
                            Warning = request.Request?.Sql == "warn" ? "copy inserted no rows" : "",
                        },
                    };
                    break;

                case BatchStatementKind.Start:
                    yield return new BatchExecuteResponse { RequestId = id, StartReply = new TxnHandle { TxnIdPt = 111, TxnIdCounter = 222 } };
                    break;

                case BatchStatementKind.Commit:
                    yield return new BatchExecuteResponse { RequestId = id, CommitReply = new CommitReply { CausalTokenN = 1, CausalTokenL = 9, CausalTokenC = 1, CommitTimestampN = 2, CommitTimestampL = 8, CommitTimestampC = 3 } };
                    break;

                case BatchStatementKind.Rollback:
                    yield return new BatchExecuteResponse { RequestId = id, RollbackReply = new RollbackReply() };
                    break;
            }
        }
    }
}
