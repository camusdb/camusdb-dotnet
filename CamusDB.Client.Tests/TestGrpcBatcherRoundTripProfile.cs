/**
 * This file is part of CamusDB
 *
 * Offline coverage for the round-trip profile of the gRPC batcher: the stages it records for an
 * operation, that a pipeline's operations are recorded without a resume stage, that a failed operation
 * records nothing, and that nothing is recorded while no listener enabled the profile's meter. Driven by
 * a fake IBatchTransport that answers after a delay, so the exchange stage has a known lower bound.
 */

using System.Diagnostics.Metrics;
using System.Threading.Channels;
using CamusDB.Client.Transport.Batching;
using CamusDB.Grpc;

namespace CamusDB.Client.Tests;

/// <summary>The profile's meter is process-wide, so a listener here would also collect the operations of
/// the batcher tests that run beside it. This collection runs alone.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class RoundTripProfileCollection
{
    public const string Name = "RoundTripProfile";
}

[Collection(RoundTripProfileCollection.Name)]
public class TestGrpcBatcherRoundTripProfile
{
    private const int AnswerDelayMs = 20;

    private sealed record Measurement(string Instrument, double Value, string? Kind, string? Stage);

    private static (MeterListener Listener, List<Measurement> Captured) StartListener()
    {
        List<Measurement> captured = [];
        MeterListener listener = new();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == CamusTelemetry.RoundTripMeterName)
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((inst, value, tags, _) =>
        {
            lock (captured) captured.Add(new Measurement(inst.Name, value, Tag(tags, "camusdb.round_trip.kind"), Tag(tags, "camusdb.round_trip.stage")));
        });
        listener.SetMeasurementEventCallback<double>((inst, value, tags, _) =>
        {
            lock (captured) captured.Add(new Measurement(inst.Name, value, Tag(tags, "camusdb.round_trip.kind"), Tag(tags, "camusdb.round_trip.stage")));
        });
        listener.Start();
        return (listener, captured);
    }

    private static string? Tag(ReadOnlySpan<KeyValuePair<string, object?>> tags, string name)
    {
        foreach (KeyValuePair<string, object?> tag in tags)
        {
            if (tag.Key == name)
                return tag.Value?.ToString();
        }

        return null;
    }

    private static List<Measurement> Snapshot(List<Measurement> captured)
    {
        lock (captured) return [.. captured];
    }

    private static double Ops(List<Measurement> captured, string kind)
        => Snapshot(captured).Where(m => m.Instrument == "camusdb.client.round_trip.ops" && m.Kind == kind).Sum(m => m.Value);

    private static List<double> Times(List<Measurement> captured, string kind, string stage)
        => Snapshot(captured)
            .Where(m => m.Instrument == "camusdb.client.round_trip.time" && m.Kind == kind && m.Stage == stage)
            .Select(m => m.Value)
            .ToList();

    [Fact]
    public async Task AnAnsweredOperationRecordsItsStages()
    {
        (MeterListener listener, List<Measurement> captured) = StartListener();
        using (listener)
        {
            await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new DelayedTransport(id));

            await batcher.EnqueueQueryAsync(new SqlRequest { Sql = "q" }, slotIndex: null, default);
            await batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "u" }, slotIndex: null, default);

            Assert.Equal(1, Ops(captured, "query"));
            Assert.Equal(1, Ops(captured, "non_query"));

            foreach (string kind in new[] { "query", "non_query" })
            {
                Assert.Single(Times(captured, kind, "queue"));
                Assert.Single(Times(captured, kind, "resume"));
                Assert.Single(Times(captured, kind, "send"));

                double exchange = Assert.Single(Times(captured, kind, "exchange"));
                Assert.True(exchange >= AnswerDelayMs - 5, $"the exchange of the {kind} took {exchange} ms, less than the transport's delay");
            }
        }
    }

    [Fact]
    public async Task APipelineOperationIsRecordedWithoutAResumeStage()
    {
        (MeterListener listener, List<Measurement> captured) = StartListener();
        using (listener)
        {
            await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new DelayedTransport(id));

            Task<object?>[] tasks = batcher.EnqueuePipeline(
                [
                    new PipelineOp(BatchStatementKind.NonQuery, new SqlRequest { Sql = "u1" }, null),
                    new PipelineOp(BatchStatementKind.NonQuery, new SqlRequest { Sql = "u2" }, null),
                ],
                batcher.ReserveSlot(), default);
            await Task.WhenAll(tasks);

            Assert.Equal(2, Ops(captured, "non_query"));
            Assert.Equal(2, Times(captured, "non_query", "exchange").Count);
            Assert.Empty(Times(captured, "non_query", "resume"));
        }
    }

    [Fact]
    public async Task AFailedOperationRecordsNoRoundTrip()
    {
        (MeterListener listener, List<Measurement> captured) = StartListener();
        using (listener)
        {
            await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new DelayedTransport(id));

            await Assert.ThrowsAsync<CamusException>(
                () => batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "boom" }, slotIndex: null, default));

            Assert.Equal(0, Ops(captured, "non_query"));
            Assert.Empty(Times(captured, "non_query", "exchange"));
        }
    }

    [Fact]
    public async Task NothingIsRecordedWhileTheProfileIsOff()
    {
        await using GrpcBatcher batcher = new(new GrpcBatchOptions { ChannelPoolSize = 1 }, id => new DelayedTransport(id));

        // Enqueued before the listener starts, answered after: an operation is profiled from its first
        // stamp or not at all.
        Task<BatchNonQueryResult> inFlight = batcher.EnqueueNonQueryAsync(new SqlRequest { Sql = "u" }, slotIndex: null, default);

        (MeterListener listener, List<Measurement> captured) = StartListener();
        using (listener)
        {
            await inFlight;

            Assert.Equal(0, Ops(captured, "non_query"));
            Assert.Empty(Times(captured, "non_query", "exchange"));
        }
    }

    /// <summary>Answers every request <see cref="AnswerDelayMs"/> after it was written.</summary>
    private sealed class DelayedTransport(long id) : IBatchTransport
    {
        private readonly Channel<BatchExecuteResponse> channel = Channel.CreateUnbounded<BatchExecuteResponse>();

        public long Id { get; } = id;

        public Task SendAsync(BatchExecuteRequest request, CancellationToken cancellationToken)
        {
            _ = AnswerLaterAsync(request);
            return Task.CompletedTask;
        }

        private async Task AnswerLaterAsync(BatchExecuteRequest request)
        {
            await Task.Delay(AnswerDelayMs);

            if (request.Kind == BatchStatementKind.Frame)
            {
                foreach (BatchExecuteRequest item in request.Items)
                    Answer(item);
            }
            else
            {
                Answer(request);
            }
        }

        private void Answer(BatchExecuteRequest request)
        {
            int requestId = request.RequestId;

            if (request.Request?.Sql == "boom")
            {
                channel.Writer.TryWrite(new BatchExecuteResponse { RequestId = requestId, Error = new BatchError { Code = "CADB0502", Message = "conflict" } });
                return;
            }

            if (request.Kind == BatchStatementKind.Query)
            {
                channel.Writer.TryWrite(new BatchExecuteResponse { RequestId = requestId, Schema = new ResultSchema() });
                channel.Writer.TryWrite(new BatchExecuteResponse { RequestId = requestId, QueryComplete = new QueryComplete() });
                return;
            }

            channel.Writer.TryWrite(new BatchExecuteResponse { RequestId = requestId, NonQuery = new NonQueryReply { AffectedRows = 1 } });
        }

        public IAsyncEnumerable<BatchExecuteResponse> ReadAllAsync(CancellationToken cancellationToken)
            => channel.Reader.ReadAllAsync(cancellationToken);

        public ValueTask DisposeAsync()
        {
            channel.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }
}
