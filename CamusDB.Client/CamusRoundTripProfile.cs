/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using System.Diagnostics.Metrics;
using CamusDB.Grpc;

namespace CamusDB.Client;

/// <summary>
/// Opt-in wall-clock profile of one operation's round trip on the batched gRPC transport, split into
/// the parts the driver can see. It answers where the time of a statement goes between the caller
/// and the server: a sampled CPU trace cannot, because most of that time is a wait.
///
/// <para>The profile has its own meter, <see cref="CamusTelemetry.RoundTripMeterName"/>, apart from
/// the driver's metrics, because it records several measurements for every operation. It is off
/// until a listener enables that meter, and while it is off the batcher reads no timestamp.</para>
///
/// <para>Output: <c>camusdb.client.round_trip.ops</c> counts profiled operations by
/// <c>camusdb.round_trip.kind</c> (a query inside a transaction is <c>query_txn</c>, apart from the
/// autocommit <c>query</c>, because the server runs the two on different paths), and <c>camusdb.client.round_trip.time</c> (ms) adds their time by
/// kind and by <c>camusdb.round_trip.stage</c>. A stage's mean is its time divided by the operation
/// count of the kind. The stages of one operation, in order:</para>
/// <list type="bullet">
///   <item><description><c>queue</c>: from the caller handing the operation to the batcher to the start
///   of the stream write that carries it.</description></item>
///   <item><description><c>exchange</c>: from the start of that write to the reader of the stream
///   receiving the operation's last response message. It contains the write, both directions of the
///   connection and the server's work.</description></item>
///   <item><description><c>resume</c>: from that message to the caller's continuation running. An
///   operation of a pipeline has no such stage, because its caller awaits it elsewhere.</description></item>
/// </list>
/// <para><c>send</c> is the stream write alone, which lies inside <c>exchange</c>. It is recorded by
/// the writer when the write returns, so its count can differ from the operation count by the
/// operations in flight.</para>
/// </summary>
internal static class CamusRoundTripProfile
{
    internal static class Stages
    {
        public const string Queue = "queue";
        public const string Exchange = "exchange";
        public const string Send = "send";
        public const string Resume = "resume";
    }

    private static readonly Meter Meter = new(CamusTelemetry.RoundTripMeterName);

    private static readonly Counter<long> Ops = Meter.CreateCounter<long>(
        "camusdb.client.round_trip.ops",
        unit: "{operation}",
        description: "Operations profiled on the batched gRPC transport, by kind.");

    private static readonly Counter<double> Time = Meter.CreateCounter<double>(
        "camusdb.client.round_trip.time",
        unit: "ms",
        description: "Round-trip time of profiled operations, by kind and stage.");

    private static readonly double MsPerTick = 1000.0 / Stopwatch.Frequency;

    /// <summary>True while a listener collects the profile.</summary>
    internal static bool Enabled => Time.Enabled;

    /// <summary>A timestamp for a stamp, or 0 while the profile is off. An operation whose first stamp
    /// is 0 is not profiled, whatever happens to the switch while it is in flight.</summary>
    internal static long Now() => Time.Enabled ? Stopwatch.GetTimestamp() : 0;

    /// <summary>
    /// Records one answered operation. <paramref name="resumedAt"/> is 0 for an operation whose caller
    /// the batcher does not resume itself.
    /// </summary>
    internal static void Record(
        BatchStatementKind kind, bool inTransaction, long enqueuedAt, long sendStartAt, long answeredAt, long resumedAt)
    {
        // An operation that was never written, or was answered by a fault raised here, has no round trip.
        if (enqueuedAt == 0 || sendStartAt == 0 || answeredAt == 0)
            return;

        string kindName = KindName(kind, inTransaction);

        Ops.Add(1, new TagList { { "camusdb.round_trip.kind", kindName } });
        Add(kindName, Stages.Queue, sendStartAt - enqueuedAt);
        Add(kindName, Stages.Exchange, answeredAt - sendStartAt);
        if (resumedAt != 0)
            Add(kindName, Stages.Resume, resumedAt - answeredAt);
    }

    /// <summary>Records the stream write that carried one operation.</summary>
    internal static void RecordSend(BatchStatementKind kind, bool inTransaction, long sendStartAt, long sendEndAt)
    {
        if (sendStartAt == 0)
            return;

        Add(KindName(kind, inTransaction), Stages.Send, sendEndAt - sendStartAt);
    }

    private static void Add(string kindName, string stage, long ticks)
        => Time.Add(ticks * MsPerTick, new TagList
        {
            { "camusdb.round_trip.kind", kindName },
            { "camusdb.round_trip.stage", stage },
        });

    private static string KindName(BatchStatementKind kind, bool inTransaction) => kind switch
    {
        BatchStatementKind.Query => inTransaction ? "query_txn" : "query",
        BatchStatementKind.Start => "start",
        BatchStatementKind.Commit => "commit",
        BatchStatementKind.CommitIfOk => "commit",
        BatchStatementKind.Rollback => "rollback",
        BatchStatementKind.Prepare => "prepare",
        BatchStatementKind.Close => "close",
        _ => "non_query",
    };
}
