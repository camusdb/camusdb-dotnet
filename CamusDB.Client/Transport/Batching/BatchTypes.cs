
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Grpc;

namespace CamusDB.Client.Transport.Batching;

/// <summary>
/// The kind of a batched op, so the demultiplexer knows how many response messages to expect for a
/// <c>request_id</c> (a QUERY streams schema + rows + a terminator; everything else is one terminal).
/// </summary>
internal enum BatchOpKind
{
    Query,
    NonQuery,
    Start,
    Commit,
    Rollback,
}

/// <summary>
/// A Hybrid Logical Clock timestamp threaded through a session/connection for read-your-writes. All three
/// components travel together — dropping <see cref="N"/> makes the token a lossy copy (protocol doc §4.2).
/// </summary>
internal readonly struct BatchCausalToken(int n, long l, long c)
{
    public int N { get; } = n;

    public long L { get; } = l;

    public long C { get; } = c;

    public bool IsEmpty => N == 0 && L == 0 && C == 0;
}

/// <summary>
/// Result of a batched COMMIT or COMMIT_IF_OK: the causal token, and the commit timestamp of the
/// transaction. The commit timestamp is null when the transaction wrote nothing, and when the server
/// is older than the field.
/// </summary>
internal sealed class BatchCommitResult(BatchCausalToken token, CamusHlcTimestamp? commitTimestamp)
{
    public BatchCausalToken Token { get; } = token;

    public CamusHlcTimestamp? CommitTimestamp { get; } = commitTimestamp;

    public static BatchCommitResult FromReply(CommitReply reply) => new(
        new BatchCausalToken(reply.CausalTokenN, reply.CausalTokenL, reply.CausalTokenC),
        CamusHlcTimestamp.FromWire(reply.CommitTimestampN, reply.CommitTimestampL, reply.CommitTimestampC));
}

/// <summary>Materialized result of a batched QUERY: the output-column schema, the positional rows, and the
/// trailing causal token. Rows align to <see cref="Schema"/> by position.</summary>
internal sealed class BatchQueryResult(
    ResultSchema schema,
    IReadOnlyList<ResultRow> rows,
    BatchCausalToken token,
    CacheMetadata? cacheMetadata,
    RoutingAdvice? routing = null)
{
    public ResultSchema Schema { get; } = schema;

    public IReadOnlyList<ResultRow> Rows { get; } = rows;

    public BatchCausalToken Token { get; } = token;

    /// <summary>
    /// Cache verdict carried by the QUERY terminator, or <see langword="null"/> when the statement
    /// carried no <c>{cache=…}</c> hint and so never entered the cache path. A hinted statement that
    /// was bypassed still reports a value (with a bypass reason), so null means "not hinted".
    /// </summary>
    public CacheMetadata? CacheMetadata { get; } = cacheMetadata;

    /// <summary>Routing advice carried by the QUERY terminator, or <see langword="null"/> — the
    /// server emits it only for a request that negotiated (<c>routing_accept_version = 1</c>).</summary>
    public RoutingAdvice? Routing { get; } = routing;
}

/// <summary>Result of a batched NON_QUERY: affected-row count plus the trailing causal token.</summary>
internal sealed class BatchNonQueryResult(
    int affectedRows,
    BatchCausalToken token,
    RoutingAdvice? routing = null,
    ResultSchema? returningSchema = null,
    IReadOnlyList<ResultRow>? returningRows = null,
    string? warning = null)
{
    public int AffectedRows { get; } = affectedRows;

    /// <summary>The <c>warning</c> of the reply, or null when the server sent none. See
    /// <see cref="NonQueryTransportResult.Warning"/>.</summary>
    public string? Warning { get; } = warning;

    public BatchCausalToken Token { get; } = token;

    /// <inheritdoc cref="BatchQueryResult.Routing"/>
    public RoutingAdvice? Routing { get; } = routing;

    /// <summary>The output columns of a write with a RETURNING list, or <see langword="null"/> for a
    /// statement without RETURNING and for a request that set <c>discard_returning_rows</c>.</summary>
    public ResultSchema? ReturningSchema { get; } = returningSchema;

    /// <summary>The RETURNING rows, aligned to <see cref="ReturningSchema"/>. Empty when the schema is null.</summary>
    public IReadOnlyList<ResultRow> ReturningRows { get; } = returningRows ?? [];
}

/// <summary>One op of a pipeline handed to <see cref="GrpcBatcher.EnqueuePipeline"/>, before the batcher
/// assigns it a request id. <paramref name="ExpectedTransportId"/> is the stream a prepared execution's
/// handle lives on, as for a lone op.</summary>
internal readonly record struct PipelineOp(BatchStatementKind Kind, SqlRequest Request, long? ExpectedTransportId = null);

/// <summary>
/// Raised on every op of a pipeline that the batcher refused to write as one frame — because the stream's
/// server announced a contract version below <see cref="BatchFrames.PipelineVersion"/>, frames are off,
/// or the pipeline does not fit one frame — before any of it was written. Nothing ran, so the caller can
/// run the same ops one exchange at a time, which is exactly what the pipeline replaces.
/// </summary>
internal sealed class PipelineUnsupportedException(string reason)
    : InvalidOperationException("The pipeline cannot be written as one frame on this stream: " + reason)
{
    public string Reason { get; } = reason;
}

/// <summary>
/// Tunables for the batcher, modeled on the server's <c>CamusDB.Grpc.Client</c> (itself modeled on
/// Kahuna). <see cref="ChannelPoolSize"/> bounds how many long-lived <c>BatchExecute</c> streams exist
/// per endpoint — not how many transactions can be in flight (many transactions hash onto the same
/// streams and interleave). It does bound how many statements run on the node at once, because the
/// server admits at most <c>grpc_batch_max_in_flight</c> operations per stream. Coalescing trades a tiny
/// latency delay for fewer, larger writes when a burst of ops arrives together.
/// </summary>
internal sealed class GrpcBatchOptions
{
    /// <summary>The defaults, as the source of the fallbacks used when a connection string omits a knob.</summary>
    public static GrpcBatchOptions Default { get; } = new();

    /// <summary>Number of long-lived <c>BatchExecute</c> streams multiplexed per endpoint. Default 8.
    /// The server runs at most <c>grpc_batch_max_in_flight</c> (default 64) operations per stream at once,
    /// so the stream count — not the number of <c>CamusConnection</c> objects, which all share these
    /// streams — caps what one process has running on a node. Measured on a 3-node cluster with 256
    /// closed-loop workers (half point reads, half two-row transfers): the former default of 2 made every
    /// statement wait about 1 ms for an execution slot on the server, and read p50 was 2.9 ms; 8 streams
    /// gave read p50 1.7 ms and 3.8% more throughput; 32 streams gave no more than 8.</summary>
    public int ChannelPoolSize { get; init; } = 8;

    /// <summary>When a pump drain produces at least two but fewer than this many ops, wait
    /// <see cref="CoalescingDelayMs"/> to let more accumulate before the next drain. A threshold of 1 (or a
    /// zero delay) disables it. A single-op drain never waits: that is one caller in request/response
    /// lockstep, and a pause there is pure latency.</summary>
    public int CoalescingThreshold { get; init; } = 10;

    /// <summary>Coalescing delay in milliseconds. Default 0 (off): measured against a real cluster, before
    /// request frames existed, the former 2 ms default cost every statement ~3.5 ms and a 128-worker bank
    /// workload 12% of its throughput while the server formed larger batches on its own. Frames already
    /// pack the ops that are waiting together without any pause; a delay only makes those frames fuller.
    /// Set 1-2 for clients that fire genuine bursts from many concurrent callers on one connection.</summary>
    public int CoalescingDelayMs { get; init; } = 0;

    /// <summary>
    /// How long a stream that was rotated out is kept open for the transactions that began on it. A
    /// transaction cannot change streams, so a retired stream stays until its last one ends; this bounds
    /// the wait, because a transaction whose caller abandoned it never ends by itself, and closing its
    /// stream is what makes the server roll it back and release its locks. Longer than any transaction
    /// that is still making progress should need.
    /// </summary>
    public int StreamDrainTimeoutMs { get; init; } = 300_000;

    /// <summary>
    /// Whether ops that are waiting together are written as one stream message (a frame) to a server that
    /// announced it reads them. Default on. A frame never waits for more ops, a lone op is written as the
    /// plain single message, and a server that made no announcement never receives one — so off is only
    /// for A/B measurements and as a kill switch.
    /// </summary>
    public bool RequestFrames { get; init; } = true;
}
