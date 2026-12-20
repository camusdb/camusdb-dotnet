
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Globalization;
using System.Net.Http;
using CamusDB.Client.Auth;
using CamusDB.Client.Transport.Batching;
using CamusDB.Grpc;
using Grpc.Core;
using Grpc.Net.Client;

namespace CamusDB.Client.Transport;

/// <summary>
/// The gRPC transport — talks the <c>CamusSql</c> service (see <c>docs/grpc-client-protocol.md</c>). The
/// data plane (queries, non-queries, and the transaction lifecycle) is multiplexed over a small pool of
/// long-lived <c>BatchExecute</c> duplex streams by a <see cref="GrpcBatcher"/> per endpoint, so
/// concurrent operations coalesce onto shared streams instead of each paying a unary round-trip. DDL and
/// Ping stay on the unary RPCs (DDL is not batchable per the protocol). Values cross the wire via
/// <see cref="GrpcValueCodec"/>; the causal token is threaded forward for read-your-writes.
///
/// <para>Autocommit ops round-robin across the pool; a transaction reserves one stream slot at BEGIN and
/// pins its START/statements/COMMIT to it (via <see cref="TransportSqlRequest.StreamSlot"/> /
/// <see cref="StartTransactionResult.StreamSlot"/>) so the server's per-stream ordering chain sees them
/// together.</para>
///
/// <para>The <c>CamusSql</c>/<c>CamusRows</c> proto has no dedicated database-admin RPCs, so the admin
/// operations are expressed as SQL over the unary <c>ExecuteDdl</c> / the batched query path — exactly as
/// the server's own gRPC client does.</para>
///
/// <para>Authentication rides in the <c>authorization</c> request metadata, exactly as the REST transport
/// puts it in the HTTP header. Unary calls (DDL, Ping) attach it per call; a long-lived
/// <c>BatchExecute</c> stream can only attach it once, when the stream opens, because gRPC metadata
/// belongs to the call and not to a message. Every batched entry point therefore awaits the token
/// before touching the batcher, so a stream is never opened — or rebuilt after a fault — with a token the
/// provider has not minted yet.</para>
///
/// <para><b>A stream does not rely on outliving its token.</b> The server authenticates the stream from
/// that opening token and re-derives its authorization per operation. A current server lets a stream
/// continue past its token's ordinary expiry and ends it — with <c>UNAUTHENTICATED</c> — only when the
/// session is logged out or revoked, the password changes, or the account is dropped. A server that
/// re-checks the opening token itself ends every stream at that token's expiry instead. The driver is
/// correct against both: when the provider renews the token, the batcher rotates each stream onto the
/// new one (see <see cref="GrpcBatcher"/>), well inside the old token's lifetime, so no stream is still
/// carrying a token by the time it expires.</para>
///
/// <para>It is also the <see cref="ICamusLoginClient"/> for gRPC connections, exchanging credentials over
/// the <c>CamusAuth</c> service on the same channel as everything else — so a gRPC deployment never has
/// to expose the HTTP port merely to obtain a token. Those two RPCs deliberately do not consult the token
/// provider (Login has no token yet, Logout is handed the one to revoke), which is what keeps the
/// provider from re-entering itself while it holds its login gate.</para>
/// </summary>
internal sealed class GrpcTransport(
    CamusEndpointPool endpoints,
    CamusTokenProvider auth,
    GrpcBatchOptions? batchOptions = null,
    Func<long, IBatchTransport>? batchStreams = null)
    : ICamusTransport, ICamusLoginClient, IDisposable
{
    // Test seam: opens the BatchExecute streams of the batcher in place of real gRPC calls. Null opens
    // real ones.
    private readonly Func<long, IBatchTransport>? batchStreams = batchStreams;

    // Per-transport rather than static: the stream pool and coalescing window are tuned from the
    // connection string, so two connection strings against different deployments size them independently.
    private readonly GrpcBatchOptions batchOptions = batchOptions ?? GrpcBatchOptions.Default;

    // The deployment's endpoint pool, so a connect-level failure sets the endpoint aside for every
    // caller sharing this transport — the REST transport has always done this; gRPC did not.
    private readonly CamusEndpointPool endpoints = endpoints;

    private readonly ConcurrentDictionary<string, ChannelEntry> channels = new(StringComparer.OrdinalIgnoreCase);

    // Latest causal token observed on this transport (HLC N, L, C). Threaded into every request so the
    // server can order this session's operations for read-your-writes. Held as one immutable object so
    // the per-request read is a lock-free volatile load; writers advance it by CAS.
    private sealed record CausalToken(int N, long L, long C);

    private static readonly CausalToken EmptyToken = new(0, 0, 0);

    private CausalToken causalToken = EmptyToken;

    public CamusProtocol Protocol => CamusProtocol.Grpc;

    private sealed class ChannelEntry(
        GrpcChannel channel,
        CamusSql.CamusSqlClient client,
        Func<global::Grpc.Core.Metadata?> headers,
        Func<object?> credentialStamp,
        GrpcBatchOptions batchOptions,
        Func<long, IBatchTransport>? batchStreams)
    {
        public GrpcChannel Channel { get; } = channel;
        public CamusSql.CamusSqlClient Client { get; } = client;
        public CamusAuth.CamusAuthClient AuthClient { get; } = new(channel);

        /// <summary>The typed row-level service, for the row insert. Same channel, same metadata.</summary>
        public CamusRows.CamusRowsClient RowsClient { get; } = new(channel);

        // Lazy because the batcher eagerly opens its whole pool of BatchExecute streams: a caller that
        // only logs in, pings, or runs DDL never needs them, and — since a stream carries the token it
        // was opened with — opening them before the first login would open them unauthenticated.
        private readonly Lazy<GrpcBatcher> batcher = new(
            () => new GrpcBatcher(
                batchOptions,
                batchStreams ?? (id => new GrpcBatchTransport(id, client, headers(), acceptResponseFrames: batchOptions.RequestFrames)),
                credentialStamp),
            LazyThreadSafetyMode.ExecutionAndPublication);

        // The batcher rebuilds a faulted stream on its own, so the factory reads the current token on
        // every call rather than closing over one — a stream re-opened after a token refresh carries the
        // new token. The stamp is the same token, handed over separately so the batcher can tell that a
        // live stream was opened under one that has since been replaced, and rotate it.
        public GrpcBatcher Batcher => batcher.Value;

        public GrpcBatcher? BatcherIfCreated => batcher.IsValueCreated ? batcher.Value : null;
    }

    private ChannelEntry GetEntry(string endpoint)
        => channels.GetOrAdd(endpoint, ep =>
        {
            GrpcChannel channel = CreateChannel(ep);
            return new ChannelEntry(
                channel, new CamusSql.CamusSqlClient(channel), CurrentCallHeaders, () => auth.CurrentToken, this.batchOptions,
                this.batchStreams);
        });

    private CamusSql.CamusSqlClient GetClient(string endpoint) => GetEntry(endpoint).Client;

    private CamusRows.CamusRowsClient GetRowsClient(string endpoint) => GetEntry(endpoint).RowsClient;

    private GrpcBatcher GetBatcher(string endpoint) => GetEntry(endpoint).Batcher;

    /// <summary>
    /// A channel tuned for long-lived batch streams: keep-alive pings so an idle stream is not dropped,
    /// and multiple HTTP/2 connections so the stream pool isn't funneled through one connection's stream
    /// limit.
    ///
    /// <para><b>Connection rotation.</b> A pooled connection is retired after
    /// <see cref="ConnectionLifetime"/>, and one that has gone idle after
    /// <see cref="ConnectionIdleTimeout"/>. The idle timeout used to be infinite, which meant a TLS connection
    /// established once was reused for the life of the process: a certificate revoked, rotated or
    /// expired mid-life was never noticed, and a DNS change never took effect. Retiring a connection
    /// does not disturb the streams on it — .NET stops routing new calls to it and closes it once its
    /// streams end, and the batcher rebuilds a stream when it does.</para>
    ///
    /// <para>Plaintext HTTP/2 (h2c) on an <c>http://</c> endpoint works without any process-wide switch:
    /// the gRPC client asks for HTTP/2 exactly, which is what tells the handler to speak h2c on a
    /// cleartext connection. This type used to set
    /// <c>AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport")</c> in a
    /// static constructor, which flipped that guardrail for every other HTTP/2 client in the host
    /// process — none of which asked for it.</para>
    /// </summary>
    private static GrpcChannel CreateChannel(string endpoint)
    {
        SocketsHttpHandler handler = new()
        {
            ConnectTimeout = TimeSpan.FromSeconds(10),
            PooledConnectionLifetime = ConnectionLifetime,
            PooledConnectionIdleTimeout = ConnectionIdleTimeout,
            KeepAlivePingDelay = TimeSpan.FromSeconds(30),
            KeepAlivePingTimeout = TimeSpan.FromSeconds(10),
            EnableMultipleHttp2Connections = true,
        };

        return GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions { HttpHandler = handler });
    }

    /// <summary>How long one pooled connection is used before a new call opens a fresh one. Long enough
    /// that connection setup stays rare, short enough that a certificate or DNS change is picked up.</summary>
    private static readonly TimeSpan ConnectionLifetime = TimeSpan.FromMinutes(30);

    /// <summary>How long a connection with no streams on it is kept.</summary>
    private static readonly TimeSpan ConnectionIdleTimeout = TimeSpan.FromMinutes(10);

    // ─── Transactions ─────────────────────────────────────────────────────────

    public async Task<StartTransactionResult> StartTransactionAsync(
        string endpoint, string database, CamusTransactionOptions options, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await EnsureTokenAsync(cancellationToken).ConfigureAwait(false);

        GrpcBatcher batcher = GetBatcher(endpoint);
        int slot = batcher.ReserveSlot();

        // START reuses SqlRequest.database + isolation/mode/locking; the sql field is ignored.
        SqlRequest wire = new()
        {
            Database = database,
            IsolationLevel = ToGrpcIsolation(options.IsolationLevel),
            TransactionMode = ToGrpcMode(options.Mode),
            Locking = ToGrpcLocking(options.Locking),
        };

        (CancellationToken token, CancellationTokenSource? cts) = WithTimeout(timeoutSeconds, cancellationToken);
        try
        {
            TxnHandle handle = await batcher.EnqueueStartAsync(wire, slot, token).ConfigureAwait(false);
            ObserveToken(handle.CausalTokenN, handle.CausalTokenL, handle.CausalTokenC);
            return new StartTransactionResult(handle.TxnIdPt, handle.TxnIdCounter, slot);
        }
        catch (RpcException ex)
        {
            throw Translate(endpoint, ex);
        }
        finally
        {
            cts?.Dispose();
        }
    }

    public async Task<CamusHlcTimestamp?> FinalizeTransactionAsync(
        bool commit, string endpoint, string database, long txnIdPT, uint txnIdCounter, int? streamSlot, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await EnsureTokenAsync(cancellationToken).ConfigureAwait(false);

        GrpcBatcher batcher = GetBatcher(endpoint);
        int slot = streamSlot ?? batcher.ReserveSlot();

        SqlRequest wire = new() { Database = database, TxnHandle = BuildHandle(txnIdPT, txnIdCounter) };

        (CancellationToken token, CancellationTokenSource? cts) = WithTimeout(timeoutSeconds, cancellationToken);
        try
        {
            if (commit)
            {
                BatchCommitResult reply = await batcher.EnqueueCommitAsync(wire, slot, token).ConfigureAwait(false);
                ObserveToken(reply.Token);
                return reply.CommitTimestamp;
            }

            await batcher.EnqueueRollbackAsync(wire, slot, token).ConfigureAwait(false);
            return null;
        }
        catch (OperationCanceledException ex) when (token.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            // Our own deadline, not the caller's cancellation. The batcher keeps the transaction on its
            // stream, so the caller's retry on the same handle finds it.
            throw FinalizeTimeout.Create(commit, endpoint, timeoutSeconds, ex);
        }
        catch (RpcException ex)
        {
            throw Translate(endpoint, ex);
        }
        finally
        {
            cts?.Dispose();
        }
    }

    // ─── Data plane (batched) ───────────────────────────────────────────────────

    public async Task<QueryTransportResult> ExecuteQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
    {
        await EnsureTokenAsync(cancellationToken).ConfigureAwait(false);

        (CancellationToken token, CancellationTokenSource? cts) = WithTimeout(request.TimeoutSeconds, cancellationToken);
        try
        {
            BatchQueryResult result = await ExecuteBatchedAsync(
                request,
                static (batcher, wire, slot, transportId, ct) => batcher.EnqueueQueryAsync(wire, slot, ct, transportId),
                token).ConfigureAwait(false);

            ObserveToken(result.Token);

            // The cache verdict rides the QUERY terminator (it is known only once the server has drained
            // the cursor) and is absent for an unhinted statement, which maps to null metadata just as on REST.
            return new QueryTransportResult(
                BuildResultSet(result.Schema, result.Rows),
                CamusCacheMetadata.FromProto(result.CacheMetadata),
                CamusRoutingAdvice.FromProto(result.Routing));
        }
        catch (RpcException ex)
        {
            throw Translate(request.Endpoint, ex);
        }
        finally
        {
            cts?.Dispose();
        }
    }

    /// <summary>
    /// Streams a query over the server-streaming <c>ExecuteQuery</c> RPC on a call of its own, not
    /// through the batcher: a <c>BatchExecute</c> stream completes an operation only once every row has
    /// arrived, so a streamed read through it held the whole result in memory. See
    /// <see cref="GrpcStreamRowSource"/>.
    ///
    /// <para>Always sent inline. A prepared handle is scoped to the <c>BatchExecute</c> stream that
    /// registered it, and the unary RPCs refuse one. The parse it saves is small next to a result large
    /// enough to stream.</para>
    ///
    /// <para>Inside a transaction the call carries the handle, as <see cref="InsertAsync"/> does. The
    /// statement order is kept by the caller, who reads a result before the next statement runs.</para>
    /// </summary>
    public async Task<CamusRowSource> ExecuteQueryStreamAsync(TransportSqlRequest request, CancellationToken cancellationToken)
    {
        SqlRequest wire = BuildSqlRequest(request);
        global::Grpc.Core.Metadata? headers = await HeadersAsync(cancellationToken).ConfigureAwait(false);

        // Not a deadline on the call: that would bound the whole result. The source arms this per read.
        CancellationTokenSource? idle = request.TimeoutSeconds > 0 ? new() : null;

        AsyncServerStreamingCall<QueryStreamMessage> call;
        try
        {
            call = GetClient(request.Endpoint).ExecuteQuery(
                wire, new CallOptions(headers: headers, cancellationToken: idle?.Token ?? default));
        }
        catch
        {
            idle?.Dispose();
            throw;
        }

        return await GrpcStreamRowSource.CreateAsync(
            call,
            idle,
            request.TimeoutSeconds,
            ex => Translate(request.Endpoint, ex),
            ObserveTrailerToken,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Merges the causal token an autocommit <c>ExecuteQuery</c> leaves in its trailers. A
    /// statement in an explicit transaction leaves none, and an absent token changes nothing.</summary>
    private void ObserveTrailerToken(global::Grpc.Core.Metadata trailers)
    {
        string? n = null, l = null, c = null;

        foreach (global::Grpc.Core.Metadata.Entry entry in trailers)
        {
            if (string.Equals(entry.Key, "camus-causal-token-n", StringComparison.OrdinalIgnoreCase))
                n = entry.Value;
            else if (string.Equals(entry.Key, "camus-causal-token-l", StringComparison.OrdinalIgnoreCase))
                l = entry.Value;
            else if (string.Equals(entry.Key, "camus-causal-token-c", StringComparison.OrdinalIgnoreCase))
                c = entry.Value;
        }

        if (int.TryParse(n, NumberStyles.Integer, CultureInfo.InvariantCulture, out int tokenN) &&
            long.TryParse(l, NumberStyles.Integer, CultureInfo.InvariantCulture, out long tokenL) &&
            long.TryParse(c, NumberStyles.Integer, CultureInfo.InvariantCulture, out long tokenC))
            ObserveToken(tokenN, tokenL, tokenC);
    }

    public async Task<NonQueryTransportResult> ExecuteNonQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
    {
        await EnsureTokenAsync(cancellationToken).ConfigureAwait(false);

        (CancellationToken token, CancellationTokenSource? cts) = WithTimeout(request.TimeoutSeconds, cancellationToken);
        try
        {
            BatchNonQueryResult result = await ExecuteBatchedAsync(
                request,
                static (batcher, wire, slot, transportId, ct) => batcher.EnqueueNonQueryAsync(wire, slot, ct, transportId),
                token).ConfigureAwait(false);

            ObserveToken(result.Token);

            return new NonQueryTransportResult(
                result.AffectedRows,
                CamusRoutingAdvice.FromProto(result.Routing),
                result.ReturningSchema is { } schema ? BuildResultSet(schema, result.ReturningRows) : null,
                result.Warning);
        }
        catch (RpcException ex)
        {
            throw Translate(request.Endpoint, ex);
        }
        finally
        {
            cts?.Dispose();
        }
    }

    // ─── Pipelines ──────────────────────────────────────────────────────────────

    /// <summary>
    /// Sends a whole pipeline as one stream message: the <c>START</c> its statements name by
    /// <c>txn_start_ref</c>, the statements, and a <c>COMMIT_IF_OK</c>. One exchange, answered op by op.
    ///
    /// <para>The batcher decides, per stream and at the moment of writing, whether the pipeline may be
    /// written as one frame (the stream's server must have announced the pipeline contract, frames must
    /// be on, and the pipeline must fit one frame). When it may not, every op faults with
    /// <see cref="PipelineUnsupportedException"/> before anything was written, and the same request runs
    /// here one exchange per step instead — the pre-pipeline behavior, byte for byte.</para>
    ///
    /// <para>Prepared executions follow the lone-op rules (<see cref="ExecuteBatchedAsync"/>): a
    /// registration found stale before the write is forgotten and the pipeline is retried once prepared,
    /// then inline; a transaction finishing on a rotated-out stream runs inline from the start. Each
    /// prepared statement holds its registration until every op of the attempt is answered, so this
    /// client's own CLOSE of a registration cannot remove an id that a waiting statement still names
    /// (see <see cref="PreparedUse"/>).</para>
    ///
    /// <para>A stale handle the server reports after the pipeline was written (<c>CADB0520</c>) is not
    /// retried here: the statements before it ran in the transaction, and resending them would apply
    /// them twice. It is a statement failure. The statement did not run, and a <c>COMMIT_IF_OK</c> after
    /// it does not commit. <see cref="SerializableRetryHelper"/> classifies the code as retryable, so the
    /// caller rolls back and replays from <c>BEGIN</c>, as for a conflict.</para>
    /// </summary>
    public async Task<PipelineTransportResult> ExecutePipelineAsync(TransportPipelineRequest request, CancellationToken cancellationToken)
    {
        await EnsureTokenAsync(cancellationToken).ConfigureAwait(false);

        GrpcBatcher batcher = GetBatcher(request.Endpoint);
        int slot = request.StreamSlot ?? batcher.ReserveSlot();

        bool mayPrepare = !(request.TxnIdPT is long pt && request.TxnIdCounter is uint counter && batcher.IsBoundToRetiredStream(pt, counter));

        (CancellationToken token, CancellationTokenSource? cts) = WithTimeout(request.TimeoutSeconds, cancellationToken);
        try
        {
            for (int attempt = 0; ; attempt++)
            {
                bool prepared = mayPrepare && attempt < 2;
                (List<PipelineOp> ops, PreparedSlotEntry?[] entries) =
                    await BuildPipelineOpsAsync(batcher, slot, request, prepared, token).ConfigureAwait(false);

                bool unsupported = false, stale = false, cancelled = false;
                Task<object?>[] tasks;

                // The holds are released when every op of the attempt is answered or failed, and not
                // before: a statement waits behind the statements before it on the server, and a CLOSE
                // sent while it waits would remove its id. See PreparedUse.
                try
                {
                    tasks = batcher.EnqueuePipeline(ops, slot, token);

                    try
                    {
                        await Task.WhenAll(tasks).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Each task is read on its own below.
                    }

                    foreach (Task<object?> task in tasks)
                    {
                        if (task.IsCanceled)
                            cancelled = true;
                        else if (task.Exception?.InnerException is PipelineUnsupportedException)
                            unsupported = true;
                        else if (task.Exception?.InnerException is PreparedStatementStaleException)
                            stale = true;
                    }

                    if (stale && attempt < 2)
                    {
                        for (int i = 0; i < entries.Length; i++)
                        {
                            if (entries[i] is { } entry)
                                batcher.InvalidatePrepared(slot, request.Database, request.Statements[i].Sql, entry);
                        }
                    }
                }
                finally
                {
                    ReleaseHolds(batcher, slot, entries);
                }

                if (cancelled)
                    throw new OperationCanceledException(token);

                // Nothing was written in either case, so the same request can be sent again.
                if (unsupported)
                    return await SequentialPipeline.RunAsync(this, request, cancellationToken).ConfigureAwait(false);

                if (stale && attempt < 2)
                    continue;

                return AssemblePipelineResult(request, tasks, slot);
            }
        }
        catch (RpcException ex)
        {
            throw Translate(request.Endpoint, ex);
        }
        finally
        {
            cts?.Dispose();
        }
    }

    /// <summary>Releases the holds that <see cref="BuildPipelineOpsAsync"/> took, one for each prepared
    /// statement of the attempt.</summary>
    private static void ReleaseHolds(GrpcBatcher batcher, int slot, PreparedSlotEntry?[] entries)
    {
        for (int i = 0; i < entries.Length; i++)
        {
            if (entries[i] is { } entry)
                batcher.ReleasePrepared(slot, entry);
        }
    }

    /// <summary>
    /// The wire ops of a pipeline, in order, plus the prepared registration each statement used (null
    /// for an inline one) so a stale one can be forgotten. A registration that cannot be obtained makes
    /// that statement run inline, as for a lone op: preparing is an optimization.
    ///
    /// <para>Each registration in the result carries a hold (see <see cref="GrpcBatcher.HoldPreparedAsync"/>).
    /// The caller releases the holds with <see cref="ReleaseHolds"/>. When this method throws, it releases
    /// the holds it took.</para>
    /// </summary>
    private async Task<(List<PipelineOp> Ops, PreparedSlotEntry?[] Entries)> BuildPipelineOpsAsync(
        GrpcBatcher batcher, int slot, TransportPipelineRequest request, bool prepared, CancellationToken token)
    {
        PreparedSlotEntry?[] entries = new PreparedSlotEntry?[request.Statements.Count];

        try
        {
            return (await BuildPipelineOpsCoreAsync(batcher, slot, request, prepared, entries, token).ConfigureAwait(false), entries);
        }
        catch
        {
            ReleaseHolds(batcher, slot, entries);
            throw;
        }
    }

    private async Task<List<PipelineOp>> BuildPipelineOpsCoreAsync(
        GrpcBatcher batcher, int slot, TransportPipelineRequest request, bool prepared, PreparedSlotEntry?[] entries,
        CancellationToken token)
    {
        List<PipelineOp> ops = new(request.Statements.Count + 2);

        if (request.Start is { } options)
        {
            ops.Add(new PipelineOp(BatchStatementKind.Start, new SqlRequest
            {
                Database = request.Database,
                IsolationLevel = ToGrpcIsolation(options.IsolationLevel),
                TransactionMode = ToGrpcMode(options.Mode),
                Locking = ToGrpcLocking(options.Locking),
            }));
        }

        for (int i = 0; i < request.Statements.Count; i++)
        {
            TransportPipelineStatement statement = request.Statements[i];
            TransportSqlRequest sql = new()
            {
                Endpoint = request.Endpoint,
                Database = request.Database,
                Sql = statement.Sql,
                Parameters = statement.Parameters,
                TxnIdPT = request.TxnIdPT,
                TxnIdCounter = request.TxnIdCounter,
                StreamSlot = slot,
                TimeoutSeconds = request.TimeoutSeconds,
                Prepared = statement.Prepared,
                DiscardReturningRows = statement.DiscardReturningRows,
                RoutingAcceptVersion = statement.RoutingAcceptVersion,
            };
            BatchStatementKind kind = statement.Kind == PipelineStatementKind.Query ? BatchStatementKind.Query : BatchStatementKind.NonQuery;

            if (prepared && statement.Prepared)
            {
                try
                {
                    PreparedSlotEntry entry = await batcher.HoldPreparedAsync(slot, request.Database, statement.Sql, token).ConfigureAwait(false);
                    entries[i] = entry;   // Held from here. The caller releases it, also when the op runs inline.
                    ops.Add(new PipelineOp(kind, BuildPreparedSqlRequest(sql, entry), entry.TransportId));
                    continue;
                }
                catch (Exception ex) when (ex is CamusException or RpcException)
                {
                    // Runs inline instead, as a lone statement would.
                }
            }

            ops.Add(new PipelineOp(kind, BuildSqlRequest(sql)));
        }

        if (request.Commit)
        {
            SqlRequest commit = new() { Database = request.Database };
            if (request.HasTransaction)
                commit.TxnHandle = BuildHandle(request.TxnIdPT!.Value, request.TxnIdCounter!.Value);
            ops.Add(new PipelineOp(BatchStatementKind.CommitIfOk, commit));
        }

        return ops;
    }

    /// <summary>Reads one answered pipeline, op by op, into the transport-neutral result.</summary>
    private PipelineTransportResult AssemblePipelineResult(TransportPipelineRequest request, Task<object?>[] tasks, int slot)
    {
        int next = 0;
        StartTransactionResult? started = null;
        Exception? startFailure = null;

        if (request.Start is not null)
        {
            Task<object?> start = tasks[next++];
            if (start.IsCompletedSuccessfully && start.Result is TxnHandle handle)
            {
                ObserveToken(handle.CausalTokenN, handle.CausalTokenL, handle.CausalTokenC);
                started = new StartTransactionResult(handle.TxnIdPt, handle.TxnIdCounter, slot);
            }
            else
            {
                startFailure = FailureOf(request.Endpoint, start);

                // Thrown, not reported, so the authenticating wrapper can renew the token and replay:
                // a START refused for its token ran nothing, and neither did the ops that named it.
                if (startFailure is CamusException { Code: Auth.CamusAuthErrorCodes.AuthenticationFailed })
                    throw startFailure;
            }
        }

        PipelineStatementOutcome[] outcomes = new PipelineStatementOutcome[request.Statements.Count];
        for (int i = 0; i < outcomes.Length; i++)
        {
            Task<object?> task = tasks[next++];
            if (!task.IsCompletedSuccessfully)
            {
                outcomes[i] = PipelineStatementOutcome.Failed(FailureOf(request.Endpoint, task));
                continue;
            }

            switch (task.Result)
            {
                case BatchQueryResult query:
                    ObserveToken(query.Token);
                    outcomes[i] = new PipelineStatementOutcome
                    {
                        Query = new QueryTransportResult(
                            BuildResultSet(query.Schema, query.Rows),
                            CamusCacheMetadata.FromProto(query.CacheMetadata),
                            CamusRoutingAdvice.FromProto(query.Routing)),
                    };
                    break;
                case BatchNonQueryResult nonQuery:
                    ObserveToken(nonQuery.Token);
                    outcomes[i] = new PipelineStatementOutcome
                    {
                        NonQuery = new NonQueryTransportResult(
                            nonQuery.AffectedRows,
                            CamusRoutingAdvice.FromProto(nonQuery.Routing),
                            nonQuery.ReturningSchema is { } schema ? BuildResultSet(schema, nonQuery.ReturningRows) : null,
                            nonQuery.Warning),
                    };
                    break;
                default:
                    outcomes[i] = PipelineStatementOutcome.Failed(new CamusException("CADB0000", "Unexpected pipeline answer"));
                    break;
            }
        }

        bool committed = false;
        CamusHlcTimestamp? commitTimestamp = null;
        Exception? commitFailure = null;
        if (request.Commit)
        {
            Task<object?> commit = tasks[next];
            if (commit.IsCompletedSuccessfully && commit.Result is BatchCommitResult reply)
            {
                ObserveToken(reply.Token);
                committed = true;
                commitTimestamp = reply.CommitTimestamp;
            }
            else
            {
                commitFailure = FailureOf(request.Endpoint, commit);
            }
        }

        return new PipelineTransportResult
        {
            Started = started,
            StartFailure = startFailure,
            Statements = outcomes,
            Committed = committed,
            CommitTimestamp = commitTimestamp,
            CommitFailure = commitFailure,
            Exchanges = 1,
        };
    }

    private Exception FailureOf(string endpoint, Task<object?> task)
    {
        Exception failure = task.Exception?.InnerException ?? new CamusException("CADB0000", "The op was not answered");
        return failure is RpcException rpc ? Translate(endpoint, rpc) : failure;
    }

    // ─── Prepared statements ────────────────────────────────────────────────────

    /// <summary>
    /// Registers a statement so later executions can name it instead of resending it.
    ///
    /// <para>Registration happens on one stream, and a handle is meaningless on any other, so this
    /// prepares on a single slot — enough to answer what the caller actually asked (does it parse, and
    /// what is its binding order) without spending a handle on every stream in the pool for a statement
    /// that may only ever run once. Executions register themselves on whichever stream they land on, so
    /// the rest of the pool warms up as it is used.</para>
    /// </summary>
    public async Task<PreparedStatementInfo> PrepareAsync(
        string endpoint, string database, string sql, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await EnsureTokenAsync(cancellationToken).ConfigureAwait(false);

        GrpcBatcher batcher = GetBatcher(endpoint);

        (CancellationToken token, CancellationTokenSource? cts) = WithTimeout(timeoutSeconds, cancellationToken);
        try
        {
            PreparedSlotEntry entry = await batcher
                .EnsurePreparedAsync(batcher.ReserveSlot(), database, sql, token).ConfigureAwait(false);

            return new PreparedStatementInfo(entry.ParameterNames);
        }
        catch (RpcException ex)
        {
            throw Translate(endpoint, ex);
        }
        finally
        {
            cts?.Dispose();
        }
    }

    public async Task ClosePreparedAsync(string endpoint, string database, string sql, CancellationToken cancellationToken)
    {
        // Only a batcher that exists can hold registrations, and asking for one here would open the whole
        // stream pool just to release nothing.
        if (GetEntry(endpoint).BatcherIfCreated is not { } batcher)
            return;

        foreach ((int slot, PreparedSlotEntry entry) in batcher.TakePrepared(database, sql))
            await batcher.ClosePreparedAsync(slot, entry, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs one batched op, as a prepared execution when the request asked for it.
    ///
    /// <para>A prepared execution pins to a single slot for its whole attempt: the handle lives on that
    /// slot's stream, so registering on one and executing on another would be guaranteed to fail. An
    /// autocommit statement picks the slot the same way the inline path would; a transaction's statement
    /// uses the slot the transaction already pinned to, which is also what keeps its ops ordered.</para>
    ///
    /// <para>Retries exactly once, and only for the two ways a registration goes stale underneath a
    /// correct caller: the stream was rebuilt between the check and the write
    /// (<see cref="PreparedStatementStaleException"/>), or the server does not know the handle
    /// (<c>CADB0520</c> — a rebuild this client had not noticed yet). Both mean "prepare again and
    /// resend". Everything else propagates: a transport fault on the execution itself is the caller's to
    /// handle under the normal retry taxonomy, and replaying a mutation that may already have been
    /// applied is not this layer's decision to make. A second pre-write refusal is the one exception: it
    /// proves nothing was written, so the statement runs inline rather than fail. A failure to <em>register</em> is absorbed instead —
    /// the statement simply runs inline, since preparing is an optimization and must never be the reason
    /// a working statement fails.</para>
    ///
    /// <para>The execution holds its registration until it is answered, so a CLOSE of that registration
    /// waits for it (see <see cref="PreparedUse"/>).</para>
    /// </summary>
    private async Task<T> ExecuteBatchedAsync<T>(
        TransportSqlRequest request,
        Func<GrpcBatcher, SqlRequest, int?, long?, CancellationToken, Task<T>> send,
        CancellationToken cancellationToken)
    {
        GrpcBatcher batcher = GetBatcher(request.Endpoint);

        if (!request.Prepared)
            return await send(batcher, BuildSqlRequest(request), request.StreamSlot, null, cancellationToken).ConfigureAwait(false);

        // A transaction finishing on a rotated-out stream cannot use the slot's registration, which
        // lives on the stream that replaced it — see GrpcBatcher.IsBoundToRetiredStream.
        if (request.TxnIdPT is long pt && request.TxnIdCounter is uint counter && batcher.IsBoundToRetiredStream(pt, counter))
            return await send(batcher, BuildSqlRequest(request), request.StreamSlot, null, cancellationToken).ConfigureAwait(false);

        int slot = request.StreamSlot ?? batcher.ReserveSlot();

        for (int attempt = 0; ; attempt++)
        {
            PreparedSlotEntry entry;
            SqlRequest wire;

            // Held until the op is answered: a CLOSE of the registration waits for it, so the server
            // still knows the id when the op runs. See PreparedUse.
            try
            {
                entry = await batcher.HoldPreparedAsync(slot, request.Database, request.Sql, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is CamusException or RpcException)
            {
                return await send(batcher, BuildSqlRequest(request), slot, null, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                wire = BuildPreparedSqlRequest(request, entry);
            }
            catch (CamusException)
            {
                batcher.ReleasePrepared(slot, entry);
                return await send(batcher, BuildSqlRequest(request), slot, null, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                batcher.ReleasePrepared(slot, entry);
                throw;
            }

            bool inline = false;
            try
            {
                return await send(batcher, wire, slot, entry.TransportId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (attempt == 0 && IsStaleRegistration(ex))
            {
                batcher.InvalidatePrepared(slot, request.Database, request.Sql, entry);
            }
            catch (PreparedStatementStaleException)
            {
                // Stale twice running: the stream this op is headed for keeps differing from the one
                // the registration is on — a rotation landed between the check above and the write.
                // This exception is raised before anything is written, so nothing ran, and running
                // inline is safe. Preparing is an optimization; it must never be why a statement fails.
                batcher.InvalidatePrepared(slot, request.Database, request.Sql, entry);
                inline = true;
            }
            finally
            {
                batcher.ReleasePrepared(slot, entry);
            }

            if (inline)
                return await send(batcher, BuildSqlRequest(request), slot, null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// True for the failures that mean "this registration is gone", as opposed to a real error: the
    /// pre-write transport check, and the server's own unknown-statement code, which is the backstop for
    /// anything the check misses.
    /// </summary>
    private static bool IsStaleRegistration(Exception ex) =>
        ex is PreparedStatementStaleException ||
        (ex is CamusException camus && camus.Code == CamusPreparedStatementErrorCodes.UnknownPreparedStatement);

    // ─── Unary (DDL, ping) ──────────────────────────────────────────────────────

    public async Task<DdlTransportResult> ExecuteDdlAsync(TransportSqlRequest request, CancellationToken cancellationToken)
    {
        SqlRequest wire = BuildSqlRequest(request);
        global::Grpc.Core.Metadata? headers = await HeadersAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            DdlReply reply = await GetClient(request.Endpoint)
                .ExecuteDdlAsync(wire, CallOptions(request.TimeoutSeconds, headers, cancellationToken))
                .ResponseAsync.ConfigureAwait(false);

            ObserveToken(reply.CausalTokenN, reply.CausalTokenL, reply.CausalTokenC);

            // A DDL reply with no error means success; the gRPC path surfaces failure as an RpcException.
            return new DdlTransportResult(success: true, DdlTransportResult.WarningOf(reply.Warning), reply.AffectedRows);
        }
        catch (RpcException ex)
        {
            throw Translate(request.Endpoint, ex);
        }
    }

    /// <summary>
    /// Inserts one row through <c>CamusRows.InsertRow</c> — the gRPC form of the same row-level route
    /// the REST transport posts to, so both transports reach the server's insert path rather than one of
    /// them composing SQL the other does not.
    ///
    /// <para>Unary, like DDL and Ping: it carries the bearer token in its own call metadata and the
    /// transaction handle in the request. Statement ordering inside a transaction is preserved by the
    /// caller awaiting each statement before issuing the next, which is what orders the batched path
    /// too.</para>
    /// </summary>
    public async Task<int> InsertAsync(TransportInsertRequest request, CancellationToken cancellationToken)
    {
        global::Grpc.Core.Metadata? headers = await HeadersAsync(cancellationToken).ConfigureAwait(false);

        InsertRowRequest wire = new()
        {
            Database = request.Database,
            Table = request.Table,
        };

        if (request.Values is { } values)
        {
            foreach (KeyValuePair<string, ColumnValue> value in values)
                wire.Values[value.Key] = GrpcValueCodec.Encode(value.Value);
        }

        if (request.HasTransaction)
        {
            wire.TxnHandle = BuildHandle(request.TxnIdPT!.Value, request.TxnIdCounter!.Value);
        }
        else
        {
            (int n, long l, long c) = CurrentToken();
            wire.CausalTokenN = n;
            wire.CausalTokenL = l;
            wire.CausalTokenC = c;
        }

        try
        {
            NonQueryReply reply = await GetRowsClient(request.Endpoint)
                .InsertRowAsync(wire, CallOptions(request.TimeoutSeconds, headers, cancellationToken))
                .ResponseAsync.ConfigureAwait(false);

            ObserveToken(reply.CausalTokenN, reply.CausalTokenL, reply.CausalTokenC);

            return reply.AffectedRows;
        }
        catch (RpcException ex)
        {
            throw Translate(request.Endpoint, ex);
        }
    }

    public async Task<bool> PingAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
    {
        global::Grpc.Core.Metadata? headers = await HeadersAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            PingReply reply = await GetClient(endpoint)
                .PingAsync(new PingRequest(), CallOptions(timeoutSeconds, headers, cancellationToken))
                .ResponseAsync.ConfigureAwait(false);

            return reply is not null;
        }
        catch (RpcException ex)
        {
            throw Translate(endpoint, ex);
        }
    }

    public async Task<CamusNodeStats> GetNodeStatsAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
    {
        global::Grpc.Core.Metadata? headers = await HeadersAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            NodeStatsReply reply = await GetClient(endpoint)
                .GetNodeStatsAsync(new NodeStatsRequest(), CallOptions(timeoutSeconds, headers, cancellationToken))
                .ResponseAsync.ConfigureAwait(false);

            return ToNodeStats(endpoint, reply);
        }
        catch (RpcException ex)
        {
            throw Translate(endpoint, ex);
        }
    }

    /// <summary>
    /// Copies the wire reply onto the transport-agnostic model. A message field the server left unset
    /// (an older server) keeps the model's -1 defaults rather than becoming zeros.
    /// </summary>
    internal static CamusNodeStats ToNodeStats(string endpoint, NodeStatsReply reply)
    {
        CamusNodeStats stats = new() { Address = endpoint };

        if (reply.Node is { } node)
            stats.Node = new CamusNodeIdentity
            {
                NodeId = node.NodeId,
                Endpoint = node.Endpoint,
                Version = node.Version,
                ClusterMode = node.ClusterMode,
                UptimeSeconds = node.UptimeSeconds,
                SampledAtUnixMs = node.SampledAtUnixMs,
            };

        foreach (DiskVolumeStats disk in reply.Disks)
            stats.Disks.Add(new CamusDiskVolumeStats
            {
                Role = disk.Role,
                Path = disk.Path,
                MountPoint = disk.MountPoint,
                TotalBytes = disk.TotalBytes,
                FreeBytes = disk.FreeBytes,
                AvailableBytes = disk.AvailableBytes,
                UsedBytes = disk.UsedBytes,
                MinFreeDiskBytes = disk.MinFreeDiskBytes,
                BelowWatermark = disk.BelowWatermark,
                EngineBytes = disk.EngineBytes,
            });

        if (reply.Cpu is { } cpu)
            stats.Cpu = new CamusCpuStats
            {
                ProcessCpuPercent = cpu.ProcessCpuPercent,
                ProcessCpuWindowMs = cpu.ProcessCpuWindowMs,
                ProcessorCount = cpu.ProcessorCount,
                LoadAverage1m = cpu.LoadAverage1M,
                LoadAverage5m = cpu.LoadAverage5M,
                LoadAverage15m = cpu.LoadAverage15M,
            };

        if (reply.Memory is { } memory)
            stats.Memory = new CamusMemoryStats
            {
                ProcessWorkingSetBytes = memory.ProcessWorkingSetBytes,
                GcHeapBytes = memory.GcHeapBytes,
                GcCommittedBytes = memory.GcCommittedBytes,
                GcMemoryLimitBytes = memory.GcMemoryLimitBytes,
                HostTotalBytes = memory.HostTotalBytes,
                HostAvailableBytes = memory.HostAvailableBytes,
            };

        foreach (NodeStatsError error in reply.Errors)
            stats.Errors.Add(new CamusNodeStatsError { Field = error.Field, Message = error.Message });

        return stats;
    }

    // ─── Database admin (composed SQL) ──────────────────────────────────────────

    public Task CreateDatabaseAsync(
        string endpoint, string database, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
    {
        string sql = ifNotExists
            ? $"CREATE DATABASE IF NOT EXISTS {QuoteIdentifier(database)}"
            : $"CREATE DATABASE {QuoteIdentifier(database)}";

        return ExecuteAdminDdlAsync(endpoint, database: "", sql, timeoutSeconds, cancellationToken);
    }

    public Task CreateBranchDatabaseAsync(
        string endpoint, string branchName, string sourceDatabaseName, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
        => ExecuteAdminDdlAsync(
            endpoint, database: "", CamusBranchSql.CreateBranch(branchName, sourceDatabaseName, ifNotExists), timeoutSeconds, cancellationToken);

    public Task DropDatabaseAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
        => ExecuteAdminDdlAsync(endpoint, database: "", $"DROP DATABASE {QuoteIdentifier(database)}", timeoutSeconds, cancellationToken);

    public async Task<IReadOnlyList<CamusBranchRow>> ShowBranchesAsync(
        string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
    {
        CamusResultSet rows = await QueryAdminAsync(
            endpoint, database, CamusBranchSql.ShowBranches(database), timeoutSeconds, cancellationToken).ConfigureAwait(false);

        return CamusBranchSql.MapRows(rows);
    }

    public async Task<IReadOnlyList<CamusBranchRow>> ShowAncestorsAsync(
        string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
    {
        CamusResultSet rows = await QueryAdminAsync(
            endpoint, database, CamusBranchSql.ShowAncestors(database), timeoutSeconds, cancellationToken).ConfigureAwait(false);

        return CamusBranchSql.MapRows(rows);
    }

    private Task ExecuteAdminDdlAsync(string endpoint, string database, string sql, int timeoutSeconds, CancellationToken cancellationToken)
        => ExecuteDdlAsync(
            new TransportSqlRequest { Endpoint = endpoint, Database = database, Sql = sql, TimeoutSeconds = timeoutSeconds },
            cancellationToken);

    private async Task<CamusResultSet> QueryAdminAsync(string endpoint, string database, string sql, int timeoutSeconds, CancellationToken cancellationToken)
        => (await ExecuteQueryAsync(
            new TransportSqlRequest { Endpoint = endpoint, Database = database, Sql = sql, TimeoutSeconds = timeoutSeconds },
            cancellationToken).ConfigureAwait(false)).ResultSet;

    // ─── Credential exchange (CamusAuth) ────────────────────────────────────────

    /// <summary>
    /// Exchanges a password for a bearer token over the <c>CamusAuth</c> service. No <c>authorization</c>
    /// metadata is attached — this is the one call a client makes before it has a token, and attaching one
    /// would mean asking the provider for a token while it is minting this very one.
    /// </summary>
    public async Task<CamusLoginResult> LoginAsync(
        string endpoint, string user, string password, int timeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            LoginReply reply = await GetEntry(endpoint).AuthClient
                .LoginAsync(new LoginRequest { User = user, Password = password }, CallOptions(timeoutSeconds, headers: null, cancellationToken))
                .ResponseAsync.ConfigureAwait(false);

            return new CamusLoginResult(reply.Token, ReadExpiry(reply));
        }
        catch (RpcException ex)
        {
            throw Translate(endpoint, ex);
        }
    }

    /// <summary>Revokes <paramref name="token"/>, which travels in the metadata like on any authenticated
    /// call rather than in the message body.</summary>
    public async Task LogoutAsync(string endpoint, string token, int timeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await GetEntry(endpoint).AuthClient
                .LogoutAsync(new LogoutRequest(), CallOptions(timeoutSeconds, BuildHeaders(token), cancellationToken))
                .ResponseAsync.ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw Translate(endpoint, ex);
        }
    }

    /// <summary>
    /// How long the token is good for. Prefers the server-measured duration over the absolute deadline,
    /// so a client whose clock disagrees with the server's still renews on time. Zero means the server
    /// reported nothing, leaving the driver on its configured fallback lifetime.
    /// </summary>
    private static TimeSpan? ReadExpiry(LoginReply reply)
    {
        if (reply.ExpiresInSeconds > 0)
            return TimeSpan.FromSeconds(reply.ExpiresInSeconds);

        if (reply.ExpiresAtUnixMs > 0)
        {
            TimeSpan remaining = DateTimeOffset.FromUnixTimeMilliseconds(reply.ExpiresAtUnixMs) - DateTimeOffset.UtcNow;

            if (remaining > TimeSpan.Zero)
                return remaining;
        }

        return null;
    }

    // ─── Wire building / decoding ───────────────────────────────────────────────

    private static CamusResultSet BuildResultSet(ResultSchema schema, IReadOnlyList<ResultRow> rows)
    {
        (string[] names, ColumnType[] types, bool[]? intervals) = GrpcStreamRowSource.ReadSchema(schema);
        int columnCount = names.Length;

        int rowCount = rows.Count;
        ColumnValue[] cells = new ColumnValue[rowCount * columnCount];
        for (int r = 0; r < rowCount; r++)
        {
            // Hoisted out of the cell loop: the RepeatedField indexer/count aren't free per access.
            Google.Protobuf.Collections.RepeatedField<Value> values = rows[r].Values;
            int valueCount = values.Count;
            int rowBase = r * columnCount;
            for (int c = 0; c < columnCount; c++)
                cells[rowBase + c] = c < valueCount ? GrpcValueCodec.Decode(values[c]) : ColumnValue.Null;
        }

        return new CamusResultSet(names, cells, rowCount, types, intervals);
    }

    private SqlRequest BuildSqlRequest(TransportSqlRequest request)
    {
        SqlRequest wire = new()
        {
            Database = request.Database,
            Sql = request.Sql,
        };

        if (request.Parameters is { } parameters)
        {
            foreach (KeyValuePair<string, ColumnValue> parameter in parameters)
                wire.Parameters[parameter.Key] = GrpcValueCodec.Encode(parameter.Value);
        }

        return ApplyExecutionContext(wire, request);
    }

    /// <summary>
    /// The wire request for a prepared execution: the handle plus this call's values in the published
    /// binding order. Deliberately carries no <c>database</c>, <c>sql</c> or named <c>parameters</c> —
    /// the handle already names all three, and the server refuses a request that sends both rather than
    /// resolving it by a precedence rule. Everything else — transaction, isolation, causal token —
    /// travels exactly as it does inline, which is what makes a prepared execution indistinguishable
    /// from an inline one past this point.
    /// </summary>
    private SqlRequest BuildPreparedSqlRequest(TransportSqlRequest request, in PreparedSlotEntry entry)
    {
        SqlRequest wire = new() { StatementId = entry.StatementId };

        // Encoded straight into the repeated field: a List<ColumnValue> in between is not the wire
        // representation here, and ColumnValue is a large struct, so the list was pure copying.
        PreparedStatementBinder.BindInto(
            entry.ParameterNames,
            request.Parameters,
            wire.PositionalParameters,
            static (positional, value) => positional.Add(GrpcValueCodec.Encode(value)));

        return ApplyExecutionContext(wire, request);
    }

    /// <summary>Applies the transaction handle, or the autocommit knobs plus this session's causal token,
    /// to a request that already carries what it executes.</summary>
    private SqlRequest ApplyExecutionContext(SqlRequest wire, TransportSqlRequest request)
    {
        if (request.HasTransaction)
        {
            wire.TxnHandle = BuildHandle(request.TxnIdPT!.Value, request.TxnIdCounter!.Value);
        }
        else
        {
            // Autocommit: apply the per-statement concurrency knobs and thread the session's latest token.
            if (request.AutocommitOptions is { } options)
            {
                wire.IsolationLevel = ToGrpcIsolation(options.IsolationLevel);
                wire.TransactionMode = ToGrpcMode(options.Mode);
                wire.Locking = ToGrpcLocking(options.Locking);
            }

            (int n, long l, long c) = CurrentToken();
            wire.CausalTokenN = n;
            wire.CausalTokenL = l;
            wire.CausalTokenC = c;
        }

        // Forwarded for prepared and inline requests identically — negotiation is a property of the
        // statement's execution, not of how its text traveled. Zero (the default) asks for nothing.
        wire.RoutingAcceptVersion = request.RoutingAcceptVersion;

        // Set only by the non-query path: the query RPCs refuse a request that asks for no rows.
        wire.DiscardReturningRows = request.DiscardReturningRows;

        return wire;
    }

    // Carries this session's latest observed token on the handle so resumed transaction statements keep
    // causal ordering (all three HLC components must travel — see the protocol doc §4.2).
    private TxnHandle BuildHandle(long txnIdPT, uint txnIdCounter)
    {
        (int n, long l, long c) = CurrentToken();
        return new TxnHandle
        {
            TxnIdPt = txnIdPT,
            TxnIdCounter = txnIdCounter,
            CausalTokenN = n,
            CausalTokenL = l,
            CausalTokenC = c,
        };
    }

    private (int N, long L, long C) CurrentToken()
    {
        CausalToken token = Volatile.Read(ref causalToken);
        return (token.N, token.L, token.C);
    }

    private void ObserveToken(BatchCausalToken token) => ObserveToken(token.N, token.L, token.C);

    // Merge a reply's token, keeping the HLC maximum (L first, then C) so the threaded token advances
    // monotonically regardless of reply ordering.
    private void ObserveToken(int n, long l, long c)
    {
        if (l == 0 && c == 0)
            return;

        while (true)
        {
            CausalToken current = Volatile.Read(ref causalToken);

            if (l < current.L || (l == current.L && c <= current.C))
                return;

            if (Interlocked.CompareExchange(ref causalToken, new CausalToken(n, l, c), current) == current)
                return;
        }
    }

    // A per-op deadline linked to the caller's token, so a wedged batch stream can't hang the caller
    // forever. Returns a null CTS when no timeout applies (nothing to dispose).
    private static (CancellationToken Token, CancellationTokenSource? Cts) WithTimeout(int timeoutSeconds, CancellationToken cancellationToken)
    {
        if (timeoutSeconds <= 0)
            return (cancellationToken, null);

        CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(timeoutSeconds));
        return (cts.Token, cts);
    }

    private static CallOptions CallOptions(int timeoutSeconds, global::Grpc.Core.Metadata? headers, CancellationToken cancellationToken)
    {
        DateTime? deadline = timeoutSeconds > 0 ? DateTime.UtcNow.AddSeconds(timeoutSeconds) : null;
        return new CallOptions(headers: headers, deadline: deadline, cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Mints or refreshes the bearer token, for the batched entry points: they await this purely for its
    /// side effect — warming the provider's cache — before handing work to the batcher, whose stream
    /// factory can only read the token synchronously. Builds no metadata, since none is attached per op.
    /// </summary>
    private async ValueTask EnsureTokenAsync(CancellationToken cancellationToken)
        => _ = await auth.GetTokenAsync(cancellationToken).ConfigureAwait(false);

    /// <summary>Mints or refreshes the bearer token and returns it as request metadata.</summary>
    private async ValueTask<global::Grpc.Core.Metadata?> HeadersAsync(CancellationToken cancellationToken)
        => HeadersFor(await auth.GetTokenAsync(cancellationToken).ConfigureAwait(false));

    /// <summary>The cached token as metadata, without awaiting — the batch-stream factory's view.</summary>
    private global::Grpc.Core.Metadata? CurrentCallHeaders() => HeadersFor(auth.CurrentToken);

    private sealed record CachedHeaders(string Token, global::Grpc.Core.Metadata Metadata);

    private CachedHeaders? cachedHeaders;

    /// <summary>
    /// Request metadata for <paramref name="token"/>, cached per token — it changes every few minutes at
    /// most, so per-call rebuilding of the <c>Metadata</c> and its <c>"Bearer "</c> string is pure churn.
    /// The single-object cache makes the token/metadata pair swap atomically; gRPC only reads the shared
    /// instance when sending, so reuse across concurrent calls is safe.
    /// </summary>
    private global::Grpc.Core.Metadata? HeadersFor(string? token)
    {
        if (string.IsNullOrEmpty(token))
            return null;

        CachedHeaders? cached = Volatile.Read(ref cachedHeaders);
        if (cached is not null && string.Equals(cached.Token, token, StringComparison.Ordinal))
            return cached.Metadata;

        global::Grpc.Core.Metadata headers = new() { { "authorization", "Bearer " + token } };
        Volatile.Write(ref cachedHeaders, new CachedHeaders(token, headers));
        return headers;
    }

    private static global::Grpc.Core.Metadata? BuildHeaders(string? token)
        => string.IsNullOrEmpty(token) ? null : new global::Grpc.Core.Metadata { { "authorization", "Bearer " + token } };

    private static IsolationLevel ToGrpcIsolation(CamusIsolationLevel? level) => level switch
    {
        CamusIsolationLevel.ReadCommitted => IsolationLevel.ReadCommitted,
        CamusIsolationLevel.Serializable => IsolationLevel.Serializable,
        _ => IsolationLevel.Unspecified,
    };

    private static TransactionMode ToGrpcMode(CamusTransactionMode? mode) => mode switch
    {
        CamusTransactionMode.ReadWrite => TransactionMode.ReadWrite,
        CamusTransactionMode.ReadOnly => TransactionMode.ReadOnly,
        _ => TransactionMode.Unspecified,
    };

    private static LockingMode ToGrpcLocking(CamusLocking? locking) => locking switch
    {
        CamusLocking.Pessimistic => LockingMode.Pessimistic,
        CamusLocking.Optimistic => LockingMode.Optimistic,
        _ => LockingMode.Unspecified,
    };

    // Database names are bare identifiers in the grammar; backtick-delimit so a name is never mistaken for
    // a keyword. A name carrying a backtick is refused rather than doubled: CamusDB trims the delimiters
    // instead of decoding a doubled backtick, so doubling neutralizes nothing and the name would break out
    // of its quoting — which matters because these are the only statements this driver composes as text,
    // and a database name can come from an application's own input.
    private static string QuoteIdentifier(string name) => CamusSqlSyntax.DelimitIdentifier(name, nameof(name));

    /// <summary>
    /// Maps a gRPC failure to a <see cref="CamusException"/>. Domain errors carry the CamusDB code and
    /// message in the <c>camus-error-code</c> / <c>camus-error-message</c> trailers (per the protocol's
    /// error model); absent those, the status code/detail is surfaced under a generic code. Batched-op
    /// domain errors arrive as an in-band <c>BatchError</c> and are already surfaced as
    /// <see cref="CamusException"/> by the batcher, so they bypass this path.
    /// </summary>
    /// <summary>Translates a gRPC failure on <paramref name="endpoint"/>, quarantining the endpoint first
    /// when the failure is that it could not be connected to.</summary>
    private CamusException Translate(string endpoint, RpcException ex) => TranslateFailure(endpoints, endpoint, ex);

    /// <summary>
    /// The translation with its side effect made explicit for tests: an endpoint that could not be
    /// connected to is marked unreachable on <paramref name="pool"/> and the failure surfaces as
    /// <see cref="CamusClientErrorCodes.EndpointUnreachable"/> — a request that was never sent, safe to
    /// retry elsewhere. Every other failure translates as before.
    /// </summary>
    internal static CamusException TranslateFailure(CamusEndpointPool? pool, string endpoint, RpcException ex)
    {
        // The pool learns from every shape that says the node is gone; only the never-sent shape
        // changes the code the caller sees.
        if (pool is not null)
            CamusEndpointHealth.MarkUnreachableIfTransportFailed(pool, endpoint, ex);

        if (CamusEndpointHealth.IsEndpointUnreachable(ex))
        {
            string reason = CamusErrorText.Sanitize(string.IsNullOrEmpty(ex.Status.Detail) ? ex.Message : ex.Status.Detail);
            return new CamusException(CamusClientErrorCodes.EndpointUnreachable, $"Endpoint {endpoint} could not be reached: {reason}");
        }

        CamusException translated = Translate(ex);
        // Name the endpoint on the generic transport code too, so an error artifact can say where a
        // burst of unknown-outcome failures went (no code and no message carried it before).
        return translated.Code == "CADB0000"
            ? new CamusException(translated.Code, $"Endpoint {endpoint}: {translated.Message}")
            : translated;
    }

    private static CamusException Translate(RpcException ex)
    {
        string? code = null;
        string? message = null;
        TimeSpan? retryAfter = null;

        foreach (global::Grpc.Core.Metadata.Entry entry in ex.Trailers)
        {
            if (string.Equals(entry.Key, "camus-error-code", StringComparison.OrdinalIgnoreCase))
                code = entry.Value;
            else if (string.Equals(entry.Key, "camus-error-message", StringComparison.OrdinalIgnoreCase))
                message = entry.Value;
            else if (string.Equals(entry.Key, "camus-retry-after-ms", StringComparison.OrdinalIgnoreCase))
                retryAfter = ParseRetryAfterMs(entry.Value);
        }

        if (!string.IsNullOrEmpty(code))
            return new CamusException(code, CamusErrorText.Sanitize(message)) { RetryAfter = retryAfter };

        // Sanitized for the same reason the REST translator sanitizes its bodies: this text is written by
        // the far end and is logged verbatim by the caller.
        string detail = CamusErrorText.Sanitize(string.IsNullOrEmpty(ex.Status.Detail) ? ex.Message : ex.Status.Detail);

        // A rejection raised before the handler runs (the auth gate at stream open) can arrive without
        // trailers; recover the domain code from the status so the token-refresh path still triggers.
        return ex.StatusCode switch
        {
            StatusCode.Unauthenticated => new CamusException(CamusAuthErrorCodes.AuthenticationFailed, detail),
            StatusCode.PermissionDenied => new CamusException(CamusAuthErrorCodes.InsufficientPrivilege, detail),
            _ => new CamusException("CADB0000", detail),
        };
    }

    /// <summary>
    /// Reads the <c>camus-retry-after-ms</c> trailer: a whole number of milliseconds. A value that is not a
    /// positive number is ignored, so a malformed trailer leaves the error as it would be without one.
    /// </summary>
    internal static TimeSpan? ParseRetryAfterMs(string? value) =>
        long.TryParse(value, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long ms) && ms > 0
            ? TimeSpan.FromMilliseconds(ms)
            : null;

    public void Dispose()
    {
        foreach (ChannelEntry entry in channels.Values)
        {
            if (entry.BatcherIfCreated is { } batcher)
            {
                try { batcher.DisposeAsync().AsTask().GetAwaiter().GetResult(); } catch { /* best effort */ }
            }

            entry.Channel.Dispose();
        }

        channels.Clear();
    }
}
