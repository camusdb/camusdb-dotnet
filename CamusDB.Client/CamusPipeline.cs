/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.ExceptionServices;
using CamusDB.Client.Transport;

namespace CamusDB.Client;

/// <summary>
/// Several statements of one <see cref="CamusTransaction"/>, sent together as one exchange and answered
/// together. A transaction that awaits each statement pays one round trip per statement — six for a
/// bank transfer (<c>BEGIN</c>, two reads, two writes, <c>COMMIT</c>) — and at high concurrency those
/// round trips, not the statements, dominate its latency. A pipeline queues the statements whose inputs
/// are known, sends them as one stream message, and completes each one's task from its own answer.
///
/// <para><b>Shape.</b> Queue with <see cref="QueueReader"/> / <see cref="QueueNonQuery"/>, which return
/// the task for that statement's result; then <see cref="SendAsync"/> to run what is queued, or
/// <see cref="CommitAsync"/> to run it and commit the transaction in the same exchange — a commit that
/// happens only when every statement of the transaction succeeded. A transaction begun with
/// <see cref="CamusTransactionOptions.DeferBegin"/> (or with learned routing on) puts its <c>BEGIN</c>
/// inside the first exchange too. A transfer that needs the values it reads is two exchanges:
/// <c>[BEGIN, SELECT a, SELECT b]</c> then <c>[UPDATE a, UPDATE b, COMMIT]</c>; one whose writes
/// depend on nothing read is one.</para>
///
/// <para><b>Failure.</b> Every queued task completes with its own result or its own
/// <see cref="CamusException"/>, as a lone execution would. The statements after a failed one in the
/// same exchange still get an answer — the transaction has ended, so they fail too — and the send
/// itself throws the first failure, so a caller that awaits only the send still learns of it. After a
/// failed <see cref="CommitAsync"/> the transaction is rolled back on the server; calling
/// <see cref="CamusTransaction.RollbackAsync"/> is then a harmless no-op, as after any failed
/// statement. Replay the whole transaction, from <c>BEGIN</c>, to retry.</para>
///
/// <para><b>Ordering and reuse.</b> The queued statements run in queue order, after every statement of
/// the transaction sent before them, so a pipeline can be sent more than once on one transaction and
/// an ordinary command can run between sends. One send at a time per pipeline. The exchange count is
/// reported in <see cref="Exchanges"/>, which is the number the pipeline exists to lower: one per send
/// over gRPC to a server that reads the pipeline contract, and one per statement — the ordinary cost —
/// over REST or an older server, with the same results either way.</para>
///
/// <para><b>Timeout.</b> A send has the largest <see cref="CamusCommand.CommandTimeout"/> of its
/// statements, or no limit when one of them has none.</para>
/// </summary>
public sealed class CamusPipeline
{
    private readonly CamusTransaction transaction;
    private readonly CamusConnection connection;
    private readonly CamusConnectionStringBuilder builder;
    private readonly List<Queued> queued = new();
    private int exchanges;
    private bool sending;

    internal CamusPipeline(CamusTransaction transaction, CamusConnection connection, CamusConnectionStringBuilder builder)
    {
        this.transaction = transaction;
        this.connection = connection;
        this.builder = builder;
    }

    /// <summary>The transaction every queued statement runs in.</summary>
    public CamusTransaction Transaction => transaction;

    /// <summary>Statements queued and not yet sent.</summary>
    public int Count => queued.Count;

    /// <summary>
    /// Round trips this pipeline has cost so far: one per send when the whole send travelled as one
    /// stream message, else one per step (<c>BEGIN</c>, each statement, the commit) of the sends that
    /// did not.
    /// </summary>
    public int Exchanges => exchanges;

    /// <summary>
    /// The position, in queue order, of the statement whose own failure failed the last send, or -1: the
    /// last send succeeded, or it failed as a whole (a <c>BEGIN</c> that failed, a lost exchange). The
    /// statements after a failed one fail too, so their tasks cannot tell which one failed first.
    /// </summary>
    internal int LastFailedStatement { get; private set; } = -1;

    /// <summary>
    /// Queues a statement whose result is a reader — a <c>SELECT</c>, or a DML statement with a
    /// RETURNING list — and returns the task for that reader. The task completes when the pipeline is
    /// sent and the statement answered. The command must belong to this pipeline's transaction, or to
    /// none; it is bound to the transaction here.
    /// </summary>
    public Task<CamusDataReader> QueueReader(CamusCommand command)
    {
        Queued item = Add(command, asReader: true);
        return item.Reader!.Task;
    }

    /// <summary>
    /// Queues a statement whose result is its affected-row count and returns the task for that count.
    /// The task completes when the pipeline is sent and the statement answered.
    /// </summary>
    public Task<int> QueueNonQuery(CamusCommand command)
    {
        Queued item = Add(command, asReader: false);
        return item.Count!.Task;
    }

    private Queued Add(CamusCommand command, bool asReader)
    {
        ArgumentNullException.ThrowIfNull(command);

        if (command is CamusInsertCommand or CamusPingCommand)
            throw new NotSupportedException("Only a SQL text command can be pipelined.");
        if (command.Transaction is { } other && !ReferenceEquals(other, transaction))
            throw new InvalidOperationException("The command belongs to another transaction.");
        if (sending)
            throw new InvalidOperationException("A send is in progress on this pipeline; queue after it completes.");

        command.Transaction = transaction;
        Queued item = new(command, asReader);
        queued.Add(item);
        return item;
    }

    /// <summary>Sends the queued statements as one exchange and waits for every answer. Throws the first
    /// failure, if any; each statement's own task carries its own outcome.</summary>
    public Task SendAsync(CancellationToken cancellationToken = default) => FlushAsync(commit: false, cancellationToken);

    /// <summary>
    /// Sends the queued statements and the transaction's commit as one exchange. The commit happens only
    /// when every statement of the transaction — in this send and before it — succeeded; otherwise the
    /// server rolls the transaction back and this throws the first failure. On success the transaction
    /// is committed, and <see cref="CamusTransaction.CommitAsync"/> must not be called again.
    /// </summary>
    public Task CommitAsync(CancellationToken cancellationToken = default) => FlushAsync(commit: true, cancellationToken);

    private async Task FlushAsync(bool commit, CancellationToken cancellationToken)
    {
        if (sending)
            throw new InvalidOperationException("A send is already in progress on this pipeline.");
        if (queued.Count == 0 && !commit)
            return;

        Queued[] batch = queued.ToArray();
        queued.Clear();
        sending = true;
        LastFailedStatement = -1;

        // One operation for the exchange. The statements in it get no spans of their own: they travel
        // together and the server answers them together. The span names their operation and tables.
        CamusOperation? operation = CamusOperation.IsEnabled
            ? CamusOperation.StartBatch(builder, StatementTexts(batch))
            : null;
        operation?.Activity?.SetTag("camusdb.pipeline.commit", commit);

        TaskCompletionSource? claim = null;
        try
        {
            // The BEGIN rides this exchange when nothing has begun the transaction yet. When a command
            // is begining it at this moment, wait for that instead: one BEGIN per transaction.
            if (!transaction.IsStarted && !transaction.TryClaimStart(out claim, out Task? pending) && pending is not null)
                await pending.ConfigureAwait(false);

            string endpoint = transaction.Endpoint ?? ChooseEndpoint(batch);
            string database = builder.GetDatabase();
            operation?.SetEndpoint(endpoint);

            // Each statement's route entry is read before the exchange, pinned or not, for the same
            // reason a lone command reads it: the reply's advice refreshes the route only if the entry
            // has not moved since, so a late reply never overwrites what a faster one learned.
            CamusStatementRouter? router = builder.Router;
            long[] observed = new long[batch.Length];
            TransportPipelineStatement[] statements = new TransportPipelineStatement[batch.Length];
            for (int i = 0; i < batch.Length; i++)
            {
                statements[i] = await batch[i].Command.BuildPipelineStatementAsync(batch[i].AsReader, endpoint, cancellationToken).ConfigureAwait(false);
                router?.SelectEndpoint(database, statements[i].Sql, batch[i].Command.PipelineRouteKind(batch[i].AsReader), out observed[i]);
            }

            TransportPipelineRequest request = new()
            {
                Endpoint = endpoint,
                Database = database,
                Start = claim is not null ? transaction.Options : null,
                TxnIdPT = claim is null ? transaction.TxnIdPT : null,
                TxnIdCounter = claim is null ? transaction.TxnIdCounter : null,
                StreamSlot = claim is null ? transaction.StreamSlot : null,
                Statements = statements,
                Commit = commit,
                TimeoutSeconds = TimeoutSeconds(batch),
            };

            PipelineTransportResult result = await builder.GetTransport().ExecutePipelineAsync(request, cancellationToken).ConfigureAwait(false);
            exchanges += result.Exchanges;

            // 1 when the send travelled as one exchange; more when the transport sent one step at a time.
            operation?.Activity?.SetTag("camusdb.pipeline.exchanges", result.Exchanges);

            if (claim is not null)
            {
                if (result.Started is { } started)
                {
                    transaction.SeatStart(started, endpoint);
                    claim.TrySetResult();
                }
                else
                {
                    Exception failure = result.StartFailure ?? new CamusException("CADB0000", "The transaction did not begin");
                    claim.TrySetException(failure);
                    Observe(claim.Task);
                }
                claim = null;
            }

            for (int i = 0; i < batch.Length; i++)
            {
                PipelineStatementOutcome outcome = result.Statements[i];
                batch[i].Settle(outcome);
                if (outcome.Failure is not null && LastFailedStatement < 0 && result.StartFailure is null)
                    LastFailedStatement = i;

                // A pipelined statement teaches the router what a lone one would: without this the
                // first frame of every transaction starts on the pool's rotation, two thirds of them
                // on a follower, and every statement of the transaction is forwarded from there.
                CamusRoutingAdvice? advice = outcome.Query?.Routing ?? outcome.NonQuery?.Routing;
                if (advice is not null)
                    router?.Learn(database, statements[i].Sql, batch[i].Command.PipelineRouteKind(batch[i].AsReader), endpoint, advice, observed[i]);
            }

            if (commit && result.Committed)
                transaction.MarkCommitted(result.CommitTimestamp);

            if (result.FirstFailure is { } first)
                ExceptionDispatchInfo.Capture(first).Throw();

            operation?.Complete();
        }
        catch (Exception ex)
        {
            operation?.Fail(ex);

            // A failure before or of the exchange itself: nothing has been settled, so settle it all
            // with the one failure, the claim included, so no caller waits forever.
            if (claim is not null)
            {
                claim.TrySetException(ex);
                Observe(claim.Task);
            }
            foreach (Queued item in batch)
                item.Fail(ex);
            throw;
        }
        finally
        {
            sending = false;
        }
    }

    /// <summary>
    /// Where a transaction that is not begun yet begins: the first statement's learned route when the
    /// connection routes, the pool's rotation otherwise — the same choice a lone first statement makes.
    /// </summary>
    private string ChooseEndpoint(Queued[] batch)
    {
        if (builder.Router is { } router && batch.Length > 0)
        {
            CamusRouteOpKind kind = batch[0].Command.PipelineRouteKind(batch[0].AsReader);
            if (router.SelectEndpoint(builder.GetDatabase(), batch[0].Command.StatementText, kind, out _) is { } learned)
                return learned;
        }

        return builder.GetEndpoint();
    }

    private static void Observe(Task task) => _ = task.Exception;

    /// <summary>
    /// The timeout of a send: the largest <see cref="CamusCommand.CommandTimeout"/> of its statements,
    /// because the send runs all of them, or 0 (no limit) when one of them has none. A send with no
    /// statement, a commit alone, uses the connection's timeout. A command takes the connection's timeout
    /// when it is created, so a send of such commands uses it too.
    /// </summary>
    private int TimeoutSeconds(Queued[] batch)
    {
        if (batch.Length == 0)
            return builder.CommandTimeout;

        int timeout = 0;
        foreach (Queued item in batch)
        {
            int seconds = item.Command.CommandTimeout;
            if (seconds <= 0)
                return 0;
            timeout = Math.Max(timeout, seconds);
        }

        return timeout;
    }

    private static string[] StatementTexts(Queued[] batch)
    {
        string[] texts = new string[batch.Length];
        for (int i = 0; i < batch.Length; i++)
            texts[i] = batch[i].Command.StatementText;
        return texts;
    }

    /// <summary>One queued statement and the completion its caller holds.</summary>
    private sealed class Queued
    {
        public readonly CamusCommand Command;
        public readonly bool AsReader;
        public readonly TaskCompletionSource<CamusDataReader>? Reader;
        public readonly TaskCompletionSource<int>? Count;

        public Queued(CamusCommand command, bool asReader)
        {
            Command = command;
            AsReader = asReader;
            if (asReader)
                Reader = new TaskCompletionSource<CamusDataReader>(TaskCreationOptions.RunContinuationsAsynchronously);
            else
                Count = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        public void Settle(PipelineStatementOutcome outcome)
        {
            if (outcome.Failure is { } failure)
            {
                Fail(failure);
                return;
            }

            if (Reader is not null)
            {
                if (outcome.Query is { } query)
                {
                    Command.LastCacheMetadata = query.CacheMetadata;
                    Reader.TrySetResult(new CamusDataReader(query.ResultSet, query.CacheMetadata));
                }
                else if (outcome.NonQuery is { } written)
                {
                    Reader.TrySetResult(written.Returning is { } returning
                        ? new CamusDataReader(CamusRowSource.Buffered(returning, written.AffectedRows)) { Warning = written.Warning }
                        : new CamusDataReader(written.AffectedRows) { Warning = written.Warning });
                }
                else
                {
                    Fail(new CamusException("CADB0000", "The statement was not answered"));
                }
                return;
            }

            if (outcome.NonQuery is { } result)
                Count!.TrySetResult(result.AffectedRows);
            else if (outcome.Query is { } rows)
                Count!.TrySetResult(rows.ResultSet.RowCount);
            else
                Fail(new CamusException("CADB0000", "The statement was not answered"));
        }

        /// <summary>Faults the caller's task and marks the fault observed: a caller that awaits only
        /// the send, which throws the same failure, must not be charged with an unobserved one.</summary>
        public void Fail(Exception failure)
        {
            if (Reader is not null)
            {
                Reader.TrySetException(failure);
                _ = Reader.Task.Exception;
            }
            else
            {
                Count!.TrySetException(failure);
                _ = Count.Task.Exception;
            }
        }
    }
}
