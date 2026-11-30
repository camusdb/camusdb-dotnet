
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Client.Transport;

/// <summary>
/// The wire protocol a <see cref="CamusConnection"/> speaks to the server. Selected per connection via
/// the <c>Protocol=</c> connection-string key; defaults to <see cref="Rest"/> when the key is absent or
/// unrecognized.
/// </summary>
public enum CamusProtocol
{
    /// <summary>The REST/JSON HTTP API (default). Talks to the <c>execute-sql-*</c> endpoints.</summary>
    Rest = 0,

    /// <summary>The gRPC API (<c>CamusSql</c> service). Requires the endpoint to address the gRPC port.</summary>
    Grpc = 1,
}

/// <summary>
/// A protocol-neutral SQL request handed to an <see cref="ICamusTransport"/>. Carries everything the
/// transport needs to run one <c>SELECT</c>/<c>DML</c>/<c>DDL</c> statement: the resolved endpoint, the
/// database, the SQL text, bound parameters, and either the explicit transaction handle to join or the
/// autocommit concurrency options to begin the statement's own short transaction with.
/// </summary>
internal sealed class TransportSqlRequest
{
    public required string Endpoint { get; init; }

    public required string Database { get; init; }

    public required string Sql { get; init; }

    public IReadOnlyDictionary<string, ColumnValue>? Parameters { get; init; }

    /// <summary>Explicit transaction to resume. When set (together with <see cref="TxnIdCounter"/>) the
    /// statement joins that transaction and <see cref="AutocommitOptions"/> is ignored.</summary>
    public long? TxnIdPT { get; init; }

    public uint? TxnIdCounter { get; init; }

    /// <summary>Concurrency options for the autocommit transaction begun for this statement, applied only
    /// when there is no explicit transaction. Null on the read-query path (no locking mode).</summary>
    public CamusTransactionOptions? AutocommitOptions { get; init; }

    /// <summary>Opaque transport routing hint. For the gRPC batching transport this is the reserved
    /// <c>BatchExecute</c> stream slot a transaction's ops pin to (so the server orders them); the REST
    /// transport ignores it. Null for autocommit statements (the transport picks a stream freely).</summary>
    public int? StreamSlot { get; init; }

    public int TimeoutSeconds { get; init; }

    /// <summary>
    /// Run this statement as a prepared execution: the transport registers <see cref="Sql"/> once (or
    /// reuses a registration it already holds), then sends only the handle and the parameter values in
    /// the server's published binding order, so neither the SQL nor the parameter names travel again.
    ///
    /// <para>A hint, not a demand. Everything about how a handle is scoped, invalidated and replayed is
    /// the transport's business, and a transport that cannot prepare this statement — no server support,
    /// a full server-side cap — runs it inline instead, with identical semantics. The ADO layer only
    /// decides that the statement is worth preparing.</para>
    /// </summary>
    public bool Prepared { get; init; }

    /// <summary>
    /// Highest routing-metadata version the caller accepts on this statement's response; 0 — the
    /// default — asks for none and keeps the exact pre-routing wire shape. Set by the ADO layer
    /// only for unpinned statements of a routing-enabled connection; the transport forwards it
    /// verbatim on both protocols.
    /// </summary>
    public int RoutingAcceptVersion { get; init; }

    /// <summary>
    /// Ask the non-query endpoint for the row count only, without the rows of an <c>INSERT</c>,
    /// <c>UPDATE</c> or <c>DELETE</c> with a RETURNING list. The server still checks the RETURNING list and the SELECT privilege
    /// it needs. A statement without RETURNING is not affected, so the ADO layer can set it on every
    /// <c>ExecuteNonQuery</c>. The query endpoints refuse it, so only the non-query path sets it.
    /// </summary>
    public bool DiscardReturningRows { get; init; }

    public bool HasTransaction => TxnIdPT.HasValue && TxnIdCounter.HasValue;
}

/// <summary>
/// A protocol-neutral row insert handed to an <see cref="ICamusTransport"/>. The typed row-level
/// insert (<see cref="CamusInsertCommand"/>) names a table and a column-to-value map rather than SQL
/// text, so it cannot ride <see cref="TransportSqlRequest"/> — but it is otherwise an ordinary
/// statement, and goes through the same transport (and therefore the same authorization, endpoint
/// health and error translation) as everything else.
/// </summary>
internal sealed class TransportInsertRequest
{
    public required string Endpoint { get; init; }

    public required string Database { get; init; }

    public required string Table { get; init; }

    /// <summary>The row, keyed by column name. Values are typed wire objects, never SQL text.</summary>
    public IReadOnlyDictionary<string, ColumnValue>? Values { get; init; }

    /// <summary>Explicit transaction to join; see <see cref="TransportSqlRequest.TxnIdPT"/>.</summary>
    public long? TxnIdPT { get; init; }

    public uint? TxnIdCounter { get; init; }

    /// <summary>See <see cref="TransportSqlRequest.StreamSlot"/>.</summary>
    public int? StreamSlot { get; init; }

    public int TimeoutSeconds { get; init; }

    public bool HasTransaction => TxnIdPT.HasValue && TxnIdCounter.HasValue;
}

/// <summary>A statement registered with the server: the placeholder names it declares, in binding order,
/// verbatim including the leading <c>@</c>.</summary>
internal sealed class PreparedStatementInfo(IReadOnlyList<string> parameterNames)
{
    public IReadOnlyList<string> ParameterNames { get; } = parameterNames;
}

/// <summary>Identity of a transaction the server minted for <see cref="ICamusTransport.StartTransactionAsync"/>,
/// plus the opaque stream slot (gRPC batching) the transaction's later ops must pin to. <see cref="StreamSlot"/>
/// is null for transports that don't pin (REST).</summary>
internal readonly struct StartTransactionResult(long txnIdPT, uint txnIdCounter, int? streamSlot = null)
{
    public long TxnIdPT { get; } = txnIdPT;

    public uint TxnIdCounter { get; } = txnIdCounter;

    public int? StreamSlot { get; } = streamSlot;
}

/// <summary>The decoded result of a query plus any server-reported cache metadata (REST only; gRPC has
/// no cache-metadata channel and leaves it null).</summary>
internal sealed class QueryTransportResult(
    CamusResultSet resultSet, CamusCacheMetadata? cacheMetadata, CamusRoutingAdvice? routing = null)
{
    public CamusResultSet ResultSet { get; } = resultSet;

    public CamusCacheMetadata? CacheMetadata { get; } = cacheMetadata;

    /// <summary>Routing advice the response carried, or null — absent unless the request set
    /// <see cref="TransportSqlRequest.RoutingAcceptVersion"/> and the statement produced advice.</summary>
    public CamusRoutingAdvice? Routing { get; } = routing;
}

/// <summary>
/// The result of a non-query statement: the affected-row count plus any routing advice the
/// response carried. An envelope rather than a bare <see cref="int"/> so advisory response
/// metadata has somewhere to travel without a second channel.
/// </summary>
internal sealed class NonQueryTransportResult(
    int affectedRows, CamusRoutingAdvice? routing = null, CamusResultSet? returning = null, string? warning = null)
{
    public int AffectedRows { get; } = affectedRows;

    /// <summary>
    /// The warning the server sent with a statement that succeeded, or null. Today the server sends one
    /// for a time-travel copy (<c>INSERT … SELECT … AS OF SYSTEM TIME</c>) that inserted no rows: the
    /// history at that snapshot can be reclaimed already. See <see cref="CamusCommand.LastWarning"/>.
    /// </summary>
    public string? Warning { get; } = warning;

    /// <inheritdoc cref="QueryTransportResult.Routing"/>
    public CamusRoutingAdvice? Routing { get; } = routing;

    /// <summary>
    /// The rows of an <c>INSERT</c>, <c>UPDATE</c> or <c>DELETE</c> with a RETURNING list, one for each
    /// written row. An <c>INSERT</c> returns them in insert order; an <c>UPDATE</c> (the new row) or a
    /// <c>DELETE</c> (the deleted row) returns them in no defined order. Null for a statement without
    /// RETURNING and for a request that set <see cref="TransportSqlRequest.DiscardReturningRows"/>. Not
    /// null, with no rows, when the statement wrote no rows.
    /// </summary>
    public CamusResultSet? Returning { get; } = returning;
}

/// <summary>
/// The result of a DDL statement: whether the server reported success, the rows the statement wrote,
/// and the warning it sent with the statement, or null. Today the server sends a warning for a
/// <c>CREATE TABLE … AS SELECT … AS OF SYSTEM TIME</c> that copied no rows. See
/// <see cref="NonQueryTransportResult.Warning"/>.
/// </summary>
internal sealed class DdlTransportResult(bool success, string? warning = null, int affectedRows = 0)
{
    public bool Success { get; } = success;

    public string? Warning { get; } = warning;

    /// <summary>The rows the statement wrote: the copied rows of a <c>CREATE TABLE … AS SELECT</c>, and
    /// zero for every other DDL statement, which writes no rows. <c>DdlReply.affected_rows</c> over gRPC,
    /// <c>rows</c> over REST.</summary>
    public int AffectedRows { get; } = affectedRows;

    /// <summary>The server's warning field, with an empty value read as no warning: proto3 sends an
    /// unset string as empty.</summary>
    public static string? WarningOf(string? field) => string.IsNullOrEmpty(field) ? null : field;
}

/// <summary>What one pipelined statement produces: a result set, or an affected-row count.</summary>
internal enum PipelineStatementKind
{
    Query,
    NonQuery,
}

/// <summary>
/// One statement of a <see cref="TransportPipelineRequest"/>. The transaction it joins is the
/// pipeline's, so it carries no handle of its own; everything else is what a
/// <see cref="TransportSqlRequest"/> carries for a statement inside a transaction.
/// </summary>
internal sealed class TransportPipelineStatement
{
    public required PipelineStatementKind Kind { get; init; }

    public required string Sql { get; init; }

    public IReadOnlyDictionary<string, ColumnValue>? Parameters { get; init; }

    /// <inheritdoc cref="TransportSqlRequest.Prepared"/>
    public bool Prepared { get; init; }

    /// <inheritdoc cref="TransportSqlRequest.DiscardReturningRows"/>
    public bool DiscardReturningRows { get; init; }

    /// <inheritdoc cref="TransportSqlRequest.RoutingAcceptVersion"/>
    public int RoutingAcceptVersion { get; init; }
}

/// <summary>
/// Several statements of one transaction handed to an <see cref="ICamusTransport"/> together, to be
/// answered together: optionally the transaction's <c>BEGIN</c> first, then the statements in order,
/// then optionally a commit that happens only if every statement succeeded. A transport that can send
/// the whole request as one exchange does (gRPC, to a server that reads the pipeline contract); any
/// other runs it one exchange per step with the same outcome shape, so the caller never has to know.
/// </summary>
internal sealed class TransportPipelineRequest
{
    public required string Endpoint { get; init; }

    public required string Database { get; init; }

    /// <summary>The options of the transaction to begin as the pipeline's first step, or null when the
    /// transaction identified by <see cref="TxnIdPT"/> / <see cref="TxnIdCounter"/> is already begun.</summary>
    public CamusTransactionOptions? Start { get; init; }

    /// <summary>The transaction every statement joins, when it is begun already; see <see cref="Start"/>.</summary>
    public long? TxnIdPT { get; init; }

    public uint? TxnIdCounter { get; init; }

    /// <inheritdoc cref="TransportSqlRequest.StreamSlot"/>
    public int? StreamSlot { get; init; }

    public required IReadOnlyList<TransportPipelineStatement> Statements { get; init; }

    /// <summary>Commit the transaction after the statements — only if every one of them succeeded.</summary>
    public bool Commit { get; init; }

    public int TimeoutSeconds { get; init; }

    public bool HasTransaction => TxnIdPT.HasValue && TxnIdCounter.HasValue;
}

/// <summary>The outcome of one pipelined statement: exactly one of the three is set.</summary>
internal sealed class PipelineStatementOutcome
{
    public QueryTransportResult? Query { get; init; }

    public NonQueryTransportResult? NonQuery { get; init; }

    public Exception? Failure { get; init; }

    public static PipelineStatementOutcome Failed(Exception failure) => new() { Failure = failure };
}

/// <summary>
/// What a <see cref="TransportPipelineRequest"/> came back with, step by step. A failed step is reported
/// here rather than thrown, because the steps after it were still answered (by the server, or by the
/// transport on its behalf) and the caller owns one result per statement. Only a failure of the whole
/// call — cancellation, a timeout, a transport fault before anything was sent — is thrown.
/// </summary>
internal sealed class PipelineTransportResult
{
    /// <summary>The transaction the pipeline began, when <see cref="TransportPipelineRequest.Start"/> was
    /// set and the <c>BEGIN</c> succeeded.</summary>
    public StartTransactionResult? Started { get; init; }

    /// <summary>Why the <c>BEGIN</c> failed. Every statement and the commit then carry the same failure,
    /// and nothing ran.</summary>
    public Exception? StartFailure { get; init; }

    public required IReadOnlyList<PipelineStatementOutcome> Statements { get; init; }

    /// <summary>True when the pipeline asked for a commit and the transaction committed.</summary>
    public bool Committed { get; init; }

    /// <summary>The commit timestamp of the transaction when <see cref="Committed"/> is true. Null when
    /// the transaction wrote nothing, and when the server is older than the field.</summary>
    public CamusHlcTimestamp? CommitTimestamp { get; init; }

    /// <summary>Why the commit did not happen: the first failed step, or the commit's own failure.
    /// Null when no commit was asked for, or it succeeded.</summary>
    public Exception? CommitFailure { get; init; }

    /// <summary>Stream messages (gRPC) or HTTP round trips this pipeline cost — the number the
    /// pipeline exists to lower.</summary>
    public int Exchanges { get; init; }

    /// <summary>The first thing that went wrong, in step order, or null.</summary>
    public Exception? FirstFailure
    {
        get
        {
            if (StartFailure is not null)
                return StartFailure;

            foreach (PipelineStatementOutcome outcome in Statements)
            {
                if (outcome.Failure is not null)
                    return outcome.Failure;
            }

            return CommitFailure;
        }
    }
}
