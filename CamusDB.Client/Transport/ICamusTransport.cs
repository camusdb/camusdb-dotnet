
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Client.Transport;

/// <summary>
/// The transport seam between the ADO.NET surface (<see cref="CamusConnection"/>, <see cref="CamusCommand"/>,
/// <see cref="CamusTransaction"/>) and the wire protocol. One implementation speaks REST/JSON
/// (<see cref="RestTransport"/>), another speaks gRPC (<see cref="GrpcTransport"/>); the ADO layer is
/// transport-agnostic and works entirely in CamusDB domain types (<see cref="CamusResultSet"/>,
/// <see cref="ColumnValue"/>, <see cref="CamusBranchRow"/>) regardless of which is chosen.
///
/// <para>Every method performs exactly one round-trip and translates protocol-level failures into
/// <see cref="CamusException"/> (carrying the server's <c>CADBxxxx</c> code). Protocol-agnostic retry
/// policies — the CADB0509 finalize loop, the transient create-database loop — stay in the ADO layer, so
/// each transport call is a single attempt.</para>
/// </summary>
internal interface ICamusTransport
{
    /// <summary>The protocol this transport implements. Used mainly by tests and diagnostics.</summary>
    CamusProtocol Protocol { get; }

    /// <summary>Begins an explicit transaction and returns the server-minted handle.</summary>
    Task<StartTransactionResult> StartTransactionAsync(
        string endpoint, string database, CamusTransactionOptions options, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>Commits (<paramref name="commit"/> = true) or rolls back the transaction identified by the
    /// handle. A single attempt — the caller owns the CADB0509 finalize-retry loop. <paramref name="streamSlot"/>
    /// is the slot returned by <see cref="StartTransactionAsync"/> (gRPC pins the finalize to the same
    /// stream as the transaction's statements); REST ignores it.
    ///
    /// <para>Returns the commit timestamp of the transaction on a commit. Returns null on a rollback,
    /// for a transaction that wrote nothing, and when the server is older than the field.</para>
    ///
    /// <para>Throws <see cref="TimeoutException"/> (see <see cref="FinalizeTimeout.Create"/>) when no answer
    /// arrives within <paramref name="timeoutSeconds"/> and the caller did not cancel. The server can
    /// still finalize the transaction after that, so the outcome is unknown, unlike a
    /// <see cref="CamusException"/>, which carries the server's answer.</para></summary>
    Task<CamusHlcTimestamp?> FinalizeTransactionAsync(
        bool commit, string endpoint, string database, long txnIdPT, uint txnIdCounter, int? streamSlot, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>Runs a <c>SELECT</c> and returns its decoded result set (schema + rows) plus cache metadata.</summary>
    Task<QueryTransportResult> ExecuteQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// Runs a <c>SELECT</c> and returns a <see cref="CamusRowSource"/> whose rows are pulled incrementally
    /// as the caller advances, so a large result never materializes client-side. REST streams the
    /// <c>/execute-sql-query-stream</c> NDJSON body row-by-row; gRPC streams the server-streaming
    /// <c>ExecuteQuery</c> RPC message by message. Because rows can reach the client before an autocommit transaction commits,
    /// the streaming path forfeits the buffered path's transparent serializable retry — a late conflict is
    /// surfaced as a <see cref="CamusException"/> while reading.
    /// </summary>
    Task<CamusRowSource> ExecuteQueryStreamAsync(TransportSqlRequest request, CancellationToken cancellationToken);

    /// <summary>Runs an <c>INSERT</c>/<c>UPDATE</c>/<c>DELETE</c> and returns the affected-row count
    /// plus any routing advice the response carried (absent unless the request negotiated it).</summary>
    Task<NonQueryTransportResult> ExecuteNonQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// Runs several statements of one transaction — optionally its <c>BEGIN</c> first and a commit last —
    /// and answers them together. A transport that can send the request as one exchange does; any
    /// other runs it one exchange per step (<see cref="SequentialPipeline"/>). A failed step is
    /// reported in the result, not thrown, because every step gets an outcome; only a failure of the
    /// whole call is thrown. Not "exactly one round-trip" like the other methods, by design: the
    /// exchange count is the result's to report.
    /// </summary>
    Task<PipelineTransportResult> ExecutePipelineAsync(TransportPipelineRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// Inserts one row through the server's typed row-level surface — the same operation
    /// <c>INSERT INTO</c> performs, expressed as a table plus a column-to-value map instead of SQL text.
    /// Returns the affected-row count.
    /// </summary>
    Task<int> InsertAsync(TransportInsertRequest request, CancellationToken cancellationToken);

    /// <summary>Runs a DDL statement (<c>CREATE</c>/<c>ALTER</c>/<c>DROP TABLE</c>, indexes). Returns success,
    /// and the warning the server sent with the statement, if any.</summary>
    Task<DdlTransportResult> ExecuteDdlAsync(TransportSqlRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// Registers <paramref name="sql"/> as a prepared statement and returns the placeholder names in
    /// binding order, or reuses a registration this transport already holds for it.
    ///
    /// <para>Callers do not receive a handle. A handle's lifetime is a property of the transport that
    /// minted it — a gRPC handle dies with its stream, a REST handle with an idle timeout or a node
    /// restart — so it stays inside, where it can be checked and renewed. What the caller gets is the
    /// statement's binding order and the knowledge that later executions carrying
    /// <see cref="TransportSqlRequest.Prepared"/> will be cheap.</para>
    ///
    /// <para>Idempotent per (endpoint, database, sql); concurrent first calls share one registration.</para>
    /// </summary>
    Task<PreparedStatementInfo> PrepareAsync(
        string endpoint, string database, string sql, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>
    /// Releases this transport's registration(s) for a statement, both locally and on the server.
    ///
    /// <para>Best-effort by contract: a handle whose stream, node or idle window is already gone was
    /// freed by the server anyway, so a failure here means the work was already done. Skipping it
    /// entirely is safe for the same reason — it exists so a long-lived client that cycles through many
    /// distinct statements stays under the server's caps instead of meeting them.</para>
    /// </summary>
    Task ClosePreparedAsync(string endpoint, string database, string sql, CancellationToken cancellationToken);

    /// <summary>Liveness check. Returns true when the server answers.</summary>
    Task<bool> PingAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>
    /// The disk, CPU and memory of the node at <paramref name="endpoint"/> (gRPC <c>GetNodeStats</c>,
    /// REST <c>GET /v1/admin/stats</c>). Needs a superuser or the MONITOR privilege when the server
    /// authenticates.
    /// </summary>
    Task<CamusNodeStats> GetNodeStatsAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>Creates a database. A single attempt — the caller owns the transient-retry loop.</summary>
    Task CreateDatabaseAsync(
        string endpoint, string database, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>Creates a copy-on-write branch database. A single attempt — the caller owns the retry loop.</summary>
    Task CreateBranchDatabaseAsync(
        string endpoint, string branchName, string sourceDatabaseName, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>Drops a database.</summary>
    Task DropDatabaseAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>Returns every transitive descendant of the database (SHOW BRANCHES semantics).</summary>
    Task<IReadOnlyList<CamusBranchRow>> ShowBranchesAsync(
        string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken);

    /// <summary>Returns the full ancestry chain of the database (SHOW ANCESTORS semantics).</summary>
    Task<IReadOnlyList<CamusBranchRow>> ShowAncestorsAsync(
        string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken);
}

/// <summary>The error of a commit or a rollback that got no answer in time, as
/// <see cref="ICamusTransport.FinalizeTransactionAsync"/> specifies it for every transport.</summary>
internal static class FinalizeTimeout
{
    public static TimeoutException Create(bool commit, string endpoint, int timeoutSeconds, Exception cause) =>
        new($"The {(commit ? "COMMIT" : "ROLLBACK")} sent to {endpoint} got no answer within {timeoutSeconds} s", cause);
}
