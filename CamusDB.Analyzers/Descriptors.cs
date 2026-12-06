/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.CodeAnalysis;

namespace CamusDB.Analyzers;

/// <summary>
/// The diagnostics of the CamusDB analyzers. The IDs keep the numbers of the rule proposal, so the gaps
/// (CAMUS001–003, 006–013) are rules that a later release can add.
/// </summary>
internal static class Descriptors
{
    public const string Category = "CamusDB";

    private const string HelpBase = "https://github.com/camusdb/camusdb-dotnet/blob/main/docs/analyzers.md#";

    public static readonly DiagnosticDescriptor SideEffectInRetriedDelegate = new(
        id: "CAMUS004",
        title: "Side effect in a retried transaction delegate",
        messageFormat: "'{0}' runs again each time this delegate is retried; move it after the last database operation, or out of the delegate",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "SerializableRetryHelper.ExecuteAutocommitAsync and the EF Core execution strategy run the whole delegate again after a transaction conflict. "
            + "A call that changes something outside the database, such as an HTTP request, an email or a queue message, then occurs one time for each attempt. "
            + "The rollback of the transaction does not undo it.",
        helpLinkUri: HelpBase + "camus004");

    public static readonly DiagnosticDescriptor UnsupportedIsolationLevel = new(
        id: "CAMUS005",
        title: "Unsupported transaction isolation level",
        messageFormat: "CamusDB does not support isolation level '{0}'; use ReadCommitted, Serializable, Snapshot or Unspecified",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "CamusConnection throws NotSupportedException when a transaction begins with an isolation level other than "
            + "ReadCommitted, Serializable, Snapshot or Unspecified.",
        helpLinkUri: HelpBase + "camus005");

    public static readonly DiagnosticDescriptor SwallowedTransactionException = new(
        id: "CAMUS014",
        title: "Exception caught and not rethrown in a transaction",
        messageFormat: "This catch clause does not rethrow the exception: {0}",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "A catch clause that does not rethrow hides a failed database operation. In a retried delegate, the retry helper does not see the conflict, "
            + "so no retry occurs. Before a commit, the commit fails, or it commits only part of the work.",
        helpLinkUri: HelpBase + "camus014");

    public static readonly DiagnosticDescriptor TransactionScopeNotSupported = new(
        id: "CAMUS015",
        title: "CamusDB commands do not join a TransactionScope",
        messageFormat: "CamusDB commands do not join this TransactionScope: each command commits when it runs, and the scope cannot roll it back; use a CamusDB transaction",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "CamusDB.Client does not enlist in System.Transactions. A command in a TransactionScope runs outside the scope, "
            + "and a scope that is disposed without Complete() does not roll the command back.",
        helpLinkUri: HelpBase + "camus015");

    public static readonly DiagnosticDescriptor RetryLoopOuterTransaction = new(
        id: "CAMUS016",
        title: "Retry loop uses a transaction that begins outside the loop",
        messageFormat: "The retry loop uses transaction '{0}', which begins outside the loop; begin a new transaction in each attempt",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "After a conflict the server aborts the transaction. A retry must replay the work from BEGIN in a new transaction. "
            + "A loop that retries on the same transaction replays only the failed statements, on a transaction that no longer exists.",
        helpLinkUri: HelpBase + "camus016");

    public static readonly DiagnosticDescriptor CommitAfterPipelineCommit = new(
        id: "CAMUS017",
        title: "Transaction committed after its pipeline committed it",
        messageFormat: "A pipeline already committed transaction '{0}'; this commit throws InvalidOperationException",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "CamusPipeline.CommitAsync sends the queued statements and the commit of the transaction in one exchange. "
            + "A later Commit or CommitAsync on the same transaction throws InvalidOperationException.",
        helpLinkUri: HelpBase + "camus017");
}
