/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;

namespace CamusDB.EntityFrameworkCore;

/// <summary>
/// The command before an edition block. It ends the open transaction and sends nothing.
/// </summary>
/// <remarks>
/// <para>EF Core has no command that commits the migration transaction. It commits the transaction before a
/// command that suppresses it, and it begins a new one for the next command. An edition block needs that for two
/// reasons:</para>
/// <list type="bullet">
/// <item><c>BEGIN EDITION</c> must be the first schema statement of its transaction, and the same migration can
/// have steps before it.</item>
/// <item>The row of <c>__EFMigrationsHistory</c> cannot be in the block, because the server refuses a row write
/// there (<c>CADB0538</c>). When a migration has a command that suppresses the transaction, EF Core also writes
/// the history row outside it, so it commits the block first.</item>
/// </list>
/// <para>The text is a SQL comment. It shows in the log and in a generated script, between the <c>COMMIT</c> and
/// the next <c>BEGIN</c>.</para>
/// </remarks>
internal sealed class EditionBoundaryCommand(IRelationalCommand comment, DbContext? context, IRelationalCommandDiagnosticsLogger logger)
    : MigrationCommand(comment, context, logger, transactionSuppressed: true)
{
    public const string Text = "-- An edition block starts: it is a transaction of its own";

    public override int ExecuteNonQuery(
        IRelationalConnection connection,
        IReadOnlyDictionary<string, object?>? parameterValues = null)
        => 0;

    public override Task<int> ExecuteNonQueryAsync(
        IRelationalConnection connection,
        IReadOnlyDictionary<string, object?>? parameterValues = null,
        CancellationToken cancellationToken = default)
        => Task.FromResult(0);
}
