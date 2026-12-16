/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.EntityFrameworkCore.Migrations.Operations;

namespace CamusDB.EntityFrameworkCore;

/// <summary>
/// <c>BEGIN EDITION 'name' [WITH (DEADLINE = '…')]</c>: the start of an edition block. Every later step of the
/// migration belongs to the block. Added by
/// <see cref="CamusEditionMigrationExtensions.BeginEdition"/>.
/// </summary>
public sealed class BeginEditionOperation : MigrationOperation
{
    /// <summary>The name of the new edition. A client selects it with <c>Database=shop@name</c>.</summary>
    public required string Name { get; init; }

    /// <summary>
    /// How long the previous edition takes requests, from the time of the statement. Null sets no deadline.
    /// </summary>
    public TimeSpan? Deadline { get; init; }
}
