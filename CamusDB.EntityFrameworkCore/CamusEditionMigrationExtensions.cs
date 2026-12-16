/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.EntityFrameworkCore.Migrations.Operations.Builders;

namespace CamusDB.EntityFrameworkCore;

/// <summary>
/// Migration steps of a schema edition. An edition is a named version of the schema, so the old and the new
/// version of an application can use one database during a deploy.
/// </summary>
/// <remarks>
/// <para><c>dotnet ef migrations add</c> generates none of these calls. Add <see cref="BeginEdition"/> as the
/// first step of the generated <c>Up</c>, and add the expressions to the steps that need them.</para>
///
/// <para>An expression is SQL text that goes to the server as it is. It can read the columns of the same row
/// only. The server checks it when the statement runs.</para>
/// </remarks>
public static class CamusEditionMigrationExtensions
{
    /// <summary>
    /// Starts an edition block: the later steps of this migration create the edition <paramref name="name"/>,
    /// and the previous edition keeps the old names, types and columns. The edition becomes active when the
    /// block commits, at the end of the migration.
    /// </summary>
    /// <param name="name">
    /// The name of the edition: ASCII letters, digits and underscore. The database never uses a name again,
    /// also after the rollback of the edition.
    /// </param>
    /// <param name="deadline">
    /// How long the previous edition takes requests, from the time of the statement. After that, a request for
    /// the previous edition fails with <c>CADB0858</c>. Null sets no deadline.
    /// </param>
    /// <remarks>
    /// <para>The block is one transaction. The provider commits the transaction before the block, and it
    /// commits the block before EF Core writes the row in <c>__EFMigrationsHistory</c>, because the server
    /// refuses a row write in the block (<c>CADB0538</c>).</para>
    ///
    /// <para>Every step of the block stays in that transaction. The server refuses a step that an edition block
    /// does not accept, and then nothing of the block applies. A step that suppresses the transaction would end
    /// the block in the middle, so the provider refuses to generate such a migration.</para>
    /// </remarks>
    public static OperationBuilder<BeginEditionOperation> BeginEdition(
        this MigrationBuilder migrationBuilder,
        string name,
        TimeSpan? deadline = null)
    {
        ArgumentNullException.ThrowIfNull(migrationBuilder);
        ArgumentException.ThrowIfNullOrEmpty(name);

        // The name goes into a string literal of the statement, so this rule also keeps a quote out of it.
        if (!name.All(c => char.IsAsciiLetterOrDigit(c) || c == '_'))
            throw new ArgumentException(
                $"'{name}' is not an edition name. An edition name has ASCII letters, digits and underscore only.", nameof(name));

        if (deadline is { } value && value <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(deadline), value, "The deadline must be longer than zero.");

        BeginEditionOperation operation = new() { Name = name, Deadline = deadline };
        migrationBuilder.Operations.Add(operation);

        return new OperationBuilder<BeginEditionOperation>(operation);
    }

    /// <summary>
    /// Emits <c>ADD COLUMN … USING (sql)</c>. A write of the previous edition, which does not see the column,
    /// stores the value of <paramref name="sql"/> in it. The statement also fills the column of each row that
    /// exists.
    /// </summary>
    public static OperationBuilder<AddColumnOperation> Using(this OperationBuilder<AddColumnOperation> operation, string sql)
        => operation.Annotation(CamusAnnotationNames.EditionUsing, Expression(sql));

    /// <summary>
    /// Emits the <c>USING (sql)</c> clause of <c>ALTER COLUMN … TYPE</c> or <c>ALTER COLUMN … SET NOT NULL</c>.
    /// It computes the value of the new column from a row of the previous edition. A change of type also needs
    /// <see cref="DownUsing(AlterOperationBuilder{AlterColumnOperation}, string)"/>.
    /// </summary>
    public static AlterOperationBuilder<AlterColumnOperation> Using(this AlterOperationBuilder<AlterColumnOperation> operation, string sql)
        => operation.Annotation(CamusAnnotationNames.EditionUsing, Expression(sql));

    /// <summary>
    /// Emits the <c>DOWN USING (sql)</c> clause of <c>ALTER COLUMN … TYPE</c> or <c>ALTER COLUMN … SET NOT
    /// NULL</c>. It computes the value of the old column from a row of the new edition. For <c>SET NOT NULL</c>
    /// it is optional: without it, the old column takes the value of the new one.
    /// </summary>
    public static AlterOperationBuilder<AlterColumnOperation> DownUsing(this AlterOperationBuilder<AlterColumnOperation> operation, string sql)
        => operation.Annotation(CamusAnnotationNames.EditionDownUsing, Expression(sql));

    /// <summary>
    /// Emits <c>DROP COLUMN … DOWN USING (sql)</c>. A write of the new edition, which does not see the column,
    /// stores the value of <paramref name="sql"/> in it for the previous edition. A <c>NOT NULL</c> column with
    /// no default needs it.
    /// </summary>
    public static OperationBuilder<DropColumnOperation> DownUsing(this OperationBuilder<DropColumnOperation> operation, string sql)
        => operation.Annotation(CamusAnnotationNames.EditionDownUsing, Expression(sql));

    private static string Expression(string sql)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);
        return sql;
    }
}
