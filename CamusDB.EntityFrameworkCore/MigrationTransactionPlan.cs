/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.EntityFrameworkCore.Migrations.Operations;

namespace CamusDB.EntityFrameworkCore;

/// <summary>
/// Decides which commands of a migration run outside the migration transaction.
/// </summary>
/// <remarks>
/// <para>With <c>transactional_ddl_enabled</c> on, a schema statement in an explicit transaction becomes part
/// of that transaction, so a failed migration leaves nothing. The server still refuses some statements there
/// with <c>CADB0538</c>:</para>
/// <list type="bullet">
/// <item><c>ALTER SEQUENCE … RESTART</c>, <c>TRUNCATE</c> and <c>REWRITE STORAGE</c>, always.</item>
/// <item>A statement that reads every row of its table (an index, an <c>ADD COLUMN</c> with a value for each
/// row, a check, a <c>SET NOT NULL</c>, a foreign key), on a table that the transaction did not create, when
/// the transaction already changed that table or wrote rows to it. A foreign key has the same rule for the
/// table it references.</item>
/// </list>
/// <para>With the setting off, and on a server that predates it, a schema statement commits at once in a
/// transaction of its own. There, a schema statement on a table that the open transaction wrote rows to makes
/// the commit of that transaction fail with <c>CADB0502</c>. So a command also runs outside the transaction
/// when the transaction wrote rows to its table, whether or not it created the table.</para>
/// <para>EF Core commits the migration transaction before a command that suppresses it, and begins a new one
/// for the next command. Thus the tables that the transaction created, changed or wrote are forgotten at each
/// such command. A raw SQL step can do anything to any table, so after one every command that depends on a
/// table runs outside. An operation that this class cannot prove safe runs outside the transaction.</para>
/// </remarks>
internal sealed class MigrationTransactionPlan
{
    private readonly HashSet<MigrationOperation> outside = new(ReferenceEqualityComparer.Instance);

    /// <summary>The <c>AlterColumn</c> operations whose <c>SET STORAGE</c> command runs outside.</summary>
    private readonly HashSet<MigrationOperation> storageOutside = new(ReferenceEqualityComparer.Instance);

    private readonly HashSet<string> created = new(StringComparer.Ordinal);

    private readonly HashSet<string> changed = new(StringComparer.Ordinal);

    private readonly HashSet<string> written = new(StringComparer.Ordinal);

    /// <summary>True after a raw SQL step of the current transaction.</summary>
    private bool anything;

    private MigrationTransactionPlan()
    {
    }

    /// <summary>
    /// True for the plan of an edition block. Every command of the block is in its transaction, because a
    /// command outside it would commit the block in the middle, and the steps after it would change the
    /// schema that the previous edition uses. The server refuses a statement that a block does not accept,
    /// and then nothing of the block applies.
    /// </summary>
    public bool IsEditionBlock { get; private init; }

    /// <summary>The plan of an edition block: no command runs outside.</summary>
    public static MigrationTransactionPlan ForEditionBlock() => new() { IsEditionBlock = true };

    /// <summary>True when the command of <paramref name="operation"/> runs outside the migration transaction.</summary>
    public bool RunsOutside(MigrationOperation operation) => outside.Contains(operation);

    /// <summary>The same for the <c>SET STORAGE</c> command of an <c>AlterColumn</c>.</summary>
    public bool RunsStorageOutside(MigrationOperation operation) => storageOutside.Contains(operation);

    public static MigrationTransactionPlan Build(IReadOnlyList<MigrationOperation> operations, bool foreignKeysEnabled)
    {
        MigrationTransactionPlan plan = new();

        foreach (MigrationOperation operation in operations)
            plan.Add(operation, foreignKeysEnabled);

        return plan;
    }

    private void Add(MigrationOperation operation, bool foreignKeysEnabled)
    {
        switch (operation)
        {
            case CamusMigrationsSqlGenerator.CreateTableWithIndexesOperation folded:
                created.Add(folded.Table.Name);
                break;

            case CreateTableOperation table:
                created.Add(table.Name);
                break;

            case DropTableOperation drop:
                created.Remove(drop.Name);
                changed.Remove(drop.Name);
                written.Remove(drop.Name);
                break;

            case RenameTableOperation { NewName: { } newName } rename:
                Rename(created, rename.Name, newName);
                Rename(written, rename.Name, newName);
                changed.Remove(rename.Name);
                changed.Add(newName);
                break;

            case InsertDataOperation insert:
                written.Add(insert.Table);
                break;

            case UpdateDataOperation update:
                written.Add(update.Table);
                break;

            case DeleteDataOperation delete:
                written.Add(delete.Table);
                break;

            case SqlOperation { SuppressTransaction: true }:
                Boundary();
                break;

            case SqlOperation:
                anything = true;
                break;

            case AddColumnOperation column when CamusMigrationsSqlGenerator.NeedsNoRowWork(column):
                changed.Add(column.Table);
                break;

            case AddColumnOperation column:
                ReadsRows(column, column.Table);
                break;

            case CreateIndexOperation index:
                ReadsRows(index, index.Table);
                break;

            case AddUniqueConstraintOperation unique:
                ReadsRows(unique, unique.Table);
                break;

            case AddCheckConstraintOperation check:
                ReadsRows(check, check.Table);
                break;

            case AddForeignKeyOperation foreignKey when foreignKeysEnabled:
                ReadsRows(foreignKey, foreignKey.Table, foreignKey.PrincipalTable);
                break;

            case DropForeignKeyOperation foreignKey when foreignKeysEnabled:
                ChangesTable(foreignKey, foreignKey.Table);
                break;

            case DropCheckConstraintOperation check:
                ChangesTable(check, check.Table);
                break;

            case AlterColumnOperation alter:
                AddAlterColumn(alter);
                break;

            case RestartSequenceOperation restart:
                outside.Add(restart);
                Boundary();
                break;

            // Metadata of the table. A later statement that reads every row of it cannot join the same
            // transaction.
            case DropColumnOperation { Table: { } table }:
                changed.Add(table);
                break;

            case RenameColumnOperation { Table: { } table }:
                changed.Add(table);
                break;

            case DropIndexOperation { Table: { } table }:
                changed.Add(table);
                break;

            case RenameIndexOperation { Table: { } table }:
                changed.Add(table);
                break;

            case DropUniqueConstraintOperation { Table: { } table }:
                changed.Add(table);
                break;

            case AlterTableOperation table:
                changed.Add(table.Name);
                break;
        }
    }

    private void AddAlterColumn(AlterColumnOperation alter)
    {
        if (alter.IsNullable != alter.OldColumn.IsNullable)
        {
            if (alter.IsNullable)
                ChangesTable(alter, alter.Table);
            else
                ReadsRows(alter, alter.Table);
        }

        if (CamusMigrationsSqlGenerator.GetStorage(alter) != CamusMigrationsSqlGenerator.GetStorage(alter.OldColumn)
            && (anything || written.Contains(alter.Table)))
        {
            storageOutside.Add(alter);
            Boundary();
        }

        changed.Add(alter.Table);
    }

    /// <summary>A statement that reads every row of <paramref name="table"/>, and of <paramref name="principal"/> for a foreign key.</summary>
    private void ReadsRows(MigrationOperation operation, string? table, string? principal = null)
    {
        bool own = table is not null && created.Contains(table);

        bool leaves = anything
            || table is null
            || written.Contains(table)
            || (!own && changed.Contains(table));

        if (principal is not null)
            leaves |= written.Contains(principal) || (!own && (created.Contains(principal) || changed.Contains(principal)));

        if (leaves)
        {
            outside.Add(operation);
            Boundary();
            return;
        }

        changed.Add(table!);
    }

    /// <summary>A statement that changes <paramref name="table"/> and reads no row.</summary>
    private void ChangesTable(MigrationOperation operation, string table)
    {
        if (anything || written.Contains(table))
        {
            outside.Add(operation);
            Boundary();
            return;
        }

        changed.Add(table);
    }

    /// <summary>EF Core commits the transaction before a command that runs outside, and begins a new one after it.</summary>
    private void Boundary()
    {
        created.Clear();
        changed.Clear();
        written.Clear();
        anything = false;
    }

    private static void Rename(HashSet<string> tables, string name, string newName)
    {
        if (tables.Remove(name))
            tables.Add(newName);
    }
}
