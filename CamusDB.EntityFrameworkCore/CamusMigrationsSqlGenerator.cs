using System.Globalization;
using System.Text;
using CamusDB.Client;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.EntityFrameworkCore.Storage;

namespace CamusDB.EntityFrameworkCore;

public class CamusMigrationsSqlGenerator : MigrationsSqlGenerator
{
    public CamusMigrationsSqlGenerator(MigrationsSqlGeneratorDependencies dependencies, IDbContextOptions options)
        : base(dependencies)
    {
        ForeignKeysEnabled = CamusForeignKeySyntax.IsEnabled(options);
    }

    /// <summary>
    /// Whether this context emits foreign keys; see
    /// <see cref="CamusDBDbContextOptionsBuilder.UseForeignKeyConstraints"/>. Read once from the options,
    /// so a generator still works after its context is disposed.
    /// </summary>
    private bool ForeignKeysEnabled { get; }

    /// <summary>
    /// Moves each <c>CreateIndex</c> of a new table that has foreign keys into its <c>CREATE TABLE</c>,
    /// as an inline <c>KEY</c>.
    /// </summary>
    /// <remarks>
    /// Each foreign key needs an index on the child whose leading columns are the referencing columns.
    /// The server reuses an index that the same <c>CREATE TABLE</c> declares, and creates an index of its
    /// own, <c>~fk_{constraint}</c>, when there is none. EF Core emits the index of a foreign key
    /// (<c>IX_…</c>) as a separate <c>CreateIndex</c> after the table. Without this step the child table
    /// gets two equal indexes, and each write updates both.
    /// </remarks>
    public override IReadOnlyList<MigrationCommand> Generate(
        IReadOnlyList<MigrationOperation> operations,
        IModel? model = null,
        MigrationsSqlGenerationOptions options = MigrationsSqlGenerationOptions.Default)
    {
        IReadOnlyList<MigrationOperation> prepared = ForeignKeysEnabled ? FoldIndexesIntoCreateTable(operations) : operations;

        int begin = IndexOfEditionBlock(prepared);
        if (begin < 0)
            return Generate(prepared, MigrationTransactionPlan.Build(prepared, ForeignKeysEnabled), model, options);

        // The block is a transaction of its own, from BEGIN EDITION to the end of the migration. The boundary
        // ends the transaction before it, and it makes EF Core commit the block before the history row.
        MigrationOperation[] before = [.. prepared.Take(begin)];

        return
        [
            .. Generate(before, MigrationTransactionPlan.Build(before, ForeignKeysEnabled), model, options),
            new EditionBoundaryCommand(
                Dependencies.CommandBuilderFactory.Create().Append(EditionBoundaryCommand.Text).Build(),
                Dependencies.CurrentContext.Context,
                Dependencies.Logger),
            .. Generate([.. prepared.Skip(begin)], MigrationTransactionPlan.ForEditionBlock(), model, options),
        ];
    }

    private IReadOnlyList<MigrationCommand> Generate(
        IReadOnlyList<MigrationOperation> operations,
        MigrationTransactionPlan plan,
        IModel? model,
        MigrationsSqlGenerationOptions options)
    {
        MigrationTransactionPlan? previous = transactionPlan;
        transactionPlan = plan;
        try
        {
            return base.Generate(operations, model, options);
        }
        finally
        {
            transactionPlan = previous;
        }
    }

    /// <summary>
    /// The index of the <see cref="BeginEditionOperation"/> that starts the edition block of the migration, or
    /// -1 when it has none. Refuses a migration whose block cannot be one transaction.
    /// </summary>
    private static int IndexOfEditionBlock(IReadOnlyList<MigrationOperation> operations)
    {
        int begin = -1;

        for (int i = 0; i < operations.Count; i++)
        {
            switch (operations[i])
            {
                case BeginEditionOperation edition when begin >= 0:
                    throw new InvalidOperationException(
                        $"The migration starts the edition '{edition.Name}' in the edition block of " +
                        $"'{((BeginEditionOperation)operations[begin]).Name}'. A database has one live edition migration at a " +
                        "time. Put each edition in a migration of its own.");

                case BeginEditionOperation:
                    begin = i;
                    break;

                case SqlOperation { SuppressTransaction: true } sql when begin >= 0:
                    throw new InvalidOperationException(
                        $"The step '{sql.Sql}' suppresses the transaction, so it would commit the edition block of " +
                        $"'{((BeginEditionOperation)operations[begin]).Name}' before the block is complete. Move the step to " +
                        "another migration, or put it before BeginEdition.");
            }
        }

        return begin;
    }

    /// <summary>
    /// Which commands of the current
    /// <see cref="Generate(IReadOnlyList{MigrationOperation}, IModel?, MigrationsSqlGenerationOptions)"/> call
    /// run outside the migration transaction. Null when one operation is generated on its own.
    /// </summary>
    private MigrationTransactionPlan? transactionPlan;

    /// <summary>
    /// True when the command of <paramref name="operation"/> runs outside the migration transaction. With no
    /// plan nothing is known about the operations before it, so it runs outside.
    /// </summary>
    private bool RunsOutsideTransaction(MigrationOperation operation)
        => transactionPlan is null || transactionPlan.RunsOutside(operation);

    /// <summary>
    /// True when an <c>ADD COLUMN</c> gives no existing row a value: a nullable column with no default.
    /// An older row reads NULL for such a column, so the server adds it without a fill.
    /// </summary>
    internal static bool NeedsNoRowWork(AddColumnOperation column)
        => column.IsNullable && column.DefaultValue is null && string.IsNullOrEmpty(column.DefaultValueSql);

    private static IReadOnlyList<MigrationOperation> FoldIndexesIntoCreateTable(IReadOnlyList<MigrationOperation> operations)
    {
        Dictionary<string, List<CreateIndexOperation>>? folded = null;

        for (int i = 0; i < operations.Count; i++)
        {
            if (operations[i] is not CreateIndexOperation index || index.Table is null)
                continue;

            for (int j = 0; j < i; j++)
            {
                if (operations[j] is CreateTableOperation { ForeignKeys.Count: > 0 } table
                    && string.Equals(table.Name, index.Table, StringComparison.Ordinal))
                {
                    folded ??= new(StringComparer.Ordinal);
                    if (!folded.TryGetValue(table.Name, out List<CreateIndexOperation>? indexes))
                        folded[table.Name] = indexes = [];
                    indexes.Add(index);
                    break;
                }
            }
        }

        if (folded is null)
            return operations;

        List<MigrationOperation> result = new(operations.Count);
        foreach (MigrationOperation operation in operations)
        {
            if (operation is CreateIndexOperation { Table: { } indexTable } index
                && folded.TryGetValue(indexTable, out List<CreateIndexOperation>? indexes)
                && indexes.Contains(index))
                continue;

            if (operation is CreateTableOperation table && folded.TryGetValue(table.Name, out indexes))
                result.Add(new CreateTableWithIndexesOperation(table, indexes));
            else
                result.Add(operation);
        }

        return result;
    }

    /// <summary>A <c>CreateTable</c> and the <c>CreateIndex</c> operations folded into it.</summary>
    internal sealed class CreateTableWithIndexesOperation(CreateTableOperation table, IReadOnlyList<CreateIndexOperation> indexes)
        : MigrationOperation
    {
        public CreateTableOperation Table { get; } = table;

        public IReadOnlyList<CreateIndexOperation> Indexes { get; } = indexes;
    }

    protected override void Generate(MigrationOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        if (operation is BeginEditionOperation edition)
        {
            builder.Append("BEGIN EDITION '").Append(edition.Name).Append("'");

            if (edition.Deadline is { } deadline)
                builder.Append(" WITH (DEADLINE = '").Append(DurationText(deadline)).Append("')");

            builder.EndCommand();
            return;
        }

        if (operation is CreateTableWithIndexesOperation folded)
        {
            GenerateCreateTable(folded.Table, folded.Indexes, builder, terminate: true);
            return;
        }

        base.Generate(operation, model, builder);
    }

    /// <summary>
    /// The duration in the largest unit that gives a whole number, such as <c>2 days</c> or <c>90 minutes</c>.
    /// The server reads interval text, which has no unit below the microsecond, so the rest of a tick is cut.
    /// </summary>
    private static string DurationText(TimeSpan duration)
    {
        (long amount, string unit) = duration.Ticks switch
        {
            var t when t % TimeSpan.TicksPerDay == 0 => (t / TimeSpan.TicksPerDay, "day"),
            var t when t % TimeSpan.TicksPerHour == 0 => (t / TimeSpan.TicksPerHour, "hour"),
            var t when t % TimeSpan.TicksPerMinute == 0 => (t / TimeSpan.TicksPerMinute, "minute"),
            var t when t % TimeSpan.TicksPerSecond == 0 => (t / TimeSpan.TicksPerSecond, "second"),
            var t => (t / TimeSpan.TicksPerMicrosecond, "microsecond"),
        };

        return string.Create(CultureInfo.InvariantCulture, $"{amount} {unit}{(amount == 1 ? "" : "s")}");
    }

    /// <summary>
    /// The <c>USING</c> or <c>DOWN USING</c> expression of a step, or null when the step has none. The server
    /// accepts the clauses only in an edition block, so an expression outside one is refused here, with the
    /// fix named.
    /// </summary>
    private string? EditionExpression(MigrationOperation operation, string annotation, string column)
    {
        if (operation[annotation] is not string expression)
            return null;

        if (transactionPlan is not { IsEditionBlock: true })
            throw new InvalidOperationException(
                $"The step on the column '{column}' has a USING or DOWN USING expression, and CamusDB accepts one only in " +
                "an edition block. Add migrationBuilder.BeginEdition(...) before the step.");

        return expression;
    }

    protected override void Generate(
        CreateTableOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder,
        bool terminate = true)
        => GenerateCreateTable(operation, [], builder, terminate);

    private void GenerateCreateTable(
        CreateTableOperation operation,
        IReadOnlyList<CreateIndexOperation> indexes,
        MigrationCommandListBuilder builder,
        bool terminate)
    {
        var helper = Dependencies.SqlGenerationHelper;
        var pkCols = operation.PrimaryKey?.Columns ?? [];

        builder.Append("CREATE TABLE IF NOT EXISTS ").Append(helper.DelimitIdentifier(operation.Name)).AppendLine(" (");

        bool firstItem = true;

        foreach (var col in operation.Columns)
        {
            if (!firstItem)
                builder.AppendLine(",");
            firstItem = false;

            builder.Append(helper.DelimitIdentifier(col.Name)).Append(" ").Append(GetDdlType(col));

            if (!col.IsNullable)
                builder.Append(" NOT NULL");

            AppendDefault(builder, col);
            AppendStorage(builder, col);

            if (col.Comment is not null)
                builder.Append(" COMMENT ").Append(CamusCommentSyntax.Literal(col.Comment, $"column '{operation.Name}.{col.Name}'"));
        }

        if (pkCols.Length > 0)
        {
            builder.AppendLine(",")
                   .Append("PRIMARY KEY (")
                   .Append(string.Join(", ", pkCols.Select(c => helper.DelimitIdentifier(c))))
                   .Append(")");
        }

        // Table-level, named CHECK constraints. CamusDB desugars column-level checks into named
        // table-level constraints internally, so emitting them all at the table level is faithful.
        foreach (var check in operation.CheckConstraints)
        {
            builder.AppendLine(",")
                   .Append("CONSTRAINT ").Append(helper.DelimitIdentifier(check.Name))
                   .Append(" CHECK (").Append(check.Sql).Append(")");
        }

        // An alternate key (HasAlternateKey, or the principal key of HasPrincipalKey) is a unique index
        // on the server. A foreign key can reference only a primary key or a unique index.
        foreach (var unique in operation.UniqueConstraints)
        {
            builder.AppendLine(",")
                   .Append("UNIQUE KEY ").Append(helper.DelimitIdentifier(unique.Name))
                   .Append(" (").Append(DelimitList(unique.Columns)).Append(")");
        }

        foreach (var index in indexes)
        {
            // A GIN index has the inline form INVERTED INDEX name (col), the form SHOW CREATE TABLE gives.
            builder.AppendLine(",")
                   .Append(IsGinIndex(index) ? "INVERTED INDEX " : index.IsUnique ? "UNIQUE KEY " : "KEY ")
                   .Append(helper.DelimitIdentifier(index.Name))
                   .Append(" (").Append(IndexColumnList(index)).Append(")");

            if (index[CamusAnnotationNames.IndexComment] is string indexComment)
                builder.Append(" COMMENT ").Append(CamusCommentSyntax.Literal(indexComment, $"index '{index.Table}.{index.Name}'"));
        }

        if (ForeignKeysEnabled)
        {
            foreach (var foreignKey in operation.ForeignKeys)
                builder.AppendLine(",").Append(ForeignKeyConstraint(foreignKey));
        }

        builder.AppendLine().Append(")");

        if (operation.Comment is not null)
            builder.Append(" COMMENT ").Append(CamusCommentSyntax.Literal(operation.Comment, $"table '{operation.Name}'"));

        if (terminate)
            builder.EndCommand();
    }

    protected override void Generate(
        DropTableOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder,
        bool terminate = true)
    {
        builder.Append("DROP TABLE ").Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(operation.Name));

        if (terminate)
            builder.EndCommand();
    }

    protected override void Generate(
        AddColumnOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder,
        bool terminate = true)
    {
        var helper = Dependencies.SqlGenerationHelper;

        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" ADD COLUMN ").Append(helper.DelimitIdentifier(operation.Name))
               .Append(" ").Append(GetDdlType(operation));

        if (!operation.IsNullable)
            builder.Append(" NOT NULL");

        AppendDefault(builder, operation);
        AppendStorage(builder, operation);

        if (operation.Comment is not null)
            builder.Append(" COMMENT ").Append(CamusCommentSyntax.Literal(operation.Comment, $"column '{operation.Table}.{operation.Name}'"));

        if (EditionExpression(operation, CamusAnnotationNames.EditionUsing, $"{operation.Table}.{operation.Name}") is { } expression)
            builder.Append(" USING (").Append(expression).Append(")");

        if (terminate)
            builder.EndCommand(RunsOutsideTransaction(operation));
    }

    protected override void Generate(
        DropColumnOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder,
        bool terminate = true)
    {
        var helper = Dependencies.SqlGenerationHelper;

        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" DROP COLUMN ").Append(helper.DelimitIdentifier(operation.Name));

        if (EditionExpression(operation, CamusAnnotationNames.EditionDownUsing, $"{operation.Table}.{operation.Name}") is { } expression)
            builder.Append(" DOWN USING (").Append(expression).Append(")");

        if (terminate)
            builder.EndCommand();
    }

    protected override void Generate(
        CreateIndexOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder,
        bool terminate = true)
    {
        var helper = Dependencies.SqlGenerationHelper;

        bool gin = IsGinIndex(operation);

        // Both CREATE INDEX and CREATE UNIQUE INDEX are supported by CamusDB
        builder.Append(operation.IsUnique ? "CREATE UNIQUE INDEX IF NOT EXISTS " : "CREATE INDEX IF NOT EXISTS ")
               .Append(helper.DelimitIdentifier(operation.Name))
               .Append(" ON ")
               .Append(helper.DelimitIdentifier(operation.Table))
               .Append(gin ? " USING GIN (" : " (")
               .Append(IndexColumnList(operation))
               .Append(")");

        if (!terminate)
            return;

        builder.EndCommand(RunsOutsideTransaction(operation));

        // CamusDB has no inline COMMENT clause on standalone CREATE INDEX — only on the inline
        // KEY form inside CREATE TABLE — so the comment goes out as its own statement.
        if (operation[CamusAnnotationNames.IndexComment] is string indexComment)
        {
            AppendCommentOn(builder, "INDEX", $"{helper.DelimitIdentifier(operation.Table)}.{helper.DelimitIdentifier(operation.Name)}",
                indexComment, $"index '{operation.Table}.{operation.Name}'");
            builder.EndCommand();
        }
    }

    /// <summary>
    /// True when the index is a GIN index (<c>HasMethod("gin")</c>). A GIN index cannot be unique: it maps
    /// the parts of a document to rows, and no part identifies one row. That model is refused here, with
    /// the index named, before the server refuses the statement.
    /// </summary>
    private static bool IsGinIndex(CreateIndexOperation operation)
    {
        if (!CamusIndexBuilderExtensions.IsGinMethod(operation[CamusAnnotationNames.IndexMethod]))
            return false;

        if (operation.IsUnique)
            throw new InvalidOperationException(
                $"The index '{operation.Name}' on '{operation.Table}' is a GIN index and is unique. A GIN index cannot be unique.");

        return true;
    }

    protected override void Generate(
        DropIndexOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder,
        bool terminate = true)
    {
        var helper = Dependencies.SqlGenerationHelper;

        // CamusDB syntax: ALTER TABLE t DROP INDEX name
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table ?? ""))
               .Append(" DROP INDEX ").Append(helper.DelimitIdentifier(operation.Name ?? ""));

        if (terminate)
            builder.EndCommand();
    }

    protected override void Generate(
        InsertDataOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder,
        bool terminate = true)
    {
        var helper = Dependencies.SqlGenerationHelper;
        var tableName = helper.DelimitIdentifier(operation.Table, operation.Schema);
        var columnList = string.Join(", ", operation.Columns.Select(c => helper.DelimitIdentifier(c)));
        var rows = operation.Values.GetLength(0);
        var cols = operation.Values.GetLength(1);

        for (int row = 0; row < rows; row++)
        {
            var literals = new string[cols];
            for (int col = 0; col < cols; col++)
                literals[col] = FormatLiteral(operation.Values[row, col]);

            builder
                .Append("INSERT INTO ").Append(tableName)
                .Append(" (").Append(columnList).Append(")")
                .Append(" VALUES (")
                .Append(string.Join(", ", literals))
                .Append(")");

            if (terminate)
                builder.EndCommand();
        }
    }

    protected override void Generate(
        SqlOperation operation,
        IModel? model,
        MigrationCommandListBuilder builder)
    {
        builder.AppendLines(operation.Sql);
        builder.EndCommand(operation.SuppressTransaction);
    }

    // Schema operations — CamusDB has no schema concept
    protected override void Generate(EnsureSchemaOperation operation, IModel? model, MigrationCommandListBuilder builder) { }
    protected override void Generate(DropSchemaOperation operation, IModel? model, MigrationCommandListBuilder builder) { }

    // CamusDB has no ALTER DATABASE surface; a database comment can only be set with an explicit
    // COMMENT ON DATABASE statement, which EF has no model concept for.
    protected override void Generate(AlterDatabaseOperation operation, IModel? model, MigrationCommandListBuilder builder) { }

    // The only table-level metadata CamusDB can alter in place is the comment.
    protected override void Generate(AlterTableOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        if (string.Equals(operation.Comment, operation.OldTable.Comment, StringComparison.Ordinal))
            return;

        AppendCommentOn(builder, "TABLE", Dependencies.SqlGenerationHelper.DelimitIdentifier(operation.Name),
            operation.Comment, $"table '{operation.Name}'");
        builder.EndCommand();
    }

    // CamusDB cannot change a column's stored type in place, but it does support toggling a column's
    // NOT NULL constraint (ALTER COLUMN ... SET/DROP NOT NULL), changing its storage strategy
    // (ALTER COLUMN ... SET STORAGE) and re-describing it (COMMENT ON COLUMN). Map those three. A change of
    // type runs only in an edition block, where each edition has a column of its own (ALTER COLUMN ... TYPE).
    // The NOT NULL and the storage commands can run outside the migration transaction (see
    // MigrationTransactionPlan); the comment stays in it.
    protected override void Generate(AlterColumnOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;

        string column = $"{operation.Table}.{operation.Name}";
        bool typeChanged = !string.Equals(GetDdlType(operation), GetDdlType(operation.OldColumn), StringComparison.Ordinal);

        if (typeChanged && (transactionPlan is not { IsEditionBlock: true }
            || operation[CamusAnnotationNames.EditionUsing] is null || operation[CamusAnnotationNames.EditionDownUsing] is null))
            throw new NotSupportedException(
                $"CamusDB changes the type of a column only in an edition block. For the column '{column}', add " +
                "migrationBuilder.BeginEdition(...) before the step, and give the step both expressions: .Using(...) computes " +
                "the new column from a row of the previous edition, and .DownUsing(...) computes the old column from a row of " +
                "the new edition.");

        string? usingSql = EditionExpression(operation, CamusAnnotationNames.EditionUsing, column);
        string? downUsingSql = EditionExpression(operation, CamusAnnotationNames.EditionDownUsing, column);

        bool nullabilityChanged = operation.IsNullable != operation.OldColumn.IsNullable;
        bool commentChanged = !string.Equals(operation.Comment, operation.OldColumn.Comment, StringComparison.Ordinal);
        CamusColumnStorage? storage = GetStorage(operation);
        bool storageChanged = storage != GetStorage(operation.OldColumn);

        if (typeChanged)
        {
            // The block takes no second change of a table after a change of type, so the rest cannot follow.
            if (nullabilityChanged || storageChanged || commentChanged)
                throw new NotSupportedException(
                    $"An edition block can change only the type of the column '{column}' in this step. Put the change of its " +
                    "nullability, storage strategy or comment in a later migration.");

            builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
                   .Append(" ALTER COLUMN ").Append(helper.DelimitIdentifier(operation.Name))
                   .Append(" TYPE ").Append(GetDdlType(operation))
                   .Append(" USING (").Append(usingSql!).Append(") DOWN USING (").Append(downUsingSql!).Append(")");
            builder.EndCommand();
            return;
        }

        if ((usingSql ?? downUsingSql) is not null && (usingSql is null || !nullabilityChanged || operation.IsNullable))
            throw new NotSupportedException(
                $"The step on the column '{column}' has an expression that no clause can take. A USING expression applies to a " +
                "change of type and to a column that becomes NOT NULL, and a DOWN USING expression needs a USING expression.");

        if (!nullabilityChanged && !commentChanged && !storageChanged)
        {
            // Typically UseSequence on a column that already exists. The sequence value generator still
            // works without the DDL default, so the step can be removed from the migration.
            if (!Equals(operation.DefaultValue, operation.OldColumn.DefaultValue)
                || !string.Equals(operation.DefaultValueSql, operation.OldColumn.DefaultValueSql, StringComparison.Ordinal))
                throw new NotSupportedException(
                    $"CamusDB cannot change the default of the existing column '{operation.Table}.{operation.Name}': " +
                    "it has no ALTER COLUMN … SET DEFAULT. Remove this AlterColumn step from the migration, or drop " +
                    "and add the column again.");

            throw new NotSupportedException("CamusDB only supports altering a column's nullability, storage strategy or comment.");
        }

        if (nullabilityChanged)
        {
            builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
                   .Append(" ALTER COLUMN ").Append(helper.DelimitIdentifier(operation.Name))
                   .Append(operation.IsNullable ? " DROP NOT NULL" : " SET NOT NULL");

            if (usingSql is not null)
                builder.Append(" USING (").Append(usingSql).Append(")");
            if (downUsingSql is not null)
                builder.Append(" DOWN USING (").Append(downUsingSql).Append(")");

            builder.EndCommand(RunsOutsideTransaction(operation));
        }

        // SET STORAGE changes the form of future writes only; the rows already stored keep their form
        // until they are written again or a RewriteStorage step converts them. CamusDB has no RESET
        // STORAGE, so a removed strategy goes back to the server default explicitly.
        if (storageChanged)
        {
            builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
                   .Append(" ALTER COLUMN ").Append(helper.DelimitIdentifier(operation.Name))
                   .Append(" SET STORAGE ").Append((storage ?? CamusColumnStorage.Extended).ToSql());
            builder.EndCommand(transactionPlan is null || transactionPlan.RunsStorageOutside(operation));
        }

        if (commentChanged)
        {
            AppendCommentOn(builder, "COLUMN",
                $"{helper.DelimitIdentifier(operation.Table)}.{helper.DelimitIdentifier(operation.Name)}",
                operation.Comment, $"column '{operation.Table}.{operation.Name}'");
            builder.EndCommand();
        }
    }

    /// <summary>
    /// Emits an inline <c>DEFAULT (…)</c> clause from <c>HasDefaultValue</c> or <c>HasDefaultValueSql</c>.
    /// A sequence-backed column (<see cref="CamusPropertyBuilderExtensions.UseSequence(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder, string)"/>)
    /// gets <c>DEFAULT (nextval('…'))</c> this way, so an <c>INSERT</c> that omits the column draws from
    /// the sequence too.
    /// </summary>
    private static void AppendDefault(MigrationCommandListBuilder builder, ColumnOperation column)
    {
        if (column.DefaultValue is not null)
            builder.Append(" DEFAULT (").Append(FormatDefaultValue(column.DefaultValue)).Append(")");
        else if (!string.IsNullOrEmpty(column.DefaultValueSql))
            builder.Append(" DEFAULT (").Append(column.DefaultValueSql).Append(")");
    }

    /// <summary>
    /// Emits an inline <c>STORAGE &lt;strategy&gt;</c> clause when the column carries a strategy. A column
    /// without one gets no clause, so the DDL of a model that never sets a strategy is unchanged and still
    /// runs on a server that predates large-value storage.
    /// </summary>
    private static void AppendStorage(MigrationCommandListBuilder builder, ColumnOperation column)
    {
        if (GetStorage(column) is { } storage)
            builder.Append(" STORAGE ").Append(storage.ToSql());
    }

    internal static CamusColumnStorage? GetStorage(ColumnOperation column)
        => column[CamusAnnotationNames.ColumnStorage] switch
        {
            null => null,
            CamusColumnStorage storage => storage,
            // A hand-written migration can carry the annotation as the SQL keyword.
            string name => ParseStorage(name, column),
            var other => throw new InvalidOperationException(
                $"The '{CamusAnnotationNames.ColumnStorage}' annotation on column '{column.Table}.{column.Name}' " +
                $"must be a {nameof(CamusColumnStorage)}, not '{other.GetType().Name}'."),
        };

    // An exact keyword match: Enum.TryParse would also accept "1" and a comma list such as
    // "Plain, Main", which it ORs into a different member.
    private static CamusColumnStorage ParseStorage(string name, ColumnOperation column)
        => name.Trim().ToUpperInvariant() switch
        {
            "EXTENDED" => CamusColumnStorage.Extended,
            "PLAIN" => CamusColumnStorage.Plain,
            "MAIN" => CamusColumnStorage.Main,
            "EXTERNAL" => CamusColumnStorage.External,
            _ => throw new InvalidOperationException(
                $"Unknown storage strategy '{name}' on column '{column.Table}.{column.Name}'. " +
                "Expected PLAIN, MAIN, EXTERNAL or EXTENDED."),
        };

    /// <summary>
    /// Emits COMMENT ON &lt;kind&gt; &lt;target&gt; IS &lt;value&gt;. A null comment renders as IS NULL,
    /// which removes the comment — distinct from IS '', which stores a present-but-empty one.
    /// </summary>
    private static void AppendCommentOn(
        MigrationCommandListBuilder builder,
        string kind,
        string qualifiedName,
        string? comment,
        string description)
    {
        builder.Append("COMMENT ON ").Append(kind).Append(" ").Append(qualifiedName).Append(" IS ")
               .Append(comment is null ? "NULL" : CamusCommentSyntax.Literal(comment, description));
    }

    protected override void Generate(RenameColumnOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" RENAME COLUMN ").Append(helper.DelimitIdentifier(operation.Name))
               .Append(" TO ").Append(helper.DelimitIdentifier(operation.NewName));
        builder.EndCommand();
    }

    protected override void Generate(RenameTableOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;
        var newName = operation.NewName ?? throw new InvalidOperationException("RenameTableOperation.NewName is required.");
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Name))
               .Append(" RENAME TO ").Append(helper.DelimitIdentifier(newName));
        builder.EndCommand();
    }

    protected override void Generate(RenameIndexOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;
        var newName = operation.NewName ?? throw new InvalidOperationException("RenameIndexOperation.NewName is required.");
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table ?? ""))
               .Append(" RENAME INDEX ").Append(helper.DelimitIdentifier(operation.Name))
               .Append(" TO ").Append(helper.DelimitIdentifier(newName));
        builder.EndCommand();
    }

    /// <summary>
    /// Emits <c>ALTER TABLE t ADD CONSTRAINT name FOREIGN KEY …</c>. The server reads every existing row
    /// of the table first: a row without a parent fails the statement with <c>CADB0304</c>, and nothing
    /// stays behind. See <see cref="CamusForeignKeySyntax"/> for the referential actions.
    /// </summary>
    /// <remarks>
    /// <see cref="MigrationTransactionPlan"/> decides whether the command stays in the migration transaction.
    /// With <c>transactional_ddl_enabled</c> on, the server enforces the constraint for every transaction from
    /// the statement on, and a rollback of the migration removes it.
    /// </remarks>
    protected override void Generate(AddForeignKeyOperation operation, IModel? model, MigrationCommandListBuilder builder, bool terminate = true)
    {
        if (!ForeignKeysEnabled)
            return;

        builder.Append("ALTER TABLE ").Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(operation.Table))
               .Append(" ADD ").Append(ForeignKeyConstraint(operation));

        if (terminate)
            builder.EndCommand(RunsOutsideTransaction(operation));
    }

    // DROP CONSTRAINT finds a constraint by name across CHECK, named NOT NULL and FOREIGN KEY. It also
    // drops the index that the server created for the constraint, if there is one.
    protected override void Generate(DropForeignKeyOperation operation, IModel? model, MigrationCommandListBuilder builder, bool terminate = true)
    {
        if (!ForeignKeysEnabled)
            return;

        var helper = Dependencies.SqlGenerationHelper;
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" DROP CONSTRAINT ").Append(helper.DelimitIdentifier(operation.Name));

        if (terminate)
            builder.EndCommand(RunsOutsideTransaction(operation));
    }

    private static string ForeignKeyConstraint(AddForeignKeyOperation operation)
        => CamusForeignKeySyntax.Constraint(
            operation.Name,
            operation.Columns,
            operation.PrincipalTable,
            operation.PrincipalColumns,
            operation.OnDelete,
            operation.OnUpdate);

    /// <summary>
    /// The key columns of an index, each followed by <c>DESC</c> when the model orders it descending.
    /// </summary>
    /// <remarks>
    /// <see cref="CreateIndexOperation.IsDescending"/> follows EF Core's rule: <c>null</c> means every
    /// column ascending, an empty array means every column descending, and otherwise one value per
    /// column; the operation itself refuses any other length. Before this, the direction was dropped and every index came out ascending, with no error.
    /// The server refuses <c>DESC</c> on a type it cannot encode descending; that error is left to the
    /// server, which knows the column types. A GIN index has no key order, so a direction on one is
    /// refused here.
    /// </remarks>
    private string IndexColumnList(CreateIndexOperation operation)
    {
        bool[]? descending = operation.IsDescending;
        if (descending is null)
            return DelimitList(operation.Columns);

        bool anyDescending = descending.Length == 0 || descending.Contains(true);
        if (anyDescending && CamusIndexBuilderExtensions.IsGinMethod(operation[CamusAnnotationNames.IndexMethod]))
            throw new InvalidOperationException(
                $"The index '{operation.Name}' on '{operation.Table}' is a GIN index and has a descending column. A GIN index has no key order.");

        ISqlGenerationHelper helper = Dependencies.SqlGenerationHelper;
        StringBuilder columns = new();
        for (int i = 0; i < operation.Columns.Length; i++)
        {
            if (i > 0)
                columns.Append(", ");

            columns.Append(helper.DelimitIdentifier(operation.Columns[i]));
            if (descending.Length == 0 || descending[i])
                columns.Append(" DESC");
        }

        return columns.ToString();
    }

    private string DelimitList(IEnumerable<string> names)
        => string.Join(", ", names.Select(n => Dependencies.SqlGenerationHelper.DelimitIdentifier(n)));

    protected override void Generate(AddPrimaryKeyOperation operation, IModel? model, MigrationCommandListBuilder builder, bool terminate = true)
        => throw new NotSupportedException("CamusDB does not support ADD PRIMARY KEY via migrations.");

    protected override void Generate(DropPrimaryKeyOperation operation, IModel? model, MigrationCommandListBuilder builder, bool terminate = true)
        => throw new NotSupportedException("CamusDB does not support DROP PRIMARY KEY via migrations.");

    // A unique constraint is a unique index on the server, so it is added and dropped as one.
    protected override void Generate(AddUniqueConstraintOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;
        builder.Append("CREATE UNIQUE INDEX ").Append(helper.DelimitIdentifier(operation.Name))
               .Append(" ON ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" (").Append(DelimitList(operation.Columns)).Append(")");
        builder.EndCommand(RunsOutsideTransaction(operation));
    }

    protected override void Generate(DropUniqueConstraintOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" DROP INDEX ").Append(helper.DelimitIdentifier(operation.Name));
        builder.EndCommand();
    }

    protected override void Generate(AddCheckConstraintOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" ADD CONSTRAINT ").Append(helper.DelimitIdentifier(operation.Name))
               .Append(" CHECK (").Append(operation.Sql).Append(")");
        builder.EndCommand(RunsOutsideTransaction(operation));
    }

    // CamusDB resolves DROP CONSTRAINT against both CHECK and named NOT NULL constraints by name.
    protected override void Generate(DropCheckConstraintOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        var helper = Dependencies.SqlGenerationHelper;
        builder.Append("ALTER TABLE ").Append(helper.DelimitIdentifier(operation.Table))
               .Append(" DROP CONSTRAINT ").Append(helper.DelimitIdentifier(operation.Name));
        builder.EndCommand(RunsOutsideTransaction(operation));
    }

    // CamusDB has no schemas, so the Schema of every sequence operation is ignored, as it is for tables.
    protected override void Generate(CreateSequenceOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        builder.Append(CamusSequenceSyntax.Create(
            operation.Name,
            operation.ClrType,
            operation.StartValue,
            operation.IncrementBy,
            operation.MinValue,
            operation.MaxValue,
            operation.IsCyclic,
            ifNotExists: false));
        builder.EndCommand();
    }

    protected override void Generate(DropSequenceOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        builder.Append("DROP SEQUENCE ").Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(operation.Name));
        builder.EndCommand();
    }

    /// <summary>
    /// Emits one <c>ALTER SEQUENCE</c> with the options that changed. The server checks the definition
    /// that the statement produces, not only the values it names. Thus a new minimum above the recorded
    /// start value fails with <c>CADB0545</c>. A change of the start value alone has no statement:
    /// EF emits a <see cref="RestartSequenceOperation"/> for the counter.
    /// </summary>
    protected override void Generate(AlterSequenceOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        if (operation.IsCyclic)
            CamusSequenceSyntax.EnsureSupported(operation.Name, typeof(long), isCyclic: true);

        SequenceOperation old = operation.OldSequence;
        List<string> options = [];

        if (operation.IncrementBy != old.IncrementBy)
            options.Add("INCREMENT BY " + CamusSequenceSyntax.Number(operation.IncrementBy));

        if (operation.MinValue != old.MinValue)
            options.Add("MINVALUE " + CamusSequenceSyntax.Number(operation.MinValue ?? CamusSequenceSyntax.DefaultMinValue));

        if (operation.MaxValue != old.MaxValue)
            options.Add(operation.MaxValue is { } max ? "MAXVALUE " + CamusSequenceSyntax.Number(max) : "NO MAXVALUE");

        // The server grammar needs at least one option. A change of IsCyclic from true to false has no
        // statement either, because the server never cycles.
        if (options.Count == 0)
            return;

        builder.Append("ALTER SEQUENCE ").Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(operation.Name))
               .Append(" ").Append(string.Join(" ", options));
        builder.EndCommand();
    }

    // A rename is metadata only: the counter keeps its position, and a column default that draws from
    // the sequence keeps working. A change of schema alone has no statement.
    protected override void Generate(RenameSequenceOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        if (operation.NewName is not { } newName || string.Equals(newName, operation.Name, StringComparison.Ordinal))
            return;

        var helper = Dependencies.SqlGenerationHelper;
        builder.Append("ALTER SEQUENCE ").Append(helper.DelimitIdentifier(operation.Name))
               .Append(" RENAME TO ").Append(helper.DelimitIdentifier(newName));
        builder.EndCommand();
    }

    /// <summary>
    /// Emits <c>ALTER SEQUENCE … RESTART [WITH n]</c>. Without a value, the server returns the counter to
    /// the recorded start value.
    /// </summary>
    /// <remarks>
    /// The server refuses <c>RESTART</c> inside an explicit transaction, because a later <c>ROLLBACK</c>
    /// cannot move the counter back. Thus the command runs outside the migration transaction. The
    /// statement takes about five seconds: the server waits one storage lease, so that no node can
    /// still issue values from the old position when the statement returns.
    /// </remarks>
    protected override void Generate(RestartSequenceOperation operation, IModel? model, MigrationCommandListBuilder builder)
    {
        builder.Append("ALTER SEQUENCE ").Append(Dependencies.SqlGenerationHelper.DelimitIdentifier(operation.Name))
               .Append(" RESTART");

        if (operation.StartValue is { } startValue)
            builder.Append(" WITH ").Append(CamusSequenceSyntax.Number(startValue));

        // In an edition block it stays inside, and the server refuses it: outside, it would commit the block.
        builder.EndCommand(RunsOutsideTransaction(operation));
    }

    private static string GetDdlType(ColumnOperation col)
    {
        var storeType = (col.ColumnType ?? "").ToUpperInvariant();

        // Native ARRAY(T) columns arrive as "array(int64)" etc.; render as "ARRAY(INT64)".
        if (storeType.StartsWith("ARRAY(", StringComparison.Ordinal))
            return storeType;

        // An explicitly sized BYTES(N) — the usual way to declare an embedding column — carries its own
        // width already. Pass it through rather than fall to the CLR-type arm, which would drop the size.
        if (storeType.StartsWith("BYTES(", StringComparison.Ordinal))
            return storeType;

        return storeType switch
        {
            "ID" or "OID"          => "OID",
            "UUID" or "GUID"       => "UUID",
            "STRING"               => StringDdl(col),
            "BOOL"                 => "BOOL",
            "INT64"                => "INT64",
            "FLOAT64"              => "FLOAT64",
            "FLOAT32" or "REAL"    => "FLOAT32",
            "NUMERIC" or "DECIMAL" => "NUMERIC",
            "JSONB" or "JSON"      => "JSONB",
            "BYTES" or "BLOB"      => BytesDdl(col),
            "DATE"                 => "DATE",
            "DATETIME" or "TIMESTAMP" => "DATETIME",
            _ => col.ClrType == typeof(bool) ? "BOOL"
                : col.ClrType == typeof(float) ? "FLOAT32"
                : col.ClrType == typeof(double) ? "FLOAT64"
                : col.ClrType == typeof(decimal) ? "NUMERIC"
                : col.ClrType == typeof(int) || col.ClrType == typeof(long) || col.ClrType == typeof(short) ? "INT64"
                : col.ClrType == typeof(byte[]) ? BytesDdl(col)
                : col.ClrType == typeof(DateOnly) ? "DATE"
                : col.ClrType == typeof(DateTime) || col.ClrType == typeof(DateTimeOffset) ? "DATETIME"
                : StringDdl(col)
        };
    }

    private static string StringDdl(ColumnOperation col)
        => col.MaxLength is int n and > 0 ? $"STRING({n.ToString(CultureInfo.InvariantCulture)})" : "STRING";

    /// <summary>
    /// <c>BYTES(N)</c> from <c>HasMaxLength(n)</c>, where <c>N</c> is a maximum byte count rather than a
    /// fixed width. A vector column is declared this way — a 768-element float32 embedding is
    /// <c>bytes(3072)</c> — so dropping the size would leave every embedding column at the server's
    /// default maximum. The size does not pin a dimension; a <c>CHECK (vector_dims(c) = 768)</c> does.
    /// </summary>
    private static string BytesDdl(ColumnOperation col)
        => col.MaxLength is int n and > 0 ? $"BYTES({n.ToString(CultureInfo.InvariantCulture)})" : "BYTES";

    /// <summary>
    /// Renders a column default as an inline SQL literal.
    ///
    /// <para>A string goes through <see cref="CamusSqlSyntax.Literal"/> rather than a local
    /// quote-doubling: CamusDB's lexer reads a backslash and the character after it as one unit, so a
    /// default containing <c>\'</c> would end its own literal and leave the remainder to parse as SQL.
    /// The shared formatter refuses that shape and names the column, which is also what keeps a
    /// data-driven migration from composing a statement nobody wrote.</para>
    /// </summary>
    internal static string FormatDefaultValue(object value) => value switch
    {
        bool b           => b ? "true" : "false",
        Guid g           => $"'{g.ToString("D", CultureInfo.InvariantCulture)}'",
        string s         => CamusSqlSyntax.Literal(s, "a column default value"),
        int i            => i.ToString(CultureInfo.InvariantCulture),
        long l           => l.ToString(CultureInfo.InvariantCulture),
        float f          => f.ToString(CultureInfo.InvariantCulture),
        double d         => d.ToString(CultureInfo.InvariantCulture),
        decimal m        => NumericLiteral(m),
        byte[] bytes     => ToHexLiteral(bytes),
        System.Text.Json.JsonDocument or System.Text.Json.JsonElement or System.Text.Json.Nodes.JsonNode
                         => JsonbLiteral(value, "a column default value"),
        DateOnly d       => $"'{d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'",
        DateTime dt      => $"'{ToIso(dt)}'",
        DateTimeOffset o => $"'{o.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffffffZ", CultureInfo.InvariantCulture)}'",
        _                => value.ToString() ?? "null"
    };

    /// <summary>
    /// Renders one seed-data value as an inline SQL literal. Strings share the one validated formatter —
    /// see <see cref="FormatDefaultValue"/> for why quote-doubling alone is not enough here.
    /// </summary>
    private static string FormatLiteral(object? value) => value switch
    {
        null or DBNull => "NULL",
        bool b         => b ? "true" : "false",
        short s        => s.ToString(CultureInfo.InvariantCulture),
        int i          => i.ToString(CultureInfo.InvariantCulture),
        long l         => l.ToString(CultureInfo.InvariantCulture),
        float f        => f.ToString(CultureInfo.InvariantCulture),
        double d       => d.ToString(CultureInfo.InvariantCulture),
        decimal m      => NumericLiteral(m),
        byte[] bytes   => ToHexLiteral(bytes),
        System.Text.Json.JsonDocument or System.Text.Json.JsonElement or System.Text.Json.Nodes.JsonNode
                       => JsonbLiteral(value, "a seed data value"),
        DateOnly d     => $"'{d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'",
        DateTime dt    => $"'{ToIso(dt)}'",
        DateTimeOffset o => $"'{o.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffffffZ", CultureInfo.InvariantCulture)}'",
        Guid g         => $"'{g.ToString("D", CultureInfo.InvariantCulture)}'",
        string s       => CamusSqlSyntax.Literal(s, "a seed data value"),
        _              => CamusSqlSyntax.Literal(value.ToString() ?? "", "a seed data value")
    };

    // The typed literal keeps every digit: a bare decimal literal is a FLOAT64 in an expression.
    private static string NumericLiteral(decimal value) => $"NUMERIC '{CamusNumeric.ToText(value)}'";

    // A document is the typed literal JSONB '…' of its compact JSON text.
    private static string JsonbLiteral(object value, string target)
        => "JSONB " + CamusSqlSyntax.Literal(CamusJsonb.FromParameter(target, value), target);

    // SQL bytes literals are 0x-prefixed hex (the JSON path uses base64 instead).
    private static string ToHexLiteral(byte[] bytes) => "0x" + Convert.ToHexString(bytes);

    private static string ToIso(DateTime dt)
    {
        DateTime utc = dt.Kind switch
        {
            DateTimeKind.Utc => dt,
            DateTimeKind.Local => dt.ToUniversalTime(),
            _ => DateTime.SpecifyKind(dt, DateTimeKind.Utc)
        };
        return utc.ToString("yyyy-MM-ddTHH:mm:ss.fffffffZ", CultureInfo.InvariantCulture);
    }
}
