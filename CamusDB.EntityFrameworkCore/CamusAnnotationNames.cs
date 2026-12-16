namespace CamusDB.EntityFrameworkCore;

/// <summary>
/// Names of the CamusDB-specific annotations stored on the EF Core model.
/// </summary>
public static class CamusAnnotationNames
{
    public const string Prefix = "Camus:";

    /// <summary>
    /// Free-text description attached to an index, applied with COMMENT ON INDEX. EF Core has no
    /// built-in comment surface for indexes, unlike tables and columns.
    /// </summary>
    public const string IndexComment = Prefix + "IndexComment";

    /// <summary>
    /// The access method of an index: <c>gin</c> for a GIN (inverted) index over a <c>jsonb</c> column,
    /// emitted as <c>USING GIN</c>, or <c>btree</c> (the default, the same as no annotation). Set by
    /// <see cref="CamusIndexBuilderExtensions.HasMethod(Microsoft.EntityFrameworkCore.Metadata.Builders.IndexBuilder, string?)"/>.
    /// </summary>
    public const string IndexMethod = Prefix + "IndexMethod";

    /// <summary>
    /// The <see cref="CamusDB.Client.CamusColumnStorage"/> of a <c>string</c>, <c>bytes</c> or array
    /// column, emitted as an inline <c>STORAGE</c> clause and changed with <c>ALTER COLUMN … SET STORAGE</c>.
    /// Absent means the server default, <c>EXTENDED</c>.
    /// </summary>
    public const string ColumnStorage = Prefix + "ColumnStorage";

    /// <summary>
    /// The sequence that gives a property its value, one <c>nextval</c> for each value. Set by
    /// <see cref="CamusPropertyBuilderExtensions.UseSequence(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder, string)"/>.
    /// </summary>
    public const string SequenceName = Prefix + "SequenceName";

    /// <summary>
    /// The sequence that gives a property its values in blocks, one <c>nextval</c> for each block. Set by
    /// <see cref="CamusPropertyBuilderExtensions.UseHiLo(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder, string, int?)"/>.
    /// </summary>
    public const string HiLoSequenceName = Prefix + "HiLoSequenceName";

    /// <summary>
    /// The element count of a vector property. Set by
    /// <see cref="CamusPropertyBuilderExtensions.IsVector(Microsoft.EntityFrameworkCore.Metadata.Builders.PropertyBuilder, int, bool)"/>,
    /// and emitted as a <c>CHECK (vector_dims(column) = n)</c> on the table.
    /// </summary>
    public const string VectorDimensions = Prefix + "VectorDimensions";

    /// <summary>
    /// <see langword="false"/> when a vector property stays out of the <c>SELECT</c> that materializes its
    /// entity. Absent means <see langword="true"/>: the vector is loaded with the entity.
    /// </summary>
    public const string VectorLoadWithEntity = Prefix + "VectorLoadWithEntity";

    /// <summary>
    /// The expression of the <c>USING</c> clause of a migration step in an edition block. A write of the
    /// previous edition computes the column of the new edition with it. Set by
    /// <see cref="CamusEditionMigrationExtensions.Using(Microsoft.EntityFrameworkCore.Migrations.Operations.Builders.OperationBuilder{Microsoft.EntityFrameworkCore.Migrations.Operations.AddColumnOperation}, string)"/>.
    /// </summary>
    public const string EditionUsing = Prefix + "EditionUsing";

    /// <summary>
    /// The expression of the <c>DOWN USING</c> clause of a migration step in an edition block. A write of the
    /// new edition computes the column of the previous edition with it. Set by
    /// <see cref="CamusEditionMigrationExtensions.DownUsing(Microsoft.EntityFrameworkCore.Migrations.Operations.Builders.OperationBuilder{Microsoft.EntityFrameworkCore.Migrations.Operations.DropColumnOperation}, string)"/>.
    /// </summary>
    public const string EditionDownUsing = Prefix + "EditionDownUsing";
}
