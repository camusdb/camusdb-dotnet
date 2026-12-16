/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json.Serialization;

namespace CamusDB.Client;

/// <summary>
/// One entry of a query result's output column schema: the projected column's name and declared
/// <see cref="ColumnType"/>. The server includes an ordered <c>columns</c> array on the
/// <c>execute-sql-query</c> response so the client can report the full result schema (field count,
/// names and types) even when the query matched zero rows — required by ADO/EF consumers that read
/// the reader's schema before any row (notably EF Core's buffered reader under
/// <c>EnableRetryOnFailure</c>).
/// </summary>
public sealed class CamusColumnSchema
{
    [JsonPropertyName("name")]
    public string Name { get; set; } = "";

    [JsonPropertyName("type")]
    public ColumnType Type { get; set; }

    /// <summary>
    /// For an <see cref="ColumnType.Array"/> column, the declared type of its elements. Null for other
    /// columns, and when the server did not send one (a server older than the field, or an element type
    /// it could not infer); the elements are then typed from their JSON tokens.
    /// </summary>
    [JsonPropertyName("elementType")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public ColumnType? ElementType { get; set; }

    /// <summary>
    /// True on a jsonb column whose cells are JSON strings that hold the document text, because the
    /// request asked for that form. Null otherwise: the cells are then the documents as native JSON.
    /// </summary>
    [JsonPropertyName("jsonbAsText")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public bool? JsonbAsText { get; set; }

    /// <summary>
    /// True on a <see cref="ColumnType.String"/> column whose cells are intervals in their ISO-8601 text
    /// (<c>P1DT2H</c>). Null on every other column, and from a server older than the field.
    /// </summary>
    [JsonPropertyName("intervalAsText")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public bool? IntervalAsText { get; set; }
}
