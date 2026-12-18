
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json;

namespace CamusDB.Client;

/// <summary>
/// Columnar, positional storage for a query result. Rows are held in a single flat
/// <see cref="ColumnValue"/>[] (row-major: cell <c>(row, col)</c> lives at <c>row * ColumnCount + col</c>).
/// The column names and declared types come from the response's authoritative <c>columns</c> schema, so
/// the shape is known even when there are no rows.
///
/// <para>The wire format is an ordered <c>columns</c> array plus positional <c>rows</c> (each row a JSON
/// array aligned to <c>columns</c>). <see cref="FromWire"/> decodes each positional cell against its
/// declared <see cref="ColumnType"/>.</para>
/// </summary>
public sealed class CamusResultSet
{
    /// <summary>An empty result (zero rows, zero columns), shared to avoid allocating for count-only readers.</summary>
    public static readonly CamusResultSet Empty = new([], [], 0);

    private readonly ColumnValue[] cells;

    public string[] ColumnNames { get; }

    /// <summary>
    /// Declared type of each column, positionally aligned with <see cref="ColumnNames"/>, when the
    /// server supplied an explicit output schema. Null only for results materialized by name via
    /// <see cref="FromRows"/> (test helpers), in which case field types are read from the current row.
    /// </summary>
    public ColumnType[]? ColumnTypes { get; }

    /// <summary>
    /// True at the position of each string column that the server marked as an interval, or null when
    /// it marked none. See <see cref="CamusColumnSchema.IntervalAsText"/>.
    /// </summary>
    internal bool[]? IntervalColumns { get; }

    public int RowCount { get; }

    public int ColumnCount => ColumnNames.Length;

    public CamusResultSet(string[] columnNames, ColumnValue[] cells, int rowCount)
        : this(columnNames, cells, rowCount, columnTypes: null)
    {
    }

    public CamusResultSet(string[] columnNames, ColumnValue[] cells, int rowCount, ColumnType[]? columnTypes)
        : this(columnNames, cells, rowCount, columnTypes, intervalColumns: null)
    {
    }

    internal CamusResultSet(string[] columnNames, ColumnValue[] cells, int rowCount, ColumnType[]? columnTypes, bool[]? intervalColumns)
    {
        ColumnNames = columnNames;
        this.cells = cells;
        RowCount = rowCount;
        ColumnTypes = columnTypes;
        IntervalColumns = intervalColumns;
    }

    /// <summary>
    /// Builds a result from the server's authoritative <c>columns</c> schema and positional <c>rows</c>
    /// payload. Each <c>rows[r][c]</c> value is decoded against <c>columns[c]</c>'s declared type. Works
    /// for zero rows (the schema still yields the full column list), which is what lets the reader report
    /// field count / names / types before the first row is read.
    /// </summary>
    public static CamusResultSet FromWire(IReadOnlyList<CamusColumnSchema> columns, JsonElement rows)
    {
        int columnCount = columns.Count;
        string[] names = new string[columnCount];
        ColumnType[] types = new ColumnType[columnCount];
        ColumnType[]? elementTypes = null;
        bool[]? intervals = null;

        for (int i = 0; i < columnCount; i++)
        {
            names[i] = columns[i].Name;
            types[i] = columns[i].Type;

            if (columns[i].ElementType is { } elementType)
                (elementTypes ??= new ColumnType[columnCount])[i] = elementType;
            else if (columns[i].Type == ColumnType.Jsonb && columns[i].JsonbAsText == true)
                (elementTypes ??= new ColumnType[columnCount])[i] = JsonbTextForm;

            if (columns[i].IntervalAsText == true)
                (intervals ??= new bool[columnCount])[i] = true;
        }

        return FromWireCore(names, types, elementTypes, intervals, rows);
    }

    /// <summary>
    /// The value a jsonb column holds in the per-column element-type slot when the server marked it
    /// <c>jsonbAsText</c>: each cell is then a JSON string that holds the document text, and not the
    /// document as native JSON. A jsonb column has no elements, so the slot is free for this mark.
    ///
    /// <para>The mark comes only from the server. A server older than <c>jsonbAsText</c> ignores the
    /// request field and sends native JSON with no mark, and a string document such as <c>"abc"</c> is
    /// valid in both forms, so the client never guesses the form from the token.</para>
    /// </summary>
    private const ColumnType JsonbTextForm = ColumnType.String;

    /// <summary>
    /// Like <see cref="FromWire(IReadOnlyList{CamusColumnSchema}, JsonElement)"/>, but reads the schema
    /// straight out of the response's <c>columns</c> DOM element — used by the transport's single-pass
    /// parse of the query response, which never materializes intermediate schema/row DTOs.
    /// </summary>
    internal static CamusResultSet FromWire(JsonElement columns, JsonElement rows)
    {
        (string[] names, ColumnType[] types, ColumnType[]? elementTypes, bool[]? intervals) = ReadSchema(columns);

        return FromWireCore(names, types, elementTypes, intervals, rows);
    }

    /// <summary>
    /// Reads a response's <c>columns</c> DOM element: each entry's <c>name</c>, its <c>type</c>, and for
    /// an array column the <c>elementType</c> of its elements. <c>ElementTypes</c> is null when no column
    /// carries one (a result without array columns, or a server older than the field), and a column
    /// without one holds <see cref="ColumnType.Null"/> there; either way its elements are then inferred
    /// from their JSON tokens. <c>Intervals</c> has the positions of the columns marked
    /// <c>intervalAsText</c>, and is null when there are none. Shared by the buffered decoder and the
    /// streaming header.
    /// </summary>
    internal static (string[] Names, ColumnType[] Types, ColumnType[]? ElementTypes, bool[]? Intervals) ReadSchema(JsonElement columns)
    {
        if (columns.ValueKind != JsonValueKind.Array)
            return ([], [], null, null);

        int columnCount = columns.GetArrayLength();
        string[] names = new string[columnCount];
        ColumnType[] types = new ColumnType[columnCount];
        ColumnType[]? elementTypes = null;
        bool[]? intervals = null;

        int i = 0;
        foreach (JsonElement column in columns.EnumerateArray())
        {
            names[i] = column.TryGetProperty("name", out JsonElement name) ? name.GetString() ?? "" : "";
            types[i] = column.TryGetProperty("type", out JsonElement type) && type.TryGetInt32(out int t)
                ? (ColumnType)t
                : ColumnType.Null;

            // An elementType the client cannot read is ignored, never fatal: the elements are then inferred.
            if (column.TryGetProperty("elementType", out JsonElement elementType) &&
                elementType.ValueKind == JsonValueKind.Number && elementType.TryGetInt32(out int e))
                (elementTypes ??= new ColumnType[columnCount])[i] = (ColumnType)e;
            else if (types[i] == ColumnType.Jsonb &&
                     column.TryGetProperty("jsonbAsText", out JsonElement asText) && asText.ValueKind == JsonValueKind.True)
                (elementTypes ??= new ColumnType[columnCount])[i] = JsonbTextForm;

            if (column.TryGetProperty("intervalAsText", out JsonElement interval) && interval.ValueKind == JsonValueKind.True)
                (intervals ??= new bool[columnCount])[i] = true;

            i++;
        }

        return (names, types, elementTypes, intervals);
    }

    private static CamusResultSet FromWireCore(string[] names, ColumnType[] types, ColumnType[]? elementTypes, bool[]? intervals, JsonElement rows)
    {
        int columnCount = names.Length;

        if (rows.ValueKind != JsonValueKind.Array || columnCount == 0)
            return new CamusResultSet(names, [], 0, types, intervals);

        int rowCount = rows.GetArrayLength();
        ColumnValue[] cells = new ColumnValue[rowCount * columnCount];

        int r = 0;
        foreach (JsonElement row in rows.EnumerateArray())
        {
            int rowBase = r * columnCount;
            int c = 0;

            foreach (JsonElement cell in row.EnumerateArray())
            {
                if (c >= columnCount)
                    break;

                cells[rowBase + c] = DecodeCell(cell, types[c], elementTypes?[c] ?? ColumnType.Null);
                c++;
            }

            // Any positions the row omitted stay ColumnValue.Null (the array default).
            r++;
        }

        return new CamusResultSet(names, cells, rowCount, types, intervals);
    }

    /// <summary>
    /// Decodes one positional row line (a JSON array aligned to <paramref name="types"/>) into
    /// caller-owned storage, reading the UTF-8 bytes with a <see cref="Utf8JsonReader"/>. The streaming
    /// NDJSON reader calls this per row against one array it reuses, and a reader allocates nothing of its
    /// own, where a <see cref="JsonDocument"/> per row did. Returns false, and writes nothing, when the line
    /// is not an array: that line is the stream's trailer object.
    ///
    /// <para>The cell decoders below mirror <see cref="DecodeCell(JsonElement, ColumnType, ColumnType)"/> and its
    /// helpers, which the buffered <see cref="FromWire"/> path uses. The wire row encoding is the same and
    /// only the framing differs, so a change to one set must be made to the other.</para>
    ///
    /// <para><paramref name="elementTypes"/> is the per-column array element type from the stream header,
    /// as <see cref="ReadSchema"/> returns it; null when no column has one.</para>
    ///
    /// <para>Every position of <paramref name="cells"/> is written: the ones the row supplies take its
    /// values, and the rest are cleared to <see cref="ColumnValue.Null"/> — so no cell of an earlier row,
    /// and no reference it held, survives into this one. A malformed line throws part way, so the caller
    /// decodes into an array that no reader is looking at.</para>
    /// </summary>
    internal static bool TryDecodeRowInto(
        ReadOnlySpan<byte> line, ColumnType[] types, ColumnValue[] cells, ColumnType[]? elementTypes = null)
    {
        // A jsonb cell is native JSON, nested deeper than the reader's default limit allows.
        Utf8JsonReader reader = new(line, CamusJsonb.ReaderOptions);

        // An empty line throws here, as JsonDocument.Parse does.
        reader.Read();

        if (reader.TokenType != JsonTokenType.StartArray)
            return false;

        int c = 0;

        while (ReadToken(ref reader) != JsonTokenType.EndArray)
        {
            if (c < types.Length)
            {
                cells[c] = DecodeCell(ref reader, types[c], elementTypes?[c] ?? ColumnType.Null);
                c++;
            }
            else
            {
                reader.Skip();
            }
        }

        // Anything after the row other than white space is malformed, as it is for JsonDocument.Parse.
        // The reader throws for it; a second value it did not throw for is refused here.
        if (reader.Read())
            throw new JsonException("A row line holds more than one JSON value.");

        for (int i = c; i < cells.Length; i++)
            cells[i] = ColumnValue.Null;

        return true;
    }

    private static JsonTokenType ReadToken(ref Utf8JsonReader reader)
    {
        // A complete line never runs out of tokens inside an open array; the reader throws first.
        if (!reader.Read())
            throw new JsonException("A row line ended inside an array.");

        return reader.TokenType;
    }

    /// <summary>The <see cref="Utf8JsonReader"/> form of <see cref="DecodeCell(JsonElement, ColumnType, ColumnType)"/>.
    /// The reader is on the cell's first token, and it is on the cell's last token on return.</summary>
    private static ColumnValue DecodeCell(ref Utf8JsonReader reader, ColumnType declared, ColumnType elementType)
    {
        if (reader.TokenType == JsonTokenType.Null)
            return ColumnValue.Null;

        switch (declared)
        {
            case ColumnType.Id:
                return new ColumnValue { Type = ColumnType.Id, StrValue = reader.GetString() };

            case ColumnType.Bytes:
                return new ColumnValue { Type = ColumnType.Bytes, BytesValue = reader.GetBytesFromBase64() };

            case ColumnType.Date:
                return new ColumnValue { Type = ColumnType.Date, LongValue = reader.GetInt64() };

            case ColumnType.DateTime:
                return new ColumnValue { Type = ColumnType.DateTime, LongValue = reader.GetInt64() };

            case ColumnType.Uuid:
                return DecodeUuid(ref reader);

            case ColumnType.Numeric:
                return DecodeNumeric(ref reader);

            case ColumnType.Jsonb:
                return new ColumnValue
                {
                    Type = ColumnType.Jsonb,
                    StrValue = elementType == JsonbTextForm ? reader.GetString() : CamusJsonb.ToText(ref reader),
                };

            case ColumnType.Array:
                return DecodeArray(ref reader, elementType);

            default:
                // The mis-tagged UUID recovery of the DOM decoder: any array here goes through the UUID
                // decoder, which accepts only the two-element form and gives Null for every other array.
                if (reader.TokenType == JsonTokenType.StartArray)
                    return DecodeUuid(ref reader);

                return DecodeScalarByToken(ref reader, declared);
        }
    }

    /// <summary>The <see cref="Utf8JsonReader"/> form of <see cref="DecodeNumeric(JsonElement)"/>.</summary>
    private static ColumnValue DecodeNumeric(ref Utf8JsonReader reader)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.String:
                return new ColumnValue { Type = ColumnType.Numeric, StrValue = reader.GetString() };

            case JsonTokenType.Number:
                return new ColumnValue { Type = ColumnType.Numeric, StrValue = NumberText(reader.ValueSpan) };

            default:
                return DecodeScalarByToken(ref reader, ColumnType.Numeric);
        }
    }

    /// <summary>
    /// The <see cref="Utf8JsonReader"/> form of <see cref="DecodeUuid(JsonElement)"/>. The DOM form
    /// checks the element count first and then reads both elements with <c>GetInt64</c>. This form reads
    /// the elements as it counts them, and it keeps a failed read until the count is known. Thus an array
    /// that is not two elements long gives Null, and a two-element array with a bad element throws the
    /// exception that <c>GetInt64</c> throws.
    /// </summary>
    private static ColumnValue DecodeUuid(ref Utf8JsonReader reader)
    {
        if (reader.TokenType == JsonTokenType.String)
            return new ColumnValue { Type = ColumnType.Uuid, UuidValue = reader.GetString() };

        if (reader.TokenType != JsonTokenType.StartArray)
        {
            reader.Skip();
            return ColumnValue.Null;
        }

        int count = 0;
        long high = 0, low = 0;
        Exception? highError = null, lowError = null;

        while (ReadToken(ref reader) != JsonTokenType.EndArray)
        {
            if (count == 0)
                highError = TryReadInt64(ref reader, out high);
            else if (count == 1)
                lowError = TryReadInt64(ref reader, out low);

            reader.Skip();
            count++;
        }

        if (count != 2)
            return ColumnValue.Null;

        if (highError is not null)
            throw highError;

        if (lowError is not null)
            throw lowError;

        return new ColumnValue { Type = ColumnType.Uuid, UuidHigh = high, LongValue = low };
    }

    // The exception JsonElement.GetInt64 throws for the same token, or null when the value was read.
    private static Exception? TryReadInt64(ref Utf8JsonReader reader, out long value)
    {
        value = 0;

        if (reader.TokenType != JsonTokenType.Number)
            return new InvalidOperationException($"The requested operation requires an element of type 'Number', but the target element has type '{reader.TokenType}'.");

        if (!reader.TryGetInt64(out value))
            return new FormatException("The JSON value is not a valid Int64.");

        return null;
    }

    /// <summary>The <see cref="Utf8JsonReader"/> form of <see cref="DecodeArray(JsonElement, ColumnType)"/>.</summary>
    private static ColumnValue DecodeArray(ref Utf8JsonReader reader, ColumnType elementType)
    {
        if (reader.TokenType != JsonTokenType.StartArray)
        {
            reader.Skip();
            return ColumnValue.Null;
        }

        // Count on a copy first, so the list is sized once as the DOM form sizes it from GetArrayLength.
        Utf8JsonReader counter = reader;
        int length = 0;

        while (ReadToken(ref counter) != JsonTokenType.EndArray)
        {
            counter.Skip();
            length++;
        }

        List<ColumnValue> values = new(length);

        if (IsElementType(elementType))
        {
            while (ReadToken(ref reader) != JsonTokenType.EndArray)
                values.Add(DecodeCell(ref reader, elementType, ColumnType.Null));

            return new ColumnValue { Type = ColumnType.Array, ArrayValues = values, ArrayElementType = elementType };
        }

        ColumnType inferred = ColumnType.Null;

        while (ReadToken(ref reader) != JsonTokenType.EndArray)
        {
            ColumnValue decoded = DecodeScalarByToken(ref reader, ColumnType.Null);
            if (decoded.Type != ColumnType.Null)
                inferred = decoded.Type;
            values.Add(decoded);
        }

        return new ColumnValue { Type = ColumnType.Array, ArrayValues = values, ArrayElementType = inferred };
    }

    /// <summary>The <see cref="Utf8JsonReader"/> form of <see cref="DecodeScalarByToken(JsonElement, ColumnType)"/>.</summary>
    private static ColumnValue DecodeScalarByToken(ref Utf8JsonReader reader, ColumnType declared)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.String:
                if (declared is ColumnType.Float64 or ColumnType.Float32 && TryNonFiniteFloat(ref reader, out double nonFinite))
                    return new ColumnValue { Type = declared, FloatValue = nonFinite };

                return new ColumnValue { Type = ColumnType.String, StrValue = reader.GetString() };

            case JsonTokenType.True:
            case JsonTokenType.False:
                return new ColumnValue { Type = ColumnType.Bool, BoolValue = reader.GetBoolean() };

            case JsonTokenType.Number:
                if (declared == ColumnType.Float64)
                    return new ColumnValue { Type = ColumnType.Float64, FloatValue = reader.GetDouble() };

                if (declared == ColumnType.Float32)
                    return new ColumnValue { Type = ColumnType.Float32, FloatValue = reader.TryGetSingle(out float f) ? f : (float)reader.GetDouble() };

                if (reader.TryGetInt64(out long l))
                    return new ColumnValue { Type = ColumnType.Integer64, LongValue = l };

                return new ColumnValue { Type = ColumnType.Float64, FloatValue = reader.GetDouble() };

            default:
                // An object or a nested array: step over it, so the reader ends on its last token.
                reader.Skip();
                return ColumnValue.Null;
        }
    }

    public ColumnValue GetCell(int row, int column) => cells[row * ColumnCount + column];

    /// <summary>By-reference variant of <see cref="GetCell"/> for the per-cell reader hot path —
    /// <see cref="ColumnValue"/> is a large struct, and returning a ref skips copying it per access.</summary>
    internal ref readonly ColumnValue GetCellRef(int row, int column) => ref cells[row * ColumnCount + column];

    /// <summary>
    /// Builds a zero-row result that still carries the query's output schema (column names + declared
    /// types). Retained for callers/tests that construct a schema-only reader directly.
    /// </summary>
    public static CamusResultSet EmptyWithSchema(IReadOnlyList<CamusColumnSchema> columns)
    {
        string[] names = new string[columns.Count];
        ColumnType[] types = new ColumnType[columns.Count];
        bool[]? intervals = null;

        for (int i = 0; i < columns.Count; i++)
        {
            names[i] = columns[i].Name;
            types[i] = columns[i].Type;

            if (columns[i].IntervalAsText == true)
                (intervals ??= new bool[columns.Count])[i] = true;
        }

        return new CamusResultSet(names, [], 0, types, intervals);
    }

    /// <summary>
    /// Builds a result set from a list of row dictionaries (column name → value). The column schema is
    /// taken from the first row. Provided for callers/tests that materialize rows by name; the wire path
    /// uses <see cref="FromWire"/>.
    /// </summary>
    public static CamusResultSet FromRows(IReadOnlyList<IReadOnlyDictionary<string, ColumnValue>> rows)
    {
        if (rows.Count == 0)
            return Empty;

        string[] columnNames = [.. rows[0].Keys];
        ColumnValue[] cells = new ColumnValue[rows.Count * columnNames.Length];

        for (int r = 0; r < rows.Count; r++)
        {
            IReadOnlyDictionary<string, ColumnValue> row = rows[r];
            int rowBase = r * columnNames.Length;

            for (int c = 0; c < columnNames.Length; c++)
                cells[rowBase + c] = row.TryGetValue(columnNames[c], out ColumnValue value) ? value : ColumnValue.Null;
        }

        return new CamusResultSet(columnNames, cells, rows.Count);
    }

    /// <summary>
    /// Decodes one compact-raw positional cell into a <see cref="ColumnValue"/> using its declared type.
    /// A JSON <c>null</c> is <see cref="ColumnValue.Null"/> for any column type. String/array-encoded
    /// types (Id, Bytes, Date, DateTime, Uuid, Array) rely on the declared type being exact — it always
    /// is for real column references. JSON-native scalars are read by token so an over-broad inferred
    /// type on an expression column (e.g. a numeric projection reported as String) still round-trips.
    /// <paramref name="elementType"/> is the column's array element type, used only for an Array cell.
    /// </summary>
    private static ColumnValue DecodeCell(JsonElement cell, ColumnType declared, ColumnType elementType)
    {
        if (cell.ValueKind == JsonValueKind.Null || cell.ValueKind == JsonValueKind.Undefined)
            return ColumnValue.Null;

        switch (declared)
        {
            case ColumnType.Id:
                return new ColumnValue { Type = ColumnType.Id, StrValue = cell.GetString() };

            case ColumnType.Bytes:
                return new ColumnValue { Type = ColumnType.Bytes, BytesValue = cell.GetBytesFromBase64() };

            case ColumnType.Date:
                return new ColumnValue { Type = ColumnType.Date, LongValue = cell.GetInt64() };

            case ColumnType.DateTime:
                return new ColumnValue { Type = ColumnType.DateTime, LongValue = cell.GetInt64() };

            case ColumnType.Uuid:
                return DecodeUuid(cell);

            case ColumnType.Numeric:
                return DecodeNumeric(cell);

            // A jsonb cell has two forms. In a column the server marked jsonbAsText (JsonbTextForm), it is a
            // JSON string that holds the PostgreSQL text form, the form a gRPC cell carries, and a document
            // that is JSON null is the string "null". Otherwise it is the document itself as native JSON,
            // kept as its text form; the token null is then SQL NULL above, so a document that is JSON
            // null reads as SQL NULL. That happens only with a server older than jsonbAsText.
            case ColumnType.Jsonb:
                return new ColumnValue
                {
                    Type = ColumnType.Jsonb,
                    StrValue = elementType == JsonbTextForm ? cell.GetString() : CamusJsonb.ToText(cell),
                };

            case ColumnType.Array:
                return DecodeArray(cell, elementType);

            default:
                // Defensive recovery for a server type-inference gap: JOIN projections can report a
                // `uuid` column's type as String (3) while still sending the `[high, low]` two-int64
                // wire form. A scalar cell never legitimately arrives as a JSON array, so a 2-element
                // array here is that mis-tagged UUID — decode it structurally instead of trusting the
                // declared type and dropping the value to Null.
                if (cell.ValueKind == JsonValueKind.Array && cell.GetArrayLength() == 2)
                    return DecodeUuid(cell);

                return DecodeScalarByToken(cell, declared);
        }
    }

    // NUMERIC is wired as a JSON string with its canonical decimal text. A JSON number can also arrive
    // in a NUMERIC column: for a NULL p, SELECT COALESCE(p, 0) gives the int64 0 while the column metadata
    // says numeric. Its raw text is exact, so it becomes a NUMERIC with that text and no double.
    private static ColumnValue DecodeNumeric(JsonElement cell) => cell.ValueKind switch
    {
        JsonValueKind.String => new ColumnValue { Type = ColumnType.Numeric, StrValue = cell.GetString() },
        JsonValueKind.Number => new ColumnValue { Type = ColumnType.Numeric, StrValue = cell.GetRawText() },
        _ => DecodeScalarByToken(cell, ColumnType.Numeric),
    };

    // A JSON number token is ASCII, so its UTF-8 bytes are its characters.
    private static string NumberText(ReadOnlySpan<byte> utf8) => System.Text.Encoding.ASCII.GetString(utf8);

    // Uuid is wired as [high, low] — two big-endian 64-bit halves (see ColumnValue.AsGuid). A canonical
    // string form is accepted as a fallback.
    private static ColumnValue DecodeUuid(JsonElement cell)
    {
        if (cell.ValueKind == JsonValueKind.Array && cell.GetArrayLength() == 2)
            return new ColumnValue
            {
                Type = ColumnType.Uuid,
                UuidHigh = cell[0].GetInt64(),
                LongValue = cell[1].GetInt64(),
            };

        if (cell.ValueKind == JsonValueKind.String)
            return new ColumnValue { Type = ColumnType.Uuid, UuidValue = cell.GetString() };

        return ColumnValue.Null;
    }

    // An array element is written exactly as a scalar cell of its type: Date/DateTime as ticks, Bytes as
    // base64, Uuid as [high, low]. So when the column schema names the element type, each element goes
    // through the cell decoder against it and comes out as the gRPC transport gives it — a Date element is
    // a Date, and a 0 in a float64 array is a Float64. A server older than the column's elementType field
    // names none; the element types are then inferred from the JSON tokens, which is faithful only for the
    // JSON-native types (a date comes out as Integer64, a uuid as Null).
    private static ColumnValue DecodeArray(JsonElement cell, ColumnType elementType)
    {
        if (cell.ValueKind != JsonValueKind.Array)
            return ColumnValue.Null;

        List<ColumnValue> values = new(cell.GetArrayLength());

        if (IsElementType(elementType))
        {
            foreach (JsonElement item in cell.EnumerateArray())
                values.Add(DecodeCell(item, elementType, ColumnType.Null));

            return new ColumnValue { Type = ColumnType.Array, ArrayValues = values, ArrayElementType = elementType };
        }

        ColumnType inferred = ColumnType.Null;

        foreach (JsonElement item in cell.EnumerateArray())
        {
            ColumnValue decoded = DecodeScalarByToken(item, ColumnType.Null);
            if (decoded.Type != ColumnType.Null)
                inferred = decoded.Type;
            values.Add(decoded);
        }

        return new ColumnValue { Type = ColumnType.Array, ArrayValues = values, ArrayElementType = inferred };
    }

    // A scalar type this client can decode an element as. Null means the server named none; Array (an
    // array of arrays) and a number newer than this client are treated the same way, so their elements
    // are inferred from the JSON tokens as before.
    private static bool IsElementType(ColumnType elementType) =>
        elementType is > ColumnType.Null and <= ColumnType.Numeric and not ColumnType.Array;

    private static ColumnValue DecodeScalarByToken(JsonElement cell, ColumnType declared)
    {
        switch (cell.ValueKind)
        {
            case JsonValueKind.String:
                if (declared is ColumnType.Float64 or ColumnType.Float32 && TryNonFiniteFloat(cell, out double nonFinite))
                    return new ColumnValue { Type = declared, FloatValue = nonFinite };

                return new ColumnValue { Type = ColumnType.String, StrValue = cell.GetString() };

            case JsonValueKind.True:
            case JsonValueKind.False:
                return new ColumnValue { Type = ColumnType.Bool, BoolValue = cell.GetBoolean() };

            case JsonValueKind.Number:
                if (declared == ColumnType.Float64)
                    return new ColumnValue { Type = ColumnType.Float64, FloatValue = cell.GetDouble() };

                // The server writes a float32 as the float's shortest text (e.g. -9.321863E+23). Read as a
                // double, that text is a different number from the stored float; read as a float it is the
                // stored value, which then widens exactly — the FloatValue the gRPC transport gives.
                if (declared == ColumnType.Float32)
                    return new ColumnValue { Type = ColumnType.Float32, FloatValue = cell.TryGetSingle(out float f) ? f : (float)cell.GetDouble() };

                if (cell.TryGetInt64(out long l))
                    return new ColumnValue { Type = ColumnType.Integer64, LongValue = l };

                return new ColumnValue { Type = ColumnType.Float64, FloatValue = cell.GetDouble() };

            default:
                return ColumnValue.Null;
        }
    }
    /// <summary>
    /// Reads the string the server writes for a non-finite float in a FLOAT64 or FLOAT32 cell or array
    /// element: <c>"Infinity"</c>, <c>"-Infinity"</c> or <c>"NaN"</c>. JSON has no number for these
    /// values, so a server with the PostgreSQL float rule sends them as strings, and the column's type
    /// still says float. Without this, the cell decoded as a String holding the name, so a value read
    /// over REST differed from the same value read over gRPC, which carries the IEEE double. Only these
    /// three spellings are values; any other string in a float column stays a String, as before.
    /// <para>The DOM form of this method is <see cref="TryNonFiniteFloat(JsonElement, out double)"/>;
    /// the two decoders must stay in step.</para>
    /// </summary>
    private static bool TryNonFiniteFloat(ref Utf8JsonReader reader, out double value)
    {
        if (reader.ValueTextEquals("Infinity"u8))
            value = double.PositiveInfinity;
        else if (reader.ValueTextEquals("-Infinity"u8))
            value = double.NegativeInfinity;
        else if (reader.ValueTextEquals("NaN"u8))
            value = double.NaN;
        else
        {
            value = 0;
            return false;
        }

        return true;
    }

    /// <summary>The <see cref="JsonElement"/> form of <see cref="TryNonFiniteFloat(ref Utf8JsonReader, out double)"/>.</summary>
    private static bool TryNonFiniteFloat(JsonElement cell, out double value)
    {
        if (cell.ValueEquals("Infinity"u8))
            value = double.PositiveInfinity;
        else if (cell.ValueEquals("-Infinity"u8))
            value = double.NegativeInfinity;
        else if (cell.ValueEquals("NaN"u8))
            value = double.NaN;
        else
        {
            value = 0;
            return false;
        }

        return true;
    }
}
