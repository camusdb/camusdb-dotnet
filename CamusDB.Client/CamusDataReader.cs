/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections;
using System.Data.Common;
using System.Globalization;
using System.Runtime.InteropServices;

namespace CamusDB.Client;

public class CamusDataReader : DbDataReader
{
    private bool isClosed;

    private CamusRowSource source;

    private string[] columnNames;

    private readonly CamusOperation? operation;

    /// <summary>The result sets after the current one, for a reader over several statements. Null for
    /// a reader over one statement.</summary>
    private readonly CamusRowSource[]? laterResults;

    private int nextResult;

    /// <summary>The rows that all the statements of a reader over several statements wrote. Null for a
    /// reader over one statement, which reports the count of its row source.</summary>
    private readonly int? totalRecordsAffected;

    public override int Depth => 0;

    public override int FieldCount => columnNames.Length;

    public override bool HasRows => source.HasRows;

    public override bool IsClosed => isClosed;

    public override int RecordsAffected => totalRecordsAffected ?? source.RecordsAffected;

    public override object this[string name] => GetValue(GetOrdinal(name));

    public override object this[int ordinal] => GetValue(ordinal);

    /// <summary>
    /// Query result cache resolution for the <c>SELECT</c> that produced this reader, or
    /// <see langword="null"/> when the query carried no <c>{cache=…}</c> hint.
    /// </summary>
    public CamusCacheMetadata? CacheMetadata { get; }

    /// <summary>
    /// The warning the server sent with the <c>INSERT</c>, <c>UPDATE</c> or <c>DELETE</c> that produced
    /// this reader, or <see langword="null"/>. Always null for a query. See
    /// <see cref="CamusCommand.LastWarning"/>.
    /// </summary>
    public string? Warning { get; internal init; }

    public CamusDataReader(CamusResultSet resultSet, CamusCacheMetadata? cacheMetadata = null)
        : this(CamusRowSource.Buffered(resultSet), cacheMetadata)
    {
    }

    public CamusDataReader(int recordsAffected)
        : this(CamusRowSource.Buffered(CamusResultSet.Empty, recordsAffected))
    {
    }

    /// <summary>
    /// Builds a reader over an arbitrary row source — the streaming NDJSON source for
    /// <see cref="CamusCommand.ExecuteStreamReaderAsync()"/>, or the buffered source the public
    /// constructors wrap. The schema (column names) is captured up front, so it is reported the same way
    /// regardless of delivery mode.
    ///
    /// <para><paramref name="operation"/> is the telemetry operation of a streaming read. The reader ends
    /// it at the last row, at a read failure, or at close, whichever comes first.</para>
    /// </summary>
    internal CamusDataReader(CamusRowSource source, CamusCacheMetadata? cacheMetadata = null, CamusOperation? operation = null)
    {
        this.source = source;
        columnNames = source.ColumnNames;
        CacheMetadata = cacheMetadata;
        this.operation = operation;
    }

    private CamusDataReader(CamusRowSource first, CamusRowSource[] laterResults, int recordsAffected)
        : this(first)
    {
        this.laterResults = laterResults;
        totalRecordsAffected = recordsAffected;
    }

    /// <summary>
    /// A reader over the result sets of several statements, such as the statements of one pipeline that
    /// return rows. It starts on the first result set, and <see cref="NextResult"/> moves to the next
    /// one. <see cref="RecordsAffected"/> is <paramref name="recordsAffected"/>: the rows that all the
    /// statements wrote, also the statements that return no result set. With no result set, the reader
    /// has no columns and no rows.
    /// </summary>
    internal static CamusDataReader OfResults(IReadOnlyList<CamusDataReader> results, int recordsAffected)
    {
        if (results.Count == 0)
            return new CamusDataReader(CamusRowSource.Buffered(CamusResultSet.Empty, recordsAffected), [], recordsAffected);

        CamusRowSource[] later = new CamusRowSource[results.Count - 1];
        for (int i = 1; i < results.Count; i++)
            later[i - 1] = results[i].source;

        return new CamusDataReader(results[0].source, later, recordsAffected);
    }

    public override void Close()
    {
        isClosed = true;
        operation?.Complete();
    }

    public override bool Read()
    {
        ThrowIfClosed();

        if (operation is null)
            return source.Read();

        try
        {
            bool read = source.Read();
            if (!read)
                operation.Complete();
            return read;
        }
        catch (Exception ex) when (CamusOperation.Fail(operation, ex))
        {
            throw;
        }
    }

    public override async Task<bool> ReadAsync(CancellationToken cancellationToken)
    {
        ThrowIfClosed();

        if (operation is null)
            return await source.ReadAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            bool read = await source.ReadAsync(cancellationToken).ConfigureAwait(false);
            if (!read)
                operation.Complete();
            return read;
        }
        catch (Exception ex) when (CamusOperation.Fail(operation, ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Moves to the next result set. A reader over one statement has one result set, so this returns
    /// <see langword="false"/>. A reader over several statements moves to the result set of the next
    /// statement that returned one.
    /// </summary>
    public override bool NextResult()
    {
        if (laterResults is null || nextResult >= laterResults.Length)
            return false;

        ThrowIfClosed();

        source.Dispose();
        source = laterResults[nextResult++];
        columnNames = source.ColumnNames;
        return true;
    }

    /// <summary>
    /// Resolves a column name to its ordinal. The server stores identifiers in the case they were
    /// declared and echoes result column names in the case they were written in the SQL text, while
    /// comparing identifiers case-insensitively. The reader mirrors that: an exact match wins, and a
    /// case-insensitive match is accepted as a fallback so <c>reader["Name"]</c> resolves a column the
    /// query spelled <c>name</c>.
    /// </summary>
    public override int GetOrdinal(string name)
    {
        for (int i = 0; i < columnNames.Length; i++)
        {
            if (string.Equals(columnNames[i], name, StringComparison.Ordinal))
                return i;
        }

        for (int i = 0; i < columnNames.Length; i++)
        {
            if (string.Equals(columnNames[i], name, StringComparison.OrdinalIgnoreCase))
                return i;
        }

        throw new IndexOutOfRangeException($"Column '{name}' was not found.");
    }

    public override string GetName(int ordinal) => columnNames[ordinal];

    /// <summary>
    /// The name of the column's <see cref="ColumnType"/>, or <c>Interval</c> for an interval column. An
    /// interval arrives as its ISO-8601 text in a string column, so <see cref="GetFieldType"/> is
    /// <see cref="string"/>, and this name tells it from a string with the same text. A server older than
    /// the interval mark gives <c>String</c>.
    /// </summary>
    public override string GetDataTypeName(int ordinal)
    {
        ColumnType type = ColumnTypeAt(ordinal);

        return type == ColumnType.String && source.IntervalColumns?[ordinal] == true ? "Interval" : type.ToString();
    }

    /// <summary>
    /// Resolves a column's declared type. Prefers the server-supplied schema (available even with zero
    /// rows) and otherwise falls back to the type of the cell in the current row — the only source when
    /// an older server inferred the schema from rows.
    /// </summary>
    private ColumnType ColumnTypeAt(int ordinal)
    {
        ColumnType[]? types = source.ColumnTypes;

        if (types is not null)
        {
            if (ordinal < 0 || ordinal >= types.Length)
                throw new IndexOutOfRangeException();

            return types[ordinal];
        }

        return Cell(ordinal).Type;
    }

    public override Type GetFieldType(int ordinal) => ColumnTypeAt(ordinal) switch
    {
        ColumnType.Bool => typeof(bool),
        ColumnType.Float64 => typeof(double),
        ColumnType.Float32 => typeof(float),
        ColumnType.Id => typeof(string),
        ColumnType.Integer64 => typeof(long),
        ColumnType.Bytes => typeof(byte[]),
        ColumnType.Date => typeof(DateTime),
        ColumnType.DateTime => typeof(DateTime),
        ColumnType.Array => typeof(object[]),
        ColumnType.Uuid => typeof(Guid),
        ColumnType.Numeric => typeof(decimal),
        ColumnType.Jsonb => typeof(string),
        ColumnType.Null => typeof(DBNull),
        ColumnType.String => typeof(string),
        _ => typeof(object)
    };

    public override object GetValue(int ordinal) => ConvertToClr(in Cell(ordinal));

    // ColumnValue is a sizeable struct; take it by 'in' to avoid copying it on the per-cell path.
    private static object ConvertToClr(in ColumnValue value) => value.Type switch
    {
        ColumnType.Bool => value.BoolValue,
        ColumnType.Float64 => value.FloatValue,
        ColumnType.Float32 => (float)value.FloatValue,
        ColumnType.Id => value.StrValue ?? "",
        ColumnType.Integer64 => value.LongValue,
        ColumnType.Bytes => value.BytesValue ?? Array.Empty<byte>(),
        ColumnType.Date => new DateTime(value.LongValue, DateTimeKind.Utc),
        ColumnType.DateTime => new DateTime(value.LongValue, DateTimeKind.Utc),
        ColumnType.Array => ConvertArray(in value),
        ColumnType.Uuid => value.AsGuid(),
        ColumnType.Numeric => CamusNumeric.ToDecimal(value.StrValue),
        // The document's JSON text. GetFieldValue parses it into a JsonDocument, JsonElement or JsonNode.
        ColumnType.Jsonb => value.StrValue ?? "",
        ColumnType.Null => DBNull.Value,
        ColumnType.String => value.StrValue ?? "",
        _ => DBNull.Value
    };

    private static object?[] ConvertArray(in ColumnValue value)
    {
        ReadOnlySpan<ColumnValue> elements = CollectionsMarshal.AsSpan(value.ArrayValues);
        object?[] result = new object?[elements.Length];

        for (int i = 0; i < elements.Length; i++)
            result[i] = elements[i].Type == ColumnType.Null ? null : ConvertToClr(in elements[i]);

        return result;
    }

    /// <summary>
    /// Builds a common typed array straight from the stored cells, with no boxed intermediate array and
    /// no reflective element assignment. Returns null — meaning "use the general conversion" — for any
    /// element type the fast path does not represent exactly, so numeric conversion, overflow, null and
    /// nested-array behaviour stay the responsibility of the one general path.
    /// </summary>
    private static object? MaterializeTypedArray(in ColumnValue column, Type target)
    {
        ReadOnlySpan<ColumnValue> elements = CollectionsMarshal.AsSpan(column.ArrayValues);

        if (target == typeof(long[]))
        {
            long[] result = new long[elements.Length];

            for (int i = 0; i < elements.Length; i++)
            {
                if (elements[i].Type != ColumnType.Integer64)
                    return null;

                result[i] = elements[i].LongValue;
            }

            return result;
        }

        if (target == typeof(int[]))
        {
            int[] result = new int[elements.Length];

            for (int i = 0; i < elements.Length; i++)
            {
                if (elements[i].Type != ColumnType.Integer64)
                    return null;

                // Checked, as Convert.ChangeType is on the general path: a value out of range throws.
                result[i] = checked((int)elements[i].LongValue);
            }

            return result;
        }

        // Numeric cells convert as the general path converts their boxed value: Convert.ToDouble and
        // Convert.ToSingle are plain casts from long, float and double.
        if (target == typeof(double[]))
        {
            double[] result = new double[elements.Length];

            for (int i = 0; i < elements.Length; i++)
            {
                ref readonly ColumnValue element = ref elements[i];

                switch (element.Type)
                {
                    case ColumnType.Float64:
                        result[i] = element.FloatValue;
                        break;

                    case ColumnType.Float32:
                        result[i] = (float)element.FloatValue;
                        break;

                    case ColumnType.Integer64:
                        result[i] = element.LongValue;
                        break;

                    default:
                        return null;
                }
            }

            return result;
        }

        if (target == typeof(float[]))
        {
            float[] result = new float[elements.Length];

            for (int i = 0; i < elements.Length; i++)
            {
                ref readonly ColumnValue element = ref elements[i];

                switch (element.Type)
                {
                    case ColumnType.Float32 or ColumnType.Float64:
                        result[i] = (float)element.FloatValue;
                        break;

                    case ColumnType.Integer64:
                        result[i] = element.LongValue;
                        break;

                    default:
                        return null;
                }
            }

            return result;
        }

        if (target == typeof(bool[]))
        {
            bool[] result = new bool[elements.Length];

            for (int i = 0; i < elements.Length; i++)
            {
                if (elements[i].Type != ColumnType.Bool)
                    return null;

                result[i] = elements[i].BoolValue;
            }

            return result;
        }

        if (target == typeof(Guid[]))
        {
            Guid[] result = new Guid[elements.Length];

            for (int i = 0; i < elements.Length; i++)
            {
                if (elements[i].Type != ColumnType.Uuid)
                    return null;

                result[i] = elements[i].AsGuid();
            }

            return result;
        }

        if (target == typeof(string[]))
        {
            // A null element is representable here, and the general path stores it as null too.
            string?[] result = new string?[elements.Length];

            for (int i = 0; i < elements.Length; i++)
            {
                switch (elements[i].Type)
                {
                    case ColumnType.String or ColumnType.Id:
                        result[i] = elements[i].StrValue ?? "";
                        break;

                    case ColumnType.Null:
                        result[i] = null;
                        break;

                    default:
                        return null;
                }
            }

            return result;
        }

        // Nullable element types: the general path stores a null element as null and a value whose boxed
        // type is the underlying type as that value. Other cell types fall back to it, because
        // Convert.ChangeType cannot convert to a nullable type and it throws for them.
        if (target == typeof(long?[]))
            return MaterializeNullableArray(elements, ColumnType.Integer64, static (in ColumnValue v) => v.LongValue);

        if (target == typeof(double?[]))
            return MaterializeNullableArray(elements, ColumnType.Float64, static (in ColumnValue v) => v.FloatValue);

        if (target == typeof(bool?[]))
            return MaterializeNullableArray(elements, ColumnType.Bool, static (in ColumnValue v) => v.BoolValue);

        if (target == typeof(Guid?[]))
            return MaterializeNullableArray(elements, ColumnType.Uuid, static (in ColumnValue v) => v.AsGuid());

        return null;
    }

    private delegate T CellReader<T>(in ColumnValue cell);

    private static T?[]? MaterializeNullableArray<T>(ReadOnlySpan<ColumnValue> elements, ColumnType cellType, CellReader<T> read)
        where T : struct
    {
        T?[] result = new T?[elements.Length];

        for (int i = 0; i < elements.Length; i++)
        {
            ref readonly ColumnValue element = ref elements[i];

            if (element.Type == cellType)
                result[i] = read(in element);
            else if (element.Type != ColumnType.Null)
                return null;
        }

        return result;
    }

    public override int GetValues(object[] values)
    {
        int count = Math.Min(values.Length, FieldCount);

        for (int i = 0; i < count; i++)
            values[i] = GetValue(i);

        return count;
    }

    public override bool IsDBNull(int ordinal) => Cell(ordinal).Type == ColumnType.Null;

    public override bool GetBoolean(int ordinal)
    {
        ref readonly ColumnValue value = ref Cell(ordinal);

        return value.Type switch
        {
            ColumnType.Bool => value.BoolValue,
            ColumnType.Integer64 => value.LongValue != 0,
            _ => throw new InvalidCastException()
        };
    }

    public override byte GetByte(int ordinal)
    {
        long value = GetInt64(ordinal);

        if (value < byte.MinValue || value > byte.MaxValue)
            throw new OverflowException();

        return (byte)value;
    }

    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length)
    {
        ref readonly ColumnValue value = ref Cell(ordinal);
        byte[] data = value.Type == ColumnType.Bytes
            ? value.BytesValue ?? []
            : System.Text.Encoding.UTF8.GetBytes(GetString(ordinal));
        return CopyBuffer(data, dataOffset, buffer, bufferOffset, length);
    }

    /// <summary>
    /// Reads a <c>bytes</c> column as a float32 vector.
    ///
    /// <para>A vector is stored as tightly packed little-endian float32 elements with no header (see
    /// <see cref="CamusVector"/>), so this is the read side of that layout. A <c>NULL</c> embedding
    /// raises <see cref="InvalidCastException"/> like every other typed accessor; test it with
    /// <see cref="IsDBNull"/> first.</para>
    /// </summary>
    /// <exception cref="CamusException">
    /// <c>CADB0410</c> when the stored byte count is not a multiple of four.
    /// </exception>
    public float[] GetVector(int ordinal)
    {
        ref readonly ColumnValue value = ref Cell(ordinal);

        if (value.Type != ColumnType.Bytes)
            throw new InvalidCastException(
                $"Column {ordinal} is {value.Type}, not Bytes; a vector is read from a bytes column.");

        return CamusVector.ToFloats(value.BytesValue ?? []);
    }

    public override char GetChar(int ordinal)
    {
        string value = GetString(ordinal);

        if (value.Length != 1)
            throw new InvalidCastException();

        return value[0];
    }

    /// <summary>
    /// Copies characters out of a text column. The chunked contract invites repeated calls over one
    /// value, so the range is copied straight out of the string: materializing the whole value as a
    /// <c>char</c>[] per call made a full read of an <c>N</c>-character column in <c>K</c> chunks copy
    /// roughly <c>N × K</c> characters through <c>K</c> temporary arrays.
    /// </summary>
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length)
    {
        string data = GetString(ordinal);

        if (dataOffset < 0)
            throw new ArgumentOutOfRangeException(nameof(dataOffset));

        if (dataOffset >= data.Length)
            return 0;

        int available = data.Length - (int)dataOffset;
        int copied = Math.Min(available, length);

        // Spans rather than string.CopyTo: these raise the same exception types Array.Copy raised on the
        // previous implementation, so an invalid destination range still fails the way it always did.
        if (buffer is not null)
            data.AsSpan((int)dataOffset, copied).CopyTo(buffer.AsSpan(bufferOffset));

        return copied;
    }

    public override DateTime GetDateTime(int ordinal)
    {
        ref readonly ColumnValue column = ref Cell(ordinal);

        if (column.Type is ColumnType.Date or ColumnType.DateTime)
            return new DateTime(column.LongValue, DateTimeKind.Utc);

        object value = GetValue(ordinal);

        if (value is DateTime dateTime)
            return dateTime;

        return DateTime.Parse(
            Convert.ToString(value, CultureInfo.InvariantCulture)!,
            CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
    }

    /// <summary>
    /// Reads a NUMERIC column as a <see cref="decimal"/>. A NUMERIC holds 38 digits and a
    /// <see cref="decimal"/> holds 28 or 29, so a value that a <see cref="decimal"/> cannot hold exactly
    /// throws <see cref="InvalidCastException"/> and is never rounded. <see cref="GetString"/> gives its
    /// exact text.
    /// </summary>
    public override decimal GetDecimal(int ordinal)
    {
        ref readonly ColumnValue column = ref Cell(ordinal);

        if (column.Type == ColumnType.Numeric)
            return CamusNumeric.ToDecimal(column.StrValue);

        return Convert.ToDecimal(GetValue(ordinal), CultureInfo.InvariantCulture);
    }

    public override double GetDouble(int ordinal)
    {
        ref readonly ColumnValue value = ref Cell(ordinal);

        return value.Type switch
        {
            ColumnType.Float64 => value.FloatValue,
            ColumnType.Float32 => (float)value.FloatValue,
            ColumnType.Integer64 => value.LongValue,
            ColumnType.Numeric => CamusNumeric.ToDouble(value.StrValue),
            _ => throw new InvalidCastException()
        };
    }

    /// <summary>
    /// Returns the value of the specified column reconstructed as <typeparamref name="T"/>. Adds
    /// conversions the base <see cref="DbDataReader"/> cannot perform off the boxed CLR value —
    /// notably <see cref="DateOnly"/>, <see cref="TimeOnly"/>, <see cref="DateTimeOffset"/>,
    /// <see cref="byte"/>[] and <see cref="float"/> — so EF Core's typed materializers work.
    /// </summary>
    public override T GetFieldValue<T>(int ordinal)
    {
        // Exact-type scalars come straight from the cell. The base method unboxes GetValue, so it boxes
        // the value first. A cell of any other type still goes to the base method, so the cast contract
        // and its InvalidCastException do not change.
        if (typeof(T) == typeof(long) || typeof(T) == typeof(double) || typeof(T) == typeof(bool))
        {
            ref readonly ColumnValue cell = ref Cell(ordinal);

            if (typeof(T) == typeof(long) && cell.Type == ColumnType.Integer64)
                return (T)(object)cell.LongValue;

            if (typeof(T) == typeof(double) && cell.Type == ColumnType.Float64)
                return (T)(object)cell.FloatValue;

            // The boxed value of a NUMERIC cell is a decimal, which the base method cannot unbox as a
            // double or a long.
            if (cell.Type == ColumnType.Numeric)
            {
                if (typeof(T) == typeof(double))
                    return (T)(object)GetDouble(ordinal);

                if (typeof(T) == typeof(long))
                    return (T)(object)GetInt64(ordinal);
            }

            if (typeof(T) == typeof(bool) && cell.Type == ColumnType.Bool)
                return (T)(object)cell.BoolValue;

            return base.GetFieldValue<T>(ordinal);
        }

        Type target = typeof(T);

        if (target == typeof(decimal))
            return (T)(object)GetDecimal(ordinal);

        if (CamusJsonb.IsDocumentType(target))
            return (T)ParseDocument(ordinal, target)!;

        if (target == typeof(DateOnly))
            return (T)(object)DateOnly.FromDateTime(GetDateTime(ordinal));

        if (target == typeof(DateTime))
            return (T)(object)GetDateTime(ordinal);

        if (target == typeof(DateTimeOffset))
            return (T)(object)new DateTimeOffset(DateTime.SpecifyKind(GetDateTime(ordinal), DateTimeKind.Utc));

        if (target == typeof(TimeOnly))
            return (T)(object)TimeOnly.FromDateTime(GetDateTime(ordinal));

        if (target == typeof(TimeSpan))
            return (T)(object)GetTimeSpan(ordinal);

        if (target == typeof(CamusInterval))
            return (T)(object)GetInterval(ordinal);

        if (target == typeof(byte[]))
            return (T)(object)(Cell(ordinal).BytesValue ?? Array.Empty<byte>());

        // Typed arrays (long[], string[], double[], bool[], ...) from a native ARRAY column: the raw
        // value is an object?[]; project it into the requested element type.
        if (target.IsArray && Cell(ordinal) is { Type: ColumnType.Array })
        {
            ref readonly ColumnValue arrayColumn = ref Cell(ordinal);

            // The requested type is what the boxed conversion already produces; hand it over rather than
            // copying it into a second array of the same shape.
            if (target == typeof(object[]))
                return (T)(object)ConvertArray(in arrayColumn);

            if (MaterializeTypedArray(in arrayColumn, target) is { } fast)
                return (T)fast;

            Type elementType = target.GetElementType()!;
            object?[] source = ConvertArray(in arrayColumn);
            Array typed = Array.CreateInstance(elementType, source.Length);

            for (int i = 0; i < source.Length; i++)
            {
                object? element = source[i];
                if (element is null)
                    typed.SetValue(null, i);
                else
                    typed.SetValue(
                        elementType.IsInstanceOfType(element)
                            ? element
                            : Convert.ChangeType(element, elementType, CultureInfo.InvariantCulture),
                        i);
            }

            return (T)(object)typed;
        }

        if (target == typeof(float))
            return (T)(object)GetFloat(ordinal);

        if (target == typeof(Guid))
            return (T)(object)GetGuid(ordinal);

        return base.GetFieldValue<T>(ordinal);
    }

    /// <summary>
    /// Reads an <c>interval</c> value as a <see cref="CamusInterval"/>. The server sends an interval
    /// as its ISO-8601 text in a string column, so this reads a string cell. Use it for a value with
    /// a month part, such as the result of <c>age(a, b)</c>, which <see cref="GetTimeSpan"/> refuses.
    /// </summary>
    /// <exception cref="InvalidCastException">The cell is not a string, or its text is not an
    /// ISO-8601 interval.</exception>
    public CamusInterval GetInterval(int ordinal)
    {
        string text = IntervalText(ordinal, nameof(CamusInterval));

        try
        {
            return CamusInterval.Parse(text);
        }
        catch (Exception e) when (e is FormatException or OverflowException)
        {
            throw new InvalidCastException(
                $"Column '{GetName(ordinal)}' cannot be read as a {nameof(CamusInterval)}: {e.Message}", e);
        }
    }

    /// <summary>
    /// Reads an <c>interval</c> value as a <see cref="TimeSpan"/>. The server sends an interval as its
    /// ISO-8601 text in a string column. A string cell in the .NET <c>TimeSpan</c> form
    /// (<c>1.02:03:04</c>) is read too.
    /// </summary>
    /// <exception cref="InvalidCastException">The cell is not a string, the text is not an interval,
    /// the interval has a month part, or the value does not fit in a <see cref="TimeSpan"/>.</exception>
    public TimeSpan GetTimeSpan(int ordinal)
    {
        string text = IntervalText(ordinal, nameof(TimeSpan));

        if (!CamusInterval.TryParse(text, out CamusInterval interval))
        {
            if (TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out TimeSpan span))
                return span;

            throw new InvalidCastException(
                $"Column '{GetName(ordinal)}' cannot be read as a TimeSpan: '{text}' is not an ISO-8601 interval.");
        }

        try
        {
            return interval.ToTimeSpan();
        }
        catch (Exception e) when (e is InvalidOperationException or OverflowException)
        {
            throw new InvalidCastException($"Column '{GetName(ordinal)}' cannot be read as a TimeSpan: {e.Message}", e);
        }
    }

    private string IntervalText(int ordinal, string target)
    {
        ref readonly ColumnValue column = ref Cell(ordinal);

        if (column.Type != ColumnType.String)
            throw new InvalidCastException(
                $"Column '{GetName(ordinal)}' of type {column.Type} cannot be read as a {target}; an interval arrives as a string.");

        return column.StrValue ?? "";
    }

    /// <summary>
    /// Parses a <c>jsonb</c> cell, or a string cell that holds JSON text, as a <see cref="System.Text.Json.JsonDocument"/>,
    /// <see cref="System.Text.Json.JsonElement"/> or <see cref="System.Text.Json.Nodes.JsonNode"/>. Numbers keep their
    /// text, so a decimal read from the result is exact.
    /// </summary>
    private object? ParseDocument(int ordinal, Type target)
    {
        ref readonly ColumnValue column = ref Cell(ordinal);

        if (column.Type is not (ColumnType.Jsonb or ColumnType.String))
            throw new InvalidCastException(
                $"Column '{GetName(ordinal)}' of type {column.Type} cannot be read as {target.Name}; only a JSONB or a string column can.");

        return CamusJsonb.Parse(column.StrValue ?? "", target);
    }

    public override IEnumerator GetEnumerator()
    {
        while (Read())
            yield return this;
    }

    public override float GetFloat(int ordinal) => (float)GetDouble(ordinal);

    public override Guid GetGuid(int ordinal)
    {
        ref readonly ColumnValue column = ref Cell(ordinal);

        if (column.Type == ColumnType.Uuid)
            return column.AsGuid();

        // Non-UUID columns (e.g. a native `id`/ObjectId, which is 12 bytes / 24 hex chars, or a plain
        // string) cannot be reconstructed as a 16-byte Guid. Rather than letting Guid.Parse surface a
        // bare "Unrecognized Guid format" with no context, report the column name, its store type, and
        // the offending value so the mapping mistake is actionable (map the property as string, or
        // declare the column as `uuid`).
        string raw = GetString(ordinal);

        if (Guid.TryParse(raw, out Guid parsed))
            return parsed;

        throw new FormatException(
            $"Column '{GetName(ordinal)}' of type {column.Type} cannot be read as a Guid: the value " +
            $"'{raw}' is not a valid UUID. Map this property as a string, or declare the column as a " +
            $"'uuid' type if it should hold Guids.");
    }

    public override short GetInt16(int ordinal)
    {
        long value = GetInt64(ordinal);

        if (value < short.MinValue || value > short.MaxValue)
            throw new OverflowException();

        return (short)value;
    }

    public override int GetInt32(int ordinal)
    {
        long value = GetInt64(ordinal);

        if (value < int.MinValue || value > int.MaxValue)
            throw new OverflowException();

        return (int)value;
    }

    public override long GetInt64(int ordinal)
    {
        ref readonly ColumnValue value = ref Cell(ordinal);

        return value.Type switch
        {
            ColumnType.Integer64 => value.LongValue,
            ColumnType.Float64 => checked((long)value.FloatValue),
            ColumnType.Numeric => decimal.ToInt64(CamusNumeric.ToDecimal(value.StrValue)),
            _ => throw new InvalidCastException()
        };
    }

    public override string GetString(int ordinal)
    {
        ref readonly ColumnValue value = ref Cell(ordinal);

        return value.Type switch
        {
            ColumnType.Id => value.StrValue ?? "",
            ColumnType.String => value.StrValue ?? "",
            ColumnType.Uuid => value.UuidValue ?? value.AsGuid().ToString("D"),
            // The exact text, also for a value wider than a decimal.
            ColumnType.Numeric => value.StrValue ?? "",
            ColumnType.Jsonb => value.StrValue ?? "",
            _ => Convert.ToString(GetValue(ordinal), CultureInfo.InvariantCulture) ?? ""
        };
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            Close();
            source.Dispose();
            if (laterResults is not null)
            {
                for (int i = nextResult; i < laterResults.Length; i++)
                    laterResults[i].Dispose();
            }
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        Close();
        await source.DisposeAsync().ConfigureAwait(false);
        if (laterResults is not null)
        {
            for (int i = nextResult; i < laterResults.Length; i++)
                await laterResults[i].DisposeAsync().ConfigureAwait(false);
        }
        await base.DisposeAsync().ConfigureAwait(false);
    }

    public ColumnValue GetColumnValue(int ordinal) => Cell(ordinal);

    // By-reference access to the current row's cell — ColumnValue is a large struct, and every typed
    // getter goes through here, so the internal path never copies it per access.
    private ref readonly ColumnValue Cell(int ordinal)
    {
        if (ordinal < 0 || ordinal >= columnNames.Length)
            throw new IndexOutOfRangeException();

        ThrowIfClosed();

        return ref source.GetCell(ordinal);
    }

    private void ThrowIfClosed()
    {
        if (isClosed)
            throw new InvalidOperationException("The data reader is closed.");
    }

    private static long CopyBuffer<T>(T[] data, long dataOffset, T[]? buffer, int bufferOffset, int length)
    {
        if (dataOffset < 0)
            throw new ArgumentOutOfRangeException(nameof(dataOffset));

        if (dataOffset >= data.Length)
            return 0;

        int available = data.Length - (int)dataOffset;
        int copied = Math.Min(available, length);

        if (buffer is not null)
            Array.Copy(data, (int)dataOffset, buffer, bufferOffset, copied);

        return copied;
    }
}
