
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers.Binary;
using Google.Protobuf;
using Grpc = CamusDB.Grpc;

namespace CamusDB.Client.Transport;

/// <summary>
/// The single mapping point between the client's <see cref="ColumnValue"/> and the gRPC
/// <see cref="Grpc.Value"/> message — the gRPC-side analogue of the JSON codec in
/// <see cref="CamusResultSet"/>/<see cref="CamusCommand"/>. Covers all fourteen
/// <see cref="ColumnType"/> cases per the protocol's compact-raw rules (Id in its own field, Date/DateTime
/// as raw UTC ticks, UUID as 16 big-endian bytes, NUMERIC as decimal text, JSONB as JSON text, Array carrying its element type).
///
/// <para>Unlike the positional REST rows — whose cells are decoded against a possibly mis-inferred
/// declared type — a gRPC <see cref="Grpc.Value"/> is self-describing, so <see cref="Decode"/> reads the
/// oneof case directly and the JOIN uuid mis-typing that bites the REST reader cannot occur here.</para>
/// </summary>
internal static class GrpcValueCodec
{
    /// <summary>Encodes a client <see cref="ColumnValue"/> (a bound parameter) into a gRPC <see cref="Grpc.Value"/>.</summary>
    internal static Grpc.Value Encode(in ColumnValue column)
    {
        switch (column.Type)
        {
            case ColumnType.Null:
                return new Grpc.Value { NullValue = Grpc.NullValue.Unset };

            case ColumnType.Id:
                return new Grpc.Value { IdValue = column.StrValue ?? "" };

            case ColumnType.Integer64:
                return new Grpc.Value { Int64Value = column.LongValue };

            case ColumnType.String:
                return new Grpc.Value { StringValue = column.StrValue ?? "" };

            case ColumnType.Bool:
                return new Grpc.Value { BoolValue = column.BoolValue };

            case ColumnType.Float64:
                return new Grpc.Value { Float64Value = column.FloatValue };

            case ColumnType.Float32:
                return new Grpc.Value { Float32Value = (float)column.FloatValue };

            case ColumnType.Bytes:
                return new Grpc.Value { BytesValue = ByteString.CopyFrom(column.BytesValue ?? []) };

            case ColumnType.Date:
                return new Grpc.Value { DateValue = column.LongValue };

            case ColumnType.DateTime:
                return new Grpc.Value { DatetimeValue = column.LongValue };

            case ColumnType.Uuid:
                return new Grpc.Value { UuidValue = UuidToByteString(column) };

            case ColumnType.Numeric:
                return new Grpc.Value { NumericValue = column.StrValue ?? "" };

            case ColumnType.Jsonb:
                return new Grpc.Value { JsonValue = column.StrValue ?? "" };

            case ColumnType.Array:
                return EncodeArray(column);

            default:
                throw new CamusException("CADB0400", $"Cannot encode ColumnType {column.Type} for gRPC");
        }
    }

    /// <summary>Decodes a gRPC <see cref="Grpc.Value"/> (a result cell) into a client <see cref="ColumnValue"/>,
    /// reading the self-describing oneof case rather than trusting the declared column type.</summary>
    /// <exception cref="CamusException">The value has a kind that this client does not know, which is
    /// how a column type newer than the client arrives. See <see cref="UnknownKind"/>.</exception>
    internal static ColumnValue Decode(Grpc.Value value)
    {
        switch (value.KindCase)
        {
            // A Value with no field set. The server sends NullValue for NULL, but an empty Value has
            // always read as NULL, so it still does. A oneof field that this client's proto does not
            // have also arrives here, as an unknown field that the parser keeps: that is a value of
            // a newer type, and it must not read as NULL.
            case Grpc.Value.KindOneofCase.None:
                if (value.CalculateSize() == 0)
                    return ColumnValue.Null;

                throw UnknownKind(value);

            case Grpc.Value.KindOneofCase.NullValue:
                return ColumnValue.Null;

            case Grpc.Value.KindOneofCase.IdValue:
                return new ColumnValue { Type = ColumnType.Id, StrValue = value.IdValue };

            case Grpc.Value.KindOneofCase.Int64Value:
                return new ColumnValue { Type = ColumnType.Integer64, LongValue = value.Int64Value };

            case Grpc.Value.KindOneofCase.StringValue:
                return new ColumnValue { Type = ColumnType.String, StrValue = value.StringValue };

            case Grpc.Value.KindOneofCase.BoolValue:
                return new ColumnValue { Type = ColumnType.Bool, BoolValue = value.BoolValue };

            case Grpc.Value.KindOneofCase.Float64Value:
                return new ColumnValue { Type = ColumnType.Float64, FloatValue = value.Float64Value };

            case Grpc.Value.KindOneofCase.Float32Value:
                return new ColumnValue { Type = ColumnType.Float32, FloatValue = value.Float32Value };

            case Grpc.Value.KindOneofCase.BytesValue:
                return new ColumnValue { Type = ColumnType.Bytes, BytesValue = value.BytesValue.ToByteArray() };

            case Grpc.Value.KindOneofCase.DateValue:
                return new ColumnValue { Type = ColumnType.Date, LongValue = value.DateValue };

            case Grpc.Value.KindOneofCase.DatetimeValue:
                return new ColumnValue { Type = ColumnType.DateTime, LongValue = value.DatetimeValue };

            case Grpc.Value.KindOneofCase.UuidValue:
                return DecodeUuid(value.UuidValue);

            case Grpc.Value.KindOneofCase.NumericValue:
                return new ColumnValue { Type = ColumnType.Numeric, StrValue = value.NumericValue };

            // The server sends the PostgreSQL text form, the form the REST decoder also gives.
            case Grpc.Value.KindOneofCase.JsonValue:
                return new ColumnValue { Type = ColumnType.Jsonb, StrValue = value.JsonValue };

            case Grpc.Value.KindOneofCase.ArrayValue:
                return DecodeArray(value.ArrayValue);

            default:
                throw UnknownKind(value);
        }
    }

    /// <summary>
    /// The error for a value that this client cannot decode. Before 0.19.9 such a value read as NULL with
    /// no error, so a tool such as camus-dump wrote NULL for each value of a type newer than its client,
    /// and the data was lost on the load.
    /// </summary>
    private static CamusException UnknownKind(Grpc.Value value)
    {
        string version = typeof(GrpcValueCodec).Assembly.GetName().Version?.ToString(3) ?? "";
        string field = FirstFieldNumber(value) is int number
            ? "field " + number.ToString(System.Globalization.CultureInfo.InvariantCulture)
            : "kind " + value.KindCase;

        return new CamusException(
            "CADB0000",
            $"The server sent a value in gRPC Value {field}, which CamusDB.Client {version} does not know. " +
            "The column has a type that is newer than this client. Update CamusDB.Client to read it.");
    }

    /// <summary>
    /// The field number of the first field in the value. The parser keeps a field that it does not know,
    /// and writes it back when the message is serialized, so the number is still there.
    /// </summary>
    private static int? FirstFieldNumber(Grpc.Value value)
    {
        CodedInputStream input = new(value.ToByteArray());
        uint tag = input.ReadTag();

        return tag == 0 ? null : WireFormat.GetTagFieldNumber(tag);
    }

    private static Grpc.Value EncodeArray(in ColumnValue column)
    {
        Grpc.ArrayValue array = new() { ElementType = ToGrpcColumnType(column.ArrayElementType) };

        if (column.ArrayValues is { } items)
        {
            foreach (ColumnValue item in items)
                array.Items.Add(Encode(item));
        }

        return new Grpc.Value { ArrayValue = array };
    }

    private static ColumnValue DecodeArray(Grpc.ArrayValue array)
    {
        List<ColumnValue> values = new(array.Items.Count);
        foreach (Grpc.Value item in array.Items)
            values.Add(Decode(item));

        return new ColumnValue
        {
            Type = ColumnType.Array,
            ArrayValues = values,
            ArrayElementType = ToClientColumnType(array.ElementType),
        };
    }

    private static ColumnValue DecodeUuid(ByteString uuid)
    {
        if (uuid.Length != 16)
            throw new CamusException("CADB0000", $"UUID value must be 16 bytes, got {uuid.Length}");

        ReadOnlySpan<byte> bytes = uuid.Span;
        return new ColumnValue
        {
            Type = ColumnType.Uuid,
            UuidHigh = BinaryPrimitives.ReadInt64BigEndian(bytes[..8]),
            LongValue = BinaryPrimitives.ReadInt64BigEndian(bytes[8..]),
        };
    }

    // A UUID parameter reaches here with the raw high/low halves populated (how CamusCommand builds a
    // Guid parameter), or as a canonical string (a string-typed parameter, or a hand-built value). Both
    // collapse to the same 16 big-endian bytes the wire wants (high||low); the halves path serializes
    // directly with no string parse and no intermediate array. Zero halves fall through to the string
    // forms so an all-zeros Guid carried as a string still encodes correctly.
    private static ByteString UuidToByteString(in ColumnValue column)
    {
        Span<byte> bytes = stackalloc byte[16];

        if (column.UuidHigh != 0 || column.LongValue != 0)
        {
            BinaryPrimitives.WriteInt64BigEndian(bytes[..8], column.UuidHigh);
            BinaryPrimitives.WriteInt64BigEndian(bytes[8..], column.LongValue);
        }
        else
        {
            Guid guid;
            if (!string.IsNullOrEmpty(column.StrValue))
                guid = Guid.Parse(column.StrValue);
            else if (!string.IsNullOrEmpty(column.UuidValue))
                guid = Guid.Parse(column.UuidValue);
            else
                guid = column.AsGuid();

            guid.TryWriteBytes(bytes, bigEndian: true, out _);
        }

        return ByteString.CopyFrom(bytes);
    }

    // The gRPC and client ColumnType enums both mirror the engine's frozen integers exactly, so the
    // mapping is a straight integer cast in either direction.
    internal static Grpc.ColumnType ToGrpcColumnType(ColumnType type) => (Grpc.ColumnType)(int)type;

    internal static ColumnType ToClientColumnType(Grpc.ColumnType type) => (ColumnType)(int)type;
}
