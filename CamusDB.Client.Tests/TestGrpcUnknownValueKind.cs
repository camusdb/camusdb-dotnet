/**
 * This file is part of CamusDB
 *
 * A gRPC Value whose oneof field this client's proto does not have. A newer server sends one for a
 * column type that is newer than the client (Vorpal a1da895c). Up to client 0.19.8 the codec read
 * it as NULL with no error, so camus-dump wrote NULL for JSONB and NUMERIC values with an old client.
 * Now it is an error. No server is required.
 */

using Google.Protobuf;
using CamusDB.Client.Transport;
using Grpc = CamusDB.Grpc;

namespace CamusDB.Client.Tests;

public class TestGrpcUnknownValueKind
{
    /// <summary>A field number that no Value field of this client uses.</summary>
    private const int UnknownField = 15;

    [Fact]
    public void UnknownFieldNumberIsAnError()
    {
        Grpc.Value value = Grpc.Value.Parser.ParseFrom(UnknownValueBytes());

        Assert.Equal(Grpc.Value.KindOneofCase.None, value.KindCase);

        CamusException error = Assert.Throws<CamusException>(() => GrpcValueCodec.Decode(value));

        Assert.Equal("CADB0000", error.Code);
        Assert.Contains("field 15", error.Message);
        Assert.Contains("Update CamusDB.Client", error.Message);
    }

    [Fact]
    public void EmptyValueStillReadsAsNull()
    {
        Grpc.Value value = Grpc.Value.Parser.ParseFrom([]);

        Assert.Equal(ColumnType.Null, GrpcValueCodec.Decode(value).Type);
    }

    [Fact]
    public void NullValueStillReadsAsNull()
    {
        Assert.Equal(ColumnType.Null, GrpcValueCodec.Decode(new Grpc.Value { NullValue = Grpc.NullValue.Unset }).Type);
    }

    [Fact]
    public void UnknownArrayItemIsAnError()
    {
        Grpc.ArrayValue array = new() { ElementType = Grpc.ColumnType.String };
        array.Items.Add(new Grpc.Value { StringValue = "a" });
        array.Items.Add(Grpc.Value.Parser.ParseFrom(UnknownValueBytes()));

        CamusException error = Assert.Throws<CamusException>(() => GrpcValueCodec.Decode(new Grpc.Value { ArrayValue = array }));

        Assert.Contains("field 15", error.Message);
    }

    /// <summary>
    /// The full path of a streamed row: the unknown field must survive the parse of the outer
    /// messages, or the codec sees an empty Value and gives NULL again.
    /// </summary>
    [Fact]
    public void UnknownValueInStreamedRowIsAnError()
    {
        Grpc.ResultRow row = new();
        row.Values.Add(new Grpc.Value { Int64Value = 7 });
        row.Values.Add(new Grpc.Value { StringValue = "placeholder" });

        // Replace the second value with one that has only the unknown field.
        byte[] wire = new Grpc.QueryStreamMessage { Row = row }.ToByteArray();
        byte[] placeholder = new Grpc.Value { StringValue = "placeholder" }.ToByteArray();
        byte[] patched = Replace(wire, placeholder, UnknownValueBytes());

        Grpc.QueryStreamMessage message = Grpc.QueryStreamMessage.Parser.ParseFrom(patched);

        Assert.Equal(7, GrpcValueCodec.Decode(message.Row.Values[0]).LongValue);
        Assert.Throws<CamusException>(() => GrpcValueCodec.Decode(message.Row.Values[1]));
    }

    /// <summary>
    /// A Value with only field 15, a length-delimited field of 11 bytes. The encoded value has the
    /// same length (13 bytes) as the placeholder value in the streamed-row test, so the length
    /// prefixes around it stay correct.
    /// </summary>
    private static byte[] UnknownValueBytes()
    {
        using MemoryStream stream = new();
        CodedOutputStream output = new(stream);

        output.WriteTag(UnknownField, WireFormat.WireType.LengthDelimited);
        output.WriteBytes(ByteString.CopyFrom(new byte[11]));
        output.Flush();

        return stream.ToArray();
    }

    private static byte[] Replace(byte[] source, byte[] find, byte[] replacement)
    {
        Assert.Equal(find.Length, replacement.Length);

        int at = source.AsSpan().IndexOf(find);
        Assert.True(at >= 0);

        byte[] result = (byte[])source.Clone();
        replacement.CopyTo(result, at);
        return result;
    }
}
