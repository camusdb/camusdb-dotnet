/**
 * This file is part of CamusDB
 *
 * Live coverage for Vorpal 91e9e0d0, over gRPC: a CLOSE of a registration that a statement of a
 * pipeline still names must not fail that statement.
 *
 * The server runs a CLOSE at once, but a statement of a transaction runs only after the statements
 * before it, and it resolves its statement id only then. Here the first statement of the pipeline waits
 * on a row lock that another transaction holds, so the statements after it wait in the chain while the
 * test closes their registrations, as an eviction of the auto-prepare policy does. Before the fix the
 * second statement failed with CADB0520 "not prepared on this stream".
 *
 * The gRPC endpoint comes from CAMUSDB_TEST_GRPC_ENDPOINT (default localhost:5096). The server must read
 * the pipeline contract, so that the pipeline travels as one frame.
 */

using CamusDB.Client.Transport;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Client.Tests;

public sealed class TestPreparedCloseLive : BaseTest
{
    private static string GrpcEndpoint
        => Environment.GetEnvironmentVariable("CAMUSDB_TEST_GRPC_ENDPOINT") ?? "http://localhost:5096";

    private static CamusCommand Update(CamusConnection connection, string sql, string id)
    {
        CamusCommand update = connection.CreateCamusCommand(sql);
        update.Parameters.Add("@id", ColumnType.Id, id);
        return update;
    }

    [Fact]
    public async Task AClosedRegistrationDoesNotFailAStatementThatWaitsInItsTransaction()
    {
        // One stream, so the registrations, the pipeline and the CLOSE all travel on it.
        CamusConnectionStringBuilder settings = new($"Endpoint={GrpcEndpoint};Database=test;Protocol=grpc;ChannelPoolSize=1");

        await using CamusConnection connection = new(settings);
        await connection.OpenAsync();

        string table = await CreateTempTableAsync(connection, "prepared_close", "id OID PRIMARY KEY NOT NULL, v INT64 NOT NULL");
        string id = CamusObjectIdGenerator.GenerateAsString();
        await using (CamusCommand insert = connection.CreateCamusCommand($"INSERT INTO {table} (id, v) VALUES (@id, 0)"))
        {
            insert.Parameters.Add("@id", ColumnType.Id, id);
            Assert.Equal(1, await insert.ExecuteNonQueryAsync());
        }

        string[] texts = [.. Enumerable.Range(1, 4).Select(i => $"UPDATE {table} SET v = v + {i} WHERE id = @id")];
        foreach (string text in texts)
        {
            await using CamusCommand prepare = Update(connection, text, id);
            await prepare.PrepareAsync();
            Assert.True(settings.IsPrepared(text));
        }

        // Another transaction holds the row, so the first statement of the pipeline waits for it.
        await using CamusConnection other = new(settings);
        await other.OpenAsync();
        CamusTransaction blocker = await other.BeginTransactionAsync(new CamusTransactionOptions { Locking = CamusLocking.Pessimistic });
        await using (CamusCommand hold = Update(other, $"UPDATE {table} SET v = 100 WHERE id = @id", id))
        {
            hold.Transaction = blocker;
            Assert.Equal(1, await hold.ExecuteNonQueryAsync());
        }

        CamusTransaction transaction = await connection.BeginTransactionAsync(new CamusTransactionOptions { Locking = CamusLocking.Pessimistic });
        CamusPipeline pipeline = transaction.CreatePipeline();
        Task<int>[] counts = [.. texts.Select(text => pipeline.QueueNonQuery(Update(connection, text, id)))];
        Task sent = pipeline.CommitAsync();

        // Let the frame reach the server: the first statement then waits on the lock, the rest in the chain.
        await Task.Delay(150);
        Assert.False(sent.IsCompleted, "the first statement waits for the row lock");

        // What an eviction of the auto-prepare policy does for each statement it drops.
        ICamusTransport transport = settings.GetTransport();
        foreach (string text in texts[1..])
            await transport.ClosePreparedAsync(GrpcEndpoint, "test", text, CancellationToken.None);

        await blocker.CommitAsync();
        await sent;

        Assert.Equal(1, pipeline.Exchanges);
        foreach (Task<int> count in counts)
            Assert.Equal(1, await count);

        await using CamusCommand read = connection.CreateSelectCommand($"SELECT v FROM {table} WHERE id = @id");
        read.Parameters.Add("@id", ColumnType.Id, id);
        using CamusDataReader reader = await read.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal(100 + 1 + 2 + 3 + 4, reader.GetInt64(0));
    }
}
