/**
 * This file is part of CamusDB
 *
 * Live coverage for the warning of a time-travel copy that inserts no rows, on both transports: an
 * INSERT … SELECT … AS OF SYSTEM TIME and a CREATE TABLE … AS SELECT … AS OF SYSTEM TIME, read through
 * ExecuteNonQueryAsync, a reader and ExecuteDDLAsync. A copy that inserts rows has no warning.
 * Requires a server that sends the warning (CamusDB 0.19.0 or later), so the tests are opt-in: set
 * CAMUSDB_TEST_WARNINGS=true. The REST endpoint comes from CAMUSDB_TEST_ENDPOINT (default
 * localhost:5095), and the gRPC endpoint from CAMUSDB_TEST_GRPC_ENDPOINT (default localhost:5096). The
 * tests create their tables in the database "test".
 */

namespace CamusDB.Client.Tests;

public class TestReplyWarningLive
{
    private static bool Enabled
        => string.Equals(Environment.GetEnvironmentVariable("CAMUSDB_TEST_WARNINGS"), "true", StringComparison.OrdinalIgnoreCase);

    private static string ConnString(string protocol) => protocol == "grpc"
        ? $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_GRPC_ENDPOINT") ?? "http://localhost:5096"};Database=test;Protocol=grpc"
        : $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_ENDPOINT") ?? "http://localhost:5095"};Database=test";

    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task EmptyTimeTravelCopyHasWarning(string protocol)
    {
        if (!Enabled)
            return;

        await using CamusConnection connection = new(new CamusConnectionStringBuilder(ConnString(protocol)));
        await connection.OpenAsync();

        string suffix = Guid.NewGuid().ToString("n")[..10];
        string source = $"warn_src_{suffix}";

        await DdlAsync(connection, $"CREATE TABLE {source} (id INT64 PRIMARY KEY, v STRING)");
        await DdlAsync(connection, $"CREATE TABLE warn_dst_{suffix} (id INT64 PRIMARY KEY, v STRING)");

        // The source has no rows for 3 s, then one row. A snapshot 4 s back from 2 s after the insert is
        // in the empty window, and a snapshot 1 s back has the row.
        await Task.Delay(TimeSpan.FromSeconds(3));
        await using (CamusCommand insert = connection.CreateCamusCommand($"INSERT INTO {source} (id, v) VALUES (1, 'a')"))
            await insert.ExecuteNonQueryAsync();
        await Task.Delay(TimeSpan.FromSeconds(2));

        // INSERT … SELECT through ExecuteNonQueryAsync and through a reader.
        await using CamusCommand copy = connection.CreateCamusCommand(
            $"INSERT INTO warn_dst_{suffix} (id, v) SELECT id, v FROM {source} AS OF SYSTEM TIME '-4s'");

        Assert.Equal(0, await copy.ExecuteNonQueryAsync());
        Assert.Contains("inserted no rows", copy.LastWarning);

        await using (CamusDataReader reader = await copy.ExecuteReaderAsync())
        {
            Assert.Equal(0, reader.RecordsAffected);
            Assert.Contains("inserted no rows", reader.Warning);
        }

        // CREATE TABLE … AS SELECT through ExecuteDDLAsync.
        await using CamusCommand create = connection.CreateCamusCommand(
            $"CREATE TABLE warn_ctas_{suffix} AS SELECT v FROM {source} AS OF SYSTEM TIME '-4s'");

        Assert.True(await create.ExecuteDDLAsync());
        Assert.False(string.IsNullOrEmpty(create.LastWarning));

        // A copy that inserts rows has no warning.
        await using CamusCommand full = connection.CreateCamusCommand(
            $"INSERT INTO warn_dst_{suffix} (id, v) SELECT id, v FROM {source} AS OF SYSTEM TIME '-1s'");

        Assert.Equal(1, await full.ExecuteNonQueryAsync());
        Assert.Null(full.LastWarning);

        await using CamusCommand fullCreate = connection.CreateCamusCommand(
            $"CREATE TABLE warn_ctas2_{suffix} AS SELECT v FROM {source} AS OF SYSTEM TIME '-1s'");

        Assert.True(await fullCreate.ExecuteDDLAsync());
        Assert.Null(fullCreate.LastWarning);
    }

    private static async Task DdlAsync(CamusConnection connection, string sql)
    {
        await using CamusCommand command = connection.CreateCamusCommand(sql);
        await command.ExecuteDDLAsync();
    }
}
