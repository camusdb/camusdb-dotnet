/**
 * This file is part of CamusDB
 *
 * Live coverage for the row count of CREATE TABLE … AS SELECT on both transports, through
 * ExecuteNonQueryAsync and through LastRecordsAffected after ExecuteDDLAsync. Other DDL reports zero.
 * Requires a server that sends the count (CamusDB 0.19.0 or later), so the tests are opt-in: set
 * CAMUSDB_TEST_DDL_ROWS=true. The REST endpoint comes from CAMUSDB_TEST_ENDPOINT (default
 * localhost:5095), and the gRPC endpoint from CAMUSDB_TEST_GRPC_ENDPOINT (default localhost:5096). The
 * tests create their tables in the database "test".
 */

namespace CamusDB.Client.Tests;

public class TestDdlRowCountLive
{
    private static bool Enabled
        => string.Equals(Environment.GetEnvironmentVariable("CAMUSDB_TEST_DDL_ROWS"), "true", StringComparison.OrdinalIgnoreCase);

    private static string ConnString(string protocol) => protocol == "grpc"
        ? $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_GRPC_ENDPOINT") ?? "http://localhost:5096"};Database=test;Protocol=grpc"
        : $"Endpoint={Environment.GetEnvironmentVariable("CAMUSDB_TEST_ENDPOINT") ?? "http://localhost:5095"};Database=test";

    [Theory]
    [InlineData("rest")]
    [InlineData("grpc")]
    public async Task CreateTableAsSelectReportsTheCopiedRows(string protocol)
    {
        if (!Enabled)
            return;

        await using CamusConnection connection = new(new CamusConnectionStringBuilder(ConnString(protocol)));
        await connection.OpenAsync();

        string suffix = Guid.NewGuid().ToString("n")[..10];
        string source = $"ctas_src_{suffix}";

        await using (CamusCommand create = connection.CreateCamusCommand($"CREATE TABLE {source} (id INT64 PRIMARY KEY, v STRING)"))
        {
            Assert.Equal(0, await create.ExecuteNonQueryAsync());
            Assert.Equal(0, create.LastRecordsAffected);
        }

        await using (CamusCommand insert = connection.CreateCamusCommand(
            $"INSERT INTO {source} (id, v) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e'),(6,'f')"))
            Assert.Equal(6, await insert.ExecuteNonQueryAsync());

        await using (CamusCommand copy = connection.CreateCamusCommand($"CREATE TABLE ctas_a_{suffix} AS SELECT v FROM {source}"))
            Assert.Equal(6, await copy.ExecuteNonQueryAsync());

        await using (CamusCommand copy = connection.CreateCamusCommand($"CREATE TABLE ctas_b_{suffix} AS SELECT v FROM {source} WHERE id > 4"))
        {
            Assert.True(await copy.ExecuteDDLAsync());
            Assert.Equal(2, copy.LastRecordsAffected);
        }
    }
}
