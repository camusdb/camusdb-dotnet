/**
 * This file is part of CamusDB
 *
 * Offline coverage for the row count of a DDL reply over REST: a CREATE TABLE … AS SELECT reports the
 * rows it copied, through ExecuteNonQueryAsync and through CamusCommand.LastRecordsAffected after
 * ExecuteDDLAsync. Other DDL reports zero. The HTTP calls are faked with Flurl's HttpTest, so no server
 * is needed. TestDdlRowCountLive covers a real server on both transports.
 */

using Flurl.Http.Testing;

namespace CamusDB.Client.Tests;

public class TestDdlRowCount
{
    private static CamusConnection Connection(int port)
        => new(new CamusConnectionStringBuilder($"Endpoint=http://localhost:{port};Database=test;MaxAutoPrepare=0"));

    [Fact]
    public async Task NonQueryReturnsTheCopiedRows()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9530/execute-sql-ddl")
            .RespondWith("""{"status":"ok","rows":6,"warning":null,"code":null,"message":null}""");

        using CamusConnection connection = Connection(9530);
        await using CamusCommand command = connection.CreateCamusCommand("CREATE TABLE cp AS SELECT v FROM src");

        Assert.Equal(6, await command.ExecuteNonQueryAsync());
        Assert.Equal(6, command.LastRecordsAffected);
    }

    // ExecuteDDLAsync returns only success, so the count is on the command.
    [Fact]
    public async Task DdlKeepsTheCopiedRows()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9531/execute-sql-ddl")
            .RespondWith("""{"status":"ok","rows":6}""");

        using CamusConnection connection = Connection(9531);
        await using CamusCommand command = connection.CreateCamusCommand("CREATE TABLE cp AS SELECT v FROM src");

        Assert.True(await command.ExecuteDDLAsync());
        Assert.Equal(6, command.LastRecordsAffected);
    }

    // Other DDL writes no rows. An older server sends no rows field.
    [Theory]
    [InlineData(9532, """{"status":"ok","rows":0}""")]
    [InlineData(9533, """{"status":"ok"}""")]
    public async Task OtherDdlReturnsZero(int port, string reply)
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo($"http://localhost:{port}/execute-sql-ddl").RespondWith(reply);

        using CamusConnection connection = Connection(port);
        await using CamusCommand command = connection.CreateCamusCommand("CREATE TABLE t (id INT64 PRIMARY KEY)");

        Assert.Equal(0, await command.ExecuteNonQueryAsync());
        Assert.Equal(0, command.LastRecordsAffected);
    }

    // The count belongs to the most recent statement only: a write sets it, and a query and a statement
    // that fails set it to -1.
    [Fact]
    public async Task EachStatementSetsTheCount()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9534/execute-sql-ddl")
            .RespondWith("""{"status":"ok","rows":6}""")
            .RespondWith("""{"status":"failed","code":"CADB0406","message":"Syntax error"}""", 400);
        httpTest.ForCallsTo("http://localhost:9534/execute-sql-non-query")
            .RespondWith("""{"status":"ok","rows":2}""");
        httpTest.ForCallsTo("http://localhost:9534/execute-sql-query")
            .RespondWith("""{"status":"ok","total":1,"columns":[{"name":"x","type":2}],"rows":[[1]]}""");

        using CamusConnection connection = Connection(9534);
        await using CamusCommand command = connection.CreateCamusCommand("CREATE TABLE cp AS SELECT v FROM src");

        Assert.Equal(-1, command.LastRecordsAffected);

        await command.ExecuteDDLAsync();
        Assert.Equal(6, command.LastRecordsAffected);

        command.CommandText = "UPDATE src SET v = 'x' WHERE id < 3";
        await command.ExecuteNonQueryAsync();
        Assert.Equal(2, command.LastRecordsAffected);

        command.CommandText = "SELECT 1 AS x";
        await using (CamusDataReader reader = await command.ExecuteReaderAsync())
            Assert.Equal(-1, command.LastRecordsAffected);

        command.CommandText = "CREATE TABLE cp AS SELECT v FROM src";
        await Assert.ThrowsAsync<CamusException>(() => command.ExecuteDDLAsync());
        Assert.Equal(-1, command.LastRecordsAffected);
    }
}
