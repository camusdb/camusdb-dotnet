/**
 * This file is part of CamusDB
 *
 * Offline coverage for the warning field of a reply over REST: a time-travel copy that inserts no rows
 * succeeds with a warning, and the driver keeps it in CamusCommand.LastWarning and
 * CamusDataReader.Warning. The HTTP calls are faked with Flurl's HttpTest, so no server is needed.
 * TestGrpcBatcher covers the gRPC reply, and TestReplyWarningLive covers a real server on both
 * transports.
 */

using Flurl.Http.Testing;

namespace CamusDB.Client.Tests;

public class TestReplyWarning
{
    private const string Warning = "AS OF SYSTEM TIME copy into 'dst' inserted no rows.";

    private static CamusConnection Connection(int port)
        => new(new CamusConnectionStringBuilder($"Endpoint=http://localhost:{port};Database=test;MaxAutoPrepare=0"));

    [Fact]
    public async Task NonQueryKeepsTheWarning()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9520/execute-sql-non-query")
            .RespondWith($$"""{"status":"ok","rows":0,"warning":"{{Warning}}"}""");

        using CamusConnection connection = Connection(9520);
        await using CamusCommand command = connection.CreateCamusCommand("INSERT INTO dst (id) SELECT id FROM src AS OF SYSTEM TIME '-2s'");

        Assert.Equal(0, await command.ExecuteNonQueryAsync());
        Assert.Equal(Warning, command.LastWarning);
    }

    // camus-cli runs a write through a reader, so a RETURNING list can show its rows.
    [Fact]
    public async Task ReaderOverWriteKeepsTheWarning()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9521/execute-sql-non-query")
            .RespondWith($$"""{"status":"ok","rows":0,"warning":"{{Warning}}"}""");

        using CamusConnection connection = Connection(9521);
        await using CamusCommand command = connection.CreateCamusCommand("INSERT INTO dst (id) SELECT id FROM src AS OF SYSTEM TIME '-2s'");
        await using CamusDataReader reader = await command.ExecuteReaderAsync();

        Assert.Equal(0, reader.RecordsAffected);
        Assert.Equal(Warning, reader.Warning);
        Assert.Equal(Warning, command.LastWarning);
    }

    [Fact]
    public async Task DdlKeepsTheWarning()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9522/execute-sql-ddl")
            .RespondWith($$"""{"status":"ok","rows":0,"warning":"{{Warning}}","code":null,"message":null}""");

        using CamusConnection connection = Connection(9522);
        await using CamusCommand command = connection.CreateCamusCommand("CREATE TABLE dst AS SELECT id FROM src AS OF SYSTEM TIME '-2s'");

        Assert.True(await command.ExecuteDDLAsync());
        Assert.Equal(Warning, command.LastWarning);
    }

    // ExecuteNonQueryAsync sends a DDL statement to the DDL route.
    [Fact]
    public async Task NonQueryOfDdlKeepsTheWarning()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9523/execute-sql-ddl")
            .RespondWith($$"""{"status":"ok","rows":0,"warning":"{{Warning}}"}""");

        using CamusConnection connection = Connection(9523);
        await using CamusCommand command = connection.CreateCamusCommand("CREATE TABLE dst AS SELECT id FROM src AS OF SYSTEM TIME '-2s'");

        await command.ExecuteNonQueryAsync();

        Assert.Equal(Warning, command.LastWarning);
    }

    // A copy that inserts rows has no warning: the server sends null, an empty string, or no field.
    [Theory]
    [InlineData(9524, """{"status":"ok","rows":2,"warning":null}""")]
    [InlineData(9525, """{"status":"ok","rows":2,"warning":""}""")]
    [InlineData(9526, """{"status":"ok","rows":2}""")]
    public async Task NoWarning(int port, string reply)
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo($"http://localhost:{port}/execute-sql-non-query").RespondWith(reply);
        httpTest.ForCallsTo($"http://localhost:{port}/execute-sql-ddl").RespondWith(reply);

        using CamusConnection connection = Connection(port);

        await using CamusCommand insert = connection.CreateCamusCommand("INSERT INTO dst (id) SELECT id FROM src AS OF SYSTEM TIME '-1s'");
        Assert.Equal(2, await insert.ExecuteNonQueryAsync());
        Assert.Null(insert.LastWarning);

        await using CamusCommand create = connection.CreateCamusCommand("CREATE TABLE dst2 AS SELECT id FROM src AS OF SYSTEM TIME '-1s'");
        Assert.True(await create.ExecuteDDLAsync());
        Assert.Null(create.LastWarning);
    }

    // The warning belongs to the most recent statement only: a later statement with no warning, and a
    // later statement that fails, clear it.
    [Fact]
    public async Task NextStatementClearsTheWarning()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9527/execute-sql-non-query")
            .RespondWith($$"""{"status":"ok","rows":0,"warning":"{{Warning}}"}""")
            .RespondWith("""{"status":"ok","rows":1}""")
            .RespondWith($$"""{"status":"ok","rows":0,"warning":"{{Warning}}"}""")
            .RespondWith("""{"status":"error","code":"CADB0406","message":"Syntax error"}""", 400);

        using CamusConnection connection = Connection(9527);
        await using CamusCommand command = connection.CreateCamusCommand("INSERT INTO dst (id) SELECT id FROM src AS OF SYSTEM TIME '-2s'");

        await command.ExecuteNonQueryAsync();
        Assert.Equal(Warning, command.LastWarning);

        await command.ExecuteNonQueryAsync();
        Assert.Null(command.LastWarning);

        await command.ExecuteNonQueryAsync();
        Assert.Equal(Warning, command.LastWarning);

        await Assert.ThrowsAsync<CamusException>(() => command.ExecuteNonQueryAsync());
        Assert.Null(command.LastWarning);
    }

    [Fact]
    public async Task QueryClearsTheWarning()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9528/execute-sql-non-query")
            .RespondWith($$"""{"status":"ok","rows":0,"warning":"{{Warning}}"}""");
        httpTest.ForCallsTo("http://localhost:9528/execute-sql-query")
            .RespondWith("""{"status":"ok","total":1,"columns":[{"name":"x","type":2}],"rows":[[1]]}""");

        using CamusConnection connection = Connection(9528);
        await using CamusCommand command = connection.CreateCamusCommand("INSERT INTO dst (id) SELECT id FROM src AS OF SYSTEM TIME '-2s'");

        await command.ExecuteNonQueryAsync();
        Assert.Equal(Warning, command.LastWarning);

        command.CommandText = "SELECT 1 AS x";
        await using CamusDataReader reader = await command.ExecuteReaderAsync();

        Assert.Null(command.LastWarning);
        Assert.Null(reader.Warning);
    }
}
