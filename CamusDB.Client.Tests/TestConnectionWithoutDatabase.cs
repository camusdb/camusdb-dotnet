/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data;
using CamusDB.Client.Transport;

namespace CamusDB.Client.Tests;

/// <summary>
/// A connection string with <c>Endpoint=</c> and no <c>Database=</c>. Open used to refuse it with
/// <c>CADB0000</c> "Database is required", so admin code that only creates, branches or drops databases
/// by name had to name some other database that the call never used. Now the connection opens, the
/// admin calls work, and a typed call that runs against one database throws the same error before the
/// transport sends anything. A SQL statement goes with an empty database, because only the server knows
/// whether it needs one: SHOW DATABASES, CREATE DATABASE and GRANT need none.
/// </summary>
public class TestConnectionWithoutDatabase
{
    private const string Endpoint = "http://db1.nodatabase.test:5095";

    private const string TwoNodes =
        "Endpoint=http://localhost:9115,http://localhost:9116;" +
        "RoutingNodes='camus-a:7070=http://localhost:9115,camus-b:7070=http://localhost:9116'";

    private static (CamusConnection Connection, RecordingTransport Transport) Connect(string connectionString)
    {
        CamusConnectionStringBuilder builder = new(connectionString);
        RecordingTransport transport = new();
        builder.UseTransport(transport);

        return (new CamusConnection(builder), transport);
    }

    [Fact]
    public async Task OpensWithAnEndpointAlone()
    {
        (CamusConnection connection, _) = Connect($"Endpoint={Endpoint}");

        await connection.OpenAsync();

        Assert.Equal(ConnectionState.Open, connection.State);
        Assert.Equal("", connection.Database);
    }

    [Fact]
    public void AnEndpointIsStillRequired()
    {
        (CamusConnection connection, _) = Connect("Database=questline");

        CamusException ex = Assert.Throws<CamusException>(connection.Open);

        Assert.Equal("CADB0000", ex.Code);
        Assert.Equal("Endpoint is required", ex.Message);
    }

    [Fact]
    public async Task AdminCallsByNameWorkWithoutADatabase()
    {
        (CamusConnection connection, RecordingTransport transport) = Connect($"Endpoint={Endpoint}");
        await connection.OpenAsync();

        await connection.CreateBranchDatabaseAsync(branchName: "questline_pr_12", sourceDatabaseName: "questline");
        await connection.CreateDatabaseAsync("x");
        await connection.CreateDatabaseAsync("y", ifNotExists: true);
        await connection.ShowBranchesAsync("questline");
        await connection.ShowAncestorsAsync("questline_pr_12");
        await connection.DropDatabaseAsync("x");

        Assert.Equal(
            [
                "CREATE BRANCH questline_pr_12 FROM questline",
                "CREATE DATABASE x",
                "CREATE DATABASE IF NOT EXISTS y",
                "SHOW BRANCHES FROM questline",
                "SHOW ANCESTORS FROM questline_pr_12",
                "DROP DATABASE x",
            ],
            transport.AdminCalls);
    }

    public static TheoryData<string, string> DatabaseCalls => new()
    {
        { $"Endpoint={Endpoint}", "insert" },
        { $"Endpoint={Endpoint}", "transaction" },
        { $"Endpoint={Endpoint}", "create" },
        { $"Endpoint={Endpoint}", "drop" },
        { $"Endpoint={Endpoint};Database= ", "transaction" },
        { $"Endpoint={Endpoint};Database=", "insert" },
        { TwoNodes, "transaction" },
    };

    // The SQL statements. Client 0.19.6 refused each of them, so a SQL shell could not run SHOW
    // DATABASES, CREATE DATABASE or GRANT on its connection with no database.
    public static TheoryData<string, string> StatementCalls => new()
    {
        { $"Endpoint={Endpoint}", "query" },
        { $"Endpoint={Endpoint}", "stream" },
        { $"Endpoint={Endpoint}", "nonquery" },
        { $"Endpoint={Endpoint}", "scalar" },
        { $"Endpoint={Endpoint}", "ddl" },
        { $"Endpoint={Endpoint}", "prepare" },
        { $"Endpoint={Endpoint};Database=", "query" },
        { $"Endpoint={Endpoint};Database= ", "ddl" },
        { TwoNodes, "query" },
        { TwoNodes, "nonquery" },
    };

    [Theory]
    [MemberData(nameof(StatementCalls))]
    public async Task AStatementGoesWithAnEmptyDatabase(string connectionString, string call)
    {
        (CamusConnection connection, RecordingTransport transport) = Connect(connectionString);
        await connection.OpenAsync();

        await RunAsync(connection, call);

        Assert.True(transport.Calls > 0);
        Assert.Equal("", transport.LastDatabase);
    }

    // The statements that a SQL shell sends on its connection with no database.
    [Theory]
    [InlineData("SHOW DATABASES", true)]
    [InlineData("SHOW USERS", true)]
    [InlineData("CREATE DATABASE questline", false)]
    [InlineData("GRANT SELECT ON questline.* TO app", false)]
    [InlineData("SET CLUSTER SETTING max_recursive_cte_iterations = 0", false)]
    public async Task AServerLevelStatementRunsWithoutADatabase(string sql, bool query)
    {
        (CamusConnection connection, RecordingTransport transport) = Connect($"Endpoint={Endpoint}");
        await connection.OpenAsync();

        using CamusCommand command = connection.CreateCamusCommand(sql);

        if (query)
        {
            await using CamusDataReader reader = await command.ExecuteReaderAsync();
        }
        else
        {
            await command.ExecuteNonQueryAsync();
        }

        Assert.Equal(1, transport.Calls);
        Assert.Equal("", transport.LastDatabase);
    }

    [Theory]
    [MemberData(nameof(DatabaseCalls))]
    public async Task ACallThatNeedsADatabaseThrowsBeforeAnythingIsSent(string connectionString, string call)
    {
        (CamusConnection connection, RecordingTransport transport) = Connect(connectionString);
        await connection.OpenAsync();

        CamusException ex = await Assert.ThrowsAsync<CamusException>(() => RunAsync(connection, call));

        Assert.Equal("CADB0000", ex.Code);
        Assert.Equal("Database is required", ex.Message);
        Assert.Equal(0, transport.Calls);
    }

    [Fact]
    public async Task ChangeDatabaseLetsTheSameConnectionRunStatements()
    {
        (CamusConnection connection, RecordingTransport transport) = Connect($"Endpoint={Endpoint}");
        await connection.OpenAsync();

        connection.ChangeDatabase("questline");

        using CamusCommand command = connection.CreateCamusCommand("UPDATE quests SET done = true");
        Assert.Equal(1, await command.ExecuteNonQueryAsync());
        Assert.Equal("questline", transport.LastDatabase);
    }

    private static async Task RunAsync(CamusConnection connection, string call)
    {
        switch (call)
        {
            case "query":
            {
                using CamusCommand command = connection.CreateCamusCommand("SELECT * FROM quests");
                await using CamusDataReader reader = await command.ExecuteReaderAsync();
                break;
            }

            case "stream":
            {
                using CamusCommand command = connection.CreateCamusCommand("SELECT * FROM quests");
                await using CamusDataReader reader = await command.ExecuteStreamReaderAsync();
                break;
            }

            case "nonquery":
            {
                using CamusCommand command = connection.CreateCamusCommand("UPDATE quests SET done = true");
                await command.ExecuteNonQueryAsync();
                break;
            }

            case "scalar":
            {
                using CamusCommand command = connection.CreateCamusCommand("SELECT COUNT(*) FROM quests");
                await command.ExecuteScalarAsync();
                break;
            }

            case "ddl":
            {
                using CamusCommand command = connection.CreateCamusCommand("CREATE TABLE quests (id OID PRIMARY KEY)");
                await command.ExecuteNonQueryAsync();
                break;
            }

            case "insert":
            {
                using CamusInsertCommand command = connection.CreateInsertCommand("quests");
                command.Parameters.Add("id", ColumnType.Integer64, 1);
                await command.ExecuteNonQueryAsync();
                break;
            }

            case "prepare":
            {
                using CamusCommand command = connection.CreateCamusCommand("SELECT * FROM quests WHERE id = @id");
                await command.PrepareAsync();
                break;
            }

            case "transaction":
            {
                await using CamusTransaction transaction = await connection.BeginTransactionAsync();
                break;
            }

            case "create":
                await connection.CreateDatabaseAsync();
                break;

            case "drop":
                await connection.DropDatabaseAsync();
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(call), call, null);
        }
    }

    /// <summary>
    /// Records the admin calls, and counts every call so that a test can show nothing was sent. The
    /// data calls succeed only so that the ChangeDatabase test can run a statement.
    /// </summary>
    private sealed class RecordingTransport : ICamusTransport
    {
        public List<string> AdminCalls { get; } = [];

        public int Calls { get; private set; }

        public string? LastDatabase { get; private set; }

        public CamusProtocol Protocol => CamusProtocol.Rest;

        private void Record(string? database = null)
        {
            Calls++;
            LastDatabase = database;
        }

        public Task<StartTransactionResult> StartTransactionAsync(string endpoint, string database, CamusTransactionOptions options, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record(database);
            return Task.FromResult(new StartTransactionResult(1, 1));
        }

        public Task<CamusHlcTimestamp?> FinalizeTransactionAsync(bool commit, string endpoint, string database, long txnIdPT, uint txnIdCounter, int? streamSlot, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record(database);
            return Task.FromResult<CamusHlcTimestamp?>(null);
        }

        public Task<QueryTransportResult> ExecuteQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
        {
            Record(request.Database);
            return Task.FromResult(new QueryTransportResult(CamusResultSet.FromRows([]), null));
        }

        public Task<CamusRowSource> ExecuteQueryStreamAsync(TransportSqlRequest request, CancellationToken cancellationToken)
        {
            Record(request.Database);
            return Task.FromResult(CamusRowSource.Buffered(CamusResultSet.FromRows([])));
        }

        public Task<NonQueryTransportResult> ExecuteNonQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
        {
            Record(request.Database);
            return Task.FromResult(new NonQueryTransportResult(1));
        }

        public Task<PipelineTransportResult> ExecutePipelineAsync(TransportPipelineRequest request, CancellationToken cancellationToken)
        {
            Record(request.Database);
            return SequentialPipeline.RunAsync(this, request, cancellationToken);
        }

        public Task<int> InsertAsync(TransportInsertRequest request, CancellationToken cancellationToken)
        {
            Record(request.Database);
            return Task.FromResult(1);
        }

        public Task<DdlTransportResult> ExecuteDdlAsync(TransportSqlRequest request, CancellationToken cancellationToken)
        {
            Record(request.Database);
            return Task.FromResult(new DdlTransportResult(success: true));
        }

        public Task<PreparedStatementInfo> PrepareAsync(string endpoint, string database, string sql, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record(database);
            return Task.FromResult(new PreparedStatementInfo([]));
        }

        public Task ClosePreparedAsync(string endpoint, string database, string sql, CancellationToken cancellationToken)
        {
            Record(database);
            return Task.CompletedTask;
        }

        public Task<bool> PingAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record();
            return Task.FromResult(true);
        }

        public Task<CamusNodeStats> GetNodeStatsAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task CreateDatabaseAsync(string endpoint, string database, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record();
            AdminCalls.Add(ifNotExists ? $"CREATE DATABASE IF NOT EXISTS {database}" : $"CREATE DATABASE {database}");
            return Task.CompletedTask;
        }

        public Task CreateBranchDatabaseAsync(string endpoint, string branchName, string sourceDatabaseName, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record();
            AdminCalls.Add($"CREATE BRANCH {branchName} FROM {sourceDatabaseName}");
            return Task.CompletedTask;
        }

        public Task DropDatabaseAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record();
            AdminCalls.Add($"DROP DATABASE {database}");
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<CamusBranchRow>> ShowBranchesAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record();
            AdminCalls.Add($"SHOW BRANCHES FROM {database}");
            return Task.FromResult<IReadOnlyList<CamusBranchRow>>([]);
        }

        public Task<IReadOnlyList<CamusBranchRow>> ShowAncestorsAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Record();
            AdminCalls.Add($"SHOW ANCESTORS FROM {database}");
            return Task.FromResult<IReadOnlyList<CamusBranchRow>>([]);
        }
    }
}
