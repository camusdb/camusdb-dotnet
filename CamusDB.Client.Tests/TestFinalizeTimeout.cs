/**
 * This file is part of CamusDB
 *
 * Coverage for the timeout of a COMMIT or a ROLLBACK. The server retries a finalize whose outcome is
 * not known for up to transaction_finalize_retry_budget_ms (15 s by default) before it answers, so the
 * finalize waits at least 20 s, and an answer that does not arrive is an unknown outcome (CADB0509),
 * never an unclassified timeout (CADB0000).
 *
 * One test runs a real HTTP server that answers the commit after 12 s. The others mock HTTP. Endpoint
 * lists are unique per test: pools are process-shared per configuration, so a reused list would
 * inherit another test's rotation position or quarantine.
 */

using System.Net;
using System.Net.Sockets;
using System.Text;
using Flurl.Http.Testing;

namespace CamusDB.Client.Tests;

public class TestFinalizeTimeout
{
    private static readonly CamusHlcTimestamp Sample = new() { N = 2, L = 1_795_124_033_385, C = 7 };

    private static readonly object CommitAnswer = new
    {
        status = "ok",
        causalToken = new { n = 1, l = 1_795_124_033_390L, c = 0u },
        commitTimestamp = new { n = 2, l = 1_795_124_033_385L, c = 7u },
    };

    private static string Url(int port, string path) => $"http://localhost:{port}/{path}";

    private static CamusConnection Connect(int port) =>
        new(new CamusConnectionStringBuilder($"Endpoint=http://localhost:{port};Database=test;MaxAutoPrepare=0"));

    private static void MockStart(HttpTest httpTest, int port)
    {
        httpTest.ForCallsTo(Url(port, "start-transaction")).RespondWithJson(new { status = "ok", txnIdPT = 10L + port, txnIdCounter = 20u });
        httpTest.ForCallsTo(Url(port, "execute-sql-non-query")).RespondWithJson(new { status = "ok", rows = 1 });
    }

    private static async Task RunNonQuery(CamusConnection connection, CamusTransaction transaction)
    {
        await using CamusCommand command = connection.CreateCamusCommand("UPDATE t SET a = 1");
        command.Transaction = transaction;
        Assert.Equal(1, await command.ExecuteNonQueryAsync());
    }

    // ─── The timeout of the finalize call ───────────────────────────────────────

    [Fact]
    public void TheFinalizeTimeoutIsTheCommandTimeoutButNeverBelowTheFloor()
    {
        Assert.Equal(20, CamusTransaction.FinalizeTimeoutSeconds(10));
        Assert.Equal(20, CamusTransaction.FinalizeTimeoutSeconds(1));
        Assert.Equal(45, CamusTransaction.FinalizeTimeoutSeconds(45));
    }

    [Fact]
    public async Task ACommitIsSentWithTheFloorTimeoutAndAStatementWithTheCommandTimeout()
    {
        using HttpTest httpTest = new();
        MockStart(httpTest, 9800);
        httpTest.ForCallsTo(Url(9800, "commit-transaction")).RespondWithJson(CommitAnswer);
        using CamusConnection connection = Connect(9800);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);
        await transaction.CommitAsync();

        httpTest.ShouldHaveCalled(Url(9800, "commit-transaction"))
            .With(call => call.Request.Settings.Timeout == TimeSpan.FromSeconds(20)).Times(1);
        httpTest.ShouldHaveCalled(Url(9800, "execute-sql-non-query"))
            .With(call => call.Request.Settings.Timeout == TimeSpan.FromSeconds(10)).Times(1);
    }

    [Fact]
    public async Task ACommitThatTheServerAnswersAfter12SecondsReturnsTheAnswer()
    {
        // Default settings: Timeout=10. Before the floor, the client gave up at 10 s with CADB0000.
        await using SlowCommitServer server = SlowCommitServer.Start(TimeSpan.FromSeconds(12));
        using CamusConnection connection = Connect(server.Port);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);
        await transaction.CommitAsync();

        Assert.Equal(Sample, transaction.CommitTimestamp);
        Assert.Equal(1, server.Commits);
    }

    // ─── A commit whose answer is lost ──────────────────────────────────────────

    [Fact]
    public async Task ACommitWhoseAnswerNeverArrivesIsAnUnknownOutcome()
    {
        using HttpTest httpTest = new();
        MockStart(httpTest, 9801);
        httpTest.ForCallsTo(Url(9801, "commit-transaction")).SimulateTimeout();
        using CamusConnection connection = Connect(9801);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);

        CamusException error = await Assert.ThrowsAsync<CamusException>(() => transaction.CommitAsync());

        Assert.Equal("CADB0509", error.Code);
        Assert.Contains("COMMIT", error.Message);
        Assert.IsType<TimeoutException>(error.InnerException);
        Assert.False(SerializableRetryHelper.IsRetryable(error));
        Assert.Null(transaction.CommitTimestamp);

        // One resend on the same handle, then the unknown outcome.
        httpTest.ShouldHaveCalled(Url(9801, "commit-transaction")).Times(2);
        httpTest.ShouldHaveCalled(Url(9801, "start-transaction")).Times(1);
    }

    [Fact]
    public async Task ACommitResentAfterALostAnswerReportsTheAnswerOfTheResend()
    {
        using HttpTest httpTest = new();
        MockStart(httpTest, 9802);
        httpTest.ForCallsTo(Url(9802, "commit-transaction")).SimulateTimeout().RespondWithJson(CommitAnswer);
        using CamusConnection connection = Connect(9802);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);
        await transaction.CommitAsync();

        Assert.Equal(Sample, transaction.CommitTimestamp);
        httpTest.ShouldHaveCalled(Url(9802, "commit-transaction")).Times(2);
    }

    [Fact]
    public async Task AResendThatTheServerRefusesWhileTheLostAttemptRunsWaitsForIt()
    {
        using HttpTest httpTest = new();
        MockStart(httpTest, 9803);
        httpTest.ForCallsTo(Url(9803, "commit-transaction"))
            .SimulateTimeout()
            .RespondWithJson(new { status = "failed", code = "CADB0501", message = "A commit or rollback is already in progress for this transaction" }, 409)
            .RespondWithJson(CommitAnswer);
        using CamusConnection connection = Connect(9803);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);
        await transaction.CommitAsync();

        Assert.Equal(Sample, transaction.CommitTimestamp);
        httpTest.ShouldHaveCalled(Url(9803, "commit-transaction")).Times(3);
    }

    [Fact]
    public async Task AResendThatFindsNoTransactionIsAnUnknownOutcome()
    {
        // The lost attempt finished and the server forgot the handle: it can have committed.
        using HttpTest httpTest = new();
        MockStart(httpTest, 9804);
        httpTest.ForCallsTo(Url(9804, "commit-transaction"))
            .SimulateTimeout()
            .RespondWithJson(new { status = "failed", code = "CADB0400", message = "Unknown transaction" }, 400);
        using CamusConnection connection = Connect(9804);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);

        CamusException error = await Assert.ThrowsAsync<CamusException>(() => transaction.CommitAsync());

        Assert.Equal("CADB0509", error.Code);
        Assert.Contains("Unknown transaction", error.Message);
        Assert.Equal("CADB0400", Assert.IsType<CamusException>(error.InnerException).Code);
        httpTest.ShouldHaveCalled(Url(9804, "commit-transaction")).Times(2);
    }

    [Fact]
    public async Task AConflictWithoutALostAnswerStillReachesTheCallerAsItIs()
    {
        using HttpTest httpTest = new();
        MockStart(httpTest, 9805);
        httpTest.ForCallsTo(Url(9805, "commit-transaction"))
            .RespondWithJson(new { status = "failed", code = "CADB0502", message = "transaction conflict" }, 409);
        using CamusConnection connection = Connect(9805);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);

        CamusException error = await Assert.ThrowsAsync<CamusException>(() => transaction.CommitAsync());

        Assert.Equal("CADB0502", error.Code);
        httpTest.ShouldHaveCalled(Url(9805, "commit-transaction")).Times(1);
    }

    [Fact]
    public async Task ARollbackWhoseAnswerNeverArrivesIsAnUnknownOutcome()
    {
        using HttpTest httpTest = new();
        MockStart(httpTest, 9806);
        httpTest.ForCallsTo(Url(9806, "rollback-transaction")).SimulateTimeout();
        using CamusConnection connection = Connect(9806);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);

        CamusException error = await Assert.ThrowsAsync<CamusException>(() => transaction.RollbackAsync());

        Assert.Equal("CADB0509", error.Code);
        Assert.Contains("ROLLBACK", error.Message);
        httpTest.ShouldHaveCalled(Url(9806, "rollback-transaction")).Times(2);
    }

    [Fact]
    public async Task TheRollbackOfADisposeDoesNotResendALostAnswer()
    {
        using HttpTest httpTest = new();
        MockStart(httpTest, 9807);
        httpTest.ForCallsTo(Url(9807, "rollback-transaction")).SimulateTimeout();
        using CamusConnection connection = Connect(9807);

        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await RunNonQuery(connection, transaction);
        await transaction.DisposeAsync();

        httpTest.ShouldHaveCalled(Url(9807, "rollback-transaction")).Times(1);
    }

    [Fact]
    public void AnUnknownOutcomeIsNotReplayableWhateverItsCause()
    {
        CamusException unknown = new("CADB0509", "outcome unknown", new CamusException("CADB0502", "transaction conflict"));

        Assert.False(SerializableRetryHelper.IsRetryable(unknown));
        Assert.False(SerializableRetryHelper.IsRetryable((Exception)unknown));
        Assert.True(SerializableRetryHelper.IsRetryable((Exception)new InvalidOperationException("wrapper", new CamusException("CADB0502", "conflict"))));
    }

    /// <summary>
    /// A CamusDB node on a real socket: it starts a transaction and runs a statement at once, and
    /// answers the commit only after <c>commitDelay</c>, as a server that retries a finalize does.
    /// </summary>
    private sealed class SlowCommitServer : IAsyncDisposable
    {
        private readonly HttpListener listener = new();
        private readonly TimeSpan commitDelay;
        private readonly Task loop;
        private int commits;

        public int Port { get; }

        public int Commits => Volatile.Read(ref commits);

        private SlowCommitServer(int port, TimeSpan commitDelay)
        {
            Port = port;
            this.commitDelay = commitDelay;
            listener.Prefixes.Add($"http://localhost:{port}/");
            listener.Start();
            loop = Task.Run(AcceptAsync);
        }

        public static SlowCommitServer Start(TimeSpan commitDelay) => new(FreePort(), commitDelay);

        private static int FreePort()
        {
            TcpListener probe = new(IPAddress.Loopback, 0);
            probe.Start();
            int port = ((IPEndPoint)probe.LocalEndpoint).Port;
            probe.Stop();
            return port;
        }

        private async Task AcceptAsync()
        {
            while (listener.IsListening)
            {
                HttpListenerContext context;
                try
                {
                    context = await listener.GetContextAsync();
                }
                catch (Exception) when (!listener.IsListening)
                {
                    return;
                }

                _ = Task.Run(() => AnswerAsync(context));
            }
        }

        private async Task AnswerAsync(HttpListenerContext context)
        {
            string path = context.Request.Url!.AbsolutePath.Trim('/');
            string body = path switch
            {
                "start-transaction" => """{"status":"ok","txnIdPT":77,"txnIdCounter":3}""",
                "execute-sql-non-query" => """{"status":"ok","rows":1}""",
                "commit-transaction" => """{"status":"ok","causalToken":{"n":1,"l":1795124033390,"c":0},"commitTimestamp":{"n":2,"l":1795124033385,"c":7}}""",
                _ => """{"status":"ok"}""",
            };

            if (path == "commit-transaction")
            {
                Interlocked.Increment(ref commits);
                await Task.Delay(commitDelay);
            }

            byte[] bytes = Encoding.UTF8.GetBytes(body);
            context.Response.ContentType = "application/json";
            context.Response.ContentLength64 = bytes.Length;
            try
            {
                await context.Response.OutputStream.WriteAsync(bytes);
                context.Response.Close();
            }
            catch (Exception)
            {
                // The client went away: nothing to answer.
            }
        }

        public async ValueTask DisposeAsync()
        {
            listener.Stop();
            listener.Close();
            await loop;
        }
    }
}
