/**
 * This file is part of CamusDB
 *
 * Offline coverage for routing without a RoutingNodes= map: the driver pairs each pool endpoint with
 * the node that says it answered, and routes to the leader the advice names. Covers the cold start,
 * a leader move, a server that does not name itself, a load balancer in the pool, an operator map
 * taking precedence, and that a reply can never add a destination. No server is required.
 *
 * Endpoint lists are unique per test: pools and routers are process-shared per configuration.
 */

using Flurl.Http.Testing;

namespace CamusDB.Client.Tests;

public class TestNodeIdentityDiscovery
{
    private const string Sql = "UPDATE t SET a = 1 WHERE id = @id";

    private static CamusRoutingAdvice Prefer(string leader, string? answering, int maxAgeMs = 5_000) => new(
        version: 1,
        disposition: CamusRoutingDisposition.Prefer,
        preferredNodeId: leader,
        parametersIndependentScope: true,
        dependencyToken: "tok",
        maxAgeMs: maxAgeMs,
        reason: "singleTableHash",
        answeringNodeId: answering);

    private static CamusRoutingAdvice Clear(string? answering) => new(
        version: 1,
        disposition: CamusRoutingDisposition.Clear,
        preferredNodeId: null,
        parametersIndependentScope: false,
        dependencyToken: null,
        maxAgeMs: 0,
        reason: "ineligible",
        answeringNodeId: answering);

    private sealed class Deployment
    {
        public readonly CamusEndpointPool Pool;
        public readonly CamusStatementRouter Router;
        public long Now;

        public Deployment(params string[] endpoints)
        {
            Pool = new CamusEndpointPool(string.Join(',', endpoints));
            Router = new CamusStatementRouter(Pool, maxHintAgeMs: 5_000) { Clock = () => Now };
        }

        public string? Select(string sql = Sql) => Router.SelectEndpoint("db", sql, CamusRouteOpKind.NonQuery, out _);

        public void Reply(string endpoint, CamusRoutingAdvice advice, string sql = Sql)
        {
            Router.SelectEndpoint("db", sql, CamusRouteOpKind.NonQuery, out long observed);
            Router.Learn("db", sql, CamusRouteOpKind.NonQuery, endpoint, advice, observed);
        }
    }

    [Fact]
    public void TheLeaderIsADestinationOnlyAfterItAnsweredOnce()
    {
        Deployment d = new("http://a:1", "http://b:1", "http://c:1");

        // A follower names the leader, which no endpoint is known to reach yet: rotation goes on.
        d.Reply("http://a:1", Prefer("node-c", answering: "node-a"));
        Assert.Null(d.Select());

        d.Reply("http://b:1", Prefer("node-c", answering: "node-b"));
        Assert.Null(d.Select());

        // The leader answers one statement by rotation. The route learned from the followers is usable now.
        d.Reply("http://c:1", Prefer("node-c", answering: "node-c"));
        Assert.Equal("http://c:1", d.Select());
    }

    [Fact]
    public void AnIneligibleStatementStillTeachesWhoAnswered()
    {
        Deployment d = new("http://a:2", "http://b:2");

        d.Reply("http://b:2", Clear(answering: "node-b"), sql: "SELECT 1");
        d.Reply("http://a:2", Prefer("node-b", answering: "node-a"));

        Assert.Equal("http://b:2", d.Select());
    }

    [Fact]
    public void ALeaderMoveIsFollowedFromTheNextReply()
    {
        Deployment d = new("http://a:3", "http://b:3");
        d.Reply("http://b:3", Prefer("node-a", answering: "node-b"));
        d.Reply("http://a:3", Prefer("node-a", answering: "node-a"));
        Assert.Equal("http://a:3", d.Select());

        // The old leader answers and names the new one.
        d.Reply("http://a:3", Prefer("node-b", answering: "node-a"));
        Assert.Equal("http://b:3", d.Select());
    }

    [Fact]
    public void AServerThatDoesNotNameItselfLeavesTheRotationInCharge()
    {
        Deployment d = new("http://a:4", "http://b:4");
        d.Reply("http://a:4", Prefer("node-b", answering: null));
        d.Reply("http://b:4", Prefer("node-b", answering: null));

        Assert.Null(d.Select());
    }

    [Fact]
    public void AReplyNeverAddsADestination()
    {
        Deployment d = new("http://a:5", "http://b:5");

        // An endpoint outside the pool, and a leader that no pool member reaches.
        d.Reply("http://evil:5", Prefer("node-evil", answering: "node-evil"));
        d.Reply("http://a:5", Prefer("node-evil", answering: "node-a"));
        Assert.Null(d.Select());

        // An identity that looks like an address is not dialled.
        d.Reply("http://a:5", Prefer("http://evil:5", answering: "node-a"));
        Assert.Null(d.Select());
    }

    [Fact]
    public void AnEndpointThatAnswersAsSeveralNodesIsNotADestination()
    {
        Deployment d = new("http://balancer:6", "http://b:6");

        d.Reply("http://balancer:6", Prefer("node-a", answering: "node-a"));
        Assert.Equal("http://balancer:6", d.Select());

        // The next reply comes from another node behind the same address.
        d.Reply("http://balancer:6", Prefer("node-c", answering: "node-c"));
        Assert.Null(d.Select());

        // The other pool member is unaffected.
        d.Reply("http://b:6", Prefer("node-b", answering: "node-b"));
        Assert.Equal("http://b:6", d.Select());
    }

    [Fact]
    public void AReplacedNodeIsADestinationAgainAfterThePeriod()
    {
        Deployment d = new("http://a:7", "http://b:7");
        d.Reply("http://a:7", Prefer("node-a", answering: "node-a"));
        d.Reply("http://a:7", Prefer("node-a2", answering: "node-a2"));
        Assert.Null(d.Select());

        d.Now += CamusNodeIdentities.AmbiguityPeriodMs;
        d.Reply("http://a:7", Prefer("node-a2", answering: "node-a2"));
        Assert.Equal("http://a:7", d.Select());
    }

    [Fact]
    public void AnUnreachableLeaderFallsBackToTheRotation()
    {
        Deployment d = new("http://a:8", "http://b:8");
        d.Reply("http://b:8", Prefer("node-b", answering: "node-b"));
        Assert.Equal("http://b:8", d.Select());

        d.Pool.MarkUnreachable("http://b:8");
        Assert.Null(d.Select());
    }

    [Fact]
    public void ARouteStillExpires()
    {
        Deployment d = new("http://a:9", "http://b:9");
        d.Reply("http://b:9", Prefer("node-b", answering: "node-b"));
        Assert.Equal("http://b:9", d.Select());

        d.Now += 5_000;
        Assert.Null(d.Select());

        // The identity outlives the route, so one reply from any node is enough to route again.
        d.Reply("http://a:9", Prefer("node-b", answering: "node-a"));
        Assert.Equal("http://b:9", d.Select());
    }

    [Fact]
    public async Task ConcurrentRepliesAgreeOnTheIdentities()
    {
        string[] endpoints = ["http://a:10", "http://b:10", "http://c:10"];
        Deployment d = new(endpoints);

        await Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(() =>
        {
            for (int i = 0; i < 2_000; i++)
            {
                int node = (worker + i) % endpoints.Length;
                d.Reply(endpoints[node], Prefer("node-1", answering: $"node-{node}"));
                string? selected = d.Select();
                Assert.True(selected is null or "http://b:10", selected);
            }
        })));

        Assert.Equal("http://b:10", d.Select());
    }

    // ─── REST flow over mocked HTTP ───────────────────────────────────────────

    private static void MockNode(HttpTest httpTest, int port, string answering, string leader)
    {
        object routing = new
        {
            version = 1,
            disposition = "prefer",
            preferredNodeId = leader,
            reuseScope = "statementParametersIndependent",
            maxAgeMs = 5000,
            reason = "singleTableHash",
            answeringNodeId = answering,
        };

        string url = $"http://localhost:{port}/";
        httpTest.ForCallsTo(url + "start-transaction").RespondWithJson(new { status = "ok", txnIdPT = 10L + port, txnIdCounter = 20u });
        httpTest.ForCallsTo(url + "commit-transaction").RespondWithJson(new { status = "ok" });
        httpTest.ForCallsTo(url + "execute-sql-non-query").RespondWithJson(new { status = "ok", rows = 1, routing });
    }

    private static async Task<string> RunTransaction(CamusConnection connection)
    {
        CamusTransaction transaction = await connection.BeginTransactionAsync();
        await using (CamusCommand command = connection.CreateCamusCommand("UPDATE t SET a = 1"))
        {
            command.Transaction = transaction;
            Assert.Equal(1, await command.ExecuteNonQueryAsync());
        }
        await transaction.CommitAsync();
        return transaction.Endpoint!;
    }

    [Fact]
    public async Task TransactionsSettleOnTheLeaderWithOnlyAnEndpointList()
    {
        using HttpTest httpTest = new();
        MockNode(httpTest, 9400, answering: "camus-a:7070", leader: "camus-c:7070");
        MockNode(httpTest, 9402, answering: "camus-b:7070", leader: "camus-c:7070");
        MockNode(httpTest, 9404, answering: "camus-c:7070", leader: "camus-c:7070");

        using CamusConnection connection = new(new CamusConnectionStringBuilder(
            "Endpoint=http://localhost:9400,http://localhost:9402,http://localhost:9404;Database=test;MaxAutoPrepare=0"));

        List<string> endpoints = [];
        for (int i = 0; i < 6; i++)
            endpoints.Add(await RunTransaction(connection));

        // One turn of the rotation meets every node. From then on every transaction begins on the leader.
        Assert.Equal(
            ["http://localhost:9400", "http://localhost:9402", "http://localhost:9404",
             "http://localhost:9404", "http://localhost:9404", "http://localhost:9404"],
            endpoints);
    }

    [Fact]
    public async Task AnOperatorMapIsUsedAsWritten()
    {
        using HttpTest httpTest = new();
        MockNode(httpTest, 9410, answering: "camus-a:7070", leader: "camus-b:7070");
        MockNode(httpTest, 9412, answering: "camus-b:7070", leader: "camus-b:7070");

        // The map leaves out the leader. The replies name it, and the map wins: no route to it.
        using CamusConnection connection = new(new CamusConnectionStringBuilder(
            "Endpoint=http://localhost:9410,http://localhost:9412;Database=test;MaxAutoPrepare=0;RoutingMode=Learned;" +
            "RoutingNodes='camus-a:7070=http://localhost:9410'"));

        List<string> endpoints = [];
        for (int i = 0; i < 4; i++)
            endpoints.Add(await RunTransaction(connection));

        Assert.Equal(2, endpoints.Count(e => e == "http://localhost:9410"));
        Assert.Equal(2, endpoints.Count(e => e == "http://localhost:9412"));
    }
}
