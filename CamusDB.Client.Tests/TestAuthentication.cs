/**
 * This file is part of CamusDB
 *
 * Offline coverage for authentication: credentials parsed out of the connection string, and the token
 * provider's caching / single-flight / renewal behavior against a fake login client. No server is
 * required — nothing here opens a connection.
 */

using System.Net;
using CamusDB.Client.Auth;
using CamusDB.Client.Transport;
using Flurl.Http.Testing;
using Grpc.Core;

namespace CamusDB.Client.Tests;

public class TestAuthentication
{
    // ─── Connection-string parsing ────────────────────────────────────────────

    [Fact]
    public void NoCredentialsMeansUnauthenticated()
    {
        CamusConnectionStringBuilder builder = new("Endpoint=http://localhost:5095;Database=db");

        Assert.False(builder.Credentials.IsSet);
        Assert.False(builder.TokenProvider.IsEnabled);
        Assert.Null(builder.TokenProvider.CurrentToken);
    }

    [Theory]
    [InlineData("User")]
    [InlineData("UserId")]
    [InlineData("Uid")]
    [InlineData("Username")]
    public void ParsesUserAliases(string key)
    {
        CamusConnectionStringBuilder builder = new($"Endpoint=http://localhost:5095;Database=db;{key}=admin;Password=secret");

        CamusCredentials credentials = builder.Credentials;

        Assert.Equal("admin", credentials.User);
        Assert.Equal("secret", credentials.Password);
        Assert.True(credentials.CanRenew);
    }

    [Fact]
    public void ParsesPasswordAlias()
    {
        CamusConnectionStringBuilder builder = new("Endpoint=http://localhost:5095;Database=db;User=admin;Pwd=secret");

        Assert.Equal("secret", builder.Credentials.Password);
    }

    [Fact]
    public void ParsesAccessTokenAndCannotRenewIt()
    {
        CamusConnectionStringBuilder builder = new("Endpoint=http://localhost:5095;Database=db;AccessToken=camus_1.abc");

        CamusCredentials credentials = builder.Credentials;

        Assert.Equal("camus_1.abc", credentials.AccessToken);
        Assert.True(credentials.IsSet);
        Assert.False(credentials.CanRenew);
    }

    [Fact]
    public void TokenLifetimeDefaultsAndParses()
    {
        Assert.Equal(
            CamusTokenProvider.DefaultLifetime,
            new CamusConnectionStringBuilder("Endpoint=http://localhost:5095;Database=db").TokenLifetime);

        Assert.Equal(
            TimeSpan.FromSeconds(120),
            new CamusConnectionStringBuilder("Endpoint=http://localhost:5095;Database=db;TokenLifetime=120").TokenLifetime);
    }

    [Fact]
    public void RestConnectionsExchangeCredentialsOverHttp()
    {
        CamusConnectionStringBuilder builder = new("Endpoint=http://localhost:5095;Database=db;User=admin;Password=x");

        Assert.IsType<RestTransport>(Assert.IsType<AuthenticatingTransport>(builder.GetTransport()).Inner);
    }

    [Fact]
    public void GrpcConnectionsExchangeCredentialsOverTheirOwnChannel()
    {
        // The CamusAuth service means a gRPC deployment never has to expose the HTTP port just to log in,
        // so there is no second endpoint to configure.
        CamusConnectionStringBuilder builder = new(
            "Endpoint=http://localhost:5096;Database=db;Protocol=grpc;User=admin;Password=x");

        ICamusTransport inner = Assert.IsType<AuthenticatingTransport>(builder.GetTransport()).Inner;

        Assert.IsType<GrpcTransport>(inner);
        Assert.IsAssignableFrom<ICamusLoginClient>(inner);
    }

    [Fact]
    public void ConnectionsFromTheSameCredentialsShareOneProvider()
    {
        // EF rebuilds the connection-string builder per DbConnection; a login per connection would hit
        // the server's per-account login rate limit.
        const string credentials = "User=shared-user;Password=shared-secret";

        CamusConnectionStringBuilder first = new($"Endpoint=http://localhost:5095;Database=one;{credentials}");
        CamusConnectionStringBuilder second = new($"Endpoint=http://localhost:5095;Database=two;{credentials}");

        Assert.Same(first.TokenProvider, second.TokenProvider);
    }

    [Fact]
    public void ConnectionsWithNoCredentialsShareOneInertProvider()
    {
        // Sharing the inert provider is what lets the transport keyed beside it be shared, which is what
        // keeps prepared statements registered once per deployment rather than once per DbContext.
        CamusConnectionStringBuilder first = new("Endpoint=http://localhost:5395;Database=one");
        CamusConnectionStringBuilder second = new("Endpoint=http://localhost:5395;Database=two");

        Assert.Same(first.TokenProvider, second.TokenProvider);
        Assert.False(first.TokenProvider.IsEnabled);
    }

    [Fact]
    public void ExplicitLoginDetachesAConnectionStringThatConfiguredNoCredentials()
    {
        // Otherwise a LoginAsync would authenticate every other connection string pointed at the same
        // server that also presented no identity.
        CamusConnectionStringBuilder loggingIn = new("Endpoint=http://localhost:5495;Database=one");
        CamusConnectionStringBuilder anonymous = new("Endpoint=http://localhost:5495;Database=two");

        Assert.Same(loggingIn.TokenProvider, anonymous.TokenProvider);
        Assert.Same(loggingIn.GetTransport(), anonymous.GetTransport());

        CamusTokenProvider detached = loggingIn.DetachForExplicitLogin();

        Assert.Same(detached, loggingIn.TokenProvider);
        Assert.NotSame(detached, anonymous.TokenProvider);
        Assert.NotSame(loggingIn.GetTransport(), anonymous.GetTransport());
    }

    [Fact]
    public void ExplicitLoginKeepsSharingWhenCredentialsWereConfigured()
    {
        // Those already share a provider by identity, and switching identity has always applied to all of
        // the connection strings presenting it.
        const string credentials = "User=shared-user;Password=shared-secret";

        CamusConnectionStringBuilder first = new($"Endpoint=http://localhost:5595;Database=one;{credentials}");
        CamusConnectionStringBuilder second = new($"Endpoint=http://localhost:5595;Database=two;{credentials}");

        Assert.Same(second.TokenProvider, first.DetachForExplicitLogin());
    }

    [Fact]
    public void DifferentDeploymentsDoNotShareAProvider()
    {
        const string credentials = "User=shared-user;Password=shared-secret";

        // https, not http: a connection string that carries credentials to a remote plaintext endpoint is
        // refused outright — see CamusConnectionStringBuilder.EnsureCredentialsAreNotSentInClear.
        CamusConnectionStringBuilder first = new($"Endpoint=https://host-b:5095;Database=db;{credentials}");
        CamusConnectionStringBuilder second = new($"Endpoint=https://host-c:5095;Database=db;{credentials}");

        Assert.NotSame(first.TokenProvider, second.TokenProvider);
    }

    // ─── Token provider ───────────────────────────────────────────────────────

    [Fact]
    public async Task MintsATokenOnFirstUseAndCachesIt()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));

        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        Assert.Equal(1, login.Logins);
        Assert.Equal(("admin", "secret"), login.LastCredentials);
    }

    [Fact]
    public async Task ReturnsNullWithoutCredentials()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.None);

        Assert.Null(await provider.GetTokenAsync(default));
        Assert.Equal(0, login.Logins);
    }

    [Fact]
    public async Task ConcurrentCallersProduceOneLogin()
    {
        FakeLoginClient login = new() { Gate = new TaskCompletionSource() };
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));

        Task<string?>[] callers = Enumerable
            .Range(0, 16)
            .Select(_ => provider.GetTokenAsync(default).AsTask())
            .ToArray();

        login.Gate.SetResult();
        string?[] tokens = await Task.WhenAll(callers);

        Assert.All(tokens, token => Assert.Equal("token-1", token));
        Assert.Equal(1, login.Logins);
    }

    [Fact]
    public async Task RenewsAgainstTheServerReportedExpiryRatherThanTheConfiguredLifetime()
    {
        // The server's AccessTokenTtl is configurable and can be far shorter than the driver's fallback;
        // its reported lifetime is authoritative, and the driver renews at 80% of it.
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(5) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), TimeSpan.FromMinutes(10), clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(3));         // 3 min < 80% of 5 min
        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(2));         // 5 min > 4 min, and well past the reported TTL
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
    }

    [Fact]
    public async Task FallsBackToTheConfiguredLifetimeWhenTheServerReportsNoExpiry()
    {
        FakeLoginClient login = new() { ExpiresIn = null };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), TimeSpan.FromMinutes(10), clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(9));
        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Logins);
    }

    [Fact]
    public async Task PastTheRenewalPointTheCurrentTokenIsReturnedAtOnceAndOneBackgroundLoginReplacesIt()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), TimeSpan.FromMinutes(10), clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        // Hold the renewal, so a caller that waited for it could not finish.
        login.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        clock.Advance(TimeSpan.FromMinutes(13));        // past 80% of 15 min, before 95% of it

        ValueTask<string?>[] callers = Enumerable
            .Range(0, 16)
            .Select(_ => provider.GetTokenAsync(default))
            .ToArray();

        Assert.All(callers, caller =>
        {
            Assert.True(caller.IsCompletedSuccessfully);
            Assert.Equal("token-1", caller.Result);
        });

        await WaitUntil(() => login.Started == 2);
        login.Gate.SetResult();

        await WaitUntil(() => provider.CurrentToken == "token-2");
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Started);
    }

    [Fact]
    public async Task ARenewedTokenStartsItsOwnRenewalClock()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), TimeSpan.FromMinutes(10), clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(13));
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        await WaitUntil(() => provider.CurrentToken == "token-2");

        // The renewal started at 13 min, so the next one is due at 13 + 12 min, not before.
        clock.Advance(TimeSpan.FromMinutes(11));
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
        await Task.Delay(50);
        Assert.Equal(2, login.Started);
    }

    [Fact]
    public async Task ATokenPastItsUsableLifetimeIsNotSentAndTheCallerWaitsForTheLogin()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), TimeSpan.FromMinutes(10), clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(14.5));      // past 95% of 15 min: the server may reject it in flight
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Started);
    }

    [Fact]
    public async Task AFailedBackgroundRenewalKeepsTheTokenAndIsTriedAgainOnlyAfterTheRetryDelay()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), TimeSpan.FromMinutes(10), clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        login.FailuresLeft = 1;
        clock.Advance(TimeSpan.FromMinutes(13));
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        await WaitUntil(() => login.Started == 2);
        await WaitUntil(() => !provider.RenewalInFlight);

        // Inside the retry delay: the token is still sent, and no login starts.
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        await Task.Delay(50);
        Assert.Equal(2, login.Started);

        clock.Advance(CamusTokenProvider.BackgroundRenewalRetryDelay);
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        await WaitUntil(() => provider.CurrentToken == "token-2");
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
        Assert.Equal(3, login.Started);
    }

    // ─── Renewal timer ────────────────────────────────────────────────────────

    [Fact]
    public async Task TheTimerRenewsAUsedTokenAtItsRenewalPointWithoutAStatement()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TimerClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(12));        // 80% of 15 min; no statement arrives
        await WaitUntil(() => provider.CurrentToken == "token-2");
        Assert.Equal(2, login.Started);

        // Past 95% of the first token's lifetime, a statement takes the renewed token and does not wait.
        clock.Advance(TimeSpan.FromMinutes(3));
        ValueTask<string?> statement = provider.GetTokenAsync(default);
        Assert.True(statement.IsCompletedSuccessfully);
        Assert.Equal("token-2", await statement);

        // That statement used token-2, so the timer renews it at its own renewal point.
        clock.Advance(TimeSpan.FromMinutes(9));
        await WaitUntil(() => provider.CurrentToken == "token-3");
        Assert.Equal(3, login.Started);
    }

    [Fact]
    public async Task TheTimerLetsATokenThatServedNoStatementExpire()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TimerClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(12));
        await WaitUntil(() => provider.CurrentToken == "token-2");

        // No statement took token-2, so its renewal point passes without a login.
        clock.Advance(TimeSpan.FromMinutes(12));
        await Task.Delay(50);
        Assert.False(provider.RenewalInFlight);
        Assert.Equal(2, login.Started);

        // After it expires, the next statement waits for a login.
        clock.Advance(TimeSpan.FromMinutes(3));
        Assert.Equal("token-3", await provider.GetTokenAsync(default));
        Assert.Equal(3, login.Started);
    }

    [Fact]
    public async Task TheTimerTriesAFailedRenewalAgainAfterTheRetryDelay()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TimerClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        login.FailuresLeft = 1;
        clock.Advance(TimeSpan.FromMinutes(12));
        await WaitUntil(() => login.Started == 2);
        await WaitUntil(() => !provider.RenewalInFlight);
        Assert.Equal("token-1", provider.CurrentToken);

        clock.Advance(CamusTokenProvider.BackgroundRenewalRetryDelay);
        await WaitUntil(() => provider.CurrentToken == "token-2");
        Assert.Equal(3, login.Started);
    }

    [Fact]
    public async Task TheTimerDoesNotLogInAfterALogout()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TimerClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        await provider.LogoutAsync(default);

        clock.Advance(TimeSpan.FromMinutes(12));
        await Task.Delay(50);
        Assert.False(provider.RenewalInFlight);
        Assert.Equal(1, login.Started);
    }

    [Fact]
    public async Task TheTimerRenewsAgainstTheConfiguredLifetimeWhenTheServerReportsNone()
    {
        FakeLoginClient login = new() { ExpiresIn = null };
        TimerClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), TimeSpan.FromMinutes(10), clock);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        clock.Advance(TimeSpan.FromMinutes(8));         // 80% of 10 min
        await WaitUntil(() => provider.CurrentToken == "token-2");
        Assert.Equal(2, login.Started);
    }

    [Fact]
    public async Task InvalidateForcesAFreshLogin()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));

        string? first = await provider.GetTokenAsync(default);
        provider.Invalidate(first);

        Assert.Equal("token-2", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Logins);
    }

    [Fact]
    public async Task InvalidateIgnoresAnAlreadyReplacedToken()
    {
        // Two requests fail concurrently on the same stale token; the second rejection must not discard
        // the replacement the first one already obtained.
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));

        string? stale = await provider.GetTokenAsync(default);
        provider.Invalidate(stale);
        Assert.Equal("token-2", await provider.GetTokenAsync(default));

        provider.Invalidate(stale);

        Assert.Equal("token-2", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Logins);
    }

    [Fact]
    public async Task ASuppliedAccessTokenIsUsedVerbatimAndNeverRenewed()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromToken("camus_1.abc"));

        Assert.Equal("camus_1.abc", await provider.GetTokenAsync(default));
        Assert.False(provider.CanRenew);

        provider.Invalidate("camus_1.abc");

        Assert.Equal("camus_1.abc", await provider.GetTokenAsync(default));
        Assert.Equal(0, login.Logins);
    }

    [Fact]
    public async Task ExplicitLoginReplacesTheConfiguredCredentials()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.None);

        Assert.Equal("token-1", await provider.LoginAsync("app", "app-secret", default));
        Assert.Equal(("app", "app-secret"), login.LastCredentials);
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        Assert.Equal(1, login.Logins);
    }

    [Fact]
    public async Task LogoutRevokesTheTokenAndTheNextStatementReauthenticates()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        await provider.LogoutAsync(default);

        Assert.Equal("token-1", login.RevokedToken);
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
    }

    [Fact]
    public async Task LogoutWithoutATokenIsANoOp()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));

        await provider.LogoutAsync(default);

        Assert.Null(login.RevokedToken);
        Assert.Equal(0, login.Logins);
    }

    // ─── Retry decorator ──────────────────────────────────────────────────────

    [Fact]
    public async Task ARejectedTokenIsRefreshedAndTheStatementReplayed()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));
        await provider.GetTokenAsync(default);

        FakeTransport inner = new() { FailuresBeforeSuccess = 1, FailureCode = "CADB0516" };
        AuthenticatingTransport transport = new(inner, provider);

        Assert.Equal(7, (await transport.ExecuteNonQueryAsync(Request(), default)).AffectedRows);
        Assert.Equal(2, inner.Calls);

        // The rejected token was discarded, so the next request mints a replacement. (The fake transport
        // does not itself ask for a token; a real one does, on every call.)
        Assert.Equal("token-2", await provider.GetTokenAsync(default));
    }

    [Fact]
    public async Task ReplaysAtMostOnce()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));
        await provider.GetTokenAsync(default);

        FakeTransport inner = new() { FailuresBeforeSuccess = 5, FailureCode = "CADB0516" };
        AuthenticatingTransport transport = new(inner, provider);

        CamusException ex = await Assert.ThrowsAsync<CamusException>(() => transport.ExecuteNonQueryAsync(Request(), default));

        Assert.Equal("CADB0516", ex.Code);
        Assert.Equal(2, inner.Calls);
    }

    [Fact]
    public async Task InsufficientPrivilegeIsNotReplayed()
    {
        // Re-authenticating as the same user cannot grant a privilege.
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));
        await provider.GetTokenAsync(default);

        FakeTransport inner = new() { FailuresBeforeSuccess = 1, FailureCode = "CADB0517" };
        AuthenticatingTransport transport = new(inner, provider);

        CamusException ex = await Assert.ThrowsAsync<CamusException>(() => transport.ExecuteNonQueryAsync(Request(), default));

        Assert.Equal("CADB0517", ex.Code);
        Assert.Equal(1, inner.Calls);
    }

    [Fact]
    public async Task ARejectedSuppliedTokenIsNotReplayed()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromToken("camus_1.abc"));

        FakeTransport inner = new() { FailuresBeforeSuccess = 1, FailureCode = "CADB0516" };
        AuthenticatingTransport transport = new(inner, provider);

        await Assert.ThrowsAsync<CamusException>(() => transport.ExecuteNonQueryAsync(Request(), default));

        Assert.Equal(1, inner.Calls);
        Assert.Equal(0, login.Logins);
    }

    [Fact]
    public async Task ARejectedLoginIsNotReplayed()
    {
        // No token was presented, so the rejection came from the login itself — replaying it would burn
        // two attempts per statement against the server's per-account login rate limit.
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "wrong"));

        FakeTransport inner = new() { FailuresBeforeSuccess = 1, FailureCode = "CADB0516" };
        AuthenticatingTransport transport = new(inner, provider);

        await Assert.ThrowsAsync<CamusException>(() => transport.ExecuteNonQueryAsync(Request(), default));

        Assert.Equal(1, inner.Calls);
    }

    [Fact]
    public async Task UnauthenticatedTransportsPassStraightThrough()
    {
        FakeLoginClient login = new();
        CamusTokenProvider provider = Provider(login, CamusCredentials.None);

        FakeTransport inner = new();
        AuthenticatingTransport transport = new(inner, provider);

        Assert.Equal(7, (await transport.ExecuteNonQueryAsync(Request(), default)).AffectedRows);
        Assert.Equal(1, inner.Calls);
        Assert.Equal(0, login.Logins);
    }

    // ─── Busy server ──────────────────────────────────────────────────────────

    private static readonly TimeSpan[] NoWait = [TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero];

    [Fact]
    public async Task ALoginRefusedAsBusyIsSentAgainAndTheCallerGetsTheToken()
    {
        FakeLoginClient login = new() { BusyLeft = 2 };
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));
        provider.BusyLoginRetryDelays = NoWait;

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        Assert.Equal(3, login.Started);
        Assert.Equal(1, login.Logins);
    }

    [Fact]
    public async Task ALoginRefusedAsBusyOnEveryAttemptSurfacesTheRefusal()
    {
        FakeLoginClient login = new() { BusyLeft = int.MaxValue };
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));
        provider.BusyLoginRetryDelays = NoWait;

        CamusException refusal = await Assert.ThrowsAsync<CamusException>(() => provider.GetTokenAsync(default).AsTask());

        Assert.Equal(CamusAuthErrorCodes.TooManyAuthAttempts, refusal.Code);
        Assert.Equal(NoWait.Length + 1, login.Started);
        Assert.Equal(0, login.Logins);
    }

    [Fact]
    public async Task AWrongPasswordIsNotSentAgain()
    {
        FakeLoginClient login = new() { FailuresLeft = int.MaxValue, FailureCode = CamusAuthErrorCodes.AuthenticationFailed };
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "wrong"));
        provider.BusyLoginRetryDelays = NoWait;

        CamusException refusal = await Assert.ThrowsAsync<CamusException>(() => provider.GetTokenAsync(default).AsTask());

        Assert.Equal(CamusAuthErrorCodes.AuthenticationFailed, refusal.Code);
        Assert.Equal(1, login.Started);
    }

    [Fact]
    public async Task ConcurrentCallersShareOneLoginThroughItsRetries()
    {
        FakeLoginClient login = new() { BusyLeft = 2, Gate = new TaskCompletionSource() };
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));
        provider.BusyLoginRetryDelays = NoWait;

        Task<string?>[] callers = Enumerable
            .Range(0, 16)
            .Select(_ => provider.GetTokenAsync(default).AsTask())
            .ToArray();

        login.Gate.SetResult();
        string?[] tokens = await Task.WhenAll(callers);

        Assert.All(tokens, token => Assert.Equal("token-1", token));
        Assert.Equal(3, login.Started);
        Assert.Equal(1, login.Logins);
    }

    [Fact]
    public async Task TheWaitBeforeAnotherAttemptStopsWhenTheCallerCancels()
    {
        FakeLoginClient login = new() { BusyLeft = int.MaxValue };
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"));
        provider.BusyLoginRetryDelays = [TimeSpan.FromMinutes(1)];

        using CancellationTokenSource cancellation = new(TimeSpan.FromMilliseconds(50));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => provider.GetTokenAsync(cancellation.Token).AsTask());
        Assert.Equal(1, login.Started);
    }

    [Fact]
    public async Task ABackgroundRenewalRefusedAsBusyIsSentAgain()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);
        provider.BusyLoginRetryDelays = NoWait;

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        login.BusyLeft = 2;
        clock.Advance(TimeSpan.FromMinutes(13));        // past 80% of 15 min, before 95%
        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        await WaitUntil(() => provider.CurrentToken == "token-2");
        Assert.Equal(4, login.Started);
    }

    // ─── Rate limit ───────────────────────────────────────────────────────────

    private static readonly TimeSpan WindowLeft = TimeSpan.FromSeconds(30);

    // The hold ends at most a tenth after the retry time; one second more is past it for any jitter.
    private static readonly TimeSpan PastTheHold = WindowLeft * 1.1 + TimeSpan.FromSeconds(1);

    [Fact]
    public async Task ARateLimitedLoginIsNotSentAgainUntilItsRetryTime()
    {
        FakeLoginClient login = new() { RateLimitedLeft = 1, RateLimitRetryAfter = WindowLeft };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);
        provider.BusyLoginRetryDelays = NoWait;

        CamusException first = await Assert.ThrowsAsync<CamusException>(() => provider.GetTokenAsync(default).AsTask());
        Assert.Equal(CamusAuthErrorCodes.TooManyAuthAttempts, first.Code);
        Assert.Equal(1, login.Started);       // no quick retries: they cannot clear a rate limit

        clock.Advance(TimeSpan.FromSeconds(10));

        CamusException held = await Assert.ThrowsAsync<CamusException>(() => provider.GetTokenAsync(default).AsTask());
        Assert.Equal(CamusAuthErrorCodes.TooManyAuthAttempts, held.Code);
        Assert.Equal(first.Message, held.Message);
        Assert.NotNull(held.RetryAfter);
        Assert.InRange(held.RetryAfter!.Value, WindowLeft - TimeSpan.FromSeconds(10), PastTheHold);
        Assert.Equal(1, login.Started);       // the held refusal sent no login

        clock.Advance(PastTheHold);

        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Started);
    }

    [Fact]
    public async Task CallersQueuedBehindARateLimitedLoginGetTheRefusalWithNoLoginOfTheirOwn()
    {
        FakeLoginClient login = new() { RateLimitedLeft = int.MaxValue, RateLimitRetryAfter = WindowLeft, Gate = new TaskCompletionSource() };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);
        provider.BusyLoginRetryDelays = NoWait;

        Task<string?>[] callers = Enumerable
            .Range(0, 16)
            .Select(_ => provider.GetTokenAsync(default).AsTask())
            .ToArray();

        login.Gate.SetResult();

        foreach (Task<string?> caller in callers)
        {
            CamusException refusal = await Assert.ThrowsAsync<CamusException>(() => caller);
            Assert.Equal(CamusAuthErrorCodes.TooManyAuthAttempts, refusal.Code);
        }

        // Before the hold, each queued caller sent its own logins: 16 callers made up to 64 attempts.
        Assert.Equal(1, login.Started);
    }

    [Fact]
    public async Task ABusyRefusalIsNotHeld()
    {
        // A busy refusal carries no retry time. The next caller logs in at once, as before.
        FakeLoginClient login = new() { BusyLeft = NoWait.Length + 1 };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);
        provider.BusyLoginRetryDelays = NoWait;

        await Assert.ThrowsAsync<CamusException>(() => provider.GetTokenAsync(default).AsTask());

        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        Assert.Equal(NoWait.Length + 2, login.Started);
    }

    [Fact]
    public async Task TheHoldIsCappedWhateverRetryTimeTheServerSends()
    {
        FakeLoginClient login = new() { RateLimitedLeft = 1, RateLimitRetryAfter = TimeSpan.FromDays(1) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);

        await Assert.ThrowsAsync<CamusException>(() => provider.GetTokenAsync(default).AsTask());

        clock.Advance(CamusTokenProvider.MaxRefusalHold * 1.1 + TimeSpan.FromSeconds(1));

        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Started);
    }

    [Fact]
    public async Task AnExplicitLoginIsSentDuringAHoldAndItsSuccessEndsTheHold()
    {
        FakeLoginClient login = new() { RateLimitedLeft = 1, RateLimitRetryAfter = WindowLeft };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);

        await Assert.ThrowsAsync<CamusException>(() => provider.GetTokenAsync(default).AsTask());

        Assert.Equal("token-1", await provider.LoginAsync("admin", "secret", default));
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        Assert.Equal(2, login.Started);
    }

    [Fact]
    public async Task ABackgroundRenewalRefusedByTheRateLimitWaitsForTheRetryTime()
    {
        FakeLoginClient login = new() { ExpiresIn = TimeSpan.FromMinutes(15) };
        TestClock clock = new(DateTimeOffset.UnixEpoch);
        CamusTokenProvider provider = Provider(login, CamusCredentials.FromPassword("admin", "secret"), clock: clock);
        provider.BusyLoginRetryDelays = NoWait;

        Assert.Equal("token-1", await provider.GetTokenAsync(default));

        login.RateLimitedLeft = 1;
        login.RateLimitRetryAfter = WindowLeft;
        clock.Advance(TimeSpan.FromMinutes(13));        // past 80% of 15 min, before 95%

        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        await WaitUntil(() => login.Started == 2 && !provider.RenewalInFlight);

        // Inside the retry time the old token is still sent, and no renewal starts.
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        Assert.False(provider.RenewalInFlight);
        Assert.Equal(2, login.Started);

        clock.Advance(WindowLeft);
        Assert.Equal("token-1", await provider.GetTokenAsync(default));
        await WaitUntil(() => provider.CurrentToken == "token-2");
        Assert.Equal(3, login.Started);
    }

    [Fact]
    public void TheGrpcRetryAfterTrailerIsRead()
    {
        RpcException refused = new(
            new global::Grpc.Core.Status(StatusCode.ResourceExhausted, "Too many authentication attempts from this address; retry later"),
            new global::Grpc.Core.Metadata
            {
                { "camus-error-code", "CADB0518" },
                { "camus-error-message", "Too many authentication attempts from this address; retry later" },
                { "camus-retry-after-ms", "1500" },
            });

        CamusException ex = GrpcTransport.TranslateFailure(null, "http://localhost:5096", refused);

        Assert.Equal(CamusAuthErrorCodes.TooManyAuthAttempts, ex.Code);
        Assert.Equal(TimeSpan.FromMilliseconds(1500), ex.RetryAfter);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("0")]
    [InlineData("-5")]
    [InlineData("1.5")]
    [InlineData("soon")]
    public void AMalformedRetryAfterTrailerIsIgnored(string? value)
    {
        Assert.Null(GrpcTransport.ParseRetryAfterMs(value));
    }

    [Fact]
    public async Task TheHttpRetryAfterHeaderIsRead()
    {
        using HttpTest httpTest = new();
        httpTest.ForCallsTo("http://localhost:9541/login").RespondWith(
            """{"status":"failed","code":"CADB0518","message":"Too many authentication attempts for this account; retry later"}""",
            429,
            headers: new { Retry_After = "30" });

        RestLoginClient client = new(HttpVersion.Version11);

        CamusException ex = await Assert.ThrowsAsync<CamusException>(
            () => client.LoginAsync("http://localhost:9541", "admin", "secret", 10, default));

        Assert.Equal(CamusAuthErrorCodes.TooManyAuthAttempts, ex.Code);
        Assert.Equal(TimeSpan.FromSeconds(30), ex.RetryAfter);
    }

    // ─── Fixtures ─────────────────────────────────────────────────────────────

    private static CamusTokenProvider Provider(
        ICamusLoginClient login, CamusCredentials credentials, TimeSpan? lifetime = null, TimeProvider? clock = null)
        => new(credentials, () => login, () => "http://localhost:5095", () => 10, lifetime, clock);

    /// <summary>Waits for a background renewal to change the state, up to five seconds.</summary>
    private static async Task WaitUntil(Func<bool> condition)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);

        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException("The background renewal did not reach the expected state");

            await Task.Delay(5);
        }
    }

    private static TransportSqlRequest Request() => new()
    {
        Endpoint = "http://localhost:5095",
        Database = "db",
        Sql = "UPDATE t SET a = 1",
        TimeoutSeconds = 10,
    };

    private sealed class FakeLoginClient : ICamusLoginClient
    {
        private int logins;

        public int Logins => Volatile.Read(ref logins);

        public (string User, string Password)? LastCredentials { get; private set; }

        public string? RevokedToken { get; private set; }

        private int started;

        /// <summary>Logins sent, whether they succeeded or not; counted before <see cref="Gate"/> holds them.</summary>
        public int Started => Volatile.Read(ref started);

        /// <summary>When set, logins block on it — used to pile callers up on the single-flight gate.</summary>
        public TaskCompletionSource? Gate { get; set; }

        /// <summary>How many of the next logins fail, as a server that is down would make them.</summary>
        public int FailuresLeft;

        /// <summary>How many of the next logins the server refuses as busy (<c>CADB0518</c>).</summary>
        public int BusyLeft;

        /// <summary>How many of the next logins the server refuses by its rate limit (<c>CADB0518</c> with
        /// <see cref="RateLimitRetryAfter"/>).</summary>
        public int RateLimitedLeft;

        /// <summary>The retry time a rate-limit refusal carries.</summary>
        public TimeSpan RateLimitRetryAfter { get; set; }

        /// <summary>The code of the next failures, when <see cref="FailureCode"/> is set; otherwise an HTTP failure.</summary>
        public string? FailureCode { get; init; }

        /// <summary>Expiry the fake server reports, or null to model a server predating the field.</summary>
        public TimeSpan? ExpiresIn { get; init; }

        public async Task<CamusLoginResult> LoginAsync(string endpoint, string user, string password, int timeoutSeconds, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref started);

            if (Gate is { } gate)
                await gate.Task.ConfigureAwait(false);

            if (Interlocked.Decrement(ref BusyLeft) >= 0)
                throw new CamusException(CamusAuthErrorCodes.TooManyAuthAttempts, "Authentication is busy; retry shortly");

            if (Interlocked.Decrement(ref RateLimitedLeft) >= 0)
                throw new CamusException(CamusAuthErrorCodes.TooManyAuthAttempts, "Too many authentication attempts for this account; retry later")
                {
                    RetryAfter = RateLimitRetryAfter,
                };

            if (Interlocked.Decrement(ref FailuresLeft) >= 0)
            {
                if (FailureCode is { } code)
                    throw new CamusException(code, "login refused");

                throw new HttpRequestException("login endpoint unavailable");
            }

            LastCredentials = (user, password);
            return new CamusLoginResult("token-" + Interlocked.Increment(ref logins), ExpiresIn);
        }

        public Task LogoutAsync(string endpoint, string token, int timeoutSeconds, CancellationToken cancellationToken)
        {
            RevokedToken = token;
            return Task.CompletedTask;
        }
    }

    /// <summary>Fails <see cref="FailuresBeforeSuccess"/> times with <see cref="FailureCode"/>, then succeeds.</summary>
    private sealed class FakeTransport : ICamusTransport
    {
        public int Calls { get; private set; }

        public int FailuresBeforeSuccess { get; init; }

        public string FailureCode { get; init; } = "CADB0516";

        public CamusProtocol Protocol => CamusProtocol.Rest;

        public Task<PipelineTransportResult> ExecutePipelineAsync(TransportPipelineRequest request, CancellationToken cancellationToken)
            => SequentialPipeline.RunAsync(this, request, cancellationToken);

        public Task<NonQueryTransportResult> ExecuteNonQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
        {
            Calls++;

            if (Calls <= FailuresBeforeSuccess)
                throw new CamusException(FailureCode, "rejected");

            return Task.FromResult(new NonQueryTransportResult(7));
        }

        public Task<StartTransactionResult> StartTransactionAsync(string endpoint, string database, CamusTransactionOptions options, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<CamusHlcTimestamp?> FinalizeTransactionAsync(bool commit, string endpoint, string database, long txnIdPT, uint txnIdCounter, int? streamSlot, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<QueryTransportResult> ExecuteQueryAsync(TransportSqlRequest request, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<CamusRowSource> ExecuteQueryStreamAsync(TransportSqlRequest request, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        // Shares the counter with ExecuteNonQueryAsync: the insert route is an ordinary statement as far
        // as the authenticating decorator is concerned, and is covered by the same replay rules.
        public Task<int> InsertAsync(TransportInsertRequest request, CancellationToken cancellationToken)
        {
            Calls++;

            if (Calls <= FailuresBeforeSuccess)
                throw new CamusException(FailureCode, "rejected");

            return Task.FromResult(1);
        }

        public Task<DdlTransportResult> ExecuteDdlAsync(TransportSqlRequest request, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<PreparedStatementInfo> PrepareAsync(string endpoint, string database, string sql, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task ClosePreparedAsync(string endpoint, string database, string sql, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<bool> PingAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<CamusNodeStats> GetNodeStatsAsync(string endpoint, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task CreateDatabaseAsync(string endpoint, string database, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task CreateBranchDatabaseAsync(string endpoint, string branchName, string sourceDatabaseName, bool ifNotExists, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task DropDatabaseAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<IReadOnlyList<CamusBranchRow>> ShowBranchesAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task<IReadOnlyList<CamusBranchRow>> ShowAncestorsAsync(string endpoint, string database, int timeoutSeconds, CancellationToken cancellationToken)
            => throw new NotSupportedException();
    }

    private sealed class TestClock(DateTimeOffset now) : TimeProvider
    {
        private DateTimeOffset utcNow = now;

        public override DateTimeOffset GetUtcNow() => utcNow;

        public void Advance(TimeSpan delta) => utcNow += delta;
    }

    /// <summary>
    /// A clock whose timers fire only when <see cref="Advance"/> passes their due time. Each timer fires on
    /// the thread that advances the clock, with the clock set to its due time. Periods are not supported:
    /// the provider uses one-shot timers only.
    /// </summary>
    private sealed class TimerClock(DateTimeOffset now) : TimeProvider
    {
        private readonly object sync = new();
        private readonly List<ManualTimer> timers = [];
        private DateTimeOffset utcNow = now;

        public override DateTimeOffset GetUtcNow()
        {
            lock (sync)
                return utcNow;
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            ManualTimer timer = new(this, callback, state);

            lock (sync)
                timers.Add(timer);

            timer.Change(dueTime, period);
            return timer;
        }

        public void Advance(TimeSpan delta)
        {
            DateTimeOffset target;
            lock (sync)
                target = utcNow + delta;

            while (true)
            {
                ManualTimer? next;
                lock (sync)
                {
                    next = timers
                        .Where(timer => timer.DueAt is { } due && due <= target)
                        .OrderBy(timer => timer.DueAt)
                        .FirstOrDefault();

                    if (next is null)
                    {
                        utcNow = target;
                        return;
                    }

                    utcNow = next.DueAt!.Value;
                    next.DueAt = null;
                }

                next.Fire();
            }
        }

        private sealed class ManualTimer(TimerClock clock, TimerCallback callback, object? state) : ITimer
        {
            public DateTimeOffset? DueAt { get; set; }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (clock.sync)
                    DueAt = dueTime == Timeout.InfiniteTimeSpan ? null : clock.utcNow + dueTime;

                return true;
            }

            public void Fire() => callback(state);

            public void Dispose()
            {
                lock (clock.sync)
                    DueAt = null;
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
