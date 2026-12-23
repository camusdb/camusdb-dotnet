
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using CamusDB.Client.Transport;

namespace CamusDB.Client;

/// <summary>
/// Represents a connection to a single Camus database.
/// When opened, <see cref="CamusConnection" /> will acquire and maintain a session
/// with the target Camus database.
/// <see cref="CamusCommand" /> instances using this <see cref="CamusConnection" />
/// will use this session to execute their operation. Concurrent read operations can
/// share this session, but concurrent write operations may cause additional sessions
/// to be opened to the database.
/// Underlying sessions with the Camus database are pooled and are closed after a
/// configurable
/// <see>
/// <cref>CamusOptions.PoolEvictionDelay</cref>
/// </see>
/// .
/// </summary>
public sealed class CamusConnection : DbConnection
{
    private CamusConnectionStringBuilder builder;

    private ConnectionState state = ConnectionState.Closed;

    /// <summary>
    /// The connection string this connection was built from.
    ///
    /// <para>It cannot be changed to a different one. The credentials, endpoints and transport are
    /// resolved from the <see cref="CamusConnectionStringBuilder"/> handed to the constructor, and
    /// nothing re-reads this property — so assigning a new string used to leave the connection
    /// authenticating with the original credentials while reporting the new ones. Build a new
    /// <see cref="CamusConnection"/> instead. Assigning the same value is accepted, which is what
    /// Entity Framework does when it configures a connection it created.</para>
    ///
    /// <para>The one exception is a connection created without a connection string (the parameterless
    /// constructor, which <see cref="CamusProviderFactory.CreateConnection"/> uses): while its
    /// connection string is still empty and it is closed, it accepts one assignment, which is how
    /// generic ADO.NET code configures a connection it got from a factory. The assignment replaces
    /// the empty builder, so the connection is then exactly as if it was built from that string.</para>
    /// </summary>
    /// <exception cref="NotSupportedException">The value differs from the one this connection was built with.</exception>
    [AllowNull]
    public override string ConnectionString
    {
        get => connectionString;
        set
        {
            if (connectionString.Length == 0 && state == ConnectionState.Closed && !string.IsNullOrEmpty(value))
            {
                // Parsed before anything is assigned, so a rejected string leaves the connection unset.
                CamusConnectionStringBuilder configured = new(value);
                builder = configured;
                connectionString = configured.ToString();
                return;
            }

            if (!string.Equals(value ?? "", connectionString, StringComparison.Ordinal))
                throw new NotSupportedException(
                    "A CamusConnection's connection string is fixed when the connection is created. " +
                    "Create a new CamusConnection from a new CamusConnectionStringBuilder instead.");
        }
    }

    private string connectionString;

    /// <summary>The builder this connection resolves its credentials, endpoints and transport from.</summary>
    internal CamusConnectionStringBuilder Builder => builder;

    public override string Database => builder.Config.TryGetValue("Database", out string? database) ? database : "";

    public override string DataSource => builder.Config.TryGetValue("Endpoint", out string? endpoint) ? endpoint : "";

    public override string ServerVersion => "1.0";

    public override ConnectionState State => state;

    /// <summary>
    /// Connection-wide default concurrency options applied to transactions (and autocommit statements)
    /// begun on this connection when the caller does not specify their own. Overrides the
    /// connection-string defaults and is itself overridden by a per-transaction
    /// <see cref="CamusTransactionOptions"/>. The EF provider sets this from
    /// <c>UseOptimisticLocking()</c>; a plain client caller can set it directly.
    /// </summary>
    public CamusTransactionOptions? DefaultTransactionOptions { get; set; }

    /// <summary>
    /// Creates a connection without a connection string. Assign <see cref="ConnectionString"/> once
    /// before the connection is used. Prefer <see cref="CamusConnection(CamusConnectionStringBuilder)"/>
    /// when you have the connection string at hand; this form exists for code that creates connections
    /// through <see cref="CamusProviderFactory"/>.
    /// </summary>
    public CamusConnection()
        : this(new CamusConnectionStringBuilder(""))
    {
    }

    public CamusConnection(CamusConnectionStringBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        connectionString = builder.ToString();
        this.builder = builder;
    }

    /// <summary>
    /// Resolves the effective options for a transaction/statement: the caller's explicit
    /// <paramref name="requested"/> knobs win, falling back to this connection's
    /// <see cref="DefaultTransactionOptions"/>, then the connection-string defaults, then (for any knob
    /// still unset) the server default.
    /// </summary>
    internal CamusTransactionOptions ResolveTransactionOptions(CamusTransactionOptions? requested)
        => (requested ?? CamusTransactionOptions.Default)
            .WithDefaults(DefaultTransactionOptions)
            .WithDefaults(builder.DefaultTransactionOptions);

    /// <summary>
    /// Authenticates as <paramref name="user"/> and caches the resulting bearer token for every
    /// subsequent statement on this connection — and on every other connection sharing this connection
    /// string's builder, which is the point: password verification is deliberately expensive server-side
    /// and rate-limited per account, so the token is minted once and reused.
    ///
    /// <para>Only needed when the credentials are not already in the connection string (<c>User=</c> /
    /// <c>Password=</c>), which authenticates lazily on first use, or to switch identity mid-connection.
    /// Prefer this over embedding a password in the connection string when the password comes from a
    /// secret manager at runtime.</para>
    ///
    /// <para>Against a server with authentication disabled this still performs a real <c>/login</c> call
    /// and will fail — do not call it unconditionally.</para>
    /// </summary>
    /// <returns>The minted bearer token. The driver already holds it; it is returned for callers that
    /// want to pass it to another process via <c>AccessToken=</c>.</returns>
    /// <exception cref="CamusException">CADB0516 when the credentials are rejected, CADB0518 when the
    /// per-account login rate limit is exceeded, CADB0519 when the server requires TLS and the connection
    /// is plaintext.</exception>
    public Task<string> LoginAsync(string user, string password, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(user);
        ArgumentNullException.ThrowIfNull(password);

        // Detaches first when the connection string configured no credentials, so the identity minted here
        // reaches this connection string's connections and no others — see DetachForExplicitLogin.
        return builder.DetachForExplicitLogin().LoginAsync(user, password, cancellationToken);
    }

    /// <summary>
    /// Revokes this connection's bearer token server-side. The configured credentials are kept, so a
    /// later statement authenticates again transparently — this ends the session, it does not turn
    /// authentication off. A no-op when no token has been minted.
    /// </summary>
    public Task LogoutAsync(CancellationToken cancellationToken = default)
        => builder.TokenProvider.LogoutAsync(cancellationToken);

    /// <summary>
    /// The bearer token currently cached for this connection, or null when none has been minted (or the
    /// connection is unauthenticated). Reading it never triggers a login.
    /// </summary>
    public string? AccessToken => builder.TokenProvider.CurrentToken;

    /// <summary>
    /// The node's online backup administration API: take full/incremental/coordinated backups, list the
    /// catalog, resolve and validate a restore chain, and run retention.
    ///
    /// <para>Server-level and node-wide, not scoped to this connection's <see cref="Database"/> — every
    /// database on the server shares one storage node, so a backup captures all of them. Requires a
    /// superuser token when authentication is enabled. Restore is an offline operator procedure and is
    /// deliberately not exposed here; see <see cref="CamusBackupClient"/>.</para>
    /// </summary>
    public CamusBackupClient Backups => backups ??= new CamusBackupClient(builder, builder.TokenProvider);

    private CamusBackupClient? backups;

    /// <summary>The endpoints this connection string names (<c>Endpoint=</c>), in configuration order.</summary>
    public IReadOnlyList<string> Endpoints => builder.EndpointPool.Endpoints;

    /// <summary>
    /// The disk, CPU and memory of the next node in the endpoint rotation — see <see cref="CamusNodeStats"/>
    /// for every field. Use <see cref="GetNodeStatsAsync(string, CancellationToken)"/> to ask a given node;
    /// each node answers only for itself.
    ///
    /// <para>Server-level, not scoped to <see cref="Database"/>. With authentication on, the account needs
    /// the superuser attribute or the <c>MONITOR</c> privilege (<c>GRANT MONITOR ON *.* TO &lt;user&gt;</c>);
    /// otherwise the call fails with <c>CADB0517</c>. Works over both <c>Protocol=Rest</c> and
    /// <c>Protocol=Grpc</c>.</para>
    /// </summary>
    public Task<CamusNodeStats> GetNodeStatsAsync(CancellationToken cancellationToken = default)
        => GetNodeStatsAsync(builder.GetEndpoint(), cancellationToken);

    /// <summary>
    /// The disk, CPU and memory of the node at <paramref name="endpoint"/>, which must be one of
    /// <see cref="Endpoints"/> — the connection's credentials are sent only to the endpoints it was
    /// configured with.
    /// </summary>
    public async Task<CamusNodeStats> GetNodeStatsAsync(string endpoint, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);

        if (!builder.EndpointPool.Contains(endpoint))
            throw new ArgumentException($"'{endpoint}' is not one of this connection's endpoints", nameof(endpoint));

        return await builder.GetTransport()
            .GetNodeStatsAsync(endpoint, builder.CommandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    public override void ChangeDatabase(string databaseName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);

        builder.Config["Database"] = databaseName;
    }

    public override void Close()
    {
        state = ConnectionState.Closed;
    }

    /// <summary>
    /// Opens the connection. It contacts no server, and it needs only <c>Endpoint=</c>.
    ///
    /// <para><c>Database=</c> is optional here. A connection without it can create, branch, drop and list
    /// databases by name, ping, read node stats and run backups. A statement, a transaction, a pipeline,
    /// and <see cref="CreateDatabaseAsync(bool, CancellationToken)"/> or
    /// <see cref="DropDatabaseAsync(CancellationToken)"/> with no name throw <c>CADB0000</c>
    /// "Database is required" on such a connection.</para>
    /// </summary>
    /// <exception cref="CamusException">CADB0000 when the connection string names no endpoint.</exception>
    public override void Open()
    {
        if (State == ConnectionState.Open)
            return;

        if (!builder.Config.ContainsKey("Endpoint"))
            throw new CamusException("CADB0000", "Endpoint is required");

        state = ConnectionState.Open;
    }

    public override Task OpenAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Open();
        return Task.CompletedTask;
    }

    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
        => BeginTransactionAsync(MapIsolationLevel(isolationLevel)).GetAwaiter().GetResult();

    protected override async ValueTask<DbTransaction> BeginDbTransactionAsync(IsolationLevel isolationLevel, CancellationToken cancellationToken)
        => await BeginTransactionAsync(MapIsolationLevel(isolationLevel), cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Maps an ADO.NET <see cref="IsolationLevel"/> to CamusDB's options. <see cref="IsolationLevel.Unspecified"/>
    /// leaves the isolation knob unset (server / connection default); <see cref="IsolationLevel.ReadCommitted"/>
    /// and <see cref="IsolationLevel.Serializable"/> map through; <see cref="IsolationLevel.Snapshot"/> maps to a
    /// Serializable read-only snapshot. Other levels are rejected.
    /// </summary>
    private static CamusTransactionOptions? MapIsolationLevel(IsolationLevel isolationLevel) => isolationLevel switch
    {
        IsolationLevel.Unspecified => null,
        IsolationLevel.ReadCommitted => new CamusTransactionOptions { IsolationLevel = CamusIsolationLevel.ReadCommitted },
        IsolationLevel.Serializable => new CamusTransactionOptions { IsolationLevel = CamusIsolationLevel.Serializable },
        IsolationLevel.Snapshot => CamusTransactionOptions.Snapshot,
        _ => throw new NotSupportedException(
            $"CamusDB supports isolation levels {IsolationLevel.ReadCommitted}, {IsolationLevel.Serializable}, {IsolationLevel.Snapshot} and {IsolationLevel.Unspecified}."),
    };

    public new Task<CamusTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
        BeginTransactionImplAsync(null, cancellationToken);

    /// <summary>
    /// Begins a transaction with explicit concurrency <paramref name="options"/> (isolation level,
    /// read/write mode, and pessimistic/optimistic locking). Any knob left <see langword="null"/> falls
    /// back to this connection's <see cref="DefaultTransactionOptions"/>, then the connection-string
    /// defaults, then the server default.
    ///
    /// <para>With learned routing off (no router — the default with one endpoint, or
    /// <c>RoutingMode=Off</c>), <c>BEGIN</c> is sent here on the pool's next endpoint. With routing on, <c>BEGIN</c> is deferred
    /// to the transaction's first statement, which starts it on that statement's learned endpoint —
    /// or sent here at once when <see cref="CamusTransactionOptions.Affinity"/> names the statement to
    /// route by. See <see cref="CamusTransaction"/> for what a caller can observe of the deferral.</para>
    /// </summary>
    public Task<CamusTransaction> BeginTransactionAsync(CamusTransactionOptions? options, CancellationToken cancellationToken = default) =>
        BeginTransactionImplAsync(options, cancellationToken);

    private async Task<CamusTransaction> BeginTransactionImplAsync(CamusTransactionOptions? options, CancellationToken cancellationToken)
    {
        string database = builder.GetDatabase();
        CamusTransactionOptions effective = ResolveTransactionOptions(options);
        CamusStatementRouter? router = builder.Router;

        if (router is null && !effective.DeferBegin)
        {
            // Routing off: the pre-routing behavior, byte for byte — BEGIN on rotation, right now.
            string endpoint = builder.GetEndpoint();

            CamusOperation? operation = CamusOperation.IsEnabled ? CamusOperation.Start(builder, "BEGIN") : null;
            operation?.SetEndpoint(endpoint);

            StartTransactionResult result;
            try
            {
                result = await builder.GetTransport()
                    .StartTransactionAsync(endpoint, database, effective, builder.CommandTimeout, cancellationToken)
                    .ConfigureAwait(false);
                operation?.Complete();
            }
            catch (Exception ex) when (CamusOperation.Fail(operation, ex))
            {
                throw;
            }

            return new CamusTransaction(result.TxnIdPT, result.TxnIdCounter, endpoint, this, builder, effective)
            {
                StreamSlot = result.StreamSlot,
            };
        }

        CamusTransaction deferred = new(this, builder, effective);

        // An explicit affinity starts the transaction here, on the named statement's learned endpoint
        // (rotation when cold). Without one, the first statement chooses.
        if (router is not null && effective.Affinity is string affinity)
        {
            string? learned = router.SelectEndpoint(database, affinity, CamusRouteOpKind.Query, out _);
            await deferred.EnsureStartedAsync(learned, cancellationToken).ConfigureAwait(false);
        }

        return deferred;
    }

    protected override DbCommand CreateDbCommand()
    {
        return new CamusCommand("", builder, this);
    }

    public CamusCommand CreateCamusCommand(string sql)
    {
        return new CamusCommand(sql, builder, this);
    }

    public CamusInsertCommand CreateInsertCommand(string source)
    {
        return new CamusInsertCommand(source, builder, this);
    }

    public CamusCommand CreateSelectCommand(string sql)
    {
        return new CamusCommand(sql, builder, this);
    }

    public CamusPingCommand CreatePingCommand()
    {
        return new CamusPingCommand("", builder, this);
    }

    /// <summary>
    /// Evicts every query result cache entry in the given family for the current database
    /// (<c>EVICT CACHE 'name'</c>). Family names are matched case-insensitively.
    /// </summary>
    public async Task EvictCacheAsync(string cacheName, CancellationToken cancellationToken = default)
    {
        using CamusCommand command = CreateCamusCommand(CamusCacheHint.Evict(cacheName));
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Evicts every query result cache entry for the current database (<c>EVICT CACHE ALL</c>).
    /// Never touches another database's entries.
    /// </summary>
    public async Task EvictAllCacheAsync(CancellationToken cancellationToken = default)
    {
        using CamusCommand command = CreateCamusCommand(CamusCacheHint.EvictAll());
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Creates the database that this connection string names (<c>Database=</c>).</summary>
    /// <exception cref="CamusException">CADB0000 when the connection string names no database, and CADB0400
    /// when it names a schema edition (<c>shop@v2</c>).</exception>
    public Task CreateDatabaseAsync(bool ifNotExists = false, CancellationToken cancellationToken = default)
        => CreateDatabaseWithRetryAsync(builder.GetDatabase(), ifNotExists, cancellationToken);

    public Task CreateDatabaseAsync(string databaseName, bool ifNotExists = false, CancellationToken cancellationToken = default)
        => CreateDatabaseWithRetryAsync(databaseName, ifNotExists, cancellationToken);

    // Concurrent CreateDatabaseAsync calls can transiently collide while the server allocates the
    // shared database id sequence (e.g. many environments provisioning in parallel); the server reports
    // this as a "MustRetry" condition. Retry using the shared transient-failure classification in
    // SerializableRetryHelper (which the EF execution strategy also uses).
    private async Task CreateDatabaseWithRetryAsync(string databaseName, bool ifNotExists, CancellationToken cancellationToken)
    {
        RefuseEditionName(databaseName, "CREATE DATABASE");

        const int maxAttempts = 5;

        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await CreateDatabaseImplAsync(databaseName, ifNotExists, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (CamusException ex) when (ifNotExists && IsDatabaseAlreadyExistsError(ex))
            {
                // IF NOT EXISTS means "ensure it exists" — and it now does. The server's idempotent
                // existence check has a TOCTOU gap versus concurrent registration: two racing
                // CREATE ... IF NOT EXISTS for the same name can both pass the check, and the one that
                // loses the registration race is rejected with DatabaseAlreadyExists ("is already
                // registered"). Since the caller asked for IF NOT EXISTS and the database is registered,
                // treat that as success rather than surfacing the race.
                return;
            }
            catch (CamusException ex) when (attempt < maxAttempts && IsTransientCreateDatabaseError(ex))
            {
                CamusMetrics.RecordRetry(CamusMetrics.RetryKind.CreateDatabase, ex.Code, databaseName, "CREATE");

                double baseMs = Math.Min(50d * (1 << (attempt - 1)), 800d);
                double jitter = baseMs * 0.25 * (2d * Random.Shared.NextDouble() - 1d);

                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1d, baseMs + jitter)), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool IsTransientCreateDatabaseError(CamusException ex)
        => SerializableRetryHelper.IsRetryable(ex);

    // CADB0012 DatabaseAlreadyExists — raised by the server both on the direct "already exists" check and
    // when a CREATE ... IF NOT EXISTS loses a concurrent registration race ("is already registered").
    private static bool IsDatabaseAlreadyExistsError(CamusException ex)
        => ex.Code == "CADB0012";

    private async Task CreateDatabaseImplAsync(string databaseName, bool ifNotExists, CancellationToken cancellationToken)
    {
        string endpoint = builder.GetEndpoint();

        await builder.GetTransport()
            .CreateDatabaseAsync(endpoint, databaseName, ifNotExists, builder.CommandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Refuses a <c>database@edition</c> name in a call that creates or drops a database. A request selects a
    /// schema edition with that form, so a connection string can hold it, but a database name cannot hold
    /// <c>@</c>. The server refuses the name too. Its answer does not name the cause, and over gRPC, where the
    /// call is a SQL statement, it is a syntax error.
    ///
    /// <para>The name is refused and not cut at the <c>@</c>. An edition is one version of the schema, and a
    /// drop removes the database with every edition, so the caller must name the database.</para>
    /// </summary>
    private static void RefuseEditionName(string databaseName, string statement)
    {
        if (databaseName is null || databaseName.IndexOf('@') is not (>= 0 and int separator))
            return;

        throw new CamusException(
            "CADB0400",
            $"{statement} takes the name of a database, and '{databaseName}' names a schema edition. " +
            $"Use the database name '{databaseName[..separator]}'.");
    }

    /// <summary>Drops the database that this connection string names (<c>Database=</c>).</summary>
    /// <exception cref="CamusException">CADB0000 when the connection string names no database, and CADB0400
    /// when it names a schema edition (<c>shop@v2</c>).</exception>
    public Task DropDatabaseAsync(CancellationToken cancellationToken = default)
        => DropDatabaseImplAsync(builder.GetDatabase(), cancellationToken);

    public Task DropDatabaseAsync(string databaseName, CancellationToken cancellationToken = default)
        => DropDatabaseImplAsync(databaseName, cancellationToken);

    /// <summary>
    /// Creates a copy-on-write branch of <paramref name="sourceDatabaseName"/> named
    /// <paramref name="branchName"/>. Equivalent to
    /// <c>CREATE DATABASE branchName BRANCH FROM sourceDatabaseName</c>.
    /// </summary>
    public Task CreateBranchDatabaseAsync(
        string branchName,
        string sourceDatabaseName,
        bool ifNotExists = false,
        CancellationToken cancellationToken = default)
        => CreateBranchDatabaseWithRetryAsync(branchName, sourceDatabaseName, ifNotExists, cancellationToken);

    private async Task CreateBranchDatabaseWithRetryAsync(
        string branchName,
        string sourceDatabaseName,
        bool ifNotExists,
        CancellationToken cancellationToken)
    {
        RefuseEditionName(branchName, "CREATE DATABASE");
        RefuseEditionName(sourceDatabaseName, "CREATE DATABASE");

        const int maxAttempts = 5;

        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await CreateBranchDatabaseImplAsync(branchName, sourceDatabaseName, ifNotExists, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (CamusException ex) when (attempt < maxAttempts && IsTransientCreateDatabaseError(ex))
            {
                CamusMetrics.RecordRetry(CamusMetrics.RetryKind.CreateDatabase, ex.Code, branchName, "CREATE");

                double baseMs = Math.Min(50d * (1 << (attempt - 1)), 800d);
                double jitter = baseMs * 0.25 * (2d * Random.Shared.NextDouble() - 1d);

                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1d, baseMs + jitter)), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task CreateBranchDatabaseImplAsync(
        string branchName,
        string sourceDatabaseName,
        bool ifNotExists,
        CancellationToken cancellationToken)
    {
        string endpoint = builder.GetEndpoint();

        await builder.GetTransport()
            .CreateBranchDatabaseAsync(endpoint, branchName, sourceDatabaseName, ifNotExists, builder.CommandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Returns every transitive descendant of <paramref name="databaseName"/>, ordered
    /// depth-ascending then name-ascending. Equivalent to
    /// <c>SHOW BRANCHES FROM databaseName</c>.
    /// A leaf database (no descendants) returns an empty list.
    /// </summary>
    public Task<IReadOnlyList<CamusBranchRow>> ShowBranchesAsync(
        string databaseName,
        CancellationToken cancellationToken = default)
        => ShowBranchesImplAsync(databaseName, cancellationToken);

    private async Task<IReadOnlyList<CamusBranchRow>> ShowBranchesImplAsync(
        string databaseName,
        CancellationToken cancellationToken)
    {
        string endpoint = builder.GetEndpoint();

        return await builder.GetTransport()
            .ShowBranchesAsync(endpoint, databaseName, builder.CommandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the full ancestry chain of <paramref name="databaseName"/> from nearest parent
    /// to root. Equivalent to <c>SHOW ANCESTORS FROM databaseName</c>.
    /// A root database (no ancestors) returns an empty list.
    /// </summary>
    public Task<IReadOnlyList<CamusBranchRow>> ShowAncestorsAsync(
        string databaseName,
        CancellationToken cancellationToken = default)
        => ShowAncestorsImplAsync(databaseName, cancellationToken);

    private async Task<IReadOnlyList<CamusBranchRow>> ShowAncestorsImplAsync(
        string databaseName,
        CancellationToken cancellationToken)
    {
        string endpoint = builder.GetEndpoint();

        return await builder.GetTransport()
            .ShowAncestorsAsync(endpoint, databaseName, builder.CommandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task DropDatabaseImplAsync(string databaseName, CancellationToken cancellationToken)
    {
        RefuseEditionName(databaseName, "DROP DATABASE");

        string endpoint = builder.GetEndpoint();

        await builder.GetTransport()
            .DropDatabaseAsync(endpoint, databaseName, builder.CommandTimeout, cancellationToken)
            .ConfigureAwait(false);
    }
}
