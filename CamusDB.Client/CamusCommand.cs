
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using CamusDB.Client.Transport;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Client;

/// <summary>
/// Represents a SQL query or command to execute against a Camus database.
/// 
/// If the command is a SQL query, then <see cref="CamusCommand.CommandText"/>
/// contains the entire SQL statement. Use <see cref="CamusCommand.ExecuteReaderAsync()"/>  to obtain results.
///
/// If the command is an update, insert or delete command, then <see cref="CamusCommand.CommandText"/>
/// is simply "[operation] [camus_table]" such as "UPDATE MYTABLE" with the parameter
/// collection containing <see cref="CamusParameter"/> instances whose name matches a column
/// in the target table. Use <see cref="ExecuteNonQueryAsync"/> to execute the command.
///
/// The command may also be a DDL statement such as CREATE TABLE. Use <see cref="ExecuteNonQueryAsync"/>
/// to execute a DDL statement.
/// </summary>
public class CamusCommand : DbCommand, ICloneable
{
    private readonly CamusConnectionStringBuilder ownBuilder;

    /// <summary>
    /// The builder the command resolves its endpoint, database and transport from: its connection's
    /// builder whenever it has a connection, otherwise the builder it was created with. Read on every
    /// use rather than captured, so a command created on its own (as
    /// <see cref="CamusProviderFactory.CreateCommand"/> does) runs against whatever connection it is
    /// later given, and follows that connection when its connection string is assigned late.
    /// </summary>
    protected CamusConnectionStringBuilder builder => connection?.Builder ?? ownBuilder;

    protected CamusTransaction? transaction;

    private CamusConnection? connection;

    private bool designTimeVisible;

    private UpdateRowSource updatedRowSource;

    public CamusCommand(string source, CamusConnectionStringBuilder builder, CamusConnection? connection = null)
    {
        ownBuilder = builder;
        this.connection = connection;
        CommandText = source;
        updatedRowSource = UpdateRowSource.None;
        CommandTimeout = builder.CommandTimeout;
    }

    /// <summary>
    /// The parameters of the SQL statement or command.
    /// </summary>
    public new CamusParameterCollection Parameters { get; } = new CamusParameterCollection();

    /// <summary>
    /// Query result cache metadata reported by the server for the most recent reader query executed
    /// through this command, or <see langword="null"/> if that query carried no <c>{cache=…}</c> hint
    /// (or no reader query has run yet). Also available on <see cref="CamusDataReader.CacheMetadata"/>.
    /// </summary>
    public CamusCacheMetadata? LastCacheMetadata { get; internal set; }

    /// <summary>
    /// Routing advice reported by the server for the most recent query or non-query executed through
    /// this command, or <see langword="null"/> — advice arrives only on a connection with
    /// <c>RoutingMode=</c> enabled, and only for statements the server judged eligible. Diagnostic:
    /// the driver has already applied the advice to its learned-route state.
    /// </summary>
    public CamusRoutingAdvice? LastRoutingAdvice { get; private set; }

    /// <summary>
    /// The warning the server sent with the most recent statement executed through this command, or
    /// <see langword="null"/>. The server sends one with a statement that succeeded but that the caller
    /// should look at twice. Today that is a time-travel copy that copied no rows: an
    /// <c>INSERT … SELECT … AS OF SYSTEM TIME</c> or a <c>CREATE TABLE … AS SELECT … AS OF SYSTEM TIME</c>.
    /// The history at that snapshot can be reclaimed already, and then the copy finds nothing.
    ///
    /// <para>Set by <see cref="ExecuteNonQueryAsync(CancellationToken)"/>,
    /// <see cref="ExecuteDDLAsync(CancellationToken)"/> and a reader over an <c>INSERT</c>, <c>UPDATE</c> or
    /// <c>DELETE</c>, which also has it as <see cref="CamusDataReader.Warning"/>. Null after a query, and
    /// after a statement that failed.</para>
    /// </summary>
    public string? LastWarning { get; private set; }

    /// <summary>
    /// The rows that the most recent statement executed through this command wrote, or <c>-1</c> when
    /// it counted none: before the first statement, after a query, and after a statement that failed.
    ///
    /// <para>Set by <see cref="ExecuteNonQueryAsync(CancellationToken)"/>, a reader over an
    /// <c>INSERT</c>, <c>UPDATE</c> or <c>DELETE</c>, and <see cref="ExecuteDDLAsync(CancellationToken)"/>.
    /// <see cref="ExecuteDDLAsync(CancellationToken)"/> returns only whether the statement succeeded, so
    /// this is where its count is: the copied rows of a <c>CREATE TABLE … AS SELECT</c>, and zero for
    /// every other DDL statement.</para>
    /// </summary>
    public int LastRecordsAffected { get; private set; } = -1;

    /// <summary>Clears what the previous statement left in <see cref="LastWarning"/> and
    /// <see cref="LastRecordsAffected"/>, at the start of each execution.</summary>
    private void ResetLastStatement()
    {
        LastWarning = null;
        LastRecordsAffected = -1;
    }

    [AllowNull]
    public override string CommandText { get; set; } = "";

    public override int CommandTimeout { get; set; } = 10;

    /// <summary>
    /// <see cref="System.Data.CommandType.Text"/> by default, set explicitly rather than left at
    /// <c>default(CommandType)</c>, which is not a valid value at all. Callers that never touch this
    /// property (EF Core among them) would otherwise present a command whose type is zero, and anything
    /// reading it to decide what a command is would have to special-case that.
    ///
    /// <para><see cref="System.Data.CommandType.StoredProcedure"/> makes <see cref="CommandText"/> the name
    /// of a procedure on the server: a procedure of a C# extension, or an inline procedure that
    /// <c>CREATE PROCEDURE</c> made. The command runs <c>CALL name(@p1, @p2, ...)</c> with the parameters
    /// in collection order, because a procedure takes its arguments by position. A name that is a keyword
    /// goes between backticks, as in <c>`order`</c>. <see cref="System.Data.CommandType.TableDirect"/> is
    /// not supported.</para>
    /// </summary>
    public override CommandType CommandType { get; set; } = CommandType.Text;

    public override bool DesignTimeVisible { get => designTimeVisible; set => designTimeVisible = value; }

    public override UpdateRowSource UpdatedRowSource { get => updatedRowSource; set => updatedRowSource = value; }

    protected override DbConnection? DbConnection
    {
        get => connection;
        set
        {
            if (value is not null and not CamusConnection)
                throw new ArgumentException("Value must be a CamusConnection.", nameof(value));

            connection = (CamusConnection?)value;
        }
    }

    protected override DbParameterCollection DbParameterCollection => Parameters;

    protected override DbTransaction? DbTransaction { get => transaction; set => transaction = (CamusTransaction?) value; }

    /// <summary>
    /// The effective concurrency options for an autocommit statement (no explicit <see cref="Transaction"/>):
    /// the connection's resolved defaults, or the connection-string defaults when this command has no
    /// connection. Applied to the writable autocommit paths; the read-only query path has no locking mode.
    /// </summary>
    private CamusTransactionOptions ResolveAutocommitOptions()
        => connection is not null ? connection.ResolveTransactionOptions(null) : builder.DefaultTransactionOptions;

    public override void Cancel()
    {
        // CamusDB uses HTTP requests, so cancellation is cooperative via CancellationToken.
    }

    public object Clone()
    {
        CamusCommand clone = this switch
        {
            CamusInsertCommand => new CamusInsertCommand(CommandText, builder, connection),
            CamusPingCommand => new CamusPingCommand(CommandText, builder, connection),
            _ => new CamusCommand(CommandText, builder, connection)
        };

        clone.CommandTimeout = CommandTimeout;
        clone.CommandType = CommandType;
        clone.DesignTimeVisible = DesignTimeVisible;
        clone.UpdatedRowSource = UpdatedRowSource;
        clone.transaction = transaction;

        foreach (CamusParameter parameter in Parameters)
            clone.Parameters.Add((CamusParameter)parameter.Clone());

        return clone;
    }

    protected string GetRequestTarget() => CommandType switch
    {
        CommandType.StoredProcedure => BuildCallStatement(),
        CommandType.TableDirect => throw new NotSupportedException(
            "CamusDB has no direct table access. Use CommandType.Text with a SELECT statement."),
        _ => CommandText,
    };

    /// <summary>The SQL statement this command runs: <see cref="CommandText"/> for a text command, the
    /// composed <c>CALL</c> for a stored procedure.</summary>
    internal string StatementText => GetRequestTarget();

    /// <summary>
    /// Composes <c>CALL name(@p1, @p2, ...)</c> for <see cref="CommandType.StoredProcedure"/>. A procedure
    /// name is a plain identifier. The server reads it as written, or between backticks when it is a
    /// keyword (<c>CALL `order`()</c>, server 0.20.1 and later), so the name goes out in the form the caller
    /// gave. Any other text is refused here instead of reaching the server as a syntax error.
    /// </summary>
    private string BuildCallStatement()
    {
        string name = CommandText.Trim();
        if (!CamusSqlSyntax.IsPlainIdentifier(name) && !IsDelimitedPlainIdentifier(name))
            throw new InvalidOperationException(
                $"'{name}' is not a procedure name. With CommandType.StoredProcedure, CommandText must be the name " +
                "of the procedure only: a letter or '_', then letters, digits or '_'. Put a name that is a keyword " +
                "between backticks, as in `order`.");

        CamusParameterCollection parameters = Parameters;
        if (parameters.Count == 0)
            return string.Concat("CALL ", name, "()");

        StringBuilder sql = new("CALL ");
        sql.Append(name).Append('(');
        for (int i = 0; i < parameters.Count; i++)
        {
            CamusParameter parameter = parameters.ParameterAt(i);
            if (string.IsNullOrEmpty(parameter.ParameterName))
                throw new CamusException("CADB0400", "Parameter name cannot be null or empty");

            if (i > 0)
                sql.Append(", ");
            sql.Append(parameter.PlaceholderName);
        }
        return sql.Append(')').ToString();
    }

    /// <summary>Whether <paramref name="name"/> is a plain identifier between backticks, such as
    /// <c>`order`</c>: the form of a procedure name that is a keyword.</summary>
    private static bool IsDelimitedPlainIdentifier(string name)
        => name.Length > 2 && name[0] == '`' && name[^1] == '`' && CamusSqlSyntax.IsPlainIdentifier(name[1..^1]);

    /// <summary>
    /// The endpoint for an operation that carries no routing metadata: the transaction's pin when the
    /// command runs inside one — starting a deferred transaction on the pool's rotation if nothing
    /// started it yet — else the pool's next endpoint.
    /// </summary>
    protected Task<string> GetEndpointAsync(CancellationToken cancellationToken)
        => transaction is not null
            ? transaction.EnsureStartedAsync(preferredEndpoint: null, cancellationToken)
            : Task.FromResult(builder.GetEndpoint());

    /// <summary>
    /// Resolves where one statement is sent, in strict precedence order: an explicit transaction's
    /// pinned endpoint always wins (its ops must land in one server-side ordering chain, and advice
    /// may inform the next transaction but never relocate this one); then a fresh learned route,
    /// when the connection enables routing; then the pool's ordinary rotation. Also reports the
    /// router and the route entry's revision so the reply's advice can be applied conditionally —
    /// a late reply must never overwrite a route a faster reply already refreshed. A null router in
    /// the result means "do not negotiate": routing-off connections keep the exact pre-routing
    /// request shape.
    ///
    /// <para>A deferred transaction (routing on, no statement yet) is started here by its first
    /// statement, on that statement's learned endpoint when one is fresh and on rotation otherwise;
    /// every later statement finds the pin already set. Statements inside a transaction still
    /// negotiate and learn — the advice feeds the <em>next</em> transaction's start — but the route
    /// they learn never moves this one.</para>
    /// </summary>
    private async Task<(string Endpoint, CamusStatementRouter? Router, long ObservedRevision)> RouteEndpointAsync(
        CamusRouteOpKind kind, CancellationToken cancellationToken)
    {
        CamusStatementRouter? router = builder.Router;

        if (transaction is not null)
        {
            if (router is null)
                return (await transaction.EnsureStartedAsync(preferredEndpoint: null, cancellationToken).ConfigureAwait(false), null, 0);

            // Consulted even when the pin is already set: the observed revision is what lets the reply's
            // advice refresh the route conditionally instead of losing to the entry it would refresh.
            string? learned = router.SelectEndpoint(builder.GetStatementDatabase(), GetRequestTarget(), kind, out long observed);
            string pinned = await transaction.EnsureStartedAsync(learned, cancellationToken).ConfigureAwait(false);
            return (pinned, router, observed);
        }

        if (router is null)
            return (builder.GetEndpoint(), null, 0);

        string? route = router.SelectEndpoint(builder.GetStatementDatabase(), GetRequestTarget(), kind, out long revision);
        return (route ?? builder.GetEndpoint(), router, revision);
    }

    /// <summary>
    /// The schema statements that go to the server's DDL endpoint rather than its data endpoint.
    ///
    /// <para>The data endpoint forwards a schema statement to the same implementation, so a statement
    /// missing from this list still executes; what it loses is the direct route, taking an extra parse
    /// and dispatch on the way. Older servers do <em>not</em> forward and reject the statement as an
    /// unknown AST node, so the list is also what keeps this driver working against them.</para>
    ///
    /// <para><c>REFRESH MATERIALIZED VIEW</c> is deliberately absent: it is a write, not schema — it
    /// replaces a relation's contents and reports how many rows it wrote, which the DDL endpoint has no
    /// shape to return.</para>
    /// </summary>
    private static readonly string[] DdlPrefixes =
    [
        "CREATE TABLE",
        "DROP TABLE",
        "ALTER TABLE",
        // TRUNCATE is schema, not DML: the server retires the table's whole key-space and commits a
        // replicated schema entry instead of deleting rows. The TABLE keyword is optional, so the
        // prefix stops at the verb and covers both "TRUNCATE TABLE t" and "TRUNCATE t".
        "TRUNCATE",
        "CREATE UNIQUE INDEX",
        "CREATE INDEX",
        "DROP INDEX",
        // Views. "CREATE VIEW" does not cover "CREATE OR REPLACE VIEW" — the match is a prefix test,
        // so each spelling needs its own entry. The IF EXISTS / IF NOT EXISTS variants do fall under
        // the base prefixes, since the condition follows the object keyword.
        "CREATE VIEW",
        "CREATE OR REPLACE VIEW",
        "DROP VIEW",
        "ALTER VIEW",
        "CREATE MATERIALIZED VIEW",
        "DROP MATERIALIZED VIEW",
        "ALTER MATERIALIZED VIEW",
        // Sequences. ALTER SEQUENCE covers both the option form and RENAME TO. COMMENT ON SEQUENCE is
        // absent, as COMMENT ON is for every other object: the data endpoint handles it itself.
        "CREATE SEQUENCE",
        "DROP SEQUENCE",
        "ALTER SEQUENCE",
        // Row triggers that run C# extension code. TRIGGER is not a reserved word, but no other
        // statement starts with these two words.
        "CREATE TRIGGER",
        "DROP TRIGGER",
        // Extension assemblies installed in a database: CREATE EXTENSION, ALTER EXTENSION ... UPDATE,
        // DROP EXTENSION.
        "CREATE EXTENSION",
        "ALTER EXTENSION",
        "DROP EXTENSION",
        // Inline functions, whose C# body is dollar-quoted text. ALTER FUNCTION is the OWNER TO form.
        "CREATE FUNCTION",
        "CREATE OR REPLACE FUNCTION",
        "DROP FUNCTION",
        "ALTER FUNCTION",
        // Inline procedures, whose C# body is dollar-quoted text, as for a function. ALTER PROCEDURE is
        // the OWNER TO form. CALL is not here: it runs a procedure and is a write (see DmlPrefixes).
        "CREATE PROCEDURE",
        "CREATE OR REPLACE PROCEDURE",
        "DROP PROCEDURE",
        "ALTER PROCEDURE",
    ];

    /// <summary>
    /// The statements that run on the non-query endpoint even when they are read through a reader.
    /// <c>CALL</c> runs a procedure of a C# extension or an inline procedure: the server runs it only on the non-query
    /// path and answers it with an affected-row count and no result set, as it does a DML statement
    /// without RETURNING.
    ///
    /// <para><c>UPSERT INTO</c> is an <c>INSERT … ON CONFLICT (primary key) DO UPDATE</c>, so it is a write
    /// like <c>INSERT</c>. Sent as a query, the server refuses it without RETURNING (<c>CADB0407</c>), and
    /// with RETURNING it would run without the connection's autocommit options and report no row count.
    /// <c>UPSERT</c> is not a reserved word, but no other statement starts with it.</para>
    /// </summary>
    private static readonly string[] DmlPrefixes =
    [
        "INSERT",
        "UPSERT",
        "UPDATE",
        "DELETE",
        "CALL",
    ];

    private static bool IsDdlStatement(string sql) => StartsWithAny(sql, DdlPrefixes);

    private static bool IsDmlStatement(string sql) => StartsWithAny(sql, DmlPrefixes);

    /// <summary>An <c>INSERT</c>, <c>UPSERT</c>, <c>UPDATE</c> or <c>DELETE</c> with a RETURNING list, which
    /// a query endpoint answers with rows.</summary>
    private static bool IsWriteReturning(string sql)
        => IsDmlStatement(sql) && CamusSqlSyntax.HasReturningKeyword(sql);

    /// <summary>
    /// The statements that own their internal transaction, which the server refuses inside an explicit
    /// one with <c>CADB0538</c> (<c>StatementNotAllowedInTransaction</c>).
    ///
    /// <para><c>TRUNCATE</c> is the only member today. It commits a replicated schema entry, and a later
    /// <c>ROLLBACK</c> of the caller's transaction cannot undo that entry — so the server refuses the
    /// statement rather than promise a rollback it cannot deliver. The driver refuses it before the round
    /// trip, because the outcome is already known and the local message can name the fix.</para>
    /// </summary>
    private static readonly string[] OwnTransactionPrefixes =
    [
        "TRUNCATE",
    ];

    private static bool RunsInOwnTransaction(string sql) => StartsWithAny(sql, OwnTransactionPrefixes);

    /// <summary>
    /// Whether the statement in <paramref name="sql"/> starts with one of <paramref name="prefixes"/>. A
    /// leading <c>WITH</c> clause is skipped, so <c>WITH s AS (…) UPDATE …</c> is an <c>UPDATE</c> and
    /// goes to the non-query endpoint, as the server runs it. Leading comments are skipped too.
    /// </summary>
    private static bool StartsWithAny(string sql, string[] prefixes)
    {
        ReadOnlySpan<char> trimmed = CamusSqlSyntax.SkipLeadingWith(sql);
        foreach (string prefix in prefixes)
        {
            if (trimmed.Length >= prefix.Length &&
                trimmed[..prefix.Length].Equals(prefix.AsSpan(), StringComparison.OrdinalIgnoreCase))
                return true;
        }
        return false;
    }

    /// <summary>Bound parameters as the transport-neutral dictionary, or null when the command has none —
    /// the common case for EF-generated reads, which would otherwise allocate an empty dictionary each.</summary>
    protected Dictionary<string, ColumnValue>? GetCommandParameters() => BuildCommandParameters(uuidAsString: true);

    /// <summary>
    /// The same dictionary, built for one protocol. A UUID reaches REST as its canonical string, so that
    /// path keeps the string form; the gRPC codec serializes the raw big-endian halves and never reads it,
    /// so that path skips formatting a 36-character string per bound <see cref="Guid"/>.
    /// </summary>
    internal Dictionary<string, ColumnValue>? GetCommandParameters(CamusProtocol protocol)
        => BuildCommandParameters(uuidAsString: protocol != CamusProtocol.Grpc);

    /// <summary>
    /// Whether a bound name without the <c>@</c> sigil is sent as the placeholder it names. The server
    /// matches a placeholder by its full token, <c>@name</c>, so a parameter named <c>name</c> would
    /// otherwise fail with "Unknown placeholder". Other ADO.NET providers accept both spellings, and
    /// generic callers such as Dapper always bind the bare name. <see cref="CamusInsertCommand"/> binds
    /// column names, not placeholders, so it turns this off.
    /// </summary>
    protected virtual bool BindsPlaceholders => true;

    private Dictionary<string, ColumnValue>? BuildCommandParameters(bool uuidAsString)
    {
        if (Parameters.Count == 0)
            return null;

        CamusParameterCollection parameters = Parameters;
        Dictionary<string, ColumnValue> commandParameters = new(parameters.Count);

        // By index, not foreach: the collection's enumerator is an interface, and one per execution is garbage.
        for (int i = 0; i < parameters.Count; i++)
        {
            CamusParameter parameter = parameters.ParameterAt(i);

            if (string.IsNullOrEmpty(parameter.ParameterName))
                throw new CamusException("CADB0400", "Parameter name cannot be null or empty");

            string name = BindsPlaceholders ? parameter.PlaceholderName : parameter.ParameterName;

            if (!commandParameters.TryAdd(
                    name,
                    BuildColumnValue(name, parameter.ColumnType, parameter.Value, parameter.ArrayElementType, uuidAsString)))
                throw new CamusException("CADB0400", $"Parameter '{name}' is bound more than once");
        }

        return commandParameters;
    }

    private static ColumnValue BuildColumnValue(string name, ColumnType columnType, object? value, ColumnType arrayElementType, bool uuidAsString = true)
    {
        if (value is null or DBNull)
            return new() { Type = ColumnType.Null };

        // A parameter that nobody typed carries its type in its value. Dapper leaves DbType unset for a
        // DateTime, and a caller can set only Value. Sent as NULL, such a value was lost with no error.
        // DbType.Object maps to Array, so an untyped scalar can also arrive typed Array. A JsonObject and a
        // JsonArray are enumerable, and they are still one document.
        if (columnType == ColumnType.Null ||
            (columnType == ColumnType.Array && (value is string or not IEnumerable || CamusJsonb.IsDocumentValue(value))))
            columnType = InferValueColumnType(name, value);

        switch (columnType)
        {
            case ColumnType.Id or ColumnType.String when value is string s:
                return new() { Type = columnType, StrValue = s };

            // A Guid is 16 bytes and an object id is 12, so a Guid can never be an object id. DbType.Guid
            // resolves to ColumnType.Id (the EF "id" mapping sends object-id text that way), so a Guid
            // value arrives here typed Id whenever no uuid mapping stamped the parameter. Sent as Id, its
            // 36 characters equal no stored value, and the server refuses it; as a Uuid it compares with
            // a uuid column. A string keeps the Id type: that is how an object id travels.
            case ColumnType.Id when value is Guid gi:
                return UuidColumnValue(gi, uuidAsString);

            case ColumnType.String when value is Guid g:
                return new() { Type = columnType, StrValue = g.ToString() };

            case ColumnType.Id when value is CamusObjectIdValue:
                return new() { Type = columnType, StrValue = value.ToString() };

            // The server accepts a UUID parameter as its canonical string form and re-splits it into
            // the big-endian halves on its side (see ColumnValue's JsonConstructor). The raw halves are
            // carried too so the gRPC codec serializes them directly instead of re-parsing the string.
            case ColumnType.Uuid when value is Guid gu:
                return UuidColumnValue(gu, uuidAsString);

            case ColumnType.Uuid when value is string us:
                return new() { Type = columnType, StrValue = us };

            case ColumnType.Integer64 when value is IConvertible ci:
                return new() { Type = columnType, LongValue = ci.ToInt64(CultureInfo.InvariantCulture) };

            case ColumnType.Float64 or ColumnType.Float32 when value is IConvertible cf:
                return new() { Type = columnType, FloatValue = cf.ToDouble(CultureInfo.InvariantCulture) };

            // NUMERIC travels as decimal text, so a decimal binds with every digit and never through a
            // double. A string passes through, so a value wider than a decimal can bind exactly.
            case ColumnType.Numeric:
                return new() { Type = columnType, StrValue = CamusNumeric.FromParameter(name, value) };

            // JSONB travels as JSON text. A string passes through, and the server parses it.
            case ColumnType.Jsonb:
                return new() { Type = columnType, StrValue = CamusJsonb.FromParameter(name, value) };

            // A document bound as a STRING is its compact JSON text. JsonNode.ToString would indent it.
            case ColumnType.String when CamusJsonb.IsDocumentValue(value):
                return new() { Type = columnType, StrValue = CamusJsonb.FromParameter(name, value) };

            case ColumnType.Bool when value is bool b:
                return new() { Type = columnType, BoolValue = b };

            case ColumnType.Bytes:
                return new() { Type = columnType, BytesValue = ToBytes(name, value) };

            case ColumnType.Date:
                return new() { Type = columnType, LongValue = ToDateTimeUtc(name, value).Date.Ticks };

            case ColumnType.DateTime:
                return new() { Type = columnType, LongValue = ToDateTimeUtc(name, value).Ticks };

            case ColumnType.Array:
                return BuildArrayColumnValue(name, value, arrayElementType, uuidAsString);

            // An interval has no wire type: it travels as its ISO-8601 text, and the SQL casts it with
            // CAST(@p AS interval). The .NET TimeSpan text (1.02:03:04) is not an interval to the server.
            case ColumnType.String when value is TimeSpan or CamusInterval:
                return new() { Type = ColumnType.String, StrValue = CamusInterval.ToParameterText(value) };

            case ColumnType.String:
                return new() { Type = ColumnType.String, StrValue = Convert.ToString(value, CultureInfo.InvariantCulture) ?? "" };

            default:
                throw new CamusException("CADB0400", $"Cannot map parameter '{name}' (ColumnType={columnType}, ValueType={value.GetType().Name})");
        }
    }

    private static ColumnValue BuildArrayColumnValue(string name, object value, ColumnType arrayElementType, bool uuidAsString = true)
    {
        if (value is string || value is not IEnumerable enumerable)
            throw new CamusException("CADB0400", $"Array parameter '{name}' requires an IEnumerable value (got {value.GetType().Name})");

        if (BuildTypedArrayColumnValue(name, value, arrayElementType, uuidAsString) is { } typed)
            return typed;

        List<object?> items = [];
        foreach (object? item in enumerable)
            items.Add(item);

        ColumnType elementType = arrayElementType;
        if (elementType == ColumnType.Null)
        {
            foreach (object? item in items)
            {
                if (item is null or DBNull)
                    continue;
                elementType = InferArrayElementType(item.GetType());
                break;
            }

            if (elementType == ColumnType.Null && items.Count > 0)
                throw new CamusException("CADB0400", $"Cannot infer element type for array parameter '{name}'; set CamusParameter.ArrayElementType explicitly");
        }
        else
        {
            elementType = GuidSafeElementType(elementType, FirstNonNullIsGuid(items));
        }

        List<ColumnValue> elements = new(items.Count);
        foreach (object? item in items)
        {
            elements.Add(item is null or DBNull
                ? new() { Type = ColumnType.Null }
                : BuildColumnValue(name, elementType, item, ColumnType.Null, uuidAsString));
        }

        return new() { Type = ColumnType.Array, ArrayElementType = elementType, ArrayValues = elements };
    }

    /// <summary>
    /// Builds the value for an array parameter held in a CLR array or <see cref="List{T}"/> of a known
    /// element type, or returns null so the caller takes the general path.
    ///
    /// <para>Only arrays and lists are eligible, and only of element types whose runtime type is their
    /// declared type. That restriction is what makes the shortcut equivalent: the general path stages every
    /// item in a <see cref="List{T}"/> first because an arbitrary <see cref="IEnumerable"/> may be
    /// single-use, may throw part way, or may have side effects, and because it infers the element type
    /// from the first non-null item's runtime type. An array or a list has none of those properties, so its
    /// elements convert straight into the final list — one pre-sized list instead of a staging list plus a
    /// boxed element per item.</para>
    /// </summary>
    private static ColumnValue? BuildTypedArrayColumnValue(string name, object value, ColumnType arrayElementType, bool uuidAsString) => value switch
    {
        long[] items => BuildScalarArray(name, items, arrayElementType, ColumnType.Integer64, uuidAsString, EncodeInt64),
        int[] items => BuildScalarArray(name, items, arrayElementType, ColumnType.Integer64, uuidAsString, EncodeInt32),
        double[] items => BuildScalarArray(name, items, arrayElementType, ColumnType.Float64, uuidAsString, EncodeFloat64),
        float[] items => BuildScalarArray(name, items, arrayElementType, ColumnType.Float32, uuidAsString, EncodeFloat32),
        bool[] items => BuildScalarArray(name, items, arrayElementType, ColumnType.Bool, uuidAsString, EncodeBool),
        Guid[] items => BuildScalarArray(name, items, arrayElementType, ColumnType.Uuid, uuidAsString, EncodeUuid(uuidAsString)),
        string?[] items => BuildStringArray(name, items, arrayElementType, uuidAsString),

        List<long> items => BuildScalarArray(name, CollectionsMarshal.AsSpan(items), arrayElementType, ColumnType.Integer64, uuidAsString, EncodeInt64),
        List<int> items => BuildScalarArray(name, CollectionsMarshal.AsSpan(items), arrayElementType, ColumnType.Integer64, uuidAsString, EncodeInt32),
        List<double> items => BuildScalarArray(name, CollectionsMarshal.AsSpan(items), arrayElementType, ColumnType.Float64, uuidAsString, EncodeFloat64),
        List<float> items => BuildScalarArray(name, CollectionsMarshal.AsSpan(items), arrayElementType, ColumnType.Float32, uuidAsString, EncodeFloat32),
        List<bool> items => BuildScalarArray(name, CollectionsMarshal.AsSpan(items), arrayElementType, ColumnType.Bool, uuidAsString, EncodeBool),
        List<Guid> items => BuildScalarArray(name, CollectionsMarshal.AsSpan(items), arrayElementType, ColumnType.Uuid, uuidAsString, EncodeUuid(uuidAsString)),
        List<string?> items => BuildStringArray(name, CollectionsMarshal.AsSpan(items), arrayElementType, uuidAsString),

        long?[] items => BuildNullableScalarArray(name, items, arrayElementType, ColumnType.Integer64, uuidAsString, EncodeInt64),
        int?[] items => BuildNullableScalarArray(name, items, arrayElementType, ColumnType.Integer64, uuidAsString, EncodeInt32),
        double?[] items => BuildNullableScalarArray(name, items, arrayElementType, ColumnType.Float64, uuidAsString, EncodeFloat64),
        float?[] items => BuildNullableScalarArray(name, items, arrayElementType, ColumnType.Float32, uuidAsString, EncodeFloat32),
        bool?[] items => BuildNullableScalarArray(name, items, arrayElementType, ColumnType.Bool, uuidAsString, EncodeBool),
        Guid?[] items => BuildNullableScalarArray(name, items, arrayElementType, ColumnType.Uuid, uuidAsString, EncodeUuid(uuidAsString)),

        _ => null
    };

    /// <summary>
    /// The element type of an array of <see cref="Guid"/> values declared as object ids: Uuid, since
    /// each element is sent as a Uuid (see <see cref="BuildColumnValue"/>) and the server refuses an array
    /// whose elements do not match its element type.
    /// </summary>
    private static ColumnType GuidSafeElementType(ColumnType declared, bool elementsAreGuids)
        => declared == ColumnType.Id && elementsAreGuids ? ColumnType.Uuid : declared;

    private static bool FirstNonNullIsGuid(List<object?> items)
    {
        foreach (object? item in items)
        {
            if (item is null or DBNull)
                continue;

            return item is Guid;
        }

        return false;
    }

    // Element encoders, held as fields so each is one cached delegate rather than a closure built per
    // array parameter. Each produces what BuildColumnValue produces for a value of its natural type.
    private static readonly Func<long, ColumnValue> EncodeInt64 = static v => new ColumnValue { Type = ColumnType.Integer64, LongValue = v };

    private static readonly Func<int, ColumnValue> EncodeInt32 = static v => new ColumnValue { Type = ColumnType.Integer64, LongValue = v };

    private static readonly Func<double, ColumnValue> EncodeFloat64 = static v => new ColumnValue { Type = ColumnType.Float64, FloatValue = v };

    private static readonly Func<float, ColumnValue> EncodeFloat32 = static v => new ColumnValue { Type = ColumnType.Float32, FloatValue = v };

    private static readonly Func<bool, ColumnValue> EncodeBool = static v => new ColumnValue { Type = ColumnType.Bool, BoolValue = v };

    private static readonly Func<Guid, ColumnValue> UuidWithStringForm = static v => UuidColumnValue(v);

    private static readonly Func<Guid, ColumnValue> UuidWithoutStringForm = static v => UuidColumnValue(v, includeStringForm: false);

    private static Func<Guid, ColumnValue> EncodeUuid(bool uuidAsString) => uuidAsString ? UuidWithStringForm : UuidWithoutStringForm;

    /// <summary>
    /// The typed path for a sequence of a non-nullable element type. Every element carries a value, so
    /// the inferred type is the sequence's own element type — the same answer the general path reaches
    /// from the first item's runtime type. An empty sequence infers nothing, exactly as before.
    /// </summary>
    private static ColumnValue BuildScalarArray<T>(
        string name, ReadOnlySpan<T> items, ColumnType declaredElementType, ColumnType naturalElementType, bool uuidAsString, Func<T, ColumnValue> encode)
        where T : struct
    {
        ColumnType elementType = declaredElementType != ColumnType.Null
            ? GuidSafeElementType(declaredElementType, naturalElementType == ColumnType.Uuid)
            : items.Length > 0 ? naturalElementType : ColumnType.Null;

        List<ColumnValue> elements = new(items.Length);

        // A declared type other than the array's own still converts through the general element builder,
        // so an explicitly typed parameter keeps its conversion and overflow behaviour.
        if (elementType == naturalElementType)
        {
            foreach (T item in items)
                elements.Add(encode(item));
        }
        else
        {
            foreach (T item in items)
                elements.Add(BuildColumnValue(name, elementType, item, ColumnType.Null, uuidAsString));
        }

        return new() { Type = ColumnType.Array, ArrayElementType = elementType, ArrayValues = elements };
    }

    /// <summary>
    /// The typed path for a sequence of a nullable element type. The general path sees each value boxed
    /// as its underlying type, so it infers the underlying type from the first element that has a value,
    /// and it cannot infer anything from an array whose every element is null. This path gives the same
    /// answers, and sends a null element as a null cell.
    /// </summary>
    private static ColumnValue BuildNullableScalarArray<T>(
        string name, ReadOnlySpan<T?> items, ColumnType declaredElementType, ColumnType naturalElementType, bool uuidAsString, Func<T, ColumnValue> encode)
        where T : struct
    {
        bool anyValue = false;

        foreach (T? item in items)
        {
            if (item.HasValue)
            {
                anyValue = true;
                break;
            }
        }

        ColumnType elementType;

        if (declaredElementType != ColumnType.Null)
            elementType = GuidSafeElementType(declaredElementType, anyValue && naturalElementType == ColumnType.Uuid);
        else if (anyValue)
            elementType = naturalElementType;
        else if (items.Length > 0)
            throw new CamusException("CADB0400", $"Cannot infer element type for array parameter '{name}'; set CamusParameter.ArrayElementType explicitly");
        else
            elementType = ColumnType.Null;

        List<ColumnValue> elements = new(items.Length);

        foreach (T? item in items)
        {
            if (item is not { } value)
                elements.Add(new() { Type = ColumnType.Null });
            else if (elementType == naturalElementType)
                elements.Add(encode(value));
            else
                elements.Add(BuildColumnValue(name, elementType, value, ColumnType.Null, uuidAsString));
        }

        return new() { Type = ColumnType.Array, ArrayElementType = elementType, ArrayValues = elements };
    }

    /// <summary>
    /// The typed path for a sequence of <see cref="string"/>, whose elements can be null — so it infers
    /// from the first non-null element and reports an all-null array the same way the general path does.
    /// </summary>
    private static ColumnValue BuildStringArray(string name, ReadOnlySpan<string?> items, ColumnType declaredElementType, bool uuidAsString)
    {
        ColumnType elementType = declaredElementType;

        if (elementType == ColumnType.Null)
        {
            foreach (string? item in items)
            {
                if (item is null)
                    continue;

                elementType = ColumnType.String;
                break;
            }

            if (elementType == ColumnType.Null && items.Length > 0)
                throw new CamusException("CADB0400", $"Cannot infer element type for array parameter '{name}'; set CamusParameter.ArrayElementType explicitly");
        }

        List<ColumnValue> elements = new(items.Length);

        foreach (string? item in items)
        {
            elements.Add(item is null
                ? new() { Type = ColumnType.Null }
                : BuildColumnValue(name, elementType, item, ColumnType.Null, uuidAsString));
        }

        return new() { Type = ColumnType.Array, ArrayElementType = elementType, ArrayValues = elements };
    }

    /// <summary>
    /// The wire form of a <see cref="Guid"/> parameter: always the raw big-endian halves, plus the
    /// canonical string when the destination transport reads one. REST sends the string and the server
    /// re-splits it; the gRPC codec writes the halves straight into the request, so
    /// <paramref name="includeStringForm"/> is false there and no string is formatted.
    /// </summary>
    private static ColumnValue UuidColumnValue(in Guid guid, bool includeStringForm = true)
    {
        Span<byte> bytes = stackalloc byte[16];
        guid.TryWriteBytes(bytes, bigEndian: true, out _);

        return new()
        {
            Type = ColumnType.Uuid,
            StrValue = includeStringForm ? guid.ToString() : null,
            UuidHigh = System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(bytes[..8]),
            LongValue = System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(bytes[8..]),
        };
    }

    private static byte[] ToBytes(string name, object value) => value switch
    {
        byte[] bytes => bytes,
        ReadOnlyMemory<byte> rom => rom.ToArray(),
        Memory<byte> mem => mem.ToArray(),
        ArraySegment<byte> seg => seg.ToArray(),
        IEnumerable<byte> seq => [.. seq],
        _ => throw new CamusException("CADB0400", $"Cannot map bytes parameter '{name}' from {value.GetType().Name}")
    };

    private static DateTime ToDateTimeUtc(string name, object value) => value switch
    {
        DateTime dt => dt.Kind switch
        {
            DateTimeKind.Utc => dt,
            DateTimeKind.Local => dt.ToUniversalTime(),
            _ => DateTime.SpecifyKind(dt, DateTimeKind.Utc)
        },
        DateTimeOffset dto => dto.UtcDateTime,
        DateOnly d => d.ToDateTime(TimeOnly.MinValue, DateTimeKind.Utc),
        string str => DateTime.Parse(str, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal),
        _ => throw new CamusException("CADB0400", $"Cannot map date/datetime parameter '{name}' from {value.GetType().Name}")
    };

    private static ColumnType InferValueColumnType(string name, object value)
    {
        Type type = value.GetType();

        if (type.IsEnum)
            return ColumnType.Integer64;

        if (type == typeof(char))
            return ColumnType.String;

        ColumnType columnType = InferColumnType(type);

        if (columnType != ColumnType.Null)
            return columnType;

        if (value is IEnumerable and not string)
            return ColumnType.Array;

        throw new CamusException("CADB0400", $"Cannot infer the type of parameter '{name}' from {type.Name}; set CamusParameter.ColumnType explicitly");
    }

    /// <summary>
    /// The element type of an array whose elements are <paramref name="type"/>. The server has no
    /// <c>ARRAY(NUMERIC)</c>, so an array of <see cref="decimal"/> keeps its FLOAT64 elements. The server
    /// has no <c>ARRAY(JSONB)</c> either, and an array of documents is a document, so an array of
    /// documents is refused.
    /// </summary>
    internal static ColumnType InferArrayElementType(Type type)
    {
        ColumnType columnType = InferColumnType(type);

        if (columnType == ColumnType.Jsonb)
            throw new CamusException("CADB0400",
                $"CamusDB has no ARRAY(JSONB), so an array of {type.Name} cannot bind. Bind one JSON array document instead.");

        // An interval cannot be an array element on the server, so an array of TimeSpan infers no type.
        // An explicit element type of String binds the interval text of each element.
        if (type == typeof(TimeSpan) || type == typeof(CamusInterval))
            return ColumnType.Null;

        return columnType == ColumnType.Numeric ? ColumnType.Float64 : columnType;
    }

    internal static ColumnType InferColumnType(Type type) => type switch
    {
        _ when type == typeof(string) => ColumnType.String,
        _ when type == typeof(bool) => ColumnType.Bool,
        _ when type == typeof(byte) || type == typeof(sbyte)
            || type == typeof(short) || type == typeof(ushort)
            || type == typeof(int) || type == typeof(uint)
            || type == typeof(long) || type == typeof(ulong) => ColumnType.Integer64,
        _ when type == typeof(float) => ColumnType.Float32,
        _ when type == typeof(double) => ColumnType.Float64,
        _ when type == typeof(decimal) => ColumnType.Numeric,
        _ when type == typeof(DateTime) || type == typeof(DateTimeOffset) => ColumnType.DateTime,
        _ when type == typeof(DateOnly) => ColumnType.Date,
        _ when type == typeof(Guid) => ColumnType.Uuid,
        _ when type == typeof(CamusObjectIdValue) => ColumnType.Id,
        _ when type == typeof(byte[]) => ColumnType.Bytes,
        _ when type == typeof(TimeSpan) || type == typeof(CamusInterval) => ColumnType.String,
        _ when CamusJsonb.IsDocumentType(type) => ColumnType.Jsonb,
        _ => ColumnType.Null
    };

    /// <summary>
    /// Sends the command to CamusDB and builds a <see cref="CamusDBDataReader"/>.
    /// </summary>
    /// <returns>An asynchronous <see cref="Task"/> that produces a <see cref="CamusDBDataReader"/>.</returns>
    public new Task<CamusDataReader> ExecuteReaderAsync() =>
        ExecuteReaderAsync(CommandBehavior.Default, CancellationToken.None);

    /// <summary>
    /// Sends the command to CamusDB and builds a <see cref="CamusDBDataReader"/>.
    /// </summary>
    /// <param name="cancellationToken">An optional token for canceling the call.</param>
    /// <returns>An asynchronous <see cref="Task"/> that produces a <see cref="CamusDBDataReader"/>.</returns>
    public new Task<CamusDataReader> ExecuteReaderAsync(CancellationToken cancellationToken) =>
        ExecuteReaderAsync(CommandBehavior.Default, cancellationToken);

    /// <summary>
    /// Sends the command to CamusDB and builds a <see cref="CamusDBDataReader"/>.
    /// </summary>
    /// <param name="behavior">Options for statement execution and data retrieval.</param>
    /// <returns>An asynchronous <see cref="Task"/> that produces a <see cref="CamusDBDataReader"/>.</returns>
    public new Task<CamusDataReader> ExecuteReaderAsync(CommandBehavior behavior) =>
        ExecuteReaderAsync(behavior, CancellationToken.None);

    /// <summary>
    /// Sends the command to CamusDB and builds a <see cref="CamusDBDataReader"/>.
    /// </summary>
    /// <param name="behavior">Options for statement execution and data retrieval.</param>
    /// <param name="cancellationToken">An optional token for canceling the call.</param>
    /// <returns>An asynchronous <see cref="Task"/> that produces a <see cref="CamusDBDataReader"/>.</returns>
    public new async Task<CamusDataReader> ExecuteReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) =>
        (CamusDataReader)await ExecuteDbDataReaderAsync(behavior, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Like <see cref="ExecuteReaderAsync()"/>, but pulls rows from the server incrementally — over the
    /// streaming (<c>/execute-sql-query-stream</c>) endpoint on REST, and over the server-streaming
    /// <c>ExecuteQuery</c> RPC on gRPC — instead of buffering the whole result set, so a large
    /// <c>SELECT</c> never fully materializes client-side. Rows arrive as the returned reader is
    /// advanced (ideally with <see cref="CamusDataReader.ReadAsync(System.Threading.CancellationToken)"/>);
    /// dispose the reader to release the underlying HTTP response or gRPC call.
    ///
    /// <para>On gRPC, <see cref="DbCommand.CommandTimeout"/> bounds each wait for the next row, not the
    /// whole read, and the statement always runs inline: a prepared handle belongs to the batched
    /// streams, which this call does not use.</para>
    ///
    /// <para>The streaming path forfeits the buffered path's transparent serializable retry: because rows
    /// can reach the client before the autocommit transaction commits, a late conflict is reported while
    /// reading (as a <see cref="CamusException"/>) rather than retried. Use the buffered
    /// <see cref="ExecuteReaderAsync()"/> — or drive an explicit transaction and retry yourself — when you
    /// need that. Streaming applies to queries and to an <c>INSERT</c>, <c>UPSERT</c>, <c>UPDATE</c> or <c>DELETE</c>
    /// with a RETURNING list; any other DML statement falls back to the buffered affected-row reader.</para>
    ///
    /// <para>A statement with a RETURNING list goes to the query endpoint, which streams its rows. The server
    /// sends no row before the commit, so a conflict never surfaces mid-read for it. Use this method for
    /// a RETURNING result that is too large for the buffered reader: on gRPC, the buffered reader
    /// receives all rows in one message and the server refuses a reply over 4 MiB with
    /// <c>CADB0550</c>. The reader reports no <see cref="CamusDataReader.RecordsAffected"/> count on this
    /// path; count the rows instead.</para>
    /// </summary>
    public Task<CamusDataReader> ExecuteStreamReaderAsync() =>
        ExecuteStreamReaderAsync(CancellationToken.None);

    /// <inheritdoc cref="ExecuteStreamReaderAsync()"/>
    public async Task<CamusDataReader> ExecuteStreamReaderAsync(CancellationToken cancellationToken)
    {
        ResetLastStatement();

        bool writeReturning = IsWriteReturning(StatementText);
        if (!writeReturning && IsDmlStatement(StatementText))
            return await ExecuteDmlAsReaderAsync(cancellationToken).ConfigureAwait(false);

        // The rows arrive while the caller reads, so the reader ends this operation: at the last row, at
        // a read failure, or when the caller closes it.
        CamusOperation? operation = StartOperation();
        try
        {
            // A learned route still steers the send — reuse costs nothing here — but the streaming
            // endpoint's trailer carries no routing metadata, so nothing is negotiated or learned.
            // A write with RETURNING reuses the route learned for the write, which is where the rows live.
            (string endpoint, _, _) = await RouteEndpointAsync(
                writeReturning ? CamusRouteOpKind.NonQuery : CamusRouteOpKind.Query, cancellationToken).ConfigureAwait(false);
            operation?.SetEndpoint(endpoint);

            TransportSqlRequest request = new()
            {
                Endpoint = endpoint,
                Database = builder.GetStatementDatabase(),
                Sql = GetRequestTarget(),
                Parameters = GetCommandParameters(builder.GetTransport().Protocol),
                TxnIdPT = transaction?.TxnIdPT,
                TxnIdCounter = transaction?.TxnIdCounter,
                StreamSlot = transaction?.StreamSlot,
                // A read runs in a read-only snapshot with no locking mode, but an autocommit write on the
                // query endpoint begins a writable transaction that honors the same options as a non-query.
                AutocommitOptions = writeReturning && transaction is null ? ResolveAutocommitOptions() : null,
                TimeoutSeconds = CommandTimeout,
                Prepared = await ShouldPrepareAsync(endpoint, cancellationToken).ConfigureAwait(false),
            };

            CamusRowSource source = await builder.GetTransport().ExecuteQueryStreamAsync(request, cancellationToken).ConfigureAwait(false);

            // The streaming endpoint carries no cache metadata (its trailer has no cache fields).
            LastCacheMetadata = null;
            LastRoutingAdvice = null;

            return new CamusDataReader(source, operation: operation);
        }
        catch (Exception ex) when (CamusOperation.Fail(operation, ex))
        {
            throw;
        }
    }

    /// <summary>Starts the telemetry operation for this command's SQL statement, or returns
    /// <see langword="null"/> when nothing listens.</summary>
    private CamusOperation? StartOperation()
        => CamusOperation.IsEnabled
            ? CamusOperation.Start(builder, CamusOperation.OperationName(StatementText), queryText: StatementText)
            : null;

    /// <inheritdoc />
    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) =>
        ExecuteDbDataReaderAsync(behavior, default).GetAwaiter().GetResult();

    /// <inheritdoc />
    protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        ResetLastStatement();

        if (IsDmlStatement(StatementText))
            return await ExecuteDmlAsReaderAsync(cancellationToken).ConfigureAwait(false);

        // The reader is buffered: all rows are here when the call returns, so the operation ends here.
        CamusOperation? operation = StartOperation();
        try
        {
            (string endpoint, CamusStatementRouter? router, long observedRevision) =
                await RouteEndpointAsync(CamusRouteOpKind.Query, cancellationToken).ConfigureAwait(false);
            operation?.SetEndpoint(endpoint);

            TransportSqlRequest request = new()
            {
                Endpoint = endpoint,
                Database = builder.GetStatementDatabase(),
                Sql = GetRequestTarget(),
                Parameters = GetCommandParameters(builder.GetTransport().Protocol),
                TxnIdPT = transaction?.TxnIdPT,
                TxnIdCounter = transaction?.TxnIdCounter,
                StreamSlot = transaction?.StreamSlot,
                TimeoutSeconds = CommandTimeout,
                Prepared = await ShouldPrepareAsync(endpoint, cancellationToken).ConfigureAwait(false),
                RoutingAcceptVersion = router is not null ? CamusRoutingAdvice.AcceptVersion : 0,
            };

            QueryTransportResult result = await builder.GetTransport().ExecuteQueryAsync(request, cancellationToken).ConfigureAwait(false);

            LastCacheMetadata = result.CacheMetadata;
            LastRoutingAdvice = result.Routing;
            router?.Learn(request.Database, request.Sql, CamusRouteOpKind.Query, endpoint, result.Routing, observedRevision);

            operation?.Complete();
            return new CamusDataReader(result.ResultSet, LastCacheMetadata);
        }
        catch (Exception ex) when (CamusOperation.Fail(operation, ex))
        {
            throw;
        }
    }

    /// <summary>
    /// What this command contributes to a <see cref="CamusPipeline"/>: the same statement, parameters
    /// and prepare decision a lone execution would send, without sending it. <paramref name="asReader"/>
    /// selects the reader shape: a <c>SELECT</c> runs as a query, a DML statement as a non-query whose
    /// RETURNING rows (if any) are kept; a count-only execution discards them, as
    /// <see cref="ExecuteNonQueryAsync(CancellationToken)"/> does.
    /// </summary>
    internal async ValueTask<TransportPipelineStatement> BuildPipelineStatementAsync(bool asReader, string endpoint, CancellationToken cancellationToken)
    {
        if (IsDdlStatement(StatementText))
            throw new InvalidOperationException("A DDL statement cannot be pipelined: it does not run inside the transaction.");
        if (RunsInOwnTransaction(StatementText))
            throw new InvalidOperationException("This statement runs in its own transaction and cannot be pipelined.");

        bool dml = IsDmlStatement(StatementText);
        PipelineStatementKind kind = asReader && !dml ? PipelineStatementKind.Query : PipelineStatementKind.NonQuery;

        return new TransportPipelineStatement
        {
            Kind = kind,
            Sql = GetRequestTarget(),
            Parameters = GetCommandParameters(builder.GetTransport().Protocol),
            Prepared = await ShouldPrepareAsync(endpoint, cancellationToken).ConfigureAwait(false),
            DiscardReturningRows = kind == PipelineStatementKind.NonQuery && !asReader,
            RoutingAcceptVersion = builder.Router is not null ? CamusRoutingAdvice.AcceptVersion : 0,
        };
    }

    /// <summary>
    /// The route-table kind this command's reply is learned under when it is pipelined: the kind the
    /// server answers it as, which is also what a lone execution of it would learn — a DML statement
    /// read for its RETURNING rows runs on the non-query path either way.
    /// </summary>
    internal CamusRouteOpKind PipelineRouteKind(bool asReader)
        => asReader && !IsDmlStatement(StatementText) ? CamusRouteOpKind.Query : CamusRouteOpKind.NonQuery;

    /// <summary>
    /// Runs a DML statement on the non-query endpoint and wraps the result in a reader. For a statement
    /// with a RETURNING list, the reader holds the RETURNING rows and reports the written-row count in
    /// <see cref="CamusDataReader.RecordsAffected"/>. For any other statement, the reader has no rows
    /// and reports the affected-row count only. The server decides which shape comes back, so the
    /// driver does not need to parse the statement for it.
    /// </summary>
    private async Task<CamusDataReader> ExecuteDmlAsReaderAsync(CancellationToken cancellationToken)
    {
        NonQueryTransportResult result =
            await ExecuteNonQueryCoreAsync(discardReturningRows: false, cancellationToken).ConfigureAwait(false);

        if (result.Returning is { } returning)
            return new CamusDataReader(CamusRowSource.Buffered(returning, result.AffectedRows)) { Warning = result.Warning };

        return new CamusDataReader(result.AffectedRows) { Warning = result.Warning };
    }

    /// <summary>
    /// Builds and runs the protocol-neutral request for a DML/non-query statement: joins the
    /// explicit <see cref="Transaction"/> when present, otherwise carries the resolved autocommit
    /// concurrency options for the short transaction the server begins for this statement. The
    /// endpoint, negotiation flag and post-success learning follow the same routing rules as the
    /// query path.
    ///
    /// <para><paramref name="discardReturningRows"/> asks the server for the count only. It has no effect
    /// on a statement without RETURNING, so <see cref="ExecuteNonQueryAsync(CancellationToken)"/> sets it
    /// on every statement and does not parse the SQL to find the clause.</para>
    /// </summary>
    private async Task<NonQueryTransportResult> ExecuteNonQueryCoreAsync(bool discardReturningRows, CancellationToken cancellationToken)
    {
        ResetLastStatement();

        CamusOperation? operation = StartOperation();
        try
        {
            (string endpoint, CamusStatementRouter? router, long observedRevision) =
                await RouteEndpointAsync(CamusRouteOpKind.NonQuery, cancellationToken).ConfigureAwait(false);
            operation?.SetEndpoint(endpoint);

            TransportSqlRequest request = new()
            {
                Endpoint = endpoint,
                Database = builder.GetStatementDatabase(),
                Sql = GetRequestTarget(),
                Parameters = GetCommandParameters(builder.GetTransport().Protocol),
                TxnIdPT = transaction?.TxnIdPT,
                TxnIdCounter = transaction?.TxnIdCounter,
                StreamSlot = transaction?.StreamSlot,
                AutocommitOptions = transaction is null ? ResolveAutocommitOptions() : null,
                TimeoutSeconds = CommandTimeout,
                Prepared = await ShouldPrepareAsync(endpoint, cancellationToken).ConfigureAwait(false),
                RoutingAcceptVersion = router is not null ? CamusRoutingAdvice.AcceptVersion : 0,
                DiscardReturningRows = discardReturningRows,
            };

            NonQueryTransportResult result = await builder.GetTransport().ExecuteNonQueryAsync(request, cancellationToken).ConfigureAwait(false);

            LastRoutingAdvice = result.Routing;
            LastWarning = result.Warning;
            LastRecordsAffected = result.AffectedRows;
            router?.Learn(request.Database, request.Sql, CamusRouteOpKind.NonQuery, endpoint, result.Routing, observedRevision);

            operation?.Complete();
            return result;
        }
        catch (Exception ex) when (CamusOperation.Fail(operation, ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Executes the command and returns the number of rows affected.
    /// This method runs syncrhonously
    /// </summary>
    /// <returns></returns>
    public override int ExecuteNonQuery()
    {
        return ExecuteNonQueryAsync(default).GetAwaiter().GetResult();
    }

    /// <inheritdoc />
    /// <remarks>
    /// For an <c>INSERT</c>, <c>UPSERT</c>, <c>UPDATE</c> or <c>DELETE</c> with a RETURNING list, this returns the
    /// written-row count and the server does not send the rows. The server still checks the RETURNING list and the SELECT privilege that it needs. To
    /// read the rows, use <see cref="ExecuteReaderAsync()"/> or <see cref="ExecuteScalarAsync"/>.
    ///
    /// <para>For a DDL statement, this returns the rows the statement wrote: the copied rows of a
    /// <c>CREATE TABLE … AS SELECT</c>, and zero for every other DDL statement.</para>
    /// </remarks>
    public override async Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
    {
        if (IsDdlStatement(StatementText))
            return (await ExecuteDdlCoreAsync(cancellationToken).ConfigureAwait(false)).AffectedRows;

        NonQueryTransportResult result =
            await ExecuteNonQueryCoreAsync(discardReturningRows: true, cancellationToken).ConfigureAwait(false);

        return result.AffectedRows;
    }

    /// <summary>
    /// Executes a DDL command and returns the success status
    /// This method runs syncrhonously
    /// </summary>
    /// <returns></returns>
    public bool ExecuteDDL()
    {
        return ExecuteDDLAsync(default).GetAwaiter().GetResult();
    }

    /// <inheritdoc />
    public Task<bool> ExecuteDDLAsync()
    {
        return ExecuteDDLAsync(default);
    }

    /// <inheritdoc />
    /// <remarks>The rows that the statement wrote are in <see cref="LastRecordsAffected"/>.</remarks>
    public async Task<bool> ExecuteDDLAsync(CancellationToken cancellationToken)
        => (await ExecuteDdlCoreAsync(cancellationToken).ConfigureAwait(false)).Success;

    /// <summary>Runs a DDL statement on the DDL endpoint. <see cref="ExecuteDDLAsync(CancellationToken)"/>
    /// returns its success, and <see cref="ExecuteNonQueryAsync(CancellationToken)"/> its row count.</summary>
    private async Task<DdlTransportResult> ExecuteDdlCoreAsync(CancellationToken cancellationToken)
    {
        ResetLastStatement();

        if (transaction is not null && RunsInOwnTransaction(StatementText))
            throw new CamusException(
                "CADB0538",
                "TRUNCATE runs in its own internal transaction and is refused inside an explicit transaction. " +
                "It commits a replicated schema entry that a ROLLBACK cannot undo. " +
                "Commit or roll back this transaction first, then run TRUNCATE.");

        CamusOperation? operation = StartOperation();
        try
        {
            string ddlEndpoint = await GetEndpointAsync(cancellationToken).ConfigureAwait(false);
            operation?.SetEndpoint(ddlEndpoint);

            TransportSqlRequest request = new()
            {
                Endpoint = ddlEndpoint,
                Database = builder.GetStatementDatabase(),
                Sql = GetRequestTarget(),
                TxnIdPT = transaction?.TxnIdPT,
                TxnIdCounter = transaction?.TxnIdCounter,
                StreamSlot = transaction?.StreamSlot,
                AutocommitOptions = transaction is null ? ResolveAutocommitOptions() : null,
                TimeoutSeconds = CommandTimeout,
            };

            DdlTransportResult result = await builder.GetTransport().ExecuteDdlAsync(request, cancellationToken).ConfigureAwait(false);

            LastWarning = result.Warning;
            LastRecordsAffected = result.AffectedRows;

            operation?.Complete();
            return result;
        }
        catch (Exception ex) when (CamusOperation.Fail(operation, ex))
        {
            throw;
        }
    }

    public override object? ExecuteScalar()
    {
        using DbDataReader reader = ExecuteDbDataReader(CommandBehavior.SingleRow);

        if (!reader.Read() || reader.FieldCount == 0)
            return null;

        return reader.GetValue(0);
    }

    /// <inheritdoc />
    public override async Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
    {
        await using DbDataReader reader = await ExecuteDbDataReaderAsync(CommandBehavior.SingleRow, cancellationToken).ConfigureAwait(false);

        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false) || reader.FieldCount == 0)
            return null;

        return reader.GetValue(0);
    }

    /// <summary>
    /// Registers <see cref="CommandText"/> with the server so this and every later command running the
    /// same SQL sends only a handle and its parameter values.
    ///
    /// <para>Calling this is optional. The driver prepares a statement on its own once it has seen the
    /// same SQL a few times (see <c>MaxAutoPrepare=</c> / <c>AutoPrepareMinUsages=</c>), which is what
    /// makes Entity Framework Core — which never calls <see cref="Prepare"/> — benefit. Call it to skip
    /// the warm-up for a statement you already know is hot.</para>
    ///
    /// <para>Registration is idempotent per (endpoint, database, SQL) and shared across every connection
    /// built from the same connection string, so preparing twice costs nothing. A statement that cannot
    /// be prepared — DDL, database administration, or a server that has no prepared-statement support —
    /// is remembered as such and simply keeps running inline; that is not an error, and this method does
    /// not throw for it.</para>
    /// </summary>
    public override void Prepare() => PrepareAsync().GetAwaiter().GetResult();

    /// <inheritdoc cref="Prepare"/>
    public override async Task PrepareAsync(CancellationToken cancellationToken = default)
    {
        if (!IsPreparableStatement(CommandText))
            return;

        CamusPreparedStatementPolicy policy = builder.PreparedStatements;
        string database = builder.GetStatementDatabase();
        string endpoint = await GetEndpointAsync(cancellationToken).ConfigureAwait(false);

        if (policy.Pin(database, CommandText, out (string Database, string Sql)? evicted) == PrepareDecision.Register)
            await RegisterAsync(policy, endpoint, database, CommandText, cancellationToken).ConfigureAwait(false);

        Release(endpoint, evicted);
    }

    /// <summary>
    /// Whether this execution should name a prepared statement instead of carrying its SQL, registering
    /// it first if this is the execution that tips it over the threshold.
    ///
    /// <para>Registration is awaited rather than started in the background because the whole point is
    /// that <em>this</em> execution and the ones after it are cheap; firing it off and running inline
    /// anyway would leave a busy statement racing its own warm-up. It costs one extra round trip, once
    /// per statement per endpoint.</para>
    ///
    /// <para>The caller passes the endpoint it has already resolved rather than letting this resolve its
    /// own. A REST handle is node-local and <see cref="GetEndpoint"/> rotates through the pool, so
    /// registering against a freshly drawn endpoint would routinely prepare on one node and execute on
    /// another — correct, because the transport re-prepares on the node it lands on, but a wasted round
    /// trip every single time.</para>
    /// </summary>
    private async ValueTask<bool> ShouldPrepareAsync(string endpoint, CancellationToken cancellationToken)
    {
        if (CommandType != CommandType.Text || !IsPreparableStatement(CommandText))
            return false;

        CamusPreparedStatementPolicy policy = builder.PreparedStatements;

        if (policy.IsDisabled)
            return false;

        string database = builder.GetStatementDatabase();

        PrepareDecision decision = policy.Decide(database, CommandText, out (string Database, string Sql)? evicted);

        Release(endpoint, evicted);

        bool prepared = decision switch
        {
            PrepareDecision.Yes => true,
            PrepareDecision.Register => await RegisterAsync(policy, endpoint, database, CommandText, cancellationToken).ConfigureAwait(false),
            _ => false,
        };

        CamusMetrics.RecordLookup(database, decision switch
        {
            PrepareDecision.Yes => CamusMetrics.LookupResult.Hit,
            PrepareDecision.Register when prepared => CamusMetrics.LookupResult.Registered,
            _ => CamusMetrics.LookupResult.Miss,
        });

        return prepared;
    }

    /// <summary>
    /// Registers a statement and records the outcome, returning whether it may now be executed prepared.
    ///
    /// <para>A registration failure is never surfaced: preparing is an optimization, and the statement
    /// runs inline exactly as it would have if the driver had not tried. What the failure <em>does</em>
    /// decide is whether to try again — a refusal specific to this statement (not preparable, a full
    /// server-side cap) stops asking for that statement, while anything that suggests the node has no
    /// prepared-statement support at all stops asking for every statement, because one round trip per
    /// distinct SQL to relearn that is worse than not trying.</para>
    /// </summary>
    private async ValueTask<bool> RegisterAsync(
        CamusPreparedStatementPolicy policy, string endpoint, string database, string sql, CancellationToken cancellationToken)
    {
        try
        {
            await builder.GetTransport()
                .PrepareAsync(endpoint, database, sql, CommandTimeout, cancellationToken)
                .ConfigureAwait(false);

            policy.MarkPrepared(database, sql);
            CamusMetrics.RecordRegistration(database, CamusMetrics.RegistrationResult.Success);
            return true;
        }
        catch (OperationCanceledException)
        {
            // The caller's cancellation, not a verdict on the statement — but the entry must not be left
            // mid-registration, or it would never be reconsidered.
            policy.Forget(database, sql);
            throw;
        }
        catch (Exception ex)
        {
            // Deliberately broad. Whatever went wrong, the statement is about to run inline and report
            // any real problem itself; the only decision left here is whether asking again is worth a
            // round trip, and for this statement it is not.
            policy.MarkRefused(database, sql);

            bool unsupported = ex is CamusException camus && IsUnsupported(camus);
            if (unsupported)
                policy.Disable();

            CamusMetrics.RecordRegistration(
                database,
                unsupported ? CamusMetrics.RegistrationResult.Unsupported : CamusMetrics.RegistrationResult.Refused,
                (ex as CamusException)?.Code ?? ex.GetType().FullName);

            return false;
        }
    }

    /// <summary>
    /// True when the failure says the node does not implement prepared statements at all, rather than
    /// declining this particular statement — a route that does not exist over REST, or an RPC the server
    /// does not implement over gRPC. Both surface under the generic transport code, because a server old
    /// enough not to have the feature is also too old to have a specific code for refusing it; a server
    /// that does have it declines individual statements with a <c>CADB05xx</c> code instead.
    ///
    /// <para>A heuristic, and only ever used to answer "is asking again worth a round trip?". Reading it
    /// wrong costs at most one wasted registration attempt per statement, never a failed statement.</para>
    /// </summary>
    private static bool IsUnsupported(CamusException ex)
        => ex.Code == "CADB0000"
            && (ex.Message.Contains("404", StringComparison.Ordinal)
                || ex.Message.Contains("Unimplemented", StringComparison.OrdinalIgnoreCase));

    /// <summary>Releases a statement the policy evicted, so the server stops holding a handle this client
    /// has stopped using. Best-effort and off the caller's path: it is bookkeeping, not part of the
    /// statement being run. Takes the endpoint the caller already resolved rather than drawing a new one,
    /// which would rotate the endpoint pool as a side effect of housekeeping.</summary>
    private void Release(string endpoint, (string Database, string Sql)? evicted)
    {
        if (evicted is not { } statement)
            return;

        CamusMetrics.RecordEviction(statement.Database);

        ICamusTransport transport = builder.GetTransport();

        _ = Task.Run(async () =>
        {
            try
            {
                await transport.ClosePreparedAsync(endpoint, statement.Database, statement.Sql, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch
            {
                // The handle expires on its own; failing to close it early is not worth reporting.
            }
        });
    }

    /// <summary>
    /// The statements the server accepts a registration for: the repeatable data statements, whose whole
    /// point is running many times with different values. Schema and administration statements are
    /// one-shot and are excluded on the server too, so this list mirrors that rather than guessing.
    ///
    /// <para>A statement that starts with a parenthesis is a query: a set operation whose first operand
    /// has its own ORDER BY or LIMIT, as in <c>(SELECT …) UNION SELECT …</c>.</para>
    ///
    /// <para>A leading <c>WITH</c> clause is skipped before the match (see <see cref="StartsWithAny"/>). The
    /// server writes the clause out at parse time, so the prepared statement is the one after it.</para>
    /// </summary>
    private static readonly string[] PreparablePrefixes =
    [
        "SELECT",
        "(",
        "INSERT",
        "UPSERT",
        "UPDATE",
        "DELETE",
        "SHOW",
    ];

    private static bool IsPreparableStatement(string sql) => StartsWithAny(sql, PreparablePrefixes);

    protected override DbParameter CreateDbParameter()
    {
        return new CamusParameter();
    }
}
