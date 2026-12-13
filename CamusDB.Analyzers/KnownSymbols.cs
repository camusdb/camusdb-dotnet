/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace CamusDB.Analyzers;

/// <summary>
/// The types the rules look for, resolved one time for each compilation. A type that the compilation
/// does not reference is <see langword="null"/>, and the checks that need it do nothing.
/// </summary>
internal sealed class KnownSymbols
{
    /// <summary>
    /// The <c>.editorconfig</c> key that states whether CamusDB is the only provider of the project:
    /// <c>true</c> or <c>false</c>. When it is set, it replaces the detection by referenced types.
    /// </summary>
    public const string OnlyProviderOptionKey = "camusdb.only_provider";

    // The connection types of other ADO.NET providers. When a compilation references none of them, a
    // DbConnection, an IDbConnection or an EF Core DatabaseFacade can only be a CamusDB connection. A type
    // that a package brings only as a transitive dependency counts too: the reference, not the use, decides.
    private static readonly string[] OtherProviderConnections =
    [
        "Npgsql.NpgsqlConnection",
        "Microsoft.Data.SqlClient.SqlConnection",
        "System.Data.SqlClient.SqlConnection",
        "Microsoft.Data.Sqlite.SqliteConnection",
        "System.Data.SQLite.SQLiteConnection",
        "MySqlConnector.MySqlConnection",
        "MySql.Data.MySqlClient.MySqlConnection",
        "Oracle.ManagedDataAccess.Client.OracleConnection",
        "FirebirdSql.Data.FirebirdClient.FbConnection",
        "DuckDB.NET.Data.DuckDBConnection",
        "System.Data.Odbc.OdbcConnection",
        "System.Data.OleDb.OleDbConnection",
        "IBM.Data.Db2.DB2Connection",
        "Snowflake.Data.Client.SnowflakeDbConnection",
        "ClickHouse.Client.ADO.ClickHouseConnection",
        "Google.Cloud.Spanner.Data.SpannerConnection",
        "Teradata.Client.Provider.TdConnection",
    ];

    private KnownSymbols(Compilation compilation)
    {
        CamusConnection = compilation.GetTypeByMetadataName("CamusDB.Client.CamusConnection");
        CamusTransaction = compilation.GetTypeByMetadataName("CamusDB.Client.CamusTransaction");
        CamusPipeline = compilation.GetTypeByMetadataName("CamusDB.Client.CamusPipeline");
        CamusException = compilation.GetTypeByMetadataName("CamusDB.Client.CamusException");
        SerializableRetryHelper = compilation.GetTypeByMetadataName("CamusDB.Client.SerializableRetryHelper");

        DbConnection = compilation.GetTypeByMetadataName("System.Data.Common.DbConnection");
        DbCommand = compilation.GetTypeByMetadataName("System.Data.Common.DbCommand");
        DbBatch = compilation.GetTypeByMetadataName("System.Data.Common.DbBatch");
        DbTransaction = compilation.GetTypeByMetadataName("System.Data.Common.DbTransaction");
        DbDataReader = compilation.GetTypeByMetadataName("System.Data.Common.DbDataReader");
        IDbConnection = compilation.GetTypeByMetadataName("System.Data.IDbConnection");
        IDbCommand = compilation.GetTypeByMetadataName("System.Data.IDbCommand");
        IDbTransaction = compilation.GetTypeByMetadataName("System.Data.IDbTransaction");
        IDataReader = compilation.GetTypeByMetadataName("System.Data.IDataReader");
        IsolationLevel = compilation.GetTypeByMetadataName("System.Data.IsolationLevel");

        TransactionScope = compilation.GetTypeByMetadataName("System.Transactions.TransactionScope");
        TransactionScopeOption = compilation.GetTypeByMetadataName("System.Transactions.TransactionScopeOption");

        Queryable = compilation.GetTypeByMetadataName("System.Linq.Queryable");
        Enumerable = compilation.GetTypeByMetadataName("System.Linq.Enumerable");
        IQueryable = compilation.GetTypeByMetadataName("System.Linq.IQueryable");

        DbContext = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.DbContext");
        DbSet = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.DbSet`1");
        DbUpdateException = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.DbUpdateException");
        DatabaseFacade = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.Infrastructure.DatabaseFacade");
        RelationalDatabaseFacadeExtensions = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.RelationalDatabaseFacadeExtensions");
        IDbContextTransaction = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.Storage.IDbContextTransaction");
        IExecutionStrategy = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.Storage.IExecutionStrategy");
        ExecutionStrategyExtensions = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.ExecutionStrategyExtensions");
        RelationalExecutionStrategyExtensions = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.Storage.RelationalExecutionStrategyExtensions");
        EntityFrameworkQueryableExtensions = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.EntityFrameworkQueryableExtensions");
        RelationalQueryableExtensions = compilation.GetTypeByMetadataName("Microsoft.EntityFrameworkCore.RelationalQueryableExtensions");

        DapperSqlMapper = compilation.GetTypeByMetadataName("Dapper.SqlMapper");

        bool otherProvider = false;
        foreach (string name in OtherProviderConnections)
        {
            if (compilation.GetTypeByMetadataName(name) is not null)
            {
                otherProvider = true;
                break;
            }
        }

        detectedOnlyProvider = CamusConnection is not null && !otherProvider;
    }

    // The six analyzers of a build share one table for each compilation.
    private static readonly ConditionalWeakTable<Compilation, KnownSymbols> Cache = new();

    public static KnownSymbols Create(Compilation compilation) => Cache.GetValue(compilation, static c => new KnownSymbols(c));

    /// <summary>The compilation references CamusDB.Client. Every rule needs it.</summary>
    public bool HasCamus => CamusConnection is not null;

    // The compilation references CamusDB.Client and no other ADO.NET provider that the analyzers know.
    private readonly bool detectedOnlyProvider;

    /// <summary>
    /// CamusDB is the only provider of the code that <paramref name="options"/> applies to: a <c>DbConnection</c>,
    /// an <c>IDbConnection</c> or an EF Core <c>DbContext</c> can only be a CamusDB one. The value of
    /// <see cref="OnlyProviderOptionKey"/> decides when it is <c>true</c> or <c>false</c>. Otherwise the
    /// compilation decides: it references CamusDB.Client and no other ADO.NET provider that the analyzers know.
    /// </summary>
    public bool CamusIsOnlyProvider(AnalyzerConfigOptions options)
    {
        if (options.TryGetValue(OnlyProviderOptionKey, out string? value) && bool.TryParse(value.Trim(), out bool configured))
            return configured;

        return detectedOnlyProvider;
    }

    /// <summary><see cref="CamusIsOnlyProvider(AnalyzerConfigOptions)"/> for the file <paramref name="tree"/>.</summary>
    public bool CamusIsOnlyProvider(AnalyzerOptions options, SyntaxTree tree)
        => CamusIsOnlyProvider(options.AnalyzerConfigOptionsProvider.GetOptions(tree));

    public INamedTypeSymbol? CamusConnection { get; }
    public INamedTypeSymbol? CamusTransaction { get; }
    public INamedTypeSymbol? CamusPipeline { get; }
    public INamedTypeSymbol? CamusException { get; }
    public INamedTypeSymbol? SerializableRetryHelper { get; }

    public INamedTypeSymbol? DbConnection { get; }
    public INamedTypeSymbol? DbCommand { get; }
    public INamedTypeSymbol? DbBatch { get; }
    public INamedTypeSymbol? DbTransaction { get; }
    public INamedTypeSymbol? DbDataReader { get; }
    public INamedTypeSymbol? IDbConnection { get; }
    public INamedTypeSymbol? IDbCommand { get; }
    public INamedTypeSymbol? IDbTransaction { get; }
    public INamedTypeSymbol? IDataReader { get; }
    public INamedTypeSymbol? IsolationLevel { get; }

    public INamedTypeSymbol? TransactionScope { get; }
    public INamedTypeSymbol? TransactionScopeOption { get; }

    public INamedTypeSymbol? Queryable { get; }
    public INamedTypeSymbol? Enumerable { get; }
    public INamedTypeSymbol? IQueryable { get; }

    public INamedTypeSymbol? DbContext { get; }
    public INamedTypeSymbol? DbSet { get; }
    public INamedTypeSymbol? DbUpdateException { get; }
    public INamedTypeSymbol? DatabaseFacade { get; }
    public INamedTypeSymbol? RelationalDatabaseFacadeExtensions { get; }
    public INamedTypeSymbol? IDbContextTransaction { get; }
    public INamedTypeSymbol? IExecutionStrategy { get; }
    public INamedTypeSymbol? ExecutionStrategyExtensions { get; }
    public INamedTypeSymbol? RelationalExecutionStrategyExtensions { get; }
    public INamedTypeSymbol? EntityFrameworkQueryableExtensions { get; }
    public INamedTypeSymbol? RelationalQueryableExtensions { get; }

    public INamedTypeSymbol? DapperSqlMapper { get; }

    /// <summary>A transaction of ADO.NET or EF Core: <c>DbTransaction</c>, <c>IDbTransaction</c> or <c>IDbContextTransaction</c>.</summary>
    public bool IsTransactionType(ITypeSymbol? type)
        => type.IsOrInherits(DbTransaction) || type.IsOrInherits(IDbTransaction) || type.IsOrInherits(IDbContextTransaction);
}
