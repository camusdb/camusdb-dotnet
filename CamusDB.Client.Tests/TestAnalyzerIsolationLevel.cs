/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Immutable;
using CamusDB.Analyzers;
using Microsoft.CodeAnalysis;

namespace CamusDB.Client.Tests;

/// <summary>CAMUS005: isolation levels that CamusConnection refuses. Needs no server.</summary>
public class TestAnalyzerIsolationLevel
{
    private static Task<ImmutableArray<Diagnostic>> Verify(string markup, params string[] additionalSources)
        => AnalyzerVerifier.VerifyAsync(new UnsupportedIsolationLevelAnalyzer(), markup, null, additionalSources);

    [Fact]
    public async Task ReportsRepeatableReadOnCamusConnection()
    {
        ImmutableArray<Diagnostic> diagnostics = await Verify("""
            class C
            {
                void Run(CamusConnection connection) => connection.BeginTransaction([|IsolationLevel.RepeatableRead|]);
            }
            """);

        Assert.Contains("'RepeatableRead'", diagnostics.Single().GetMessage());
        Assert.Equal(DiagnosticSeverity.Error, diagnostics.Single().Severity);
    }

    [Fact]
    public Task ReportsAsyncBeginOnCamusConnection() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection) => await connection.BeginTransactionAsync([|IsolationLevel.ReadUncommitted|]);
        }
        """);

    [Fact]
    public Task IgnoresSupportedLevels() => Verify("""
        class C
        {
            void Run(CamusConnection connection)
            {
                connection.BeginTransaction(IsolationLevel.Serializable);
                connection.BeginTransaction(IsolationLevel.ReadCommitted);
                connection.BeginTransaction(IsolationLevel.Snapshot);
                connection.BeginTransaction(IsolationLevel.Unspecified);
                connection.BeginTransaction();
            }
        }
        """);

    [Fact]
    public Task IgnoresLevelThatIsNotConstant() => Verify("""
        class C
        {
            void Run(CamusConnection connection, IsolationLevel level) => connection.BeginTransaction(level);
        }
        """);

    [Fact]
    public async Task ReportsLevelOutsideTheEnum()
    {
        ImmutableArray<Diagnostic> diagnostics = await Verify("""
            class C
            {
                void Run(CamusConnection connection) => connection.BeginTransaction([|(IsolationLevel)12345|]);
            }
            """);

        Assert.Contains("'12345'", diagnostics.Single().GetMessage());
    }

    private const string AbstractReceivers = """
        class C
        {
            void Run(DbConnection connection) => connection.BeginTransaction(MARK1IsolationLevel.RepeatableReadMARK2);
            void Run(IDbConnection connection) => connection.BeginTransaction(MARK1IsolationLevel.ChaosMARK2);
        }
        """;

    [Fact]
    public Task ReportsAbstractReceiverWhenCamusIsTheOnlyProvider()
        => Verify(AbstractReceivers.Replace("MARK1", "[|").Replace("MARK2", "|]"));

    [Fact]
    public Task IgnoresAbstractReceiverWithAnotherProvider()
        => Verify(AbstractReceivers.Replace("MARK1", "").Replace("MARK2", ""), AnalyzerVerifier.OtherProvider);

    [Fact]
    public Task IgnoresOtherProviderConnection() => Verify("""
        class C
        {
            void Run(Npgsql.NpgsqlConnection connection) => connection.BeginTransaction(IsolationLevel.RepeatableRead);
        }
        """, AnalyzerVerifier.OtherProvider);

    private const string EntityFramework = """
        class Shop : DbContext { }

        class C
        {
            void Begin(Shop db) => db.Database.BeginTransaction(MARK1IsolationLevel.RepeatableReadMARK2);

            void Strategy(Shop db)
            {
                IExecutionStrategy strategy = db.Database.CreateExecutionStrategy();
                strategy.ExecuteInTransaction(() => { db.SaveChanges(); }, () => true, MARK1IsolationLevel.ReadUncommittedMARK2);
            }
        }
        """;

    [Fact]
    public Task ReportsEntityFrameworkWhenCamusIsTheOnlyProvider()
        => Verify(EntityFramework.Replace("MARK1", "[|").Replace("MARK2", "|]"));

    [Fact]
    public Task IgnoresEntityFrameworkWithAnotherProvider()
        => Verify(EntityFramework.Replace("MARK1", "").Replace("MARK2", ""), AnalyzerVerifier.OtherProvider);
}
