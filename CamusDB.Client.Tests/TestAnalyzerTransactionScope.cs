/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Analyzers;

namespace CamusDB.Client.Tests;

/// <summary>CAMUS015: CamusDB commands in a TransactionScope. Needs no server.</summary>
public class TestAnalyzerTransactionScope
{
    private static Task Verify(string markup, params string[] additionalSources)
        => AnalyzerVerifier.VerifyAsync(new TransactionScopeAnalyzer(), markup, null, additionalSources);

    private static Task VerifyOnlyProvider(string onlyProvider, string markup, params string[] additionalSources)
        => AnalyzerVerifier.VerifyAsync(
            new TransactionScopeAnalyzer(),
            markup,
            new Dictionary<string, string> { ["camusdb.only_provider"] = onlyProvider },
            additionalSources);

    private static string Marked(string source) => source.Replace("MARK1", "[|").Replace("MARK2", "|]");

    private static string Unmarked(string source) => source.Replace("MARK1", "").Replace("MARK2", "");

    [Fact]
    public Task ReportsUsingStatementScope() => Verify("""
        class C
        {
            void Run(CamusConnection connection)
            {
                using (var scope = [|new System.Transactions.TransactionScope()|])
                {
                    using CamusCommand command = connection.CreateCamusCommand("INSERT INTO robots (name) VALUES ('T-800')");
                    command.ExecuteNonQuery();
                    scope.Complete();
                }
            }
        }
        """);

    [Fact]
    public Task ReportsUsingDeclarationScope() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                using var scope = [|new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled)|];
                await using CamusCommand command = connection.CreateCamusCommand("INSERT INTO robots (name) VALUES ('T-800')");
                await command.ExecuteNonQueryAsync();
                scope.Complete();
            }
        }
        """);

    [Fact]
    public Task IgnoresSuppressedScope() => Verify("""
        class C
        {
            void Run(CamusConnection connection)
            {
                using var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeOption.Suppress);
                using CamusCommand command = connection.CreateCamusCommand("INSERT INTO robots (name) VALUES ('T-800')");
                command.ExecuteNonQuery();
            }
        }
        """);

    [Fact]
    public Task IgnoresScopeWithoutDatabaseOperation() => Verify("""
        class C
        {
            void Run(CamusConnection connection)
            {
                using var scope = new System.Transactions.TransactionScope();
                Console.WriteLine(connection.State);
                scope.Complete();
            }
        }
        """);

    [Fact]
    public Task IgnoresDatabaseOperationBeforeScope() => Verify("""
        class C
        {
            void Run(CamusConnection connection)
            {
                using CamusCommand command = connection.CreateCamusCommand("INSERT INTO robots (name) VALUES ('T-800')");
                command.ExecuteNonQuery();
                using var scope = new System.Transactions.TransactionScope();
                scope.Complete();
            }
        }
        """);

    private const string EntityFramework = """
        class Shop : DbContext { }

        class C
        {
            async Task Run(Shop db)
            {
                using (var scope = MARK1new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled)MARK2)
                {
                    await db.SaveChangesAsync();
                    scope.Complete();
                }
            }
        }
        """;

    [Fact]
    public Task ReportsEntityFrameworkWhenCamusIsTheOnlyProvider()
        => Verify(EntityFramework.Replace("MARK1", "[|").Replace("MARK2", "|]"));

    [Fact]
    public Task IgnoresEntityFrameworkWithAnotherProvider()
        => Verify(EntityFramework.Replace("MARK1", "").Replace("MARK2", ""), AnalyzerVerifier.OtherProvider);

    [Fact]
    public Task ReportsCamusCommandWithAnotherProvider() => Verify("""
        class C
        {
            void Run(CamusConnection connection)
            {
                using var scope = [|new System.Transactions.TransactionScope()|];
                using CamusCommand command = connection.CreateCamusCommand("INSERT INTO robots (name) VALUES ('T-800')");
                command.ExecuteNonQuery();
                scope.Complete();
            }
        }
        """, AnalyzerVerifier.OtherProvider);

    [Fact]
    public Task ReportsDapperWhenCamusIsTheOnlyProvider() => Verify("""
        using Dapper;

        class C
        {
            void Run(IDbConnection connection)
            {
                using var scope = [|new System.Transactions.TransactionScope()|];
                connection.Execute("INSERT INTO robots (name) VALUES ('T-800')");
                scope.Complete();
            }
        }
        """);

    // camusdb.only_provider. SQLite is referenced but not used, as when a package brings it transitively.

    private const string Dapper = """
        using Dapper;

        class C
        {
            void Run(IDbConnection connection)
            {
                using var scope = MARK1new System.Transactions.TransactionScope()MARK2;
                connection.Execute("INSERT INTO robots (name) VALUES ('T-800')");
                scope.Complete();
            }
        }
        """;

    [Fact]
    public Task IgnoresEntityFrameworkWithUnusedSqliteReference()
        => Verify(Unmarked(EntityFramework), AnalyzerVerifier.Sqlite);

    [Fact]
    public Task ReportsEntityFrameworkWhenOnlyProviderIsTrue()
        => VerifyOnlyProvider("true", Marked(EntityFramework), AnalyzerVerifier.Sqlite);

    [Fact]
    public Task ReportsDapperWhenOnlyProviderIsTrue()
        => VerifyOnlyProvider("true", Marked(Dapper), AnalyzerVerifier.Sqlite);

    [Fact]
    public Task IgnoresEntityFrameworkWhenOnlyProviderIsFalse()
        => VerifyOnlyProvider("false", Unmarked(EntityFramework));

    [Fact]
    public Task IgnoresDapperWhenOnlyProviderIsFalse()
        => VerifyOnlyProvider("false", Unmarked(Dapper));

    [Fact]
    public Task ReportsCamusCommandWhenOnlyProviderIsFalse() => VerifyOnlyProvider("false", """
        class C
        {
            void Run(CamusConnection connection)
            {
                using var scope = [|new System.Transactions.TransactionScope()|];
                using CamusCommand command = connection.CreateCamusCommand("INSERT INTO robots (name) VALUES ('T-800')");
                command.ExecuteNonQuery();
                scope.Complete();
            }
        }
        """);

    [Fact]
    public Task IgnoresEntityFrameworkWithClickHouseReference()
        => Verify(Unmarked(EntityFramework), AnalyzerVerifier.ClickHouse);
}
