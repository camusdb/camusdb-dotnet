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

/// <summary>CAMUS014: catch clauses that hide a database failure in a transaction. Needs no server.</summary>
public class TestAnalyzerSwallowedException
{
    private static Task<ImmutableArray<Diagnostic>> Verify(string markup, IReadOnlyDictionary<string, string>? options = null)
        => AnalyzerVerifier.VerifyAsync(new SwallowedTransactionExceptionAnalyzer(), markup, options);

    // A retried delegate whose try block runs a statement and commits; HANDLER is the catch clause.
    private const string Retried = """
        class C
        {
            async Task Run(CamusConnection connection)
            {
                await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
                {
                    await using CamusTransaction tx = await connection.BeginTransactionAsync(ct);
                    Exception error = null;
                    try
                    {
                        await using CamusCommand command = connection.CreateCamusCommand("UPDATE robots SET price = 1");
                        command.Transaction = tx;
                        await command.ExecuteNonQueryAsync(ct);
                        await tx.CommitAsync(ct);
                    }
                    HANDLER
                    if (error is not null)
                        throw error;
                });
            }
        }
        """;

    [Fact]
    public async Task ReportsCatchWithoutRethrowInRetriedDelegate()
    {
        ImmutableArray<Diagnostic> diagnostics = await Verify(Retried.Replace(
            "HANDLER", "[|catch (Exception ex)|] { Console.WriteLine(ex.Message); }"));

        Assert.Contains("the delegate does not run again", diagnostics.Single().GetMessage());
    }

    [Fact]
    public Task ReportsCatchThatRollsBackAndReturnsInRetriedDelegate() => Verify(Retried.Replace(
        "HANDLER", "[|catch (CamusException)|] { await tx.RollbackAsync(ct); return; }"));

    [Fact]
    public Task IgnoresCatchThatRethrows() => Verify(Retried.Replace(
        "HANDLER", "catch { await tx.RollbackAsync(ct); throw; }"));

    [Fact]
    public Task IgnoresCatchWithFilter() => Verify(Retried.Replace(
        "HANDLER", "catch (CamusException ex) when (ex.Code == \"CADB0010\") { }"));

    [Fact]
    public Task IgnoresCatchThatKeepsTheException() => Verify(Retried.Replace(
        "HANDLER", "catch (Exception ex) { error = ex; }"));

    [Fact]
    public Task IgnoresCatchOfUnrelatedException() => Verify(Retried.Replace(
        "HANDLER", "catch (FormatException) { }"));

    [Fact]
    public Task ReportsDbUpdateExceptionInExecutionStrategy() => Verify("""
        class Shop : DbContext { }

        class C
        {
            async Task Run(Shop db)
            {
                IExecutionStrategy strategy = db.Database.CreateExecutionStrategy();
                await strategy.ExecuteAsync(async () =>
                {
                    try
                    {
                        await db.SaveChangesAsync();
                    }
                    [|catch (DbUpdateException)|]
                    {
                    }
                });
            }
        }
        """);

    // A transaction outside any retry: the try block runs one statement; HANDLER is the catch clause.
    private const string BeforeCommit = """
        class C
        {
            async Task Run(CamusConnection connection, int[] ids)
            {
                await using CamusTransaction tx = await connection.BeginTransactionAsync();
                await using CamusCommand command = connection.CreateCamusCommand("UPDATE robots SET price = 1");
                command.Transaction = tx;
                bool failed = false;
                foreach (int id in ids)
                {
                    try
                    {
                        await command.ExecuteNonQueryAsync();
                    }
                    HANDLER
                }
                if (!failed)
                    await tx.CommitAsync();
            }
        }
        """;

    [Fact]
    public async Task ReportsCatchBeforeCommit()
    {
        ImmutableArray<Diagnostic> diagnostics = await Verify(BeforeCommit.Replace(
            "HANDLER", "[|catch (CamusException)|] { }"));

        Assert.Contains("commits only part of the work", diagnostics.Single().GetMessage());
    }

    [Fact]
    public Task ReportsCatchThatContinuesTheLoop() => Verify(BeforeCommit.Replace(
        "HANDLER", "[|catch|] { Console.WriteLine(\"skipped\"); continue; }"));

    [Fact]
    public Task IgnoresCatchThatRollsBack() => Verify(BeforeCommit.Replace(
        "HANDLER", "catch (Exception) { await tx.RollbackAsync(); }"));

    [Fact]
    public Task IgnoresCatchThatReturns() => Verify(BeforeCommit.Replace(
        "HANDLER", "catch (Exception) { Console.WriteLine(\"failed\"); return; }"));

    [Fact]
    public Task IgnoresCatchThatRecordsTheFailure() => Verify(BeforeCommit.Replace(
        "HANDLER", "catch (Exception) { failed = true; }"));

    [Fact]
    public Task IgnoresCatchWithoutLaterCommit() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                await using CamusCommand command = connection.CreateCamusCommand("UPDATE robots SET price = 1");
                try
                {
                    await command.ExecuteNonQueryAsync();
                }
                catch (Exception)
                {
                }
            }
        }
        """);

    [Fact]
    public Task IgnoresTryWithoutDatabaseOperation() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, string text)
            {
                await using CamusTransaction tx = await connection.BeginTransactionAsync();
                try
                {
                    int.Parse(text);
                }
                catch (Exception)
                {
                }
                await tx.CommitAsync();
            }
        }
        """);

    // A unit-of-work wrapper of the project: the delegate parameter is `work`, not `operation`. RECEIVER is
    // the type of `transactions`, HANDLER the catch clause around SaveChangesAsync.
    private const string UnitOfWork = """
        class Order { public int Id { get; set; } }
        class Shop : DbContext { public DbSet<Order> Orders { get; set; } }

        namespace Contoso
        {
            sealed class Tx
            {
                public Shop Db { get; set; }
            }

            interface ITransactions
            {
                Task ExecuteAsync(Func<Tx, Task> work, CancellationToken cancellationToken = default);
            }

            sealed class TransactionsManager : ITransactions
            {
                public Task ExecuteAsync(Func<Tx, Task> work, CancellationToken cancellationToken = default) => work(new Tx());
            }
        }

        class C
        {
            async Task Run(RECEIVER transactions)
            {
                await transactions.ExecuteAsync(async tx =>
                {
                    tx.Db.Orders.Add(new Order());
                    try
                    {
                        await tx.Db.SaveChangesAsync();
                    }
                    HANDLER
                });
            }
        }
        """;

    private static string UnitOfWorkCall(string receiver, string handler)
        => UnitOfWork.Replace("RECEIVER", receiver).Replace("HANDLER", handler);

    [Fact]
    public Task IgnoresCatchInUnconfiguredWrapper()
        => Verify(UnitOfWorkCall("Contoso.ITransactions", "catch (DbUpdateException) { }"));

    [Fact]
    public async Task ReportsCatchInConfiguredRetryApi()
    {
        ImmutableArray<Diagnostic> diagnostics = await Verify(
            UnitOfWorkCall("Contoso.ITransactions", "[|catch (DbUpdateException)|] { }"),
            new Dictionary<string, string> { ["camusdb.retry_apis"] = "M:Contoso.ITransactions.ExecuteAsync" });

        Assert.Contains("the delegate does not run again", diagnostics.Single().GetMessage());
    }

    [Fact]
    public Task ReportsCatchInCommitAfterDelegateApiThroughImplementation() => Verify(
        UnitOfWorkCall("Contoso.TransactionsManager", "[|catch (DbUpdateException)|] { }"),
        new Dictionary<string, string> { ["camusdb.retry_apis_commit_after_delegate"] = "M:Contoso.ITransactions.ExecuteAsync" });

    [Fact]
    public Task IgnoresCatchInConfiguredRetryApiThatRethrows() => Verify(
        UnitOfWorkCall("Contoso.ITransactions", "catch (DbUpdateException) { throw; }"),
        new Dictionary<string, string> { ["camusdb.retry_apis"] = "M:Contoso.ITransactions.ExecuteAsync" });

    [Fact]
    public Task IgnoresConfiguredNameThatDoesNotResolve() => Verify(
        UnitOfWorkCall("Contoso.ITransactions", "catch (DbUpdateException) { }"),
        new Dictionary<string, string> { ["camusdb.retry_apis"] = "M:Contoso.Missing.ExecuteAsync" });
}
