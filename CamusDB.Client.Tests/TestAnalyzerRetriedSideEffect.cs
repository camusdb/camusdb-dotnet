/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Analyzers;

namespace CamusDB.Client.Tests;

/// <summary>CAMUS004: side effects in a delegate that a retry API runs again. Needs no server.</summary>
public class TestAnalyzerRetriedSideEffect
{
    private static Task Verify(string markup, IReadOnlyDictionary<string, string>? options = null)
        => AnalyzerVerifier.VerifyAsync(new RetriedDelegateSideEffectAnalyzer(), markup, options);

    private const string Shop = """
        class Order { public int Id { get; set; } }
        class Shop : DbContext { public DbSet<Order> Orders { get; set; } }

        """;

    [Fact]
    public Task ReportsPostBeforeCommitInRetryHelper() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, HttpClient http)
            {
                await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
                {
                    CamusTransaction tx = await connection.BeginTransactionAsync(ct);
                    await http.[|PostAsync|]("https://example.com/orders", null, ct);
                    await tx.CommitAsync(ct);
                });
            }
        }
        """);

    [Fact]
    public Task IgnoresPostAfterLastDatabaseOperation() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, HttpClient http)
            {
                await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
                {
                    CamusTransaction tx = await connection.BeginTransactionAsync(ct);
                    await tx.CommitAsync(ct);
                    await http.PostAsync("https://example.com/orders", null, ct);
                });
            }
        }
        """);

    [Fact]
    public Task IgnoresGetRequest() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, HttpClient http)
            {
                await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
                {
                    CamusTransaction tx = await connection.BeginTransactionAsync(ct);
                    await http.GetStringAsync("https://example.com/rates", ct);
                    await tx.CommitAsync(ct);
                });
            }
        }
        """);

    [Fact]
    public Task IgnoresSideEffectOutsideRetriedDelegate() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, HttpClient http)
            {
                CamusTransaction tx = await connection.BeginTransactionAsync();
                await http.PostAsync("https://example.com/orders", null);
                await tx.CommitAsync();
            }
        }
        """);

    [Fact]
    public Task ReportsPostBeforeSaveChangesInExecutionStrategy() => Verify(Shop + """
        class C
        {
            async Task Run(Shop db, HttpClient http)
            {
                IExecutionStrategy strategy = db.Database.CreateExecutionStrategy();
                await strategy.ExecuteAsync(async () =>
                {
                    db.Orders.Add(new Order());
                    await http.[|PostAsync|]("https://example.com/orders", null);
                    await db.SaveChangesAsync();
                });
            }
        }
        """);

    [Fact]
    public Task ReportsPostAfterSaveChangesInExecuteInTransaction() => Verify(Shop + """
        class C
        {
            async Task Run(Shop db, HttpClient http)
            {
                IExecutionStrategy strategy = db.Database.CreateExecutionStrategy();
                await strategy.ExecuteInTransactionAsync(async () =>
                {
                    await db.SaveChangesAsync();
                    await http.[|PostAsync|]("https://example.com/orders", null);
                }, () => Task.FromResult(true));
            }
        }
        """);

    [Fact]
    public Task ReportsPostInLoopWithDatabaseOperation() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, HttpClient http, int[] ids)
            {
                await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
                {
                    foreach (int id in ids)
                    {
                        await using CamusCommand command = connection.CreateCamusCommand("UPDATE orders SET sent = true");
                        await command.ExecuteNonQueryAsync(ct);
                        await http.[|PostAsync|]("https://example.com/orders/" + id, null, ct);
                    }
                });
            }
        }
        """);

    [Fact]
    public Task ReportsExtensionMethodOfHttpClient() => Verify("""
        using System.Net.Http.Json;

        class C
        {
            async Task Run(CamusConnection connection, HttpClient http)
            {
                await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
                {
                    CamusTransaction tx = await connection.BeginTransactionAsync(ct);
                    await http.[|PostAsJsonAsync|]("https://example.com/orders", new { Id = 1 }, ct);
                    await tx.CommitAsync(ct);
                });
            }
        }
        """);

    private const string Mailer = """
        namespace Contoso
        {
            public class Mailer
            {
                public Task Send(string to) => Task.CompletedTask;
                public Task Validate(string to) => Task.CompletedTask;
            }
        }

        """;

    private const string MailerUse = """
        class C
        {
            async Task Run(CamusConnection connection, Contoso.Mailer mailer)
            {
                await SerializableRetryHelper.ExecuteAutocommitAsync(async ct =>
                {
                    CamusTransaction tx = await connection.BeginTransactionAsync(ct);
                    await mailer.Validate("a@example.com");
                    await mailer.SEND("a@example.com");
                    await tx.CommitAsync(ct);
                });
            }
        }
        """;

    [Fact]
    public Task IgnoresUnknownApiWithoutConfiguration()
        => Verify(Mailer + MailerUse.Replace("SEND", "Send"));

    [Fact]
    public Task ReportsConfiguredType() => Verify(
        Mailer + MailerUse.Replace("mailer.Validate", "mailer.[|Validate|]").Replace("SEND", "[|Send|]"),
        new Dictionary<string, string> { ["camusdb.side_effect_apis"] = "Contoso.Mailer" });

    [Fact]
    public Task ReportsConfiguredMethod() => Verify(
        Mailer + MailerUse.Replace("SEND", "[|Send|]"),
        new Dictionary<string, string> { ["camusdb.side_effect_apis"] = "Some.Missing.Type, M:Contoso.Mailer.Send" });

    // A unit-of-work wrapper of the project, as Vlitz has: the delegate parameter is `work`, and the wrapper
    // commits after the delegate returns.
    private const string UnitOfWork = Shop + """
        namespace Contoso
        {
            sealed class Tx
            {
                public Shop Db { get; set; }
            }

            interface ITransactions
            {
                Task ExecuteAsync(Func<Tx, Task> work, CancellationToken cancellationToken = default);
                Task<T> ExecuteAsync<T>(IsolationLevel isolationLevel, Func<Tx, Task<T>> work, CancellationToken cancellationToken = default);
                Task<Tx> CreateTransaction(CancellationToken cancellationToken = default);
            }

            sealed class TransactionsManager : ITransactions
            {
                public Task ExecuteAsync(Func<Tx, Task> work, CancellationToken cancellationToken = default) => work(new Tx());
                public Task<T> ExecuteAsync<T>(IsolationLevel isolationLevel, Func<Tx, Task<T>> work, CancellationToken cancellationToken = default) => work(new Tx());
                public Task<Tx> CreateTransaction(CancellationToken cancellationToken = default) => Task.FromResult(new Tx());
            }
        }

        """;

    // BEFORE and AFTER are the calls before and after SaveChangesAsync. RECEIVER is the type of `transactions`.
    private const string UnitOfWorkUse = UnitOfWork + """
        class C
        {
            async Task Run(RECEIVER transactions, HttpClient http)
            {
                await transactions.ExecuteAsync(async tx =>
                {
                    tx.Db.Orders.Add(new Order());
                    await http.BEFORE("https://example.com/orders", null);
                    await tx.Db.SaveChangesAsync();
                    await http.AFTER("https://example.com/orders", null);
                });
            }
        }
        """;

    private static string UnitOfWorkCall(string receiver, string before, string after)
        => UnitOfWorkUse.Replace("RECEIVER", receiver).Replace("BEFORE", before).Replace("AFTER", after);

    private static Dictionary<string, string> RetryApis(string value) => new() { ["camusdb.retry_apis"] = value };

    private static Dictionary<string, string> CommitAfterDelegateApis(string value)
        => new() { ["camusdb.retry_apis_commit_after_delegate"] = value };

    [Fact]
    public Task IgnoresUnconfiguredWrapper()
        => Verify(UnitOfWorkCall("Contoso.ITransactions", "PostAsync", "PostAsync"));

    [Fact]
    public Task ReportsConfiguredInterfaceMethod() => Verify(
        UnitOfWorkCall("Contoso.ITransactions", "[|PostAsync|]", "PostAsync"),
        RetryApis("M:Contoso.ITransactions.ExecuteAsync"));

    [Fact]
    public Task ReportsConfiguredInterfaceMethodThroughImplementation() => Verify(
        UnitOfWorkCall("Contoso.TransactionsManager", "[|PostAsync|]", "PostAsync"),
        RetryApis("M:Contoso.ITransactions.ExecuteAsync"));

    [Fact]
    public Task ReportsConfiguredRetryType() => Verify(
        UnitOfWorkCall("Contoso.ITransactions", "[|PostAsync|]", "PostAsync"),
        RetryApis("T:Contoso.ITransactions"));

    [Fact]
    public Task ReportsEveryOverloadOfConfiguredMethod() => Verify(UnitOfWork + """
        class C
        {
            async Task<int> Run(Contoso.ITransactions transactions, HttpClient http)
            {
                return await transactions.ExecuteAsync(IsolationLevel.Serializable, async delegate (Contoso.Tx tx)
                {
                    await http.[|PostAsync|]("https://example.com/orders", null);
                    return await tx.Db.SaveChangesAsync();
                });
            }
        }
        """, RetryApis("M:Contoso.ITransactions.ExecuteAsync"));

    [Fact]
    public Task ReportsSideEffectAfterLastDatabaseOperationWhenApiCommitsAfterDelegate() => Verify(
        UnitOfWorkCall("Contoso.ITransactions", "[|PostAsync|]", "[|PostAsync|]"),
        CommitAfterDelegateApis("M:Contoso.ITransactions.ExecuteAsync"));

    [Fact]
    public Task CommitAfterDelegateWinsWhenBothKeysNameTheApi() => Verify(
        UnitOfWorkCall("Contoso.TransactionsManager", "[|PostAsync|]", "[|PostAsync|]"),
        new Dictionary<string, string>
        {
            ["camusdb.retry_apis"] = "M:Contoso.ITransactions.ExecuteAsync",
            ["camusdb.retry_apis_commit_after_delegate"] = "M:Contoso.ITransactions.ExecuteAsync",
        });

    [Fact]
    public Task IgnoresConfiguredNamesThatDoNotResolve() => Verify(
        UnitOfWorkCall("Contoso.ITransactions", "PostAsync", "PostAsync"),
        new Dictionary<string, string>
        {
            ["camusdb.retry_apis"] = "M:Contoso.Missing.ExecuteAsync, T:Contoso.Missing, Contoso.ITransactions.Missing, M:, Contoso",
            ["camusdb.retry_apis_commit_after_delegate"] = "M:Missing.Type.Run",
        });

    [Fact]
    public Task ConfiguredApiKeepsBuiltInRules() => Verify(Shop + """
        class C
        {
            async Task Run(Shop db, HttpClient http)
            {
                IExecutionStrategy strategy = db.Database.CreateExecutionStrategy();
                await strategy.ExecuteAsync(async () =>
                {
                    await db.SaveChangesAsync();
                    await http.PostAsync("https://example.com/orders", null);
                });
            }
        }
        """, RetryApis("M:Contoso.ITransactions.ExecuteAsync"));

    [Fact]
    public Task UsesConfiguredSideEffectsInConfiguredRetryApi() => Verify(Mailer + UnitOfWork + """
        class C
        {
            async Task Run(Contoso.ITransactions transactions, Contoso.Mailer mailer)
            {
                await transactions.ExecuteAsync(async tx =>
                {
                    await mailer.[|Send|]("a@example.com");
                    await tx.Db.SaveChangesAsync();
                });
            }
        }
        """, new Dictionary<string, string>
        {
            ["camusdb.retry_apis"] = "M:Contoso.ITransactions.ExecuteAsync",
            ["camusdb.side_effect_apis"] = "M:Contoso.Mailer.Send",
        });
}
