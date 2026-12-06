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
}
