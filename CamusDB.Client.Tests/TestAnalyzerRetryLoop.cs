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

/// <summary>CAMUS016: retry loops on a transaction that begins outside the loop. Needs no server.</summary>
public class TestAnalyzerRetryLoop
{
    private static Task<ImmutableArray<Diagnostic>> Verify(string markup)
        => AnalyzerVerifier.VerifyAsync(new RetryLoopTransactionAnalyzer(), markup);

    [Fact]
    public async Task ReportsTransactionBegunBeforeLoop()
    {
        ImmutableArray<Diagnostic> diagnostics = await Verify("""
            class C
            {
                async Task Run(CamusConnection connection)
                {
                    CamusTransaction tx = await connection.BeginTransactionAsync();
                    for (int attempt = 0; attempt < 5; attempt++)
                    {
                        try
                        {
                            await using CamusCommand command = connection.CreateCamusCommand("UPDATE robots SET price = 1");
                            command.Transaction = [|tx|];
                            await command.ExecuteNonQueryAsync();
                            await tx.CommitAsync();
                            break;
                        }
                        catch (CamusException ex) when (SerializableRetryHelper.IsRetryable(ex))
                        {
                            await Task.Delay(20);
                        }
                    }
                }
            }
            """);

        Assert.Contains("'tx'", diagnostics.Single().GetMessage());
    }

    [Fact]
    public Task ReportsTransactionParameterInLoopThatTestsCode() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, CamusTransaction tx)
            {
                while (true)
                {
                    try
                    {
                        await [|tx|].CommitAsync();
                        return;
                    }
                    catch (CamusException ex) when (ex.Code == "CADB0502")
                    {
                    }
                }
            }
        }
        """);

    [Fact]
    public Task ReportsEntityFrameworkTransaction() => Verify("""
        class Shop : DbContext { }

        class C
        {
            async Task Run(Shop db)
            {
                IDbContextTransaction tx = await db.Database.BeginTransactionAsync();
                while (true)
                {
                    try
                    {
                        await db.SaveChangesAsync();
                        await [|tx|].CommitAsync();
                        break;
                    }
                    catch (DbUpdateException ex) when (SerializableRetryHelper.IsRetryable(ex))
                    {
                    }
                }
            }
        }
        """);

    [Fact]
    public Task IgnoresTransactionBegunInLoop() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                for (int attempt = 0; attempt < 5; attempt++)
                {
                    await using CamusTransaction tx = await connection.BeginTransactionAsync();
                    try
                    {
                        await tx.CommitAsync();
                        break;
                    }
                    catch (CamusException ex) when (SerializableRetryHelper.IsRetryable(ex))
                    {
                        await tx.RollbackAsync();
                    }
                }
            }
        }
        """);

    [Fact]
    public Task IgnoresTransactionAssignedInLoop() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                CamusTransaction tx = null;
                while (true)
                {
                    tx = await connection.BeginTransactionAsync();
                    try
                    {
                        await tx.CommitAsync();
                        break;
                    }
                    catch (CamusException ex) when (SerializableRetryHelper.IsRetryable(ex))
                    {
                        await tx.RollbackAsync();
                    }
                }
            }
        }
        """);

    [Fact]
    public Task IgnoresLoopThatDoesNotRetry() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, int[] ids)
            {
                CamusTransaction tx = await connection.BeginTransactionAsync();
                foreach (int id in ids)
                {
                    try
                    {
                        await using CamusCommand command = connection.CreateCamusCommand("UPDATE robots SET price = 1");
                        command.Transaction = tx;
                        await command.ExecuteNonQueryAsync();
                    }
                    catch (CamusException)
                    {
                        await tx.RollbackAsync();
                        throw;
                    }
                }
                await tx.CommitAsync();
            }
        }
        """);
}
