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

/// <summary>CAMUS017: a transaction commit after its pipeline committed it. Needs no server.</summary>
public class TestAnalyzerPipelineCommit
{
    private static Task<ImmutableArray<Diagnostic>> Verify(string markup)
        => AnalyzerVerifier.VerifyAsync(new PipelineCommitAnalyzer(), markup);

    [Fact]
    public async Task ReportsCommitAfterPipelineCommit()
    {
        ImmutableArray<Diagnostic> diagnostics = await Verify("""
            class C
            {
                async Task Run(CamusConnection connection)
                {
                    CamusTransaction tx = await connection.BeginTransactionAsync();
                    CamusPipeline pipeline = tx.CreatePipeline();
                    await pipeline.CommitAsync();
                    await tx.[|CommitAsync|]();
                }
            }
            """);

        Assert.Contains("'tx'", diagnostics.Single().GetMessage());
    }

    [Fact]
    public Task ReportsSyncCommitAndLaterAssignedPipeline() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, bool send)
            {
                CamusTransaction tx = await connection.BeginTransactionAsync();
                CamusPipeline pipeline;
                pipeline = tx.CreatePipeline();
                if (send)
                {
                    await pipeline.CommitAsync();
                }
                tx.[|Commit|]();
            }
        }
        """);

    [Fact]
    public Task ReportsInlinePipeline() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                CamusTransaction tx = await connection.BeginTransactionAsync();
                await tx.CreatePipeline().CommitAsync();
                await tx.[|CommitAsync|]();
            }
        }
        """);

    [Fact]
    public Task IgnoresCommitAfterSend() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                CamusTransaction tx = await connection.BeginTransactionAsync();
                CamusPipeline pipeline = tx.CreatePipeline();
                await pipeline.SendAsync();
                await tx.CommitAsync();
            }
        }
        """);

    [Fact]
    public Task IgnoresOtherBranch() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection, bool pipelined)
            {
                CamusTransaction tx = await connection.BeginTransactionAsync();
                CamusPipeline pipeline = tx.CreatePipeline();
                if (pipelined)
                    await pipeline.CommitAsync();
                else
                    await tx.CommitAsync();
            }
        }
        """);

    [Fact]
    public Task IgnoresPipelineOfOtherTransaction() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                CamusTransaction first = await connection.BeginTransactionAsync();
                CamusTransaction second = await connection.BeginTransactionAsync();
                CamusPipeline pipeline = first.CreatePipeline();
                await pipeline.CommitAsync();
                await second.CommitAsync();
            }
        }
        """);

    [Fact]
    public Task IgnoresRollbackAfterPipelineCommit() => Verify("""
        class C
        {
            async Task Run(CamusConnection connection)
            {
                CamusTransaction tx = await connection.BeginTransactionAsync();
                CamusPipeline pipeline = tx.CreatePipeline();
                await pipeline.CommitAsync();
                await tx.RollbackAsync();
            }
        }
        """);
}
