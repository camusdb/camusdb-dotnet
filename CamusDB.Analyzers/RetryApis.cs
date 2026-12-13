/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace CamusDB.Analyzers;

/// <summary>
/// The retry APIs that a project adds in <c>.editorconfig</c>, in the syntax of <see cref="ApiList"/>: usually
/// its own wrapper around a retry, such as a unit-of-work method that runs a delegate in a transaction.
/// <list type="bullet">
/// <item><see cref="OptionKey"/>: APIs that run their delegates again after a conflict.</item>
/// <item><see cref="CommitAfterDelegateOptionKey"/>: APIs that also commit after the delegate returns, as
/// <c>ExecuteInTransaction</c> does. They need not be in the first key too.</item>
/// </list>
/// Every argument of a delegate type of such an API is a retried delegate, whatever its name.
/// </summary>
internal sealed class RetryApis
{
    public const string OptionKey = "camusdb.retry_apis";
    public const string CommitAfterDelegateOptionKey = "camusdb.retry_apis_commit_after_delegate";

    public static readonly RetryApis None = new(ApiList.Empty, ApiList.Empty);

    private readonly ApiList retry;
    private readonly ApiList commitAfterDelegate;

    private RetryApis(ApiList retry, ApiList commitAfterDelegate)
    {
        this.retry = retry;
        this.commitAfterDelegate = commitAfterDelegate;
    }

    /// <summary><paramref name="method"/> (as declared) is a configured retry API.</summary>
    public bool Contains(IMethodSymbol method, out bool commitsAfterDelegate)
    {
        commitsAfterDelegate = commitAfterDelegate.Contains(method);
        return commitsAfterDelegate || retry.Contains(method);
    }

    /// <summary>
    /// Reads the two keys for a syntax tree. An analyzer keeps one reader for each compilation, which parses
    /// each pair of values one time.
    /// </summary>
    public sealed class Reader(Compilation compilation)
    {
        private readonly ConcurrentDictionary<(string Retry, string CommitAfter), RetryApis> parsed = new();

        public RetryApis For(AnalyzerOptions options, SyntaxTree tree)
        {
            AnalyzerConfigOptions config = options.AnalyzerConfigOptionsProvider.GetOptions(tree);
            config.TryGetValue(OptionKey, out string? retryValue);
            config.TryGetValue(CommitAfterDelegateOptionKey, out string? commitAfterValue);

            if (string.IsNullOrWhiteSpace(retryValue) && string.IsNullOrWhiteSpace(commitAfterValue))
                return None;

            return parsed.GetOrAdd(
                (retryValue ?? "", commitAfterValue ?? ""),
                key => new RetryApis(ApiList.Parse(compilation, key.Retry), ApiList.Parse(compilation, key.CommitAfter)));
        }
    }
}
