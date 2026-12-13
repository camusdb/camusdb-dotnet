/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace CamusDB.Analyzers;

/// <summary>
/// CAMUS004: a side effect outside the database in a delegate that a retry API runs again after a conflict.
///
/// <para>A side effect is reported when a database operation can still fail after it: a database operation
/// comes later in the delegate, a loop around the call holds one, or the API commits after the delegate
/// (<c>ExecuteInTransaction</c>, or an API in <see cref="RetryApis.CommitAfterDelegateOptionKey"/>). A call
/// after the last database operation runs only on the attempt that succeeded, so it is not reported.</para>
///
/// <para>A project adds its own retry APIs with <see cref="RetryApis.OptionKey"/>, and its own side effects
/// with <see cref="SideEffectApis.OptionKey"/>.</para>
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class RetriedDelegateSideEffectAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Descriptors.SideEffectInRetriedDelegate);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);

        context.RegisterCompilationStartAction(start =>
        {
            KnownSymbols known = KnownSymbols.Create(start.Compilation);
            if (!known.HasCamus)
                return;

            Compilation compilation = start.Compilation;
            SideEffectApis defaults = SideEffectApis.CreateDefaults(compilation);
            ConcurrentDictionary<string, SideEffectApis> configured = new(StringComparer.Ordinal);
            RetryApis.Reader retryApis = new(compilation);

            start.RegisterOperationAction(operationContext =>
            {
                IInvocationOperation invocation = (IInvocationOperation)operationContext.Operation;
                if (!RetryDelegates.PassesAnonymousFunction(invocation))
                    return;

                SyntaxTree tree = invocation.Syntax.SyntaxTree;
                List<IAnonymousFunctionOperation> functions = RetryDelegates.GetRetriedDelegates(
                    invocation,
                    known,
                    retryApis.For(operationContext.Options, tree),
                    out bool commitsAfterDelegate);

                if (functions.Count == 0)
                    return;

                SideEffectApis apis = defaults;
                if (operationContext.Options.AnalyzerConfigOptionsProvider.GetOptions(tree)
                        .TryGetValue(SideEffectApis.OptionKey, out string? value)
                    && !string.IsNullOrWhiteSpace(value))
                {
                    apis = configured.GetOrAdd(value, v => defaults.WithConfigured(compilation, v));
                }

                foreach (IAnonymousFunctionOperation function in functions)
                    Analyze(operationContext, function, commitsAfterDelegate, apis, known);
            }, OperationKind.Invocation);
        });
    }

    private static void Analyze(
        OperationAnalysisContext context,
        IAnonymousFunctionOperation function,
        bool commitsAfterDelegate,
        SideEffectApis apis,
        KnownSymbols known)
    {
        List<IInvocationOperation> invocations = function.Body.Descendants().OfType<IInvocationOperation>().ToList();
        List<IInvocationOperation> databaseOperations = invocations.Where(i => DatabaseApi.IsDatabaseOperation(i, known)).ToList();

        foreach (IInvocationOperation invocation in invocations)
        {
            if (!apis.IsSideEffect(invocation))
                continue;

            if (commitsAfterDelegate || DatabaseOperationCanFollow(invocation, function, databaseOperations))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    Descriptors.SideEffectInRetriedDelegate,
                    invocation.NameLocation(),
                    invocation.DisplayName()));
            }
        }
    }

    private static bool DatabaseOperationCanFollow(
        IInvocationOperation sideEffect,
        IAnonymousFunctionOperation function,
        List<IInvocationOperation> databaseOperations)
    {
        int end = sideEffect.Syntax.Span.End;

        foreach (IInvocationOperation databaseOperation in databaseOperations)
        {
            if (databaseOperation.Syntax.SpanStart >= end)
                return true;
        }

        // In a loop, a database operation before the call in the loop body runs again after it.
        for (IOperation? current = sideEffect.Parent; current is not null && current != function; current = current.Parent)
        {
            if (current is not ILoopOperation loop)
                continue;

            foreach (IInvocationOperation databaseOperation in databaseOperations)
            {
                if (loop.Syntax.Span.Contains(databaseOperation.Syntax.Span))
                    return true;
            }
        }

        return false;
    }
}
