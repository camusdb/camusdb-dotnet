/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;
using Microsoft.CodeAnalysis.Text;

namespace CamusDB.Analyzers;

/// <summary>
/// CAMUS014: a catch clause that can catch a CamusDB failure from a database operation in its try block,
/// has no filter, and does not rethrow. It is reported in two places:
/// <list type="bullet">
/// <item>In a retried delegate: the retry API never sees the conflict, so no retry occurs. The retry APIs
/// include the ones that the project adds with <see cref="RetryApis.OptionKey"/>.</item>
/// <item>Before a commit later in the same body: the handler flows on to the commit. A handler that rolls
/// back, that records the failure in a variable, or that only returns or throws, is not reported.</item>
/// </list>
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class SwallowedTransactionExceptionAnalyzer : DiagnosticAnalyzer
{
    internal const string RetryReason = "a conflict does not reach the retry, so the delegate does not run again";
    internal const string CommitReason = "the commit after it fails, or it commits only part of the work";

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Descriptors.SwallowedTransactionException);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);

        context.RegisterCompilationStartAction(start =>
        {
            KnownSymbols known = KnownSymbols.Create(start.Compilation);
            if (!known.HasCamus || known.CamusException is null)
                return;

            RetryApis.Reader retryApis = new(start.Compilation);

            start.RegisterOperationAction(operationContext => Analyze(operationContext, known, retryApis), OperationKind.Try);
        });
    }

    private static void Analyze(OperationAnalysisContext context, KnownSymbols known, RetryApis.Reader retryApis)
    {
        ITryOperation tryOperation = (ITryOperation)context.Operation;
        if (tryOperation.Catches.IsEmpty)
            return;

        bool tryHasDatabaseOperation = tryOperation.Body.Descendants()
            .OfType<IInvocationOperation>()
            .Any(invocation => DatabaseApi.IsDatabaseOperation(invocation, known));

        if (!tryHasDatabaseOperation)
            return;

        RetryApis configured = retryApis.For(context.Options, tryOperation.Syntax.SyntaxTree);
        bool inRetriedDelegate = RetryDelegates.FindEnclosing(tryOperation, known, configured) is not null;
        bool? commitFollows = null;

        foreach (ICatchClauseOperation catchClause in tryOperation.Catches)
        {
            if (catchClause.Filter is not null || !CatchesDatabaseFailure(catchClause.ExceptionType, known))
                continue;

            if (Rethrows(catchClause.Handler) || StoresException(catchClause))
                continue;

            string reason;
            if (inRetriedDelegate)
            {
                reason = RetryReason;
            }
            else
            {
                if (RollsBack(catchClause.Handler, known) || AssignsOuterVariable(catchClause) || !FlowsOutOfHandler(catchClause))
                    continue;

                commitFollows ??= CommitFollows(tryOperation, known);
                if (!commitFollows.Value)
                    continue;

                reason = CommitReason;
            }

            context.ReportDiagnostic(Diagnostic.Create(
                Descriptors.SwallowedTransactionException,
                CatchLocation(catchClause),
                reason));
        }
    }

    // The clause catches CamusException, or the DbUpdateException that EF Core wraps it in.
    private static bool CatchesDatabaseFailure(ITypeSymbol? caught, KnownSymbols known)
    {
        if (caught is null || caught.SpecialType == SpecialType.System_Object)
            return true;

        if (caught is not INamedTypeSymbol named)
            return false;

        return known.CamusException.IsOrInherits(named) || known.DbUpdateException.IsOrInherits(named);
    }

    private static bool Rethrows(IBlockOperation handler)
    {
        foreach (IOperation operation in handler.DescendantsInSameFunction())
        {
            if (operation is IThrowOperation)
                return true;

            if (operation is IInvocationOperation invocation && DoesNotReturn(invocation.TargetMethod))
                return true;
        }

        return false;
    }

    private static bool DoesNotReturn(IMethodSymbol method)
    {
        foreach (AttributeData attribute in method.GetAttributes())
        {
            if (attribute.AttributeClass is { Name: "DoesNotReturnAttribute" } type
                && type.ContainingNamespace?.ToDisplayString() == "System.Diagnostics.CodeAnalysis")
                return true;
        }

        return false;
    }

    // The handler keeps the exception (`error = ex`): the code after the try statement can throw it.
    private static bool StoresException(ICatchClauseOperation catchClause)
    {
        if (catchClause.ExceptionDeclarationOrExpression is not IVariableDeclaratorOperation { Symbol: { } exceptionLocal })
            return false;

        foreach (IOperation operation in catchClause.Handler.DescendantsInSameFunction())
        {
            if (operation is IAssignmentOperation assignment
                && assignment.Value.DescendantsAndSelf().OfType<ILocalReferenceOperation>().Any(r => r.Local.IsSame(exceptionLocal)))
                return true;
        }

        return false;
    }

    private static bool RollsBack(IBlockOperation handler, KnownSymbols known)
        => handler.DescendantsInSameFunction()
            .OfType<IInvocationOperation>()
            .Any(invocation => DatabaseApi.IsRollback(invocation, known));

    // The handler records the failure (`failed = true`): the code after the try statement can test it.
    private static bool AssignsOuterVariable(ICatchClauseOperation catchClause)
    {
        TextSpan handlerSpan = catchClause.Handler.Syntax.Span;

        foreach (IOperation operation in catchClause.Handler.DescendantsInSameFunction())
        {
            if (operation is not IAssignmentOperation assignment)
                continue;

            switch (assignment.Target.WithoutConversions())
            {
                case ILocalReferenceOperation local when !local.Local.DeclaringSyntaxReferences.Any(r => handlerSpan.Contains(r.Span)):
                case IParameterReferenceOperation:
                case IFieldReferenceOperation:
                case IPropertyReferenceOperation:
                    return true;
            }
        }

        return false;
    }

    // Control can leave the handler toward the code after the try statement.
    private static bool FlowsOutOfHandler(ICatchClauseOperation catchClause)
    {
        if (catchClause.Syntax is not CatchClauseSyntax syntax || catchClause.SemanticModel is null)
            return true;

        ControlFlowAnalysis? flow = catchClause.SemanticModel.AnalyzeControlFlow(syntax.Block);
        if (flow is null || !flow.Succeeded || flow.EndPointIsReachable)
            return true;

        return flow.ExitPoints.Any(exit => exit is BreakStatementSyntax or ContinueStatementSyntax or GotoStatementSyntax);
    }

    private static bool CommitFollows(ITryOperation tryOperation, KnownSymbols known)
    {
        int end = tryOperation.Syntax.Span.End;

        return tryOperation.FunctionRoot()
            .DescendantsInSameFunction()
            .OfType<IInvocationOperation>()
            .Any(invocation => invocation.Syntax.SpanStart >= end && DatabaseApi.IsCommit(invocation, known));
    }

    private static Location CatchLocation(ICatchClauseOperation catchClause)
    {
        if (catchClause.Syntax is not CatchClauseSyntax syntax)
            return catchClause.Syntax.GetLocation();

        int end = syntax.Declaration?.Span.End ?? syntax.CatchKeyword.Span.End;
        return Location.Create(syntax.SyntaxTree, TextSpan.FromBounds(syntax.CatchKeyword.SpanStart, end));
    }
}
