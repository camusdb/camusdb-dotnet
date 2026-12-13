/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace CamusDB.Analyzers;

/// <summary>
/// Finds the delegates that a retry API runs again after a transaction conflict.
/// <list type="bullet">
/// <item>The built-in APIs: <c>SerializableRetryHelper.ExecuteAutocommitAsync</c> and the EF Core execution
/// strategy (<c>Execute</c>, <c>ExecuteAsync</c>, <c>ExecuteInTransaction</c>, <c>ExecuteInTransactionAsync</c>).
/// The retried delegate is the <c>operation</c> argument.</item>
/// <item>The APIs of the project (<see cref="RetryApis"/>): every argument of a delegate type is a retried
/// delegate.</item>
/// </list>
/// Only a lambda or an anonymous method written at the call is analyzed; a method group is not.
/// </summary>
internal static class RetryDelegates
{
    private const string OperationParameter = "operation";

    /// <summary>
    /// The retried delegates of <paramref name="invocation"/>: empty when it is not a retry API, or when it
    /// passes no lambda as a retried delegate. <paramref name="commitsAfterDelegate"/> is <see langword="true"/>
    /// for an API that commits only after the delegate returns: the <c>ExecuteInTransaction</c> forms, and the
    /// APIs in <see cref="RetryApis.CommitAfterDelegateOptionKey"/>.
    /// </summary>
    public static List<IAnonymousFunctionOperation> GetRetriedDelegates(
        IInvocationOperation invocation,
        KnownSymbols known,
        RetryApis configured,
        out bool commitsAfterDelegate)
    {
        List<IAnonymousFunctionOperation> functions = [];

        if (!IsRetryApi(invocation.Declared(), known, configured, out bool anyDelegate, out commitsAfterDelegate))
            return functions;

        foreach (IArgumentOperation argument in invocation.Arguments)
        {
            if (IsRetriedParameter(argument.Parameter, anyDelegate)
                && argument.Value.WithoutConversions() is IDelegateCreationOperation { Target: IAnonymousFunctionOperation target })
            {
                functions.Add(target);
            }
        }

        return functions;
    }

    /// <summary>
    /// An argument of <paramref name="invocation"/> is a lambda or an anonymous method. A call without one
    /// has no retried delegate to analyze.
    /// </summary>
    public static bool PassesAnonymousFunction(IInvocationOperation invocation)
    {
        foreach (IArgumentOperation argument in invocation.Arguments)
        {
            if (argument.Value.WithoutConversions() is IDelegateCreationOperation { Target: IAnonymousFunctionOperation })
                return true;
        }

        return false;
    }

    /// <summary>
    /// The retried delegate that holds <paramref name="operation"/>, or <see langword="null"/>. The search
    /// stops at a local function, which can run outside the delegate.
    /// </summary>
    public static IAnonymousFunctionOperation? FindEnclosing(IOperation operation, KnownSymbols known, RetryApis configured)
    {
        for (IOperation? current = operation.Parent; current is not null; current = current.Parent)
        {
            if (current is ILocalFunctionOperation)
                return null;

            if (current is IAnonymousFunctionOperation function && IsRetriedDelegate(function, known, configured))
                return function;
        }

        return null;
    }

    private static bool IsRetriedDelegate(IAnonymousFunctionOperation function, KnownSymbols known, RetryApis configured)
    {
        IOperation? current = function.Parent;
        while (current is IDelegateCreationOperation or IConversionOperation)
            current = current.Parent;

        return current is IArgumentOperation { Parent: IInvocationOperation invocation } argument
            && IsRetryApi(invocation.Declared(), known, configured, out bool anyDelegate, out _)
            && IsRetriedParameter(argument.Parameter, anyDelegate);
    }

    // A built-in API retries its `operation` argument. A configured API retries each delegate argument.
    private static bool IsRetriedParameter(IParameterSymbol? parameter, bool anyDelegate)
    {
        if (parameter is null)
            return false;

        return anyDelegate ? parameter.Type.TypeKind == TypeKind.Delegate : parameter.Name == OperationParameter;
    }

    private static bool IsRetryApi(
        IMethodSymbol method,
        KnownSymbols known,
        RetryApis configured,
        out bool anyDelegate,
        out bool commitsAfterDelegate)
    {
        if (IsBuiltInRetryApi(method, known))
        {
            anyDelegate = false;
            commitsAfterDelegate = method.Name.StartsWithOrdinal("ExecuteInTransaction");
            return true;
        }

        anyDelegate = true;
        return configured.Contains(method, out commitsAfterDelegate);
    }

    private static bool IsBuiltInRetryApi(IMethodSymbol method, KnownSymbols known)
    {
        INamedTypeSymbol? type = method.ContainingType;

        if (type.IsSame(known.SerializableRetryHelper))
            return method.Name == "ExecuteAutocommitAsync";

        if (type.IsSame(known.ExecutionStrategyExtensions) || type.IsSame(known.RelationalExecutionStrategyExtensions))
            return method.Name.StartsWithOrdinal("Execute");

        if (type.IsOrInherits(known.IExecutionStrategy))
            return method.Name is "Execute" or "ExecuteAsync";

        return false;
    }
}
