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
/// Finds the delegates that a retry API runs again after a transaction conflict: the <c>operation</c>
/// argument of <c>SerializableRetryHelper.ExecuteAutocommitAsync</c> and of the EF Core execution strategy
/// (<c>Execute</c>, <c>ExecuteAsync</c>, <c>ExecuteInTransaction</c>, <c>ExecuteInTransactionAsync</c>).
/// Only a lambda or an anonymous method written at the call is analyzed; a method group is not.
/// </summary>
internal static class RetryDelegates
{
    private const string OperationParameter = "operation";

    /// <summary>
    /// <paramref name="invocation"/> is a retry API with a lambda as its operation.
    /// <paramref name="commitsAfterDelegate"/> is <see langword="true"/> for the <c>ExecuteInTransaction</c>
    /// forms, which commit only after the delegate returns.
    /// </summary>
    public static bool TryGetRetriedDelegate(
        IInvocationOperation invocation,
        KnownSymbols known,
        out IAnonymousFunctionOperation? function,
        out bool commitsAfterDelegate)
    {
        function = null;
        commitsAfterDelegate = false;

        if (!IsRetryApi(invocation.Declared(), known))
            return false;

        commitsAfterDelegate = invocation.Declared().Name.StartsWithOrdinal("ExecuteInTransaction");

        foreach (IArgumentOperation argument in invocation.Arguments)
        {
            if (argument.Parameter?.Name != OperationParameter)
                continue;

            if (argument.Value.WithoutConversions() is IDelegateCreationOperation { Target: IAnonymousFunctionOperation target })
            {
                function = target;
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The retried delegate that holds <paramref name="operation"/>, or <see langword="null"/>. The search
    /// stops at a local function, which can run outside the delegate.
    /// </summary>
    public static IAnonymousFunctionOperation? FindEnclosing(IOperation operation, KnownSymbols known)
    {
        for (IOperation? current = operation.Parent; current is not null; current = current.Parent)
        {
            if (current is ILocalFunctionOperation)
                return null;

            if (current is IAnonymousFunctionOperation function && IsRetriedDelegate(function, known))
                return function;
        }

        return null;
    }

    private static bool IsRetriedDelegate(IAnonymousFunctionOperation function, KnownSymbols known)
    {
        IOperation? current = function.Parent;
        while (current is IDelegateCreationOperation or IConversionOperation)
            current = current.Parent;

        return current is IArgumentOperation { Parameter.Name: OperationParameter, Parent: IInvocationOperation invocation }
            && IsRetryApi(invocation.Declared(), known);
    }

    private static bool IsRetryApi(IMethodSymbol method, KnownSymbols known)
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
