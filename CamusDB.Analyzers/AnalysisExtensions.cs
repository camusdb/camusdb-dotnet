/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace CamusDB.Analyzers;

internal static class AnalysisExtensions
{
    public static bool IsSame(this ISymbol? symbol, ISymbol? other)
        => symbol is not null && other is not null && SymbolEqualityComparer.Default.Equals(symbol.OriginalDefinition, other.OriginalDefinition);

    /// <summary>
    /// <paramref name="type"/> is <paramref name="target"/>, derives from it, or (for an interface target)
    /// implements it.
    /// </summary>
    public static bool IsOrInherits(this ITypeSymbol? type, INamedTypeSymbol? target)
    {
        if (type is null || target is null)
            return false;

        if (target.TypeKind == TypeKind.Interface)
        {
            if (type.IsSame(target))
                return true;

            foreach (INamedTypeSymbol implemented in type.AllInterfaces)
            {
                if (implemented.IsSame(target))
                    return true;
            }

            return false;
        }

        for (ITypeSymbol? current = type; current is not null; current = current.BaseType)
        {
            if (current.IsSame(target))
                return true;
        }

        return false;
    }

    /// <summary>The method as it is declared: the static form of an extension method, without its type arguments.</summary>
    public static IMethodSymbol Declared(this IInvocationOperation invocation)
        => (invocation.TargetMethod.ReducedFrom ?? invocation.TargetMethod).OriginalDefinition;

    /// <summary>
    /// The static type of the receiver: the instance of an instance method, or the <c>this</c> argument
    /// of an extension method.
    /// </summary>
    public static ITypeSymbol? ReceiverType(this IInvocationOperation invocation)
        => invocation.Receiver()?.Type;

    public static IOperation? Receiver(this IInvocationOperation invocation)
    {
        if (invocation.Instance is not null)
            return invocation.Instance.WithoutConversions();

        IMethodSymbol method = invocation.TargetMethod.ReducedFrom ?? invocation.TargetMethod;
        if (!method.IsExtensionMethod)
            return null;

        foreach (IArgumentOperation argument in invocation.Arguments)
        {
            if (argument.Parameter?.Ordinal == 0)
                return argument.Value.WithoutConversions();
        }

        return null;
    }

    public static IOperation WithoutConversions(this IOperation operation)
    {
        while (operation is IConversionOperation conversion)
            operation = conversion.Operand;

        return operation;
    }

    /// <summary>The local, parameter or field that <paramref name="operation"/> reads, if it reads one.</summary>
    public static ISymbol? ReferencedSymbol(this IOperation? operation) => operation?.WithoutConversions() switch
    {
        ILocalReferenceOperation local => local.Local,
        IParameterReferenceOperation parameter => parameter.Parameter,
        IFieldReferenceOperation field => field.Field,
        _ => null,
    };

    /// <summary>
    /// The operations below <paramref name="root"/>, without the bodies of the lambdas and local
    /// functions in it: code that can run at a different time.
    /// </summary>
    public static IEnumerable<IOperation> DescendantsInSameFunction(this IOperation root)
    {
        Stack<IOperation> stack = new();
        foreach (IOperation child in root.ChildOperations)
            stack.Push(child);

        while (stack.Count > 0)
        {
            IOperation current = stack.Pop();
            yield return current;

            if (current is IAnonymousFunctionOperation or ILocalFunctionOperation)
                continue;

            foreach (IOperation child in current.ChildOperations)
                stack.Push(child);
        }
    }

    /// <summary>
    /// The body that <paramref name="operation"/> runs in: the nearest lambda or local function around it,
    /// or the root of the operation tree (the member body).
    /// </summary>
    public static IOperation FunctionRoot(this IOperation operation)
    {
        IOperation current = operation;
        while (current.Parent is not null)
        {
            if (current.Parent is IAnonymousFunctionOperation or ILocalFunctionOperation)
                return current.Parent;

            current = current.Parent;
        }

        return current;
    }

    /// <summary>
    /// <paramref name="second"/> runs after <paramref name="first"/> on the same path: both are in one
    /// block (at some depth), and the statement that holds <paramref name="first"/> comes before the one
    /// that holds <paramref name="second"/>. Two branches of one if, switch or try statement do not qualify.
    /// </summary>
    public static bool RunsAfter(this SyntaxNode second, SyntaxNode first)
    {
        Dictionary<SyntaxNode, int> firstPositions = new();
        foreach ((SyntaxNode container, int index) in StatementPositions(first))
            firstPositions[container] = index;

        foreach ((SyntaxNode container, int index) in StatementPositions(second))
        {
            if (firstPositions.TryGetValue(container, out int firstIndex))
                return firstIndex < index;
        }

        return false;
    }

    // The (statement list, index) pairs that hold the node, innermost first, up to the function body.
    private static IEnumerable<(SyntaxNode Container, int Index)> StatementPositions(SyntaxNode node)
    {
        for (SyntaxNode? current = node; current is not null; current = current.Parent)
        {
            if (current is AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax or MemberDeclarationSyntax and not GlobalStatementSyntax)
                yield break;

            if (current is not StatementSyntax statement)
                continue;

            switch (statement.Parent)
            {
                case BlockSyntax block:
                    yield return (block, block.Statements.IndexOf(statement));
                    break;
                case SwitchSectionSyntax section:
                    yield return (section, section.Statements.IndexOf(statement));
                    break;
                case GlobalStatementSyntax global when global.Parent is CompilationUnitSyntax unit:
                    yield return (unit, unit.Members.IndexOf(global));
                    break;
            }
        }
    }

    /// <summary>
    /// The statements that a <c>TransactionScope</c> (or other disposable) created at <paramref name="creation"/>
    /// covers: the body of a <c>using</c> statement, or the statements after a local declaration in its block.
    /// Empty when the creation is not in one of these forms.
    /// </summary>
    public static IReadOnlyList<StatementSyntax> ScopedStatements(this SyntaxNode creation)
    {
        for (SyntaxNode? current = creation.Parent; current is not null; current = current.Parent)
        {
            switch (current)
            {
                case UsingStatementSyntax usingStatement:
                    return [usingStatement.Statement];

                case LocalDeclarationStatementSyntax declaration:
                    return StatementsAfter(declaration);

                case StatementSyntax or AnonymousFunctionExpressionSyntax or MemberDeclarationSyntax:
                    return [];
            }
        }

        return [];
    }

    private static IReadOnlyList<StatementSyntax> StatementsAfter(StatementSyntax statement)
    {
        switch (statement.Parent)
        {
            case BlockSyntax block:
                return block.Statements.Skip(block.Statements.IndexOf(statement) + 1).ToList();

            case SwitchSectionSyntax section:
                return section.Statements.Skip(section.Statements.IndexOf(statement) + 1).ToList();

            case GlobalStatementSyntax global when global.Parent is CompilationUnitSyntax unit:
                return unit.Members
                    .Skip(unit.Members.IndexOf(global) + 1)
                    .OfType<GlobalStatementSyntax>()
                    .Select(member => member.Statement)
                    .ToList();

            default:
                return [];
        }
    }

    /// <summary>
    /// A short name for the target of <paramref name="invocation"/>: <c>Type.Method</c>, with the type of
    /// the <c>this</c> parameter for an extension method.
    /// </summary>
    public static string DisplayName(this IInvocationOperation invocation)
    {
        IMethodSymbol method = invocation.TargetMethod.ReducedFrom ?? invocation.TargetMethod;
        ITypeSymbol? type = method.IsExtensionMethod && method.Parameters.Length > 0
            ? method.Parameters[0].Type
            : method.ContainingType;

        return type is null ? method.Name : type.Name + "." + method.Name;
    }

    /// <summary>The location to report a diagnostic for a call: the name of the method, when the syntax has one.</summary>
    public static Location NameLocation(this IInvocationOperation invocation)
    {
        if (invocation.Syntax is InvocationExpressionSyntax syntax)
        {
            return syntax.Expression switch
            {
                MemberAccessExpressionSyntax member => member.Name.GetLocation(),
                MemberBindingExpressionSyntax binding => binding.Name.GetLocation(),
                SimpleNameSyntax name => name.GetLocation(),
                _ => syntax.GetLocation(),
            };
        }

        return invocation.Syntax.GetLocation();
    }

    public static bool StartsWithOrdinal(this string value, string prefix) => value.StartsWith(prefix, StringComparison.Ordinal);

    public static bool EndsWithOrdinal(this string value, string suffix) => value.EndsWith(suffix, StringComparison.Ordinal);
}
