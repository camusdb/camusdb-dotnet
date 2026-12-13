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

namespace CamusDB.Analyzers;

/// <summary>
/// CAMUS015: a <c>new TransactionScope(...)</c> whose scope holds a CamusDB database operation.
/// CamusDB.Client does not enlist in System.Transactions, so the operation commits on its own.
///
/// <para>The scope is the body of a <c>using</c> statement, or the statements after a local declaration in
/// the same block. A scope with <c>TransactionScopeOption.Suppress</c> is not reported. An operation counts
/// when its type or receiver is a CamusDB.Client type, or when CamusDB is the only provider
/// (<see cref="KnownSymbols.CamusIsOnlyProvider(Microsoft.CodeAnalysis.Diagnostics.AnalyzerConfigOptions)"/>):
/// then EF Core, Dapper and plain ADO.NET calls count too.</para>
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class TransactionScopeAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Descriptors.TransactionScopeNotSupported);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);

        context.RegisterCompilationStartAction(start =>
        {
            KnownSymbols known = KnownSymbols.Create(start.Compilation);
            if (!known.HasCamus || known.TransactionScope is null)
                return;

            start.RegisterOperationAction(operationContext => Analyze(operationContext, known), OperationKind.ObjectCreation);
        });
    }

    private static void Analyze(OperationAnalysisContext context, KnownSymbols known)
    {
        IObjectCreationOperation creation = (IObjectCreationOperation)context.Operation;
        if (!(creation.Constructor?.ContainingType).IsSame(known.TransactionScope) || Suppresses(creation, known))
            return;

        SemanticModel? model = creation.SemanticModel;
        if (model is null)
            return;

        bool camusIsOnlyProvider = known.CamusIsOnlyProvider(context.Options, creation.Syntax.SyntaxTree);

        foreach (StatementSyntax statement in creation.Syntax.ScopedStatements())
        {
            IOperation? operation = model.GetOperation(statement, context.CancellationToken);
            if (operation is null)
                continue;

            bool hasCamusOperation = operation.DescendantsAndSelf()
                .OfType<IInvocationOperation>()
                .Any(invocation => DatabaseApi.IsCamusDatabaseOperation(invocation, known, camusIsOnlyProvider));

            if (hasCamusOperation)
            {
                context.ReportDiagnostic(Diagnostic.Create(Descriptors.TransactionScopeNotSupported, creation.Syntax.GetLocation()));
                return;
            }
        }
    }

    private static bool Suppresses(IObjectCreationOperation creation, KnownSymbols known)
    {
        foreach (IArgumentOperation argument in creation.Arguments)
        {
            if (!(argument.Parameter?.Type).IsSame(known.TransactionScopeOption) || !argument.Value.ConstantValue.HasValue)
                continue;

            object? value = argument.Value.ConstantValue.Value;
            IFieldSymbol? member = known.TransactionScopeOption!.GetMembers()
                .OfType<IFieldSymbol>()
                .FirstOrDefault(f => f.HasConstantValue && Equals(f.ConstantValue, value));

            if (member?.Name == "Suppress")
                return true;
        }

        return false;
    }
}
