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
/// Classifies calls as database operations: calls that send a request to the server and can fail with a
/// transaction conflict. The list covers ADO.NET, CamusDB.Client, Dapper and EF Core. A call that it does
/// not know is not a database operation, so a rule that needs one stays silent rather than guess.
/// </summary>
internal static class DatabaseApi
{
    public static bool IsDatabaseOperation(IInvocationOperation invocation, KnownSymbols known)
    {
        IMethodSymbol method = invocation.Declared();
        INamedTypeSymbol? type = method.ContainingType;
        string name = method.Name;

        if (type is null)
            return false;

        // ADO.NET and CamusDB.Client.
        if (type.IsOrInherits(known.DbCommand) || type.IsOrInherits(known.IDbCommand) || type.IsOrInherits(known.DbBatch))
            return name.StartsWithOrdinal("Execute");

        if (type.IsOrInherits(known.DbTransaction) || type.IsOrInherits(known.IDbTransaction) || type.IsOrInherits(known.IDbContextTransaction))
            return IsFinalizeName(name);

        if (type.IsOrInherits(known.CamusPipeline))
            return name is "SendAsync" or "CommitAsync";

        if (type.IsOrInherits(known.DbConnection) || type.IsOrInherits(known.IDbConnection))
            return name.StartsWithOrdinal("BeginTransaction");

        if (type.IsOrInherits(known.DbDataReader) || type.IsOrInherits(known.IDataReader))
            return name.StartsWithOrdinal("Read") || name.StartsWithOrdinal("NextResult");

        // Dapper: Query*, Execute*.
        if (type.IsSame(known.DapperSqlMapper))
            return name.StartsWithOrdinal("Query") || name.StartsWithOrdinal("Execute");

        // EF Core.
        if (type.IsOrInherits(known.DbContext))
            return name.StartsWithOrdinal("SaveChanges");

        if (type.IsOrInherits(known.DatabaseFacade))
            return name.StartsWithOrdinal("BeginTransaction") || name.StartsWithOrdinal("CommitTransaction") || name.StartsWithOrdinal("RollbackTransaction");

        if (type.IsSame(known.RelationalDatabaseFacadeExtensions))
            return name.StartsWithOrdinal("BeginTransaction") || name.StartsWithOrdinal("ExecuteSql") || name.StartsWithOrdinal("SqlQuery");

        if (type.IsSame(known.EntityFrameworkQueryableExtensions) || type.IsSame(known.RelationalQueryableExtensions))
            return name.EndsWithOrdinal("Async") || name.StartsWithOrdinal("ExecuteDelete") || name.StartsWithOrdinal("ExecuteUpdate");

        if (type.IsOrInherits(known.DbSet))
            return name.StartsWithOrdinal("Find");

        // LINQ that runs a query: a Queryable operator with a result that is not a query, or a sync
        // materialization (ToList, ToArray…) of an IQueryable.
        if (type.IsSame(known.Queryable))
            return !method.ReturnType.IsOrInherits(known.IQueryable);

        if (type.IsSame(known.Enumerable))
            return name is "ToList" or "ToArray" or "ToDictionary" or "ToHashSet" or "ToLookup"
                && invocation.ReceiverType().IsOrInherits(known.IQueryable);

        return false;
    }

    /// <summary>A commit of a transaction, of a pipeline, or of the EF Core <c>DatabaseFacade</c>.</summary>
    public static bool IsCommit(IInvocationOperation invocation, KnownSymbols known)
    {
        IMethodSymbol method = invocation.Declared();
        INamedTypeSymbol? type = method.ContainingType;

        if (known.IsTransactionType(type))
            return method.Name.StartsWithOrdinal("Commit");

        if (type.IsOrInherits(known.CamusPipeline))
            return method.Name == "CommitAsync";

        if (type.IsOrInherits(known.DatabaseFacade))
            return method.Name.StartsWithOrdinal("CommitTransaction");

        return false;
    }

    /// <summary>A rollback or a dispose of a transaction, or a rollback of the EF Core <c>DatabaseFacade</c>.</summary>
    public static bool IsRollback(IInvocationOperation invocation, KnownSymbols known)
    {
        IMethodSymbol method = invocation.Declared();
        INamedTypeSymbol? type = method.ContainingType;

        if (known.IsTransactionType(type) || known.IsTransactionType(invocation.ReceiverType()))
            return method.Name.StartsWithOrdinal("Rollback") || method.Name is "Dispose" or "DisposeAsync";

        if (type.IsOrInherits(known.DatabaseFacade))
            return method.Name.StartsWithOrdinal("RollbackTransaction");

        return false;
    }

    /// <summary>
    /// A database operation that certainly goes to CamusDB: its type or its receiver is a CamusDB.Client
    /// type, or <paramref name="camusIsOnlyProvider"/> is <see langword="true"/>.
    /// </summary>
    public static bool IsCamusDatabaseOperation(IInvocationOperation invocation, KnownSymbols known, bool camusIsOnlyProvider)
    {
        if (!IsDatabaseOperation(invocation, known))
            return false;

        if (camusIsOnlyProvider)
            return true;

        return IsCamusType(invocation.Declared().ContainingType) || IsCamusType(invocation.ReceiverType());
    }

    private static bool IsCamusType(ITypeSymbol? type)
    {
        for (INamespaceSymbol? ns = type?.ContainingNamespace; ns is not null && !ns.IsGlobalNamespace; ns = ns.ContainingNamespace)
        {
            if (ns.Name == "CamusDB" && ns.ContainingNamespace.IsGlobalNamespace)
                return true;
        }

        return false;
    }

    private static bool IsFinalizeName(string name) => name.StartsWithOrdinal("Commit") || name.StartsWithOrdinal("Rollback");
}
