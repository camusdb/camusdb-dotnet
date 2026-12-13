/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.CodeAnalysis;

namespace CamusDB.Analyzers;

/// <summary>
/// A list of APIs, as a project names them in an <c>.editorconfig</c> key: comma-separated entries, each a
/// type (every method of the type) or a <c>Type.Method</c> name (every overload of the method). Type names are
/// metadata names, so a generic type is written <c>Contoso.IBus`1</c>. A <c>T:</c> or <c>M:</c> prefix, as in
/// documentation IDs, makes an entry a type or a method only. An entry that the compilation cannot resolve is
/// ignored.
/// </summary>
internal sealed class ApiList
{
    public static readonly ApiList Empty = new([]);

    private readonly List<(INamedTypeSymbol Type, HashSet<string>? Methods)> entries;

    private ApiList(List<(INamedTypeSymbol Type, HashSet<string>? Methods)> entries) => this.entries = entries;

    public bool IsEmpty => entries.Count == 0;

    /// <summary>The types of <paramref name="defaults"/> that the compilation references, each with its methods (or all of them).</summary>
    public static ApiList FromDefaults(Compilation compilation, IEnumerable<(string Type, string[]? Methods)> defaults)
    {
        List<(INamedTypeSymbol, HashSet<string>?)> entries = [];

        foreach ((string typeName, string[]? methods) in defaults)
        {
            if (compilation.GetTypeByMetadataName(typeName) is { } type)
                entries.Add((type, methods is null ? null : new HashSet<string>(methods, StringComparer.Ordinal)));
        }

        return new ApiList(entries);
    }

    /// <summary>The APIs that <paramref name="configured"/> (an option value) names.</summary>
    public static ApiList Parse(Compilation compilation, string? configured)
    {
        if (string.IsNullOrWhiteSpace(configured))
            return Empty;

        List<(INamedTypeSymbol, HashSet<string>?)> entries = [];

        foreach (string raw in configured!.Split([',', ';'], StringSplitOptions.RemoveEmptyEntries))
        {
            string entry = raw.Trim();
            bool typeOnly = false;
            bool methodOnly = false;

            if (entry.StartsWithOrdinal("T:"))
            {
                entry = entry.Substring(2);
                typeOnly = true;
            }
            else if (entry.StartsWithOrdinal("M:"))
            {
                entry = entry.Substring(2);
                methodOnly = true;
            }

            if (entry.Length == 0)
                continue;

            if (!methodOnly && compilation.GetTypeByMetadataName(entry) is { } type)
            {
                entries.Add((type, null));
                continue;
            }

            int dot = entry.LastIndexOf('.');
            if (typeOnly || dot <= 0 || dot == entry.Length - 1)
                continue;

            if (compilation.GetTypeByMetadataName(entry.Substring(0, dot)) is { } owner)
                entries.Add((owner, new HashSet<string>(StringComparer.Ordinal) { entry.Substring(dot + 1) }));
        }

        return entries.Count == 0 ? Empty : new ApiList(entries);
    }

    public ApiList Concat(ApiList other)
    {
        if (other.IsEmpty)
            return this;

        if (IsEmpty)
            return other;

        return new ApiList([.. entries, .. other.entries]);
    }

    /// <summary>
    /// <paramref name="method"/> (as declared) is in the list: its name matches an entry, and its type, or the
    /// <c>this</c> parameter of an extension method, is the entry's type, derives from it or implements it.
    /// </summary>
    public bool Contains(IMethodSymbol method)
    {
        if (entries.Count == 0)
            return false;

        ITypeSymbol? extendedType = method.IsExtensionMethod && method.Parameters.Length > 0 ? method.Parameters[0].Type : null;

        foreach ((INamedTypeSymbol type, HashSet<string>? methods) in entries)
        {
            if (methods is not null && !methods.Contains(method.Name))
                continue;

            if (method.ContainingType.IsOrInherits(type) || extendedType.IsOrInherits(type))
                return true;
        }

        return false;
    }
}
