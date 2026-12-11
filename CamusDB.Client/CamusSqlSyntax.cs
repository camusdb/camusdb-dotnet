/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Client;

/// <summary>
/// The one place that renders a value or a name into SQL text, for the few paths that compose a
/// statement rather than bind a parameter (the admin DDL the gRPC transport composes, the cache hints,
/// the EF Core migration and DDL builders).
///
/// <para><b>Why the rules are what they are.</b> CamusDB's lexer performs no backslash-escape decoding:
/// it consumes a backslash plus the character after it as one unit. So a literal cannot carry a
/// backslash immediately before a quote — the pair is read as one unit and the doubled quote that was
/// meant to escape the quote instead closes the literal, leaving the rest of the value to parse as SQL.
/// A literal cannot end with a backslash either, for the same reason. Those two shapes have no spelling
/// at all, so they are refused here rather than emitted as text that parses as something else.</para>
///
/// <para>Identifiers are delimited with backticks, and a backtick inside a name is refused rather than
/// escaped: the server trims the delimiters instead of decoding a doubled backtick, so doubling would
/// neutralize nothing.</para>
///
/// <para>Parameter values never come through here. They travel as typed wire objects and are bound by
/// the server — see <see cref="CamusParameter"/>.</para>
/// </summary>
internal static class CamusSqlSyntax
{
    /// <summary>
    /// Renders <paramref name="value"/> as a single-quoted SQL literal, doubling embedded quotes.
    /// <paramref name="target"/> names the thing being rendered, so a refusal says which value is at
    /// fault instead of surfacing later as an opaque parse error.
    /// </summary>
    public static string Literal(string value, string target)
    {
        ValidateLiteral(value, target);

        return string.Concat("'", value.Replace("'", "''", StringComparison.Ordinal), "'");
    }

    /// <summary>
    /// Refuses the two shapes the server's lexer cannot round-trip: a backslash immediately before a
    /// single quote, and a trailing backslash. Both would let the value's own text end the literal.
    /// </summary>
    public static void ValidateLiteral(string value, string target)
    {
        ArgumentNullException.ThrowIfNull(value);

        // Fast path: a value with no backslash at all — which is nearly every value — needs no scan.
        int index = value.IndexOf('\\');
        if (index < 0)
            return;

        while (index >= 0)
        {
            if (index == value.Length - 1)
                throw new ArgumentException(
                    $"The value for {target} ends with a backslash. CamusDB's lexer reads a backslash and the " +
                    "character after it as one unit, so a trailing backslash would consume the literal's closing quote.",
                    target);

            if (value[index + 1] == '\'')
                throw new ArgumentException(
                    $"The value for {target} contains a backslash immediately before a quote at position {index}. " +
                    "CamusDB's lexer reads that pair as one unit, so the quote cannot be escaped.",
                    target);

            // The pair is consumed as one unit, so the character after the backslash cannot itself start
            // a new pair. Skip it, or "\\'" would be read here as a backslash before a quote.
            index = value.IndexOf('\\', index + 2);
        }
    }

    /// <summary>
    /// Quotes an identifier with backticks. A backtick inside the name is refused: CamusDB trims the
    /// delimiters instead of decoding a doubled backtick, so there is no spelling that survives, and
    /// emitting one anyway would break the statement out of its quoting.
    /// </summary>
    public static string DelimitIdentifier(string identifier, string parameterName)
    {
        ValidateIdentifier(identifier, parameterName);

        return string.Concat("`", identifier, "`");
    }

    /// <summary>Rejects an empty identifier and one carrying a backtick. See <see cref="DelimitIdentifier"/>.</summary>
    public static void ValidateIdentifier(string identifier, string parameterName)
    {
        if (string.IsNullOrWhiteSpace(identifier))
            throw new ArgumentException("An identifier cannot be empty.", parameterName);

        if (identifier.Contains('`', StringComparison.Ordinal))
            throw new ArgumentException(
                $"The identifier '{identifier}' contains a backtick, which CamusDB cannot quote.", parameterName);
    }

    /// <summary>
    /// Whether <paramref name="name"/> is a plain identifier: a letter or <c>_</c>, then letters, digits
    /// or <c>_</c>. The server reads a function name only in this form, not delimited, so such a name is
    /// emitted as written and any other name has no spelling. A procedure name has this form too; since
    /// server 0.20.1, <c>CALL</c> also reads it between backticks, for a name that is a keyword.
    /// </summary>
    internal static bool IsPlainIdentifier(string name)
    {
        if (string.IsNullOrEmpty(name) || !(char.IsAsciiLetter(name[0]) || name[0] == '_'))
            return false;

        foreach (char c in name)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '_')
                return false;
        }

        return true;
    }

    /// <summary>
    /// Whether <paramref name="sql"/> contains the keyword <c>RETURNING</c> as a token: not inside a
    /// string literal, a delimited identifier or a comment, and not as part of a longer name or a
    /// <c>@placeholder</c>.
    ///
    /// <para><c>RETURNING</c> is a reserved word on the server, so a token match is the clause itself.
    /// A column or a table called <c>returning</c> must be written with backticks, which this skips.
    /// The scan follows the lexer rules described above: a backslash and the character after it are one
    /// unit, and a doubled quote stays inside the literal. Dollar-quoted text is skipped whole.</para>
    /// </summary>
    internal static bool HasReturningKeyword(string sql)
    {
        const string Keyword = "RETURNING";

        ReadOnlySpan<char> text = sql;
        int i = 0;
        while (i < text.Length)
        {
            char c = text[i];

            if (c is '\'' or '"' or '`')
            {
                i = SkipDelimited(text, i, c);
                continue;
            }

            if (c == '$' && DollarQuoteLength(text, i) > 0)
            {
                i = SkipDollarQuoted(text, i);
                continue;
            }

            if (c == '-' && i + 1 < text.Length && text[i + 1] == '-')
            {
                int end = text[i..].IndexOf('\n');
                i = end < 0 ? text.Length : i + end + 1;
                continue;
            }

            if (c == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                int end = text[(i + 2)..].IndexOf("*/".AsSpan());
                i = end < 0 ? text.Length : i + 2 + end + 2;
                continue;
            }

            if (IsWordChar(c))
            {
                int start = i;
                while (i < text.Length && IsWordChar(text[i]) && !(text[i] == '$' && DollarQuoteLength(text, i) > 0))
                    i++;

                if (text[start..i].Equals(Keyword.AsSpan(), StringComparison.OrdinalIgnoreCase))
                    return true;

                continue;
            }

            i++;
        }

        return false;

        // '@', '$' and '.' join the word so that "@returning" and "t.returning" are not the keyword.
        static bool IsWordChar(char ch) => char.IsLetterOrDigit(ch) || ch is '_' or '@' or '$' or '.';
    }

    /// <summary>
    /// The index after the quoted text that opens at <paramref name="open"/> with <paramref name="quote"/>:
    /// a string literal (<c>'</c> or <c>"</c>) or a delimited identifier (<c>`</c>). In a literal, a
    /// backslash and the character after it are one unit. A doubled quote stays inside the text. With no
    /// closing quote, the rest of the text is in it.
    /// </summary>
    private static int SkipDelimited(ReadOnlySpan<char> text, int open, char quote)
    {
        int j = open + 1;
        while (j < text.Length)
        {
            char ch = text[j];
            if (ch == '\\' && quote != '`')
            {
                j += 2;
                continue;
            }

            if (ch == quote)
            {
                if (j + 1 < text.Length && text[j + 1] == quote)
                {
                    j += 2;
                    continue;
                }

                return j + 1;
            }

            j++;
        }

        return text.Length;
    }

    /// <summary>
    /// The statement that a leading <c>WITH</c> clause introduces: the text from its first keyword, such
    /// as <c>SELECT</c> in <c>WITH s AS (…) SELECT …</c> or <c>UPDATE</c> in <c>WITH s AS (…) UPDATE …</c>.
    /// For a statement with no <c>WITH</c> clause, the text from its first token. Leading white space and
    /// comments are skipped in both cases.
    ///
    /// <para>The server parses <c>WITH</c> in front of a <c>SELECT</c>, an <c>INSERT</c>, an <c>UPSERT</c>,
    /// an <c>UPDATE</c> and a <c>DELETE</c>, and it writes each common table expression out as a derived
    /// table. The statement after the clause is then the statement that the server runs, so the driver
    /// sends it to the endpoint of that statement. The scan reads the clause as
    /// <c>WITH [RECURSIVE] name [(columns)] AS [[NOT] MATERIALIZED] (query) [, …]</c>. When the text does
    /// not have that form, the method returns the text from the <c>WITH</c> keyword, and the server
    /// reports the syntax error.</para>
    /// </summary>
    internal static ReadOnlySpan<char> SkipLeadingWith(ReadOnlySpan<char> sql)
    {
        int start = SkipTrivia(sql, 0);
        if (!IsKeywordAt(sql, start, "WITH", out int i))
            return sql[start..];

        i = SkipTrivia(sql, i);
        if (IsKeywordAt(sql, i, "RECURSIVE", out int next))
            i = SkipTrivia(sql, next);

        while (true)
        {
            if (!TrySkipName(sql, ref i))
                return sql[start..];

            i = SkipTrivia(sql, i);
            if (i < sql.Length && sql[i] == '(')
            {
                i = SkipParenthesized(sql, i);
                if (i < 0)
                    return sql[start..];

                i = SkipTrivia(sql, i);
            }

            if (!IsKeywordAt(sql, i, "AS", out i))
                return sql[start..];

            i = SkipTrivia(sql, i);
            if (IsKeywordAt(sql, i, "NOT", out next))
                i = SkipTrivia(sql, next);
            if (IsKeywordAt(sql, i, "MATERIALIZED", out next))
                i = SkipTrivia(sql, next);

            if (i >= sql.Length || sql[i] != '(')
                return sql[start..];

            i = SkipParenthesized(sql, i);
            if (i < 0)
                return sql[start..];

            i = SkipTrivia(sql, i);
            if (i < sql.Length && sql[i] == ',')
            {
                i = SkipTrivia(sql, i + 1);
                continue;
            }

            return sql[i..];
        }
    }

    /// <summary>The index of the first character at or after <paramref name="i"/> that is not white space
    /// and not in a comment.</summary>
    private static int SkipTrivia(ReadOnlySpan<char> text, int i)
    {
        while (i < text.Length)
        {
            char c = text[i];
            if (char.IsWhiteSpace(c))
            {
                i++;
            }
            else if (c == '-' && i + 1 < text.Length && text[i + 1] == '-')
            {
                int end = text[i..].IndexOf('\n');
                i = end < 0 ? text.Length : i + end + 1;
            }
            else if (c == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                int end = text[(i + 2)..].IndexOf("*/".AsSpan());
                i = end < 0 ? text.Length : i + 2 + end + 2;
            }
            else
            {
                break;
            }
        }

        return i;
    }

    /// <summary>Whether the keyword <paramref name="keyword"/> starts at <paramref name="i"/> as a whole
    /// word. <paramref name="end"/> is the index after it.</summary>
    private static bool IsKeywordAt(ReadOnlySpan<char> text, int i, string keyword, out int end)
    {
        end = i + keyword.Length;
        return end <= text.Length
               && text.Slice(i, keyword.Length).Equals(keyword.AsSpan(), StringComparison.OrdinalIgnoreCase)
               && (end == text.Length || !IsNameChar(text[end]));
    }

    /// <summary>Moves past a plain name or a name in backticks. False when no name starts at
    /// <paramref name="i"/>.</summary>
    private static bool TrySkipName(ReadOnlySpan<char> text, ref int i)
    {
        if (i >= text.Length)
            return false;

        if (text[i] == '`')
        {
            i = SkipDelimited(text, i, '`');
            return true;
        }

        if (!IsNameChar(text[i]) || char.IsAsciiDigit(text[i]))
            return false;

        while (i < text.Length && IsNameChar(text[i]))
            i++;

        return true;
    }

    private static bool IsNameChar(char c) => char.IsLetterOrDigit(c) || c == '_';

    /// <summary>
    /// The index after the <c>)</c> that closes the <c>(</c> at <paramref name="open"/>, or -1 when the
    /// text ends first. Parentheses in literals, delimited identifiers, dollar-quoted text and comments
    /// do not count.
    /// </summary>
    private static int SkipParenthesized(ReadOnlySpan<char> text, int open)
    {
        int depth = 0;
        int i = open;
        while (i < text.Length)
        {
            char c = text[i];
            if (c is '\'' or '"' or '`')
            {
                i = SkipDelimited(text, i, c);
                continue;
            }

            if (c == '$' && DollarQuoteLength(text, i) > 0)
            {
                i = SkipDollarQuoted(text, i);
                continue;
            }

            if ((c == '-' && i + 1 < text.Length && text[i + 1] == '-') || (c == '/' && i + 1 < text.Length && text[i + 1] == '*'))
            {
                i = SkipTrivia(text, i);
                continue;
            }

            if (c == '(')
            {
                depth++;
            }
            else if (c == ')')
            {
                depth--;
                if (depth == 0)
                    return i + 1;
            }

            i++;
        }

        return -1;
    }

    /// <summary>
    /// The length of the dollar quote that opens at <paramref name="start"/>: <c>$$</c>, or <c>$</c>, a
    /// tag and <c>$</c>, as in <c>$fn$</c>. Zero when the character there opens no quote.
    ///
    /// <para>The rule is the server lexer's: a tag is a letter or <c>_</c>, then letters, digits or
    /// <c>_</c>, all ASCII. A dollar quote holds the body of <c>CREATE FUNCTION … LANGUAGE csharp</c>.</para>
    /// </summary>
    internal static int DollarQuoteLength(ReadOnlySpan<char> text, int start)
    {
        if (start >= text.Length || text[start] != '$')
            return 0;

        int i = start + 1;
        if (i < text.Length && (char.IsAsciiLetter(text[i]) || text[i] == '_'))
        {
            while (i < text.Length && (char.IsAsciiLetterOrDigit(text[i]) || text[i] == '_'))
                i++;
        }

        return i < text.Length && text[i] == '$' ? i + 1 - start : 0;
    }

    /// <summary>
    /// The index after the dollar-quoted text that opens at <paramref name="start"/>. The text between
    /// two equal quotes is raw: quotes, semicolons and comments in it are text, with no escape. With no
    /// closing quote the rest of the text is in it, as the server's script splitter reads it. The caller
    /// checks first that a quote opens there (<see cref="DollarQuoteLength"/>).
    /// </summary>
    internal static int SkipDollarQuoted(ReadOnlySpan<char> text, int start)
    {
        int length = DollarQuoteLength(text, start);
        ReadOnlySpan<char> quote = text.Slice(start, length);
        int bodyStart = start + length;
        int close = text[bodyStart..].IndexOf(quote, StringComparison.Ordinal);
        return close < 0 ? text.Length : bodyStart + close + length;
    }

    /// <summary>
    /// Checks a name that is emitted into SQL as bare text rather than as a quoted literal or a delimited
    /// identifier — today the query result cache family name, which appears both inside a
    /// <c>{cache=…}</c> hint and inside an <c>EVICT CACHE</c> literal.
    ///
    /// <para>Neither position can be escaped: the hint has no quoting at all, and the literal is subject
    /// to the backslash rule above. So the name is held to a character set that is safe in both — letters,
    /// digits, and <c>_ - . :</c> — which is what a cache family name is in practice. That also keeps a
    /// name that reaches this API from request-derived text (a tenant name, say) from reaching the
    /// parser as anything but a name.</para>
    /// </summary>
    public static void ValidateBareName(string name, int maxLength, string parameterName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name, parameterName);

        if (name.Length > maxLength)
            throw new ArgumentException(
                $"'{parameterName}' is {name.Length} characters; at most {maxLength} are allowed.", parameterName);

        foreach (char c in name)
        {
            if (char.IsLetterOrDigit(c) || c is '_' or '-' or '.' or ':')
                continue;

            throw new ArgumentException(
                $"'{parameterName}' contains the character '{c}', which is not allowed. Use letters, digits, " +
                "or one of _ - . : — the name is emitted into SQL as text and cannot be escaped.",
                parameterName);
        }
    }
}
