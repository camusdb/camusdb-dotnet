
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data.Common;

namespace CamusDB.Client;

public class CamusException : DbException
{
    public string Code { get; }

    /// <summary>
    /// How long the server asked the caller to wait before it sends the same request again, or null when
    /// it gave no time. The server sets it on a login refused by its rate limiter (<c>CADB0518</c>): the
    /// time until the window that refused the login starts again. A login sent sooner is refused again.
    /// It arrives as the <c>camus-retry-after-ms</c> gRPC trailer or the HTTP <c>Retry-After</c> header.
    /// </summary>
    public TimeSpan? RetryAfter { get; init; }

    public CamusException(string code, string message) : base(message)
    {
        Code = code;
    }

    public CamusException(string code, string message, Exception? innerException) : base(message, innerException)
    {
        Code = code;
    }
}
