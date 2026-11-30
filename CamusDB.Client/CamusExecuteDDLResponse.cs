
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json.Serialization;

namespace CamusDB.Client;

internal sealed class CamusExecuteDDLResponse
{
    [JsonPropertyName("status")]
    public string? Status { get; set; }

    /// <summary>The rows the statement wrote. See <see cref="DdlTransportResult.AffectedRows"/>.</summary>
    [JsonPropertyName("rows")]
    public int Rows { get; set; }

    /// <summary>The warning of a statement that succeeded, or null. See
    /// <see cref="DdlTransportResult.Warning"/>.</summary>
    [JsonPropertyName("warning")]
    public string? Warning { get; set; }
}