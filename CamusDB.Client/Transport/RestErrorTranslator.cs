/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json;
using Flurl.Http;

namespace CamusDB.Client.Transport;

/// <summary>
/// Turns a failed HTTP call into a <see cref="CamusException"/>: prefer the server's
/// <c>{status, code, message}</c> error body — which is what carries the <c>CADBxxxx</c> code the ADO
/// layer keys its retry/refresh decisions off — falling back to the raw response text and finally the
/// exception message. Shared by every REST caller (the transport and the login client) so all of them
/// surface identical exceptions.
///
/// <para>Every message the far end supplies goes through <see cref="CamusErrorText.Sanitize"/> first.
/// The text ends up in an exception that applications log verbatim, and none of it is this driver's:
/// it comes from the server, from an intermediary, or from the HTTP client — which puts the full
/// request URL in its own message.</para>
///
/// <para>A call that failed while it connected, before the request went out, gives
/// <see cref="CamusClientErrorCodes.EndpointUnreachable"/>, as the gRPC transport does. The caller can send
/// it again. Every other failure with no response body gives <c>CADB0000</c>, because the server can
/// already have run the request. See <see cref="CamusEndpointHealth.IsEndpointUnreachable(FlurlHttpException)"/>.</para>
/// </summary>
internal static class RestErrorTranslator
{
    public static async Task<CamusException> TranslateAsync(FlurlHttpException ex)
    {
        if (CamusEndpointHealth.IsEndpointUnreachable(ex))
            return Unreachable(ex);

        string response = await ex.GetResponseStringAsync().ConfigureAwait(false);

        if (!string.IsNullOrEmpty(response))
        {
            try
            {
                CamusErrorResponse? errorResponse = JsonSerializer.Deserialize(response, CamusJsonSerializerContext.Default.CamusErrorResponse);

                if (errorResponse is not null)
                    return new CamusException(errorResponse.Code ?? "CADB0000", CamusErrorText.Sanitize(errorResponse.Message))
                    {
                        RetryAfter = ReadRetryAfter(ex),
                    };
            }
            catch (JsonException)
            {
            }

            return new CamusException("CADB0000", CamusErrorText.Sanitize(response));
        }

        return new CamusException("CADB0000", CamusErrorText.Sanitize(ex.Message));
    }

    /// <summary>
    /// The error of a call that could not connect. The message names the endpoint and the reason of the
    /// HTTP handler, as the gRPC transport does, and leaves out the request path that Flurl puts in its
    /// own message.
    /// </summary>
    private static CamusException Unreachable(FlurlHttpException ex)
    {
        Exception reason = ex;

        for (Exception? inner = ex.InnerException; inner is not null; inner = inner.InnerException)
        {
            if (inner is HttpRequestException)
            {
                reason = inner;
                break;
            }
        }

        string endpoint = ex.Call?.Request?.Url?.Root ?? "the endpoint";

        return new CamusException(
            CamusClientErrorCodes.EndpointUnreachable,
            $"Endpoint {CamusErrorText.Sanitize(endpoint)} could not be reached: {CamusErrorText.Sanitize(reason.Message)}");
    }

    /// <summary>
    /// Reads the HTTP <c>Retry-After</c> header in its seconds form. The server sends it on a login refused
    /// by its rate limiter. The date form and any value that is not a positive number are ignored.
    /// </summary>
    internal static TimeSpan? ReadRetryAfter(FlurlHttpException ex)
    {
        if (ex.Call?.Response?.Headers is not { } headers || !headers.TryGetFirst("Retry-After", out string? value))
            return null;

        return long.TryParse(value, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long seconds) && seconds > 0
            ? TimeSpan.FromSeconds(seconds)
            : null;
    }
}
