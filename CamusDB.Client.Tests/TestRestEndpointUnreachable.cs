/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Net;
using System.Net.Sockets;
using System.Text;

namespace CamusDB.Client.Tests;

/// <summary>
/// The REST transport tells a request that it did not send from a request that it sent and then lost.
/// A refused connection gives <c>CADB0001</c>, so the caller can send the request again. A connection that
/// the server reset or closed after it read the request gives <c>CADB0000</c>, because the server can
/// already have run it. The gRPC transport uses the same rule (<see cref="TestEndpointUnreachable"/>).
///
/// <para>Each case uses real sockets on the loopback address, so the exceptions are the ones the .NET
/// handler raises. Each case has its own port, because the endpoint pool is shared by endpoint.</para>
/// </summary>
public class TestRestEndpointUnreachable
{
    [Fact]
    public async Task RefusedConnection_IsEndpointUnreachable()
    {
        string endpoint = $"http://127.0.0.1:{FreePort()}";

        CamusException ex = await RunQueryAsync(endpoint);

        Assert.Equal(CamusClientErrorCodes.EndpointUnreachable, ex.Code);
        Assert.Contains(endpoint, ex.Message);
        Assert.True(CamusEndpointPool.Shared(endpoint).IsQuarantined(endpoint));
    }

    [Fact]
    public async Task ResetAfterTheRequestWasSent_IsUnknownOutcome()
    {
        await using LosingServer server = new(reset: true);

        CamusException ex = await RunQueryAsync(server.Endpoint);

        Assert.Equal("CADB0000", ex.Code);
        Assert.Contains(server.RequestLines, line => line.Contains("/execute-sql-query", StringComparison.Ordinal));
        Assert.True(CamusEndpointPool.Shared(server.Endpoint).IsQuarantined(server.Endpoint), "the node stopped answering");
    }

    [Fact]
    public async Task CloseAfterTheRequestWasSent_IsUnknownOutcome()
    {
        await using LosingServer server = new(reset: false);

        CamusException ex = await RunQueryAsync(server.Endpoint);

        Assert.Equal("CADB0000", ex.Code);
        Assert.Contains(server.RequestLines, line => line.Contains("/execute-sql-query", StringComparison.Ordinal));
    }

    private static async Task<CamusException> RunQueryAsync(string endpoint)
    {
        using CamusConnection connection = new(new CamusConnectionStringBuilder($"Endpoint={endpoint};Database=test"));
        await using CamusCommand command = connection.CreateCamusCommand("SELECT n FROM t");

        return await Assert.ThrowsAsync<CamusException>(async () =>
        {
            await using (await command.ExecuteReaderAsync()) { }
        });
    }

    /// <summary>A port on the loopback address on which no process listens.</summary>
    private static int FreePort()
    {
        TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>
    /// Accepts each connection, reads the whole request, and then ends the connection with no response:
    /// with a reset (RST) or with a normal close (FIN).
    /// </summary>
    private sealed class LosingServer : IAsyncDisposable
    {
        private readonly TcpListener listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource stop = new();
        private readonly Task loop;
        private readonly bool reset;

        public LosingServer(bool reset)
        {
            this.reset = reset;
            listener.Start();
            Endpoint = $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";
            loop = AcceptAsync();
        }

        public string Endpoint { get; }

        public System.Collections.Concurrent.ConcurrentQueue<string> RequestLines { get; } = new();

        private async Task AcceptAsync()
        {
            try
            {
                while (!stop.IsCancellationRequested)
                {
                    using TcpClient client = await listener.AcceptTcpClientAsync(stop.Token).ConfigureAwait(false);

                    RequestLines.Enqueue(await ReadRequestAsync(client.GetStream(), stop.Token).ConfigureAwait(false));

                    if (reset)
                        client.Client.LingerState = new LingerOption(true, 0);

                    client.Close();
                }
            }
            catch (OperationCanceledException)
            {
            }
        }

        /// <summary>Reads the headers and the body that <c>Content-Length</c> announces, and returns the request line.</summary>
        private static async Task<string> ReadRequestAsync(NetworkStream stream, CancellationToken cancellationToken)
        {
            List<byte> received = [];
            byte[] buffer = new byte[4096];
            int headerEnd = -1;
            int contentLength = 0;

            while (true)
            {
                int read = await stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
                if (read == 0)
                    break;

                received.AddRange(buffer.AsSpan(0, read));

                if (headerEnd < 0)
                {
                    string text = Encoding.ASCII.GetString(received.ToArray());
                    headerEnd = text.IndexOf("\r\n\r\n", StringComparison.Ordinal);
                    if (headerEnd < 0)
                        continue;

                    foreach (string line in text[..headerEnd].Split("\r\n"))
                    {
                        if (line.StartsWith("Content-Length:", StringComparison.OrdinalIgnoreCase))
                            contentLength = int.Parse(line["Content-Length:".Length..].Trim(), System.Globalization.CultureInfo.InvariantCulture);
                    }
                }

                if (received.Count >= headerEnd + 4 + contentLength)
                    break;
            }

            string all = Encoding.ASCII.GetString(received.ToArray());
            int lineEnd = all.IndexOf("\r\n", StringComparison.Ordinal);
            return lineEnd < 0 ? all : all[..lineEnd];
        }

        public async ValueTask DisposeAsync()
        {
            stop.Cancel();
            listener.Stop();
            await loop.ConfigureAwait(false);
            stop.Dispose();
        }
    }
}
