# Connecting with CamusDB.Client

How to open a connection, the connection string keys, and how the string is parsed.

## Installation

```shell
dotnet add package CamusDB.Client
```

Or, in the Visual Studio Package Manager Console:

```shell
Install-Package CamusDB.Client
```

### Supported target frameworks

`CamusDB.Client`, `CamusDB.Dapper`, `CamusDB.OpenTelemetry` and `CamusDB.EntityFrameworkCore` have a `net10.0` build and a `net11.0` build. NuGet picks the build from the target framework of your project:

| Your project targets | Build |
| --- | --- |
| `net10.0` | `net10.0` |
| `net11.0` or later | `net11.0`, compiled with runtime async |

- Releases up to 0.20.2 also have `net8.0` and `net9.0` builds. Later releases do not. On a project that targets `net8.0` or `net9.0`, a later release fails the restore with `NU1202` (package not compatible). Keep 0.20.2 on that project, or move the project to .NET 10 or later.
- For the EF Core version of each build, see [EF Core: supported versions](../efcore/configuration.md#supported-versions).

### Runtime async

The `net11.0` build is compiled with runtime async, a .NET 11 feature. The .NET 11 runtime suspends and resumes each async method of the driver itself. The compiler does not generate a state machine class for the method. The runtime allocates less memory on an `await` that suspends, and it does not save and restore the `ExecutionContext` when there is nothing to restore.

Your code does not change:

- The methods return the same `Task` and `ValueTask` types.
- `ConfigureAwait(false)`, `AsyncLocal<T>` and `Activity.Current` work the same. Thus the trace of a statement still flows into its spans. See [OpenTelemetry](../opentelemetry.md).
- Your project does not need runtime async to use the `net11.0` build. Code with state machines and code with runtime async call each other with no change.
- Exception stack traces are the same. Live stack traces, for example in a profiler, in the debugger or from `new StackTrace()`, show no `MoveNext` frames from the driver.

To use runtime async in your own `net11.0` project, add this to the project file:

```xml
<PropertyGroup>
  <Features>$(Features);runtime-async=on</Features>
</PropertyGroup>
```

The `net10.0` build keeps the state machines, because the .NET 10 runtime cannot run runtime async.

## Configuration

```csharp
using CamusDB.Client;

CamusConnectionStringBuilder builder = new("Endpoint=http://localhost:5095;Database=test");
await using CamusConnection connection = new(builder);

await connection.OpenAsync();
```

| Key | Default | Description |
| --- | --- | --- |
| `Endpoint` | required | Server URL, or a comma-separated pool. |
| `Database` | required for transactions | Database name sent with each statement, transaction and pipeline. `OpenAsync` does not need it, and a statement can go without it. See [Admin connection without a database](databases-and-ddl.md#admin-connection-without-a-database). `shop@v2` selects a [schema edition](schema-editions.md) of the database `shop`. |
| `Timeout` | `10` | Request timeout in seconds. `COMMIT` and `ROLLBACK` wait at least 20 s. See [When the answer to a COMMIT does not arrive](transactions.md#when-the-answer-to-a-commit-does-not-arrive). |
| `Protocol` | `rest` | `rest` or `grpc`. See [Transport](transport.md). |
| `HttpVersion` | `1.1` | Highest HTTP version for REST: `1.1`, `2` or `3`. See [HTTP/2 and HTTP/3](transport.md#http2-and-http3-over-rest). |
| `User` | | User to log in as. Aliases: `UserId`, `Uid`, `Username`. See [Authentication](authentication.md). |
| `Password` | | Password of `User`. Alias: `Pwd`. |
| `AccessToken` | | Bearer token from elsewhere, sent as is instead of logging in. |
| `TokenLifetime` | `600` | Seconds to reuse a token when the server reports no expiry. Renewed at 80%. |
| `MaxAutoPrepare` | `128` | Statements to keep prepared; `0` disables. See [Prepared statements](prepared-statements.md). |
| `AutoPrepareMinUsages` | `2` | Runs of the same SQL before it is prepared. |
| `ChannelPoolSize` | `8` | gRPC only: `BatchExecute` streams per endpoint. The stream count, not the number of connections, limits the statements that run at once. See [Stream pool](transport.md#stream-pool). |
| `CoalescingThreshold` | `10` | gRPC only: `1` disables coalescing. See [Stream pool](transport.md#stream-pool). |
| `CoalescingDelay` | `0` | gRPC only: coalescing wait in ms; `0` is off. |
| `RequestFrames` | `true` | gRPC only: send waiting operations as one message. Also gates [pipelined transactions](transactions.md#pipelined-transactions). See [Stream frames](transport.md#stream-frames). |
| `TraceQueryText` | `false` | SQL text on spans as `db.query.text`: `false` none, `true` as sent, `Sanitized` with literals replaced by `?`. See [OpenTelemetry](../opentelemetry.md). |
| `BackupEndpoint` | `Endpoint` | HTTP endpoint of the backup API; required with `Protocol=grpc`. See [Backups](backups.md). |
| `BackupTimeout` | `300` | Backup request timeout in seconds. |
| `AllowInsecureCredentials` | `false` | `true` allows credentials to a remote `http://` endpoint. See [TLS](authentication.md#tls). |
| `RoutingMode` | `Auto` | `Auto`, `Learned` or `Off`. See [Learned routing](learned-routing.md). |
| `RoutingNodes` | learned from replies | Map from server node identities to `Endpoint` members. |
| `RoutingMaxHintAge` | `5000` | Max ms to reuse a learned route. |
| `IsolationLevel`, `TransactionMode`, `Locking` | server default | Defaults for transactions and autocommit statements. See [Transactions](transactions.md#isolation-level-mode-and-optimistic-locking). |

An invalid value falls back to the default.

## Endpoint pool

With several endpoints, the client sends a statement to the node that leads its data once it has learned which one that is. See [Learned routing](learned-routing.md). Everything else uses round-robin (each request takes the next endpoint):

```csharp
CamusConnectionStringBuilder builder = new(
    "Endpoint=http://localhost:8082,http://localhost:8084,http://localhost:8086;Database=test");
```

An unreachable endpoint is skipped for 30 seconds. All connections with the same `Endpoint` value share the rotation and this health state, also under EF Core.

The error code tells you if the request left the client. REST and gRPC use the same codes:

- `CADB0001` (`CamusClientErrorCodes.EndpointUnreachable`): the client could not connect, so it did not send the request. You can send it again to another endpoint.
- `CADB0000`: the connection failed after the client sent the request. The result is not known. Do not run a commit again from `BEGIN`.

Up to client 0.21.3, REST gave `CADB0000` for a refused connection too.

## Parsing

- Keys are case-insensitive and trimmed.
- A repeated key throws `CADB0000`.
- An unquoted value is trimmed and ends at the next `;`.
- Quote a value (single or double quotes) to keep a `;` or spaces. Double the quote to include it.

```csharp
CamusConnectionStringBuilder builder = new(
    "Endpoint=https://db.example:5095;Database=test;User=app;Password='pa;ss''word'");
// Password is: pa;ss'word
```

## Logging and changing the string

`builder.ToString()` includes credentials. For logs, use `builder.ToRedactedString()` or `CamusConnectionStringBuilder.Redact(...)`, which mask `Password`, `Pwd` and `AccessToken`. EF Core debug info uses the redacted form.

Assigning a different connection string to a `CamusConnection` throws `NotSupportedException`. Create a new connection instead.
