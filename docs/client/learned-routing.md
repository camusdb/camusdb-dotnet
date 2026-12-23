# Learned routing

The driver can learn which node leads (coordinates) the data of a statement and send the statement there, saving a forwarding hop. This changes only latency: never results, isolation or commits.

A server with `sql_routing_advice_enabled` (on by default) adds this advice to SQL responses.

List the nodes in `Endpoint`. No other key is needed:

```csharp
CamusConnectionStringBuilder builder = new(
    "Endpoint=http://a:5095,http://b:5095,http://c:5095;Database=test");
```

## Configuration

| `RoutingMode` | Routing is on when |
| --- | --- |
| `Auto` (default) | There are 2 or more distinct endpoints: those that `RoutingNodes` maps, or those in `Endpoint` when there is no `RoutingNodes`. |
| `Learned` | `RoutingNodes` maps 1 or more endpoints. Without `RoutingNodes`, the same as `Auto`. |
| `Off` | Never. `BEGIN` is sent at once and requests ask for no advice. |

## How the driver knows which endpoint reaches a node

Advice names a node, not an address. Each reply with advice also says which node answered, so the driver learns which endpoint reaches which node from normal traffic, without extra requests.

- A node is a destination after it has answered once. Until then, statements use rotation.
- The driver routes only to addresses in `Endpoint`. A reply cannot add one.
- An address that answers as different nodes, such as a load balancer, stops being a destination for 60 seconds after each change. Rotation still uses it.
- Servers that do not report which node answered give the driver nothing to learn from. Statements use rotation, or `RoutingNodes` if you set it.

Set `RoutingNodes` to write the map yourself. The driver then uses it as written and learns no identities:

```csharp
CamusConnectionStringBuilder builder = new(
    "Endpoint=http://a:5095,http://b:5095,http://c:5095;Database=test;" +
    "RoutingNodes='camus-a:7070=http://a:5095,camus-b:7070=http://b:5095,camus-c:7070=http://c:5095'");
```

Each entry maps a server node identity (`host:port`) to an address in `Endpoint`; other addresses are ignored. Quote the value, because it contains `=`.

## What is learned

- Advice is stored per database, exact SQL text and statement kind. It never applies to other SQL text, so parameterized and prepared statements benefit most.
- A route expires after the smaller of the server's `maxAgeMs` and `RoutingMaxHintAge`.
- The store holds at most 4096 entries or 4 MiB.
- Connections with the same endpoints and routing settings share it, also under EF Core.

## Precedence

- A transaction stays on the endpoint where it started.
- A route to an unreachable endpoint falls back to rotation.
- Routing adds no retries.

## Where a transaction starts

With routing off, `BeginTransaction` sends `BEGIN` at once, on rotation.

With routing on, `BeginTransaction` sends nothing. The first statement starts the transaction on its learned endpoint, and the rest of the transaction stays there. To use a later statement's endpoint instead, pass its exact SQL as `CamusTransactionOptions.Affinity`; `BEGIN` is then sent at once.

### What the deferral changes for a caller

- `TxnIdPT`, `TxnIdCounter` and `TransactionId` are zero until the first statement. Check `IsStarted`.
- A `BEGIN` failure is thrown by the first statement.
- A transaction with no statements starts at `Commit` or `Rollback`, on rotation.
- Set isolation and locking with `BeginTransactionAsync(CamusTransactionOptions)` or connection string defaults. A first `SET TRANSACTION` statement has no advice, so the transaction starts on rotation.

## Compatibility and diagnostics

Older servers ignore routing, and the driver works unchanged. `CamusCommand.LastRoutingAdvice` shows the latest advice. Eligible statements and the wire format are in the server's `docs/sql-routing-advice.md`.
