# Learned routing

Send a statement directly to the node that leads its data. This removes one forward between nodes. It changes no result.

## How it works

1. A server can add routing advice to a reply: the identity of the node that leads the data of the statement, and the identity of the node that answered.
2. The driver maps the first identity to an endpoint.
3. The next runs of the same SQL text go to that endpoint.

List the nodes in `endpoint`. No other option is necessary:

```ts
const client = new CamusClient({
  endpoint: ['http://a:8082', 'http://b:8082', 'http://c:8082'],
  database: 'test',
});
```

## Modes

| `routingMode` | Behavior |
| --- | --- |
| `auto` (default) | On when there are 2 or more different endpoints: those that `routingNodes` maps, or those in `endpoint` when there is no `routingNodes`. |
| `learned` | On when `routingNodes` maps at least one identity. Without `routingNodes`, the same as `auto`. |
| `off` | Never on. `beginTransaction` sends `BEGIN` at once, and requests ask for no advice. |

Up to 0.18.2, routing was never on without `routingNodes`. Set `routingMode: 'off'` to keep that behavior.

## How the driver knows which endpoint reaches a node

Advice names a node, not an address. The driver knows which endpoint it called, and the reply says which node answered. So the driver learns the map from normal traffic, with no extra requests.

- A node is a destination after it answered once. Until then, statements use the endpoint pool.
- An endpoint that answers as different nodes, such as a load balancer, is not a destination for 60 seconds after each change. The endpoint pool still uses it.
- A server from before 2026-12-23 does not say which node answered. The driver then learns nothing, and statements use the endpoint pool. Set `routingNodes` for such a server.

To write the map yourself, set `routingNodes`. The driver then uses it as it is written, and learns no identities:

```ts
const client = new CamusClient({
  endpoint: ['http://a:8082', 'http://b:8082', 'http://c:8082'],
  database: 'test',
  routingNodes: {
    'camus-a:7070': 'http://a:8082',
    'camus-b:7070': 'http://b:8082',
    'camus-c:7070': 'http://c:8082',
  },
});
```

The driver ignores an entry whose address is not in `endpoint`. A node that the map leaves out is never a destination.

## Rules

- **Only listed endpoints.** The driver sends a request only to an endpoint in `endpoint`. A reply can say which node an endpoint reaches. It cannot add an address.
- **Cache key.** The driver keeps a route for each database, exact SQL text, and statement kind. A route for one SQL text never applies to another text.
- **Age.** A route is used for the shorter of the server's time and `routingMaxHintAgeMs`.
- **Size.** The cache holds 4096 routes and 4 MiB at most.
- **Transactions.** A transaction stays on the endpoint where it started.
- **Skipped endpoints.** A route to a skipped endpoint falls back to the endpoint pool.
- **No retries.** Routing adds no retry.

## Where a routed transaction starts

With routing on, `beginTransaction` sends nothing. The first statement of the transaction sends `BEGIN` to the learned endpoint of that statement. All later statements, and the commit or rollback, go to the same endpoint.

As a result:

- `txnIdPT`, `txnIdCounter`, and `transactionId` are zero until the first statement. `isStarted` tells you if the transaction started.
- A failure to begin comes from the first statement.

To pick the endpoint from a different statement, give it as `affinity`. Then `BEGIN` goes at once, to the learned endpoint of that statement:

```ts
const txn = await client.beginTransaction({ affinity: 'SELECT * FROM robots WHERE id = @id' });
```

## Diagnostics

- `client.learnedRouteCount`: the number of routes in the cache.
- `result.routingAdvice`: the advice that one statement got. `preferredNodeId` is the node that leads the data, and `answeringNodeId` is the node that answered.
