/**
 * Routing without a `routingNodes` map: the driver pairs each pool endpoint with the node that says it
 * answered, and routes to the leader that the advice names. Ported from the .NET client (ad1b302).
 */

import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { CamusTokenProvider } from '../src/auth/token-provider.js';
import { CamusClient } from '../src/client.js';
import type { CamusClientOptions } from '../src/config.js';
import { CamusEndpointPool } from '../src/endpoint-pool.js';
import { CamusPreparedStatementPolicy } from '../src/prepared/policy.js';
import type { CamusRoutingAdvice } from '../src/routing/advice.js';
import { makeRoutingAdvice, routingAdviceFromJson } from '../src/routing/advice.js';
import { CamusNodeIdentities } from '../src/routing/node-identities.js';
import { CamusRouteOpKind } from '../src/routing/route-cache.js';
import { CamusStatementRouter } from '../src/routing/router.js';
import { loadGrpc } from '../src/transport/grpc/proto.js';
import { CamusTransportPool } from '../src/transport/transport-pool.js';
import { FakeCamusServer } from './support/fake-server.js';

const SQL = 'UPDATE t SET a = 1 WHERE id = @id';

function prefer(leader: string, answering?: string): CamusRoutingAdvice {
  return makeRoutingAdvice({
    version: 1,
    disposition: 'prefer',
    preferredNodeId: leader,
    reuseScope: 'statementParametersIndependent',
    dependencyToken: 'token',
    maxAgeMs: 5000,
    reason: 'singleTableHash',
    answeringNodeId: answering,
  });
}

function clear(answering?: string): CamusRoutingAdvice {
  return makeRoutingAdvice({
    version: 1,
    disposition: 'clear',
    preferredNodeId: undefined,
    reuseScope: undefined,
    dependencyToken: undefined,
    maxAgeMs: 0,
    reason: 'ineligible',
    answeringNodeId: answering,
  });
}

/** A pool and a router that learns its map, on one clock that the test moves. */
class Deployment {
  now = 0;

  readonly pool: CamusEndpointPool;

  readonly router: CamusStatementRouter;

  constructor(...endpoints: string[]) {
    this.pool = new CamusEndpointPool(endpoints.join(','));
    this.pool.clock = () => this.now;
    this.router = new CamusStatementRouter(undefined, this.pool, 5000);
    this.router.clock = () => this.now;
  }

  select(sql = SQL): string | undefined {
    return this.router.selectEndpoint('db', sql, CamusRouteOpKind.NonQuery).endpoint;
  }

  reply(endpoint: string, advice: CamusRoutingAdvice, sql = SQL): void {
    const { revision } = this.router.selectEndpoint('db', sql, CamusRouteOpKind.NonQuery);

    this.router.learn('db', sql, CamusRouteOpKind.NonQuery, endpoint, advice, revision);
  }
}

describe('a router that learns its node map', () => {
  it('uses the leader as a destination only after the leader answered once', () => {
    const d = new Deployment('http://a', 'http://b', 'http://c');

    // A follower names the leader, which no endpoint is known to reach yet. Rotation goes on.
    d.reply('http://a', prefer('node-c', 'node-a'));
    expect(d.select()).toBeUndefined();

    d.reply('http://b', prefer('node-c', 'node-b'));
    expect(d.select()).toBeUndefined();

    d.reply('http://c', prefer('node-c', 'node-c'));
    expect(d.select()).toBe('http://c');
  });

  it('keeps a route to a node that did not answer yet, and uses it once it did', () => {
    const d = new Deployment('http://a', 'http://b');

    d.reply('http://a', prefer('node-b', 'node-a'));
    expect(d.router.learnedRouteCount).toBe(1);
    expect(d.select()).toBeUndefined();

    // Another statement teaches the identity. The route of the first one is usable now.
    d.reply('http://b', clear('node-b'), 'SELECT 1');
    expect(d.select()).toBe('http://b');
  });

  it('follows a leader that moved from the next reply', () => {
    const d = new Deployment('http://a', 'http://b');

    d.reply('http://b', prefer('node-a', 'node-b'));
    d.reply('http://a', prefer('node-a', 'node-a'));
    expect(d.select()).toBe('http://a');

    // The old leader answers, and names the new one.
    d.reply('http://a', prefer('node-b', 'node-a'));
    expect(d.select()).toBe('http://b');
  });

  it('leaves the rotation in charge when the server does not name itself', () => {
    const d = new Deployment('http://a', 'http://b');

    d.reply('http://a', prefer('node-b'));
    d.reply('http://b', prefer('node-b'));
    d.reply('http://b', prefer('node-b', ''));

    expect(d.select()).toBeUndefined();
  });

  it('never adds a destination from a reply', () => {
    const d = new Deployment('http://a', 'http://b');

    // An endpoint outside the pool, and a leader that no pool member reaches.
    d.reply('http://evil', prefer('node-evil', 'node-evil'));
    d.reply('http://a', prefer('node-evil', 'node-a'));
    expect(d.select()).toBeUndefined();

    // An identity that looks like an address is not dialed.
    d.reply('http://a', prefer('http://evil', 'node-a'));
    expect(d.select()).toBeUndefined();
  });

  it('does not use an endpoint that answers as several nodes', () => {
    const d = new Deployment('http://balancer', 'http://b');

    d.reply('http://balancer', prefer('node-a', 'node-a'));
    expect(d.select()).toBe('http://balancer');

    // The next reply comes from another node behind the same address.
    d.reply('http://balancer', prefer('node-c', 'node-c'));
    expect(d.select()).toBeUndefined();

    // The other pool member is not affected.
    d.reply('http://b', prefer('node-b', 'node-b'));
    expect(d.select()).toBe('http://b');
  });

  it('uses a replaced node again after the period', () => {
    const d = new Deployment('http://a', 'http://b');

    d.reply('http://a', prefer('node-a', 'node-a'));
    d.reply('http://a', prefer('node-a2', 'node-a2'));
    expect(d.select()).toBeUndefined();

    d.now += CamusNodeIdentities.AMBIGUITY_PERIOD_MS;
    d.reply('http://a', prefer('node-a2', 'node-a2'));
    expect(d.select()).toBe('http://a');
  });

  it('falls back to the rotation when the leader is unreachable', () => {
    const d = new Deployment('http://a', 'http://b');

    d.reply('http://b', prefer('node-b', 'node-b'));
    expect(d.select()).toBe('http://b');

    d.pool.markUnreachable('http://b');
    expect(d.select()).toBeUndefined();
  });

  it('uses another endpoint of the same node when the first is unreachable', () => {
    const d = new Deployment('http://a', 'http://a-alias');

    d.reply('http://a', prefer('node-a', 'node-a'));
    d.reply('http://a-alias', prefer('node-a', 'node-a'));
    expect(d.select()).toBe('http://a');

    d.pool.markUnreachable('http://a');
    expect(d.select()).toBe('http://a-alias');
  });

  it('still lets a route expire, and keeps the identity', () => {
    const d = new Deployment('http://a', 'http://b');

    d.reply('http://b', prefer('node-b', 'node-b'));
    d.now += 5000;
    expect(d.select()).toBeUndefined();

    // The identity outlives the route, so one reply from any node is enough to route again.
    d.reply('http://a', prefer('node-b', 'node-a'));
    expect(d.select()).toBe('http://b');
  });

  it('matches an endpoint without regard to case', () => {
    const d = new Deployment('http://Node-A', 'http://b');

    d.reply('http://node-a', prefer('node-a', 'node-a'));
    expect(d.select()).toBe('http://Node-A');
  });

  it('reads the answering node from REST, and declares it in the proto', async () => {
    expect(
      routingAdviceFromJson({ routing: { version: 1, answeringNodeId: 'camus-a:7070' } })?.answeringNodeId,
    ).toBe('camus-a:7070');
    expect(routingAdviceFromJson({ routing: { version: 1 } })?.answeringNodeId).toBeUndefined();

    const { definition } = await loadGrpc();
    const key = Object.keys(definition).find((name) => name.endsWith('RoutingAdvice'));
    const type = (definition[key!] as { type: { field: { name: string }[] } }).type;

    expect(type.field.map((field) => field.name)).toContain('answeringNodeId');
  });
});

describe('a client with only an endpoint list', () => {
  let nodes: FakeCamusServer[];

  let suffix = 0;

  beforeAll(async () => {
    nodes = await Promise.all([FakeCamusServer.start(), FakeCamusServer.start(), FakeCamusServer.start()]);
  });

  afterAll(async () => {
    await Promise.all(nodes.map((node) => node.stop()));
  });

  beforeEach(() => {
    CamusEndpointPool.resetShared();
    CamusTokenProvider.resetShared();
    CamusTransportPool.resetShared();
    CamusPreparedStatementPolicy.resetShared();
    CamusStatementRouter.resetShared();
    suffix++;

    for (const node of nodes) node.reset();
  });

  /** Each node answers as `node-<index>`, and names the last one as the leader. */
  function answerAsNodes(count: number): string[] {
    return nodes.slice(0, count).map((node, i) => {
      node.json('start-transaction', { status: 'ok', txnIdPT: 10 + i, txnIdCounter: 1 });
      node.json('commit-transaction', { status: 'ok' });
      node.json('execute-sql-non-query', {
        status: 'ok',
        rows: 1,
        routing: {
          version: 1,
          disposition: 'prefer',
          preferredNodeId: `node-${String(count - 1)}`,
          reuseScope: 'statementParametersIndependent',
          maxAgeMs: 5000,
          answeringNodeId: `node-${String(i)}`,
        },
      });

      return node.endpoint;
    });
  }

  function clientOf(endpoint: string[], options: Partial<CamusClientOptions> = {}): CamusClient {
    return new CamusClient({
      endpoint,
      database: `identities-${String(suffix)}`,
      timeoutSeconds: 5,
      maxAutoPrepare: 0,
      ...options,
    });
  }

  /** Where each of `count` transactions sent its `BEGIN`, as a position in `nodes`. */
  async function beginOrder(client: CamusClient, count: number): Promise<number[]> {
    const order: number[] = [];

    for (let i = 0; i < count; i++) {
      const before = nodes.map((node) => node.callCount('start-transaction'));

      await client.transaction((transaction) =>
        client.execute('UPDATE t SET a = 1', undefined, { transaction }),
      );

      order.push(nodes.findIndex((node, n) => node.callCount('start-transaction') > before[n]!));
    }

    return order;
  }

  it('settles its transactions on the leader', async () => {
    const client = clientOf(answerAsNodes(3));

    // One turn of the rotation meets every node. From then on each transaction begins on the leader.
    expect(await beginOrder(client, 6)).toEqual([0, 1, 2, 2, 2, 2]);
  });

  it('keeps the rotation when routing is off', async () => {
    const client = clientOf(answerAsNodes(2), { routingMode: 'off' });

    expect(await beginOrder(client, 4)).toEqual([0, 1, 0, 1]);
    expect(client.learnedRouteCount).toBe(0);
  });

  it('uses the map of the operator as it is written', async () => {
    const endpoints = answerAsNodes(2);

    // The map leaves out the leader. The replies name it, and the map wins: no route to it.
    const client = clientOf(endpoints, {
      routingMode: 'learned',
      routingNodes: { 'node-0': endpoints[0]! },
    });

    expect(await beginOrder(client, 4)).toEqual([0, 1, 0, 1]);
  });

  it.each(['auto', 'learned'] as const)('asks for no advice with one endpoint in mode %s', async (mode) => {
    const [endpoint] = answerAsNodes(1);

    // The same address written twice is still one endpoint.
    for (const list of [[endpoint!], [endpoint!, endpoint!]]) {
      await clientOf(list, { routingMode: mode }).execute('UPDATE t SET a = 1');
    }

    const bodies = nodes[0]!.requestsTo('execute-sql-non-query').map((request) => request.body);

    expect(bodies).toHaveLength(2);
    for (const body of bodies) expect(body).not.toHaveProperty('routingAcceptVersion');
  });
});
