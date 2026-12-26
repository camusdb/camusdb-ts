/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

import type { CamusEndpointPool } from '../endpoint-pool.js';

interface Member {
  readonly endpoint: string;
  nodeId: string | undefined;

  /** The monotonic time from which the identity is settled again. Zero, the initial value, is past. */
  ambiguousUntil: number;
}

/**
 * Which server node each endpoint of a pool reaches, learned from ordinary replies. The router uses
 * it in place of a `routingNodes` map when the configuration has none.
 *
 * **How an identity is learned.** A server that attaches routing advice also names itself in it
 * (`CamusRoutingAdvice.answeringNodeId`). The driver knows which endpoint it called, so each reply
 * pairs the two. Nothing is asked for, so this costs no round trip. An endpoint that did not answer
 * yet, or whose server does not name itself, has no identity, and only the pool's rotation reaches
 * it.
 *
 * **Only pool members are destinations.** A reply can say which node an endpoint reaches. It cannot
 * add an address, so a server can never steer traffic, or credentials, to a place that the operator
 * did not list.
 *
 * **An endpoint that answers as several nodes is not a destination.** That is a load balancer, and a
 * statement sent to it does not reach the node that the advice names. A changed identity therefore
 * sets the endpoint aside for `AMBIGUITY_PERIOD_MS`. A load balancer keeps changing, and stays aside.
 * A node that was replaced behind its address changes once, and is used again after the period. The
 * endpoint stays in the rotation all the time.
 */
export class CamusNodeIdentities {
  /** How long an endpoint is not a destination after it answered with a different identity. */
  static readonly AMBIGUITY_PERIOD_MS = 60_000;

  private readonly members: Member[];

  constructor(endpoints: readonly string[]) {
    this.members = endpoints.map((endpoint) => ({ endpoint, nodeId: undefined, ambiguousUntil: 0 }));
  }

  /**
   * Records that `endpoint` answered as `nodeId`. An endpoint outside the pool, and a reply without
   * an identity, change nothing.
   */
  observe(endpoint: string, nodeId: string | undefined, now: number): void {
    if (nodeId === undefined || nodeId.length === 0) return;

    const wanted = endpoint.toLowerCase();
    const member = this.members.find((candidate) => candidate.endpoint.toLowerCase() === wanted);

    if (member === undefined || member.nodeId === nodeId) return;

    if (member.nodeId !== undefined) {
      member.ambiguousUntil = now + CamusNodeIdentities.AMBIGUITY_PERIOD_MS;
    }

    member.nodeId = nodeId;
  }

  /**
   * The endpoint that reaches `nodeId`, or `undefined` when none is known, settled, and answering.
   * Several endpoints can reach one node, for example by two names of the same host. The first in
   * pool order that is not in quarantine is used.
   */
  endpointOf(nodeId: string, pool: CamusEndpointPool, now: number): string | undefined {
    return this.members.find(
      (member) =>
        member.nodeId === nodeId && now >= member.ambiguousUntil && !pool.isQuarantined(member.endpoint),
    )?.endpoint;
  }
}
