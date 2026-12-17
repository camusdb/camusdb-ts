import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { credentialsFromPassword, credentialsFromToken, NO_CREDENTIALS } from '../src/auth/credentials.js';
import type { CamusLoginClient, CamusLoginResult } from '../src/auth/login-client.js';
import { RestLoginClient } from '../src/auth/rest-login-client.js';
import type { CamusRenewalTimers } from '../src/auth/token-provider.js';
import {
  BACKGROUND_RENEWAL_RETRY_DELAY_MS,
  CamusTokenProvider,
  MAX_REFUSAL_HOLD_MS,
  MAX_REPORTED_TOKEN_LIFETIME_MS,
} from '../src/auth/token-provider.js';
import { CamusError } from '../src/errors.js';
import { AuthenticatingTransport } from '../src/transport/authenticating-transport.js';
import type { CamusTransport, DdlTransportResult, TransportSqlRequest } from '../src/transport/transport.js';
import { CamusResultSet } from '../src/result-set.js';
import { CamusProtocol } from '../src/config.js';
import { FakeCamusServer, respondJson } from './support/fake-server.js';

/** A login client that records what it was asked and answers from a script. */
class ScriptedLoginClient implements CamusLoginClient {
  logins = 0;
  logouts = 0;
  lastLogout: string | undefined;

  private nextToken = 1;

  constructor(private readonly expiresInMs?: number) {}

  async login(): Promise<CamusLoginResult> {
    this.logins++;

    const result: CamusLoginResult = {
      token: `token-${String(this.nextToken++)}`,
      ...(this.expiresInMs === undefined ? {} : { expiresInMs: this.expiresInMs }),
    };

    // A real login is a round trip; yielding here is what lets the single-flight test race.
    await new Promise((resolve) => setTimeout(resolve, 5));

    return result;
  }

  async logout(_endpoint: string, token: string): Promise<void> {
    this.logouts++;
    this.lastLogout = token;
  }
}

/** A login client whose token names the user, and whose round trip takes that user's own time. */
class PerUserLoginClient implements CamusLoginClient {
  logins = 0;

  constructor(private readonly delaysMs: Record<string, number>) {}

  async login(_endpoint: string, user: string): Promise<CamusLoginResult> {
    this.logins++;

    await new Promise((resolve) => setTimeout(resolve, this.delaysMs[user] ?? 1));

    return { token: `token-for-${user}` };
  }

  async logout(): Promise<void> {
    // The race tests never revoke a token.
  }
}

/** Waits until the login in flight, a background renewal included, settled. */
async function settled(auth: CamusTokenProvider): Promise<void> {
  while (auth.loginInFlight) await new Promise((resolve) => setTimeout(resolve, 1));
}

/** Renewal timers that never fire, for the tests that are not about the timer. */
const INERT_TIMERS: CamusRenewalTimers = { set: () => undefined, clear: () => undefined };

/**
 * A clock whose timers fire only when `advance` passes their due time. Each timer fires with the
 * clock set to its due time, in the order of the due times. The provider sets one-shot timers only.
 */
class FakeClock implements CamusRenewalTimers {
  now = 0;

  private readonly timers = new Map<number, { due: number; callback: () => void }>();

  private nextId = 1;

  set(callback: () => void, delayMs: number): unknown {
    const id = this.nextId++;
    this.timers.set(id, { due: this.now + delayMs, callback });
    return id;
  }

  clear(handle: unknown): void {
    this.timers.delete(handle as number);
  }

  /** The time from now to each timer that is set. */
  get pendingDelays(): number[] {
    return [...this.timers.values()].map((timer) => timer.due - this.now);
  }

  advance(ms: number): void {
    const target = this.now + ms;

    for (;;) {
      let next: [number, { due: number; callback: () => void }] | undefined;

      for (const entry of this.timers) {
        if (entry[1].due <= target && (next === undefined || entry[1].due < next[1].due)) next = entry;
      }

      if (next === undefined) break;

      this.timers.delete(next[0]);
      this.now = next[1].due;
      next[1].callback();
    }

    this.now = target;
  }

  attach(auth: CamusTokenProvider): CamusTokenProvider {
    auth.clock = () => this.now;
    auth.timers = this;
    return auth;
  }
}

function provider(
  client: CamusLoginClient,
  credentials = credentialsFromPassword('app', 'secret'),
  lifetimeMs = 600_000,
): CamusTokenProvider {
  const auth = new CamusTokenProvider({
    credentials,
    resolveLoginClient: () => client,
    resolveEndpoint: () => 'http://localhost:8082',
    resolveTimeoutSeconds: () => 5,
    lifetimeMs,
  });

  auth.timers = INERT_TIMERS;
  return auth;
}

describe('CamusTokenProvider', () => {
  it('reports nothing when nothing is configured', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client, NO_CREDENTIALS);

    expect(auth.isEnabled).toBe(false);
    expect(await auth.getToken()).toBeUndefined();
    expect(client.logins).toBe(0);
  });

  it('mints a token on first use and reuses it', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    expect(await auth.getToken()).toBe('token-1');
    expect(await auth.getToken()).toBe('token-1');
    expect(client.logins).toBe(1);
    expect(auth.currentToken).toBe('token-1');
  });

  it('performs one login for many concurrent callers', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    const tokens = await Promise.all([auth.getToken(), auth.getToken(), auth.getToken()]);

    expect(tokens).toEqual(['token-1', 'token-1', 'token-1']);
    expect(client.logins).toBe(1);
  });

  it('caps a lifetime the server reported at one day', async () => {
    const tenYears = 10 * 365 * MAX_REPORTED_TOKEN_LIFETIME_MS;
    const client = new ScriptedLoginClient(tenYears);
    const auth = provider(client);

    let now = 0;
    auth.clock = () => now;

    expect(await auth.getToken()).toBe('token-1');

    now = MAX_REPORTED_TOKEN_LIFETIME_MS * 0.8 + 1;
    expect(await auth.getToken()).toBe('token-1');
    expect(auth.loginInFlight).toBe(true);

    await settled(auth);

    expect(await auth.getToken()).toBe('token-2');
  });

  it('renews in the background at 80% of the lifetime the server reported', async () => {
    const client = new ScriptedLoginClient(1000);
    const auth = provider(client);

    let now = 0;
    auth.clock = () => now;

    expect(await auth.getToken()).toBe('token-1');

    now = 799;
    expect(await auth.getToken()).toBe('token-1');
    expect(auth.loginInFlight).toBe(false);

    // Past the renewal point the caller gets the current token at once, and one login starts.
    now = 801;
    expect(await auth.getToken()).toBe('token-1');
    expect(auth.loginInFlight).toBe(true);
    expect(await auth.getToken()).toBe('token-1');

    await settled(auth);

    expect(await auth.getToken()).toBe('token-2');
    expect(client.logins).toBe(2);
  });

  it('waits for a login once the token reached 95% of the reported lifetime', async () => {
    const client = new ScriptedLoginClient(1000);
    const auth = provider(client);

    let now = 0;
    auth.clock = () => now;

    await auth.getToken();

    now = 949;
    expect(auth.currentToken).toBe('token-1');

    // No renewal ran in time: the old token is not sent any more, and the caller waits.
    now = 951;
    expect(await auth.getToken()).toBe('token-2');
    expect(client.logins).toBe(2);
  });

  it('falls back to its own lifetime when the server reports none, and never sends a token past it', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    let now = 0;
    auth.clock = () => now;

    await auth.getToken();

    now = 479_999;
    expect(await auth.getToken()).toBe('token-1');
    expect(auth.loginInFlight).toBe(false);

    now = 480_001;
    expect(await auth.getToken()).toBe('token-1');
    expect(auth.loginInFlight).toBe(true);
    await settled(auth);

    // The renewed token counts from the login that minted it.
    now = 480_001 + 599_999;
    expect(await auth.getToken()).toBe('token-2');

    now = 480_001 + 600_001;
    expect(await auth.getToken()).toBe('token-3');
    expect(client.logins).toBe(3);
  });

  it('keeps the old token after a failed background renewal, and tries again after the delay', async () => {
    let logins = 0;
    let fail = false;

    const client: CamusLoginClient = {
      async login() {
        logins++;
        await new Promise((resolve) => setTimeout(resolve, 1));
        if (fail) throw new CamusError('CADB0518', 'rate limited');
        return { token: `token-${String(logins)}`, expiresInMs: 1000 };
      },
      async logout() {},
    };

    const auth = provider(client);

    // This test is about the renewal delay, not about the busy-login retry.
    auth.busyLoginRetryDelaysMs = [];

    let now = 0;
    auth.clock = () => now;

    await auth.getToken();

    fail = true;
    now = 801;
    expect(await auth.getToken()).toBe('token-1');
    await settled(auth);
    expect(logins).toBe(2);

    // Inside the delay no statement starts another login.
    now = 802;
    expect(await auth.getToken()).toBe('token-1');
    expect(auth.loginInFlight).toBe(false);
    expect(logins).toBe(2);

    // After the delay the next statement starts one. Before it, the token expired at 950 on this
    // clock, so the delay is cut short here to see the retry while the token is still valid.
    (auth as unknown as { renewalRetryAfter: number }).renewalRetryAfter = 900;
    fail = false;
    now = 901;
    expect(await auth.getToken()).toBe('token-1');
    await settled(auth);

    expect(await auth.getToken()).toBe('token-3');
  });

  it('sends a login that the server refused as busy again, up to three times', async () => {
    let logins = 0;

    const client: CamusLoginClient = {
      async login() {
        logins++;
        if (logins <= 3) throw new CamusError('CADB0518', 'busy');
        return { token: `token-${String(logins)}` };
      },
      async logout() {},
    };

    const auth = provider(client);
    auth.busyLoginRetryDelaysMs = [0, 0, 0];

    expect(await auth.getToken()).toBe('token-4');
    expect(logins).toBe(4);
  });

  it('passes the busy refusal to the caller after the last retry', async () => {
    let logins = 0;

    const client: CamusLoginClient = {
      async login() {
        logins++;
        throw new CamusError('CADB0518', 'busy');
      },
      async logout() {},
    };

    const auth = provider(client);
    auth.busyLoginRetryDelaysMs = [0, 0, 0];

    await expect(auth.getToken()).rejects.toMatchObject({ code: 'CADB0518' });
    expect(logins).toBe(4);
  });

  it('does not send again a login that failed for another reason', async () => {
    let logins = 0;

    const client: CamusLoginClient = {
      async login() {
        logins++;
        throw new CamusError('CADB0516', 'bad password');
      },
      async logout() {},
    };

    const auth = provider(client);
    auth.busyLoginRetryDelaysMs = [0, 0, 0];

    await expect(auth.getToken()).rejects.toMatchObject({ code: 'CADB0516' });
    expect(logins).toBe(1);
  });

  it('stops the wait before a new attempt when the signal ends', async () => {
    let logins = 0;

    const client: CamusLoginClient = {
      async login() {
        logins++;
        throw new CamusError('CADB0518', 'busy');
      },
      async logout() {},
    };

    const auth = provider(client);
    auth.busyLoginRetryDelaysMs = [60_000];

    const controller = new AbortController();
    const pending = auth.getToken(controller.signal);

    await new Promise((resolve) => setTimeout(resolve, 5));
    controller.abort(new Error('stopped'));

    await expect(pending).rejects.toThrow('stopped');
    expect(logins).toBe(1);
  });

  it('lets a caller whose token expired join the background renewal in flight', async () => {
    const client = new ScriptedLoginClient(1000);
    const auth = provider(client);

    let now = 0;
    auth.clock = () => now;

    await auth.getToken();

    now = 801;
    expect(await auth.getToken()).toBe('token-1');

    now = 951;
    expect(await auth.getToken()).toBe('token-2');
    expect(client.logins).toBe(2);
  });

  it('mints a new token after the one it held was rejected', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    await auth.getToken();
    auth.invalidate('token-1');

    expect(await auth.getToken()).toBe('token-2');
  });

  it('keeps a token a concurrent caller already replaced', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    await auth.getToken();
    auth.invalidate('token-1');
    await auth.getToken();

    // A late rejection of the first token must not discard the second.
    auth.invalidate('token-1');

    expect(auth.currentToken).toBe('token-2');
  });

  it('uses a directly supplied token as written and never renews it', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client, credentialsFromToken('supplied'));

    expect(auth.canRenew).toBe(false);
    expect(await auth.getToken()).toBe('supplied');

    auth.invalidate('supplied');

    // Invalidation does nothing, because there is no password to mint a replacement with.
    expect(await auth.getToken()).toBe('supplied');
    expect(client.logins).toBe(0);
  });

  it('reports a clear failure when a supplied token is rejected and cannot be replaced', async () => {
    const client = new ScriptedLoginClient();

    const auth = new CamusTokenProvider({
      credentials: { accessToken: 'supplied' },
      resolveLoginClient: () => client,
      resolveEndpoint: () => 'http://localhost:8082',
      resolveTimeoutSeconds: () => 5,
    });

    const now = 0;
    auth.clock = () => now;

    // Force the cache past its deadline without a password to renew with.
    (auth as unknown as { expiresAt: number }).expiresAt = -1;

    await expect(auth.getToken()).rejects.toMatchObject({ code: 'CADB0516' });
  });

  it('switches identity on an explicit login', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client, NO_CREDENTIALS);

    expect(await auth.login('app', 'secret')).toBe('token-1');
    expect(auth.isEnabled).toBe(true);
    expect(await auth.getToken()).toBe('token-1');
  });

  it('does not cache a token minted with the credentials a login replaced', async () => {
    // The first login is the slow one, so it finishes after the login that replaced it.
    const client = new PerUserLoginClient({ app: 20, other: 1 });
    const auth = provider(client);

    const first = auth.getToken();
    const second = auth.login('other', 'secret');

    await expect(second).resolves.toBe('token-for-other');
    await expect(first).resolves.toBe('token-for-app');

    // The caller that asked for the first token still receives it. It is not the cached one.
    expect(auth.currentToken).toBe('token-for-other');
    expect(await auth.getToken()).toBe('token-for-other');
    expect(client.logins).toBe(2);
  });

  it('joins the newer login rather than starting a third', async () => {
    // Here the first login is the fast one: it settles while the login that replaced it runs.
    const client = new PerUserLoginClient({ app: 1, other: 20 });
    const auth = provider(client);

    const first = auth.getToken();
    const second = auth.login('other', 'secret');

    await expect(first).resolves.toBe('token-for-app');

    const third = auth.getToken();

    await expect(second).resolves.toBe('token-for-other');
    await expect(third).resolves.toBe('token-for-other');
    expect(client.logins).toBe(2);
  });

  it('revokes the token it holds and keeps the credentials', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    await auth.getToken();
    await auth.logout();

    expect(client.logouts).toBe(1);
    expect(client.lastLogout).toBe('token-1');
    expect(auth.currentToken).toBeUndefined();

    // A later statement authenticates again on its own.
    expect(await auth.getToken()).toBe('token-2');
  });

  it('does nothing on a logout with no token', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    await auth.logout();

    expect(client.logouts).toBe(0);
  });

  it('hashes its sharing key rather than holding the password', () => {
    const key = CamusTokenProvider.sharingKey(credentialsFromPassword('app', 'secret'), 'http://a|rest');

    expect(key).toMatch(/^[0-9a-f]{64}$/);
    expect(key).not.toContain('secret');

    expect(CamusTokenProvider.sharingKey(credentialsFromPassword('app', 'secret'), 'http://a|rest')).toBe(
      key,
    );
    expect(CamusTokenProvider.sharingKey(credentialsFromPassword('app', 'other'), 'http://a|rest')).not.toBe(
      key,
    );
    expect(CamusTokenProvider.sharingKey(credentialsFromPassword('app', 'secret'), 'http://b|rest')).not.toBe(
      key,
    );
  });
});

// The background renewal used to start only when a statement arrived between 80% and 95% of the
// token lifetime: a 135-second window with the server default of 15 minutes. When no statement
// arrived in that window, the token expired, and the next statement waited for a blocking login.
// Now a timer starts the renewal at the renewal point of each token. The .NET driver has the same
// rules from 0.19.5 (323d610).
describe('the renewal timer', () => {
  it('renews a used token at its renewal point without a statement', async () => {
    const client = new ScriptedLoginClient(1000);
    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    expect(await auth.getToken()).toBe('token-1');
    expect(clock.pendingDelays).toEqual([800]);

    // 80% of the lifetime, and no statement arrives.
    clock.advance(800);
    expect(auth.loginInFlight).toBe(true);
    await settled(auth);
    expect(client.logins).toBe(2);

    // Past 95% of the first token's lifetime, a statement takes the renewed token and does not wait.
    clock.advance(151);
    expect(await auth.getToken()).toBe('token-2');
    expect(auth.loginInFlight).toBe(false);
    expect(client.logins).toBe(2);

    // That statement used token-2, so the timer renews it at its own renewal point.
    clock.advance(649);
    await settled(auth);
    expect(client.logins).toBe(3);
    expect(await auth.getToken()).toBe('token-3');
  });

  it('lets a token that served no statement expire', async () => {
    const client = new ScriptedLoginClient(1000);
    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    expect(await auth.getToken()).toBe('token-1');

    clock.advance(800);
    await settled(auth);
    expect(client.logins).toBe(2);

    // No statement took token-2, so its renewal point passes without a login.
    clock.advance(800);
    expect(auth.loginInFlight).toBe(false);
    expect(client.logins).toBe(2);
    expect(clock.pendingDelays).toEqual([]);

    // After it expires, the next statement waits for a login.
    clock.advance(200);
    expect(await auth.getToken()).toBe('token-3');
    expect(client.logins).toBe(3);
  });

  it('tries a failed renewal again after the retry delay', async () => {
    let logins = 0;
    let fail = false;

    const client: CamusLoginClient = {
      async login() {
        logins++;
        await new Promise((resolve) => setTimeout(resolve, 1));
        if (fail) throw new CamusError('CADB0000', 'The server is down.');
        return { token: `token-${String(logins)}`, expiresInMs: 100_000 };
      },
      async logout() {},
    };

    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    expect(await auth.getToken()).toBe('token-1');

    fail = true;
    clock.advance(80_000);
    await settled(auth);
    expect(logins).toBe(2);
    expect(auth.currentToken).toBe('token-1');
    expect(clock.pendingDelays).toEqual([BACKGROUND_RENEWAL_RETRY_DELAY_MS]);

    fail = false;
    clock.advance(BACKGROUND_RENEWAL_RETRY_DELAY_MS);
    await settled(auth);
    expect(logins).toBe(3);
    expect(auth.currentToken).toBe('token-3');
  });

  it('does not log in after a logout', async () => {
    const client = new ScriptedLoginClient(1000);
    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    expect(await auth.getToken()).toBe('token-1');
    await auth.logout();

    clock.advance(800);
    expect(auth.loginInFlight).toBe(false);
    expect(client.logins).toBe(1);
  });

  it('does not log in after the token was rejected', async () => {
    const client = new ScriptedLoginClient(1000);
    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    expect(await auth.getToken()).toBe('token-1');
    auth.invalidate('token-1');

    clock.advance(800);
    expect(auth.loginInFlight).toBe(false);
    expect(client.logins).toBe(1);
  });

  it('renews against the configured lifetime when the server reports none', async () => {
    const client = new ScriptedLoginClient();
    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    expect(await auth.getToken()).toBe('token-1');

    // 80% of the 600-second lifetime.
    clock.advance(479_999);
    expect(client.logins).toBe(1);

    clock.advance(1);
    await settled(auth);
    expect(client.logins).toBe(2);
  });

  it('renews a token of an explicit login that a statement used', async () => {
    const client = new ScriptedLoginClient(1000);
    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    expect(await auth.login('app', 'secret')).toBe('token-1');

    clock.advance(800);
    await settled(auth);
    expect(client.logins).toBe(2);
  });

  it('sets a renewal point beyond the longest timer delay in steps', async () => {
    const MAX_TIMER_DELAY_MS = 2_147_483_647;
    const DAY_MS = 24 * 60 * 60 * 1000;

    const client = new ScriptedLoginClient();
    const clock = new FakeClock();
    const auth = clock.attach(provider(client, credentialsFromPassword('app', 'secret'), 40 * DAY_MS));

    expect(await auth.getToken()).toBe('token-1');

    // 80% of 40 days is 32 days, which is longer than setTimeout allows. A longer delay fires at
    // once, so the timer waits for the longest delay, and then for the rest.
    expect(clock.pendingDelays).toEqual([MAX_TIMER_DELAY_MS]);

    clock.advance(MAX_TIMER_DELAY_MS);
    expect(auth.loginInFlight).toBe(false);
    expect(clock.pendingDelays).toEqual([32 * DAY_MS - MAX_TIMER_DELAY_MS]);

    clock.advance(32 * DAY_MS - MAX_TIMER_DELAY_MS);
    await settled(auth);
    expect(client.logins).toBe(2);
  });

  it('does not keep the process alive', async () => {
    const client = new ScriptedLoginClient(1000);
    const auth = new CamusTokenProvider({
      credentials: credentialsFromPassword('app', 'secret'),
      resolveLoginClient: () => client,
      resolveEndpoint: () => 'http://localhost:8082',
      resolveTimeoutSeconds: () => 5,
    });

    await auth.getToken();

    const timer = (auth as unknown as { renewalTimer: { hasRef(): boolean } }).renewalTimer;

    expect(timer.hasRef()).toBe(false);

    await auth.logout();
  });
});

/** Refuses the next `limited` logins by the rate limit, with a retry time, and then mints tokens. */
class RateLimitedLoginClient implements CamusLoginClient {
  logins = 0;

  private minted = 0;

  constructor(
    public limited: number,
    public retryAfterMs: number,
    private readonly expiresInMs?: number,
  ) {}

  async login(): Promise<CamusLoginResult> {
    this.logins++;

    await new Promise((resolve) => setTimeout(resolve, 1));

    if (this.limited > 0) {
      this.limited--;
      throw new CamusError('CADB0518', 'Too many authentication attempts for this account; retry later', {
        retryAfterMs: this.retryAfterMs,
      });
    }

    return { token: `token-${String(++this.minted)}`, expiresInMs: this.expiresInMs };
  }

  async logout(): Promise<void> {
    // These tests never revoke a token.
  }
}

describe('a login that the rate limit refused', () => {
  const WINDOW_LEFT = 30_000;

  // The hold ends at most a tenth after the retry time. One second more is past it for any jitter.
  const PAST_THE_HOLD = WINDOW_LEFT * 1.1 + 1000;

  function limited(client: CamusLoginClient): { auth: CamusTokenProvider; clock: FakeClock } {
    const clock = new FakeClock();
    const auth = clock.attach(provider(client));

    auth.busyLoginRetryDelaysMs = [0, 0, 0];

    return { auth, clock };
  }

  async function refusalOf(auth: CamusTokenProvider): Promise<CamusError> {
    return auth.getToken().then(
      () => {
        throw new Error('The login was not refused.');
      },
      (error: unknown) => error as CamusError,
    );
  }

  it('is not sent again until its retry time', async () => {
    const client = new RateLimitedLoginClient(1, WINDOW_LEFT);
    const { auth, clock } = limited(client);

    const first = await refusalOf(auth);

    expect(first).toMatchObject({ code: 'CADB0518', retryAfterMs: WINDOW_LEFT });
    expect(client.logins).toBe(1); // no quick retries: they cannot clear a rate limit

    clock.advance(10_000);

    const held = await refusalOf(auth);

    expect(held).toBeInstanceOf(CamusError);
    expect(held).not.toBe(first);
    expect(held.code).toBe('CADB0518');
    expect(held.message).toBe(first.message);
    expect(held.retryAfterMs).toBeGreaterThanOrEqual(WINDOW_LEFT - 10_000);
    expect(held.retryAfterMs).toBeLessThanOrEqual(WINDOW_LEFT * 1.1 - 10_000);
    expect(client.logins).toBe(1); // the held refusal sent no login

    clock.advance(PAST_THE_HOLD);

    expect(await auth.getToken()).toBe('token-1');
    expect(client.logins).toBe(2);
  });

  it('gives the refusal to every concurrent caller, with one login', async () => {
    const client = new RateLimitedLoginClient(Number.MAX_SAFE_INTEGER, WINDOW_LEFT);
    const { auth } = limited(client);

    const refusals = await Promise.all(Array.from({ length: 16 }, () => refusalOf(auth)));

    expect(refusals.map((refusal) => refusal.code)).toEqual(Array(16).fill('CADB0518'));
    expect(client.logins).toBe(1);
  });

  it('is not held when the refusal carries no retry time, as for a busy server', async () => {
    let logins = 0;

    const { auth } = limited({
      async login() {
        logins++;
        if (logins <= 4) throw new CamusError('CADB0518', 'Authentication is busy; retry shortly');
        return { token: 'token-1' };
      },
      async logout() {},
    });

    expect((await refusalOf(auth)).retryAfterMs).toBeUndefined();
    expect(logins).toBe(4);

    expect(await auth.getToken()).toBe('token-1');
    expect(logins).toBe(5);
  });

  it('is held for a bounded time, whatever retry time the server sends', async () => {
    const client = new RateLimitedLoginClient(1, 24 * 60 * 60 * 1000);
    const { auth, clock } = limited(client);

    await refusalOf(auth);

    clock.advance(MAX_REFUSAL_HOLD_MS - 1);
    await refusalOf(auth);
    expect(client.logins).toBe(1);

    clock.advance(MAX_REFUSAL_HOLD_MS * 0.1 + 1);
    expect(await auth.getToken()).toBe('token-1');
    expect(client.logins).toBe(2);
  });

  it('does not stop an explicit login, whose success ends the hold', async () => {
    const client = new RateLimitedLoginClient(1, WINDOW_LEFT);
    const { auth } = limited(client);

    await refusalOf(auth);

    expect(await auth.login('app', 'secret')).toBe('token-1');
    expect(await auth.getToken()).toBe('token-1');
    expect(client.logins).toBe(2);

    // A token that the server rejects later is replaced at once: no hold is left.
    auth.invalidate('token-1');
    expect(await auth.getToken()).toBe('token-2');
  });

  it('does not hold the credentials that a login() call installed during the round trip', async () => {
    const { auth } = limited({
      async login(_endpoint, user) {
        await new Promise((resolve) => setTimeout(resolve, user === 'app' ? 10 : 1));
        if (user === 'app') throw new CamusError('CADB0518', 'limited', { retryAfterMs: WINDOW_LEFT });
        return { token: `token-for-${user}` };
      },
      async logout() {},
    });

    const superseded = refusalOf(auth);

    expect(await auth.login('other', 'secret')).toBe('token-for-other');
    expect((await superseded).code).toBe('CADB0518');

    auth.invalidate('token-for-other');
    expect(await auth.getToken()).toBe('token-for-other');
  });

  it('makes a background renewal wait for the retry time, while the old token is sent', async () => {
    const client = new RateLimitedLoginClient(0, WINDOW_LEFT, 15 * 60_000);
    const { auth, clock } = limited(client);

    expect(await auth.getToken()).toBe('token-1');

    client.limited = 1;
    clock.advance(12 * 60_000); // 80% of the lifetime: the timer renews
    await settled(auth);

    expect(client.logins).toBe(2);
    expect(clock.pendingDelays).toEqual([WINDOW_LEFT]);

    // Inside the retry time, also past the usual retry delay, no renewal starts.
    clock.advance(BACKGROUND_RENEWAL_RETRY_DELAY_MS + 1);
    expect(await auth.getToken()).toBe('token-1');
    expect(auth.loginInFlight).toBe(false);
    expect(client.logins).toBe(2);

    clock.advance(WINDOW_LEFT);
    await settled(auth);

    expect(await auth.getToken()).toBe('token-2');
    expect(client.logins).toBe(3);
  });
});

describe('RestLoginClient', () => {
  let server: FakeCamusServer;

  beforeAll(async () => {
    server = await FakeCamusServer.start();
  });

  afterAll(async () => {
    await server.stop();
  });

  beforeEach(() => {
    server.reset();
  });

  it('exchanges a password for a token', async () => {
    server.json('login', { status: 'ok', token: 'abc', expiresInSeconds: 900 });

    const result = await new RestLoginClient().login(server.endpoint, 'app', 'secret', 5);

    expect(result).toEqual({ token: 'abc', expiresInMs: 900_000 });
    expect(server.requestsTo('login')[0]!.body).toEqual({ user: 'app', password: 'secret' });
  });

  it('prefers the duration the server measured over the absolute instant', async () => {
    server.json('login', {
      status: 'ok',
      token: 'abc',
      expiresInSeconds: 60,
      expiresAtUnixMs: Date.now() + 999_000,
    });

    const result = await new RestLoginClient().login(server.endpoint, 'app', 'secret', 5);

    expect(result.expiresInMs).toBe(60_000);
  });

  it('falls back to the absolute instant', async () => {
    server.json('login', { status: 'ok', token: 'abc', expiresAtUnixMs: Date.now() + 30_000 });

    const result = await new RestLoginClient().login(server.endpoint, 'app', 'secret', 5);

    expect(result.expiresInMs).toBeGreaterThan(25_000);
    expect(result.expiresInMs).toBeLessThanOrEqual(30_000);
  });

  it('reports no expiry against a server that sends none', async () => {
    server.json('login', { status: 'ok', token: 'abc' });

    expect(
      (await new RestLoginClient().login(server.endpoint, 'app', 'secret', 5)).expiresInMs,
    ).toBeUndefined();
  });

  it('reports rejected credentials with the server code', async () => {
    server.json('login', { status: 'failed', code: 'CADB0516', message: 'nope' }, 401);

    await expect(new RestLoginClient().login(server.endpoint, 'app', 'wrong', 5)).rejects.toMatchObject({
      code: 'CADB0516',
    });
  });

  it('reads the retry time of a refused login from the Retry-After header', async () => {
    const refuse = (retryAfter: string): void => {
      server.on('login', (_request, response) => {
        response.setHeader('Retry-After', retryAfter);
        respondJson(response, 429, { status: 'failed', code: 'CADB0518', message: 'Too many attempts' });
      });
    };

    refuse('30');
    await expect(new RestLoginClient().login(server.endpoint, 'app', 'secret', 5)).rejects.toMatchObject({
      code: 'CADB0518',
      message: 'Too many attempts',
      retryAfterMs: 30_000,
    });

    // The date form, and any value that is not a positive whole number, are ignored.
    for (const malformed of ['0', '-5', '1.5', 'Thu, 17 Dec 2026 12:00:00 GMT']) {
      refuse(malformed);
      const refusal: unknown = await new RestLoginClient()
        .login(server.endpoint, 'app', 'secret', 5)
        .catch((error: unknown) => error);

      expect(refusal).toMatchObject({ code: 'CADB0518' });
      expect(refusal).not.toHaveProperty('retryAfterMs');
    }
  });

  it('presents the token when it revokes one', async () => {
    server.json('logout', { status: 'ok' });

    await new RestLoginClient().logout(server.endpoint, 'abc', 5);

    expect(server.requestsTo('logout')[0]!.headers.authorization).toBe('Bearer abc');
  });
});

/** A transport that answers from a script, so the wrapper can be driven without a server. */
class ScriptedTransport implements CamusTransport {
  readonly protocol = CamusProtocol.Rest;

  calls = 0;

  constructor(private readonly script: (call: number) => Promise<unknown>) {}

  private run<T>(): Promise<T> {
    return this.script(++this.calls) as Promise<T>;
  }

  startTransaction = () => this.run<never>();
  finalizeTransaction = () => this.run<undefined>();
  executeQuery = (_request: TransportSqlRequest) => this.run<never>();
  executeQueryStream = () => this.run<never>();
  executeNonQuery = () => this.run<never>();
  executePipeline = () => this.run<never>();
  insert = () => this.run<number>();
  executeDdl = () => this.run<DdlTransportResult>();
  prepare = () => this.run<never>();
  closePrepared = () => Promise.resolve();
  ping = () => this.run<boolean>();
  getNodeStats = () => this.run<never>();
  createDatabase = () => this.run<void>();
  createBranchDatabase = () => this.run<void>();
  dropDatabase = () => this.run<void>();
  showBranches = () => this.run<never>();
  showAncestors = () => this.run<never>();
  close = () => Promise.resolve();
}

describe('AuthenticatingTransport', () => {
  const query = {
    endpoint: 'http://localhost:8082',
    database: 'test',
    sql: 'SELECT 1',
    timeoutSeconds: 5,
    prepared: false,
    routingAcceptVersion: 0,
  } satisfies TransportSqlRequest;

  it('replays once with a fresh token after a rejection', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    const inner = new ScriptedTransport((call) => {
      if (call === 1) return Promise.reject(new CamusError('CADB0516', 'expired'));
      return Promise.resolve({ resultSet: CamusResultSet.EMPTY });
    });

    const transport = new AuthenticatingTransport(inner, auth);

    await auth.getToken();
    await transport.executeQuery(query);

    expect(inner.calls).toBe(2);

    // The rejected token was discarded, so the next statement mints a new one. The wrapper itself
    // never logs in: only the inner transport asks for a token, and it does so per call.
    expect(auth.currentToken).toBeUndefined();
    expect(await auth.getToken()).toBe('token-2');
  });

  it('replays only once', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    const inner = new ScriptedTransport(() => Promise.reject(new CamusError('CADB0516', 'expired')));
    const transport = new AuthenticatingTransport(inner, auth);

    await auth.getToken();

    await expect(transport.executeQuery(query)).rejects.toMatchObject({ code: 'CADB0516' });
    expect(inner.calls).toBe(2);
  });

  it('does not replay a refusal that a new token cannot fix', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    const inner = new ScriptedTransport(() => Promise.reject(new CamusError('CADB0517', 'no privilege')));
    const transport = new AuthenticatingTransport(inner, auth);

    await auth.getToken();

    await expect(transport.executeQuery(query)).rejects.toMatchObject({ code: 'CADB0517' });
    expect(inner.calls).toBe(1);
  });

  it('does not replay when there is no password to mint a replacement with', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client, credentialsFromToken('supplied'));

    const inner = new ScriptedTransport(() => Promise.reject(new CamusError('CADB0516', 'rejected')));
    const transport = new AuthenticatingTransport(inner, auth);

    await expect(transport.executeQuery(query)).rejects.toMatchObject({ code: 'CADB0516' });
    expect(inner.calls).toBe(1);
  });

  it('discards the token the first statement minted during its own call', async () => {
    const client = new ScriptedLoginClient();
    const auth = provider(client);

    const inner = new ScriptedTransport(async (call) => {
      // The inner transport mints the token, exactly as a real one does on its first statement.
      await auth.getToken();

      if (call === 1) throw new CamusError('CADB0516', 'expired');

      return { resultSet: CamusResultSet.EMPTY };
    });

    const transport = new AuthenticatingTransport(inner, auth);

    await transport.executeQuery(query);

    expect(inner.calls).toBe(2);
    expect(auth.currentToken).toBe('token-2');
  });
});
