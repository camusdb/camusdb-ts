/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

import { createHmac, randomBytes } from 'node:crypto';

import { CamusError } from '../errors.js';
import { CamusErrorCode } from '../error-codes.js';
import { delay } from '../retry.js';
import { SharedRegistry } from '../shared-registry.js';
import { CamusLoginMode, recordLogin, runDetached } from '../telemetry.js';
import type { CamusCredentials } from './credentials.js';
import { canRenew, credentialsFromPassword, hasCredentials } from './credentials.js';
import type { CamusLoginClient, CamusLoginResult } from './login-client.js';

/** The fallback token lifetime, comfortably inside the server's 15-minute default. */
export const DEFAULT_TOKEN_LIFETIME_MS = 600_000;

/**
 * The share of the server-reported lifetime the driver sends a token for. The lifetime starts when
 * the server issues the token, and the driver starts its count before it sends the login, so the
 * count is early. The remaining 5% is for the request that carries the token to reach the server.
 */
const USABLE_SHARE_OF_REPORTED_LIFETIME = 0.95;

/**
 * The longest server-reported lifetime the provider accepts. The server is the authority on how
 * short a token lives, not on how long the client keeps one: a reply that reported a decade would
 * keep one bearer token in use for a decade and retire the client's rotation.
 */
export const MAX_REPORTED_TOKEN_LIFETIME_MS = 24 * 60 * 60 * 1000;

/**
 * How long the provider waits before it starts another background renewal after one failed. The
 * token is still valid, so the wait costs nothing. Without the wait, every statement after a failed
 * renewal would start a new login, against a server that is down or rate-limits this account.
 */
export const BACKGROUND_RENEWAL_RETRY_DELAY_MS = 5000;

/** The longest delay that `setTimeout` accepts. A longer one fires at once. */
const MAX_TIMER_DELAY_MS = 2_147_483_647;

/**
 * How the provider sets and clears its renewal timer. The default uses `setTimeout`, and the timer
 * does not keep the process alive. Tests replace it to fire the timer by hand.
 */
export interface CamusRenewalTimers {
  set(callback: () => void, delayMs: number): unknown;
  clear(handle: unknown): void;
}

const NODE_TIMERS: CamusRenewalTimers = {
  set(callback, delayMs) {
    const timer = setTimeout(callback, delayMs);
    timer.unref?.();
    return timer;
  },
  clear(handle) {
    clearTimeout(handle as ReturnType<typeof setTimeout>);
  },
};

/**
 * The waits, in milliseconds, before each new attempt of a login that the server refused as busy
 * (`CADB0518`). The server refuses a login rather than queue it when every key-derivation slot is
 * in use, and a refused login runs no statement, so sending it again is always safe. Only the
 * driver can do that: the login runs inside the statement that needed the token, and that statement
 * can belong to an explicit transaction that cannot be replayed alone. The list is short because
 * an older server also reports its login rate limit with the same code and no retry time, and a few
 * seconds do not clear that limit. A refusal that carries a retry time is the rate limit, and the
 * provider holds it instead; see `MAX_REFUSAL_HOLD_MS`. Each wait is randomized between half and one
 * and a half times its value, so many clients that the server refused together do not return
 * together.
 */
export const DEFAULT_BUSY_LOGIN_RETRY_DELAYS_MS: readonly number[] = [250, 750, 1500];

/**
 * The longest time the provider holds a login that the rate limit refused, whatever retry time the
 * server sends. It bounds the effect of a wrong value. The server's login windows are one minute
 * long.
 */
export const MAX_REFUSAL_HOLD_MS = 120_000;

/**
 * Owns a client's bearer token: mints it from the configured credentials on first use, hands the
 * same token to every request until it goes stale, and mints a new one when it does.
 *
 * One provider is shared by every client that presents the same identity to the same deployment,
 * so a pool of clients performs one login rather than one each. Password verification is
 * deliberately expensive on the server — PBKDF2 with 600,000 iterations by default — and rate
 * limited per account, so a login stampede is exactly what must be avoided.
 *
 * **Single flight.** Concurrent callers that find no usable token await one promise; the winner
 * logs in and the rest observe its result instead of issuing their own login.
 *
 * **Renewal.** The login reply reports how long the token is good for. At 80% of that a timer
 * starts one login in the background, and the provider keeps handing out the current token, so no
 * statement waits for a login it does not need yet. A statement waits only when there is no token,
 * or when the token reached 95% of its lifetime before a renewal succeeded. The timer renews only a
 * token that served a statement: a provider that is idle for a whole renewal interval lets its token
 * expire, so a process does not keep logging in for a database it stopped using, and its next
 * statement waits for one login. A statement that finds the token past its renewal point also
 * starts the renewal, in case the timer is late. Against a server that predates the field it falls
 * back to its own conservative lifetime: it renews at 80% of that, and never sends a token past it.
 * That proactive renewal is the primary path. `invalidate`, driven by a `CADB0516` from
 * a real request, is the backstop for what a clock cannot predict: a rotated password, a dropped
 * user, a logout from elsewhere, or a server whose token lifetime is shorter than the fallback.
 *
 * **Busy server.** A login that the server refuses as busy (`CADB0518`) is sent again after a short,
 * randomized wait, a few times, before the refusal reaches the caller. See
 * `DEFAULT_BUSY_LOGIN_RETRY_DELAYS_MS`.
 *
 * **Rate limit.** A login that the server's rate limit refused carries the time until the limit starts
 * a new window (`CamusError.retryAfterMs`). The provider does not send that login again. It holds the
 * refusal until that time, and a statement that needs a token in that time gets the refusal at once,
 * with no login of its own. Without the hold, each statement sent its own logins, the server counted
 * each one, and the refusals continued for as long as statements arrived.
 *
 * A token supplied directly is used as written and never renewed — the driver has no password to
 * mint a replacement with — so a `CADB0516` on that path reaches the caller rather than a retry.
 */
export class CamusTokenProvider {
  private static readonly shared = new SharedRegistry<CamusTokenProvider>();

  /**
   * The process-wide provider for an identity, built on first use. Keyed by credentials rather
   * than by the whole configuration, so clients that differ only in database or timeout share one
   * token.
   */
  static forKey(key: string, factory: () => CamusTokenProvider): CamusTokenProvider {
    return CamusTokenProvider.shared.get(key, factory);
  }

  /** @internal Test hook: drops every shared provider. */
  static resetShared(): void {
    CamusTokenProvider.shared.clear();
  }

  /**
   * A per-process random salt for `sharingKey`.
   *
   * The key lives in a map for the life of the process, and an unsalted hash of a password is an
   * offline verifier for anyone who can read process memory. The key only has to be stable inside
   * one process, so a salt costs nothing.
   */
  private static readonly sharingSalt = randomBytes(32);

  /**
   * A stable, non-reversible identity for a credential set plus a deployment. It is hashed, and
   * salted per process, so a long-lived map key neither holds a plaintext password nor can be
   * tested against a guessed one outside this process.
   */
  static sharingKey(credentials: CamusCredentials, deploymentKey: string): string {
    const material = [
      credentials.user ?? '',
      credentials.password ?? '',
      credentials.accessToken ?? '',
      deploymentKey,
    ].join('\n');

    return createHmac('sha256', CamusTokenProvider.sharingSalt).update(material, 'utf8').digest('hex');
  }

  private credentials: CamusCredentials;

  private token: string | undefined;

  /** From this time the token is still sent, and a background login replaces it. */
  private renewAfter: number;

  /** From this time the token is not sent any more, and a statement waits for the login. */
  private expiresAt: number;

  /** No background renewal starts before this time, after a failed one. */
  private renewalRetryAfter = 0;

  /** A login that the rate limit refused, held until `until`; see `holdRefusal`. */
  private heldRefusal: { readonly refusal: CamusError; readonly until: number } | undefined;

  /**
   * True when a statement took the token after the last login that published one. The renewal
   * timer renews only then, so an idle provider stops logging in.
   */
  private usedSinceLogin = false;

  /**
   * Fires at the renewal point of the current token, or after the retry delay when a renewal
   * failed. Each login that publishes a token sets it again. Its callback holds the provider only by
   * a weak reference, so a timer that has not fired does not keep an unshared provider alive.
   */
  private renewalTimer: unknown;

  private readonly resolveLoginClient: () => CamusLoginClient | Promise<CamusLoginClient>;

  private readonly resolveEndpoint: () => string;

  private readonly resolveTimeoutSeconds: () => number;

  private readonly lifetimeMs: number;

  /** The single login in flight, if any. Every racing caller awaits this same promise. */
  private inFlight: Promise<string> | undefined;

  /**
   * Which credential set a login belongs to. `login()` raises it, so a login started with the
   * credentials that call replaced cannot publish its token over the new ones.
   */
  private generation = 0;

  /** @internal Test hook: the wall clock this provider reads. */
  clock: () => number = () => Date.now();

  /** @internal Test hook: the waits this provider uses; see `DEFAULT_BUSY_LOGIN_RETRY_DELAYS_MS`. */
  busyLoginRetryDelaysMs: readonly number[] = DEFAULT_BUSY_LOGIN_RETRY_DELAYS_MS;

  /** @internal Test hook: how this provider sets its renewal timer. */
  timers: CamusRenewalTimers = NODE_TIMERS;

  constructor(init: {
    credentials: CamusCredentials;
    resolveLoginClient: () => CamusLoginClient | Promise<CamusLoginClient>;
    resolveEndpoint: () => string;
    resolveTimeoutSeconds: () => number;
    lifetimeMs?: number;
  }) {
    this.credentials = init.credentials;
    this.resolveLoginClient = init.resolveLoginClient;
    this.resolveEndpoint = init.resolveEndpoint;
    this.resolveTimeoutSeconds = init.resolveTimeoutSeconds;
    this.lifetimeMs = init.lifetimeMs ?? DEFAULT_TOKEN_LIFETIME_MS;

    // A token supplied directly is the cached token, and never ages out on this side.
    this.token = init.credentials.accessToken;
    this.renewAfter = Number.POSITIVE_INFINITY;
    this.expiresAt = Number.POSITIVE_INFINITY;
  }

  /**
   * True when this client has anything to authenticate with. When false the driver sends no
   * `Authorization` header, which is what a server with authentication off expects.
   */
  get isEnabled(): boolean {
    return hasCredentials(this.credentials);
  }

  /** True when the provider holds a password and can therefore replace a rejected token. */
  get canRenew(): boolean {
    return canRenew(this.credentials);
  }

  /**
   * The cached token, without triggering a login. The gRPC batch-stream factory reads it, because
   * it builds a stream synchronously; every such call site awaits `getToken` first, so the cache
   * is warm by then.
   */
  get currentToken(): string | undefined {
    return this.token;
  }

  /** True while a login is in flight, a background renewal included. */
  get loginInFlight(): boolean {
    return this.inFlight !== undefined;
  }

  /**
   * A usable bearer token. A token past its renewal point but not yet expired is returned at once,
   * and one background login replaces it, so a statement does not wait for a token it does not
   * need yet. The caller waits for a login only when there is no token, or the token expired.
   * Reports `undefined` when no credentials are configured.
   *
   * @throws {CamusError} `CADB0518` at once, with no login, while the provider holds a login that the
   * rate limit refused.
   */
  async getToken(signal?: AbortSignal): Promise<string | undefined> {
    const cached = this.tryGetCached();

    if (cached !== undefined) {
      // The timer is the primary path. This one covers a timer that is late.
      if (this.clock() >= this.renewAfter && this.canRenew) this.startBackgroundRenewal();

      this.usedSinceLogin = true;
      return cached;
    }

    if (!this.isEnabled) return undefined;

    // A caller that arrives during a login awaits that login rather than issuing its own. That
    // includes a background renewal that is still in flight when the token expires.
    if (this.inFlight === undefined) {
      this.throwIfRefusalHeld();
      this.inFlight = this.startLogin(CamusLoginMode.Blocking, signal);
    }

    const token = await this.inFlight;

    // The login cleared the mark when it published the token. This caller uses it.
    this.usedSinceLogin = true;
    return token;
  }

  /**
   * Discards a token so the next `getToken` mints a new one.
   *
   * Comparing against the cached value keeps a late rejection of an already-replaced token from
   * throwing away the good one a concurrent caller just obtained. It does nothing when the token
   * cannot be renewed, so the caller reports the failure instead of looping.
   */
  invalidate(staleToken: string | undefined): void {
    if (staleToken === undefined || staleToken.length === 0) return;
    if (!this.canRenew) return;
    if (this.token !== staleToken) return;

    this.token = undefined;
    this.renewAfter = 0;
    this.expiresAt = 0;
  }

  /**
   * Authenticates explicitly, replacing whatever credentials were configured, and reports the
   * minted token. Any cached token is dropped.
   */
  async login(user: string, password: string, signal?: AbortSignal): Promise<string> {
    this.credentials = credentialsFromPassword(user, password);
    this.token = undefined;
    this.renewAfter = 0;
    this.expiresAt = 0;

    // A login already in flight carries the credentials this call replaces. The new generation
    // stops it from publishing its token, and it is no longer the flight a queued caller joins.
    this.generation++;
    this.inFlight = undefined;

    // An explicit login is the caller's own decision, and it can name other credentials.
    this.heldRefusal = undefined;

    const token = await this.startLogin(CamusLoginMode.Explicit, signal);

    this.usedSinceLogin = true;
    return token;
  }

  /**
   * Revokes the cached token on the server and forgets it. The configured credentials are kept, so
   * a later statement authenticates again on its own: this ends a session, it does not switch
   * authentication off. It does nothing when no token has been minted.
   */
  async logout(signal?: AbortSignal): Promise<void> {
    const revoked = this.token;

    this.token = undefined;
    this.renewAfter = 0;
    this.expiresAt = 0;

    if (revoked === undefined || revoked.length === 0) return;

    const client = await this.resolveLoginClient();
    await client.logout(this.resolveEndpoint(), revoked, this.resolveTimeoutSeconds(), signal);
  }

  /** The cached token while it can still be sent. */
  private tryGetCached(): string | undefined {
    if (!this.isEnabled) return undefined;
    if (this.token === undefined) return undefined;

    return this.clock() < this.expiresAt ? this.token : undefined;
  }

  /**
   * Starts one login in the background to replace the current token, which is past its renewal
   * point but still in use. At most one login is in flight per provider, and after a failed
   * renewal the next starts only after `BACKGROUND_RENEWAL_RETRY_DELAY_MS`, or after the retry time
   * of the rate limit when that is longer.
   */
  private startBackgroundRenewal(): void {
    if (this.inFlight !== undefined) return;
    if (this.clock() < this.renewalRetryAfter) return;

    // The renewal belongs to no statement. Without this, it would carry the trace of the statement
    // that started it, and its HTTP span would show as part of a request that did not wait for it.
    const pending = runDetached(() => this.startLogin(CamusLoginMode.Background, undefined));

    // The old token is still valid, so nothing has failed yet: statements keep sending it, and the
    // timer or a later statement tries again after the delay. If the token expires first, the next
    // statement logs in itself and surfaces the error. A statement that joined this flight gets the
    // error.
    pending.catch((error: unknown) => {
      const retryAfterMs = CamusError.is(error) ? (error.retryAfterMs ?? 0) : 0;
      const wait = Math.max(BACKGROUND_RENEWAL_RETRY_DELAY_MS, Math.min(retryAfterMs, MAX_REFUSAL_HOLD_MS));

      this.renewalRetryAfter = this.clock() + wait;
      this.scheduleRenewal(wait);
    });
  }

  /**
   * Sets the renewal timer to fire once after `delayMs`, and clears the one before it.
   *
   * The timer is set outside the caller's trace context: the first one is set inside the statement
   * that waited for the first login, and must not carry that statement's trace.
   */
  private scheduleRenewal(delayMs: number): void {
    if (this.renewalTimer !== undefined) this.timers.clear(this.renewalTimer);

    const provider = new WeakRef(this);
    const wait = Math.min(Math.max(0, delayMs), MAX_TIMER_DELAY_MS);

    this.renewalTimer = runDetached(() => this.timers.set(() => provider.deref()?.renewOnTimer(), wait));
  }

  /**
   * Starts the background renewal of the current token when the timer fires. It does nothing when
   * there is no token to renew (a logout or an invalidation discarded it), when the token already
   * expired (the next statement logs in itself), or when no statement took the token since it was
   * minted (the provider is idle, and the token is left to expire). A timer that fires before the
   * renewal point, or inside the retry delay, is set again for the time that is left.
   */
  private renewOnTimer(): void {
    this.renewalTimer = undefined;

    if (this.token === undefined || !this.canRenew) return;
    if (!this.usedSinceLogin) return;

    const now = this.clock();

    if (now >= this.expiresAt) return;

    const due = Math.max(this.renewAfter, this.renewalRetryAfter);

    if (now < due) {
      this.scheduleRenewal(due - now);
      return;
    }

    this.startBackgroundRenewal();
  }

  /**
   * Starts the one login every racing caller joins.
   *
   * The finally clause clears `inFlight` only when it still points at this login. A login that
   * `login()` superseded therefore leaves the newer flight in place, and a caller that arrives
   * after it settles joins that flight rather than starting a third login against a rate-limited
   * endpoint.
   */
  private startLogin(mode: CamusLoginMode, signal: AbortSignal | undefined): Promise<string> {
    const pending: Promise<string> = this.loginOnce(mode, signal)
      .then(
        (token) => {
          recordLogin(mode);
          return token;
        },
        (error: unknown) => {
          recordLogin(mode, error);
          throw error;
        },
      )
      .finally(() => {
        if (this.inFlight === pending) this.inFlight = undefined;
      });

    this.inFlight = pending;
    return pending;
  }

  private async loginOnce(mode: CamusLoginMode, signal: AbortSignal | undefined): Promise<string> {
    // Re-checked inside the single-flight gate: the caller that queued behind the winner finds the
    // token it minted. A background renewal replaces a token that is still valid, so it does not
    // check.
    if (mode === CamusLoginMode.Blocking) {
      const cached = this.tryGetCached();
      if (cached !== undefined) return cached;
    }

    if (!this.canRenew) {
      throw new CamusError(
        CamusErrorCode.AuthenticationFailed,
        'The supplied access token was rejected and this client has no credentials to obtain a new one.',
      );
    }

    // Both are read before the first await. A `login()` call during the round trip must not change
    // which identity this flight authenticates as, and it must not let this flight publish a token
    // over the credentials that call installed.
    const credentials = this.credentials;
    const generation = this.generation;

    const client = await this.resolveLoginClient();
    const retryDelays = this.busyLoginRetryDelaysMs;

    let requestedAt: number;
    let minted: CamusLoginResult;

    for (let attempt = 0; ; attempt++) {
      // Both deadlines count from before the request, so the time the login takes is charged to
      // the token.
      requestedAt = this.clock();

      try {
        minted = await client.login(
          this.resolveEndpoint(),
          credentials.user!,
          credentials.password!,
          this.resolveTimeoutSeconds(),
          signal,
        );
        break;
      } catch (error) {
        if (!CamusError.is(error) || error.code !== CamusErrorCode.TooManyAuthAttempts) throw error;

        // The rate limit: a login sent before the retry time is refused again. A `login()` call
        // during the round trip replaced the credentials, and the refusal says nothing about the
        // new ones.
        if (error.retryAfterMs !== undefined) {
          if (generation === this.generation) this.holdRefusal(error, error.retryAfterMs);
          throw error;
        }

        if (attempt >= retryDelays.length) throw error;

        await delay(jitter(retryDelays[attempt]!), signal);
      }
    }

    // A `login()` call during the round trip replaced the credentials this token was minted with.
    // The caller that asked for it still receives it; it does not become the cached token.
    if (generation === this.generation) {
      const { renewAfterMs, expiresAfterMs } = this.deadlines(minted.expiresInMs);

      this.token = minted.token;
      this.renewAfter = requestedAt + renewAfterMs;
      this.expiresAt = requestedAt + expiresAfterMs;
      this.heldRefusal = undefined;

      // The new token has served no statement yet. A caller that waited for this login marks it.
      this.usedSinceLogin = false;
      this.scheduleRenewal(this.renewAfter - this.clock());
    }

    return minted.token;
  }

  /**
   * Holds a refusal by the server's login rate limit until its retry time, or for
   * `MAX_REFUSAL_HOLD_MS` when that is shorter. Until then, `getToken` throws the refusal to each
   * statement that needs a token, and sends no login.
   *
   * The server counts every login it refuses, so a login sent in this time only extends the refusals.
   * A held refusal affects only a statement that has no usable token: a token from before the refusal
   * is still sent until it expires. The hold ends early when a login succeeds, and when the caller
   * logs in explicitly. Its end is randomized up to a tenth later, so the providers that one window
   * refused do not all log in at the instant the next window starts.
   */
  private holdRefusal(refusal: CamusError, retryAfterMs: number): void {
    const hold = Math.min(retryAfterMs, MAX_REFUSAL_HOLD_MS) * (1 + 0.1 * Math.random());

    this.heldRefusal = { refusal, until: this.clock() + hold };
  }

  /**
   * Throws the held refusal while it is held: a new error with the same code and message, whose
   * `retryAfterMs` is the time that remains. Each caller gets its own error, with its own stack.
   */
  private throwIfRefusalHeld(): void {
    if (this.heldRefusal === undefined) return;

    const { refusal, until } = this.heldRefusal;
    const remaining = until - this.clock();

    if (remaining <= 0) return;

    throw new CamusError(refusal.code, refusal.message, { retryAfterMs: Math.ceil(remaining) });
  }

  /**
   * When to start the next login, and when to stop sending the token.
   *
   * The server's reported lifetime is authoritative — its own setting is configurable and may be
   * shorter than any value the driver defaults to — so the provider renews at 80% of it, and sends
   * the token until 95% of it. A reported lifetime longer than `MAX_REPORTED_TOKEN_LIFETIME_MS` is
   * read as that maximum. Without a reported value, the configured lifetime is the lifetime the
   * driver assumes: it renews at 80% of it, and does not send the token past it.
   */
  private deadlines(reported: number | undefined): { renewAfterMs: number; expiresAfterMs: number } {
    if (reported !== undefined) reported = Math.min(reported, MAX_REPORTED_TOKEN_LIFETIME_MS);

    let expiresAfterMs =
      reported === undefined ? this.lifetimeMs : reported * USABLE_SHARE_OF_REPORTED_LIFETIME;
    let renewAfterMs = (reported ?? this.lifetimeMs) * 0.8;

    if (expiresAfterMs <= 0) expiresAfterMs = 1000;
    if (renewAfterMs <= 0 || renewAfterMs > expiresAfterMs) renewAfterMs = expiresAfterMs;

    return { renewAfterMs, expiresAfterMs };
  }
}

/** A wait randomized between half and one and a half times `delayMs`. */
function jitter(delayMs: number): number {
  return delayMs <= 0 ? 0 : delayMs * (0.5 + Math.random());
}
