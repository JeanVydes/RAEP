/**
 * Exact RAEP domain vocabulary identity (`name` + `version`).
 */
export interface DomainIdentity {
  readonly name: string;
  readonly version: string;
}

/**
 * Browser session-cookie options passed to `DomainAdapter.connect`.
 *
 * WebSocket upgrades use the `HttpOnly; SameSite=Strict` cookie minted by
 * `POST /raep/v3/session`; bearer tokens are never placed in WebSocket URLs
 * or subprotocols.
 */
export interface ConnectOptions {
  /** Base HTTP(S) or WS(S) RAEP endpoint (e.g. `https://daemon.example`). */
  readonly endpoint: string;
  /** Optional short-lived bearer token used solely to mint a session cookie via `POST /raep/v3/session`. */
  readonly token?: string;
  /** Optional `AbortSignal` cancelling session minting or connection setup. */
  readonly signal?: AbortSignal;
  /** Optional `fetch` implementation override (primarily for tests). */
  readonly fetchImpl?: typeof globalThis.fetch;
  /** Maximum UTF-8 JSON frame size in bytes enforced by the carrier. */
  readonly maxFrameBytes?: number;
  /** Connect handshake timeout in milliseconds. */
  readonly connectTimeoutMs?: number;
}

/**
 * One frame received by a single-reader connection.
 *
 * When `ackToken` is defined, the frame is a sequenced `Delivery::Deliver`
 * event: the application MUST apply `event` first and only then call
 * `confirmProcessed(ackToken)` in contiguous FIFO order.
 */
export interface ReceivedDelivery<TEvent = unknown> {
  readonly event: TEvent;
  readonly ackToken?: string;
}

/**
 * Minimal lifecycle contract shared by every specialized domain client.
 *
 * Connections are strictly **single-reader**: do not call `nextDelivery()`,
 * `nextEvent()`, or iterate `events()` concurrently from multiple tasks.
 */
export interface RaepConnection<TEvent = unknown> extends AsyncDisposable {
  /** Negotiated domain identity confirmed by the server. */
  readonly domain: DomainIdentity;
  /**
   * Receives the next delivery without confirming it. Apply `delivery.event`
   * before calling `confirmProcessed(delivery.ackToken)` when `ackToken` is set.
   * Returns `null` on clean close.
   */
  nextDelivery(): Promise<ReceivedDelivery<TEvent> | null>;
  /**
   * Confirms that a sequenced delivery returned by `nextDelivery()` has been
   * applied by the application, in contiguous FIFO order.
   */
  confirmProcessed(ackToken: string): Promise<void>;
  /**
   * Pulls the next event value, or `null` on clean close.
   * Prefer `nextDelivery()` + `confirmProcessed()` for events that must survive
   * crashes between receipt and application.
   */
  nextEvent(): Promise<TEvent | null>;
  /** Yields events until the stream ends or is closed (single-reader only). */
  events(): AsyncIterable<TEvent>;
  /** Permanently closes the connection (safe to call more than once). */
  close(): Promise<void>;
}

/**
 * Implemented by each specialized domain WASM package. `@raep/client` itself
 * never depends on any concrete domain or runtime.
 */
export interface DomainAdapter<TClient extends RaepConnection<any>> {
  readonly identity: DomainIdentity;
  connect(options: ResolvedConnectOptions): Promise<TClient>;
}

export interface ResolvedConnectOptions {
  readonly httpBaseUrl: string;
  readonly wsUrl: string;
  readonly signal?: AbortSignal;
  readonly maxFrameBytes?: number;
  readonly connectTimeoutMs?: number;
}
