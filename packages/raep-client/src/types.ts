/**
 * Exact RAEP domain vocabulary identity (`name` + `version`).
 */
export interface DomainIdentity {
  readonly name: string;
  readonly version: string;
}

/**
 * Session authentication mode.
 *
 * - `"cookie"` (default): exchanges `token` via `POST /raep/v3/session` for an
 *   `HttpOnly; SameSite=Strict` cookie. In Node.js, the `Set-Cookie` pair is
 *   extracted and forwarded via `wsHeaders` (never via URL or subprotocol).
 * - `"bearer"`: Node.js-only direct `Authorization: Bearer <token>` header on
 *   the WebSocket upgrade. Rejected in browser environments.
 */
export type RaepAuthMode = "cookie" | "bearer";

/**
 * Session options passed to `RaepClient.connect`.
 *
 * Bearer tokens are never placed in WebSocket URLs, query strings, or
 * subprotocols.
 */
export interface ConnectOptions {
  /** Base HTTP(S) or WS(S) RAEP endpoint (e.g. `https://daemon.example`). */
  readonly endpoint: string;
  /** Optional bearer token used to mint a cookie session (or as a Node.js WS upgrade header when `auth === "bearer"`). */
  readonly token?: string;
  /** Authentication mechanism (`"cookie"` by default). */
  readonly auth?: RaepAuthMode;
  /** Optional explicit `Origin` header for Node.js cookie-auth sessions. */
  readonly origin?: string;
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
  /** Allowlisted upgrade headers for Node.js runtimes (`cookie`, `origin`, `authorization`). */
  readonly wsHeaders?: Readonly<Record<string, string>>;
}
