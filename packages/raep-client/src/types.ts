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
 * Minimal lifecycle contract shared by every specialized domain client.
 */
export interface RaepConnection<TEvent = unknown> extends AsyncDisposable {
  /** Negotiated domain identity confirmed by the server. */
  readonly domain: DomainIdentity;
  /** Reads the next decoded event or returns `null` on clean close. */
  nextEvent(): Promise<TEvent | null>;
  /** Yields events until the stream ends or is closed. */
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
