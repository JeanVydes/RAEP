import { RaepClientError } from "./errors.ts";
import type {
  ConnectOptions,
  DomainAdapter,
  DomainIdentity,
  RaepConnection,
  ResolvedConnectOptions,
} from "./types.ts";

export { RaepClientError, isRaepClientError } from "./errors.ts";
export type { RaepErrorKind } from "./errors.ts";
export type {
  ConnectOptions,
  DomainAdapter,
  DomainIdentity,
  RaepConnection,
  ReceivedDelivery,
  ResolvedConnectOptions,
} from "./types.ts";

/**
 * Resolves a base endpoint into explicit HTTP(S) and WS(S) RAEP v3 URLs,
 * rejecting credentials, query strings, fragments, and non-HTTP(S)/WS(S) schemes.
 */
export function resolveEndpoints(endpoint: string): { httpBaseUrl: string; wsUrl: string } {
  let parsed: URL;
  try {
    parsed = new URL(endpoint);
  } catch (cause) {
    throw new RaepClientError("configuration", "invalid RAEP endpoint URL", { cause });
  }
  if (parsed.username !== "" || parsed.password !== "") {
    throw new RaepClientError("configuration", "credentials must not appear in RAEP endpoint URL");
  }
  if (parsed.search !== "" || parsed.hash !== "") {
    throw new RaepClientError("configuration", "RAEP endpoint URL must not include query or fragment");
  }
  let httpProtocol: string;
  let wsProtocol: string;
  switch (parsed.protocol) {
    case "https:":
    case "wss:":
      httpProtocol = "https:";
      wsProtocol = "wss:";
      break;
    case "http:":
    case "ws:":
      httpProtocol = "http:";
      wsProtocol = "ws:";
      break;
    default:
      throw new RaepClientError("configuration", `unsupported RAEP endpoint scheme: ${parsed.protocol}`);
  }
  const basePath = parsed.pathname.replace(/\/+$/, "").replace(/\/raep\/v3(?:\/ws)?$/, "");
  const httpBaseUrl = `${httpProtocol}//${parsed.host}${basePath}`;
  const wsUrl = `${wsProtocol}//${parsed.host}${basePath}/raep/v3/ws`;
  return { httpBaseUrl, wsUrl };
}

function mapSessionStatus(status: number, action: string): RaepClientError {
  if (status === 401) {
    return new RaepClientError("unauthorized", `${action} rejected: unauthorized`, { status });
  }
  if (status === 403) {
    return new RaepClientError("forbidden", `${action} rejected: forbidden origin or scope`, { status });
  }
  if (status === 429) {
    return new RaepClientError("capacity", `${action} rejected: session limit exceeded`, { status });
  }
  return new RaepClientError("transport", `${action} failed with HTTP ${status}`, { status });
}

/**
 * Exchanges a bearer token for an `HttpOnly; SameSite=Strict` RAEP session
 * cookie via `POST /raep/v3/session` before opening a browser WebSocket.
 */
export async function openCookieSession(
  httpBaseUrl: string,
  token: string,
  options?: { signal?: AbortSignal; fetchImpl?: typeof globalThis.fetch },
): Promise<{ expiresAtMillis: number }> {
  if (token.length === 0) {
    throw new RaepClientError("configuration", "session token must not be empty");
  }
  const fetchFn = options?.fetchImpl ?? globalThis.fetch;
  const response = await fetchFn(`${httpBaseUrl}/raep/v3/session`, {
    method: "POST",
    credentials: "include",
    headers: { authorization: `Bearer ${token}` },
    signal: options?.signal,
  });
  if (!response.ok) {
    throw mapSessionStatus(response.status, "session mint");
  }
  const body = (await response.json()) as { expires_at_millis?: unknown };
  if (typeof body.expires_at_millis !== "number" || !Number.isFinite(body.expires_at_millis)) {
    throw new RaepClientError("protocol", "session response missing numeric expires_at_millis");
  }
  return { expiresAtMillis: body.expires_at_millis };
}

/**
 * Revokes the active browser session cookie via `DELETE /raep/v3/session`.
 */
export async function closeCookieSession(
  httpBaseUrl: string,
  options?: { signal?: AbortSignal; fetchImpl?: typeof globalThis.fetch },
): Promise<void> {
  const fetchFn = options?.fetchImpl ?? globalThis.fetch;
  const response = await fetchFn(`${httpBaseUrl}/raep/v3/session`, {
    method: "DELETE",
    credentials: "include",
    signal: options?.signal,
  });
  if (!response.ok && response.status !== 204) {
    throw mapSessionStatus(response.status, "session revoke");
  }
}

export function sameDomain(a: DomainIdentity, b: DomainIdentity): boolean {
  return a.name === b.name && a.version === b.version;
}

/**
 * Helper adapting a pull-based `nextEvent()` reader into an async iterable.
 */
export async function* eventStream<TEvent>(nextEvent: () => Promise<TEvent | null>): AsyncIterable<TEvent> {
  while (true) {
    const item = await nextEvent();
    if (item === null) {
      return;
    }
    yield item;
  }
}

/**
 * Entry point for specialized RAEP WASM domain clients:
 *
 * ```ts
 * const client = await RaepClient.connect({ endpoint, token, domain: MyDomain });
 * ```
 */
export const RaepClient = {
  async connect<TClient extends RaepConnection<any>>(
    options: ConnectOptions & { readonly domain: DomainAdapter<TClient> },
  ): Promise<TClient> {
    const { httpBaseUrl, wsUrl } = resolveEndpoints(options.endpoint);
    const token = options.token;
    const minted = token !== undefined;
    if (token !== undefined) {
      await openCookieSession(httpBaseUrl, token, {
        signal: options.signal,
        fetchImpl: options.fetchImpl,
      });
    }
    const resolved: ResolvedConnectOptions = {
      httpBaseUrl,
      wsUrl,
      signal: options.signal,
      maxFrameBytes: options.maxFrameBytes,
      connectTimeoutMs: options.connectTimeoutMs,
    };
    let client: TClient;
    try {
      client = await options.domain.connect(resolved);
    } catch (error) {
      if (minted) {
        await closeCookieSession(httpBaseUrl, { fetchImpl: options.fetchImpl }).catch(() => {});
      }
      throw error;
    }
    if (!sameDomain(client.domain, options.domain.identity)) {
      await client.close().catch(() => {});
      if (minted) {
        await closeCookieSession(httpBaseUrl, { fetchImpl: options.fetchImpl }).catch(() => {});
      }
      throw new RaepClientError(
        "domain_mismatch",
        `connected domain ${client.domain.name}@${client.domain.version} does not match expected ${options.domain.identity.name}@${options.domain.identity.version}`,
      );
    }
    return client;
  },
} as const;
