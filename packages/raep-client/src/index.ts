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
  RaepAuthMode,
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

function extractCookiePair(headers: Headers): string | undefined {
  const withGetSet = headers as Headers & { getSetCookie?: () => string[] };
  const raw =
    typeof withGetSet.getSetCookie === "function"
      ? withGetSet.getSetCookie()[0]
      : (headers.get("set-cookie") ?? undefined);
  if (raw === undefined) {
    return undefined;
  }
  const pair = raw.split(";", 1)[0]?.trim();
  return pair !== undefined && pair.includes("=") ? pair : undefined;
}

function isBrowserRuntime(): boolean {
  return typeof (globalThis as { window?: unknown }).window !== "undefined";
}

/**
 * Exchanges a bearer token for an `HttpOnly; SameSite=Strict` RAEP session
 * cookie via `POST /raep/v3/session` before opening a WebSocket.
 *
 * In Node.js, the `Set-Cookie` name=value pair is returned so the caller can
 * attach it to the WebSocket upgrade headers explicitly (never logged and never
 * placed in the URL).
 */
export async function openCookieSession(
  httpBaseUrl: string,
  token: string,
  options?: { signal?: AbortSignal; fetchImpl?: typeof globalThis.fetch; origin?: string },
): Promise<{ expiresAtMillis: number; cookiePair?: string }> {
  if (token.length === 0) {
    throw new RaepClientError("configuration", "session token must not be empty");
  }
  const fetchFn = options?.fetchImpl ?? globalThis.fetch;
  const headers: Record<string, string> = { authorization: `Bearer ${token}` };
  if (options?.origin !== undefined) {
    headers.origin = options.origin;
  }
  const response = await fetchFn(`${httpBaseUrl}/raep/v3/session`, {
    method: "POST",
    credentials: "include",
    headers,
    signal: options?.signal,
  });
  if (!response.ok) {
    throw mapSessionStatus(response.status, "session mint");
  }
  const body = (await response.json()) as { expires_at_millis?: unknown };
  if (typeof body.expires_at_millis !== "number" || !Number.isFinite(body.expires_at_millis)) {
    throw new RaepClientError("protocol", "session response missing numeric expires_at_millis");
  }
  const cookiePair = extractCookiePair(response.headers);
  return cookiePair === undefined
    ? { expiresAtMillis: body.expires_at_millis }
    : { expiresAtMillis: body.expires_at_millis, cookiePair };
}

/**
 * Revokes the active session cookie via `DELETE /raep/v3/session`.
 */
export async function closeCookieSession(
  httpBaseUrl: string,
  options?: {
    signal?: AbortSignal;
    fetchImpl?: typeof globalThis.fetch;
    cookiePair?: string;
    origin?: string;
  },
): Promise<void> {
  const fetchFn = options?.fetchImpl ?? globalThis.fetch;
  const headers: Record<string, string> = {};
  if (options?.cookiePair !== undefined) {
    headers.cookie = options.cookiePair;
  }
  if (options?.origin !== undefined) {
    headers.origin = options.origin;
  }
  const response = await fetchFn(`${httpBaseUrl}/raep/v3/session`, {
    method: "DELETE",
    credentials: "include",
    headers,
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
    const authMode = options.auth ?? "cookie";
    const token = options.token;
    let mintedCookie: string | undefined;
    let wsHeaders: Record<string, string> | undefined;
    if (authMode === "bearer") {
      if (isBrowserRuntime()) {
        throw new RaepClientError(
          "configuration",
          "bearer WebSocket authentication is supported in Node.js only; use cookie mode in browsers",
        );
      }
      if (token === undefined || token.length === 0) {
        throw new RaepClientError("configuration", "bearer auth requires a non-empty token");
      }
      wsHeaders = { authorization: `Bearer ${token}` };
    } else if (token !== undefined) {
      const minted = await openCookieSession(httpBaseUrl, token, {
        signal: options.signal,
        fetchImpl: options.fetchImpl,
        origin: options.origin,
      });
      mintedCookie = minted.cookiePair;
      if (mintedCookie !== undefined || options.origin !== undefined) {
        wsHeaders = {};
        if (mintedCookie !== undefined) {
          wsHeaders.cookie = mintedCookie;
        }
        if (options.origin !== undefined) {
          wsHeaders.origin = options.origin;
        }
      }
    } else if (options.origin !== undefined) {
      wsHeaders = { origin: options.origin };
    }
    const resolved: ResolvedConnectOptions = {
      httpBaseUrl,
      wsUrl,
      signal: options.signal,
      maxFrameBytes: options.maxFrameBytes,
      connectTimeoutMs: options.connectTimeoutMs,
      ...(wsHeaders === undefined ? {} : { wsHeaders }),
    };
    const cleanupSession = async () => {
      if (authMode === "cookie" && token !== undefined) {
        await closeCookieSession(httpBaseUrl, {
          fetchImpl: options.fetchImpl,
          cookiePair: mintedCookie,
          origin: options.origin,
        }).catch(() => {});
      }
    };
    let client: TClient;
    try {
      client = await options.domain.connect(resolved);
    } catch (error) {
      await cleanupSession();
      throw error;
    }
    if (!sameDomain(client.domain, options.domain.identity)) {
      await client.close().catch(() => {});
      await cleanupSession();
      throw new RaepClientError(
        "domain_mismatch",
        `connected domain ${client.domain.name}@${client.domain.version} does not match expected ${options.domain.identity.name}@${options.domain.identity.version}`,
      );
    }
    return client;
  },
} as const;
