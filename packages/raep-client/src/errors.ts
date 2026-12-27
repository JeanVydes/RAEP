/**
 * Typed error kinds matching `raep-web::WebError`, `raep-client::ConnectError`,
 * and session cookie bootstrap failures. Raw credentials and payloads are never
 * included in error messages.
 */
export type RaepErrorKind =
  | "configuration"
  | "transport"
  | "deadline"
  | "capacity"
  | "protocol"
  | "interrupted"
  | "closed"
  | "domain_mismatch"
  | "negotiation"
  | "unauthorized"
  | "forbidden"
  | "resource_exhausted";

export class RaepClientError extends Error {
  readonly kind: RaepErrorKind;
  readonly status?: number;

  constructor(kind: RaepErrorKind, message: string, options?: { status?: number; cause?: unknown }) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = "RaepClientError";
    this.kind = kind;
    this.status = options?.status;
  }
}

export function isRaepClientError(value: unknown): value is RaepClientError {
  return value instanceof RaepClientError;
}
