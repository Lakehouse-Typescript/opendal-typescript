export type ErrorKind =
  | 'Unexpected'
  | 'Unsupported'
  | 'ConfigInvalid'
  | 'NotFound'
  | 'PermissionDenied'
  | 'IsADirectory'
  | 'NotADirectory'
  | 'AlreadyExists'
  | 'RateLimited'
  | 'IsSameFile'
  | 'ConditionNotMatch'
  | 'RangeNotSatisfied'
  | 'Timeout'
  | 'Aborted'
  | 'ChecksumMismatch'
  | 'Closed';

export interface ErrorContext {
  operation?: string;
  path?: string;
  scheme?: string;
  temporary?: boolean;
  status?: number;
  cause?: unknown;
}

export class OpenDALError extends Error {
  readonly code: ErrorKind;
  readonly temporary: boolean;
  readonly status?: number;
  readonly operation?: string;
  readonly path?: string;
  readonly scheme?: string;
  constructor(
    readonly kind: ErrorKind,
    readonly detail: string,
    context: ErrorContext = {},
  ) {
    const { operation, scheme, path, status, temporary = false, cause } = context;
    const where = [operation, scheme, path].filter(Boolean).join(' ');
    super(`${kind} (${temporary ? 'temporary' : 'permanent'})${where ? ' at ' + where : ''} => ${detail}`, {
      cause,
    });
    this.name = 'OpenDALError';
    this.code = kind;
    this.temporary = temporary;
    this.status = status;
    this.operation = operation;
    this.path = path;
    this.scheme = scheme;
  }
}

export function invalid(detail: string): never {
  throw new OpenDALError('ConfigInvalid', detail);
}
export function unsupported(detail: string): never {
  throw new OpenDALError('Unsupported', detail);
}
export function condition(detail = 'precondition failed'): never {
  throw new OpenDALError('ConditionNotMatch', detail);
}
export function missing(): never {
  throw new OpenDALError('NotFound', 'path does not exist');
}
export function aborted(signal?: AbortSignal) {
  if (signal?.aborted) {
    if (signal.reason instanceof OpenDALError) throw signal.reason;
    throw new OpenDALError('Aborted', 'operation cancelled', { cause: signal.reason });
  }
}
const codes: Record<string, ErrorKind> = {
  ENOENT: 'NotFound',
  EACCES: 'PermissionDenied',
  EPERM: 'PermissionDenied',
  ELOOP: 'PermissionDenied',
  EISDIR: 'IsADirectory',
  ENOTDIR: 'NotADirectory',
  EEXIST: 'AlreadyExists',
  ENOTEMPTY: 'Unexpected',
  ETIMEDOUT: 'Timeout',
  ABORT_ERR: 'Aborted',
  NoSuchKey: 'NotFound',
  NoSuchVersion: 'NotFound',
  BlobAlreadyExists: 'ConditionNotMatch',
  ConditionNotMet: 'ConditionNotMatch',
  PreconditionFailed: 'ConditionNotMatch',
  InvalidRange: 'RangeNotSatisfied',
  SlowDown: 'RateLimited',
  AbortError: 'Aborted',
  TimeoutError: 'Timeout',
  AccessDenied: 'PermissionDenied',
  BadDigest: 'ChecksumMismatch',
};
const statuses: Record<number, ErrorKind> = {
  304: 'ConditionNotMatch',
  401: 'PermissionDenied',
  403: 'PermissionDenied',
  404: 'NotFound',
  405: 'Unsupported',
  408: 'Timeout',
  409: 'AlreadyExists',
  412: 'ConditionNotMatch',
  416: 'RangeNotSatisfied',
  429: 'RateLimited',
  501: 'Unsupported',
  504: 'Timeout',
};
export function httpError(status: number, detail = `storage returned HTTP ${status}`): OpenDALError {
  return new OpenDALError(statuses[status] ?? 'Unexpected', detail, {
    status,
    temporary: [408, 425, 429, 500, 502, 503, 504].includes(status),
  });
}
export function storageError(cause: unknown, context: ErrorContext = {}): OpenDALError {
  if (cause instanceof OpenDALError) {
    if (cause.operation || !context.operation) return cause;
    return new OpenDALError(cause.kind, cause.detail, {
      ...context,
      temporary: cause.temporary,
      status: cause.status,
      cause,
    });
  }
  const e = cause as {
    code?: string | number;
    statusCode?: number;
    name?: string;
    message?: string;
    cause?: { code?: string };
    $metadata?: { httpStatusCode?: number };
  };
  const status =
    e?.$metadata?.httpStatusCode ?? e?.statusCode ?? (typeof e?.code === 'number' ? e.code : undefined);
  const code = String(e?.code ?? e?.cause?.code ?? e?.name ?? '');
  const remote = status ? httpError(status) : undefined;
  const kind = codes[code] ?? remote?.kind ?? 'Unexpected';
  return new OpenDALError(kind, e?.message ?? 'storage operation failed', {
    ...context,
    status,
    cause,
    temporary:
      remote?.temporary ||
      [
        'EAGAIN',
        'EBUSY',
        'ECONNRESET',
        'ECONNREFUSED',
        'EAI_AGAIN',
        'EPIPE',
        'UND_ERR_SOCKET',
        'UND_ERR_CONNECT_TIMEOUT',
        'TimeoutError',
        'ETIMEDOUT',
        'SlowDown',
      ].includes(code),
  });
}
