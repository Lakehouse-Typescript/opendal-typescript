import type { Backend, ReadRequest } from '../backend.js';
import { aborted, httpError, invalid, OpenDALError, unsupported } from '../errors.js';
import { checkResponseEtag, verifyObjectSize } from '../options.js';
import {
  Capability,
  Hints,
  Metadata,
  type OperationOptions,
  type PresignedRequest,
  type PresignOperation,
  type ReadOptions,
  type StatOptions,
} from '../model.js';
import { encodePath } from '../path.js';

export interface HttpConfig {
  endpoint: string;
  root?: string;
  username?: string;
  password?: string;
  token?: string;
  headers?: Record<string, string>;
  fetch?: typeof fetch;
}
export function endpointUrl(value: string) {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    invalid('expected an absolute HTTP endpoint');
  }
  if (!['http:', 'https:'].includes(url.protocol) || url.search || url.hash || url.username || url.password)
    invalid('use an HTTP endpoint with separate credentials and options');
  return url.href.replace(/\/+$/, '');
}
export function rangeHeader({ offset, length }: ReadRequest['range']) {
  if (!offset && length === undefined) return undefined;
  return 'bytes=' + offset + '-' + (length === undefined ? '' : offset + length - 1);
}
export function hasContentCoding(encoding: string | null) {
  return !!encoding && encoding.toLowerCase() !== 'identity';
}
function parseContentRange(value?: string | null) {
  const match = /^bytes (\d+)-(\d+)\/(\d+|\*)$/i.exec(value ?? '');
  if (
    !match ||
    !Number.isSafeInteger(Number(match[2])) ||
    Number(match[2]) < Number(match[1]) ||
    (match[3] !== '*' && BigInt(match[2]!) >= BigInt(match[3]!))
  )
    throw new OpenDALError('Unexpected', 'invalid HTTP Content-Range');
  return {
    start: Number(match[1]),
    end: Number(match[2]),
    total: match[3] === '*' ? undefined : BigInt(match[3]!),
  };
}
export function rangeLength(value: string | null | undefined, range: ReadRequest['range']) {
  const { start, end, total } = parseContentRange(value);
  verifyObjectSize(range, total);
  const expected = end - start + 1;
  if (start !== range.offset || expected > (range.length ?? Infinity))
    throw new OpenDALError('Unexpected', 'response range differs from the requested bytes');
  if (
    !range.limited &&
    total !== undefined &&
    BigInt(end) + 1n < total &&
    expected < (range.length ?? Infinity)
  )
    throw new OpenDALError('Unexpected', 'range stops before the requested end', { temporary: true });
  return expected;
}
function contentLength(headers: Headers) {
  const value = headers.get('content-length');
  if (value === null) return;
  if (!/^\d+$/.test(value)) throw new OpenDALError('Unexpected', 'invalid HTTP Content-Length');
  return BigInt(value);
}
function metadata(response: Response) {
  const headers = response.headers;
  const text = (key: string) => headers.get(key) ?? undefined;
  const last = text('last-modified');
  return new Metadata({
    contentLength:
      response.status === 206
        ? parseContentRange(headers.get('content-range')).total
        : contentLength(headers),
    lastModified: last && Number.isFinite(Date.parse(last)) ? new Date(last).toISOString() : undefined,
    contentType: text('content-type'),
    contentLanguage: text('content-language'),
    contentEncoding: text('content-encoding'),
    contentDisposition: text('content-disposition'),
    contentMd5: text('content-md5'),
    cacheControl: text('cache-control'),
    etag: text('etag'),
  });
}
async function discard(response: Response) {
  await response.body?.cancel().catch(() => {});
}
export class HttpBackend implements Backend {
  readonly scheme = 'http';
  readonly hints = new Hints(true, false, false);
  readonly capability = new Capability({
    read: true,
    stat: true,
    presignRead: true,
    presignStat: true,
    readWithSuffix: true,
    readWithIfMatch: true,
    readWithIfNoneMatch: true,
    readWithIfModifiedSince: true,
    readWithIfUnmodifiedSince: true,
    statWithIfMatch: true,
    statWithIfNoneMatch: true,
    statWithIfModifiedSince: true,
    statWithIfUnmodifiedSince: true,
  });
  get snapshotRoot() {
    return this.#base;
  }
  readonly #base: string;
  readonly #headers: Headers;
  readonly #fetch: typeof fetch;
  constructor(config: HttpConfig) {
    this.#base =
      endpointUrl(config.endpoint) +
      '/' +
      (config.root ? encodePath(config.root.replace(/\/+$/, '')) + '/' : '');
    this.#headers = new Headers(config.headers);
    if (config.token) this.#headers.set('authorization', 'Bearer ' + config.token);
    else if (config.username)
      this.#headers.set(
        'authorization',
        'Basic ' + Buffer.from(config.username + ':' + (config.password ?? '')).toString('base64'),
      );
    if ([...this.#headers].length)
      this.capability = new Capability({ ...this.capability, presignRead: false, presignStat: false });
    this.#fetch = config.fetch ?? globalThis.fetch;
  }
  #requestHeaders(options: StatOptions | ReadOptions, range?: string) {
    const headers = new Headers(this.#headers);
    headers.set('accept-encoding', 'identity');
    if (options.ifMatch !== undefined) headers.set('if-match', options.ifMatch);
    if (options.ifNoneMatch !== undefined) headers.set('if-none-match', options.ifNoneMatch);
    if (options.ifModifiedSince)
      headers.set('if-modified-since', new Date(options.ifModifiedSince).toUTCString());
    if (options.ifUnmodifiedSince)
      headers.set('if-unmodified-since', new Date(options.ifUnmodifiedSince).toUTCString());
    if (range) headers.set('range', range);
    return headers;
  }
  #request(method: string, path: string, options: StatOptions | ReadOptions, range?: string) {
    const headers = this.#requestHeaders(options, range);
    return this.#fetch(this.#base + encodePath(path), { method, headers, signal: options.signal });
  }
  async check(o: OperationOptions) {
    const response = await this.#request('HEAD', '', o);
    await discard(response);
    if (!response.ok && ![404, 405].includes(response.status)) throw httpError(response.status);
  }
  async stat(path: string, o: StatOptions) {
    let response = await this.#request('HEAD', path, o);
    if (response.status === 405 || response.status === 501) {
      await discard(response);
      response = await this.#request('GET', path, o, 'bytes=0-0');
    }
    try {
      const empty = response.status === 416 && response.headers.get('content-range') === 'bytes */0';
      if (!response.ok && !empty) throw httpError(response.status);
      const etag = response.headers.get('etag');
      checkResponseEtag(o, etag);
      // A 416 can describe the error body in Content-Length, even for an empty object.
      return empty ? new Metadata({ contentLength: 0n, etag: etag ?? undefined }) : metadata(response);
    } finally {
      await discard(response);
    }
  }
  async *read(path: string, o: ReadRequest, mode?: 'full' | 'identity') {
    // HTTP byte ranges address the encoded representation. When HEAD reports a
    // content coding, slice the decoded stream from the start of one response.
    const range = mode === 'full' ? undefined : rangeHeader(o.range);
    const response = await this.#request('GET', path, o, range);
    let skip = o.range.offset,
      left = o.range.length ?? Infinity;
    try {
      if (!response.ok) throw httpError(response.status);
      checkResponseEtag(o, response.headers.get('etag'));
      const declared = contentLength(response.headers);
      // Fetch can decode a compressed body while retaining its wire length.
      const encoded = hasContentCoding(response.headers.get('content-encoding'));
      if (encoded && (response.status === 206 || mode === 'identity'))
        unsupported('HTTP byte ranges require identity encoding');
      let expected = encoded ? undefined : declared;
      if (response.status === 206) {
        if (!range) throw new OpenDALError('Unexpected', 'unexpected partial HTTP response');
        const length = BigInt(rangeLength(response.headers.get('content-range'), o.range));
        if (expected !== undefined && expected !== length)
          throw new OpenDALError('Unexpected', 'HTTP Content-Length differs from Content-Range');
        expected = length;
        skip = 0;
      } else {
        // A server may ignore Range and return the full representation.
        verifyObjectSize(o.range, expected);
      }
      if (!response.body) {
        if (expected || declared)
          throw new OpenDALError('Unexpected', 'missing HTTP body', { temporary: true });
        return;
      }
      const reader = response.body.getReader();
      let total = 0n;
      try {
        while (left > 0) {
          aborted(o.signal);
          const { value, done } = await reader.read();
          if (done) {
            // A server may ignore Range. Only require the full body if we reached EOF.
            if (expected !== undefined && total < expected)
              throw new OpenDALError('Unexpected', 'truncated HTTP response', { temporary: true });
            break;
          }
          total += BigInt(value.length);
          if (expected !== undefined && total > expected)
            throw new OpenDALError('Unexpected', 'HTTP response exceeds its declared length');
          if (skip >= value.length) {
            skip -= value.length;
            continue;
          }
          const count = Math.min(left, value.length - skip);
          const chunk = Buffer.from(value.buffer, value.byteOffset + skip, count);
          left -= count;
          skip = 0;
          yield chunk;
        }
      } finally {
        reader.releaseLock();
      }
    } finally {
      await discard(response);
    }
  }
  async presign(
    op: PresignOperation,
    path: string,
    _expires: number,
    options: ReadRequest | StatOptions,
  ): Promise<PresignedRequest> {
    if (op !== 'stat' && op !== 'read') unsupported(op);
    if ([...this.#headers].length)
      unsupported('presigning an authenticated HTTP endpoint would expose configured headers');
    const headers = this.#requestHeaders(
      options,
      'range' in options ? rangeHeader(options.range) : undefined,
    );
    headers.delete('accept-encoding');
    return {
      method: op === 'read' ? 'GET' : 'HEAD',
      url: this.#base + encodePath(path),
      headers: Object.fromEntries(headers),
    };
  }
}
