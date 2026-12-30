import type { Backend, ReadRequest } from './backend.js';
import { aborted, OpenDALError } from './errors.js';
import { checkResponseEtag, strongEtag, verifyLength } from './options.js';
import { hasContentCoding, HttpBackend } from './services/http.js';

export function checkReadBound(count: number, length?: number) {
  if (length !== undefined && count > length)
    throw new OpenDALError('Unexpected', 'backend exceeded byte range');
}

export function* splitChunk(buffer: Buffer, chunk: number, signal?: AbortSignal) {
  for (let i = 0; i < buffer.length; i += chunk) {
    aborted(signal);
    yield buffer.subarray(i, i + chunk);
  }
}

function readObject(backend: Backend, path: string, o: ReadRequest) {
  return backend instanceof HttpBackend && o.range.objectSize !== undefined
    ? backend.read(path, o, 'identity')
    : backend.read(path, o);
}

export async function* readChunks(backend: Backend, path: string, o: ReadRequest) {
  if (o.range.length === 0) return;
  const { chunk, concurrent = 1 } = o;
  let count = 0;
  const source =
    chunk && concurrent > 1 && ['s3', 'http'].includes(backend.scheme)
      ? parallel(backend, path, o, chunk, concurrent)
      : readObject(backend, path, o);
  for await (const buffer of source) {
    aborted(o.signal);
    count += buffer.length;
    checkReadBound(count, o.range.length);
    if (chunk && buffer.length > chunk) yield* splitChunk(buffer, chunk, o.signal);
    else if (buffer.length) yield buffer;
  }
  verifyLength(o.range, count);
}
async function* parallel(backend: Backend, path: string, o: ReadRequest, chunk: number, concurrent: number) {
  const controller = new AbortController();
  const signal = o.signal ? AbortSignal.any([o.signal, controller.signal]) : controller.signal;
  const stat = await backend.stat(path, {
    version: o.version,
    ifMatch: o.ifMatch,
    ifNoneMatch: o.ifNoneMatch,
    ifModifiedSince: o.ifModifiedSince,
    ifUnmodifiedSince: o.ifUnmodifiedSince,
    signal,
  });
  // HEAD evaluated the caller's conditions. A wildcard or a list of acceptable
  // ETags could still select different objects for consecutive range requests.
  checkResponseEtag(o, stat.etag);
  const etag = strongEtag(stat.etag);
  const version = o.version ?? (backend.capability.readWithVersion && !etag ? stat.version : undefined);
  const pinned = {
    ...o,
    signal,
    version: version ?? undefined,
    ifMatch: etag ?? o.ifMatch,
    ifNoneMatch: etag ? undefined : o.ifNoneMatch,
    ifModifiedSince: etag && o.ifNoneMatch !== undefined ? undefined : o.ifModifiedSince,
  };
  if (backend instanceof HttpBackend && hasContentCoding(stat.contentEncoding)) {
    yield* backend.read(path, pinned, 'full');
    return;
  }
  if (
    stat.contentLength === null ||
    stat.contentLength > BigInt(Number.MAX_SAFE_INTEGER) ||
    (!etag && (!version || version === 'null'))
  ) {
    yield* backend.read(path, o);
    return;
  }
  const start = o.range.offset;
  const objectSize = Number(stat.contentLength);
  const end = Math.min(objectSize, start + (o.range.length ?? Infinity));
  const promise = async (offset: number) => {
    const length = Math.min(chunk, end - offset);
    const parts: Buffer[] = [];
    try {
      const request = {
        ...pinned,
        range: { offset, length, objectSize, exact: true, limited: false },
      };
      let received = 0;
      for await (const data of readObject(backend, path, request)) {
        received += data.length;
        checkReadBound(received, length);
        parts.push(data);
      }
      verifyLength(request.range, received);
      const value = parts.length === 1 ? parts[0]! : Buffer.concat(parts, received);
      return { value };
    } catch (error) {
      // An earlier request may be waiting for data indefinitely. Wake it and
      // preserve the original failure even when cancellation raises AbortError.
      controller.abort(error);
      return { error };
    }
  };
  const pending: Array<ReturnType<typeof promise>> = [];
  let offset = start;
  try {
    while (offset < end || pending.length) {
      signal.throwIfAborted();
      while (offset < end && pending.length < concurrent) {
        pending.push(promise(offset));
        offset += chunk;
      }
      const result = await pending.shift()!;
      signal.throwIfAborted();
      if ('error' in result) throw result.error;
      yield result.value;
    }
  } finally {
    controller.abort();
    await Promise.all(pending);
  }
}
