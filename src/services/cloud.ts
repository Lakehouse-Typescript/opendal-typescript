import { checkConditions } from '../options.js';
import { PassThrough } from 'node:stream';
import type { Backend, ReadRequest, WriteSink } from '../backend.js';
import { aborted, missing, OpenDALError, storageError } from '../errors.js';
import {
  directory,
  Hints,
  type Capability,
  type CopyOptions,
  type DeleteOptions,
  type Entry,
  type ListOptions,
  type Metadata,
  type OperationOptions,
  type StatOptions,
  type WriteOptions,
} from '../model.js';

export class UploadSource extends PassThrough {
  size = 0n;
}

// A complete response can still be shorter than the object seen by stat.
// Check the entire source before the destination can publish a replacement.
async function transferObject(
  backend: Backend,
  path: string,
  options: StatOptions,
  size: bigint | null,
  sink: WriteSink,
) {
  const range = { offset: 0, exact: false, limited: false };
  let received = 0n;
  for await (const chunk of backend.read(path, { ...options, range })) {
    received += BigInt(chunk.length);
    if (size !== null && received > size)
      throw new OpenDALError('Unexpected', `source exceeds its reported size of ${size} bytes`);
    await sink.write(chunk);
  }
  aborted(options.signal);
  if (size !== null && received < size)
    throw new OpenDALError('Unexpected', `expected ${size} source bytes, received ${received}`, {
      temporary: true,
    });
}

export abstract class CloudBackend implements Backend {
  abstract readonly scheme: string;
  abstract readonly capability: Capability;
  readonly hints = new Hints(true, true);
  readonly root: string;
  constructor(root = '') {
    this.root = root ? root.replace(/\/+$/, '') + '/' : '';
  }
  abstract list(prefix: string, o: ListOptions): AsyncIterable<Entry>;
  abstract read(path: string, o: ReadRequest): AsyncIterable<Buffer>;
  abstract upload(path: string, source: UploadSource, o: WriteOptions): Promise<Metadata>;
  abstract statObject(path: string, o: StatOptions): Promise<Metadata>;
  abstract deleteObject(path: string, o: DeleteOptions): Promise<void>;
  async check(o: OperationOptions) {
    for await (const _ of this.list('', { ...o, limit: 1 })) break;
  }
  async stat(path: string, o: StatOptions) {
    if (!path) return directory;
    if (!path.endsWith('/')) return this.statObject(path, o);
    for await (const _ of this.list(path, { signal: o.signal, recursive: true, limit: 1 })) return directory;
    return missing();
  }
  async createDir(path: string, o: OperationOptions) {
    if (!path) return;
    const sink = await this.writer(path, o);
    try {
      await sink.close();
    } catch (e) {
      await sink.abort().catch(() => {});
      throw e;
    }
  }
  async delete(path: string, o: DeleteOptions) {
    if (o.recursive) {
      for await (const item of this.list(path, { recursive: true, signal: o.signal })) {
        aborted(o.signal);
        await this.deleteObject(item.path(), { signal: o.signal });
      }
    } else if (path) await this.deleteObject(path, o);
  }
  async writer(path: string, o: WriteOptions): Promise<WriteSink> {
    if (o.append) return appendWriter(this, path, o);
    const input = new UploadSource();
    const controller = new AbortController();
    const signal = o.signal ? AbortSignal.any([controller.signal, o.signal]) : controller.signal;
    // The provider can reject before the first byte is written. Observe that rejection immediately.
    let failure: OpenDALError | undefined;
    input.on('error', () => {});
    const result = this.upload(path, input, { ...o, signal }).catch((e) => {
      failure = storageError(e);
      input.destroy(failure);
      return undefined;
    });
    return {
      async write(chunk) {
        if (failure) throw failure;
        input.size += BigInt(chunk.length);
        await new Promise<void>((resolve, reject) =>
          input.write(chunk, (error) => (error ? reject(failure ?? error) : resolve())),
        );
      },
      async close() {
        if (failure) throw failure;
        input.end();
        const meta = await result;
        if (failure) throw failure;
        return meta!;
      },
      async abort() {
        controller.abort();
        input.destroy(new OpenDALError('Aborted', 'upload aborted'));
        await result;
      },
    };
  }
  async copy(from: string, to: string, o: CopyOptions) {
    const source = await this.statObject(from, { version: o.sourceVersion, signal: o.signal });
    const headers = o.replaceMetadata
      ? o
      : {
          contentType: source.contentType ?? undefined,
          contentDisposition: source.contentDisposition ?? undefined,
          contentEncoding: source.contentEncoding ?? undefined,
          contentLanguage: source.contentLanguage ?? undefined,
          cacheControl: source.cacheControl ?? undefined,
          userMetadata: source.userMetadata ?? undefined,
        };
    const sink = await this.writer(to, { ...o, ...headers });
    try {
      const request = {
        signal: o.signal,
        version: o.sourceVersion ?? source.version ?? undefined,
        ifMatch: source.etag ?? undefined,
      };
      await transferObject(this, from, request, source.contentLength, sink);
      await sink.close();
    } catch (e) {
      await sink.abort().catch(() => {});
      throw e;
    }
  }
}

// Object services publish a replacement. Pin the source and destination to the same revision.
export async function appendWriter(
  backend: Backend & { writer(path: string, options: WriteOptions): Promise<WriteSink> },
  path: string,
  o: WriteOptions,
): Promise<WriteSink> {
  const options = { ...o, append: false };
  let current: Metadata | undefined;
  try {
    current = await backend.stat(path, { signal: o.signal });
  } catch (e) {
    if (storageError(e).kind !== 'NotFound') throw e;
  }
  checkConditions(current, options);
  if (!current)
    return backend.writer(path, {
      ...options,
      ifNotExists: true,
      ifNoneMatch: undefined,
      ifVersionNotMatch: undefined,
    });
  const match =
    backend.capability.writeWithIfMatch && current.etag
      ? { ifMatch: current.etag }
      : backend.capability.writeWithIfVersionMatch && current.version
        ? { ifVersionMatch: current.version }
        : undefined;
  if (!match) throw new OpenDALError('Unsupported', 'append requires a conditional write token');
  const sink = await backend.writer(path, {
    ...options,
    ...match,
    ifNoneMatch: undefined,
    ifVersionNotMatch: undefined,
    contentType: o.contentType ?? current.contentType ?? undefined,
    contentEncoding: o.contentEncoding ?? current.contentEncoding ?? undefined,
    contentLanguage: o.contentLanguage ?? current.contentLanguage ?? undefined,
    contentDisposition: o.contentDisposition ?? current.contentDisposition ?? undefined,
    cacheControl: o.cacheControl ?? current.cacheControl ?? undefined,
    userMetadata: o.userMetadata ?? current.userMetadata ?? undefined,
  });
  try {
    await transferObject(backend, path, { ...match, signal: o.signal }, current.contentLength, sink);
    return sink;
  } catch (e) {
    await sink.abort().catch(() => {});
    throw e;
  }
}
