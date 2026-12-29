import { Readable } from 'node:stream';
import type { Backend, ReadRequest, WriteSink } from './backend.js';
import { createBackend, parseUri, type OperatorOptions } from './config.js';
import { Dispatch } from './dispatch.js';
import { aborted, invalid, OpenDALError, storageError, unsupported } from './errors.js';
import { Layer } from './layers.js';
import {
  directory,
  Entry,
  EntryMode,
  type CapabilityName,
  type ComposeOptions,
  type ComposeSource,
  type CopyOptions,
  type DeleteOptions,
  type DeleterOptions,
  type Input,
  type ListOptions,
  type Metadata,
  type ObjectSnapshot,
  type SnapshotSource,
  type OpenRangeOptions,
  type OperationOptions,
  type PresignedRequest,
  type PresignOperation,
  type RangeSource,
  type ReadOptions,
  type RenameOptions,
  type RestoreOptions,
  type StatOptions,
  type WriteOptions,
} from './model.js';
import {
  bytes,
  copyUserMetadata,
  expandConditions,
  integer,
  range,
  requireCapability,
  strongEtag,
  validateCapabilities,
  validateConditions,
  validateWrite,
  verifyLength,
} from './options.js';
import { directoryPath, filePath, listing, normalizePath, pair, parent } from './path.js';
import { checkReadBound, readChunks, splitChunk } from './read.js';
import { hasContentCoding, HttpBackend } from './services/http.js';
import { exactStream, makeSnapshot, snapshotConditions } from './snapshot.js';
import {
  BlockingDeleter,
  BlockingLister,
  BlockingReader,
  BlockingWriter,
  Deleter,
  Lister,
  Reader,
  Writer,
} from './streams.js';

type Options<T> = T | null | undefined;
function required<T>(fn: T | undefined, name: string): T {
  return fn ?? unsupported(name);
}
function joinSignals(a?: AbortSignal, b?: AbortSignal) {
  return a && b ? AbortSignal.any([a, b]) : (a ?? b);
}
function isMissing(e: unknown) {
  return e instanceof OpenDALError && e.kind === 'NotFound';
}
function fromSource(source: string | ComposeSource, preferVersion: boolean) {
  const input = typeof source === 'string' ? { path: source } : source;
  return { ...expandConditions(input, preferVersion), path: filePath(input.path) };
}
async function commit(sink: WriteSink, content: Buffer) {
  try {
    await sink.write(content);
    return await sink.close();
  } catch (e) {
    await sink.abort().catch(() => {});
    throw e;
  }
}

// A producer can pause indefinitely between chunks. Keep just one abort
// listener per outstanding pull and observe any late rejection from next().
async function nextInput(iterator: AsyncIterator<Input>, signal: AbortSignal) {
  aborted(signal);
  let cancel!: () => void;
  try {
    return await new Promise<IteratorResult<Input>>((resolve, reject) => {
      cancel = () => reject(signal.reason);
      signal.addEventListener('abort', cancel, { once: true });
      Promise.resolve(iterator.next()).then(resolve, reject);
    });
  } finally {
    signal.removeEventListener('abort', cancel);
    aborted(signal);
  }
}

async function writeInput(
  writer: Writer,
  source: AsyncIterable<Input> | Iterable<Input>,
  signal?: AbortSignal,
) {
  aborted(signal);
  const iterator = signal && (source as AsyncIterable<Input>)[Symbol.asyncIterator]?.();
  if (!iterator || !signal) {
    for await (const chunk of source) await writer.write(chunk);
    return;
  }
  try {
    for (;;) {
      const item = await nextInput(iterator, signal);
      if (item.done) return;
      await writer.write(item.value);
    }
  } catch (error) {
    // Async generators queue return() behind a pending next(). A cancelled
    // transfer can release the destination while the producer winds down.
    if (signal.aborted && source instanceof Readable) source.destroy();
    const cleanup = Promise.resolve()
      .then(() => iterator.return?.())
      .catch(() => {});
    if (!signal.aborted) await cleanup;
    throw error;
  }
}

export class Operator {
  readonly #backend: Backend;
  readonly #dispatch: Dispatch;
  constructor(scheme: string | Backend, options?: Options<OperatorOptions>, layers: readonly Layer[] = []) {
    this.#backend = typeof scheme === 'string' ? createBackend(scheme, options ?? {}) : scheme;
    this.#dispatch = new Dispatch(this.#backend, layers);
  }
  static fromUri(uri: string, options?: Options<OperatorOptions>) {
    const parsed = parseUri(uri, options ?? {});
    return new Operator(parsed.scheme, parsed.options);
  }
  static fromBackend(backend: Backend) {
    return new Operator(backend);
  }
  get scheme() {
    return this.#backend.scheme;
  }
  capability() {
    return this.#dispatch.capability;
  }
  hints() {
    return this.#dispatch.hints;
  }
  layer(layer: Layer) {
    if (!(layer instanceof Layer)) invalid('expected a Layer');
    return new Operator(this.#backend, undefined, [...this.#dispatch.layers, layer]);
  }
  async close() {
    await this.#backend.close?.();
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }

  async check(options: OperationOptions = {}) {
    const b = this.#backend;
    await this.#dispatch.run(
      'check',
      '',
      options.signal,
      async (signal) => {
        if (b.check) await b.check({ signal });
        else await b.stat('', { signal });
      },
      true,
    );
  }
  checkSync() {
    this.#dispatch.sync('check', '', () => {
      required(this.#backend.statSync, 'statSync').call(this.#backend, '', {});
    });
  }
  #statOptions(options: Options<StatOptions>) {
    const o = { ...options };
    validateConditions(o);
    validateCapabilities(this.capability(), 'stat', o);
    return o;
  }
  async stat(path: string, options?: Options<StatOptions>) {
    const p = normalizePath(path),
      o = this.#statOptions(options);
    return this.#dispatch.run('stat', p, o.signal, (signal) => this.#backend.stat(p, { ...o, signal }), true);
  }
  statSync(path: string, options?: Options<StatOptions>) {
    const p = normalizePath(path),
      o = this.#statOptions(options);
    return this.#dispatch.sync(
      'stat',
      p,
      () => required(this.#backend.statSync, 'statSync').call(this.#backend, p, o),
      o.signal,
    );
  }
  async exists(path: string, options?: Options<StatOptions>) {
    try {
      await this.stat(path, options);
      return true;
    } catch (e) {
      if (isMissing(e)) return false;
      throw e;
    }
  }
  existsSync(path: string, options?: Options<StatOptions>) {
    try {
      this.statSync(path, options);
      return true;
    } catch (e) {
      if (isMissing(e)) return false;
      throw e;
    }
  }
  async createDir(path: string, options: OperationOptions = {}) {
    const p = directoryPath(path);
    requireCapability(this.capability(), 'createDir');
    return this.#dispatch.run(
      'createDir',
      p,
      options.signal,
      (signal) => required(this.#backend.createDir, 'createDir').call(this.#backend, p, { signal }),
      true,
    );
  }
  createDirSync(path: string) {
    const p = directoryPath(path);
    requireCapability(this.capability(), 'createDir');
    return this.#dispatch.sync('createDir', p, () =>
      required(this.#backend.createDirSync, 'createDirSync').call(this.#backend, p),
    );
  }
  #readOptions(options: Options<ReadOptions>): ReadRequest {
    const o = { ...options };
    validateConditions(o);
    validateCapabilities(this.capability(), 'read', o);
    return { ...o, range: range(o) };
  }
  async read(path: string, options?: Options<ReadOptions>) {
    return this.#read(path, options);
  }
  async #read(path: string, options: Options<ReadOptions>, fromStat = false) {
    const p = filePath(path),
      o = this.#readOptions(options);
    return this.#dispatch.run(
      'read',
      p,
      o.signal,
      async (signal) => {
        const chunks: Buffer[] = [];
        for await (const data of readChunks(this.#backend, p, { ...o, signal }, fromStat)) chunks.push(data);
        return chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks);
      },
      true,
    );
  }
  async readText(path: string, options?: Options<ReadOptions>) {
    return (await this.read(path, options)).toString('utf8');
  }
  /** Bind one path for format readers that fetch a footer and selected data blocks. */
  async openRangeSource(path: string, options?: Options<OpenRangeOptions>): Promise<RangeSource> {
    const { signal, version } = options ?? {};
    signal?.throwIfAborted();
    const p = filePath(path);
    const cap = this.capability();
    requireCapability(cap, 'read');
    if (version !== undefined) requireCapability(cap, 'readWithVersion');
    let meta: Metadata;
    try {
      meta = await this.stat(p, { signal, version });
    } finally {
      signal?.throwIfAborted();
    }
    if (meta.mode === EntryMode.DIR) throw new OpenDALError('IsADirectory', 'expected a file');
    if (this.#backend instanceof HttpBackend && hasContentCoding(meta.contentEncoding))
      unsupported('HTTP range sources require identity encoding');
    const length = meta.contentLength;
    if (length == null) unsupported('range reads require a known file size');
    const size = integer(length, 'file size');
    const conditions: ReadOptions = {};
    if (cap.readWithVersion) conditions.version = version ?? meta.version ?? undefined;
    // An S3 null version can be overwritten in place.
    if (conditions.version === undefined || conditions.version === 'null') {
      const etag = ['http', 's3'].includes(this.scheme) ? strongEtag(meta.etag) : meta.etag;
      if (cap.readWithIfMatch && etag && !etag.startsWith('W/')) {
        conditions.ifMatch = etag;
      } else if (cap.readWithIfVersionMatch && meta.version) {
        conditions.ifVersionMatch = meta.version;
      } else if (cap.readWithIfUnmodifiedSince && meta.lastModified) {
        conditions.ifUnmodifiedSince = meta.lastModified;
      }
    }
    return this.#rangeSource(p, size, conditions, signal);
  }
  #snapshotRoot() {
    return this.#backend.snapshotRoot ?? this.scheme;
  }
  /** Save the exact revision returned by write, writeStream or stat without another request. */
  snapshot(path: string, metadata: Metadata): ObjectSnapshot {
    return makeSnapshot(this.#snapshotRoot(), this.capability(), path, metadata);
  }
  /** Bind a JSON receipt for repeatable streaming and random access, including after a worker restart. */
  openSnapshot(snapshot: ObjectSnapshot, options: OperationOptions = {}): SnapshotSource {
    const { signal } = options;
    signal?.throwIfAborted();
    const conditions = snapshotConditions(this.#snapshotRoot(), snapshot);
    const { path, size } = snapshot;
    const request = this.#readOptions({ ...conditions, signal });
    const chunks = () =>
      this.#dispatch.iterate('reader.read', path, signal, (active) =>
        readChunks(this.#backend, path, { ...request, signal: active }, true),
      );
    return {
      ...this.#rangeSource(path, size, conditions, signal),
      [Symbol.asyncIterator]() {
        return exactStream(chunks(), size);
      },
    };
  }
  #rangeSource(p: string, size: number, conditions: ReadOptions, signal?: AbortSignal): RangeSource {
    return {
      size,
      readRange: async (offset, count, request) => {
        const active = joinSignals(signal, request);
        active?.throwIfAborted();
        if (
          !Number.isSafeInteger(offset) ||
          offset < 0 ||
          !Number.isSafeInteger(count) ||
          count < 0 ||
          count > size - offset
        ) {
          throw new OpenDALError('RangeNotSatisfied', 'requested bytes fall outside the file');
        }
        if (count === 0) return new Uint8Array();
        try {
          return await this.#read(p, { ...conditions, offset, size: count, signal: active }, true);
        } finally {
          active?.throwIfAborted();
        }
      },
    };
  }
  async reader(path: string, options?: Options<ReadOptions>) {
    const p = filePath(path),
      o = this.#readOptions(options);
    aborted(o.signal);
    const controller = new AbortController();
    const chunks = this.#dispatch.iterate(
      'reader.read',
      p,
      joinSignals(o.signal, controller.signal),
      (signal) => readChunks(this.#backend, p, { ...o, signal }),
    );
    return new Reader(chunks, () => controller.abort(), o.signal);
  }
  async createReadStream(path: string, options?: Options<ReadOptions>) {
    return (await this.reader(path, options)).createReadStream();
  }
  *#blockingChunks(p: string, o: ReadRequest) {
    if (o.range.length === 0) return;
    const source = required(this.#backend.readSync, 'readSync').call(this.#backend, p, o);
    let count = 0;
    try {
      for (const data of source) {
        aborted(o.signal);
        count += data.length;
        checkReadBound(count, o.range.length);
        if (o.chunk && data.length > o.chunk) yield* splitChunk(data, o.chunk, o.signal);
        else if (data.length) yield data;
      }
      verifyLength(o.range, count);
    } catch (e) {
      throw storageError(e, { scheme: this.scheme, operation: 'read', path: p });
    }
  }
  readerSync(path: string, options?: Options<ReadOptions>) {
    const p = filePath(path),
      o = this.#readOptions(options);
    return this.#dispatch.sync(
      'reader',
      p,
      () => new BlockingReader(this.#blockingChunks(p, o), o.signal),
      o.signal,
    );
  }
  readSync(path: string, options?: Options<ReadOptions>) {
    return Buffer.concat([...this.readerSync(path, options)]);
  }
  readTextSync(path: string, options?: Options<ReadOptions>) {
    return this.readSync(path, options).toString('utf8');
  }

  #writeOptions(options: Options<WriteOptions>) {
    const o = validateWrite(options ?? {}, this.capability().writeWithIfVersionMatch);
    validateCapabilities(this.capability(), 'write', o);
    return o;
  }
  async #sink(path: string, o: WriteOptions) {
    const sink = await required(this.#backend.writer, 'writer').call(this.#backend, path, o);
    if (o.signal?.aborted) {
      await sink.abort().catch(() => {});
      aborted(o.signal);
    }
    return sink;
  }
  async write(path: string, content: Input, options?: Options<WriteOptions>) {
    const p = filePath(path),
      o = this.#writeOptions(options),
      data = bytes(content);
    if (!data.length) requireCapability(this.capability(), 'writeCanEmpty');
    return this.#dispatch.run(
      'write',
      p,
      o.signal,
      async (signal) => commit(await this.#sink(p, { ...o, signal }), data),
      false,
      data.length,
    );
  }
  async writer(path: string, options?: Options<WriteOptions>) {
    const p = filePath(path),
      o = this.#writeOptions(options);
    const controller = new AbortController();
    const signal = joinSignals(o.signal, controller.signal);
    const run = <T>(operation: string, fn: () => Promise<T>, size?: number) =>
      this.#dispatch.run(
        operation,
        p,
        signal,
        async (effective) => {
          const cancel = () => controller.abort(effective?.reason);
          effective?.addEventListener('abort', cancel, { once: true });
          try {
            return await fn();
          } finally {
            effective?.removeEventListener('abort', cancel);
          }
        },
        false,
        size,
      );
    const sink = await run('writer', () => this.#sink(p, { ...o, signal }));
    return new Writer(
      {
        write: (chunk) => run('writer.write', () => sink.write(chunk), chunk.length),
        close: () => run('writer.close', () => sink.close()),
        abort: async () => {
          controller.abort();
          await sink.abort();
        },
      },
      o.signal,
    );
  }
  async createWriteStream(path: string, options?: Options<WriteOptions>) {
    return (await this.writer(path, options)).createWriteStream();
  }
  async writeStream(
    path: string,
    source: AsyncIterable<Input> | Iterable<Input>,
    options?: Options<WriteOptions>,
  ) {
    const signal = options?.signal;
    const writer = await this.writer(path, options);
    try {
      await writeInput(writer, source, signal);
      await writer.close();
      return writer.metadata!;
    } catch (e) {
      await writer.abort().catch(() => {});
      throw e;
    }
  }
  writerSync(path: string, options?: Options<WriteOptions>) {
    const p = filePath(path),
      o = this.#writeOptions(options);
    const run = <T>(fn: () => T) => this.#dispatch.sync('write', p, fn, o.signal);
    const sink = run(() => required(this.#backend.writerSync, 'writerSync').call(this.#backend, p, o));
    return new BlockingWriter(
      {
        write: (chunk) => run(() => sink.write(chunk)),
        close: () => run(() => sink.close()),
        abort: () => sink.abort(),
      },
      o.signal,
    );
  }
  writeSync(path: string, content: Input, options?: Options<WriteOptions>) {
    const writer = this.writerSync(path, options);
    writer.write(content);
    writer.close();
    return writer.metadata!;
  }

  #copyOptions(options: Options<CopyOptions>) {
    const o = expandConditions({ ...options }, this.capability().copyWithIfVersionMatch);
    o.userMetadata = copyUserMetadata(o.userMetadata);
    validateConditions(o);
    validateCapabilities(this.capability(), 'copy', o);
    if (o.concurrent !== undefined) integer(o.concurrent, 'concurrent', 1);
    if (o.chunk !== undefined) integer(o.chunk, 'chunk', 1);
    if (o.sourceContentLengthHint !== undefined)
      integer(o.sourceContentLengthHint, 'sourceContentLengthHint');
    if (
      !o.replaceMetadata &&
      (o.userMetadata ||
        o.contentType ||
        o.contentLanguage ||
        o.contentDisposition ||
        o.cacheControl ||
        o.contentEncoding)
    )
      invalid('set replaceMetadata to supply destination metadata');
    return o;
  }
  async copy(from: string, to: string, options?: Options<CopyOptions>) {
    const [a, b] = pair(from, to),
      o = this.#copyOptions(options);
    return this.#dispatch.run('copy', a, o.signal, (signal) =>
      required(this.#backend.copy, 'copy').call(this.#backend, a, b, { ...o, signal }),
    );
  }
  copySync(from: string, to: string, options?: Options<CopyOptions>) {
    const [a, b] = pair(from, to),
      o = this.#copyOptions(options);
    return this.#dispatch.sync(
      'copy',
      a,
      () => required(this.#backend.copySync, 'copySync').call(this.#backend, a, b, o),
      o.signal,
    );
  }
  async copyTo(from: string, destination: Operator, to: string, options?: Options<WriteOptions>) {
    if (this.#backend === destination.#backend) pair(from, to);
    // Capture the destination guard before opening the source. Pass only
    // the expanded condition to the writer to avoid expanding it twice.
    const { ifNotChanged: _prior, ...target } = destination.#writeOptions(options);
    const reader = await this.reader(from, { signal: target.signal });
    try {
      return await destination.writeStream(to, reader, target);
    } finally {
      await reader.close();
    }
  }
  async rename(from: string, to: string, options?: Options<RenameOptions>) {
    const [a, b] = pair(from, to),
      o = { ...options };
    validateCapabilities(this.capability(), 'rename', o);
    return this.#dispatch.run('rename', a, o.signal, (signal) =>
      required(this.#backend.rename, 'rename').call(this.#backend, a, b, { ...o, signal }),
    );
  }
  renameSync(from: string, to: string, options?: Options<RenameOptions>) {
    const [a, b] = pair(from, to),
      o = { ...options };
    validateCapabilities(this.capability(), 'rename', o);
    return this.#dispatch.sync(
      'rename',
      a,
      () => required(this.#backend.renameSync, 'renameSync').call(this.#backend, a, b, o),
      o.signal,
    );
  }
  #composeOptions(sources: readonly (string | ComposeSource)[], options: ComposeOptions) {
    if (!sources.length) invalid('compose needs at least one source');
    const cap = this.capability();
    // Compose commits through a writer. Choose one condition supported by both operations.
    const { ifNotChanged: _prior, ...target } = expandConditions(
      options,
      cap.composeWithIfVersionMatch && cap.writeWithIfVersionMatch,
    );
    validateCapabilities(cap, 'compose', target);
    const items = sources.map((source) => {
      const s = fromSource(source, cap.readWithIfVersionMatch);
      if (s.version !== undefined) requireCapability(cap, 'composeWithSourceVersion');
      if (s.ifMatch !== undefined) requireCapability(cap, 'composeWithSourceIfMatch');
      return s;
    });
    return { items, target };
  }
  async compose(
    sources: readonly (string | ComposeSource)[],
    to: string,
    options?: Options<ComposeOptions>,
  ): Promise<Metadata> {
    const { items, target } = this.#composeOptions(sources, options ?? {});
    const writer = await this.writer(to, target);
    try {
      for (const { path, ...o } of items) {
        const reader = await this.reader(path, { ...o, signal: target.signal });
        for await (const data of reader) await writer.write(data);
      }
      await writer.close();
      return writer.metadata!;
    } catch (e) {
      await writer.abort().catch(() => {});
      throw e;
    }
  }
  composeSync(
    sources: readonly (string | ComposeSource)[],
    to: string,
    options?: Options<ComposeOptions>,
  ): Metadata {
    const { items, target } = this.#composeOptions(sources, options ?? {});
    const writer = this.writerSync(to, target);
    try {
      for (const { path, ...o } of items)
        for (const data of this.readerSync(path, { ...o, signal: target.signal })) writer.write(data);
      writer.close();
      return writer.metadata!;
    } finally {
      writer.abort();
    }
  }
  async restore(path: string, options?: Options<RestoreOptions>) {
    const p = filePath(path),
      o = { ...options };
    validateCapabilities(this.capability(), 'restore', o);
    return this.#dispatch.run('restore', p, o.signal, (signal) =>
      required(this.#backend.restore, 'restore').call(this.#backend, p, { ...o, signal }),
    );
  }
  restoreSync(path: string, options?: Options<RestoreOptions>) {
    const p = filePath(path),
      o = { ...options };
    validateCapabilities(this.capability(), 'restore', o);
    return this.#dispatch.sync(
      'restore',
      p,
      () => required(this.#backend.restoreSync, 'restoreSync').call(this.#backend, p, o),
      o.signal,
    );
  }
  #deleteOptions(options: Options<DeleteOptions>) {
    const o = expandConditions({ ...options }, this.capability().deleteWithIfVersionMatch);
    validateConditions(o);
    validateCapabilities(this.capability(), 'delete', o);
    if (
      o.recursive &&
      [o.ifMatch, o.ifNoneMatch, o.version, o.ifVersionMatch, o.ifVersionNotMatch].some(
        (v) => v !== undefined,
      )
    )
      invalid('recursive deletion requires an unconditional path');
    return o;
  }
  async delete(path: string, options?: Options<DeleteOptions>) {
    const p = normalizePath(path),
      o = this.#deleteOptions(options);
    return this.#dispatch.run('delete', p, o.signal, (signal) =>
      required(this.#backend.delete, 'delete').call(this.#backend, p, { ...o, signal }),
    );
  }
  deleteSync(path: string, options?: Options<DeleteOptions>) {
    const p = normalizePath(path),
      o = this.#deleteOptions(options);
    return this.#dispatch.sync(
      'delete',
      p,
      () => required(this.#backend.deleteSync, 'deleteSync').call(this.#backend, p, o),
      o.signal,
    );
  }
  async deleter(options?: Options<DeleterOptions>) {
    requireCapability(this.capability(), 'delete');
    const signal = options?.signal;
    return new Deleter(
      (path, o) => this.delete(path, { ...o, signal: joinSignals(o?.signal, signal) }),
      options?.concurrent,
    );
  }
  deleterSync(options?: Options<DeleterOptions>) {
    requireCapability(this.capability(), 'delete');
    requireCapability(this.capability(), 'blocking');
    integer(options?.concurrent ?? 1, 'concurrent', 1);
    const signal = options?.signal;
    return new BlockingDeleter((path, o) =>
      this.deleteSync(path, { ...o, signal: joinSignals(o?.signal, signal) }),
    );
  }
  async remove(paths: Iterable<string> | AsyncIterable<string>, options?: Options<DeleterOptions>) {
    if (typeof paths === 'string') invalid('remove expects an iterable of paths');
    const d = await this.deleter(options);
    try {
      for await (const path of paths) await d.delete(path);
    } catch (e) {
      await d.close().catch(() => {});
      throw e;
    }
    await d.close();
  }
  removeSync(paths: Iterable<string>, options?: Options<DeleterOptions>) {
    if (typeof paths === 'string') invalid('removeSync expects an iterable of paths');
    const d = this.deleterSync(options);
    for (const path of paths) d.delete(path);
    d.close();
  }
  async removeAll(path: string, options: OperationOptions = {}) {
    return this.delete(path, { ...options, recursive: true });
  }
  removeAllSync(path: string) {
    this.deleteSync(path, { recursive: true });
  }

  #listing(path: string, options: Options<ListOptions>) {
    const prefix = normalizePath(path);
    const o = { ...options };
    if (o.limit !== undefined) integer(o.limit, 'list limit', 1, 0xffffffff);
    if (o.startAfter !== undefined) o.startAfter = normalizePath(o.startAfter);
    validateCapabilities(this.capability(), 'list', o);
    aborted(o.signal);
    const { recursive, accept } = listing(prefix, o);
    return { prefix, options: { ...o, recursive }, accept };
  }
  async lister(path: string, options?: Options<ListOptions>) {
    const { prefix, options: o, accept } = this.#listing(path, options);
    const backend = this.#backend;
    const list = required(backend.list, 'list');
    const raw = this.#dispatch.iterate('lister.next', prefix, o.signal, (signal) =>
      list.call(backend, prefix, { ...o, signal }),
    );
    async function* entries() {
      // Flat object listings carry keys. A recursive glob can also select their implicit parents.
      const synthesize =
        o.glob && o.recursive && backend.hints.fileAndDirCoexist && !backend.capability.blocking;
      const base = parent(prefix);
      let previous = '';
      for await (const entry of raw) {
        const path = entry.path();
        if (synthesize) {
          for (
            let i = path.indexOf('/', base.length);
            i >= 0 && i < path.length - 1;
            i = path.indexOf('/', i + 1)
          ) {
            const dir = path.slice(0, i + 1);
            if (!previous.startsWith(dir) && accept(dir)) yield new Entry(dir, directory);
          }
          previous = path;
        }
        if (accept(path)) yield entry;
      }
    }
    return new Lister(entries());
  }
  async list(path: string, options?: Options<ListOptions>) {
    const lister = await this.lister(path, options);
    const entries: Entry[] = [];
    try {
      for await (const e of lister) entries.push(e);
    } finally {
      await lister.close();
    }
    return entries;
  }
  listerSync(path: string, options?: Options<ListOptions>) {
    const { prefix, options: o, accept } = this.#listing(path, options);
    const b = this.#backend;
    const raw = this.#dispatch.sync(
      'list',
      prefix,
      () => required(b.listSync, 'listSync').call(b, prefix, o),
      o.signal,
    );
    function* entries() {
      try {
        for (const entry of raw) if (accept(entry.path())) yield entry;
      } catch (e) {
        throw storageError(e, { operation: 'list', scheme: b.scheme, path: prefix });
      }
    }
    return new BlockingLister(entries());
  }
  listSync(path: string, options?: Options<ListOptions>) {
    return [...this.listerSync(path, options)];
  }

  async #presign(
    op: PresignOperation,
    path: string,
    expires: number,
    options: ReadOptions | StatOptions | WriteOptions | DeleteOptions,
  ): Promise<PresignedRequest> {
    integer(expires, 'expires', 1, 0xffffffff);
    const p = filePath(path);
    requireCapability(this.capability(), ('presign' + op[0]!.toUpperCase() + op.slice(1)) as CapabilityName);
    const o =
      op === 'write'
        ? this.#writeOptions(options as WriteOptions)
        : op === 'delete'
          ? this.#deleteOptions(options as DeleteOptions)
          : op === 'read'
            ? this.#readOptions(options as ReadOptions)
            : this.#statOptions(options as StatOptions);
    if ('recursive' in o && o.recursive) unsupported('recursive presigned deletion');
    if ('range' in o && o.range.length === 0) invalid('presigned ranges require a positive length');
    if ('append' in o && o.append) unsupported('presigned append');
    return this.#dispatch.run('presign', p, o.signal, () =>
      required(this.#backend.presign, 'presign').call(this.#backend, op, p, expires, o),
    );
  }
  presignRead(path: string, expires: number, options: ReadOptions = {}) {
    return this.#presign('read', path, expires, options);
  }
  presignStat(path: string, expires: number, options: StatOptions = {}) {
    return this.#presign('stat', path, expires, options);
  }
  presignWrite(path: string, expires: number, options: WriteOptions = {}) {
    return this.#presign('write', path, expires, options);
  }
  presignDelete(path: string, expires: number, options: DeleteOptions = {}) {
    return this.#presign('delete', path, expires, options);
  }
}
