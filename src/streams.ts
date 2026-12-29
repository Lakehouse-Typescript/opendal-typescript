import { Readable, Writable, type ReadableOptions, type WritableOptions } from 'node:stream';
import type { BlockingWriteSink, WriteSink } from './backend.js';
import { aborted, invalid, OpenDALError } from './errors.js';
import type { DeleteOptions, Entry, Input, Metadata } from './model.js';
import { bytes, integer } from './options.js';

class Queue {
  #tail: Promise<void> = Promise.resolve();
  run<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.#tail.then(fn);
    this.#tail = result.then(
      () => {},
      () => {},
    );
    return result;
  }
}
function closed(): never {
  throw new OpenDALError('Closed', 'handle has been closed');
}
function target(data: Uint8Array) {
  if (!(data instanceof Uint8Array)) invalid('read requires a Uint8Array');
  return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
}
function streamSignal(handle?: AbortSignal, stream?: AbortSignal) {
  return handle && stream ? AbortSignal.any([handle, stream]) : (handle ?? stream);
}
function disposeOnAbort(signal: AbortSignal | undefined, dispose: () => void | Promise<void>) {
  if (!signal) return;
  const cancel = () => {
    try {
      dispose()?.catch(() => {});
    } catch {
      /* Keep the cancellation as the primary error. */
    }
  };
  if (signal.aborted) {
    cancel();
    return;
  }
  signal.addEventListener('abort', cancel, { once: true });
  return () => signal.removeEventListener('abort', cancel);
}
const empty = Buffer.alloc(0);
class Remainder {
  data: Buffer = empty;
  take(size: number) {
    const result = this.data.subarray(0, size);
    this.data = result.length === this.data.length ? empty : this.data.subarray(result.length);
    return result;
  }
}
export class Reader implements AsyncIterable<Buffer> {
  readonly #queue = new Queue();
  readonly #rest = new Remainder();
  readonly #iterator: AsyncIterator<Buffer>;
  #done = false;
  readonly #detach;
  constructor(
    source: AsyncIterable<Buffer>,
    private readonly cancel?: () => void,
    private readonly signal?: AbortSignal,
  ) {
    this.#iterator = source[Symbol.asyncIterator]();
    this.#detach = disposeOnAbort(signal, () => this.close());
  }
  async #chunk(size: number) {
    aborted(this.signal);
    try {
      while (!this.#rest.data.length && !this.#done) {
        const item = await this.#iterator.next();
        aborted(this.signal);
        if (item.done) this.#done = true;
        else this.#rest.data = item.value;
      }
    } catch (error) {
      this.#detach?.();
      throw error;
    }
    if (this.#done) this.#detach?.();
    return this.#rest.data.length ? this.#rest.take(size) : null;
  }
  async readChunk(maxBytes: number) {
    integer(maxBytes, 'maxBytes', 1, 0xffffffff);
    return this.#queue.run(() => this.#chunk(maxBytes));
  }
  async read(view: Uint8Array) {
    const dest = target(view);
    return this.#queue.run(async () => {
      aborted(this.signal);
      let offset = 0;
      while (offset < dest.length) {
        const chunk = await this.#chunk(dest.length - offset);
        aborted(this.signal);
        if (!chunk) break;
        offset += chunk.copy(dest, offset);
      }
      return BigInt(offset);
    });
  }
  async close() {
    this.#detach?.();
    this.cancel?.();
    await this.#queue.run(async () => {
      if (this.#done) return;
      this.#done = true;
      this.#rest.data = empty;
      await this.#iterator.return?.();
    });
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }
  async *[Symbol.asyncIterator]() {
    try {
      for (;;) {
        const value = await this.readChunk(65536);
        if (!value) return;
        yield value;
      }
    } finally {
      await this.close();
    }
  }
  createReadStream(options?: ReadableOptions) {
    const reader = this;
    return new Readable({
      ...options,
      signal: streamSignal(this.signal, options?.signal),
      read(size) {
        reader.readChunk(Math.max(1, size)).then(
          (data) => {
            if (!this.destroyed) this.push(data);
          },
          (e) => this.destroy(e),
        );
      },
      destroy(error, done) {
        reader.close().then(
          () => done(error),
          (e) => done(error ?? e),
        );
      },
    });
  }
  createWebStream() {
    return Readable.toWeb(this.createReadStream()) as ReadableStream<Uint8Array>;
  }
}
export class BlockingReader implements Iterable<Buffer> {
  readonly #iterator: Iterator<Buffer>;
  readonly #rest = new Remainder();
  #done = false;
  readonly #detach;
  constructor(
    source: Iterable<Buffer>,
    private readonly signal?: AbortSignal,
  ) {
    this.#iterator = source[Symbol.iterator]();
    this.#detach = disposeOnAbort(signal, () => this.close());
  }
  readChunk(maxBytes: number) {
    integer(maxBytes, 'maxBytes', 1, 0xffffffff);
    aborted(this.signal);
    try {
      while (!this.#rest.data.length && !this.#done) {
        const item = this.#iterator.next();
        aborted(this.signal);
        if (item.done) this.#done = true;
        else this.#rest.data = item.value;
      }
    } catch (error) {
      this.#detach?.();
      throw error;
    }
    if (this.#done) this.#detach?.();
    return this.#rest.data.length ? this.#rest.take(maxBytes) : null;
  }
  read(view: Uint8Array) {
    const dest = target(view);
    aborted(this.signal);
    let offset = 0;
    while (offset < dest.length) {
      const chunk = this.readChunk(dest.length - offset);
      if (!chunk) break;
      offset += chunk.copy(dest, offset);
    }
    return BigInt(offset);
  }
  close() {
    this.#detach?.();
    if (this.#done) return;
    this.#done = true;
    this.#rest.data = empty;
    this.#iterator.return?.();
  }
  [Symbol.dispose]() {
    this.close();
  }
  *[Symbol.iterator]() {
    try {
      for (;;) {
        const value = this.readChunk(65536);
        if (!value) return;
        yield value;
      }
    } finally {
      this.close();
    }
  }
  createReadStream(options?: ReadableOptions) {
    const reader = this;
    return new Readable({
      ...options,
      signal: streamSignal(this.signal, options?.signal),
      read(size) {
        try {
          this.push(reader.readChunk(Math.max(1, size)));
        } catch (e) {
          this.destroy(e as Error);
        }
      },
      destroy(error, done) {
        try {
          reader.close();
          done(error);
        } catch (e) {
          done(error ?? (e as Error));
        }
      },
    });
  }
}

interface WritableHandle {
  write(value: Input): Promise<void> | void;
  close(): Promise<void> | void;
  abort(): Promise<void> | void;
}
function writable(handle: WritableHandle, options?: WritableOptions, signal?: AbortSignal) {
  let committed = false;
  let pending = Promise.resolve();
  return new Writable({
    ...options,
    signal: streamSignal(signal, options?.signal),
    write(chunk, encoding, done) {
      pending = Promise.resolve().then(() =>
        handle.write(typeof chunk === 'string' ? Buffer.from(chunk, encoding) : chunk),
      );
      pending.then(() => done(), done);
    },
    final(done) {
      pending = Promise.resolve()
        .then(() => handle.close())
        .then(() => {
          committed = true;
        });
      pending.then(() => done(), done);
    },
    destroy(error, done) {
      pending
        .catch((e) => {
          error ??= e;
        })
        .then(async () => {
          if (!committed) await handle.abort();
        })
        .then(
          () => done(error),
          (e) => done(error ?? e),
        );
    },
  });
}
export class Writer {
  readonly #queue = new Queue();
  #state: 'open' | 'aborted' | 'committed' = 'open';
  #metadata?: Metadata;
  get metadata() {
    return this.#metadata;
  }
  readonly #detach;
  constructor(
    private readonly sink: WriteSink,
    private readonly signal?: AbortSignal,
  ) {
    this.#detach = disposeOnAbort(signal, () => this.abort());
  }
  async #abort() {
    if (this.#state !== 'open') return;
    this.#state = 'aborted';
    this.#detach?.();
    await this.sink.abort();
  }
  async #perform(fn: () => Promise<void>) {
    aborted(this.signal);
    if (this.#state !== 'open') closed();
    try {
      await fn();
    } catch (e) {
      await this.#abort().catch(() => {});
      throw e;
    }
  }
  async write(input: Input) {
    const data = bytes(input);
    return this.#queue.run(() => this.#perform(() => this.sink.write(data)));
  }
  close() {
    return this.#queue.run(async () => {
      if (this.#state === 'committed') return;
      await this.#perform(async () => {
        this.#metadata = await this.sink.close();
        this.#state = 'committed';
        this.#detach?.();
      });
    });
  }
  abort() {
    return this.#queue.run(() => this.#abort());
  }
  async [Symbol.asyncDispose]() {
    await this.abort();
  }
  createWriteStream(options?: WritableOptions) {
    return writable(this, options, this.signal);
  }
  createWebStream() {
    return Writable.toWeb(this.createWriteStream()) as WritableStream<Uint8Array>;
  }
}
export class BlockingWriter {
  #state: 'open' | 'aborted' | 'committed' = 'open';
  #metadata?: Metadata;
  get metadata() {
    return this.#metadata;
  }
  readonly #detach;
  constructor(
    private readonly sink: BlockingWriteSink,
    private readonly signal?: AbortSignal,
  ) {
    this.#detach = disposeOnAbort(signal, () => this.abort());
  }
  #perform(fn: () => void) {
    aborted(this.signal);
    if (this.#state !== 'open') closed();
    try {
      fn();
    } catch (e) {
      try {
        this.abort();
      } catch {
        /* Keep the original error. */
      }
      throw e;
    }
  }
  write(input: Input) {
    this.#perform(() => this.sink.write(bytes(input)));
  }
  close() {
    if (this.#state === 'committed') return;
    this.#perform(() => {
      this.#metadata = this.sink.close();
      this.#state = 'committed';
      this.#detach?.();
    });
  }
  abort() {
    if (this.#state !== 'open') return;
    this.#state = 'aborted';
    this.#detach?.();
    this.sink.abort();
  }
  [Symbol.dispose]() {
    this.abort();
  }
  createWriteStream(options?: WritableOptions) {
    return writable(this, options, this.signal);
  }
}

export class Lister implements AsyncIterable<Entry> {
  readonly #iterator: AsyncIterator<Entry>;
  constructor(source: AsyncIterable<Entry>) {
    this.#iterator = source[Symbol.asyncIterator]();
  }
  async next(): Promise<Entry | null> {
    const item = await this.#iterator.next();
    return item.done ? null : item.value;
  }
  async close() {
    await this.#iterator.return?.();
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }
  async *[Symbol.asyncIterator]() {
    for (;;) {
      const entry = await this.next();
      if (!entry) return;
      yield entry;
    }
  }
}
export class BlockingLister implements Iterable<Entry> {
  readonly #iterator: Iterator<Entry>;
  constructor(source: Iterable<Entry>) {
    this.#iterator = source[Symbol.iterator]();
  }
  next(): Entry | null {
    const item = this.#iterator.next();
    return item.done ? null : item.value;
  }
  close() {
    this.#iterator.return?.();
  }
  [Symbol.dispose]() {
    this.close();
  }
  *[Symbol.iterator]() {
    for (;;) {
      const entry = this.next();
      if (!entry) return;
      yield entry;
    }
  }
}

export class Deleter {
  readonly #queue = new Queue();
  readonly #pending = new Set<Promise<void>>();
  readonly #failures: unknown[] = [];
  #closed = false;
  constructor(
    private readonly remove: (path: string, o?: DeleteOptions) => Promise<void>,
    private readonly concurrency = 1,
  ) {
    integer(concurrency, 'concurrent', 1);
  }
  delete(path: string, options?: DeleteOptions) {
    const request = options && { ...options };
    return this.#queue.run(async () => {
      if (this.#closed) closed();
      if (this.#pending.size >= this.concurrency) await Promise.race(this.#pending);
      if (this.#failures.length) throw this.#failures[0];
      const job = this.remove(path, request)
        .catch((e) => {
          this.#failures.push(e);
        })
        .finally(() => this.#pending.delete(job));
      this.#pending.add(job);
    });
  }
  close() {
    return this.#queue.run(async () => {
      this.#closed = true;
      await Promise.all(this.#pending);
      if (this.#failures.length) throw this.#failures[0];
    });
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }
}
export class BlockingDeleter {
  #closed = false;
  constructor(private readonly remove: (path: string, o?: DeleteOptions) => void) {}
  delete(path: string, options?: DeleteOptions) {
    if (this.#closed) closed();
    this.remove(path, options);
  }
  close() {
    this.#closed = true;
  }
  [Symbol.dispose]() {
    this.close();
  }
}
