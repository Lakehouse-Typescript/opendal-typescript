import { setTimeout as delay } from 'node:timers/promises';
import { aborted, invalid, OpenDALError, storageError } from './errors.js';
import { Capability, Hints } from './model.js';
import { integer } from './options.js';

export interface OperationContext {
  readonly scheme: string;
  readonly operation: string;
  readonly path: string;
  readonly signal?: AbortSignal;
  readonly bytes?: number;
  readonly retryable: boolean;
  readonly network: boolean;
}
export type Next<T> = (context: OperationContext) => Promise<T>;
export class Layer {
  build(): Layer {
    return this;
  }
  run<T>(ctx: OperationContext, next: Next<T>): Promise<T> {
    return next(ctx);
  }
  configure(capability: Capability, hints: Hints) {
    return { capability, hints };
  }
}

export class RetryLayer extends Layer {
  maxTimes = 3;
  minDelay = 100;
  maxDelay = 30_000;
  factor = 2;
  jitter = false;
  override build() {
    integer(this.maxTimes, 'maxTimes');
    integer(this.minDelay, 'minDelay');
    integer(this.maxDelay, 'maxDelay');
    if (!Number.isFinite(this.factor) || this.factor < 1 || this.minDelay > this.maxDelay)
      invalid('invalid retry backoff');
    return Object.assign(new RetryLayer(), this);
  }
  override async run<T>(ctx: OperationContext, next: Next<T>): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      aborted(ctx.signal);
      try {
        return await next(ctx);
      } catch (e) {
        const err = storageError(e, ctx);
        if (!ctx.retryable || !err.temporary || attempt >= this.maxTimes) throw err;
        const ms = Math.min(this.maxDelay, this.minDelay * this.factor ** attempt);
        if (ms) await delay(this.jitter ? Math.random() * ms : ms, undefined, { signal: ctx.signal });
      }
    }
  }
}
export class TimeoutLayer extends Layer {
  timeout = 60_000;
  ioTimeout = 10_000;
  override build() {
    integer(this.timeout, 'timeout', 1, 2147483647);
    integer(this.ioTimeout, 'ioTimeout', 1, 2147483647);
    return Object.assign(new TimeoutLayer(), this);
  }
  override async run<T>(ctx: OperationContext, next: Next<T>): Promise<T> {
    const ms = [
      'read',
      'write',
      'writer',
      'writer.write',
      'writer.close',
      'reader.read',
      'lister.next',
    ].includes(ctx.operation)
      ? this.ioTimeout
      : this.timeout;
    const controller = new AbortController();
    const signal = ctx.signal ? AbortSignal.any([ctx.signal, controller.signal]) : controller.signal;
    const timeout = new OpenDALError('Timeout', `operation exceeded ${ms} ms`, { temporary: true });
    const timer = setTimeout(() => controller.abort(timeout), ms);
    let cancel: () => void;
    const cancelled = new Promise<never>((_, reject) => {
      cancel = () =>
        reject(
          signal.reason === timeout
            ? timeout
            : new OpenDALError('Aborted', 'operation cancelled', { cause: signal.reason }),
        );
      signal.addEventListener('abort', cancel, { once: true });
    });
    try {
      aborted(signal);
      return await Promise.race([next({ ...ctx, signal }), cancelled]);
    } finally {
      clearTimeout(timer);
      signal.removeEventListener('abort', cancel!);
    }
  }
}

class Semaphore {
  #free: number;
  #waiting = new Set<() => void>();
  constructor(permits: number) {
    this.#free = integer(permits, 'permits', 1);
  }
  async acquire(signal?: AbortSignal) {
    aborted(signal);
    if (this.#free > 0) {
      this.#free--;
      return;
    }
    await new Promise<void>((resolve, reject) => {
      const ready = () => {
        signal?.removeEventListener('abort', onAbort);
        resolve();
      };
      const onAbort = () => {
        this.#waiting.delete(ready);
        reject(new OpenDALError('Aborted', 'cancelled while waiting', { cause: signal?.reason }));
      };
      this.#waiting.add(ready);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }
  release() {
    const first = this.#waiting.values().next().value;
    if (first) {
      this.#waiting.delete(first);
      first();
    } else this.#free++;
  }
}
export class ConcurrentLimitLayer extends Layer {
  #all: Semaphore;
  #http?: Semaphore;
  constructor(permits: number) {
    super();
    this.#all = new Semaphore(permits);
  }
  set httpPermits(v: number) {
    this.#http = new Semaphore(v);
  }
  override async run<T>(ctx: OperationContext, next: Next<T>): Promise<T> {
    const http = ctx.network ? this.#http : undefined;
    await this.#all.acquire(ctx.signal);
    try {
      await http?.acquire(ctx.signal);
      try {
        aborted(ctx.signal);
        return await next(ctx);
      } finally {
        http?.release();
      }
    } finally {
      this.#all.release();
    }
  }
}

export interface LogEvent {
  scheme: string;
  operation: string;
  path: string;
  durationMs: number;
  error?: string;
}
export class LoggingLayer extends Layer {
  constructor(private readonly log: (event: LogEvent) => void = console.info) {
    super();
  }
  override async run<T>(ctx: OperationContext, next: Next<T>): Promise<T> {
    const start = performance.now();
    let error: string | undefined;
    try {
      return await next(ctx);
    } catch (e) {
      error = storageError(e).kind;
      throw e;
    } finally {
      const { scheme, operation, path } = ctx;
      try {
        this.log({ scheme, operation, path, durationMs: performance.now() - start, error });
      } catch {
        /* Logging is observational. */
      }
    }
  }
}
export class ThrottleLayer extends Layer {
  #available: number;
  #last = performance.now();
  constructor(
    private readonly bandwidth: number,
    private readonly burst: number,
  ) {
    super();
    integer(bandwidth, 'bandwidth', 1);
    this.#available = integer(burst, 'burst', 1);
  }
  async #take(count: number, signal?: AbortSignal) {
    const now = performance.now();
    this.#available =
      Math.min(this.burst, this.#available + ((now - this.#last) * this.bandwidth) / 1000) - count;
    this.#last = now;
    if (this.#available < 0)
      await delay(Math.ceil((-this.#available * 1000) / this.bandwidth), undefined, { signal });
  }
  override async run<T>(ctx: OperationContext, next: Next<T>): Promise<T> {
    if (ctx.bytes) await this.#take(ctx.bytes, ctx.signal);
    const result = await next(ctx);
    if (Buffer.isBuffer(result)) await this.#take(result.length, ctx.signal);
    else if (
      ctx.operation === 'reader.read' &&
      result &&
      typeof result === 'object' &&
      'value' in result &&
      Buffer.isBuffer(result.value)
    )
      await this.#take(result.value.length, ctx.signal);
    return result;
  }
}
export class CapabilityOverrideLayer extends Layer {
  readonly #values: Record<string, boolean | bigint> = {};
  constructor(overrides: string) {
    super();
    const defaults = new Capability();
    for (const entry of overrides.split(',')) {
      const [raw, value, ...rest] = entry
        .trim()
        .split('=')
        .map((t) => t.trim());
      const key = raw?.replace(/_([a-z])/g, (_, s: string) => s.toUpperCase());
      if (
        !key ||
        !value ||
        rest.length ||
        (!Object.hasOwn(defaults, key) && !Object.hasOwn(new Hints(), key))
      )
        invalid('invalid capability override: ' + entry);
      if ((defaults as unknown as Record<string, unknown>)[key] === null) {
        if (!/^\d+$/.test(value)) invalid('expected an integer size');
        this.#values[key] = BigInt(value);
      } else {
        if (!['true', 'false'].includes(value)) invalid('expected true or false');
        this.#values[key] = value === 'true';
      }
    }
  }
  override configure(capability: Capability, hints: Hints) {
    const h = { ...hints, ...this.#values };
    return {
      capability: new Capability({ ...capability, ...this.#values }),
      hints: new Hints(h.shared, h.fileAndDirCoexist, h.dirStat),
    };
  }
}
export const layers = {
  RetryLayer,
  ConcurrentLimitLayer,
  LoggingLayer,
  ThrottleLayer,
  TimeoutLayer,
  CapabilityOverrideLayer,
};
