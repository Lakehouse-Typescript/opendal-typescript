import type { Backend } from './backend.js';
import { aborted, storageError, unsupported } from './errors.js';
import type { Layer, OperationContext, Next } from './layers.js';
import type { Capability, Hints } from './model.js';

export class Dispatch {
  readonly capability: Capability;
  readonly hints: Hints;
  constructor(
    readonly backend: Backend,
    readonly layers: readonly Layer[],
  ) {
    let { capability, hints } = backend;
    for (const layer of layers) ({ capability, hints } = layer.configure(capability, hints));
    this.capability = capability;
    this.hints = hints;
  }
  sync<T>(operation: string, path: string, fn: () => T, signal?: AbortSignal): T {
    try {
      aborted(signal);
      if (!this.capability.blocking) unsupported('blocking ' + operation);
      return fn();
    } catch (e) {
      throw storageError(e, { scheme: this.backend.scheme, operation, path });
    }
  }
  async run<T>(
    operation: string,
    path: string,
    signal: AbortSignal | undefined,
    task: (signal?: AbortSignal) => Promise<T>,
    retryable = false,
    bytes?: number,
  ): Promise<T> {
    const ctx: OperationContext = {
      scheme: this.backend.scheme,
      operation,
      path,
      signal,
      bytes,
      retryable,
      network: !this.backend.capability.blocking,
    };
    let invoke: Next<T> = async (context) => {
      aborted(context.signal);
      try {
        return await task(context.signal);
      } catch (e) {
        aborted(context.signal);
        throw storageError(e, context);
      }
    };
    for (const layer of this.layers) {
      const next = invoke;
      invoke = (current) => layer.run(current, next);
    }
    try {
      aborted(signal);
      return await invoke(ctx);
    } catch (e) {
      aborted(signal);
      throw storageError(e, ctx);
    }
  }

  // Only retry the opening request. Once bytes or entries have escaped, restarting would duplicate them.
  async *iterate<T>(
    operation: string,
    path: string,
    signal: AbortSignal | undefined,
    open: (signal: AbortSignal) => AsyncIterable<T>,
  ) {
    let cursor: AsyncIterator<T> | undefined;
    let started = false;
    let controller: AbortController | undefined;
    try {
      for (;;) {
        const result = await this.run(
          operation,
          path,
          signal,
          async (effective) => {
            if (!cursor) {
              controller = new AbortController();
              cursor = open(signal ? AbortSignal.any([signal, controller.signal]) : controller.signal)[
                Symbol.asyncIterator
              ]();
            }
            const current = controller!;
            const cancel = () => current.abort(effective?.reason);
            effective?.addEventListener('abort', cancel, { once: true });
            try {
              return await cursor.next();
            } catch (e) {
              if (!started) {
                const failed = cursor;
                cursor = undefined;
                await failed.return?.().catch(() => {});
              }
              throw e;
            } finally {
              effective?.removeEventListener('abort', cancel);
            }
          },
          !started,
        );
        if (result.done) break;
        started = true;
        yield result.value;
      }
    } finally {
      controller?.abort();
      await cursor?.return?.();
    }
  }
}
