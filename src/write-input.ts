import { Readable } from 'node:stream';
import type { WriteSink } from './backend.js';
import { aborted } from './errors.js';
import type { ComposeSource, Input } from './model.js';
import { expandConditions } from './options.js';
import { filePath } from './path.js';
import { Writer } from './streams.js';

export function fromSource(source: string | ComposeSource, preferVersion: boolean) {
  const input = typeof source === 'string' ? { path: source } : source;
  return { ...expandConditions(input, preferVersion), path: filePath(input.path) };
}
export async function commit(sink: WriteSink, content: Buffer) {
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

export async function writeInput(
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
