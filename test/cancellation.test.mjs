import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { finished } from 'node:stream/promises';
import { test } from 'node:test';
import { Operator } from 'opendal-typescript';

for (const scheme of ['memory', 'fs']) {
  async function open(t) {
    const root = await mkdtemp(join(tmpdir(), 'opendal-cancel-'));
    const op = new Operator(scheme, { root });
    t.after(async () => {
      await op.close();
      await rm(root, { recursive: true });
    });
    await op.write('file', 'original');
    return { op, root };
  }

  test(scheme + ' - cancellation discards unread bytes and leaves destination views untouched', async (t) => {
    const { op } = await open(t);
    const control = new AbortController();
    const { signal } = control;
    const reader = await op.reader('file', { signal });
    const blocking = op.readerSync('file', { signal });
    const out = Buffer.from('keep');
    assert.equal((await reader.readChunk(1)).toString(), 'o');
    assert.equal(blocking.readChunk(1).toString(), 'o');
    const pending = reader.read(out);
    const reason = new Error('consumer stopped');
    control.abort(reason);
    const expected = { kind: 'Aborted', cause: reason };
    await assert.rejects(pending, expected);
    await assert.rejects(reader.readChunk(2), expected);
    await assert.rejects(reader.read(out), expected);
    assert.throws(() => blocking.readChunk(2), expected);
    assert.throws(() => blocking.read(out), expected);
    assert.equal(out.toString(), 'keep');
    await reader.close();
    blocking.close();
  });

  test(
    scheme + ' - abort releases a staged write while the producer and its cleanup are stalled',
    async (t) => {
      const { op, root } = await open(t);
      const control = new AbortController();
      const ready = Promise.withResolvers();
      const late = Promise.withResolvers();
      const cleanup = Promise.withResolvers();
      let pulls = 0;
      let returns = 0;
      const source = {
        [Symbol.asyncIterator]() {
          return this;
        },
        async next() {
          if (++pulls === 1) return { value: 'partial' };
          ready.resolve();
          return late.promise;
        },
        return() {
          returns++;
          return cleanup.promise;
        },
      };
      const transfer = op.writeStream('file', source, { signal: control.signal });
      await ready.promise;
      const reason = new Error('stop transfer');
      control.abort(reason);
      try {
        await assert.rejects(transfer, { kind: 'Aborted', cause: reason });
        assert.equal(returns, 1);
        assert.equal(pulls, 2);
        assert.equal(await op.readText('file'), 'original');
        if (scheme === 'fs') assert.deepEqual(await readdir(root), ['file']);
      } finally {
        late.reject(new Error('late input error'));
        cleanup.reject(new Error('late cleanup error'));
      }
    },
  );

  test(
    scheme + ' - idle stream adapters and blocking writers release their resources on abort',
    async (t) => {
      const { op, root } = await open(t);
      const control = new AbortController();
      const { signal } = control;
      const blocking = op.writerSync('other', { signal });
      blocking.write('partial');
      const streams = [
        await op.createReadStream('file', { signal }),
        op.readerSync('file', { signal }).createReadStream(),
        await op.createWriteStream('file', { signal }),
        op.writerSync('new', { signal }).createWriteStream(),
      ];
      const closed = streams.map((stream) => assert.rejects(finished(stream), { name: 'AbortError' }));
      control.abort();
      await Promise.all(closed);
      assert.throws(() => blocking.close(), { kind: 'Aborted' });
      assert.equal(await op.readText('file'), 'original');
      assert.equal(await op.exists('new'), false);
      assert.equal(await op.exists('other'), false);
      if (scheme === 'fs') assert.deepEqual(await readdir(root), ['file']);
    },
  );
}

test('writeStream ends a stalled Node source and leaves the destination unpublished', async () => {
  const op = new Operator('memory');
  const control = new AbortController();
  const started = Promise.withResolvers();
  const source = new Readable({
    read() {
      started.resolve();
    },
  });
  const transfer = op.writeStream('new', source, { signal: control.signal });
  await started.promise;
  control.abort();
  await assert.rejects(transfer, { kind: 'Aborted' });
  assert.ok(source.destroyed);
  assert.equal(await op.exists('new'), false);
});

test('Web stream adapters propagate cancellation to both handles', async () => {
  const op = new Operator('memory');
  await op.write('file', 'original');
  const control = new AbortController();
  const { signal } = control;
  const reader = (await op.reader('file', { signal })).createWebStream().getReader();
  const writer = (await op.writer('file', { signal })).createWebStream().getWriter();
  const closed = [reader, writer].map((handle) => assert.rejects(handle.closed, { name: 'AbortError' }));
  control.abort();
  await Promise.all(closed);
  assert.equal(await op.readText('file'), 'original');
});

test('completed transfers and exhausted handles detach their abort listeners', async () => {
  const op = new Operator('memory');
  const { signal } = new AbortController();
  async function* chunks() {
    for (let i = 0; i < 128; i++) {
      assert.ok(getEventListeners(signal, 'abort').length <= 2);
      yield 'a';
    }
  }
  assert.equal((await op.writeStream('file', chunks(), { signal })).contentLength, 128n);
  const reader = await op.reader('file', { signal });
  assert.equal(await reader.read(Buffer.alloc(129)), 128n);
  const blocking = op.readerSync('file', { signal });
  assert.equal(blocking.read(Buffer.alloc(129)), 128n);
  await op.writeStream('copy', ['ok'], { signal });
  assert.equal(await op.readText('copy'), 'ok');
  assert.equal(getEventListeners(signal, 'abort').length, 0);
});
