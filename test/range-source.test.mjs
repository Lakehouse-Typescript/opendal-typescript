import assert from 'node:assert/strict';
import test from 'node:test';
import { Capability, Hints, Metadata, Operator } from 'opendal-typescript';

function custom(stat, read) {
  return Operator.fromBackend({
    scheme: 'custom',
    capability: new Capability({ read: true, stat: true }),
    hints: new Hints(),
    stat,
    read,
  });
}

test('range readers bind one file and use exact zero-based lengths', async () => {
  const calls = [];
  const op = custom(
    async (path) => {
      assert.equal(path, 'table/data');
      calls.push('stat');
      return new Metadata({ contentLength: 8n });
    },
    async function* (path, { range }) {
      assert.equal(path, 'table/data');
      const { offset, length, exact } = range;
      assert.equal(exact, true);
      assert.equal(range.objectSize, 8);
      calls.push([offset, length]);
      yield Buffer.from('abcdefgh').subarray(offset, offset + length);
    },
  );
  const { size, readRange } = await op.openRangeSource('table/data');
  assert.equal(size, 8);
  const parts = await Promise.all([readRange(5, 3), readRange(1, 2)]);
  assert.deepEqual(
    parts.map((p) => Buffer.from(p).toString()),
    ['fgh', 'bc'],
  );
  assert.equal((await readRange(8, 0)).byteLength, 0);
  for (const args of [
    [-1, 0],
    [9, 0],
    [7, 2],
    [0, -1],
    [1.2, 1],
    [1, NaN],
    [0, 2 ** 53],
  ]) {
    await assert.rejects(readRange(...args), { kind: 'RangeNotSatisfied' });
  }
  assert.deepEqual(calls, ['stat', [5, 3], [1, 2]]);
});

test('historical reads use the selected version and mutable objects use ETags', async () => {
  const op = Operator.fromUri('memory://?versioning=true');
  const first = await op.write('table', 'first');
  const current = await op.openRangeSource('table');
  await op.write('table', 'other');
  const old = await op.openRangeSource('table', { version: first.version });
  for (const source of [current, old])
    assert.equal(Buffer.from(await source.readRange(1, 4)).toString(), 'irst');

  const memory = new Operator('memory');
  await memory.write('table', 'first');
  const source = await memory.openRangeSource('table');
  await memory.write('table', 'other');
  await assert.rejects(source.readRange(1, 3), { kind: 'ConditionNotMatch' });
  await assert.rejects(memory.openRangeSource('table', { version: 'other' }), { kind: 'Unsupported' });
  await assert.rejects(memory.openRangeSource('folder/'), { kind: 'IsADirectory' });
});

test('range readers reject unknown or unsafe sizes and truncated responses', async () => {
  for (const contentLength of [undefined, -1n, 2n ** 53n]) {
    const op = custom(async () => new Metadata({ contentLength }), assert.fail);
    await assert.rejects(op.openRangeSource('file'), {
      kind: contentLength === undefined ? 'Unsupported' : 'ConfigInvalid',
    });
  }
  const source = await custom(
    async () => new Metadata({ contentLength: 5n }),
    async function* () {
      yield Buffer.from('ab');
    },
  ).openRangeSource('file');
  await assert.rejects(source.readRange(1, 3), /expected 3 bytes/);
});

test('opening and individual reads preserve the caller’s abort reason', async () => {
  const reason = new Error('preview stopped');
  const stopped = AbortSignal.abort(reason);
  const match = (error) => error === reason;
  await assert.rejects(custom(assert.fail, assert.fail).openRangeSource('file', { signal: stopped }), match);
  const opening = new AbortController();
  const interrupted = custom(async () => {
    opening.abort(reason);
    throw new Error('stat failed');
  }, assert.fail);
  await assert.rejects(interrupted.openRangeSource('file', { signal: opening.signal }), match);

  const lifetime = new AbortController();
  const request = new AbortController();
  let calls = 0;
  const source = await custom(
    async () => new Metadata({ contentLength: 2n }),
    async function* (_path, { signal }) {
      if (++calls === 1) {
        request.abort(reason);
        assert.equal(signal.reason, reason);
        throw new Error('transport closed');
      }
      yield Buffer.from('ok');
    },
  ).openRangeSource('file', { signal: lifetime.signal });
  await assert.rejects(source.readRange(0, 2, request.signal), match);
  assert.equal((await source.readRange(0, 2)).byteLength, 2);
  lifetime.abort(reason);
  await assert.rejects(source.readRange(0, 2), match);
  await assert.rejects(source.readRange(2, 0), match);
  assert.equal(calls, 2);
});
