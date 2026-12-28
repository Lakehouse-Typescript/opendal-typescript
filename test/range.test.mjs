import assert from 'node:assert/strict';
import test from 'node:test';
import { Operator } from 'opendal-typescript';

function remote(contentLength, read) {
  const memory = new Operator('memory');
  return Operator.fromBackend({
    scheme: 'http',
    capability: memory.capability(),
    hints: memory.hints(),
    async stat() {
      return { contentLength, etag: '"letters"' };
    },
    read,
  });
}

test('an unknown content length preserves the requested chunk size and byte limit', async () => {
  const op = remote(null, async function* () {
    yield Buffer.from('abcdefg');
  });
  const options = { chunk: 3, concurrent: 2 };
  const reader = await op.reader('letters', options);
  const chunks = [];
  for await (const data of reader) chunks.push(data.toString());
  assert.deepEqual(chunks, ['abc', 'def', 'g']);
  const short = await op.reader('letters', { ...options, size: 4 });
  await assert.rejects(short.readChunk(3), { kind: 'Unexpected' });
  await short.close();
});

test('a range read stops consuming a response as soon as it exceeds the requested size', async () => {
  let extraReads = 0;
  const op = remote(4n, async function* () {
    yield Buffer.from('abc');
    extraReads++;
    yield Buffer.from('d');
  });
  await assert.rejects(op.read('letters', { chunk: 2, concurrent: 2 }), { kind: 'Unexpected' });
  assert.equal(extraReads, 0);
});

test('blocking reads enforce the byte bound before delivery and split oversized chunks', () => {
  const memory = new Operator('memory');
  let releases = 0;
  const op = Operator.fromBackend({
    scheme: 'custom',
    capability: memory.capability(),
    hints: memory.hints(),
    *readSync() {
      try {
        yield Buffer.from('abcdefg');
      } finally {
        releases++;
      }
    },
  });
  for (const options of [{ limit: 3 }, { size: 3 }]) {
    const reader = op.readerSync('letters', options);
    assert.throws(() => reader.readChunk(1), { kind: 'Unexpected' });
  }
  assert.equal(releases, 2);
  const chunks = Array.from(op.readerSync('letters', { chunk: 3 }), (bytes) => bytes.toString());
  assert.deepEqual(chunks, ['abc', 'def', 'g']);
  assert.equal(releases, 3);
});
