import assert from 'node:assert/strict';
import test from 'node:test';
import { Capability, EntryMode, Hints, Metadata, Operator } from 'opendal-typescript';
import { fromS3Client } from 'opendal-typescript/s3';

const read = async (source) => Buffer.concat(await Array.fromAsync(source)).toString();
const invalid = { kind: 'ConfigInvalid' };

test('a JSON snapshot survives replacement, deletion and concurrent streaming and range reads', async () => {
  const op = new Operator('memory', { versioning: true });
  const meta = await op.writeStream('table/data', ['first', ' entry'], {
    userMetadata: { private: 'value' },
  });
  const receipt = op.snapshot('./table//data', meta);
  assert.ok(Object.isFrozen(receipt));
  assert.deepEqual(receipt, {
    store: 'memory',
    path: 'table/data',
    size: 11,
    version: meta.version,
    etag: meta.etag,
  });
  await op.write(receipt.path, 'second');
  await op.delete(receipt.path);
  const saved = JSON.parse(JSON.stringify(receipt));
  const source = op.openSnapshot(saved);
  saved.path = 'changed';
  saved.size = 0;
  saved.version = null;
  assert.equal(source.size, 11);
  assert.deepEqual(await Promise.all([read(source), read(source), source.readRange(6, 5)]), [
    'first entry',
    'first entry',
    Buffer.from('entry'),
  ]);
  for (const size of [10, 12]) {
    await assert.rejects(op.openSnapshot({ ...receipt, size }).readRange(0, 5), { kind: 'Unexpected' });
  }
  assert.deepEqual(await source.readRange(11, 0), new Uint8Array());
  await assert.rejects(source.readRange(10, 2), { kind: 'RangeNotSatisfied' });
});

test('mutable objects use one strong ETag, including empty objects and S3 null versions', async () => {
  const op = new Operator('memory');
  for (const value of ['first', '']) {
    const meta = await op.write('file', value);
    const source = op.openSnapshot(op.snapshot('file', meta));
    assert.equal(await read(source), value);
    await op.write('file', 'later');
    await assert.rejects(read(source), { kind: 'ConditionNotMatch' });
    if (value) await assert.rejects(source.readRange(0, 1), { kind: 'ConditionNotMatch' });
  }
  const calls = [];
  const client = {
    async send(command) {
      calls.push(command.input);
      return { $metadata: {}, ETag: '"next"', Body: (await import('node:stream')).Readable.from(['later']) };
    },
  };
  const s3 = fromS3Client(client, { bucket: 'reports' });
  const receipt = s3.snapshot(
    'orders',
    new Metadata({ version: 'null', etag: '"first"', contentLength: 5n }),
  );
  await assert.rejects(read(s3.openSnapshot(receipt)), { kind: 'ConditionNotMatch' });
  assert.equal(calls.length, 1);
  assert.equal(calls[0].VersionId, 'null');
  assert.equal(calls[0].IfMatch, '"first"');
});

test('snapshot reads are lazy, release stopped streams, verify size and honor cancellation', async () => {
  let starts = 0;
  let closes = 0;
  const op = Operator.fromBackend({
    scheme: 'custom',
    capability: new Capability({ read: true, readWithIfMatch: true }),
    hints: new Hints(),
    async stat() {
      assert.fail('an existing receipt needs no stat');
    },
    async *read(path, request) {
      starts++;
      assert.equal(request.ifMatch, '"first"');
      assert.equal(path, 'file');
      try {
        yield Buffer.from('a');
        yield Buffer.from('b');
      } finally {
        closes++;
      }
    },
  });
  const receipt = op.snapshot('file', new Metadata({ etag: '"first"', contentLength: 2n }));
  const controller = new AbortController();
  const source = op.openSnapshot(receipt, { signal: controller.signal });
  assert.equal(starts, 0);
  for await (const chunk of source) {
    assert.equal(chunk.toString(), 'a');
    break;
  }
  assert.equal(closes, 1);
  const iter = source[Symbol.asyncIterator]();
  await iter.next();
  controller.abort();
  await assert.rejects(iter.next(), { kind: 'Aborted' });
  await assert.rejects(source.readRange(1, 1), { name: 'AbortError' });
  assert.equal(closes, 2);
  for (const size of [0, 1, 3]) {
    await assert.rejects(read(op.openSnapshot({ ...receipt, size })), { kind: 'Unexpected' });
  }
  assert.equal(starts, closes);
});

test('snapshot validation preserves revision and range guarantees after JSON parsing', async () => {
  const op = new Operator('memory');
  const receipt = op.snapshot('file', await op.write('file', 'data'));
  for (const change of [
    { size: null },
    { size: -1 },
    { size: 2.5 },
    { size: 1n },
    { size: Number.MAX_SAFE_INTEGER + 1 },
    { etag: '*' },
    { etag: 'W/"weak"' },
    { etag: null },
    { etag: '"old","new"' },
    { etag: 2 },
    { version: 'null', etag: null },
    { version: '' },
    { version: false },
    { store: 'http' },
    { path: './file' },
    { path: '../file' },
  ])
    assert.throws(() => op.openSnapshot({ ...receipt, ...change }), invalid);
  assert.throws(() => op.openSnapshot(null), invalid);
  assert.throws(() => op.openSnapshot({ ...receipt, version: 'historical' }), { kind: 'Unsupported' });
  for (const meta of [
    new Metadata({ contentLength: 0n, etag: 'W/"weak"' }),
    new Metadata({ contentLength: 10n }),
    new Metadata({ etag: '"strong"' }),
  ])
    assert.throws(() => op.snapshot('file', meta), { kind: 'Unsupported' });
  assert.throws(() => op.snapshot('file', new Metadata({ mode: EntryMode.DIR })), invalid);
  assert.throws(() => op.snapshot('file', new Metadata({ deleted: true })), invalid);
  assert.throws(() => fromS3Client(null, { bucket: 'reports' }), invalid);
});

test('HTTP snapshots stay within the original URL root when two resources share an ETag', async () => {
  const requests = [];
  function http(root) {
    return new Operator('http', {
      endpoint: 'https://example.test',
      root,
      token: 'test-only',
      async fetch(url, init) {
        requests.push(url);
        const text = url.endsWith('/alpha/x') ? 'first' : 'other';
        return new Response(init.method === 'HEAD' ? null : text, {
          headers: { etag: '"v1"', 'content-length': '5' },
        });
      },
    });
  }
  const op = http('alpha');
  const receipt = op.snapshot('x', await op.stat('x'));
  assert.ok(!JSON.stringify(receipt).includes('test-only'));
  assert.equal(await read(http('/alpha/').openSnapshot(receipt)), 'first');
  assert.throws(() => http('beta').openSnapshot(receipt), invalid);
  assert.equal(requests.length, 2);
  assert.throws(
    () => op.snapshot('z', new Metadata({ contentEncoding: 'gzip', contentLength: 1n, etag: '"v1"' })),
    { kind: 'Unsupported' },
  );
});

test('a gateway returning a different S3 version cannot supply a saved snapshot', async () => {
  for (const requested of ['first', 'null']) {
    const s3 = fromS3Client(
      {
        async send() {
          return {
            $metadata: {},
            VersionId: 'second',
            ETag: '"same"',
            Body: (await import('node:stream')).Readable.from(['later']),
          };
        },
      },
      { bucket: 'reports' },
    );
    const receipt = s3.snapshot(
      'orders',
      new Metadata({ version: requested, etag: '"same"', contentLength: 5n }),
    );
    await assert.rejects(read(s3.openSnapshot(receipt)), { kind: 'ConditionNotMatch' });
  }
});

test('HTTP snapshots check the object size before consuming a range or a full response', async (t) => {
  const etag = '"opaque,tag"';
  for (const status of [206, 200]) {
    let requests = 0,
      pulls = 0,
      cancelled = 0;
    const op = new Operator('http', {
      endpoint: 'https://example.test',
      async fetch(_url, { method, headers }) {
        requests++;
        assert.equal(method, 'GET');
        assert.equal(headers.get('range'), 'bytes=2-3');
        assert.equal(headers.get('if-match'), etag);
        const body = new ReadableStream(
          {
            pull(controller) {
              pulls++;
              controller.enqueue(Buffer.from(status === 206 ? 'cd' : 'abcdefgh'));
            },
            cancel() {
              cancelled++;
            },
          },
          { highWaterMark: 0 },
        );
        return new Response(body, {
          status,
          headers:
            status === 206
              ? { etag, 'content-range': 'bytes 2-3/8', 'content-length': '2' }
              : { etag, 'content-length': '8' },
        });
      },
    });
    t.after(() => op.close());
    const receipt = op.snapshot('orders', new Metadata({ etag, contentLength: 8n }));
    for (const size of [6, 10]) {
      const saved = JSON.parse(JSON.stringify({ ...receipt, size }));
      const source = op.openSnapshot(saved);
      await assert.rejects(source.readRange(2, 2), { kind: 'Unexpected', temporary: false });
    }
    assert.equal(pulls, 0);
    assert.equal(cancelled, 2);
    assert.equal((await op.openSnapshot(receipt).readRange(2, 2)).toString(), 'cd');
    assert.equal(pulls, 1);
    assert.equal(cancelled, 3);
    assert.equal(requests, 3);
  }
});
