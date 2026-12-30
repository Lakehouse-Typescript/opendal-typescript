import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { test } from 'node:test';
import { ContainerClient } from '@azure/storage-blob';
import { Operator } from 'opendal-typescript';

const etag = '"orders-v1"';

function azure(t, size, download) {
  const objects = new Map([
    ['orders', '0123456789'],
    ['backup', 'previous'],
  ]);
  const uploads = [];
  const bodies = [];
  t.mock.method(ContainerClient.prototype, 'getBlockBlobClient', (path) => ({
    async getProperties() {
      return { contentLength: size, etag, contentType: 'text/plain' };
    },
    async download(offset, length, options) {
      const { parts, ...headers } = download(offset, length, options.conditions);
      const body = Readable.from(parts.map((part) => Buffer.from(part)));
      bodies.push(body);
      return { etag, readableStreamBody: body, ...headers };
    },
    async uploadStream(input, _size, _concurrency, options) {
      uploads.push(options);
      const chunks = [];
      for await (const chunk of input) chunks.push(chunk);
      objects.set(path, Buffer.concat(chunks).toString());
      return { etag: '"new"' };
    },
  }));
  const op = new Operator('azblob', { container: 'objects', endpoint: 'http://127.0.0.1:1/local' });
  t.after(() => op.close());
  return { op, objects, uploads, bodies };
}

test('cloud copy and append abort when a complete GET disagrees with the pinned object size', async (t) => {
  let content = '0123';
  const { op, objects, uploads, bodies } = azure(t, 10, (offset, length, conditions) => {
    assert.equal(offset, 0);
    assert.equal(length, undefined);
    assert.equal(conditions.ifMatch, etag);
    return { contentLength: content.length, parts: [content.slice(0, 2), content.slice(2)] };
  });
  const original = new Map(objects);
  for (content of ['0123', '0123456789!']) {
    await assert.rejects(op.copy('orders', 'backup'), { kind: 'Unexpected', temporary: content.length < 10 });
    await assert.rejects(op.write('orders', 'more', { append: true }), {
      kind: 'Unexpected',
      temporary: content.length < 10,
    });
    assert.deepEqual(objects, original);
  }
  assert.equal(uploads.length, 4);
  assert.ok(uploads.every(({ abortSignal }) => abortSignal.aborted));
  assert.ok(bodies.every((body) => body.destroyed));

  content = '0123456789';
  await op.copy('orders', 'backup');
  await op.write('orders', 'more', { append: true });
  assert.equal(objects.get('backup'), content);
  assert.equal(objects.get('orders'), content + 'more');
  assert.equal(uploads.at(-1).conditions.ifMatch, etag);
  assert.equal(uploads.at(-1).blobHTTPHeaders.blobContentType, 'text/plain');
});

test('cloud copy and append distinguish empty objects from extra bytes', async (t) => {
  let content = '!';
  const { op, objects } = azure(t, 0, () => ({ contentLength: content.length, parts: [content] }));
  objects.set('orders', '');
  await assert.rejects(op.copy('orders', 'backup'), { kind: 'Unexpected' });
  await assert.rejects(op.writer('orders', { append: true }), { kind: 'Unexpected' });
  assert.equal(objects.get('backup'), 'previous');
  assert.equal(objects.get('orders'), '');
  content = '';
  await op.copy('orders', 'backup');
  await op.write('orders', 'first', { append: true });
  assert.equal(objects.get('backup'), '');
  assert.equal(objects.get('orders'), 'first');
});

test('Azure validates response lengths, ranges and entity tags and closes rejected bodies', async (t) => {
  let response;
  const { op, bodies } = azure(t, 10, () => response);
  const source = await op.openRangeSource('orders');
  for (response of [
    { parts: ['01', '23'], contentLength: 10 },
    { parts: ['0123'], contentLength: 3 },
    { parts: ['0123'], contentLength: 4, contentRange: 'bytes 0-3/10' },
    { parts: ['0123'], contentLength: 4, _response: { status: 206 } },
  ]) {
    await assert.rejects(op.read('orders'), { kind: 'Unexpected' });
  }
  for (response of [
    { parts: ['0123'], contentLength: 4 },
    { parts: ['0123'], contentLength: 4, contentRange: 'bytes 0-3/10' },
    { parts: ['2345'], contentLength: 3, contentRange: 'bytes 2-5/10' },
    { parts: ['234'], contentLength: 4, contentRange: 'bytes 2-5/10' },
    { parts: ['2345'], contentLength: 4, contentRange: 'bytes 2-5/5' },
    { parts: ['2345'], contentLength: 4, contentRange: 'bytes 2-5/9' },
    { parts: ['2345'], contentLength: 4, contentRange: 'bytes 2-5/11' },
  ]) {
    await assert.rejects(source.readRange(2, 4), { kind: 'Unexpected' });
  }
  response = { parts: ['2345'], contentLength: 4, contentRange: 'bytes 2-5/10', etag: '"orders-v2"' };
  await assert.rejects(source.readRange(2, 4), { kind: 'ConditionNotMatch' });
  await assert.rejects(op.stat('orders', { ifMatch: '"orders-v2"' }), { kind: 'ConditionNotMatch' });
  assert.ok(bodies.every((body) => body.destroyed));
  response = { parts: ['23', '45'], contentLength: 4, contentRange: 'bytes 2-5/10' };
  assert.equal((await source.readRange(2, 4)).toString(), '2345');
  response = { parts: ['89'], contentLength: 2, contentRange: 'bytes 8-9/10' };
  assert.equal(await op.readText('orders', { offset: 8, limit: 5 }), '89');
  assert.equal(await op.readText('orders', { offset: 8 }), '89');
  await assert.rejects(op.read('orders', { offset: 8, size: 5 }), { kind: 'Unexpected' });
});
