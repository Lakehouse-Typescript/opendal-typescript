import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { createS3Server, FileObjectStore } from 's3-typescript';
import {
  S3Client,
  CreateBucketCommand,
  ListMultipartUploadsCommand,
  PutBucketVersioningCommand,
  GetObjectCommand,
} from '@aws-sdk/client-s3';
import { deltaStorage, Operator } from 'opendal-typescript';

let store, server, dir, client, op, config;
const Bucket = 'opendal-bucket';
const credentials = { accessKeyId: 'EXAMPLEKEY', secretAccessKey: 'example-secret' };
const errors = [];
before(async () => {
  dir = await mkdtemp(join(tmpdir(), 'opendal-s3-'));
  store = await FileObjectStore.open({ directory: dir, onError: (e) => errors.push(e) });
  server = createS3Server({
    store,
    region: 'us-east-1',
    resolveCredential: (key) => (key === credentials.accessKeyId ? credentials : undefined),
    authorize: () => true,
    onError: (e) => errors.push(e),
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const endpoint = 'http://127.0.0.1:' + server.address().port;
  client = new S3Client({ endpoint, region: 'us-east-1', forcePathStyle: true, credentials });
  await client.send(new CreateBucketCommand({ Bucket }));
  config = {
    endpoint,
    region: 'us-east-1',
    access_key_id: credentials.accessKeyId,
    secret_access_key: credentials.secretAccessKey,
  };
  op = Operator.fromUri('s3://' + Bucket + '/reports', config);
});
after(async () => {
  await op?.close();
  client?.destroy();
  if (server) await new Promise((resolve) => server.close(resolve));
  await store?.close();
  if (dir) await rm(dir, { recursive: true, force: true });
  assert.deepEqual(errors, []);
});
test('S3 - compatible keys, ranges, metadata, conditions and copy', async () => {
  await op.check();
  const key = 'data/日本語 !+%?#.txt';
  const written = await op.write(key, 'abcdefghijklmnop', {
    contentType: 'text/plain',
    userMetadata: { owner: 'you' },
    ifNotExists: true,
  });
  const data = await client.send(new GetObjectCommand({ Bucket, Key: 'reports/' + key }));
  assert.equal(await data.Body.transformToString(), 'abcdefghijklmnop');
  const meta = await op.stat(key);
  assert.equal(meta.etag, written.etag);
  assert.equal(meta.contentLength, 16n);
  assert.equal(meta.contentType, 'text/plain');
  assert.equal(meta.userMetadata.owner, 'you');
  assert.equal(await op.readText(key, { offset: 2n, size: 4n }), 'cdef');
  assert.equal(await op.readText(key, { offset: 2, chunk: 3, concurrent: 3 }), 'cdefghijklmnop');
  assert.equal(await op.readText(key, { offset: 14, limit: 10 }), 'op');
  await assert.rejects(op.read(key, { offset: 50, limit: 2 }), { kind: 'RangeNotSatisfied' });
  await assert.rejects(op.write(key, 'new', { ifNotExists: true }), { kind: 'ConditionNotMatch' });
  await assert.rejects(op.read(key, { ifMatch: '"unknown"' }), { kind: 'ConditionNotMatch' });
  await op.copy(key, 'data/copy', {
    replaceMetadata: true,
    contentType: 'text/csv',
    userMetadata: { source: 'new' },
  });
  assert.equal((await op.stat('data/copy')).contentType, 'text/csv');
  assert.equal(await op.readText('data/copy'), 'abcdefghijklmnop');
  const source = await op.openRangeSource(key);
  assert.equal(Buffer.from(await source.readRange(2, 4)).toString(), 'cdef');
  await op.write(key, 'updated', { ifNotChanged: meta });
  await assert.rejects(source.readRange(2, 4), { kind: 'ConditionNotMatch' });
  await assert.rejects(op.write(key, 'stale', { ifNotChanged: meta }), { kind: 'ConditionNotMatch' });
  assert.equal(await op.exists('data/'), true);
  assert.equal(await op.exists('missing'), false);
  await op.delete(key);
  await op.delete(key);
  await op.removeAll('data/');
  assert.equal(await op.exists('data/'), false);
  assert.throws(() => op.readSync('data/copy'), { kind: 'Unsupported' });
});
test('S3 - paginated listings, directory markers and root isolation', async () => {
  const other = new Operator('s3', { bucket: Bucket, ...config, root: 'other' });
  try {
    await other.write('list/a', 'keep');
    for (const key of ['a', 'b', 'z', 'd/a', 'd/b', 'e/b']) await op.write('list/' + key, key);
    await op.createDir('list/empty/');
    const paths = async (o) => (await op.list('list/', { limit: 1, ...o })).map((e) => e.path());
    assert.deepEqual(await paths({}), ['list/a', 'list/b', 'list/d/', 'list/e/', 'list/empty/', 'list/z']);
    assert.deepEqual(await paths({ startAfter: 'list/d/' }), ['list/e/', 'list/empty/', 'list/z']);
    assert.deepEqual(await paths({ glob: '**/b' }), ['list/b', 'list/d/b', 'list/e/b']);
    assert.equal((await paths({ recursive: true })).length, 7);
    assert.deepEqual(await paths({ glob: '**/' }), ['list/d/', 'list/e/', 'list/empty/']);
    await op.removeAll('list/');
    assert.deepEqual(await paths({}), []);
    assert.equal(await other.readText('list/a'), 'keep');
  } finally {
    await other.close();
  }
});
test('S3 - a Delta cursor includes the next commit and preserves literal escapes', async () => {
  const table = new Operator('s3', { bucket: Bucket, ...config, root: 'table' });
  try {
    const storage = deltaStorage(table);
    const version = '00000000000000000010';
    const commit = '_delta_log/' + version + '.json';
    const data = [Buffer.from('first'), Buffer.from('second')];
    const results = await Promise.all(data.map((body) => storage.create(commit, body)));
    assert.equal(results.filter(Boolean).length, 1);
    assert.deepEqual(await table.read(commit), data[results.indexOf(true)]);
    await storage.create('_delta_log/00000000000000000009.json', data[0]);
    const entries = await storage.listFrom('_delta_log', version);
    assert.deepEqual(
      entries.map((x) => x.name),
      [version + '.json'],
    );
    const key = 'warehouse=雪+%2F/a #?.parquet';
    await storage.create(key, data[0]);
    const result = await client.send(
      new GetObjectCommand({ Bucket, Key: 'table/' + key, Range: 'bytes=1-3' }),
    );
    assert.deepEqual(await storage.read(key, { start: 1, end: 4 }), await result.Body.transformToByteArray());
  } finally {
    await table.close();
  }
});

test('S3 - multipart upload, bounded part concurrency and abort cleanup', async () => {
  const size = 5 * 1024 * 1024;
  const writer = await op.writer('multi', { chunk: BigInt(size), concurrent: 2 });
  await writer.write(Buffer.alloc(size + 5, 1));
  await writer.write(Buffer.alloc(size + 5, 2));
  assert.equal(await op.exists('multi'), false);
  await writer.close();
  assert.equal(writer.metadata.contentLength, BigInt(2 * size + 10));
  assert.match(writer.metadata.etag, /-3"$/);
  assert.deepEqual(await op.read('multi', { offset: size + 3, size: 4 }), Buffer.from([1, 1, 2, 2]));
  const cancelled = await op.writer('multi-abort', { chunk: size });
  await cancelled.write(Buffer.alloc(size + 1, 4));
  const uploads = async () => (await client.send(new ListMultipartUploadsCommand({ Bucket }))).Uploads ?? [];
  assert.equal((await uploads()).length, 1);
  await cancelled.abort();
  assert.equal((await uploads()).length, 0);
  assert.equal(await op.exists('multi-abort'), false);
});
test('S3 - presigned PUT, HEAD, GET and DELETE work with fetch', async () => {
  const path = 'signed/a + b';
  const execute = (p, body) => p.then(({ method, url, headers }) => fetch(url, { method, body, headers }));
  const written = await execute(op.presignWrite(path, 60, { contentType: 'text/plain' }), 'payload');
  assert.equal(written.status, 200, await written.text());
  const stat = await execute(op.presignStat(path, 60));
  assert.equal(stat.headers.get('content-length'), '7');
  assert.equal(await (await execute(op.presignRead(path, 60, { offset: 1, size: 4 }))).text(), 'aylo');
  assert.equal((await execute(op.presignDelete(path, 60))).status, 204);
  assert.equal(await op.exists(path), false);
});
test('S3 - supplied checksum bytes and composition', async () => {
  const checksum = { algorithm: 'sha256', value: createHash('sha256').update('hello').digest() };
  await op.write('one', 'hello', { checksum });
  await op.write('two', ' world');
  await op.compose(['one', 'two'], 'combined');
  assert.equal(await op.readText('combined'), 'hello world');
  await assert.rejects(op.write('wrong', 'oops', { checksum }), { kind: 'ChecksumMismatch' });
});
test('S3 - append preserves object headers and detects intervening updates', async () => {
  await op.write('log', 'start', {
    append: true,
    contentType: 'text/plain',
    userMetadata: { team: 'alpha' },
  });
  await op.write('log', '-end', { append: true });
  assert.equal(await op.readText('log'), 'start-end');
  assert.equal((await op.stat('log')).userMetadata.team, 'alpha');
  const open = await op.writer('log', { append: true });
  await open.write('-stale');
  await op.write('log', 'current');
  await assert.rejects(open.close(), { kind: 'ConditionNotMatch' });
  assert.equal(await op.readText('log'), 'current');
  await assert.rejects(op.presignWrite('log', 60, { append: true }), { kind: 'Unsupported' });
});
test('S3 - historical reads, deletion markers and restore', async () => {
  await client.send(
    new PutBucketVersioningCommand({ Bucket, VersioningConfiguration: { Status: 'Enabled' } }),
  );
  const original = await op.write('history', 'before');
  const source = await op.openRangeSource('history');
  const current = await op.write('history', 'after');
  assert.ok(original.version);
  assert.equal(await op.readText('history', { version: original.version }), 'before');
  assert.equal(
    await op.readText('history', { version: original.version, chunk: 2, concurrent: 3 }),
    'before',
  );
  await op.delete('history');
  assert.equal(Buffer.from(await source.readRange(2, 4)).toString(), 'fore');
  assert.equal(await op.exists('history'), false);
  const versions = await op.list('history', { versions: true, deleted: true, limit: 1 });
  assert.equal(versions.length, 3);
  assert.equal(versions.filter((e) => e.metadata().isDeleted()).length, 1);
  await op.restore('history', { version: original.version, ifNotExists: true });
  assert.equal(await op.readText('history'), 'before');
  await op.delete('history', { version: current.version });
  assert.equal(await op.exists('history', { version: current.version }), false);
});

test('S3 - metadata checks conditions even when a gateway returns success', async (t) => {
  const { fromS3Client } = await import('opendal-typescript/s3');
  const remote = fromS3Client(client, { bucket: Bucket });
  t.after(() => remote.close());
  const send = t.mock.method(client, 'send', async (command) => {
    assert.equal(command.constructor.name, 'HeadObjectCommand');
    return { ETag: '"current"', ContentLength: 8, VersionId: 'v2' };
  });
  await assert.rejects(remote.stat('file', { ifMatch: '"old"' }), { kind: 'ConditionNotMatch' });
  await assert.rejects(remote.exists('file', { ifNoneMatch: 'W/"current"' }), { kind: 'ConditionNotMatch' });
  assert.equal((await remote.stat('file', { ifMatch: '"current"', version: 'v2' })).contentLength, 8n);
  assert.equal(send.mock.calls[0].arguments[0].input.IfMatch, '"old"');
  assert.equal(send.mock.calls[1].arguments[0].input.IfNoneMatch, 'W/"current"');
});

test('S3 - partial content must match the requested span', async (t) => {
  const partial = createServer((_req, res) => {
    res.writeHead(206, { 'content-range': 'bytes 1-2/8', 'content-length': 2 }).end('bc');
  });
  partial.listen(0, '127.0.0.1');
  await once(partial, 'listening');
  const remote = new Operator('s3', {
    ...config,
    endpoint: 'http://127.0.0.1:' + partial.address().port,
    bucket: Bucket,
  });
  t.after(async () => {
    await remote.close();
    await new Promise((resolve) => partial.close(resolve));
  });
  await assert.rejects(remote.read('file'), { kind: 'Unexpected' });
  await assert.rejects(remote.read('file', { offset: 1 }), { kind: 'Unexpected', temporary: true });
  await assert.rejects(remote.read('file', { offset: 1, size: 4 }), { kind: 'Unexpected', temporary: true });
  assert.equal(await remote.readText('file', { offset: 1, size: 2 }), 'bc');
});

test('S3 snapshots reuse the worker client and replay one multipart version after restart', async (t) => {
  const { fromS3Client } = await import('opendal-typescript/s3');
  const bucket = 'snapshot-bucket';
  await client.send(new CreateBucketCommand({ Bucket: bucket }));
  await client.send(
    new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: { Status: 'Enabled' } }),
  );
  const destroy = t.mock.method(client, 'destroy', () => assert.fail('the worker owns its client'));
  const uploader = fromS3Client(client, { bucket, root: '/snapshots/' });
  const key = 'sales/日本語 +?#.arrows';
  const chunk = Buffer.alloc(5 * 1024 * 1024, 99);
  const meta = await uploader.writeStream(key, [chunk, 'end'], { chunk: chunk.length, concurrent: 2 });
  const receipt = JSON.parse(JSON.stringify(uploader.snapshot(key, meta)));
  assert.ok(receipt.version);
  assert.equal(receipt.store, 's3://snapshot-bucket/snapshots/');
  await uploader.write(key, 'current');
  await uploader.close();
  const other = fromS3Client(client, { bucket, root: 'another' });
  assert.throws(() => other.openSnapshot(receipt), { kind: 'ConfigInvalid' });
  await other.close();
  const reader = fromS3Client(client, { bucket, root: 'snapshots' });
  const calls = t.mock.method(client, 'send');
  const source = reader.openSnapshot(receipt);
  assert.equal(calls.mock.calls.length, 0);
  assert.deepEqual(await source.readRange(chunk.length, 3), Buffer.from('end'));
  assert.deepEqual(Buffer.concat(await Array.fromAsync(source)), Buffer.concat([chunk, Buffer.from('end')]));
  assert.equal(calls.mock.calls.length, 2);
  for (const size of [receipt.size - 1, receipt.size + 1]) {
    const saved = JSON.parse(JSON.stringify({ ...receipt, size }));
    await assert.rejects(reader.openSnapshot(saved).readRange(1, 2), {
      kind: 'Unexpected',
      temporary: false,
    });
    const call = calls.mock.calls.at(-1);
    assert.equal(call.arguments[0].input.Range, 'bytes=1-2');
    assert.ok((await call.result).Body.destroyed);
  }
  assert.equal(calls.mock.calls.length, 4);
  for (const call of calls.mock.calls) {
    const [command] = call.arguments;
    assert.equal(command.constructor.name, 'GetObjectCommand');
    assert.equal(command.input.Key, 'snapshots/' + key);
    assert.equal(command.input.VersionId, receipt.version);
    assert.equal(command.input.IfMatch, receipt.etag);
  }
  await reader.close();
  assert.equal(destroy.mock.calls.length, 0);
});
