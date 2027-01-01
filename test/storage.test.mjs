import { test } from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile, symlink, readdir, readFile, truncate, utimes } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { buffer } from 'node:stream/consumers';
import { createHash } from 'node:crypto';
import od, {
  Operator,
  OpenDALError,
  EntryMode,
  Metadata,
  Capability,
  Hints,
  Entry,
  Layer,
} from 'opendal-typescript';

test('fromConfig forwards the selected service options', async () => {
  const op = Operator.fromConfig({ scheme: 'memory', versioning: true });
  try {
    const first = await op.write('file', 'one');
    await op.write('file', 'two');
    assert.ok(first.version);
    assert.equal(await op.readText('file', { version: first.version }), 'one');
    assert.equal(await op.readText('file'), 'two');
  } finally {
    await op.close();
  }
});

async function fixture(t, scheme) {
  const root = await mkdtemp(join(tmpdir(), 'opendal ts-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const op = scheme === 'fs' ? Operator.fromUri(pathToFileURL(root).href) : Operator.fromUri('memory://');
  return { root, op };
}
const names = (entries) => entries.map((e) => e.path()).sort();
for (const scheme of ['memory', 'fs']) {
  test(scheme + ' - sync and async operations share state and isolate byte views', async (t) => {
    const { op } = await fixture(t, scheme);
    await op.check();
    op.checkSync();
    assert.equal(op.statSync('/').mode, EntryMode.DIR);
    const input = new Uint8Array([12, 1, 2, 3, 4, 9]);
    const writing = op.write('/a//b/./c', input.subarray(1, 5));
    input.fill(0);
    assert.equal((await writing).contentLength, 4n);
    const output = op.readSync('a/b/c');
    assert.deepEqual(output, Buffer.from([1, 2, 3, 4]));
    output.fill(0);
    assert.deepEqual(await op.read('a/b/c', { offset: 1n, size: 2n }), Buffer.from([2, 3]));
    assert.equal(op.existsSync('a/b/'), true);
    assert.equal(await op.exists('a/b/c/'), false);
    assert.equal(await op.exists('missing'), false);
    assert.equal(await op.readText('missing', { size: 0 }), '');
    assert.equal(op.readTextSync('missing', { limit: 0 }), '');
    await assert.rejects(op.read('a/b/c', { size: 5n }), { kind: 'Unexpected' });
    await assert.rejects(op.read('a/b/c', { offset: 4n, limit: 2n }), { kind: 'RangeNotSatisfied' });
    await assert.rejects(op.read('a/b/c', { ifModifiedSince: 'invalid' }), { kind: 'ConfigInvalid' });
    for (const o of [
      { offset: -1 },
      { size: 1.5 },
      { limit: 2, chunk: 1 },
      { limit: 1, concurrent: 2 },
      { gap: -1 },
      { concurrent: 0 },
      { offset: 2n ** 63n },
    ])
      assert.throws(() => op.readSync('a/b/c', o), { kind: 'ConfigInvalid' });
    op.writeSync('empty', '');
    assert.equal((await op.stat('empty')).contentLength, 0n);
    await op.write('empty', 'first', { append: true });
    op.writeSync('empty', '+second', { append: true });
    assert.equal(await op.readText('empty'), 'first+second');
    assert.equal(await op.readText('empty', { offset: 5, limit: 100 }), '+second');
    await assert.rejects(
      op.read('missing'),
      (e) =>
        e instanceof OpenDALError &&
        e.code === 'NotFound' &&
        e.operation === 'read' &&
        e.path === 'missing' &&
        e.scheme === scheme,
    );
  });
  test(scheme + ' - atomic create under concurrent writers', async (t) => {
    const { op, root } = await fixture(t, scheme);
    const outcomes = await Promise.allSettled(
      Array.from({ length: 24 }, (_, i) => op.write('a/value', String(i), { ifNotExists: true })),
    );
    const successful = outcomes.filter((r) => r.status === 'fulfilled');
    assert.equal(successful.length, 1);
    assert.equal(await op.readText('a/value'), String(outcomes.indexOf(successful[0])));
    for (const result of outcomes)
      if (result.status === 'rejected') assert.equal(result.reason.kind, 'ConditionNotMatch');
    assert.throws(() => op.writeSync('a/value', 'sync', { ifNotExists: true }), {
      kind: 'ConditionNotMatch',
    });
    if (scheme === 'fs') assert.deepEqual(await readdir(join(root, 'a')), ['value']);
  });
  test(scheme + ' - staged writer commit, rollback and serialized operations', async (t) => {
    const { op, root } = await fixture(t, scheme);
    await op.write('file', 'original');
    const writer = await op.writer('file');
    const view = Buffer.from('!bytes!');
    const pending = writer.write(view.subarray(1, 6));
    view.fill(0);
    await Promise.all([pending, writer.write('+'), writer.write('more')]);
    assert.equal(await op.readText('file'), 'original');
    await writer.close();
    await writer.close();
    await writer.abort();
    assert.equal(writer.metadata.contentLength, 10n);
    assert.equal(await op.readText('file'), 'bytes+more');
    await assert.rejects(writer.write('late'), { kind: 'Closed' });
    const rollback = await op.writer('file');
    await rollback.write('incomplete');
    await rollback.abort();
    await rollback.abort();
    await assert.rejects(rollback.close(), { kind: 'Closed' });
    const sync = op.writerSync('file');
    sync.write('unfinished');
    sync.abort();
    assert.equal(await op.readText('file'), 'bytes+more');
    const reader = await op.reader('file', { chunk: 2 });
    const out = new Uint8Array(6).fill(95);
    assert.equal(await reader.read(out.subarray(1, 5)), 4n);
    assert.equal(Buffer.from(out).toString(), '_byte_');
    assert.equal(await reader.read(Buffer.alloc(0)), 0n);
    assert.equal(await reader.read(Buffer.alloc(16)), 6n);
    assert.equal(await reader.readChunk(1), null);
    await reader.close();
    await assert.rejects(reader.readChunk(0), { kind: 'ConfigInvalid' });
    const blocking = op.readerSync('file');
    assert.equal(blocking.read(out.subarray(1, 5)), 4n);
    assert.equal(blocking.readChunk(3).toString(), 's+m');
    blocking.close();
    const ctrl = new AbortController();
    const partial = await op.writer('cancelled', { signal: ctrl.signal });
    await partial.write('pending');
    ctrl.abort();
    await assert.rejects(partial.close(), { kind: 'Aborted' });
    assert.equal(await op.exists('cancelled'), false);
    if (scheme === 'fs') assert.deepEqual(await readdir(root), ['file']);
  });
  test(
    scheme + ' - Node, Web and blocking streams preserve backpressure and clean up failures',
    async (t) => {
      const { op, root } = await fixture(t, scheme);
      const payload = Buffer.alloc(133123, 107);
      await pipeline(
        Readable.from([payload.subarray(0, 2), payload.subarray(2)]),
        await op.createWriteStream('file'),
      );
      assert.deepEqual(await buffer(await op.createReadStream('file')), payload);
      const from = await op.reader('file'),
        to = await op.writer('web');
      await from.createWebStream().pipeTo(to.createWebStream());
      assert.deepEqual(await op.read('web'), payload);
      await pipeline(
        op.readerSync('web').createReadStream({ highWaterMark: 4096 }),
        op.writerSync('blocking').createWriteStream(),
      );
      assert.deepEqual(op.readSync('blocking'), payload);
      const sync = op.writerSync('encoding');
      const stream = sync.createWriteStream({ decodeStrings: false });
      stream.end('616263', 'hex');
      await once(stream, 'finish');
      assert.equal(op.readTextSync('encoding'), 'abc');
      const small = await op.reader('encoding');
      assert.equal((await buffer(small.createReadStream({ highWaterMark: 0 }))).toString(), 'abc');
      const aborted = await op.createWriteStream('uncommitted');
      aborted.write('first');
      const done = once(aborted, 'close');
      aborted.destroy();
      await done;
      assert.equal(await op.exists('uncommitted'), false);
      const erroring = async function* () {
        yield 'incomplete';
        throw new Error('source failed');
      };
      await assert.rejects(op.writeStream('file', erroring()), /source failed/);
      assert.deepEqual(await op.read('file'), payload);
      await assert.rejects(
        pipeline(Readable.from(['wrong']), await op.createWriteStream('file', { ifNotExists: true })),
        { kind: 'ConditionNotMatch' },
      );
      if (scheme === 'fs')
        assert.deepEqual((await readdir(root)).sort(), ['blocking', 'encoding', 'file', 'web']);
    },
  );
  test(
    scheme + ' - directory conventions, Unicode globs, prefix filters and resumable cursors',
    async (t) => {
      const { op } = await fixture(t, scheme);
      await op.createDir('empty/');
      op.createDirSync('explicit/');
      op.createDirSync('/');
      for (const path of [
        'p/a.txt',
        'p/b.txt',
        'p/📁.txt',
        'p/c.csv',
        'p/.hidden',
        'p/n/a.txt',
        'p/n/name*',
        'p/n/inner/z.txt',
        'prefix',
      ])
        op.writeSync(path, path);
      assert.deepEqual(names(await op.list('p/', { glob: '?.txt' })), ['p/a.txt', 'p/b.txt', 'p/📁.txt']);
      assert.deepEqual(names(op.listSync('p/', { glob: '[!a].{csv,txt}' })), [
        'p/b.txt',
        'p/c.csv',
        'p/📁.txt',
      ]);
      assert.deepEqual(names(await op.list('p/', { glob: '**/[a-z].txt' })), [
        'p/a.txt',
        'p/b.txt',
        'p/n/a.txt',
        'p/n/inner/z.txt',
      ]);
      assert.deepEqual(names(await op.list('p/', { glob: '**/name\\*' })), ['p/n/name*']);
      assert.deepEqual(names(await op.list('p/', { glob: '**/' })), ['p/n/', 'p/n/inner/']);
      assert.deepEqual(names(await op.list('p', { limit: 1 })), ['p/', 'prefix']);
      assert.deepEqual(names(op.listSync('p/', { glob: '*.txt', startAfter: 'p/b.txt' })), ['p/📁.txt']);
      for (const glob of ['', '***', 'x**', '[', '[]', '[z-a]', 'a/{b}', '{,}', 'a//b', 'bad\\'])
        await assert.rejects(op.list('', { glob }), { kind: 'ConfigInvalid' });
      const l = await op.lister('p/', { glob: '*.txt' });
      const keys = [];
      for await (const e of l) {
        keys.push(e.path());
        break;
      }
      keys.push((await l.next()).path());
      for await (const e of l) keys.push(e.path());
      assert.deepEqual(keys, ['p/a.txt', 'p/b.txt', 'p/📁.txt']);
      assert.equal(await l.next(), null);
      const sync = op.listerSync('p/', { glob: '?.txt' });
      for (const e of sync) {
        assert.equal(e.name(), 'a.txt');
        break;
      }
      assert.equal(sync.next().name(), 'b.txt');
      assert.equal([...sync].length, 1);
      assert.equal(sync.next(), null);
      await assert.rejects(op.createDir('bad'), { kind: 'NotADirectory' });
      await assert.rejects(op.write('bad/', ''), { kind: 'IsADirectory' });
      assert.throws(() => op.readSync('/'), { kind: 'IsADirectory' });
    },
  );
  test(scheme + ' - copy, rename, compose, transfer, incremental delete and recursive cleanup', async (t) => {
    const { op } = await fixture(t, scheme);
    op.writeSync('a', 'one');
    op.writeSync('b', 'two');
    op.copySync('a', 'copy/d');
    await op.copy('b', 'copy/e');
    await assert.rejects(op.copy('a', './a'), { kind: 'IsSameFile' });
    assert.throws(() => op.copySync('b', 'copy/d', { ifNotExists: true }), { kind: 'ConditionNotMatch' });
    await assert.rejects(op.rename('b', 'copy/e', { ifNotExists: true }), { kind: 'ConditionNotMatch' });
    await op.rename('copy/d', 'copy/first', { ifNotExists: true });
    op.renameSync('copy/e', 'copy/second', { ifNotExists: true });
    assert.equal((await op.compose(['a', { path: 'b' }], 'joined')).contentLength, 6n);
    assert.equal(op.readTextSync('joined'), 'onetwo');
    op.composeSync(['b', 'a'], 'joined');
    await assert.rejects(op.compose(['a', 'missing'], 'joined'), { kind: 'NotFound' });
    assert.equal(op.readTextSync('joined'), 'twoone');
    assert.throws(() => op.composeSync([], 'invalid'), { kind: 'ConfigInvalid' });
    const dest = new Operator('memory');
    await op.copyTo('joined', dest, 'other');
    assert.equal(await dest.readText('other'), 'twoone');
    const d = await op.deleter({ concurrent: 2 });
    await d.delete('copy/first');
    await d.delete('copy/second');
    await d.close();
    await assert.rejects(d.delete('b'), { kind: 'Closed' });
    op.removeSync(['a', 'missing', 'copy/']);
    await op.remove(['b', 'missing', 'joined'], { concurrent: 2 });
    await op.removeAll('copy/');
    op.removeAllSync('copy/');
    assert.equal((await op.list('', { glob: '**' })).length, 0);
    op.writeSync('keep/file', 'safe');
    op.writeSync('keep2/file', 'safe');
    await op.delete('keep/', { recursive: true });
    assert.equal(op.existsSync('keep/file'), false);
    assert.equal(op.existsSync('keep2/file'), true);
    op.removeAllSync('/');
    assert.equal(await op.exists('keep2/file'), false);
    assert.equal(await op.exists('/'), true);
  });
}
test('memory - immutable metadata, preconditions, checksums and ifNotChanged', async () => {
  const op = new Operator('memory');
  const meta = await op.write('x', 'data', {
    contentType: 'text/plain',
    userMetadata: { k: 'v' },
    checksum: 'sha256',
  });
  assert.equal(meta.contentType, 'text/plain');
  assert.equal(meta.userMetadata.k, 'v');
  const digest = createHash('sha256').update('data').digest();
  assert.deepEqual(meta.checksum.value, digest);
  meta.checksum.value.fill(0);
  meta.userMetadata.k = 'changed';
  assert.deepEqual((await op.stat('x')).checksum.value, digest);
  assert.equal(op.statSync('x').userMetadata.k, 'v');
  const attempted = { checksum: { algorithm: 'sha256', value: digest } };
  await assert.rejects(op.write('x', 'wrong', attempted), { kind: 'ChecksumMismatch' });
  await op.copy('x', 'copy');
  assert.equal((await op.stat('copy')).userMetadata.k, 'v');
  await op.copy('x', 'replacement', { replaceMetadata: true, userMetadata: { source: 'original' } });
  assert.deepEqual(op.statSync('replacement').userMetadata, { source: 'original' });
  await op.write('x', 'new', { ifNotChanged: meta });
  await assert.rejects(op.delete('x', { ifNotChanged: meta }), { kind: 'ConditionNotMatch' });
  assert.throws(() => op.writeSync('x', 'old', { ifMatch: meta.etag }), { kind: 'ConditionNotMatch' });
  await assert.rejects(op.write('x', 'old', { ifNotExists: true, ifMatch: '*' }), { kind: 'ConfigInvalid' });
  await assert.rejects(op.write('x', 'old', { ifNotChanged: { etag: 'wrong' } }), { kind: 'ConfigInvalid' });
  await assert.rejects(op.read('x', { ifNoneMatch: '*' }), { kind: 'ConditionNotMatch' });
  await assert.rejects(op.stat('x', { ifUnmodifiedSince: new Date(0).toISOString() }), {
    kind: 'ConditionNotMatch',
  });
  await assert.rejects(op.compose([{ path: 'x', ifNotChanged: meta }], 'dest'), {
    kind: 'ConditionNotMatch',
  });
  await assert.rejects(op.list('', { versions: true }), { kind: 'Unsupported' });
  await assert.rejects(op.restore('x'), { kind: 'Unsupported' });
  const d = await op.deleter();
  await d.delete('x', { ifMatch: meta.etag });
  await assert.rejects(d.close(), { kind: 'ConditionNotMatch' });
  assert.equal(await op.readText('x'), 'new');
});
test('memory - ifNotChanged detects same-byte replacements on every conditional update', async () => {
  const op = Operator.fromUri('memory://?versioning=true');
  const first = await op.write('key', 'same', { userMetadata: { owner: 'first' } });
  const guard = { ifNotChanged: first };
  const writer = await op.writer('key', guard);
  await writer.write('staged');
  const current = op.writeSync('key', 'same', { userMetadata: { owner: 'second' }, ...guard });
  assert.equal(first.etag, current.etag);
  assert.notEqual(first.version, current.version);
  const source = await op.write('source', 'replacement');
  const mismatch = { kind: 'ConditionNotMatch' };

  await assert.rejects(writer.close(), mismatch);
  await assert.rejects(op.write('key', 'stale', guard), mismatch);
  await assert.rejects(op.delete('key', guard), mismatch);
  await assert.rejects(op.copy('source', 'key', guard), mismatch);
  await assert.rejects(op.compose(['source'], 'key', guard), mismatch);
  await assert.rejects(op.compose([{ path: 'key', ...guard }], 'source'), mismatch);
  assert.throws(() => op.writeSync('key', 'stale', guard), mismatch);
  assert.throws(() => op.deleteSync('key', guard), mismatch);
  assert.throws(() => op.copySync('source', 'key', guard), mismatch);
  assert.throws(() => op.composeSync(['source'], 'key', guard), mismatch);
  assert.throws(() => op.composeSync([{ path: 'key', ...guard }], 'source'), mismatch);
  assert.equal(op.statSync('key').version, current.version);
  assert.equal(op.statSync('key').userMetadata.owner, 'second');
  assert.equal(op.statSync('source').version, source.version);

  await op.compose([{ path: 'source', ifNotChanged: source }], 'key', { ifNotChanged: current });
  assert.equal(await op.readText('key'), 'replacement');
  await op.delete('key', { ifNotChanged: await op.stat('key') });
  assert.equal(await op.exists('key'), false);
});

test('memory - explicit ETags and ETag-only operations keep content matching', async () => {
  const op = Operator.fromUri('memory://?versioning=true');
  const first = op.writeSync('key', 'same');
  op.writeSync('key', 'same');
  await op.write('key', 'same', { ifMatch: first.etag });
  const etagOnly = op.layer(
    new od.CapabilityOverrideLayer('composeWithIfVersionMatch=false,readWithIfVersionMatch=false'),
  );
  const guard = { ifNotChanged: first };
  await etagOnly.compose([{ path: 'key', ...guard }], 'copy');
  await etagOnly.compose(['copy'], 'key', guard);
  const writer = op.layer(new od.CapabilityOverrideLayer('writeWithIfVersionMatch=false'));
  writer.writeSync('key', 'updated', guard);
  await assert.rejects(writer.write('key', 'stale', guard), { kind: 'ConditionNotMatch' });
});

test('memory - version history, delete markers and explicit recovery', async () => {
  const op = Operator.fromUri('memory://?versioning=true');
  const a = op.writeSync('key', 'first');
  const b = await op.write('key', 'second', { ifVersionMatch: a.version });
  assert.equal((await op.stat('key', { version: a.version })).isCurrent(), false);
  assert.equal(op.readTextSync('key', { version: a.version }), 'first');
  assert.throws(() => op.writeSync('key', 'stale', { ifVersionMatch: a.version }), {
    kind: 'ConditionNotMatch',
  });
  await op.delete('key');
  assert.equal(await op.exists('key'), false);
  const versions = op.listSync('', { versions: true, deleted: true });
  assert.equal(versions.length, 3);
  assert.equal(versions[0].metadata().isDeleted(), true);
  assert.equal(versions[1].metadata().version, b.version);
  await op.restore('key', { ifNotExists: true });
  assert.equal(op.readTextSync('key'), 'second');
  op.restoreSync('key', { version: a.version });
  assert.equal(await op.readText('key'), 'first');
  op.deleteSync('key', { version: b.version });
  assert.equal(await op.exists('key', { version: b.version }), false);
});
test('filesystem - range reads catch size changes even with the same modification time', async (t) => {
  const { op, root } = await fixture(t, 'fs');
  const path = join(root, 'source');
  const time = new Date('2025-01-02T00:00:00Z');
  await op.write('source', 'abcdefgh');
  await utimes(path, time, time);
  const source = await op.openRangeSource('source');
  await truncate(path, 6);
  await utimes(path, time, time);
  await assert.rejects(source.readRange(2, 2), { kind: 'Unexpected', temporary: false });
  assert.equal(await op.readText('source', { offset: 2, limit: 8 }), 'cdef');
});

test('filesystem - an early EOF rolls back a staged transfer and fails blocking reads', async (t) => {
  const { op, root } = await fixture(t, 'fs');
  const path = join(root, 'source');
  const expected = { kind: 'Unexpected', temporary: true, path: 'source' };
  await op.write('source', 'abcdefghij');
  await op.write('snapshot', 'previous');
  const reader = await op.reader('source', { chunk: 3 });
  async function* chunks() {
    for await (const data of reader) {
      yield data;
      await truncate(path, 3);
    }
  }
  await assert.rejects(op.writeStream('snapshot', chunks()), expected);
  assert.equal(await op.readText('snapshot'), 'previous');
  assert.deepEqual((await readdir(root)).sort(), ['snapshot', 'source']);

  await op.write('source', 'abcdefghij');
  const blocking = op.readerSync('source', { chunk: 3, offset: 1 });
  assert.equal(blocking.readChunk(3).toString(), 'bcd');
  await truncate(path, 4);
  assert.throws(() => blocking.readChunk(3), expected);
  assert.equal(op.readTextSync('source', { limit: 10 }), 'abcd');
});

test('filesystem - rooted paths and symbolic links', async (t) => {
  const { op, root } = await fixture(t, 'fs');
  const outside = await mkdtemp(join(tmpdir(), 'opendal-outside-'));
  t.after(() => rm(outside, { recursive: true, force: true }));
  await writeFile(join(outside, 'entry'), 'outside');
  await symlink(outside, join(root, 'link'), 'dir');
  await symlink(join(outside, 'entry'), join(root, 'file-link'), 'file');
  for (const path of ['../entry', 'a/../entry', 'a\\b', 'nul\0byte', 'X:/entry']) {
    await assert.rejects(op.write(path, 'test'), { kind: 'ConfigInvalid' });
    assert.throws(() => op.readSync(path), { kind: 'ConfigInvalid' });
  }
  for (const path of ['link/entry', 'file-link']) {
    await assert.rejects(op.write(path, 'test'), { kind: 'PermissionDenied' });
    assert.throws(() => op.readSync(path), { kind: 'PermissionDenied' });
    await assert.rejects(op.delete(path), { kind: 'PermissionDenied' });
  }
  assert.deepEqual(names(await op.list('/')), ['/']);
  await op.removeAll('/');
  assert.equal(await readFile(join(outside, 'entry'), 'utf8'), 'outside');
});
test('configuration, capabilities, custom backend and error translation', async () => {
  assert.equal(od.Operator, Operator);
  for (const make of [
    () => new Operator('fs'),
    () => new Operator('s3'),
    () => Operator.fromUri('s3:///key'),
    () => new Operator('http'),
    () => Operator.fromUri('bad'),
    () => Operator.fromUri('https://user@example.org/'),
    () => Operator.fromUri('fs:///tmp/%2E%2e/file'),
    () => new Operator('s3', { bucket: 'some', access_key_id: 'key' }),
  ])
    assert.throws(make, { kind: 'ConfigInvalid' });
  assert.throws(() => new Operator('unknown'), { kind: 'Unsupported' });
  const events = [];
  class Record extends Layer {
    async run(ctx, next) {
      events.push(ctx.operation);
      return next(ctx);
    }
  }
  const base = Operator.fromBackend({
    scheme: 'example',
    capability: new Capability({ stat: true, read: true, list: true }),
    hints: new Hints(),
    async stat() {
      return new Metadata({ contentLength: 2n });
    },
    async *read() {
      yield Buffer.from('ok');
    },
    async *list() {
      yield new Entry('key', new Metadata());
    },
  });
  const op = base.layer(new Record());
  assert.equal(await op.readText('key'), 'ok');
  assert.equal((await op.list(''))[0].name(), 'key');
  assert.deepEqual(events, ['read', 'lister.next', 'lister.next']);
  assert.throws(() => op.statSync('key'), { kind: 'Unsupported' });
  await assert.rejects(op.delete('key'), { kind: 'Unsupported' });
  assert.equal(base.hints().dirStat, true);
});
test('filesystem - concurrent appends publish every byte and preserve mode', async (t) => {
  const { op, root } = await fixture(t, 'fs');
  const { chmod, stat } = await import('node:fs/promises');
  const second = new Operator('fs', { root });
  await op.write('file', '_');
  await chmod(join(root, 'file'), 0o600);
  const chars = [...'abcdefghijklmnop'];
  await Promise.all(chars.map((c, i) => (i % 2 ? op : second).write('file', c, { append: true })));
  assert.deepEqual([...(await op.readText('file'))].sort(), ['_', ...chars]);
  const first = op.writerSync('file', { append: true });
  const last = op.writerSync('file', { append: true });
  first.write('1');
  last.write('2');
  first.close();
  last.close();
  assert.ok(op.readTextSync('file').endsWith('12'));
  await op.write('file', 'replaced');
  if (process.platform !== 'win32') assert.equal((await stat(join(root, 'file'))).mode & 0o777, 0o600);
  assert.deepEqual(await readdir(root), ['file']);
});
test('filesystem - cancelling an idle open writer releases staging files', async (t) => {
  const { root, op } = await fixture(t, 'fs');
  const controller = new AbortController();
  const writer = await op.writer('idle', { signal: controller.signal });
  await writer.write('waiting');
  controller.abort();
  for (let i = 0; i < 100 && (await readdir(root)).length; i++)
    await new Promise((resolve) => setTimeout(resolve, 10));
  assert.deepEqual(await readdir(root), []);
  await assert.rejects(writer.close(), { kind: 'Aborted' });
});

test('memory - append carries object headers forward and validates checksums', async () => {
  const op = new Operator('memory');
  await op.write('log', 'hello', { contentType: 'text/plain', userMetadata: { tag: 'one' } });
  const updated = await op.write('log', ' world', { append: true, checksum: 'any' });
  assert.equal(updated.contentType, 'text/plain');
  assert.equal(updated.userMetadata.tag, 'one');
  assert.equal(updated.checksum.algorithm, 'sha256');
  assert.deepEqual(updated.checksum.value, createHash('sha256').update('hello world').digest());
  await assert.rejects(
    op.write('log', 'bad', { checksum: { algorithm: 'sha256', value: Buffer.alloc(4) } }),
    { kind: 'ConfigInvalid' },
  );
  assert.equal(await op.readText('log'), 'hello world');
});
test('storage - option values and capability overrides are checked before I/O', async () => {
  for (const scheme of ['memory', 'http', 's3', 'azblob', 'gcs']) {
    const service = new Operator(scheme, {
      endpoint: 'https://example.org',
      container: 'example',
      bucket: 'example',
    });
    await assert.rejects(service.read('a', { ifMatch: 'x', ifNoneMatch: 'z' }), { kind: 'ConfigInvalid' });
    await assert.rejects(service.presignRead('a', 0), { kind: 'ConfigInvalid' });
    await assert.rejects(service.list('a', { limit: 0 }), { kind: 'ConfigInvalid' });
  }
  assert.throws(() => Operator.fromUri('unsupported://bucket'), { kind: 'Unsupported' });
  assert.throws(() => Operator.fromUri('memory://?versioning=perhaps'), { kind: 'ConfigInvalid' });
  assert.throws(() => Operator.fromUri('azblob://reports'), { kind: 'ConfigInvalid' });
  assert.throws(() => new Operator('gcs'), { kind: 'ConfigInvalid' });
  assert.throws(
    () => new Operator('azblob', { container: 'test', endpoint: 'https://example.org', account_key: 'key' }),
    { kind: 'ConfigInvalid' },
  );
  assert.throws(() => Operator.fromUri('fs://somewhere/relative'), { kind: 'ConfigInvalid' });
  assert.equal(Operator.fromUri('gs://test').scheme, 'gcs');
  assert.equal(Operator.fromUri('azblob://test', { account_name: 'sample' }).capability().presign, false);
  assert.equal(Operator.fromUri('memory://').capability().presign, false);
});
