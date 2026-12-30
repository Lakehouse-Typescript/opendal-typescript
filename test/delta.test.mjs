import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Capability, deltaStorage, Hints, Metadata, OpenDALError, Operator } from 'opendal-typescript';

for (const scheme of ['memory', 'fs']) {
  test('Delta publishes a complete commit once on ' + scheme, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'delta-operator-'));
    const op = new Operator(scheme, { root });
    t.after(async () => {
      await op.close();
      await rm(root, { recursive: true, force: true });
    });
    const store = deltaStorage(op);
    const name = '_delta_log/00000000000000000000.json';
    for (const missing of [store.stat, store.read]) {
      await assert.rejects(missing(name), (e) => e.code === 'ENOENT' && e.cause?.kind === 'NotFound');
    }
    const payloads = Array.from({ length: 12 }, (_, i) => Buffer.alloc(8192, i));
    const attempts = await Promise.all(payloads.map((body) => store.create(name, body)));
    assert.equal(attempts.filter(Boolean).length, 1);
    const saved = payloads[attempts.indexOf(true)];
    assert.deepEqual(await store.read(name), new Uint8Array(saved));
    assert.deepEqual(await store.read(name, { start: 21, end: 34 }), new Uint8Array(saved.subarray(21, 34)));
    assert.deepEqual(await store.read(name, { start: 8192, end: 8192 }), new Uint8Array());
    await assert.rejects(store.read(name, { start: 8191, end: 8193 }));
    await assert.rejects(store.read(name, { start: 2, end: 1 }), { kind: 'ConfigInvalid' });
    const cancel = new Error('request cancelled');
    await assert.rejects(store.read(name, undefined, AbortSignal.abort(cancel)), (e) => e === cancel);
    assert.equal((await store.stat(name)).size, saved.length);
    const hint = '_delta_log/_last_checkpoint';
    await store.replace(hint, Buffer.from('one'));
    await store.replace(hint, Buffer.from('two'));
    assert.equal(await op.readText(hint), 'two');
    await store.removeBatch([hint, name]);
    assert.deepEqual(await store.list('_delta_log'), []);
    assert.equal(await store.create(name, saved), true);
  });

  test('Delta keeps decoded keys, direct entries and inclusive history on ' + scheme, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'delta-operator-'));
    const op = new Operator(scheme, { root });
    t.after(async () => {
      await op.close();
      await rm(root, { recursive: true, force: true });
    });
    const store = deltaStorage(op);
    const first = '00000000000000000010';
    const names = [
      '00000000000000000009.json',
      first,
      first + '.checkpoint.parquet',
      first + '.json',
      '00000000000000000011.json',
      '_last_checkpoint',
    ];
    const paths = [
      'part=雪 + %2F/🛞#?.parquet',
      '_delta_log/sub/commit',
      ...names.map((n) => '_delta_log/' + n),
    ];
    for (const key of paths) {
      assert.equal(await store.create(key, Buffer.from(key)), true);
    }
    assert.deepEqual(await store.list('empty'), []);
    const list = await store.list('_delta_log');
    assert.deepEqual(list.map(({ name }) => name).sort(), names);
    assert.ok(list.every(({ modifiedAt }) => Number.isFinite(modifiedAt)));
    assert.deepEqual(
      (await store.listFrom('_delta_log', first)).map((item) => item.name).sort(),
      names.slice(1),
    );
    assert.deepEqual(
      (await store.listFrom('_delta_log', first + '.json')).map((item) => item.name).sort(),
      names.slice(3),
    );
    assert.deepEqual(
      (await Array.fromAsync(store.walk(''))).map((file) => file.key).sort(),
      paths.toSorted(),
    );
    const data = await Array.fromAsync(store.walk('', (path, dir) => !dir || path !== '_delta_log'));
    assert.deepEqual(
      data.map((f) => f.key),
      [paths[0]],
    );
    assert.deepEqual(await op.read(paths[0]), Buffer.from(paths[0]));
    assert.deepEqual(await store.read(paths[0]), new Uint8Array(Buffer.from(paths[0])));
    await store.remove(paths[0]);
    assert.equal(await op.exists(paths[0]), false);
    for (const bad of ['/log', 'x/../log', 'x//log', 'x/./log', 'x\\log', 'x\0log', 'log/']) {
      await assert.rejects(store.create(bad, new Uint8Array()), OpenDALError);
    }
    await assert.rejects(store.removeBatch(['_delta_log/' + first, 'a/../log']), OpenDALError);
    assert.equal(await op.exists('_delta_log/' + first), true);
  });
}

function writer(write) {
  return deltaStorage(
    Operator.fromBackend({
      scheme: 's3',
      hints: new Hints(),
      capability: new Capability({
        list: true,
        read: true,
        stat: true,
        write: true,
        writeWithIfNotExists: true,
      }),
      async stat() {
        throw new OpenDALError('NotFound', 'missing');
      },
      async *read() {},
      async writer(path, options) {
        return {
          async write() {},
          async abort() {},
          async close() {
            return write(path, options);
          },
        };
      },
    }),
  );
}

test('Delta checks conditional S3 writes once before publishing concurrent files', async () => {
  const stored = new Set();
  let checks = 0;
  const store = writer((name, options) => {
    assert.equal(options.ifNotExists, true);
    if (name.startsWith('.delta-lake-ts-internal/')) {
      checks++;
    }
    if (stored.has(name)) {
      throw new OpenDALError('ConditionNotMatch', 'exists');
    }
    stored.add(name);
    return new Metadata();
  });
  assert.deepEqual(await Promise.all(['a', 'b', 'a'].map((name) => store.create(name, Buffer.from('x')))), [
    true,
    true,
    false,
  ]);
  assert.equal(checks, 2);
});

test('Delta stops before commit if an S3 endpoint accepts duplicate creates', async () => {
  const writes = [];
  const store = writer((name) => {
    writes.push(name);
    return new Metadata();
  });
  await assert.rejects(store.create('commit', Buffer.from('x')), { kind: 'Unsupported' });
  assert.equal(writes.length, 2);
  assert.equal(writes[0], writes[1]);
  assert.notEqual(writes[0], 'commit');
});

test('Delta leaves transient errors available for a retry', async () => {
  let attempts = 0;
  const store = writer((name) => {
    if (++attempts === 1) {
      throw new OpenDALError('Timeout', 'write timeout');
    }
    if (name.startsWith('.delta-lake-ts-internal/')) {
      throw new OpenDALError('ConditionNotMatch', 'exists');
    }
    throw new OpenDALError('AlreadyExists', 'concurrent delete', { status: 409 });
  });
  await assert.rejects(store.create('commit', Buffer.from('x')), { kind: 'Timeout' });
  await assert.rejects(store.create('commit', Buffer.from('x')), { status: 409 });
  assert.equal(attempts, 3);
});
