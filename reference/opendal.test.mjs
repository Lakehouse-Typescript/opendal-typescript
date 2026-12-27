import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Operator as Native } from 'opendal';
import { Operator } from 'opendal-typescript';

const paths = (items) =>
  items.map((e) => [e.path(), e.name(), e.metadata().isDirectory()]).sort((a, b) => a[0].localeCompare(b[0]));
async function outcome(fn) {
  try {
    return await fn();
  } catch (e) {
    return e.message.split(' ')[0];
  }
}
function generator(seed) {
  return (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed % n;
  };
}
test('implements the Node binding Operator method surface', () => {
  const missing = Object.getOwnPropertyNames(Native.prototype).filter((key) => !(key in Operator.prototype));
  assert.deepEqual(missing, []);
});
for (const scheme of ['memory', 'fs']) {
  async function pair(t) {
    const root = await mkdtemp(join(tmpdir(), 'opendal-reference-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    return [
      new Operator(scheme, { root: join(root, 'candidate') }),
      new Native(scheme, { root: join(root, 'reference') }),
    ];
  }
  test(scheme + ' • paths, metadata, listings, glob and prefix semantics', async (t) => {
    const [op, ref] = await pair(t);
    for (const target of [op, ref]) {
      await target.createDir('empty/');
      for (const key of [
        '//dir/./x',
        'dir/a.txt',
        'dir/b.csv',
        'dir/.hidden',
        'dir/d/e.txt',
        'dinner',
        'a',
        'ü 🌊/f',
        '1.json',
        'z  ',
      ])
        await target.write(key, key);
    }
    for (const path of ['', '/', 'dir/', 'dir/x', 'empty/', 'a', 'z  ', 'dinner', 'dir/d/', 'missing']) {
      const meta = async (target) =>
        outcome(async () => {
          const m = await target.stat(path);
          return [m.mode, m.isDirectory(), m.isFile(), m.contentLength];
        });
      assert.deepEqual(await meta(op), await meta(ref), path);
    }
    for (const [path, o] of [
      ['', {}],
      ['/', { recursive: true }],
      ['dir/'],
      ['d'],
      ['dir/', { startAfter: 'dir/b.csv' }],
      ['dir/', { limit: 1 }],
      ['none/'],
      ['', { glob: '**/*.txt' }],
      ['dir/', { glob: '*.{csv,txt}' }],
      ['dir/', { glob: '[ab].*' }],
      ['', { glob: '*/' }],
      ['', { glob: '**/' }],
      ['', { glob: '**' }],
      ['d', { glob: 'dir/*.txt' }],
    ]) {
      const actual = paths(await op.list(path, o)),
        expected = paths(await ref.list(path, o));
      assert.deepEqual(actual, expected, JSON.stringify([path, o]));
      assert.deepEqual(paths(op.listSync(path, o)), expected);
    }
  });
  test(scheme + ' • exact, bounded, empty and invalid reads', async (t) => {
    const [op, ref] = await pair(t);
    for (const target of [op, ref]) await target.write('a', 'abcdefghijkl');
    for (const o of [
      {},
      { size: 0n },
      { offset: 3n },
      { offset: 5n, size: 4n },
      { offset: 10n, limit: 5n },
      { offset: 12n, limit: 1n },
      { offset: 100n },
      { limit: 0n },
      { size: 13n },
      { limit: 3n, size: 5n },
      { chunk: 2, concurrent: 2 },
      { limit: 1n, chunk: 2 },
    ]) {
      const expected = await outcome(() => ref.read('a', o));
      assert.deepEqual(
        await outcome(() => op.read('a', o)),
        expected,
        String(o.offset) + ' ' + String(o.size) + ' ' + String(o.limit),
      );
      assert.deepEqual(await outcome(() => op.readSync('a', o)), expected);
    }
    await assert.rejects(async () => ref.read('a', { offset: -1n }), { code: 'InvalidArg' });
    await assert.rejects(op.read('a', { offset: -1n }), { code: 'ConfigInvalid' });
    for (const target of [op, ref]) {
      const r = await target.reader('a');
      const part = Buffer.alloc(5);
      assert.equal(await r.read(part), 5n);
      assert.equal(part.toString(), 'abcde');
      assert.equal((await r.readChunk(3)).toString(), 'fgh');
      assert.equal(await r.read(part), 4n);
      assert.equal(await r.read(part), 0n);
    }
  });
  test(scheme + ' • 250 reproducible operations against the official runtime', async (t) => {
    const [op, ref] = await pair(t);
    const random = generator(827);
    for (let i = 0; i < 250; i++) {
      const a = 'd' + random(3) + '/file' + random(6);
      const b = 'd' + random(3) + '/file' + random(6);
      const content = Buffer.from([random(256), random(256), random(256), i]);
      const actions = [
        async (o) => (await o.write(a, content)).contentLength,
        async (o) => (await o.write(a, content, { ifNotExists: true })).contentLength,
        (o) => o.exists(a),
        (o) => o.delete(a),
        (o) => o.read(a),
        (o) => o.stat(a).then((m) => m.contentLength),
        (o) => o.list('d', { recursive: true }).then(paths),
        (o) => o.writeSync(b, content).contentLength,
      ];
      if (scheme === 'fs')
        actions.push(
          (o) => o.copy(a, b),
          (o) => o.rename(a, b),
        );
      const action = actions[random(actions.length)];
      assert.deepEqual(
        await outcome(() => action(op)),
        await outcome(() => action(ref)),
        `step ${i}: ${a} -> ${b}`,
      );
    }
    assert.deepEqual(
      paths(await op.list('', { recursive: true })),
      paths(await ref.list('', { recursive: true })),
    );
  });
}
