import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, readdir, rm, rmdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { Worker } from 'node:worker_threads';
import { Operator } from 'opendal-typescript';
import { commitLock } from '../dist/services/fs-commit.js';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'opendal-append-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return { root, op: new Operator('fs', { root }) };
}

function participant(t, config, threaded) {
  const entry = new URL('./fs-append-writer.mjs', import.meta.url);
  const child = threaded ? new Worker(entry) : fork(entry);
  const send = (value) => (threaded ? child.postMessage(value) : child.send(value));
  const ready = once(child, 'message', { signal: t.signal });
  const exit = once(child, 'exit');
  t.after(() => {
    if (threaded) return child.terminate();
    if (child.exitCode === null) child.kill();
  });
  send(config);
  return {
    ready,
    async commit() {
      const result = once(child, 'message', { signal: t.signal });
      send('commit');
      const [status] = await result;
      assert.equal((await exit)[0], 0);
      return status;
    },
  };
}

for (const mixed of [false, true]) {
  test(
    'filesystem - workers and processes append to ' + (mixed ? 'an existing file' : 'a new file'),
    { timeout: 15000 },
    async (t) => {
      const { root, op } = await fixture(t);
      const name = 'events';
      if (mixed) await op.write(name, 'original\n');
      const labels = [...'abcdef'];
      const writers = labels.map((label, i) =>
        participant(t, { root, name, label, sync: mixed && i % 3 === 0 }, i % 2 === 0),
      );
      // Stage every record before any writer can inspect the destination.
      for (const [state] of await Promise.all(writers.map((writer) => writer.ready)))
        assert.equal(state, 'ready');
      const results = await Promise.all(writers.map((writer) => writer.commit()));
      const lines = (await op.readText(name)).split('\n');
      assert.equal(lines.pop(), '');
      if (mixed) assert.equal(lines.shift(), 'original');
      const expected = [];
      for (const [i, result] of results.entries()) {
        if (mixed && i % 3 === 0 && result === 'busy') continue;
        assert.equal(result, 'committed');
        expected.push(labels[i]);
      }
      for (const line of lines) assert.ok(line.length === 65537 && line === line[0].repeat(65537));
      assert.deepEqual(lines.map((line) => line[0]).sort(), expected);
      assert.deepEqual(await readdir(root), [name]);
    },
  );
}

test('filesystem - cancellation and sync contention respect the current owner', async (t) => {
  const { root, op } = await fixture(t);
  const name = 'l'.repeat(240);
  const lock = commitLock(join(root, name));
  await op.write(name, 'original');
  await mkdir(lock);
  assert.throws(() => op.writeSync(name, 'busy', { append: true }), {
    kind: 'Unexpected',
    temporary: true,
  });
  assert.throws(() => op.statSync(basename(lock)), { kind: 'ConfigInvalid' });
  await assert.rejects(op.write(basename(lock) + '/entry', ''), { kind: 'ConfigInvalid' });
  for (const entries of [op.listSync('/'), await op.list('/', { recursive: true })]) {
    assert.deepEqual(
      entries.map((entry) => entry.path()),
      ['/', name],
    );
  }
  const controller = new AbortController();
  const writer = await op.writer(name, { append: true, signal: controller.signal });
  await writer.write('cancelled');
  const closing = writer.close();
  setTimeout(() => controller.abort(), 25);
  await assert.rejects(closing, { kind: 'Aborted' });
  assert.equal(await op.readText(name), 'original');
  assert.deepEqual((await readdir(root)).sort(), [basename(lock), name]);
  await op.write('other', 'ok');
  await rmdir(lock);
  op.writeSync(name, '+next', { append: true });
  assert.equal(await op.readText(name), 'original+next');
  assert.deepEqual((await readdir(root)).sort(), [name, 'other']);
});

test('filesystem - failed publications free their lock and staging files', async (t) => {
  const { root, op } = await fixture(t);
  await op.createDir('data/');
  await assert.rejects(op.write('data', 'a', { append: true }), { kind: 'IsADirectory' });
  assert.throws(() => op.writeSync('data', 'b', { append: true }), { kind: 'IsADirectory' });
  assert.deepEqual(await readdir(root), ['data']);
  await op.delete('data/');
  await op.write('data', 'first', { append: true });
  assert.equal(await op.readText('data'), 'first');
});
