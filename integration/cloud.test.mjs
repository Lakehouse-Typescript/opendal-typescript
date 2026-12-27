import { test } from 'node:test';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { randomBytes } from 'node:crypto';
import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import assert from 'node:assert/strict';
import { ContainerClient, StorageSharedKeyCredential } from '@azure/storage-blob';
import { PassThroughClient } from 'google-auth-library';
import { Storage } from '@google-cloud/storage';
import { Operator } from 'opendal-typescript';

async function emulator(t, scheme) {
  const dir = await mkdtemp(join(tmpdir(), 'opendal-cloud-'));
  const socket = createServer();
  socket.listen(0, '127.0.0.1');
  await once(socket, 'listening');
  const port = String(socket.address().port);
  await new Promise((resolve) => socket.close(resolve));
  const url = 'http://127.0.0.1:' + port;
  const account = 'opendaltest',
    key = randomBytes(64).toString('base64');
  const azure = scheme === 'azblob';
  const cmd = azure ? 'azurite-blob' : 'fake-gcs-server';
  const args = azure
    ? [
        '--blobHost',
        '127.0.0.1',
        '--blobPort',
        port,
        '--location',
        dir,
        '--skipApiVersionCheck',
        '--silent',
        '--disableTelemetry',
      ]
    : [
        '-scheme',
        'http',
        '-host',
        '127.0.0.1',
        '-port',
        port,
        '-backend',
        'memory',
        '-external-url',
        url,
        '-log-level',
        'error',
      ];
  const child = spawn(cmd, args, {
    cwd: dir,
    env: { ...process.env, AZURITE_ACCOUNTS: account + ':' + key },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '',
    failure;
  child.stdout.on('data', (b) => (output += b));
  child.stderr.on('data', (b) => (output += b));
  child.on('error', (e) => (failure = e));
  t.after(async () => {
    if (child.pid && child.exitCode === null && child.signalCode === null) {
      const stopped = once(child, 'exit');
      child.kill();
      const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
      try {
        await stopped;
      } finally {
        clearTimeout(timer);
      }
    }
    await rm(dir, { recursive: true, force: true });
  });
  for (let i = 0; i < 500; i++) {
    if (failure) throw failure;
    if (child.exitCode !== null) throw new Error(output);
    try {
      const r = await fetch(url);
      await r.body?.cancel();
      break;
    } catch {
      await delay(50);
    }
  }
  if (azure) {
    const endpoint = url + '/' + account;
    const client = new ContainerClient(endpoint + '/objects', new StorageSharedKeyCredential(account, key));
    await client.create();
    return Operator.fromUri('azblob://objects/prefix', { account_name: account, account_key: key, endpoint });
  }
  const storage = new Storage({
    authClient: new PassThroughClient(),
    projectId: 'opendal',
    apiEndpoint: url,
  });
  await storage.createBucket('test-bucket');
  return Operator.fromUri('gcs://test-bucket/prefix', {
    endpoint: url,
    project_id: 'opendal',
    skip_signature: true,
  });
}

for (const scheme of ['azblob', 'gcs']) {
  test(scheme + ' - real SDK against a loopback emulator', { timeout: 90000 }, async (t) => {
    const op = await emulator(t, scheme);
    await op.check();
    const path = 'objects/a +% ü.txt';
    const info = await op.write(path, 'hello-world', {
      contentType: 'text/plain',
      userMetadata: { tag: 'one' },
    });
    assert.equal(info.contentLength, 11n);
    assert.equal((await op.stat(path)).userMetadata.tag, 'one');
    assert.equal(await op.readText(path), 'hello-world');
    assert.equal(await op.readText(path, { offset: 2n, size: 5n }), 'llo-w');
    assert.equal(await op.exists('objects/'), true);
    await assert.rejects(op.write(path, 'overwrite', { ifNotExists: true }), { kind: 'ConditionNotMatch' });
    await op.copy(path, 'objects/copy');
    assert.equal(await op.readText('objects/copy'), 'hello-world');
    await op.compose([path, 'objects/copy'], 'combined');
    assert.equal(await op.readText('combined'), 'hello-worldhello-world');
    await op.createDir('empty/');
    await op.write('zero', '');
    assert.equal((await op.stat('zero')).contentLength, 0n);
    const large = Buffer.alloc(1024 * 1024 + 9, 43);
    const writer = await op.writer('big', { chunk: 256 * 1024, concurrent: 2 });
    await writer.write(large);
    await writer.write('end');
    await writer.close();
    assert.equal(await op.readText('big', { offset: large.length, size: 3 }), 'end');
    const abort = await op.writer('cancel');
    await abort.write('partial');
    await abort.abort();
    assert.equal(await op.exists('cancel'), false);
    const keys = (await op.list('', { limit: 2 })).map((e) => e.path()).sort();
    assert.deepEqual(keys, ['big', 'combined', 'empty/', 'objects/', 'zero']);
    assert.deepEqual(
      (await op.list('objects/', { glob: '*.txt' })).map((e) => e.path()),
      [path],
    );
    if (scheme === 'azblob') {
      const get = await op.presignRead(path, 60);
      assert.equal(await (await fetch(get.url)).text(), 'hello-world');
      const put = await op.presignWrite('signed', 60);
      const response = await fetch(put.url, { method: put.method, headers: put.headers, body: 'signed' });
      assert.ok(response.ok, await response.text());
      assert.equal(await op.readText('signed'), 'signed');
    }
    await op.write('append', 'one', { append: true });
    await op.write('append', 'two', { append: true });
    assert.equal(await op.readText('append'), 'onetwo');
    const original = await op.stat(path);
    await op.write(path, 'next', { ifNotChanged: original });
    await assert.rejects(op.write(path, 'stale', { ifNotChanged: original }), { kind: 'ConditionNotMatch' });
    assert.equal(await op.readText(path), 'next');
    assert.deepEqual((await op.list('', { glob: '**/' })).map((e) => e.path()).sort(), [
      'empty/',
      'objects/',
    ]);
    await op.delete('absent');
    await op.removeAll('objects/');
    assert.equal(await op.exists(path), false);
    await op.removeAll('/');
    assert.deepEqual(await op.list('/'), []);
    await op.close();
  });
}
