import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import {
  Operator,
  ConcurrentLimitLayer,
  RetryLayer,
  TimeoutLayer,
  LoggingLayer,
  ThrottleLayer,
  CapabilityOverrideLayer,
  Layer,
} from 'opendal-typescript';

const data = Buffer.from('0123456789abcdefghij');
let op,
  endpoint,
  server,
  active = 0,
  peak = 0;
const calls = new Map();
function handle(req, res) {
  const path = decodeURIComponent(req.url).slice('/data/'.length);
  calls.set(path, (calls.get(path) ?? 0) + 1);
  const send = (status, body, headers = {}) => {
    res.writeHead(status, headers);
    res.end(body);
  };
  if (!path || path === 'absent') return send(404);
  if (path === 'private' && req.headers.authorization !== 'Bearer ok') return send(403);
  if (path === 'bad') return send(206, 'wrong', { 'content-range': 'bytes 3-7/20' });
  if ((path === 'flaky' && calls.get(path) <= 2) || (path === 'reader-retry' && calls.get(path) === 1))
    return send(503);
  if (path === 'rate') return send(429);
  if (path === 'fallback' && req.method === 'HEAD') return send(405);
  if (path === 'empty' && req.method === 'HEAD') return send(501);
  if (path === 'empty') return send(416, null, { 'content-range': 'bytes */0' });
  if (path === 'stalled') return;
  if (path === 'slow') {
    active++;
    peak = Math.max(active, peak);
    res.once('close', () => {
      active--;
    });
    return setTimeout(() => send(200, 'slow'), 25);
  }
  if (path === 'hang-body') {
    res.writeHead(200);
    res.write('first');
    return;
  }
  if (path === 'encoded ?+#% ü') return send(200, 'ok');
  if (req.headers['if-match'] && req.headers['if-match'] !== '"v1"') return send(412);
  if (req.headers['if-none-match'] === '"v1"') return send(304);
  const headers = {
    'content-type': 'text/plain',
    etag: '"v1"',
    'last-modified': 'Sun, 27 Dec 2026 10:00:00 GMT',
  };
  if (req.method === 'HEAD') return send(200, null, { ...headers, 'content-length': data.length });
  const range = /^bytes=(\d+)-(\d*)$/.exec(req.headers.range ?? '');
  if (range && path !== 'ignore') {
    const offset = Number(range[1]),
      end = range[2] ? Math.min(data.length - 1, Number(range[2])) : data.length - 1;
    if (offset >= data.length) return send(416);
    const body = data.subarray(offset, end + 1);
    return setTimeout(
      () =>
        send(206, body, {
          ...headers,
          'content-range': `bytes ${offset}-${end}/${data.length}`,
          'content-length': body.length,
        }),
      (data.length - offset) % 5,
    );
  }
  send(200, data, { ...headers, 'content-length': data.length });
}
before(async () => {
  server = createServer(handle);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  endpoint = 'http://127.0.0.1:' + server.address().port;
  op = Operator.fromUri(endpoint + '/data');
});
after(async () => {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
});
test('HTTP - encoded paths, metadata and public URLs', async () => {
  await op.check();
  const path = 'encoded ?+#% ü';
  assert.equal(await op.readText(path), 'ok');
  const stat = await op.stat('fallback');
  assert.equal(stat.etag, '"v1"');
  assert.equal(stat.contentLength, 20n);
  assert.equal(stat.lastModified, '2026-12-27T10:00:00.000Z');
  assert.equal((await op.stat('empty')).contentLength, 0n);
  assert.equal(await op.exists('absent'), false);
  await assert.rejects(op.exists('private'), { kind: 'PermissionDenied' });
  await assert.rejects(op.write('key', 'x'), { kind: 'Unsupported' });
  await assert.rejects(op.list('/'), { kind: 'Unsupported' });
  const { method, url } = await op.presignRead(path, 60);
  assert.equal(await (await fetch(url, { method })).text(), 'ok');
  assert.equal((await op.presignStat('object', 60)).method, 'HEAD');
  const authenticated = new Operator('http', { endpoint, root: '/data/', token: 'ok' });
  assert.deepEqual(await authenticated.read('private'), data);
  await assert.rejects(authenticated.presignRead('private', 60), { kind: 'Unsupported' });
});
test('HTTP - ranges, ignored ranges, chunk ordering and conditions', async () => {
  for (const path of ['object', 'ignore']) {
    assert.deepEqual(await op.read(path, { offset: 3, size: 11 }), data.subarray(3, 14));
    assert.deepEqual(await op.read(path, { offset: 7, chunk: 3, concurrent: 3 }), data.subarray(7));
    assert.deepEqual(await op.read(path, { offset: 18, limit: 10 }), data.subarray(18));
    await assert.rejects(op.read(path, { offset: 18, size: 10 }), { kind: 'Unexpected' });
    await assert.rejects(op.read(path, { offset: 25, limit: 1 }), { kind: 'RangeNotSatisfied' });
  }
  await assert.rejects(op.read('bad', { offset: 2, size: 5 }), { kind: 'Unexpected' });
  await assert.rejects(op.stat('object', { ifNoneMatch: '"v1"' }), { kind: 'ConditionNotMatch' });
  await assert.rejects(op.read('object', { ifMatch: '"v2"' }), { kind: 'ConditionNotMatch' });
  assert.deepEqual(await op.read('never', { limit: 0 }), Buffer.alloc(0));
  assert.equal(calls.has('never'), false);
});
test('layers - temporary errors retry, permanent failures propagate, streams retry before delivery', async () => {
  const retry = new RetryLayer();
  retry.maxTimes = 2;
  retry.minDelay = 1;
  retry.maxDelay = 2;
  retry.jitter = true;
  const logs = [];
  const layered = op.layer(new LoggingLayer((value) => logs.push(value)).build()).layer(retry.build());
  retry.maxTimes = 0;
  assert.deepEqual(await layered.read('flaky'), data);
  assert.equal(calls.get('flaky'), 3);
  assert.deepEqual(
    logs.map((l) => l.error),
    ['Unexpected', 'Unexpected', undefined],
  );
  const reader = await layered.reader('reader-retry');
  assert.equal((await reader.readChunk(2)).toString(), '01');
  await reader.close();
  assert.equal(calls.get('reader-retry'), 2);
  const before = calls.get('absent') ?? 0;
  await assert.rejects(layered.read('absent'), {
    kind: 'NotFound',
    operation: 'read',
    status: 404,
    temporary: false,
  });
  assert.equal(calls.get('absent'), before + 1);
  await assert.rejects(layered.read('rate'), { kind: 'RateLimited', temporary: true });
  assert.equal(calls.get('rate'), 3);
});
test('layers - timeouts cancel requests and stalled bodies', { timeout: 8000 }, async () => {
  const timeout = new TimeoutLayer();
  timeout.timeout = 150;
  timeout.ioTimeout = 150;
  const limited = op.layer(timeout.build());
  await assert.rejects(limited.stat('stalled'), { kind: 'Timeout' });
  await assert.rejects(limited.read('stalled'), { kind: 'Timeout' });
  const reader = await limited.reader('hang-body');
  assert.equal((await reader.readChunk(10)).toString(), 'first');
  await assert.rejects(reader.readChunk(10), { kind: 'Timeout' });
  await reader.close();
  const ctrl = new AbortController();
  const pending = op.read('stalled', { signal: ctrl.signal });
  ctrl.abort();
  await assert.rejects(pending, { kind: 'Aborted' });
});
test('layers - concurrency applies to active calls and releases queued cancellations', async () => {
  const layer = new ConcurrentLimitLayer(4);
  layer.httpPermits = 2;
  const limited = op.layer(layer.build());
  const pending = Array.from({ length: 8 }, () => limited.readText('slow'));
  const ctrl = new AbortController();
  const queued = limited.read('slow', { signal: ctrl.signal });
  ctrl.abort();
  await assert.rejects(queued, { kind: 'Aborted' });
  assert.deepEqual(await Promise.all(pending), Array(8).fill('slow'));
  assert.equal(peak, 2);
  assert.equal(await limited.readText('slow'), 'slow');
});
test('layers - custom middleware, overrides and byte throttling', async () => {
  const seen = [];
  class Measure extends Layer {
    async run(context, next) {
      seen.push(context.operation);
      return next(context);
    }
  }
  const limited = op.layer(new Measure()).layer(new ThrottleLayer(1000, 1));
  const start = performance.now();
  assert.deepEqual(await limited.read('throttle'), data);
  assert.ok(performance.now() - start >= 15);
  assert.deepEqual(seen, ['read']);
  const readonly = op.layer(new CapabilityOverrideLayer('read=false, shared=false').build());
  assert.equal(readonly.hints().shared, false);
  assert.equal(op.hints().shared, true);
  assert.equal(op.capability().read, true);
  await assert.rejects(readonly.read('x'), { kind: 'Unsupported' });
  assert.throws(() => new CapabilityOverrideLayer('unknown=1'), { kind: 'ConfigInvalid' });
  assert.throws(() => new ConcurrentLimitLayer(0), { kind: 'ConfigInvalid' });
  await delay(1);
});

test('HTTP - public request descriptors preserve ranges and conditions', async () => {
  const request = await op.presignRead('object', 60, { offset: 3, size: 4, ifMatch: '"v1"' });
  assert.deepEqual(request.headers, { 'if-match': '"v1"', range: 'bytes=3-6' });
  assert.equal(await (await fetch(request.url, { headers: request.headers })).text(), '3456');
  await assert.rejects(op.presignRead('object', 60, { limit: 0 }), { kind: 'ConfigInvalid' });
});
