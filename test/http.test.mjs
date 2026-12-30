import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { gzipSync } from 'node:zlib';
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
const report = Buffer.from('metric\tvalue\n' + 'temperature\t21.3\n'.repeat(100));
const compressed = gzipSync(report);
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
  if (path.startsWith('gzip-')) {
    const headers = { 'content-encoding': 'gzip', 'content-length': compressed.length, etag: '"v1"' };
    if (req.method === 'HEAD') {
      if (path === 'gzip-fallback') return send(405);
      if (path === 'gzip-changed') delete headers['content-encoding'];
      return send(200, null, headers);
    }
    if (path === 'gzip-rotated') headers.etag = '"v2"';
    if (req.headers.range && path === 'gzip-partial')
      return send(206, compressed, { ...headers, 'content-range': `bytes 0-${compressed.length - 1}/*` });
    return send(200, compressed, headers);
  }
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
test('HTTP - a compressed wire length never truncates a decoded read', async () => {
  const parallel = { chunk: 30, concurrent: 2 };
  assert.ok(report.length > compressed.length);
  assert.deepEqual(await op.read('gzip-report'), report);
  assert.deepEqual(await op.read('gzip-report', parallel), report);
  assert.equal(calls.get('gzip-report'), 3); // One GET, then HEAD and a single GET.
  assert.equal((await op.stat('gzip-report')).contentLength, BigInt(compressed.length));
  await assert.rejects(op.read('gzip-rotated', { ...parallel, ifMatch: '*' }), { kind: 'ConditionNotMatch' });
  assert.deepEqual(await op.read('gzip-fallback', { ...parallel, offset: 20 }), report.subarray(20));
  assert.deepEqual(await op.read('gzip-report', { offset: 20, size: 60 }), report.subarray(20, 80));
  const reader = await op.reader('gzip-partial', { ...parallel, offset: 100, size: 83 });
  const parts = await Array.fromAsync(reader);
  assert.ok(parts.every((part) => part.length <= parallel.chunk));
  assert.deepEqual(Buffer.concat(parts), report.subarray(100, 183));
  await assert.rejects(op.read('gzip-report', { ...parallel, size: report.length + 1 }), {
    kind: 'Unexpected',
  });
});

test('HTTP - range sources require identity byte offsets throughout a scan', async () => {
  for (const path of ['gzip-report', 'gzip-fallback'])
    await assert.rejects(op.openRangeSource(path), { kind: 'Unsupported' });
  await assert.rejects(op.read('gzip-partial', { size: compressed.length }), { kind: 'Unsupported' });
  const changed = await op.openRangeSource('gzip-changed');
  await assert.rejects(changed.readRange(0, 4), { kind: 'Unsupported' });
  await assert.rejects(op.read('gzip-changed', { chunk: 30, concurrent: 2 }), { kind: 'Unsupported' });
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

test('parallel ranges pin the version selected by a conditional HEAD', async () => {
  for (const condition of [{ ifNoneMatch: '"old"' }, { ifMatch: '*' }, { ifMatch: '"one", "two"' }]) {
    const requests = [];
    const remote = new Operator('http', {
      endpoint,
      async fetch(_url, { method, headers }) {
        requests.push([method, headers.get('if-match'), headers.get('if-none-match')]);
        if (method === 'HEAD')
          return new Response(null, { headers: { 'content-length': '8', etag: '"one"' } });
        const first = headers.get('range') === 'bytes=0-3';
        if (!first && headers.get('if-match') === '"one"') return new Response(null, { status: 412 });
        return new Response(first ? 'aaaa' : 'bbbb', {
          status: 206,
          headers: { 'content-range': first ? 'bytes 0-3/8' : 'bytes 4-7/8' },
        });
      },
    });
    await assert.rejects(remote.read('data', { ...condition, chunk: 4, concurrent: 2 }), {
      kind: 'ConditionNotMatch',
      status: 412,
    });
    assert.deepEqual(requests, [
      ['HEAD', condition.ifMatch ?? null, condition.ifNoneMatch ?? null],
      ['GET', '"one"', null],
      ['GET', '"one"', null],
    ]);
  }
});

test('without a strong validator, one response supplies the entire chunked read', async () => {
  for (const etag of [undefined, 'W/"one"', '*', '"one", "two"']) {
    let gets = 0;
    const remote = new Operator('http', {
      endpoint,
      async fetch(_url, { method, headers }) {
        if (method === 'HEAD')
          return new Response(null, { headers: { 'content-length': '8', ...(etag && { etag }) } });
        gets++;
        assert.equal(headers.get('if-match'), null);
        assert.equal(headers.get('range'), 'bytes=1-6');
        return new Response('abcdefgh');
      },
    });
    const reader = await remote.reader('data', { offset: 1, size: 6, chunk: 2, concurrent: 3 });
    const chunks = await Array.fromAsync(reader, (chunk) => chunk.toString());
    assert.deepEqual(chunks, ['bc', 'de', 'fg']);
    assert.equal(gets, 1);
  }
});

test('conditional metadata checks the ETag on HEAD, fallback GET and empty objects', async () => {
  for (const status of [200, 206, 416]) {
    let bodies = 0;
    const remote = new Operator('http', {
      endpoint,
      async fetch(_url, { method, headers }) {
        if (method === 'HEAD' && status !== 200) return new Response(null, { status: 405 });
        assert.equal(headers.get('range'), status === 200 ? null : 'bytes=0-0');
        const body = method === 'GET' ? new ReadableStream({ cancel: () => bodies-- }) : null;
        if (body) bodies++;
        return new Response(body, {
          status,
          headers: {
            etag: '"part,2"',
            'content-length': status === 200 ? '8' : '1',
            ...(status !== 200 && { 'content-range': status === 206 ? 'bytes 0-0/8' : 'bytes */0' }),
          },
        });
      },
    });
    for (const options of [
      { ifMatch: '"old"' },
      { ifMatch: 'W/"part,2"' },
      { ifNoneMatch: 'W/"part,2", "other"' },
      { ifNoneMatch: '*' },
    ]) {
      await assert.rejects(remote.stat('file', options), { kind: 'ConditionNotMatch', operation: 'stat' });
      await assert.rejects(remote.exists('file', options), { kind: 'ConditionNotMatch' });
    }
    const meta = await remote.stat('file', { ifMatch: '"old", "part,2"' });
    assert.equal(meta.contentLength, status === 416 ? 0n : 8n);
    assert.equal(meta.etag, '"part,2"');
    assert.equal(await remote.exists('file', { ifNoneMatch: '"other"' }), true);
    assert.equal(bodies, 0);
  }
});

test('a gateway that ignores conditions still has to return the requested version', async () => {
  let gets = 0;
  const remote = new Operator('http', {
    endpoint,
    async fetch(_url, { method, headers }) {
      const etag = '"a,b"';
      if (method === 'HEAD') return new Response(null, { headers: { 'content-length': '4', etag } });
      gets++;
      assert.equal(headers.get('if-modified-since'), null);
      assert.equal(headers.get('if-match'), etag);
      return new Response('abcd', { headers: { etag } });
    },
  });
  const read = (options) => remote.readText('key', { chunk: 2, concurrent: 2, ...options });
  for (const options of [{ ifNoneMatch: 'W/"a,b", "c"' }, { ifMatch: '"a", "b"' }, { ifMatch: 'W/"a,b"' }])
    await assert.rejects(read(options), { kind: 'ConditionNotMatch' });
  assert.equal(gets, 0);
  assert.equal(await read({ ifMatch: '"a,b", "c"' }), 'abcd');
  assert.equal(await read({ ifNoneMatch: '"x"', ifModifiedSince: '2026-01-01' }), 'abcd');
  assert.equal(gets, 4);
});

test(
  'a later failure interrupts a stalled range and preserves the original error',
  { timeout: 3000 },
  async () => {
    let aborted = false;
    const remote = new Operator('http', {
      endpoint,
      async fetch(_url, { method, headers, signal }) {
        if (method === 'HEAD')
          return new Response(null, { headers: { 'content-length': '8', etag: '"one"' } });
        if (headers.get('range') === 'bytes=0-3')
          return new Promise((_, reject) =>
            signal.addEventListener(
              'abort',
              () => {
                aborted = true;
                reject(new DOMException('cancelled', 'AbortError'));
              },
              { once: true },
            ),
          );
        return new Response(null, { status: 503 });
      },
    });
    await assert.rejects(remote.read('data', { chunk: 4, concurrent: 2 }), { status: 503, temporary: true });
    assert.equal(aborted, true);
  },
);

test('range readers detect ignored preconditions and partial downloads', async () => {
  const remote = new Operator('http', {
    endpoint,
    async fetch(_url, { method }) {
      if (method === 'HEAD') return new Response(null, { headers: { 'content-length': '8', etag: '"one"' } });
      return new Response('ab', { status: 206, headers: { 'content-range': 'bytes 0-1/8', etag: '"two"' } });
    },
  });
  const source = await remote.openRangeSource('data');
  await assert.rejects(source.readRange(0, 2), { kind: 'ConditionNotMatch' });
  await assert.rejects(remote.read('data'), { kind: 'Unexpected' });
  await assert.rejects(remote.read('data', { offset: 1 }), { kind: 'Unexpected' });
  await assert.rejects(remote.read('data', { size: 4 }), { kind: 'Unexpected', temporary: true });
  assert.equal(await remote.readText('data', { limit: 4 }), 'ab');
});

test('HTTP - incomplete bodies leave the destination intact and retry only before delivery', async () => {
  let attempts = 0;
  const retry = new RetryLayer();
  retry.minDelay = 0;
  const remote = new Operator('http', {
    endpoint,
    async fetch() {
      return new Response(++attempts === 2 ? 'abcdef' : 'abc', { headers: { 'content-length': '6' } });
    },
  }).layer(retry.build());
  assert.equal(await remote.readText('data'), 'abcdef');
  assert.equal(attempts, 2);
  const target = new Operator('memory');
  await target.write('snapshot', 'previous');
  await assert.rejects(remote.copyTo('data', target, 'snapshot'), { kind: 'Unexpected', temporary: true });
  assert.equal(attempts, 3);
  assert.equal(await target.readText('snapshot'), 'previous');
});

test('HTTP - validate declared lengths against the delivered representation', async () => {
  const read = (body, length, headers = {}, status = 200) =>
    new Operator('http', {
      endpoint,
      async fetch() {
        return new Response(body, { status, headers: { 'content-length': length, ...headers } });
      },
    }).readText('data', status === 206 ? { size: 3 } : {});
  assert.equal(await read(null, '0'), '');
  assert.equal(await read('東京', '6'), '東京');
  assert.equal(await read('decoded', '27', { 'content-encoding': 'gzip' }), 'decoded');
  await assert.rejects(read(null, '6'), { kind: 'Unexpected', temporary: true });
  await assert.rejects(read('abc', '4', { 'content-encoding': 'Identity' }), {
    kind: 'Unexpected',
    temporary: true,
  });
  await assert.rejects(read('abcd', '3'), { kind: 'Unexpected', temporary: false });
  await assert.rejects(read('abc', '3e0'), { kind: 'Unexpected', temporary: false });
  await assert.rejects(read('abc', '4', { 'content-range': 'bytes 0-2/9' }, 206), { kind: 'Unexpected' });
});

test('HTTP - ignored ranges stop at the requested end and report a premature EOF', async () => {
  const remote = new Operator('http', {
    endpoint,
    async fetch() {
      return new Response('abc', { headers: { 'content-length': '9' } });
    },
  });
  assert.equal(await remote.readText('data', { offset: 1, size: 2 }), 'bc');
  assert.equal(await remote.readText('data', { offset: 1, limit: 2 }), 'bc');
  for (const options of [{ offset: 1 }, { offset: 1, limit: 3 }, { offset: 4, size: 1 }]) {
    await assert.rejects(remote.read('data', options), { kind: 'Unexpected', temporary: true });
  }
});

test('HTTP range sources and parallel reads compare partial totals with the original HEAD', async (t) => {
  const requests = [];
  let total = '10';
  const remote = new Operator('http', {
    endpoint,
    async fetch(_url, { method, headers }) {
      requests.push(method);
      if (method === 'HEAD') {
        return new Response(null, { headers: { 'content-length': '8', etag: '"v1"' } });
      }
      assert.equal(headers.get('range'), 'bytes=0-1');
      return new Response('ab', {
        status: 206,
        headers: { 'content-range': `bytes 0-1/${total}`, etag: '"v1"' },
      });
    },
  });
  t.after(() => remote.close());
  const source = await remote.openRangeSource('file');
  await assert.rejects(source.readRange(0, 2), { kind: 'Unexpected', temporary: false });
  await assert.rejects(remote.read('file', { size: 2, chunk: 2, concurrent: 2 }), { kind: 'Unexpected' });
  assert.deepEqual(requests, ['HEAD', 'GET', 'HEAD', 'GET']);
  assert.equal(await remote.readText('file', { size: 2, contentLengthHint: 8 }), 'ab');
  assert.equal(await remote.readText('file', { limit: 2 }), 'ab');
  total = '*';
  assert.equal((await source.readRange(0, 2)).toString(), 'ab');
});
