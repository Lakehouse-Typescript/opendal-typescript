import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Layer, Operator } from 'opendal-typescript';

const versioned = () => Operator.fromUri('memory://?versioning=true');
class Deferred extends Layer {
  async run(ctx, next) {
    await Promise.resolve();
    return next(ctx);
  }
}

test('queued version deletes keep their submitted targets when options are reused', async () => {
  for (const concurrent of [1, 4]) {
    const op = versioned().layer(new Deferred());
    const versions = Array.from({ length: 25 }, (_, i) => op.writeSync('report', String(i)).version);
    const del = await op.deleter({ concurrent });
    const options = {};
    const pending = versions.slice(0, -1).map((version) => {
      options.version = version;
      return del.delete('report', options);
    });
    options.version = versions.at(-1);
    await Promise.all(pending);
    await del.close();
    assert.equal(await op.readText('report'), '24');
    const retained = await op.list('', { versions: true, deleted: true });
    assert.deepEqual(
      retained.map((entry) => entry.metadata().version),
      [versions.at(-1)],
    );
  }
});

test('queued deletes preserve recursion and revision checks', async () => {
  const op = versioned();
  const guard = { ifNotChanged: op.writeSync('value', 'first') };
  op.writeSync('value', 'second');
  op.writeSync('value/child', 'nested');
  const del = await op.deleter();
  const job = del.delete('value', guard);
  delete guard.ifNotChanged;
  guard.recursive = true;
  await job;
  await assert.rejects(del.close(), { kind: 'ConditionNotMatch' });
  assert.equal(op.readTextSync('value'), 'second');
  assert.equal(op.readTextSync('value/child'), 'nested');
});

test('deleter handles keep their original live signal and each operation keeps its own signal', async () => {
  for (const sync of [false, true]) {
    const op = new Operator('memory');
    op.writeSync('report', 'keep');
    const controller = new AbortController();
    const options = { signal: controller.signal };
    const del = sync ? op.deleterSync(options) : await op.deleter(options);
    options.signal = undefined;
    controller.abort();
    if (sync) assert.throws(() => del.delete('report'), { kind: 'Aborted' });
    else {
      await del.delete('report');
      await assert.rejects(del.close(), { kind: 'Aborted' });
    }
    assert.equal(op.readTextSync('report'), 'keep');
  }
  const op = new Operator('memory');
  op.writeSync('report', 'keep');
  const del = await op.deleter();
  const options = { signal: AbortSignal.abort() };
  const job = del.delete('report', options);
  options.signal = undefined;
  await job;
  await assert.rejects(del.close(), { kind: 'Aborted' });
  assert.equal(op.readTextSync('report'), 'keep');
});

test('copyTo checks the original destination guard and snapshots nested metadata', async () => {
  const src = new Operator('memory'),
    dest = versioned();
  src.writeSync('source', 'new');
  const previous = dest.writeSync('report', 'old');
  const guard = { ifNotExists: true };
  const copy = src.copyTo('source', dest, 'report', guard);
  guard.ifNotExists = false;
  await assert.rejects(copy, { kind: 'ConditionNotMatch' });
  assert.equal(dest.readTextSync('report'), 'old');
  const options = { ifNotChanged: previous, userMetadata: { batch: 'one' } };
  const pending = src.copyTo('source', dest, 'report', options);
  options.userMetadata.batch = 'two';
  options.append = true;
  const result = await pending;
  assert.deepEqual(result.userMetadata, { batch: 'one' });
  assert.equal(dest.readTextSync('report'), 'new');
  await assert.rejects(src.copyTo('source', dest, 'report', { ifNotChanged: previous }), {
    kind: 'ConditionNotMatch',
  });
});

test('same-backend copies keep replacement headers across a delayed dispatch', async () => {
  const op = new Operator('memory').layer(new Deferred());
  await op.write('source', 'body');
  const userMetadata = { batch: 'original' };
  const pending = op.copy('source', 'report', { replaceMetadata: true, userMetadata });
  userMetadata.batch = 'later';
  await pending;
  assert.deepEqual(op.statSync('report').userMetadata, { batch: 'original' });
  assert.throws(
    () => op.copySync('source', 'invalid', { replaceMetadata: true, userMetadata: { batch: 1 } }),
    { kind: 'ConfigInvalid' },
  );
  assert.equal(op.existsSync('invalid'), false);
});

test('compose uses the same signal while opening each source', async () => {
  const op = new Operator('memory');
  op.writeSync('a', 'one');
  op.writeSync('b', 'two');
  const options = { signal: new AbortController().signal };
  const pending = op.compose(['a', 'b'], 'joined', options);
  options.signal = AbortSignal.abort();
  await pending;
  assert.equal(op.readTextSync('joined'), 'onetwo');
});
