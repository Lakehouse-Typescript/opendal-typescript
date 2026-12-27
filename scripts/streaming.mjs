import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Operator } from 'opendal-typescript';

const root = await mkdtemp(join(tmpdir(), 'opendal-streaming-'));
try {
  const disk = new Operator('fs', { root });
  const MiB = 1024 * 1024;
  const total = 256 * MiB;
  const expected = createHash('sha256');
  const actual = createHash('sha256');
  let peak = 0;
  const sample = () => {
    peak = Math.max(peak, process.memoryUsage().arrayBuffers);
  };
  const start = performance.now();
  async function* source() {
    for (let i = 0; i < total / MiB; i++) {
      const data = Buffer.alloc(MiB, i);
      expected.update(data);
      sample();
      yield data;
    }
  }
  await disk.writeStream('large.bin', source());
  await disk.copyTo('large.bin', disk, 'copy.bin');
  let size = 0;
  for await (const chunk of await disk.reader('copy.bin')) {
    size += chunk.length;
    actual.update(chunk);
    sample();
  }
  assert.equal(size, total);
  assert.equal(actual.digest('hex'), expected.digest('hex'));
  assert.ok(peak < total / 2, 'live array buffers should stay bounded during the transfer');
  console.log(
    `Verified ${size / MiB} MiB write, transfer and read in ${((performance.now() - start) / 1000).toFixed(2)} s. Peak sampled array buffers ${(peak / MiB).toFixed(1)} MiB.`,
  );
} finally {
  await rm(root, { recursive: true, force: true });
}
