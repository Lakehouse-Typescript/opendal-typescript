import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { createGzip, createGunzip } from 'node:zlib';
import { text } from 'node:stream/consumers';
import { Operator } from 'opendal-typescript';

const root = await mkdtemp(join(tmpdir(), 'opendal-example-'));
try {
  const disk = new Operator('fs', { root });
  const memory = new Operator('memory');
  const rows = Readable.from(['id,city\n', '1,Berlin\n', '2,Tokyo\n']);
  await pipeline(rows, createGzip(), await disk.createWriteStream('inbox/cities.csv.gz'));
  await disk.copyTo('inbox/cities.csv.gz', memory, 'cities.gz', { ifNotExists: true });
  const input = await memory.createReadStream('cities.gz');
  console.log((await text(input.pipe(createGunzip()))).trimEnd());
} finally {
  await rm(root, { recursive: true, force: true });
}
