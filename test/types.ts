import { fromS3Client } from '../src/s3.js';
import type { S3Client } from '@aws-sdk/client-s3';
import api, {
  Operator,
  deltaStorage,
  EntryMode,
  OpenDALError,
  Layer,
  Capability,
  Metadata,
  Entry,
  Hints,
  type ReadOptions,
  type RangeSource,
  type Backend,
  type WriteOptions,
  type OperationContext,
  type Next,
  type PresignedRequest,
  type S3Config,
} from '../src/index.js';

class Metrics extends Layer {
  override async run<T>(ctx: OperationContext, next: Next<T>): Promise<T> {
    return next(ctx);
  }
}
const options: WriteOptions = {
  ifNotExists: true,
  contentType: 'text/plain',
  userMetadata: { created: 'today' },
};
const partial: ReadOptions = { size: 2n, offset: 3 };
const s3: S3Config = { bucket: 'test' };
const services: Operator[] = [
  Operator.fromConfig({ scheme: 's3', bucket: 'reports' }),
  Operator.fromConfig({ scheme: 'azblob', account_name: 'store', container: 'reports' }),
  new Operator('s3', s3),
  api.Operator.fromUri('memory://'),
  new Operator('fs', { root: '/tmp' }),
  Operator.fromUri('gs://bucket'),
  new Operator('azblob', { container: 'reports', account_name: 'name' }),
];
// @ts-expect-error Memory versioning accepts booleans and their string forms.
Operator.fromConfig({ scheme: 'memory', versioning: 'yes' });
// @ts-expect-error S3 uses a bucket.
Operator.fromConfig({ scheme: 's3', region: 'us-west-2' });
// @ts-expect-error Filesystem storage requires its root.
Operator.fromConfig({ scheme: 'fs' });
// @ts-expect-error Azure Blob Storage uses an account name or endpoint.
Operator.fromConfig({ scheme: 'azblob', container: 'reports' });
const backend: Backend = {
  scheme: 'sample',
  capability: new Capability({ stat: true, read: true }),
  hints: new Hints(),
  async stat() {
    return new Metadata({ mode: EntryMode.FILE, contentLength: 4n });
  },
  async *read(_path, request) {
    yield Buffer.from('data').subarray(request.range.offset);
  },
};
const op = Operator.fromBackend(backend).layer(new Metrics());
export async function consume(): Promise<PresignedRequest> {
  const source: RangeSource = await op.openRangeSource('file', { signal: new AbortController().signal });
  const prefix: Uint8Array = await source.readRange(0, Math.min(4, source.size));
  await op.write('prefix', prefix);
  const content: Buffer = await op.read('file', partial);
  const meta: Metadata = await op.write('file', new Uint8Array(content), options);
  const size: bigint | null = meta.contentLength;
  const receipt = op.snapshot('file', meta);
  const snapshot = op.openSnapshot(receipt);
  const range: RangeSource = snapshot;
  const stream: AsyncIterable<Uint8Array> = snapshot;
  await op.writeStream('copy', stream);
  await range.readRange(0, range.size);
  if (size !== null) await op.read('file', { limit: size });
  const reader = await op.reader('file');
  const count: bigint = await reader.read(new Uint8Array(7));
  if (count > 0n) for await (const part of reader) await op.write('part', part);
  const writer = op.writerSync('entry');
  for (const e of op.listerSync('')) writer.write(e.path());
  writer.close();
  const entries: Entry[] = [];
  for await (const e of await op.lister('/')) entries.push(e);
  try {
    await op.remove(entries.map((e) => e.path()));
  } catch (e) {
    if (e instanceof OpenDALError && e.kind === 'NotFound') return op.presignRead('file', 60);
    throw e;
  }
  return services[0]!.presignWrite('file', 60);
}
// @ts-expect-error Storage contents are strings or byte views.
void op.write('bad', 123);
// @ts-expect-error Byte offsets are integers.
void op.read('bad', { offset: '3' });
// @ts-expect-error A version identifier is a string.
void op.restore('bad', { version: true });

export async function readCommit(table: Operator, signal: AbortSignal): Promise<Uint8Array> {
  const storage = deltaStorage(table);
  const [commit] = await storage.listFrom('_delta_log', '00000000000000000001');
  if (!commit) {
    return new Uint8Array();
  }
  const key = '_delta_log/' + commit.name;
  const { size } = await storage.stat(key);
  return storage.read(key, { start: 0, end: size }, signal);
}

// A provider can own an SDK client with a separate private handler cache.
declare const providerClient: Pick<S3Client, 'config' | 'middlewareStack' | 'send'>;
fromS3Client(providerClient, { bucket: 'reports' });
// @ts-expect-error A function alone cannot sign requests.
fromS3Client({ send: providerClient.send }, { bucket: 'reports' });
