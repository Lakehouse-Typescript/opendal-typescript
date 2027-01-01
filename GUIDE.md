# OpenDAL storage, streaming and transfers

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Features](FEATURES.md)

[Storage services](#storage-services) · [Read ranges and list files](#read-ranges-and-list-files) · [Delta tables](#delta-tables) · [Streaming](#streaming) · [Conditional updates](#conditional-updates) · [Layers and errors](#layers-and-errors)

The examples use `import { Operator } from "opendal-typescript"`. Run them from a built checkout or a project with the local archive installed.

## Storage services

Choose a service at construction time. Every path in an operation is relative to that operator's root.

With `Operator.fromConfig`, TypeScript checks the fields for the chosen service, such as `root` for
a filesystem or `bucket` for S3.

```ts
const memory = new Operator('memory');
const disk = Operator.fromConfig({ scheme: 'fs', root: './warehouse' });
const http = Operator.fromUri('https://example.org/datasets/');
const s3 = Operator.fromUri('s3://warehouse/reports?region=eu-west-1');
const azure = Operator.fromUri('azblob://reports/daily', {
  account_name: process.env.AZURE_STORAGE_ACCOUNT,
  account_key: process.env.AZURE_STORAGE_KEY,
});
const gcs = Operator.fromUri('gcs://warehouse/reports', { project_id: 'analytics' });
```

Install the SDKs for the cloud services your project uses. For Google Cloud Storage emulators, install
`google-auth-library` and pass `skip_signature: true` with the emulator endpoint and project ID.

| Service                     | Packages                                                          | Configuration                                                                                       |
| --------------------------- | ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| S3 and compatible endpoints | `@aws-sdk/client-s3`, `@aws-sdk/s3-request-presigner` for signing | AWS credential chain or `access_key_id`, `secret_access_key`, optional `session_token`              |
| Azure Blob                  | `@azure/storage-blob`                                             | `account_name` with `account_key`, or `endpoint` with `sas_token`                                   |
| Google Cloud Storage        | `@google-cloud/storage`                                           | Application Default Credentials, `credential_path` or a service account JSON string in `credential` |

For a local S3-compatible server, supply a bucket URI and a separate endpoint. Custom endpoints use path-style
addressing by default. Set `enable_virtual_host_style: true` for a bucket subdomain.

```ts
const store = Operator.fromUri('s3://warehouse/events', {
  endpoint: 'http://127.0.0.1:9000',
  region: 'us-east-1',
  access_key_id: process.env.AWS_ACCESS_KEY_ID,
  secret_access_key: process.env.AWS_SECRET_ACCESS_KEY,
});
await store.check();
await disk.copyTo('today.csv', store, 'today.csv', { ifNotExists: true });
const { method, url, headers } = await store.presignRead('today.csv', 300);
const response = await fetch(url, { method, headers });
console.log(await response.text());
await store.close();
```

## Read ranges and list files

Use `size` for an exact length and `limit` for up to that many bytes. Both accept a byte offset. A zero length
validates options and returns an empty buffer. Sizes and offsets accept safe integers and bigints up to
`Number.MAX_SAFE_INTEGER`. Metadata lengths and reader counts are bigints.

```ts
const region = await storage.readText('reports/today.csv', { offset: 13n, size: 4n });
const total = await storage.readText('reports/today.csv', { offset: 18, limit: 8 });
console.log(region, total.trim()); // west 42
const preview = await storage.readText('reports/today.csv', { limit: 4096 });
const entries = await storage.list('reports/', { glob: '**/*.{csv,json}', limit: 100 });
console.log(
  preview,
  entries.map((entry) => entry.path()),
);
```

For a short preview, use `limit` with a sequential, unchunked read. For larger transfers, set `chunk` to bound
the bytes returned at a time by both `reader` and `readerSync`. HTTP and S3 can fetch ranges in parallel with
`concurrent` set above one. The first metadata request checks your conditions. Each range then uses the
same strong ETag or object version. For objects with an unknown size or only a weak validator, the reader
streams one response and still honors `chunk`. A failed range cancels the other requests for that read.

For HTTP objects served with gzip or another content coding, `stat` reports the wire length. When the
metadata request detects a coding, a parallel read uses one response and applies offsets to the decoded
bytes. Serve files with identity encoding for `openRangeSource` and parallel byte ranges.

Use a trailing slash for a directory and `/` for the operator root. A list path such as `reports/2026-`
selects a key prefix. Glob patterns are relative to the listed directory and determine traversal depth.
Listing `limit` sets a page size hint. Use a lister and break the loop for a fixed total. Resume with `next()`
or another loop on that lister.

### Read a columnar file

`openRangeSource` loads the file size once. Pass the result directly to Parquet, Arrow IPC, or Avro readers
that accept `{ size, readRange(offset, length, signal?) }`. Offsets start at zero and lengths count bytes.

For this example, install `parquet-typescript` alongside `opendal-typescript` and place a Parquet file with an
`id` column at `warehouse/orders.parquet`.

```ts
import { Operator } from 'opendal-typescript';
import { streamParquet } from 'parquet-typescript';

const warehouse = new Operator('fs', { root: './warehouse' });
try {
  const source = await warehouse.openRangeSource('orders.parquet');
  for await (const row of streamParquet(source, { columns: ['id'], limit: 10 })) {
    console.log(row.id);
  }
} finally {
  await warehouse.close();
}
```

For readers that call `read(offset, length, signal?)`, pass `{ size: source.size, read: source.readRange }`.
Keep the operator open through the last read. A versioned service reads the selected version. For mutable
objects the operator uses a strong ETag or a modification time when the backend supports it. Keep the file
stable when relying on timestamps or a service with limited metadata. Pass `{ version, signal }` when opening
to choose a version and cancel the whole scan. Each read also accepts its own signal.

### Hand a saved object to another worker

Keep the metadata from a successful upload. A snapshot turns its size, version and ETag into a small JSON
receipt. Creating the receipt uses the upload response directly, so an intervening write can safely advance
the same key. Use the same storage service, bucket and root on each worker.

```ts
import { Operator } from 'opendal-typescript';

const storage = new Operator('memory', { versioning: true });
const path = 'reports/daily.csv';
const saved = await storage.writeStream(path, ['region,total\n', 'west,42\n']);
const message = JSON.stringify(storage.snapshot(path, saved));
await storage.write(path, 'region,total\nwest,50\n');

const source = storage.openSnapshot(JSON.parse(message));
for await (const chunk of source) process.stdout.write(chunk); // west,42
const header = await source.readRange(0, 6);
console.log(Buffer.from(header).toString()); // region
```

Each iteration opens a fresh stream. The same source implements `size` and `readRange` for Arrow IPC, Avro and
Parquet file readers. Both forms use the identity from the receipt. A versioned service can return the
historical object. A mutable service uses a strong ETag and reports `ConditionNotMatch` on replacement. A
snapshot requires a known size and one of these stable validators. For a file on local disk, use
`openRangeSource`.

Range reads compare the saved size with the whole-object size reported by HTTP, S3 and Azure Blob in
`Content-Range`. A conflicting total raises `Unexpected` before the reader consumes the body. The check uses
the existing GET response. If an HTTP server returns the full object, the reader checks its declared
`Content-Length` and selects the requested bytes. When the server reports an unknown total (`*`), the reader
still checks the requested offset and byte count.

Pass an existing AWS SDK v3 client to share a worker's connection pool, endpoint and credential provider. The
worker manages the client lifetime and each operator manages its own reads and writes.

```ts
import { fromS3Client } from 'opendal-typescript/s3';
import { S3Hook } from 'airflow-typescript-provider-s3';

const hook = new S3Hook();
try {
  await using storage = fromS3Client(await hook.getConnection(), { bucket: 'reports', root: 'daily' });
  const saved = await storage.writeStream('today.csv', ['id,total\n', '1,42\n']);
  console.log(storage.snapshot('today.csv', saved));
} finally {
  await hook.close();
}
```

## Delta tables

Install `delta-typescript` alongside `opendal-typescript`. Point one operator at the table root and pass
`deltaStorage(operator)` to `createTable` or `openTable`. Each handle keeps its own snapshot.

```ts
import { deltaStorage, Operator } from 'opendal-typescript';
import { createTable, openTable, s } from 'delta-typescript';

await using operator = new Operator('memory');
const storage = deltaStorage(operator);
const original = await createTable(storage, s.struct({ sku: s.long(), qty: s.integer() }));
await original.append([{ sku: 9007199254740993n, qty: 4 }]);
const latest = await openTable(storage);
console.log(await latest.read()); // [{ sku: 9007199254740993n, qty: 4 }]
console.log(await original.read()); // []
```

For a durable table use an `fs` operator with its own directory or an S3 operator rooted at a table prefix.
Keep the operator open through the last scan. The adapter reads exact byte ranges, lists recent log versions
using the service cursor when available and publishes commits with create-only writes. Before the first S3
create, it verifies conditional writes with a small marker under `.delta-lake-ts-internal/`. The marker stays
in place for future writers.

## Streaming

Use Node pipelines to propagate backpressure and errors. A successful finish commits the writer. Destroying an
unfinished stream aborts it. A direct writer supports `write()`, `close()`, and `abort()`. A reader supports
async iteration, `read(view)`, `readChunk(maxBytes)`, and `close()`. Both expose `createWebStream()`.

```ts
import { pipeline } from 'node:stream/promises';
import { createGzip } from 'node:zlib';

await pipeline(
  await storage.createReadStream('reports/today.csv'),
  createGzip(),
  await disk.createWriteStream('archive/today.csv.gz'),
);
```

For pull-based transfers, use `copyTo` between operators and `writeStream` with an iterable of byte views or
strings. See [the transfer example](examples/transfer.mjs).

Pass an `AbortSignal` to a reader or writer to cancel the transfer, including its Node and Web streams.
Cancellation discards unread bytes and releases staged writes. When an asynchronous producer pauses between
chunks, `writeStream` requests iterator cleanup and rejects promptly with `error.kind === 'Aborted'`. Pass the
same signal to the producer so it can also interrupt any pending work.

### Append to a shared file

Use `await disk.write('events.log', line, { append: true })` to append one record. For a record with several
chunks, use one writer and close it after the last chunk. Filesystem writers in separate workers and Node.js
processes can stage data concurrently. Each successful close publishes one complete append in commit order.

An asynchronous writer waits up to ten seconds for the destination lock. A blocking writer reports contention
immediately. Retry a busy commit with a fresh write when `error.temporary` is true. Pass an `AbortSignal` to
cancel a pending asynchronous write.

Use a local filesystem with atomic directory creation and rename, and use this library for all writers to
the shared file. After a hard stop, pause all writers to the file, remove the empty `.opendal-*.lock`
directory named in the busy error beside the file, then resume writes.

## Conditional updates

```ts
import { OpenDALError } from 'opendal-typescript';

const current = await storage.stat('reports/today.csv');
try {
  await storage.write('reports/today.csv', 'region,total\nwest,43\n', { ifNotChanged: current });
} catch (error) {
  if (!(error instanceof OpenDALError) || error.kind !== 'ConditionNotMatch') throw error;
  console.log('The report changed. Reload the latest version.');
}
```

Use `ifNotExists` for create-only semantics. Enable version history with
`Operator.fromUri('memory://?versioning=true')` to experiment with historical reads, delete markers, and
recovery. See [versioning](examples/versioning.mjs).

## Layers and errors

```ts
import { layers } from 'opendal-typescript';

const retry = new layers.RetryLayer();
retry.maxTimes = 3;
retry.minDelay = 50;
const timeout = new layers.TimeoutLayer();
timeout.ioTimeout = 10_000;
const limited = http
  .layer(timeout.build())
  .layer(retry.build())
  .layer(new layers.ConcurrentLimitLayer(8).build());
```

Layering returns a new operator sharing the storage service. The last layer wraps earlier layers. Retry
applies to temporary failures on replayable calls. Stream retries apply before the first byte or entry is
delivered. Methods accept `signal` for cancellation. Use `error.kind`, `error.temporary`, and `error.status`
to handle storage errors.

## Development

- `npm test` builds and runs the local suite, including HTTP and signed S3 transfers.
- `npm run test:reference` compares behavior with the official Node.js binding installed for development.
- `npm run test:package` installs a packed archive in a fresh consumer, runs the examples, and compiles strict
  TypeScript.
- `npm run check` runs formatting, types, local tests, reference comparisons, and package checks.
- `npm run test:streaming` checks a 256 MiB transfer with a 48 MiB JavaScript heap and verifies its SHA-256
  digest.
- `npm run test:cloud` starts disposable loopback instances of
  [Azurite](https://learn.microsoft.com/azure/storage/common/storage-use-azurite) and
  [fake-gcs-server](https://github.com/fsouza/fake-gcs-server). Place `azurite-blob` and `fake-gcs-server` on
  your PATH before running this optional suite.
