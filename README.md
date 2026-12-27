# OpenDAL TypeScript

Read, write, and stream data across **memory, local files, HTTP, S3, Azure Blob, and Google Cloud Storage**
through one TypeScript API.

[Quick start](#quick-start) · [Storage services](#storage-services) · [Range reads](#read-a-columnar-file) ·
[Streaming](#streaming) · [Capabilities](FEATURES.md) · [Examples](examples) · [Development](#development)

This independent implementation follows the
[Apache OpenDAL Node.js Operator model](https://opendal.apache.org/docs/nodejs/). It runs on Node.js 22.15+
and ships JavaScript and TypeScript declarations. Memory, filesystem, and HTTP use Node built-ins. Cloud
clients load on demand.

## Quick start

From a source checkout, run the example.

```sh
npm ci
npm run demo
```

```ts
import { Operator } from 'opendal-typescript';

const storage = Operator.fromUri('memory://');
await storage.write('reports/today.csv', 'region,total\nwest,42\n', {
  contentType: 'text/csv',
});
const header = await storage.read('reports/today.csv', { size: 12n });
console.log(header.toString());

for await (const entry of await storage.lister('reports/', { glob: '*.csv' })) {
  console.log(entry.name(), entry.metadata().contentLength + ' bytes');
}
```

```text
region,total
today.csv 21 bytes
```

Run `npm pack` to build an installable archive. In a consuming project, run
`npm install /path/to/opendal-typescript-0.1.0.tgz`. TypeScript projects use `@types/node` for Node streams
and buffers.

## Storage services

Choose a service at construction time. Every path in an operation is relative to that operator's root.

```ts
const memory = new Operator('memory');
const disk = new Operator('fs', { root: './warehouse' });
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
`concurrent` set above one. If the service omits the object length, the reader streams sequentially and still
honors `chunk`.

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

## License

[Apache-2.0](LICENSE). See [NOTICE](NOTICE) for trademark attribution.
