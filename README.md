# OpenDAL TypeScript - One API for local files and cloud object storage

Read and write files in memory, on disk or in cloud storage through the same Node.js API. OpenDAL supports S3,
Azure Blob Storage and Google Cloud Storage, plus read-only HTTP access. This independent implementation
follows the [Apache OpenDAL Operator model](https://opendal.apache.org/docs/nodejs/).

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Reuse an open file](#reuse-an-open-file) ·
[Features](https://github.com/Lakehouse-Typescript/opendal-typescript/blob/main/FEATURES.md) ·
[Guide](https://github.com/Lakehouse-Typescript/opendal-typescript/blob/main/GUIDE.md) ·
[Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) ·
[Notice](NOTICE)

## Quick start

Read a CSV header in a single 12-byte request. Run the [in-memory example](examples/quickstart.mjs) from the repository root.

```sh
npm ci
npm run demo
```

The example writes a CSV file, reads just the first 12 bytes and lists the CSV files under `reports/`.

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

Those 12 bytes hold the header. The directory listing gives the size of the whole file.

```text
region,total
today.csv 21 bytes
```

<a id="install-the-local-build"></a>

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `Operator`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { Operator } from 'opendal-typescript'; console.log(Operator.name)")
```

For Node.js stream and buffer types, use `@types/node`.

## Share a saved object

To pass a specific revision to another worker, save `storage.snapshot(path, metadata)` as JSON after uploading
to versioned storage. A worker using the same location can call `storage.openSnapshot(receipt)` to stream that
revision or read a range of bytes. The [worker example](GUIDE.md#hand-a-saved-object-to-another-worker) also
shows how to reuse an S3 client.

## Choose a storage service

Memory, local files and HTTP use Node.js built-ins. For cloud storage, install the SDK for your provider and
configure an `Operator` with the appropriate root.

## Reuse an open file

The
[range reader example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#read-a-file-by-range)
passes the same object to the Parquet reader twice. Keep the operator open through both scans and check for
`9007199254740993n` each time.

[Service setup](GUIDE.md#storage-services) · [Range reads](GUIDE.md#read-ranges-and-list-files) ·
[Streaming](GUIDE.md#streaming) · [Conditional writes](GUIDE.md#conditional-updates)
