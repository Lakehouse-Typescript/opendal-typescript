# OpenDAL TypeScript — One storage API for files and cloud objects

Read, write and stream data in memory, on disk or through HTTP, S3, Azure Blob Storage and Google Cloud
Storage. This independent implementation follows the
[Apache OpenDAL Operator model](https://opendal.apache.org/docs/nodejs/).

Node.js 22.15+ · [Quick start](#quick-start) ·
[Features](https://github.com/Lakehouse-Typescript/opendal-typescript/blob/main/FEATURES.md) ·
[Guide](https://github.com/Lakehouse-Typescript/opendal-typescript/blob/main/GUIDE.md) ·
[Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) ·
[Notice](NOTICE)

## Quick start

Run the [in-memory example](examples/quickstart.mjs) from the checkout.

```sh
npm ci
npm run demo
```

The example writes a CSV file, reads its first 12 bytes and lists files under `reports/`.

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

## Choose a storage service

Memory, local files and HTTP use Node.js built-ins. For cloud storage, install the SDK for your provider and
configure an `Operator` with the appropriate root.

[Service setup](GUIDE.md#storage-services) · [Range reads](GUIDE.md#read-ranges-and-list-files) ·
[Streaming](GUIDE.md#streaming) · [Conditional writes](GUIDE.md#conditional-updates)
