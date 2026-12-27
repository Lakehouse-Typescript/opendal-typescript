import { Operator } from 'opendal-typescript';

const storage = Operator.fromUri('memory://');
await storage.write('reports/today.csv', 'region,total\nwest,42\n', { contentType: 'text/csv' });
const header = await storage.read('reports/today.csv', { size: 12n });
console.log(header.toString());

for await (const entry of await storage.lister('reports/', { glob: '*.csv' })) {
  console.log(entry.name(), entry.metadata().contentLength + ' bytes');
}
