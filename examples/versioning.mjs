import { Operator } from 'opendal-typescript';

const storage = Operator.fromUri('memory://?versioning=true');
const original = await storage.write('manifest', 'version one', { ifNotExists: true });
await storage.write('manifest', 'version two', { ifNotChanged: original });
console.log(await storage.readText('manifest'));
await storage.restore('manifest', { version: original.version });
console.log(await storage.readText('manifest'));
