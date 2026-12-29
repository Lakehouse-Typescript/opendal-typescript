import { once } from 'node:events';
import { parentPort } from 'node:worker_threads';
import { Operator } from 'opendal-typescript';

const channel = parentPort ?? process;
function send(message) {
  if (parentPort) parentPort.postMessage(message);
  else process.send(message);
}

if (parentPort || process.send) {
  const [{ root, name, label, sync }] = await once(channel, 'message');
  const op = new Operator('fs', { root });
  const writer = sync ? op.writerSync(name, { append: true }) : await op.writer(name, { append: true });
  await writer.write(label.repeat(65537));
  await writer.write('\n');
  const start = once(channel, 'message');
  send('ready');
  await start;
  try {
    await writer.close();
    send('committed');
  } catch (error) {
    if (!sync || error.kind !== 'Unexpected' || !error.temporary) throw error;
    send('busy');
  }
  if (parentPort) parentPort.close();
  else process.disconnect();
}
