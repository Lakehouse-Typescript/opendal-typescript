import { randomUUID } from 'node:crypto';
import * as fs from 'node:fs';
import * as fsp from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { aborted, condition, OpenDALError } from '../errors.js';
import type { WriteOptions } from '../model.js';

const cloneFlags = fs.constants.COPYFILE_EXCL | fs.constants.COPYFILE_FICLONE;
export function tmp(target: string) {
  return join(dirname(target), '.opendal-' + randomUUID() + '.tmp');
}
export function conflict(e: unknown): never {
  if ((e as NodeJS.ErrnoException)?.code === 'EEXIST') condition('the target already exists');
  throw e;
}
function validateTarget(stat: fs.Stats | undefined) {
  if (stat?.isSymbolicLink()) throw new OpenDALError('PermissionDenied', 'symbolic link at write target');
  if (stat?.isDirectory()) throw new OpenDALError('IsADirectory', 'write requires a file');
  if (stat && !stat.isFile()) throw new OpenDALError('Unsupported', 'write requires a regular file');
}
async function inspect(target: string) {
  try {
    return await fsp.lstat(target);
  } catch (e) {
    if ((e as NodeJS.ErrnoException)?.code !== 'ENOENT') throw e;
    return undefined;
  }
}
// Only commits share this queue. Writers can fill their staging files concurrently.
const commits = new Map<string, Promise<void>>();
export async function publish(target: string, temp: string, o: WriteOptions) {
  const previous = commits.get(target);
  let done!: () => void;
  const turn = new Promise<void>((resolve) => {
    done = resolve;
  });
  commits.set(target, turn);
  try {
    await previous;
    aborted(o.signal);
    if (o.ifNotExists) {
      const meta = await fsp.stat(temp);
      aborted(o.signal);
      try {
        await fsp.link(temp, target);
      } catch (e) {
        conflict(e);
      }
      await fsp.unlink(temp);
      return meta;
    }
    const current = await inspect(target);
    validateTarget(current);
    if (o.append && current) {
      const combined = tmp(target);
      await fsp.copyFile(target, combined, cloneFlags);
      try {
        await pipeline(fs.createReadStream(temp), fs.createWriteStream(combined, { flags: 'a' }), {
          signal: o.signal,
        });
        const meta = await fsp.stat(combined);
        aborted(o.signal);
        await fsp.rename(combined, target);
        await fsp.unlink(temp);
        return meta;
      } finally {
        await fsp.rm(combined, { force: true });
      }
    }
    if (current) await fsp.chmod(temp, current.mode & 0o777);
    const meta = await fsp.stat(temp);
    aborted(o.signal);
    await fsp.rename(temp, target);
    return meta;
  } finally {
    done();
    if (commits.get(target) === turn) commits.delete(target);
  }
}
export function publishSync(target: string, temp: string, o: WriteOptions) {
  aborted(o.signal);
  // Blocking here would prevent the asynchronous commit from releasing its turn.
  if (commits.has(target))
    throw new OpenDALError('Unexpected', 'another write is committing this path', { temporary: true });
  if (o.ifNotExists) {
    const meta = fs.statSync(temp);
    try {
      fs.linkSync(temp, target);
    } catch (e) {
      conflict(e);
    }
    fs.unlinkSync(temp);
    return meta;
  }
  const current = fs.lstatSync(target, { throwIfNoEntry: false });
  validateTarget(current);
  if (o.append && current) {
    const combined = tmp(target);
    fs.copyFileSync(target, combined, cloneFlags);
    try {
      const source = fs.openSync(temp, 'r');
      try {
        const dest = fs.openSync(combined, 'a');
        try {
          const buf = Buffer.allocUnsafe(65536);
          for (;;) {
            const count = fs.readSync(source, buf);
            if (!count) break;
            fs.writeFileSync(dest, buf.subarray(0, count));
          }
        } finally {
          fs.closeSync(dest);
        }
      } finally {
        fs.closeSync(source);
      }
      const meta = fs.statSync(combined);
      fs.renameSync(combined, target);
      fs.unlinkSync(temp);
      return meta;
    } finally {
      fs.rmSync(combined, { force: true });
    }
  }
  if (current) fs.chmodSync(temp, current.mode & 0o777);
  const meta = fs.statSync(temp);
  fs.renameSync(temp, target);
  return meta;
}
