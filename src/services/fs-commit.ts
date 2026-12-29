import { createHash, randomUUID } from 'node:crypto';
import * as fs from 'node:fs';
import * as fsp from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { aborted, condition, OpenDALError } from '../errors.js';
import type { WriteOptions } from '../model.js';

const cloneFlags = fs.constants.COPYFILE_EXCL | fs.constants.COPYFILE_FICLONE;
export const internalName = /^\.opendal-(?:[0-9a-f-]{36}\.tmp|[0-9a-f]{32}\.lock)$/i;
export function tmp(target: string) {
  return join(dirname(target), '.opendal-' + randomUUID() + '.tmp');
}

// Use the destination directory itself for coordination, even when different
// operators reach it through different roots. Keep the name short for long keys.
export function commitLock(target: string) {
  const name = basename(target).normalize('NFC').toLowerCase();
  const id = createHash('sha256').update(name).digest('hex').slice(0, 32);
  return join(dirname(target), '.opendal-' + id + '.lock');
}

function busy(lock: string) {
  return new OpenDALError('Unexpected', 'filesystem commit lock is busy: ' + basename(lock), {
    temporary: true,
  });
}

async function acquire(lock: string, signal?: AbortSignal) {
  const deadline = performance.now() + 10_000;
  let pause = 2;
  for (;;) {
    aborted(signal);
    try {
      await fsp.mkdir(lock, { mode: 0o700 });
      return;
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== 'EEXIST') throw e;
      // A slow writer can still publish. Leave its lock intact on timeout.
      if (performance.now() >= deadline) throw busy(lock);
      await delay(1 + Math.random() * pause, undefined, { signal });
      pause = Math.min(50, pause * 2);
    }
  }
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
// Hold the lock from inspection through publication. Each append must copy
// the previous committed contents, including changes from other processes.
export async function publish(target: string, temp: string, o: WriteOptions) {
  const lock = commitLock(target);
  await acquire(lock, o.signal);
  try {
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
    await fsp.rmdir(lock);
  }
}
export function publishSync(target: string, temp: string, o: WriteOptions) {
  aborted(o.signal);
  const lock = commitLock(target);
  try {
    fs.mkdirSync(lock, { mode: 0o700 });
  } catch (e) {
    // Waiting here could block an asynchronous owner on this event loop.
    if ((e as NodeJS.ErrnoException).code === 'EEXIST') throw busy(lock);
    throw e;
  }
  try {
    return commitSync(target, temp, o);
  } finally {
    fs.rmdirSync(lock);
  }
}
function commitSync(target: string, temp: string, o: WriteOptions) {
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
