import { tmp, conflict, internalName, publish, publishSync } from './fs-commit.js';
import * as fs from 'node:fs';
import * as fsp from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import type { Backend, BlockingWriteSink, ReadRequest, WriteSink } from '../backend.js';
import { aborted, invalid, missing, OpenDALError } from '../errors.js';
import {
  Capability,
  Entry,
  EntryMode,
  Hints,
  Metadata,
  type CopyOptions,
  type DeleteOptions,
  type ListOptions,
  type RenameOptions,
  type StatOptions,
  type WriteOptions,
} from '../model.js';
import { checkConditions, verifyObjectSize } from '../options.js';
import { parent, compare } from '../path.js';

const readFlags = fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0);
function hasCode(e: unknown, code: string) {
  return (e as NodeJS.ErrnoException)?.code === code;
}
function fileInfo(stat: fs.Stats, path: string) {
  if (stat.isSymbolicLink())
    throw new OpenDALError('PermissionDenied', 'symbolic links are outside the filesystem service');
  const dir = stat.isDirectory();
  if (path.endsWith('/') && !dir) missing();
  if (!dir && !stat.isFile()) throw new OpenDALError('Unsupported', 'expected a regular file or directory');
  return new Metadata({
    mode: dir ? EntryMode.DIR : EntryMode.FILE,
    contentLength: dir ? 0n : BigInt(stat.size),
    lastModified: stat.mtime.toISOString(),
  });
}
function fileSize(stat: fs.Stats, path: string, o: ReadRequest) {
  const meta = fileInfo(stat, path);
  if (meta.isDirectory()) throw new OpenDALError('IsADirectory', 'read requires a file');
  checkConditions(meta, o);
  verifyObjectSize(o.range, stat.size);
  return Math.max(0, Math.min(stat.size - o.range.offset, o.range.length ?? Infinity));
}
function truncated(): never {
  throw new OpenDALError('Unexpected', 'file ended before the size observed at open', { temporary: true });
}
function step(path: string, part: string) {
  if (internalName.test(part) || /^[a-z]:/i.test(part)) invalid('reserved filesystem path');
  return join(path, part);
}
function checkLink(stat: fs.Stats) {
  if (stat.isSymbolicLink())
    throw new OpenDALError('PermissionDenied', 'symbolic links are outside the filesystem service');
}
function directoryName(name: string, dir: boolean) {
  return name + (dir ? '/' : '');
}
function visible(d: fs.Dirent) {
  return (d.isFile() || d.isDirectory()) && !internalName.test(d.name);
}
function entries(list: fs.Dirent[]) {
  return list
    .filter(visible)
    .sort((a, b) => compare(directoryName(a.name, a.isDirectory()), directoryName(b.name, b.isDirectory())));
}

export class FsBackend implements Backend {
  readonly scheme = 'fs';
  readonly hints = new Hints(true, false);
  readonly capability = new Capability({
    blocking: true,
    stat: true,
    statWithIfModifiedSince: true,
    statWithIfUnmodifiedSince: true,
    read: true,
    readWithIfModifiedSince: true,
    readWithIfUnmodifiedSince: true,
    readWithSuffix: true,
    write: true,
    writeCanAppend: true,
    writeCanMulti: true,
    writeCanEmpty: true,
    writeWithIfNotExists: true,
    delete: true,
    deleteWithRecursive: true,
    createDir: true,
    copy: true,
    copyWithIfNotExists: true,
    rename: true,
    renameWithIfNotExists: true,
    compose: true,
    composeWithIfNotExists: true,
    list: true,
    listWithGlob: true,
    listWithStartAfter: true,
    listWithRecursive: true,
  });
  readonly #root: string;
  constructor(root: string) {
    if (!root || root.includes('\0')) invalid('fs requires a root');
    try {
      fs.mkdirSync(resolve(root), { recursive: true });
      this.#root = fs.realpathSync(root);
    } catch (cause) {
      throw new OpenDALError('ConfigInvalid', 'cannot open filesystem root', { cause });
    }
  }
  async #resolve(path: string) {
    let target = this.#root;
    checkLink(await fsp.lstat(target));
    for (const part of path.split('/')) {
      if (!part) continue;
      target = step(target, part);
      try {
        checkLink(await fsp.lstat(target));
      } catch (e) {
        if (!hasCode(e, 'ENOENT')) throw e;
      }
    }
    return target;
  }
  #resolveSync(path: string) {
    let target = this.#root;
    checkLink(fs.lstatSync(target));
    for (const part of path.split('/')) {
      if (!part) continue;
      target = step(target, part);
      const st = fs.lstatSync(target, { throwIfNoEntry: false });
      if (st) checkLink(st);
    }
    return target;
  }
  async stat(path: string, o: StatOptions) {
    const meta = fileInfo(await fsp.lstat(await this.#resolve(path)), path);
    checkConditions(meta, o);
    return meta;
  }
  statSync(path: string, o: StatOptions) {
    const meta = fileInfo(fs.lstatSync(this.#resolveSync(path)), path);
    checkConditions(meta, o);
    return meta;
  }
  async createDir(path: string) {
    await fsp.mkdir(await this.#resolve(path), { recursive: true });
  }
  createDirSync(path: string) {
    fs.mkdirSync(this.#resolveSync(path), { recursive: true });
  }
  async *read(path: string, o: ReadRequest) {
    const file = await fsp.open(await this.#resolve(path), readFlags);
    let open = true;
    try {
      let left = fileSize(await file.stat(), path, o);
      let position = o.range.offset;
      while (left > 0) {
        aborted(o.signal);
        const buffer = Buffer.allocUnsafe(Math.min(left, o.chunk || 65536));
        const { bytesRead } = await file.read(buffer, 0, buffer.length, position);
        if (!bytesRead) truncated();
        position += bytesRead;
        left -= bytesRead;
        if (!left) {
          await file.close();
          open = false;
        }
        yield buffer.subarray(0, bytesRead);
      }
    } finally {
      if (open) await file.close();
    }
  }
  *readSync(path: string, o: ReadRequest) {
    const fd = fs.openSync(this.#resolveSync(path), readFlags);
    let open = true;
    try {
      let left = fileSize(fs.fstatSync(fd), path, o);
      let position = o.range.offset;
      while (left > 0) {
        aborted(o.signal);
        const buffer = Buffer.allocUnsafe(Math.min(left, o.chunk || 65536));
        const count = fs.readSync(fd, buffer, 0, buffer.length, position);
        if (!count) truncated();
        position += count;
        left -= count;
        if (!left) {
          fs.closeSync(fd);
          open = false;
        }
        yield buffer.subarray(0, count);
      }
    } finally {
      if (open) fs.closeSync(fd);
    }
  }
  async writer(path: string, o: WriteOptions): Promise<WriteSink> {
    const target = await this.#resolve(path);
    await fsp.mkdir(dirname(target), { recursive: true });
    const temp = tmp(target);
    let file: fsp.FileHandle | undefined = await fsp.open(temp, 'wx', 0o600);
    const recheck = () => this.#resolve(path);
    return {
      async write(chunk) {
        let offset = 0;
        while (offset < chunk.length) {
          aborted(o.signal);
          const { bytesWritten } = await file!.write(chunk, offset, chunk.length - offset);
          if (!bytesWritten) throw new OpenDALError('Unexpected', 'write made no progress');
          offset += bytesWritten;
        }
      },
      async close() {
        await file!.close();
        file = undefined;
        await recheck();
        return fileInfo(await publish(target, temp, o), path);
      },
      async abort() {
        try {
          await file?.close();
          file = undefined;
        } finally {
          await fsp.rm(temp, { force: true });
        }
      },
    };
  }
  writerSync(path: string, o: WriteOptions): BlockingWriteSink {
    const target = this.#resolveSync(path);
    fs.mkdirSync(dirname(target), { recursive: true });
    const temp = tmp(target);
    let fd: number | undefined = fs.openSync(temp, 'wx', 0o600);
    const recheck = () => this.#resolveSync(path);
    return {
      write(chunk) {
        fs.writeFileSync(fd!, chunk);
      },
      close() {
        fs.closeSync(fd!);
        fd = undefined;
        recheck();
        return fileInfo(publishSync(target, temp, o), path);
      },
      abort() {
        try {
          if (fd !== undefined) fs.closeSync(fd);
          fd = undefined;
        } finally {
          fs.rmSync(temp, { force: true });
        }
      },
    };
  }
  async delete(path: string, o: DeleteOptions) {
    const target = await this.#resolve(path);
    try {
      if (!path) {
        if (o.recursive)
          for (const item of await fsp.readdir(target)) {
            aborted(o.signal);
            await fsp.rm(join(target, item), { recursive: true, force: true });
          }
        return;
      }
      const info = await fsp.lstat(target);
      if (path.endsWith('/') && !info.isDirectory()) return;
      if (info.isDirectory() && !o.recursive) await fsp.rmdir(target);
      else await fsp.rm(target, { recursive: !!o.recursive, force: true });
    } catch (e) {
      if (!hasCode(e, 'ENOENT')) throw e;
    }
  }
  deleteSync(path: string, o: DeleteOptions) {
    const target = this.#resolveSync(path);
    try {
      if (!path) {
        if (o.recursive)
          for (const item of fs.readdirSync(target))
            fs.rmSync(join(target, item), { recursive: true, force: true });
        return;
      }
      const info = fs.lstatSync(target);
      if (path.endsWith('/') && !info.isDirectory()) return;
      if (info.isDirectory() && !o.recursive) fs.rmdirSync(target);
      else fs.rmSync(target, { recursive: !!o.recursive, force: true });
    } catch (e) {
      if (!hasCode(e, 'ENOENT')) throw e;
    }
  }
  async *list(prefix: string, o: ListOptions): AsyncGenerator<Entry> {
    const base = parent(prefix);
    const dir = await this.#resolve(base);
    let names: fs.Dirent[];
    try {
      names = entries(await fsp.readdir(dir, { withFileTypes: true }));
    } catch (e) {
      if (hasCode(e, 'ENOENT') || hasCode(e, 'ENOTDIR')) return;
      throw e;
    }
    if (prefix === base) yield new Entry(base, await this.stat(base, {}));
    for (const d of names) {
      aborted(o.signal);
      const path = base + directoryName(d.name, d.isDirectory());
      if (!path.startsWith(prefix)) continue;
      if (d.isDirectory() && o.recursive) yield* this.list(path, o);
      else {
        try {
          yield new Entry(path, fileInfo(await fsp.lstat(join(dir, d.name)), path));
        } catch (e) {
          if (!hasCode(e, 'ENOENT')) throw e;
        }
      }
    }
  }
  *listSync(prefix: string, o: ListOptions): Generator<Entry> {
    const base = parent(prefix);
    const dir = this.#resolveSync(base);
    let names: fs.Dirent[];
    try {
      names = entries(fs.readdirSync(dir, { withFileTypes: true }));
    } catch (e) {
      if (hasCode(e, 'ENOENT') || hasCode(e, 'ENOTDIR')) return;
      throw e;
    }
    if (prefix === base) yield new Entry(base, this.statSync(base, {}));
    for (const d of names) {
      aborted(o.signal);
      const path = base + directoryName(d.name, d.isDirectory());
      if (!path.startsWith(prefix)) continue;
      if (d.isDirectory() && o.recursive) yield* this.listSync(path, o);
      else {
        const info = fs.lstatSync(join(dir, d.name), { throwIfNoEntry: false });
        if (info) yield new Entry(path, fileInfo(info, path));
      }
    }
  }
  async copy(from: string, to: string, o: CopyOptions) {
    const [source, target] = await Promise.all([this.#resolve(from), this.#resolve(to)]);
    await fsp.mkdir(dirname(target), { recursive: true });
    const temp = tmp(target);
    await fsp.copyFile(source, temp, fs.constants.COPYFILE_EXCL | fs.constants.COPYFILE_FICLONE);
    try {
      aborted(o.signal);
      if (o.ifNotExists) await fsp.link(temp, target);
      else await fsp.rename(temp, target);
    } catch (e) {
      conflict(e);
    } finally {
      await fsp.rm(temp, { force: true });
    }
  }
  copySync(from: string, to: string, o: CopyOptions) {
    const source = this.#resolveSync(from),
      target = this.#resolveSync(to);
    fs.mkdirSync(dirname(target), { recursive: true });
    const temp = tmp(target);
    fs.copyFileSync(source, temp, fs.constants.COPYFILE_EXCL | fs.constants.COPYFILE_FICLONE);
    try {
      if (o.ifNotExists) fs.linkSync(temp, target);
      else fs.renameSync(temp, target);
    } catch (e) {
      conflict(e);
    } finally {
      fs.rmSync(temp, { force: true });
    }
  }
  async rename(from: string, to: string, o: RenameOptions) {
    const [source, target] = await Promise.all([this.#resolve(from), this.#resolve(to)]);
    if (!(await fsp.lstat(source)).isFile()) throw new OpenDALError('IsADirectory', 'rename requires a file');
    await fsp.mkdir(dirname(target), { recursive: true });
    if (o.ifNotExists) {
      try {
        await fsp.link(source, target);
      } catch (e) {
        conflict(e);
      }
      await fsp.unlink(source);
    } else await fsp.rename(source, target);
  }
  renameSync(from: string, to: string, o: RenameOptions) {
    const source = this.#resolveSync(from),
      target = this.#resolveSync(to);
    if (!fs.lstatSync(source).isFile()) throw new OpenDALError('IsADirectory', 'rename requires a file');
    fs.mkdirSync(dirname(target), { recursive: true });
    if (o.ifNotExists) {
      try {
        fs.linkSync(source, target);
      } catch (e) {
        conflict(e);
      }
      fs.unlinkSync(source);
    } else fs.renameSync(source, target);
  }
}
