import { createHash, randomUUID } from 'node:crypto';
import type { Backend, BlockingWriteSink, ReadRequest, WriteSink } from '../backend.js';
import { aborted, invalid, missing, OpenDALError, unsupported } from '../errors.js';
import {
  Capability,
  directory,
  Entry,
  Hints,
  Metadata,
  type CopyOptions,
  type DeleteOptions,
  type ListOptions,
  type ObjectHeaders,
  type RenameOptions,
  type RestoreOptions,
  type StatOptions,
  type WriteOptions,
} from '../model.js';
import { checkConditions, verifyObjectSize } from '../options.js';
import { compare, parent } from '../path.js';

interface RecordValue {
  data: Buffer;
  meta: Metadata;
  headers: ObjectHeaders;
}
function headers(o: ObjectHeaders): ObjectHeaders {
  const { contentType, contentDisposition, contentEncoding, contentLanguage, cacheControl, userMetadata } = o;
  return {
    contentType,
    contentDisposition,
    contentEncoding,
    contentLanguage,
    cacheControl,
    userMetadata: userMetadata && { ...userMetadata },
  };
}
function makeRecord(data: Buffer, o: WriteOptions, versioned: boolean): RecordValue {
  const requested = o.checksum;
  const algorithm =
    typeof requested === 'object' ? requested.algorithm : requested === 'any' ? 'sha256' : requested;
  if (algorithm && !['sha256', 'sha1', 'md5'].includes(algorithm))
    unsupported(`memory checksum ${algorithm}`);
  const md5 = createHash('md5').update(data).digest();
  const checksum = algorithm
    ? { algorithm, value: algorithm === 'md5' ? md5 : createHash(algorithm).update(data).digest() }
    : undefined;
  if (typeof requested === 'object' && !checksum?.value.equals(requested.value))
    throw new OpenDALError('ChecksumMismatch', 'content checksum differs');
  const fields = headers(o);
  const meta = new Metadata({
    ...fields,
    contentLength: BigInt(data.length),
    etag: '"' + md5.toString('hex') + '"',
    contentMd5: md5.toString('base64'),
    lastModified: new Date().toISOString(),
    checksum,
    version: versioned ? randomUUID() : undefined,
    current: versioned ? true : undefined,
  });
  return { data, meta, headers: fields };
}
function historical(value: RecordValue, current: boolean) {
  const { meta, headers } = value;
  if (!meta.version || meta.isCurrent() === current) return meta;
  return new Metadata({
    ...headers,
    contentLength: meta.contentLength ?? undefined,
    etag: meta.etag ?? undefined,
    contentMd5: meta.contentMd5 ?? undefined,
    checksum: meta.checksum ?? undefined,
    version: meta.version,
    current,
    deleted: meta.isDeleted(),
    lastModified: meta.lastModified ?? undefined,
  });
}
export class MemoryBackend implements Backend {
  readonly scheme = 'memory';
  readonly hints = new Hints(false, true);
  readonly capability: Capability;
  readonly #values = new Map<string, RecordValue[]>();
  readonly #dirs = new Set<string>();
  constructor(private readonly versioned = false) {
    const conditions = {
      statWithIfMatch: true,
      statWithIfNoneMatch: true,
      statWithIfModifiedSince: true,
      statWithIfUnmodifiedSince: true,
      readWithIfMatch: true,
      readWithIfNoneMatch: true,
      readWithIfModifiedSince: true,
      readWithIfUnmodifiedSince: true,
      writeWithIfMatch: true,
      writeWithIfNoneMatch: true,
      writeWithIfNotExists: true,
      deleteWithIfMatch: true,
      deleteWithIfNoneMatch: true,
      copyWithIfMatch: true,
      copyWithIfNoneMatch: true,
      copyWithIfNotExists: true,
      composeWithIfMatch: true,
      composeWithIfNoneMatch: true,
      composeWithIfNotExists: true,
      composeWithSourceIfMatch: true,
    };
    this.capability = new Capability({
      ...conditions,
      blocking: true,
      stat: true,
      read: true,
      readWithSuffix: true,
      write: true,
      writeCanAppend: true,
      writeCanEmpty: true,
      writeCanMulti: true,
      writeWithUserMetadata: true,
      writeWithChecksum: true,
      copy: true,
      copyWithUserMetadata: true,
      copyWithReplaceMetadata: true,
      rename: true,
      renameWithIfNotExists: true,
      compose: true,
      composeWithUserMetadata: true,
      createDir: true,
      delete: true,
      deleteWithRecursive: true,
      list: true,
      listWithStartAfter: true,
      listWithRecursive: true,
      listWithGlob: true,
      statWithVersion: versioned,
      readWithVersion: versioned,
      deleteWithVersion: versioned,
      copyWithSourceVersion: versioned,
      statWithIfVersionMatch: versioned,
      statWithIfVersionNotMatch: versioned,
      readWithIfVersionMatch: versioned,
      readWithIfVersionNotMatch: versioned,
      writeWithIfVersionMatch: versioned,
      writeWithIfVersionNotMatch: versioned,
      deleteWithIfVersionMatch: versioned,
      deleteWithIfVersionNotMatch: versioned,
      copyWithIfVersionMatch: versioned,
      copyWithIfVersionNotMatch: versioned,
      composeWithIfVersionMatch: versioned,
      composeWithIfVersionNotMatch: versioned,
      composeWithSourceVersion: versioned,
      restore: versioned,
      restoreWithVersion: versioned,
      restoreWithIfNotExists: versioned,
      listWithVersions: versioned,
      listWithDeleted: versioned,
    });
  }
  #get(path: string, version?: string) {
    const versions = this.#values.get(path);
    const result = version === undefined ? versions?.[0] : versions?.find((v) => v.meta.version === version);
    return result?.meta.isDeleted() ? undefined : result;
  }
  #put(path: string, record: RecordValue) {
    const history = this.#values.get(path);
    if (this.versioned && history) history.unshift(record);
    else this.#values.set(path, [record]);
    return record.meta;
  }
  #hasChild(prefix: string) {
    for (const d of this.#dirs) if (d !== prefix && d.startsWith(prefix)) return true;
    for (const p of this.#values.keys()) if (p.startsWith(prefix) && this.#get(p)) return true;
    return false;
  }
  statSync(path: string, o: StatOptions) {
    let meta: Metadata;
    if (!path || path.endsWith('/')) {
      if (path && !this.#dirs.has(path) && !this.#hasChild(path)) missing();
      meta = directory;
    } else {
      const record = this.#get(path, o.version) ?? missing();
      meta = historical(record, this.#get(path) === record);
    }
    checkConditions(meta, o);
    return meta;
  }
  async stat(path: string, o: StatOptions) {
    return this.statSync(path, o);
  }
  *readSync(path: string, o: ReadRequest) {
    const record = this.#get(path, o.version) ?? missing();
    checkConditions(record.meta, o);
    verifyObjectSize(o.range, record.data.length);
    const { offset, length } = o.range;
    const end = Math.min(record.data.length, length === undefined ? Infinity : offset + length);
    const size = o.chunk || 65536;
    for (let i = offset; i < end; i += size)
      yield Buffer.from(record.data.subarray(i, Math.min(i + size, end)));
  }
  async *read(path: string, o: ReadRequest) {
    yield* this.readSync(path, o);
  }
  writerSync(path: string, o: WriteOptions): BlockingWriteSink {
    const chunks: Buffer[] = [];
    return {
      write(chunk) {
        chunks.push(chunk);
      },
      close: () => {
        aborted(o.signal);
        const current = this.#get(path);
        checkConditions(current?.meta, o);
        if (o.append && current) chunks.unshift(current.data);
        const data = Buffer.concat(chunks);
        const options =
          o.append && current
            ? { ...current.headers, ...o, userMetadata: o.userMetadata ?? current.headers.userMetadata }
            : o;
        const record = makeRecord(data, options, this.versioned);
        chunks.length = 0;
        return this.#put(path, record);
      },
      abort() {
        chunks.length = 0;
      },
    };
  }
  async writer(path: string, o: WriteOptions): Promise<WriteSink> {
    const sink = this.writerSync(path, o);
    return {
      async write(chunk) {
        sink.write(chunk);
      },
      async close() {
        return sink.close();
      },
      async abort() {
        sink.abort();
      },
    };
  }
  createDirSync(path: string) {
    if (path) this.#dirs.add(path);
  }
  async createDir(path: string) {
    this.createDirSync(path);
  }
  deleteSync(path: string, o: DeleteOptions) {
    if (o.recursive) {
      if (
        o.version !== undefined ||
        o.ifMatch !== undefined ||
        o.ifNoneMatch !== undefined ||
        o.ifVersionMatch !== undefined ||
        o.ifVersionNotMatch !== undefined
      )
        invalid('recursive deletion requires an unconditional prefix');
      for (const k of this.#values.keys()) if (k.startsWith(path) && this.#get(k)) this.deleteSync(k, {});
      for (const k of this.#dirs) if (k.startsWith(path)) this.#dirs.delete(k);
      return;
    }
    if (!path || path.endsWith('/')) {
      if (this.#hasChild(path)) throw new OpenDALError('Unexpected', 'directory is not empty');
      this.#dirs.delete(path);
      return;
    }
    const old = this.#get(path, o.version);
    checkConditions(old?.meta, o);
    if (!this.versioned) {
      this.#values.delete(path);
      return;
    }
    if (o.version !== undefined) {
      const keep = this.#values.get(path)?.filter((v) => v.meta.version !== o.version);
      if (keep?.length) this.#values.set(path, keep);
      else this.#values.delete(path);
    } else if (old) {
      this.#put(path, {
        data: Buffer.alloc(0),
        headers: {},
        meta: new Metadata({
          version: randomUUID(),
          deleted: true,
          current: true,
          lastModified: new Date().toISOString(),
        }),
      });
    }
  }
  async delete(path: string, o: DeleteOptions) {
    this.deleteSync(path, o);
  }
  *listSync(prefix: string, o: ListOptions) {
    const base = parent(prefix);
    const keys = new Set<string>();
    const add = (path: string) => {
      if (!path.startsWith(prefix)) return;
      const slash = path.indexOf('/', base.length);
      if (!o.recursive && slash !== -1) keys.add(path.slice(0, slash + 1));
      else {
        if (o.glob)
          for (let i = slash; i !== -1; i = path.indexOf('/', i + 1)) keys.add(path.slice(0, i + 1));
        keys.add(path);
      }
    };
    for (const p of this.#dirs) add(p);
    for (const p of this.#values.keys()) if (o.versions || o.deleted || this.#get(p)) add(p);
    for (const p of [...keys].sort(compare)) {
      if (p.endsWith('/')) {
        yield new Entry(p, directory);
        continue;
      }
      const values = this.#values.get(p) ?? [];
      for (const [index, value] of values.entries()) {
        if (value.meta.isDeleted() ? o.deleted : o.versions || !index)
          yield new Entry(p, historical(value, index === 0));
      }
    }
  }
  async *list(prefix: string, o: ListOptions) {
    yield* this.listSync(prefix, o);
  }
  copySync(from: string, to: string, o: CopyOptions) {
    const src = this.#get(from, o.sourceVersion) ?? missing();
    checkConditions(this.#get(to)?.meta, o);
    const fields = o.replaceMetadata ? headers(o) : src.headers;
    this.#put(to, makeRecord(src.data, fields, this.versioned));
  }
  async copy(from: string, to: string, o: CopyOptions) {
    this.copySync(from, to, o);
  }
  renameSync(from: string, to: string, o: RenameOptions) {
    this.copySync(from, to, o);
    this.deleteSync(from, {});
  }
  async rename(from: string, to: string, o: RenameOptions) {
    this.renameSync(from, to, o);
  }
  restoreSync(path: string, o: RestoreOptions) {
    const old = o.version
      ? this.#get(path, o.version)
      : this.#values.get(path)?.find((v) => !v.meta.isDeleted());
    if (!old) missing();
    checkConditions(this.#get(path)?.meta, o);
    this.#put(path, makeRecord(old.data, old.headers, true));
  }
  async restore(path: string, o: RestoreOptions) {
    this.restoreSync(path, o);
  }
}
