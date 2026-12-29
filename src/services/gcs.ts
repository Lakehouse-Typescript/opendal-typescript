import { addAbortSignal, type Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { Bucket, FileMetadata, PreconditionOptions } from '@google-cloud/storage';
import type { ReadRequest } from '../backend.js';
import { aborted, invalid, OpenDALError, unsupported } from '../errors.js';
import {
  Capability,
  directory,
  Entry,
  EntryMode,
  Metadata,
  type CopyOptions,
  type DeleteOptions,
  type ListOptions,
  type PresignOperation,
  type PresignedRequest,
  type StatOptions,
  type WriteOptions,
} from '../model.js';
import { checkConditions } from '../options.js';
import { compare } from '../path.js';
import { CloudBackend } from './cloud.js';
import { endpointUrl } from './http.js';

export interface GcsConfig {
  bucket: string;
  root?: string;
  endpoint?: string;
  project_id?: string;
  skip_signature?: boolean | string;
  credential_path?: string;
  credential?: string;
}
function preconditions(o: DeleteOptions | WriteOptions): PreconditionOptions {
  return {
    ifGenerationMatch: 'ifNotExists' in o && o.ifNotExists ? 0 : o.ifVersionMatch,
    ifGenerationNotMatch: o.ifVersionNotMatch,
  };
}
function metadata(data: FileMetadata) {
  return new Metadata({
    mode: data.name?.endsWith('/') ? EntryMode.DIR : EntryMode.FILE,
    contentLength: data.size === undefined ? undefined : BigInt(data.size),
    contentType: data.contentType,
    contentEncoding: data.contentEncoding,
    cacheControl: data.cacheControl,
    contentDisposition: data.contentDisposition,
    contentLanguage: data.contentLanguage,
    userMetadata: data.metadata
      ? Object.fromEntries(Object.entries(data.metadata).map(([k, v]) => [k, String(v)]))
      : undefined,
    etag: data.etag,
    version: data.generation?.toString(),
    lastModified: data.updated,
    contentMd5: data.md5Hash,
    checksum: data.crc32c ? { algorithm: 'crc32c', value: Buffer.from(data.crc32c, 'base64') } : undefined,
  });
}
async function loadSdk() {
  try {
    return await import('@google-cloud/storage');
  } catch (cause) {
    throw new OpenDALError('ConfigInvalid', 'install @google-cloud/storage for Google Cloud Storage', {
      cause,
    });
  }
}
export class GcsBackend extends CloudBackend {
  readonly scheme = 'gcs';
  get snapshotRoot() {
    const { endpoint, bucket } = this.#config;
    return 'gcs:' + (endpoint ?? '') + '/' + bucket + '/' + this.root;
  }
  readonly #config: GcsConfig;
  readonly capability = new Capability({
    stat: true,
    read: true,
    write: true,
    writeCanMulti: true,
    writeCanAppend: true,
    writeCanEmpty: true,
    readWithIfMatch: true,
    readWithIfNoneMatch: true,
    readWithVersion: true,
    readWithIfVersionMatch: true,
    readWithIfVersionNotMatch: true,
    statWithIfMatch: true,
    statWithIfNoneMatch: true,
    statWithVersion: true,
    statWithIfVersionMatch: true,
    statWithIfVersionNotMatch: true,
    writeWithUserMetadata: true,
    writeWithIfNotExists: true,
    writeWithIfVersionMatch: true,
    writeWithIfVersionNotMatch: true,
    copy: true,
    copyWithIfNotExists: true,
    copyWithSourceVersion: true,
    copyWithIfVersionMatch: true,
    copyWithIfVersionNotMatch: true,
    compose: true,
    composeWithIfNotExists: true,
    composeWithIfVersionMatch: true,
    composeWithIfVersionNotMatch: true,
    composeWithSourceVersion: true,
    composeWithUserMetadata: true,
    composeWithSourceIfMatch: true,
    delete: true,
    deleteWithRecursive: true,
    deleteWithVersion: true,
    deleteWithIfVersionMatch: true,
    deleteWithIfVersionNotMatch: true,
    createDir: true,
    list: true,
    listWithRecursive: true,
    listWithStartAfter: true,
    listWithGlob: true,
    listWithVersions: true,
    presignRead: true,
    presignWrite: true,
    presignDelete: true,
  });
  #client?: Bucket;
  constructor(config: GcsConfig) {
    super(config.root);
    if (!config.bucket || /[\s/?#]/.test(config.bucket)) invalid('gcs requires a bucket');
    this.#config = { ...config, endpoint: config.endpoint ? endpointUrl(config.endpoint) : undefined };
  }
  async #bucket() {
    if (this.#client) return this.#client;
    const { Storage } = await loadSdk();
    const c = this.#config;
    let credentials;
    if (c.credential) {
      try {
        credentials = JSON.parse(
          c.credential.trim().startsWith('{')
            ? c.credential
            : Buffer.from(c.credential, 'base64').toString('utf8'),
        );
      } catch {
        invalid('expected a Google service account JSON document');
      }
    }
    const anonymous = c.skip_signature === true || c.skip_signature === 'true';
    let authClient;
    if (anonymous) {
      try {
        authClient = new (await import('google-auth-library')).PassThroughClient();
      } catch (cause) {
        throw new OpenDALError('ConfigInvalid', 'install google-auth-library for anonymous GCS', { cause });
      }
    }
    const storage = new Storage({
      authClient,
      apiEndpoint: c.endpoint,
      projectId: c.project_id,
      keyFilename: c.credential_path,
      credentials,
      useAuthWithCustomEndpoint: !!(credentials || c.credential_path),
      retryOptions: { autoRetry: false },
    });
    return (this.#client ??= storage.bucket(c.bucket));
  }
  async statObject(path: string, o: StatOptions) {
    const file = (await this.#bucket()).file(this.root + path, { generation: o.version });
    const [data] = await file.getMetadata();
    aborted(o.signal);
    const meta = metadata(data);
    checkConditions(meta, o);
    return meta;
  }
  async *read(path: string, o: ReadRequest) {
    let generation = o.version;
    if (
      o.ifMatch !== undefined ||
      o.ifNoneMatch !== undefined ||
      o.ifVersionMatch !== undefined ||
      o.ifVersionNotMatch !== undefined
    ) {
      const meta = await this.statObject(path, o);
      generation = meta.version ?? generation;
    }
    const file = (await this.#bucket()).file(this.root + path, { generation });
    const { offset, length } = o.range;
    const ranged = offset !== 0 || length !== undefined;
    const stream = file.createReadStream({
      start: ranged ? offset : undefined,
      end: length === undefined ? undefined : offset + length - 1,
      validation: ranged ? false : 'crc32c',
      decompress: false,
    });
    if (o.signal) addAbortSignal(o.signal, stream);
    try {
      for await (const chunk of stream) {
        aborted(o.signal);
        yield Buffer.from(chunk);
      }
    } finally {
      stream.destroy();
    }
  }
  async upload(path: string, source: Readable, o: WriteOptions) {
    const file = (await this.#bucket()).file(this.root + path);
    const size = Number(o.chunk ?? 8 * 1024 ** 2);
    if (size % (256 * 1024) !== 0) invalid('GCS chunk must be a multiple of 256 KiB');
    const target = file.createWriteStream({
      resumable: true,
      chunkSize: size,
      validation: 'crc32c',
      preconditionOpts: preconditions(o),
      metadata: {
        contentType: o.contentType ?? 'application/octet-stream',
        cacheControl: o.cacheControl,
        contentEncoding: o.contentEncoding,
        contentDisposition: o.contentDisposition,
        contentLanguage: o.contentLanguage,
        metadata: o.userMetadata,
      },
    });
    await pipeline(source, target, { signal: o.signal });
    return metadata(file.metadata);
  }
  async deleteObject(path: string, o: DeleteOptions) {
    const bucket = await this.#bucket();
    aborted(o.signal);
    await bucket
      .file(this.root + path, { generation: o.version })
      .delete({ ignoreNotFound: true, ...preconditions(o) });
  }
  override async copy(from: string, to: string, o: CopyOptions) {
    const bucket = await this.#bucket();
    aborted(o.signal);
    await bucket
      .file(this.root + from, { generation: o.sourceVersion })
      .copy(bucket.file(this.root + to), { preconditionOpts: preconditions(o) });
  }
  async *list(prefix: string, o: ListOptions) {
    const bucket = await this.#bucket();
    let pageToken: string | undefined;
    do {
      aborted(o.signal);
      const [files, next, raw] = await bucket.getFiles({
        autoPaginate: false,
        prefix: this.root + prefix,
        delimiter: o.recursive ? undefined : '/',
        versions: o.versions,
        maxResults: o.limit,
        startOffset: o.startAfter ? this.root + o.startAfter : undefined,
        pageToken,
      });
      const entries: Entry[] = [];
      const response = raw as { prefixes?: string[]; data?: { prefixes?: string[] } };
      for (const name of response.data?.prefixes ?? response.prefixes ?? []) {
        if (name.startsWith(this.root) && name !== this.root)
          entries.push(new Entry(name.slice(this.root.length), directory));
      }
      for (const file of files)
        if (file.name.startsWith(this.root) && file.name !== this.root)
          entries.push(new Entry(file.name.slice(this.root.length), metadata(file.metadata)));
      yield* entries.sort((a, b) => compare(a.path(), b.path()));
      if (next?.pageToken && next.pageToken === pageToken)
        throw new OpenDALError('Unexpected', 'GCS listing did not advance');
      pageToken = next?.pageToken;
    } while (pageToken);
  }
  async presign(
    op: PresignOperation,
    path: string,
    expires: number,
    o: StatOptions | WriteOptions | DeleteOptions,
  ): Promise<PresignedRequest> {
    if (op === 'stat') unsupported('GCS presignStat');
    if (expires > 604800) invalid('GCS signed URLs expire within seven days');
    if (
      Object.entries(o).some(([k, v]) => v !== undefined && !['signal', 'range', 'contentType'].includes(k))
    )
      unsupported('GCS signed request options');
    const file = (await this.#bucket()).file(this.root + path);
    const contentType = op === 'write' ? (o as WriteOptions).contentType : undefined;
    const [url] = await file.getSignedUrl({
      version: 'v4',
      action: op,
      expires: Date.now() + expires * 1000,
      contentType,
    });
    return {
      url,
      method: { read: 'GET', write: 'PUT', delete: 'DELETE' }[op],
      headers: contentType ? { 'content-type': contentType } : {},
    };
  }
}
