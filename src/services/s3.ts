import { appendWriter } from './cloud.js';
import type {
  HeadObjectOutput,
  S3Client,
  CommonPrefix,
  ObjectVersion,
  DeleteMarkerEntry,
} from '@aws-sdk/client-s3';
import type { Backend, ReadRequest, WriteSink } from '../backend.js';
import { aborted, invalid, missing, OpenDALError, storageError, unsupported } from '../errors.js';
import {
  Capability,
  directory,
  Entry,
  EntryMode,
  Hints,
  Metadata,
  type CopyOptions,
  type DeleteOptions,
  type ListOptions,
  type OperationOptions,
  type PresignOperation,
  type PresignedRequest,
  type ReadOptions,
  type RestoreOptions,
  type StatOptions,
  type WriteOptions,
} from '../model.js';
import { compare, encodePath } from '../path.js';
import { checkResponseEtag, range } from '../options.js';
import { endpointUrl, rangeHeader, rangeLength } from './http.js';
import { minPart, objectHeaders, putOptions, s3Writer } from './s3-upload.js';

import type { S3Config } from '../s3-config.js';

function readOptions(o: ReadOptions) {
  return {
    VersionId: o.version,
    IfMatch: o.ifMatch,
    IfNoneMatch: o.ifNoneMatch,
    IfModifiedSince: o.ifModifiedSince ? new Date(o.ifModifiedSince) : undefined,
    IfUnmodifiedSince: o.ifUnmodifiedSince ? new Date(o.ifUnmodifiedSince) : undefined,
    ResponseContentType: o.overrideContentType ?? o.contentType,
    ResponseCacheControl: o.overrideCacheControl ?? o.cacheControl,
    ResponseContentDisposition: o.overrideContentDisposition ?? o.contentDisposition,
  };
}
function checkVersion(requested?: string, received?: string) {
  // Unversioned S3 objects can omit the literal null version header.
  if (requested !== undefined && requested !== received && !(requested === 'null' && received === undefined))
    throw new OpenDALError('ConditionNotMatch', 'S3 returned a different object version');
}
function statMeta(res: HeadObjectOutput) {
  const sums = [
    ['sha256', res.ChecksumSHA256],
    ['sha1', res.ChecksumSHA1],
    ['crc32c', res.ChecksumCRC32C],
    ['crc64nvme', res.ChecksumCRC64NVME],
  ] as const;
  const sum = sums.find(([, v]) => !!v);
  return new Metadata({
    contentLength: res.ContentLength === undefined ? undefined : BigInt(res.ContentLength),
    contentType: res.ContentType,
    lastModified: res.LastModified?.toISOString(),
    etag: res.ETag,
    version: res.VersionId,
    userMetadata: res.Metadata,
    contentEncoding: res.ContentEncoding,
    contentLanguage: res.ContentLanguage,
    contentDisposition: res.ContentDisposition,
    cacheControl: res.CacheControl,
    checksum: sum && sum[1] ? { algorithm: sum[0], value: Buffer.from(sum[1], 'base64') } : undefined,
  });
}
async function loadSdk() {
  try {
    return await import('@aws-sdk/client-s3');
  } catch (cause) {
    throw new OpenDALError('ConfigInvalid', 'install @aws-sdk/client-s3 for S3', { cause });
  }
}
async function presigner() {
  try {
    return await import('@aws-sdk/s3-request-presigner');
  } catch (cause) {
    throw new OpenDALError('ConfigInvalid', 'install @aws-sdk/s3-request-presigner for signed URLs', {
      cause,
    });
  }
}
/** Operations shared by AWS SDK v3 clients, including clients owned by another package. */
export type S3ClientLike = Pick<S3Client, 'send' | 'config' | 'middlewareStack'>;

export class S3Backend implements Backend {
  readonly scheme = 's3';
  readonly hints = new Hints(true, true, true);
  readonly capability = new Capability({
    read: true,
    stat: true,
    write: true,
    writeCanEmpty: true,
    writeCanMulti: true,
    writeCanAppend: true,
    writeWithIfNotExists: true,
    writeWithIfMatch: true,
    writeWithIfNoneMatch: true,
    writeWithUserMetadata: true,
    writeWithExpires: true,
    writeWithChecksum: true,
    writeMultiMinSize: BigInt(minPart),
    writeMultiMaxSize: 5n * 1024n ** 3n,
    writeTotalMaxSize: 50000n * 1024n ** 3n,
    readWithSuffix: true,
    readWithIfMatch: true,
    readWithIfNoneMatch: true,
    readWithIfModifiedSince: true,
    readWithIfUnmodifiedSince: true,
    readWithVersion: true,
    statWithIfMatch: true,
    statWithIfNoneMatch: true,
    statWithIfModifiedSince: true,
    statWithIfUnmodifiedSince: true,
    statWithVersion: true,
    copy: true,
    copyWithSourceVersion: true,
    copyWithIfMatch: true,
    copyWithIfNoneMatch: true,
    copyWithIfNotExists: true,
    copyWithReplaceMetadata: true,
    copyWithUserMetadata: true,
    compose: true,
    composeWithIfNotExists: true,
    composeWithIfMatch: true,
    composeWithIfNoneMatch: true,
    composeWithSourceIfMatch: true,
    composeWithSourceVersion: true,
    composeWithUserMetadata: true,
    restore: true,
    restoreWithVersion: true,
    restoreWithIfNotExists: true,
    delete: true,
    deleteWithRecursive: true,
    deleteWithIfMatch: true,
    deleteWithVersion: true,
    deleteMaxSize: 1000n,
    list: true,
    listWithRecursive: true,
    listWithGlob: true,
    listWithStartAfter: true,
    listWithVersions: true,
    listWithDeleted: true,
    createDir: true,
    presignStat: true,
    presignRead: true,
    presignWrite: true,
    presignDelete: true,
  });
  readonly #config: S3Config;
  readonly #root: string;
  #client?: S3Client;
  readonly #borrowed?: S3ClientLike;
  constructor(config: S3Config, client?: S3ClientLike) {
    this.#borrowed = client;
    if (!config.bucket || /[\s/?#]/.test(config.bucket)) invalid('S3 requires a bucket name');
    if (!!config.access_key_id !== !!config.secret_access_key) invalid('set both S3 credential fields');
    this.#root = config.root ? config.root.replace(/\/+$/, '') + '/' : '';
    this.#config = { ...config, endpoint: config.endpoint ? endpointUrl(config.endpoint) : undefined };
  }
  get snapshotRoot() {
    return 's3://' + this.#config.bucket + '/' + this.#root;
  }
  async #connection() {
    const sdk = await loadSdk();
    if (this.#borrowed) return { client: this.#borrowed, sdk };
    const c = this.#config;
    const virtual = c.enable_virtual_host_style === true || c.enable_virtual_host_style === 'true';
    this.#client ??= new sdk.S3Client({
      region: c.region ?? process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? 'us-east-1',
      endpoint: c.endpoint,
      forcePathStyle: c.forcePathStyle ?? (!virtual && !!c.endpoint),
      credentials:
        c.credentials ??
        (c.access_key_id
          ? {
              accessKeyId: c.access_key_id,
              secretAccessKey: c.secret_access_key!,
              sessionToken: c.session_token,
            }
          : undefined),
      requestChecksumCalculation: 'WHEN_REQUIRED',
      responseChecksumValidation: 'WHEN_REQUIRED',
      maxAttempts: 1,
    });
    return { client: this.#client, sdk };
  }
  close() {
    this.#client?.destroy();
    this.#client = undefined;
  }
  #address(path: string) {
    return { Bucket: this.#config.bucket, Key: this.#root + path };
  }
  async check(o: OperationOptions) {
    const { client, sdk } = await this.#connection();
    await client.send(
      new sdk.ListObjectsV2Command({ Bucket: this.#config.bucket, Prefix: this.#root, MaxKeys: 1 }),
      { abortSignal: o.signal },
    );
  }
  async stat(path: string, o: StatOptions) {
    if (!path) return directory;
    const { client, sdk } = await this.#connection();
    if (path.endsWith('/')) {
      const res = await client.send(
        new sdk.ListObjectsV2Command({ Bucket: this.#config.bucket, Prefix: this.#root + path, MaxKeys: 1 }),
        { abortSignal: o.signal },
      );
      return res.Contents?.length ? directory : missing();
    }
    const res = await client.send(
      new sdk.HeadObjectCommand({
        ...this.#address(path),
        ...readOptions(o),
        ChecksumMode: o.checksum ? 'ENABLED' : undefined,
      }),
      { abortSignal: o.signal },
    );
    checkVersion(o.version, res.VersionId);
    checkResponseEtag(o, res.ETag);
    return statMeta(res);
  }
  async *read(path: string, o: ReadRequest) {
    const { client, sdk } = await this.#connection();
    const selected = rangeHeader(o.range);
    const result = await client.send(
      new sdk.GetObjectCommand({ ...this.#address(path), ...readOptions(o), Range: selected }),
      { abortSignal: o.signal },
    );
    const body = result.Body as import('node:stream').Readable | undefined;
    if (!body) throw new OpenDALError('Unexpected', 'S3 returned an empty response body');
    try {
      checkVersion(o.version, result.VersionId);
      checkResponseEtag(o, result.ETag);
      if (!selected && (result.ContentRange !== undefined || result.$metadata.httpStatusCode === 206))
        throw new OpenDALError('Unexpected', 'unexpected partial S3 response');
      const expected = selected ? rangeLength(result.ContentRange, o.range) : undefined;
      let total = 0;
      for await (const value of body) {
        aborted(o.signal);
        const chunk = Buffer.isBuffer(value) ? value : Buffer.from(value);
        total += chunk.length;
        if (expected !== undefined && total > expected)
          throw new OpenDALError('Unexpected', 'S3 exceeded the requested range');
        yield chunk;
      }
      if (
        (result.ContentLength !== undefined && total !== result.ContentLength) ||
        (expected !== undefined && total !== expected)
      )
        throw new OpenDALError('Unexpected', 'truncated S3 response', { temporary: true });
    } finally {
      body.destroy();
    }
  }
  async writer(path: string, o: WriteOptions): Promise<WriteSink> {
    if (o.append) return appendWriter(this, path, o);
    const { client, sdk } = await this.#connection();
    return s3Writer(sdk, client, this.#address(path), o);
  }
  async createDir(path: string, o: OperationOptions) {
    if (!path) return;
    const { client, sdk } = await this.#connection();
    await client.send(new sdk.PutObjectCommand({ ...this.#address(path), Body: Buffer.alloc(0) }), {
      abortSignal: o.signal,
    });
  }
  async copy(from: string, to: string, o: CopyOptions) {
    const { client, sdk } = await this.#connection();
    const source =
      encodePath(this.#config.bucket + '/' + this.#root + from) +
      (o.sourceVersion !== undefined ? '?versionId=' + encodeURIComponent(o.sourceVersion) : '');
    await client.send(
      new sdk.CopyObjectCommand({
        ...this.#address(to),
        CopySource: source,
        IfMatch: o.ifMatch,
        IfNoneMatch: o.ifNotExists ? '*' : o.ifNoneMatch,
        ...(o.replaceMetadata ? { MetadataDirective: 'REPLACE' as const, ...objectHeaders(o) } : {}),
      }),
      { abortSignal: o.signal },
    );
  }
  async restore(path: string, o: RestoreOptions) {
    let version = o.version;
    if (!version) {
      for await (const entry of this.list(path, { versions: true, recursive: true, signal: o.signal })) {
        if (entry.path() === path) {
          version = entry.metadata().version ?? undefined;
          break;
        }
      }
    }
    if (!version) missing();
    await this.copy(path, path, { sourceVersion: version, ifNotExists: o.ifNotExists, signal: o.signal });
  }
  async delete(path: string, o: DeleteOptions) {
    const { client, sdk } = await this.#connection();
    if (o.recursive) {
      let objects: { Key: string }[] = [];
      const flush = async () => {
        if (!objects.length) return;
        const result = await client.send(
          new sdk.DeleteObjectsCommand({
            Bucket: this.#config.bucket,
            Delete: { Objects: objects, Quiet: true },
          }),
          { abortSignal: o.signal },
        );
        if (result.Errors?.length)
          throw storageError(
            Object.assign(new Error('S3 failed to delete ' + result.Errors[0]!.Key), {
              code: result.Errors[0]!.Code,
            }),
          );
        objects = [];
      };
      for await (const entry of this.list(path, { recursive: true, signal: o.signal })) {
        objects.push({ Key: this.#root + entry.path() });
        if (objects.length === 1000) await flush();
      }
      await flush();
    } else if (path) {
      await client.send(
        new sdk.DeleteObjectCommand({ ...this.#address(path), VersionId: o.version, IfMatch: o.ifMatch }),
        { abortSignal: o.signal },
      );
    }
  }
  async *list(prefix: string, o: ListOptions) {
    const { client, sdk } = await this.#connection();
    const params = {
      Bucket: this.#config.bucket,
      Prefix: this.#root + prefix,
      Delimiter: o.recursive ? undefined : '/',
      MaxKeys: Math.min(1000, o.limit ?? 1000),
    };
    const versioned = o.versions || o.deleted;
    let token: string | undefined, marker: string | undefined, versionMarker: string | undefined;
    for (;;) {
      aborted(o.signal);
      let prefixes: CommonPrefix[] | undefined,
        files: Omit<ObjectVersion, 'StorageClass'>[] | undefined,
        deleted: DeleteMarkerEntry[] | undefined;
      let more: boolean | undefined;
      if (versioned) {
        const result = await client.send(
          new sdk.ListObjectVersionsCommand({ ...params, KeyMarker: marker, VersionIdMarker: versionMarker }),
          { abortSignal: o.signal },
        );
        prefixes = result.CommonPrefixes;
        files = result.Versions;
        deleted = result.DeleteMarkers;
        more = result.IsTruncated;
        if (
          more &&
          (!result.NextKeyMarker ||
            (marker === result.NextKeyMarker && versionMarker === result.NextVersionIdMarker))
        )
          throw new OpenDALError('Unexpected', 'S3 version listing did not advance');
        marker = result.NextKeyMarker;
        versionMarker = result.NextVersionIdMarker;
      } else {
        const result = await client.send(
          new sdk.ListObjectsV2Command({
            ...params,
            ContinuationToken: token,
            StartAfter: !token && o.startAfter ? this.#root + o.startAfter : undefined,
          }),
          { abortSignal: o.signal },
        );
        prefixes = result.CommonPrefixes;
        files = result.Contents;
        more = result.IsTruncated;
        if (more && (!result.NextContinuationToken || token === result.NextContinuationToken))
          throw new OpenDALError('Unexpected', 'S3 listing did not advance');
        token = result.NextContinuationToken;
      }
      const page: Entry[] = [];
      const relative = (key: string | undefined) =>
        key?.startsWith(params.Prefix) ? key.slice(this.#root.length) : undefined;
      for (const p of prefixes ?? []) {
        const path = relative(p.Prefix);
        if (path) page.push(new Entry(path, directory));
      }
      for (const f of files ?? []) {
        const path = relative(f.Key);
        if (!path || (versioned && !o.versions && !f.IsLatest)) continue;
        page.push(
          new Entry(
            path,
            new Metadata({
              mode: path.endsWith('/') ? EntryMode.DIR : EntryMode.FILE,
              etag: f.ETag,
              current: f.IsLatest,
              version: f.VersionId,
              contentLength: BigInt(f.Size ?? 0),
              lastModified: f.LastModified?.toISOString(),
            }),
          ),
        );
      }
      if (o.deleted)
        for (const marker of deleted ?? []) {
          const path = relative(marker.Key);
          if (path)
            page.push(
              new Entry(
                path,
                new Metadata({
                  deleted: true,
                  version: marker.VersionId,
                  current: marker.IsLatest,
                  lastModified: marker.LastModified?.toISOString(),
                }),
              ),
            );
        }
      yield* page.sort((a, b) => compare(a.path(), b.path()));
      if (!more) break;
    }
  }
  async presign(
    op: PresignOperation,
    path: string,
    expires: number,
    o: ReadOptions | WriteOptions | StatOptions | DeleteOptions,
  ): Promise<PresignedRequest> {
    const { client: connection, sdk } = await this.#connection();
    // The SDK signer types its client with private fields, but reads only config and middleware.
    const client = connection as S3Client;
    const { getSignedUrl } = await presigner();
    if (expires > 604800) invalid('S3 signed URLs expire within seven days');
    const address = this.#address(path);
    const opts = { expiresIn: expires };
    const headers: Record<string, string> = {};
    let url: string;
    switch (op) {
      case 'read': {
        const selected = rangeHeader(range(o as ReadOptions));
        if (selected) headers.range = selected;
        url = await getSignedUrl(
          client,
          new sdk.GetObjectCommand({ ...address, ...readOptions(o as ReadOptions), Range: selected }),
          opts,
        );
        break;
      }
      case 'stat':
        url = await getSignedUrl(
          client,
          new sdk.HeadObjectCommand({ ...address, ...readOptions(o as ReadOptions) }),
          opts,
        );
        break;
      case 'write': {
        const write = o as WriteOptions;
        if (write.append) unsupported('presigned append');
        const args = putOptions(write);
        const fields = {
          'content-type': args.ContentType,
          'cache-control': args.CacheControl,
          'content-disposition': args.ContentDisposition,
          'content-encoding': args.ContentEncoding,
          'content-language': args.ContentLanguage,
          'content-md5': args.ContentMD5,
          'if-match': args.IfMatch,
          'if-none-match': args.IfNoneMatch,
          expires: args.Expires?.toUTCString(),
        };
        for (const [key, value] of Object.entries(fields)) if (value !== undefined) headers[key] = value;
        url = await getSignedUrl(client, new sdk.PutObjectCommand({ ...address, ...args }), opts);
        break;
      }
      case 'delete':
        url = await getSignedUrl(
          client,
          new sdk.DeleteObjectCommand({
            ...address,
            VersionId: (o as DeleteOptions).version,
            IfMatch: o.ifMatch,
          }),
          opts,
        );
        break;
    }
    if (o.ifMatch) headers['if-match'] = o.ifMatch;
    if (o.ifNoneMatch) headers['if-none-match'] = o.ifNoneMatch;
    if ('ifModifiedSince' in o && o.ifModifiedSince)
      headers['if-modified-since'] = new Date(o.ifModifiedSince).toUTCString();
    if ('ifUnmodifiedSince' in o && o.ifUnmodifiedSince)
      headers['if-unmodified-since'] = new Date(o.ifUnmodifiedSince).toUTCString();
    return { url, method: { read: 'GET', write: 'PUT', stat: 'HEAD', delete: 'DELETE' }[op], headers };
  }
}
