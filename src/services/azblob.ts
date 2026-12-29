import type { Readable } from 'node:stream';
import type { ContainerClient, BlobHTTPHeaders, BlobRequestConditions } from '@azure/storage-blob';
import type { ReadRequest } from '../backend.js';
import { aborted, invalid, OpenDALError, unsupported } from '../errors.js';
import {
  Capability,
  directory,
  Entry,
  EntryMode,
  Metadata,
  type DeleteOptions,
  type ListOptions,
  type PresignedRequest,
  type PresignOperation,
  type StatOptions,
  type WriteOptions,
} from '../model.js';
import { checkResponseEtag, integer } from '../options.js';
import { compare } from '../path.js';
import { CloudBackend, type UploadSource } from './cloud.js';
import { endpointUrl, rangeLength } from './http.js';

export interface AzblobConfig {
  container: string;
  root?: string;
  endpoint?: string;
  account_name?: string;
  account_key?: string;
  sas_token?: string;
}
function contentLength(value?: number) {
  if (value === undefined || !Number.isSafeInteger(value) || value < 0)
    throw new OpenDALError('Unexpected', 'invalid Azure Content-Length');
  return value;
}
function conditions(o: Omit<StatOptions, 'checksum'> & { ifNotExists?: boolean }): BlobRequestConditions {
  return {
    ifMatch: o.ifMatch,
    ifNoneMatch: o.ifNotExists ? '*' : o.ifNoneMatch,
    ifModifiedSince: o.ifModifiedSince ? new Date(o.ifModifiedSince) : undefined,
    ifUnmodifiedSince: o.ifUnmodifiedSince ? new Date(o.ifUnmodifiedSince) : undefined,
  };
}
function headers(o: WriteOptions): BlobHTTPHeaders {
  return {
    blobContentType: o.contentType,
    blobCacheControl: o.cacheControl,
    blobContentLanguage: o.contentLanguage,
    blobContentEncoding: o.contentEncoding,
    blobContentDisposition: o.contentDisposition,
  };
}
async function loadSdk() {
  try {
    return await import('@azure/storage-blob');
  } catch (cause) {
    throw new OpenDALError('ConfigInvalid', 'install @azure/storage-blob for Azure Blob Storage', { cause });
  }
}
export class AzblobBackend extends CloudBackend {
  readonly scheme = 'azblob';
  get snapshotRoot() {
    return 'azblob:' + this.#config.endpoint + '/' + this.#config.container + '/' + this.root;
  }
  readonly #config: AzblobConfig;
  readonly capability: Capability;
  #client?: ContainerClient;
  constructor(config: AzblobConfig) {
    super(config.root);
    if (!config.container || /[\s/?#]/.test(config.container)) invalid('azblob requires a container');
    if (!config.account_name && !config.endpoint) invalid('azblob requires an account name or endpoint');
    if (config.account_key && !config.account_name) invalid('set account_name with account_key');
    if (config.sas_token && config.account_key) invalid('choose an account key or SAS token');
    const signed = !!config.account_key;
    this.#config = {
      ...config,
      endpoint: endpointUrl(config.endpoint ?? 'https://' + config.account_name + '.blob.core.windows.net'),
    };
    this.capability = new Capability({
      stat: true,
      read: true,
      write: true,
      writeCanMulti: true,
      writeCanAppend: true,
      writeCanEmpty: true,
      readWithIfMatch: true,
      readWithIfNoneMatch: true,
      readWithIfModifiedSince: true,
      readWithIfUnmodifiedSince: true,
      statWithIfMatch: true,
      statWithIfNoneMatch: true,
      statWithIfModifiedSince: true,
      statWithIfUnmodifiedSince: true,
      writeWithUserMetadata: true,
      writeWithIfMatch: true,
      writeWithIfNoneMatch: true,
      writeWithIfNotExists: true,
      copy: true,
      copyWithIfNotExists: true,
      copyWithIfMatch: true,
      copyWithIfNoneMatch: true,
      copyWithUserMetadata: true,
      copyWithReplaceMetadata: true,
      compose: true,
      composeWithIfNotExists: true,
      composeWithIfMatch: true,
      composeWithIfNoneMatch: true,
      composeWithUserMetadata: true,
      composeWithSourceIfMatch: true,
      delete: true,
      deleteWithRecursive: true,
      deleteWithIfMatch: true,
      deleteWithIfNoneMatch: true,
      createDir: true,
      list: true,
      listWithRecursive: true,
      listWithStartAfter: true,
      listWithGlob: true,
      presignRead: signed,
      presignWrite: signed,
      presignStat: signed,
      presignDelete: signed,
    });
  }
  async #container() {
    if (this.#client) return this.#client;
    const sdk = await loadSdk();
    const o = this.#config;
    const credentials = o.account_key
      ? new sdk.StorageSharedKeyCredential(o.account_name!, o.account_key)
      : new sdk.AnonymousCredential();
    const url = o.endpoint + '/' + o.container + (o.sas_token ? '?' + o.sas_token.replace(/^\?/, '') : '');
    return (this.#client ??= new sdk.ContainerClient(url, credentials, { retryOptions: { maxTries: 1 } }));
  }
  async #blob(path: string) {
    return (await this.#container()).getBlockBlobClient(this.root + path);
  }
  async statObject(path: string, o: StatOptions) {
    const blob = await this.#blob(path);
    const data = await blob.getProperties({ conditions: conditions(o), abortSignal: o.signal });
    checkResponseEtag(o, data.etag);
    return new Metadata({
      contentType: data.contentType,
      contentLength: BigInt(contentLength(data.contentLength)),
      contentMd5: data.contentMD5 ? Buffer.from(data.contentMD5).toString('base64') : undefined,
      contentDisposition: data.contentDisposition,
      contentLanguage: data.contentLanguage,
      cacheControl: data.cacheControl,
      contentEncoding: data.contentEncoding,
      etag: data.etag,
      lastModified: data.lastModified?.toISOString(),
      userMetadata: data.metadata,
      version: data.versionId,
    });
  }
  async *read(path: string, o: ReadRequest) {
    const blob = await this.#blob(path);
    const response = await blob.download(o.range.offset, o.range.length, {
      conditions: conditions(o),
      abortSignal: o.signal,
      maxRetryRequests: 0,
    });
    const body = response.readableStreamBody as Readable | undefined;
    if (!body) throw new OpenDALError('Unexpected', 'Azure returned an empty response body');
    try {
      checkResponseEtag(o, response.etag);
      const expected = contentLength(response.contentLength);
      if (o.range.offset || o.range.length !== undefined) {
        if (rangeLength(response.contentRange, o.range) !== expected)
          throw new OpenDALError('Unexpected', 'Azure Content-Length differs from Content-Range');
      } else if (response.contentRange !== undefined || response._response?.status === 206) {
        throw new OpenDALError('Unexpected', 'unexpected partial Azure response');
      }
      let received = 0;
      for await (const value of body) {
        aborted(o.signal);
        const chunk = Buffer.from(value);
        received += chunk.length;
        if (received > expected)
          throw new OpenDALError('Unexpected', 'Azure response exceeds its declared length');
        yield chunk;
      }
      if (received < expected)
        throw new OpenDALError('Unexpected', 'truncated Azure response', { temporary: true });
    } finally {
      body.destroy();
    }
  }
  async upload(path: string, source: UploadSource, o: WriteOptions) {
    const blob = await this.#blob(path);
    const size = integer(o.chunk ?? 4 * 1024 ** 2, 'Azure block size', 1, 4000 * 1024 ** 2);
    const response = await blob.uploadStream(source, size, o.concurrent ?? 2, {
      abortSignal: o.signal,
      conditions: conditions(o),
      metadata: o.userMetadata,
      blobHTTPHeaders: headers(o),
    });
    return new Metadata({
      ...o,
      checksum: undefined,
      contentLength: source.size,
      etag: response.etag,
      version: response.versionId,
      lastModified: response.lastModified?.toISOString(),
    });
  }
  async deleteObject(path: string, o: DeleteOptions) {
    const blob = await this.#blob(path);
    await blob.deleteIfExists({ conditions: conditions(o), abortSignal: o.signal });
  }
  async *list(prefix: string, o: ListOptions) {
    const client = await this.#container();
    const request = { prefix: this.root + prefix, abortSignal: o.signal };
    const pages = o.recursive ? client.listBlobsFlat(request) : client.listBlobsByHierarchy('/', request);
    for await (const page of pages.byPage({ maxPageSize: o.limit })) {
      const entries: Entry[] = [];
      for (const item of (page.segment as { blobPrefixes?: { name: string }[] }).blobPrefixes ?? []) {
        const name = item.name.slice(this.root.length);
        if (name) entries.push(new Entry(name, directory));
      }
      for (const item of page.segment.blobItems) {
        const name = item.name.slice(this.root.length);
        if (!name) continue;
        const props = item.properties;
        entries.push(
          new Entry(
            name,
            new Metadata({
              mode: name.endsWith('/') ? EntryMode.DIR : EntryMode.FILE,
              contentLength: BigInt(props.contentLength ?? 0),
              contentType: props.contentType,
              etag: props.etag,
              lastModified: props.lastModified?.toISOString(),
            }),
          ),
        );
      }
      yield* entries.sort((a, b) => compare(a.path(), b.path()));
    }
  }
  async presign(
    op: PresignOperation,
    path: string,
    expires: number,
    o: StatOptions | WriteOptions | DeleteOptions,
  ): Promise<PresignedRequest> {
    if (
      Object.entries(o).some(([k, v]) => v !== undefined && !['signal', 'range', 'contentType'].includes(k))
    )
      unsupported('Azure signed request options');
    const sdk = await loadSdk();
    const blob = await this.#blob(path);
    const permissions = sdk.BlobSASPermissions.parse({ read: 'r', stat: 'r', write: 'cw', delete: 'd' }[op]);
    const url = await blob.generateSasUrl({ permissions, expiresOn: new Date(Date.now() + expires * 1000) });
    return {
      method: { read: 'GET', stat: 'HEAD', write: 'PUT', delete: 'DELETE' }[op],
      url,
      headers:
        op === 'write'
          ? {
              'x-ms-blob-type': 'BlockBlob',
              ...('contentType' in o && o.contentType ? { 'content-type': o.contentType } : {}),
            }
          : {},
    };
  }
}
