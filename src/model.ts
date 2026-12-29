export enum EntryMode {
  FILE,
  DIR,
  Unknown,
}
export type Input = string | Uint8Array;
export type Integer = bigint | number;
export type ChecksumAlgorithm = 'md5' | 'sha1' | 'sha256' | 'crc32c' | 'crc64nvme' | 'crc64ecma';
export interface Checksum {
  algorithm: ChecksumAlgorithm;
  value: Uint8Array;
}
export interface MetadataInit {
  mode?: EntryMode;
  contentLength?: bigint;
  contentMd5?: string;
  contentType?: string;
  contentDisposition?: string;
  contentEncoding?: string;
  contentLanguage?: string;
  cacheControl?: string;
  lastModified?: string;
  etag?: string;
  version?: string;
  userMetadata?: Record<string, string>;
  checksum?: Checksum;
  current?: boolean;
  deleted?: boolean;
}
export class Metadata {
  readonly mode: EntryMode;
  readonly contentLength: bigint | null;
  readonly contentMd5: string | null;
  readonly contentType: string | null;
  readonly contentDisposition: string | null;
  readonly contentEncoding: string | null;
  readonly contentLanguage: string | null;
  readonly cacheControl: string | null;
  readonly lastModified: string | null;
  readonly etag: string | null;
  readonly version: string | null;
  readonly #user?: Record<string, string>;
  readonly #checksum?: Checksum;
  readonly #current: boolean | null;
  readonly #deleted: boolean;
  constructor(init: MetadataInit = {}) {
    this.mode = init.mode ?? EntryMode.FILE;
    this.contentLength = init.contentLength ?? (this.mode === EntryMode.DIR ? 0n : null);
    this.contentMd5 = init.contentMd5 ?? null;
    this.contentType = init.contentType ?? null;
    this.contentDisposition = init.contentDisposition ?? null;
    this.contentEncoding = init.contentEncoding ?? null;
    this.contentLanguage = init.contentLanguage ?? null;
    this.cacheControl = init.cacheControl ?? null;
    this.lastModified = init.lastModified ?? null;
    this.etag = init.etag ?? null;
    this.version = init.version ?? null;
    this.#user = init.userMetadata && { ...init.userMetadata };
    this.#checksum = init.checksum && {
      algorithm: init.checksum.algorithm,
      value: Buffer.from(init.checksum.value),
    };
    this.#current = init.current ?? null;
    this.#deleted = !!init.deleted;
    Object.freeze(this);
  }
  get userMetadata() {
    return this.#user ? { ...this.#user } : null;
  }
  get checksum() {
    return this.#checksum
      ? { algorithm: this.#checksum.algorithm, value: Buffer.from(this.#checksum.value) }
      : null;
  }
  isFile() {
    return this.mode === EntryMode.FILE;
  }
  isDirectory() {
    return this.mode === EntryMode.DIR;
  }
  isCurrent() {
    return this.#current;
  }
  isDeleted() {
    return this.#deleted;
  }
}
export const directory = new Metadata({ mode: EntryMode.DIR });
export class Entry {
  readonly #path: string;
  readonly #metadata: Metadata;
  constructor(path: string, metadata: Metadata) {
    this.#path = path || '/';
    this.#metadata = metadata;
  }
  path() {
    return this.#path;
  }
  name() {
    return this.#path.slice(this.#path.lastIndexOf('/', this.#path.length - 2) + 1) || '/';
  }
  metadata() {
    return this.#metadata;
  }
}
export class Hints {
  constructor(
    readonly shared = false,
    readonly fileAndDirCoexist = false,
    readonly dirStat = true,
  ) {
    Object.freeze(this);
  }
}
const flags = [
  'stat',
  'statWithIfMatch',
  'statWithIfNoneMatch',
  'statWithIfVersionMatch',
  'statWithIfVersionNotMatch',
  'statWithIfModifiedSince',
  'statWithIfUnmodifiedSince',
  'statWithVersion',
  'read',
  'readWithIfMatch',
  'readWithIfNoneMatch',
  'readWithIfVersionMatch',
  'readWithIfVersionNotMatch',
  'readWithIfModifiedSince',
  'readWithIfUnmodifiedSince',
  'readWithVersion',
  'readWithSuffix',
  'write',
  'writeCanMulti',
  'writeCanEmpty',
  'writeCanAppend',
  'writeCanCopyFrom',
  'writeWithIfMatch',
  'writeWithIfNoneMatch',
  'writeWithIfVersionMatch',
  'writeWithIfVersionNotMatch',
  'writeWithIfNotExists',
  'writeWithUserMetadata',
  'writeWithExpires',
  'writeWithChecksum',
  'delete',
  'deleteWithVersion',
  'deleteWithRecursive',
  'deleteWithIfMatch',
  'deleteWithIfNoneMatch',
  'deleteWithIfVersionMatch',
  'deleteWithIfVersionNotMatch',
  'copy',
  'copyWithIfNotExists',
  'copyWithIfMatch',
  'copyWithIfNoneMatch',
  'copyWithIfVersionMatch',
  'copyWithIfVersionNotMatch',
  'copyWithSourceVersion',
  'copyWithUserMetadata',
  'copyWithReplaceMetadata',
  'copyCanMulti',
  'compose',
  'composeWithUserMetadata',
  'composeWithIfMatch',
  'composeWithIfNoneMatch',
  'composeWithIfVersionMatch',
  'composeWithIfVersionNotMatch',
  'composeWithIfNotExists',
  'composeWithSourceVersion',
  'composeWithSourceIfMatch',
  'restore',
  'restoreWithVersion',
  'restoreWithIfNotExists',
  'rename',
  'renameWithIfNotExists',
  'list',
  'listWithStartAfter',
  'listWithRecursive',
  'listWithVersions',
  'listWithDeleted',
  'listWithGlob',
  'presignRead',
  'presignStat',
  'presignWrite',
  'presignDelete',
  'createDir',
  'blocking',
] as const;
export type CapabilityName = (typeof flags)[number];
type Flags = Readonly<Record<CapabilityName, boolean>>;
type Sizes = Readonly<
  Record<
    | 'writeMultiMinSize'
    | 'writeMultiMaxSize'
    | 'writeTotalMaxSize'
    | 'copyMultiMinSize'
    | 'copyMultiMaxSize'
    | 'deleteMaxSize',
    bigint | null
  >
>;
export interface Capability extends Flags, Sizes {}
export class Capability {
  constructor(init: Partial<Flags & Sizes> = {}) {
    for (const key of flags)
      Object.defineProperty(this, key, { value: init[key] ?? false, enumerable: true });
    for (const key of [
      'writeMultiMinSize',
      'writeMultiMaxSize',
      'writeTotalMaxSize',
      'copyMultiMinSize',
      'copyMultiMaxSize',
      'deleteMaxSize',
    ] as const)
      Object.defineProperty(this, key, { value: init[key] ?? null, enumerable: true });
    Object.freeze(this);
  }
  get presign() {
    return this.presignRead || this.presignStat || this.presignWrite || this.presignDelete;
  }
}
export interface OperationOptions {
  signal?: AbortSignal;
}
export interface OpenRangeOptions extends OperationOptions {
  version?: string;
}
/** An exact, zero-based view of a file. The caller keeps its operator open. */
export interface RangeSource {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
}
/** A JSON receipt for a specific object revision within an operator's storage root. */
export type ObjectSnapshot = {
  readonly store: string;
  readonly path: string;
  readonly size: number;
  readonly version: string | null;
  readonly etag: string | null;
};
/** Every iteration starts a fresh read of the same revision. */
export interface SnapshotSource extends RangeSource, AsyncIterable<Uint8Array> {}
export interface Conditions {
  ifMatch?: string;
  ifNoneMatch?: string;
  ifVersionMatch?: string;
  ifVersionNotMatch?: string;
}
export interface StatOptions extends OperationOptions, Conditions {
  version?: string;
  ifModifiedSince?: string;
  ifUnmodifiedSince?: string;
  overrideContentType?: string;
  overrideCacheControl?: string;
  overrideContentDisposition?: string;
  checksum?: boolean;
}
export interface ReadOptions extends Omit<StatOptions, 'checksum'> {
  offset?: Integer;
  size?: Integer;
  limit?: Integer;
  chunk?: number;
  concurrent?: number;
  contentType?: string;
  contentDisposition?: string;
  cacheControl?: string;
  gap?: Integer;
  contentLengthHint?: Integer;
  prefetch?: number;
}
export type ReaderOptions = ReadOptions;
export interface ObjectHeaders {
  contentType?: string;
  contentDisposition?: string;
  contentLanguage?: string;
  contentEncoding?: string;
  cacheControl?: string;
  userMetadata?: Record<string, string>;
}
export interface ComposeOptions extends OperationOptions, Conditions, ObjectHeaders {
  ifNotExists?: boolean;
  ifNotChanged?: Metadata;
  concurrent?: number;
}
export interface ComposeSource {
  path: string;
  version?: string;
  ifMatch?: string;
  ifNotChanged?: Metadata;
}
export interface WriteOptions extends ComposeOptions {
  append?: boolean;
  chunk?: Integer;
  expires?: number;
  checksum?: 'any' | ChecksumAlgorithm | Checksum;
}
export interface CopyOptions extends ComposeOptions {
  sourceVersion?: string;
  replaceMetadata?: boolean;
  sourceContentLengthHint?: Integer;
  chunk?: Integer;
}
export interface RenameOptions extends OperationOptions {
  ifNotExists?: boolean;
}
export interface RestoreOptions extends RenameOptions {
  version?: string;
}
export interface DeleteOptions extends Conditions, OperationOptions {
  version?: string;
  recursive?: boolean;
  ifNotChanged?: Metadata;
}
export interface DeleterOptions extends OperationOptions {
  concurrent?: number;
}
export interface ListOptions extends OperationOptions {
  recursive?: boolean;
  limit?: number;
  startAfter?: string;
  glob?: string;
  versions?: boolean;
  deleted?: boolean;
}
export interface PresignedRequest {
  method: string;
  url: string;
  headers: Record<string, string>;
}
export type PresignOperation = 'read' | 'write' | 'stat' | 'delete';
