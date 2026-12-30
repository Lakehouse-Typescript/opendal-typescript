import type { ByteRange } from './backend.js';
import { condition, invalid, OpenDALError, unsupported } from './errors.js';
import {
  Metadata,
  type Input,
  type Integer,
  type StatOptions,
  type ReadOptions,
  type WriteOptions,
  type DeleteOptions,
  type Capability,
  type CapabilityName,
  type Conditions,
} from './model.js';

export function bytes(input: Input) {
  if (typeof input === 'string') return Buffer.from(input);
  if (!(input instanceof Uint8Array)) invalid('expected a string, Buffer or Uint8Array');
  return Buffer.from(input);
}
export function integer(n: Integer, name: string, min = 0, max = Number.MAX_SAFE_INTEGER) {
  if (
    (typeof n !== 'number' && typeof n !== 'bigint') ||
    !Number.isSafeInteger(Number(n)) ||
    n < min ||
    n > max
  )
    invalid(`${name} must be an integer in [${min}, ${max}]`);
  return Number(n);
}
export function range(options: ReadOptions): ByteRange {
  const {
    offset = 0,
    size,
    limit,
    chunk = 0,
    concurrent = 1,
    prefetch = 0,
    gap = 0,
    contentLengthHint = 0,
  } = options;
  integer(chunk, 'chunk', 0, 0xffffffff);
  integer(concurrent, 'concurrent', 1);
  integer(prefetch, 'prefetch');
  integer(gap, 'gap');
  integer(contentLengthHint, 'contentLengthHint');
  if (limit !== undefined && (chunk > 0 || concurrent > 1))
    invalid('limit requires an unchunked, sequential read');
  const start = integer(offset, 'offset');
  const count = size === undefined ? undefined : integer(size, 'size');
  const length = limit === undefined ? count : Math.min(count ?? Infinity, integer(limit, 'limit'));
  if (length !== undefined && !Number.isSafeInteger(start + length))
    invalid('byte range exceeds the safe integer limit');
  return {
    offset: start,
    length,
    exact: limit === undefined && size !== undefined,
    limited: limit !== undefined,
  };
}
export function verifyObjectSize({ objectSize }: ByteRange, actual?: bigint | number) {
  if (objectSize !== undefined && actual !== undefined && BigInt(actual) !== BigInt(objectSize)) {
    throw new OpenDALError('Unexpected', 'response object size differs from the expected size');
  }
}

export function verifyLength({ length, exact, limited }: ByteRange, total: number) {
  if (length === 0) return;
  if (limited && !total) throw new OpenDALError('RangeNotSatisfied', 'offset is past the last byte');
  if (exact && total !== length)
    throw new OpenDALError('Unexpected', `expected ${length} bytes, received ${total}`);
}

export function strongEtag(value?: string | null): string | undefined {
  return value && /^"[\x21\x23-\x7e\x80-\xff]*"$/.test(value) ? value : undefined;
}

// A successful response can come from a gateway that ignored a condition.
// Quoted entity tags may contain commas. If-None-Match uses weak comparison.
export function checkResponseEtag(o: Conditions, etag?: string | null) {
  if (o.ifNoneMatch?.trim() === '*') condition('object already exists');
  if (!etag || (o.ifMatch === undefined && o.ifNoneMatch === undefined)) return;
  const tags = (value: string): string[] => value.match(/(?:W\/)?"[^"]*"/g) ?? [];
  if (
    o.ifMatch !== undefined &&
    o.ifMatch.trim() !== '*' &&
    (!strongEtag(etag) || !tags(o.ifMatch).includes(etag))
  )
    condition('object changed during read');
  if (o.ifNoneMatch !== undefined) {
    const current = etag.replace(/^W\//, '');
    if (tags(o.ifNoneMatch).some((tag) => tag.replace(/^W\//, '') === current))
      condition('ETag already exists');
  }
}

export function validateConditions(options: StatOptions | WriteOptions | DeleteOptions) {
  if (options.ifMatch !== undefined && options.ifNoneMatch !== undefined)
    invalid('choose one ETag condition');
  if (options.ifVersionMatch !== undefined && options.ifVersionNotMatch !== undefined)
    invalid('choose one version condition');
  if (
    'ifNotExists' in options &&
    options.ifNotExists &&
    (options.ifMatch !== undefined ||
      options.ifNoneMatch !== undefined ||
      options.ifNotChanged !== undefined ||
      options.ifVersionMatch !== undefined ||
      options.ifVersionNotMatch !== undefined)
  )
    invalid('ifNotExists conflicts with an explicit condition');
  for (const name of ['ifModifiedSince', 'ifUnmodifiedSince'] as const) {
    const date = (options as StatOptions)[name];
    if (date !== undefined && !Number.isFinite(Date.parse(date))) invalid(`invalid ${name} date`);
  }
}
export function expandConditions<T extends Conditions & { ifNotChanged?: Metadata }>(
  options: T,
  preferVersion = false,
): T {
  const prior = options.ifNotChanged;
  if (prior === undefined) return options;
  if (!(prior instanceof Metadata)) invalid('ifNotChanged requires Metadata');
  if (
    options.ifMatch !== undefined ||
    options.ifNoneMatch !== undefined ||
    options.ifVersionMatch !== undefined ||
    options.ifVersionNotMatch !== undefined
  )
    invalid('ifNotChanged conflicts with an explicit condition');
  if (preferVersion && prior.version) return { ...options, ifVersionMatch: prior.version };
  if (prior.etag) return { ...options, ifMatch: prior.etag };
  if (prior.version) return { ...options, ifVersionMatch: prior.version };
  return unsupported('metadata requires an ETag or version for ifNotChanged');
}
export function copyUserMetadata(fields: WriteOptions['userMetadata']) {
  const userMetadata = fields && { ...fields };
  if (userMetadata && Object.values(userMetadata).some((v) => typeof v !== 'string'))
    invalid('user metadata values must be strings');
  return userMetadata;
}
export function validateWrite(o: WriteOptions, preferVersion = false): WriteOptions {
  validateConditions(o);
  if (o.chunk !== undefined) integer(o.chunk, 'chunk', 1);
  if (o.concurrent !== undefined) integer(o.concurrent, 'concurrent', 1);
  if (o.expires !== undefined) integer(o.expires, 'expires', 1, 0xffffffff);
  const checksum = o.checksum;
  if (checksum !== undefined) {
    const lengths: Record<string, number> = {
      md5: 16,
      sha1: 20,
      sha256: 32,
      crc32c: 4,
      crc64nvme: 8,
      crc64ecma: 8,
    };
    const name = typeof checksum === 'string' ? checksum : checksum?.algorithm;
    if (name !== 'any' && !Object.hasOwn(lengths, name)) invalid('invalid checksum algorithm');
    if (
      typeof checksum === 'object' &&
      (!(checksum.value instanceof Uint8Array) || checksum.value.length !== lengths[name])
    )
      invalid('checksum length differs from the algorithm');
  }
  return expandConditions(
    {
      ...o,
      userMetadata: copyUserMetadata(o.userMetadata),
      checksum:
        typeof checksum === 'object'
          ? { algorithm: checksum.algorithm, value: bytes(checksum.value) }
          : checksum,
    },
    preferVersion,
  );
}
export function checkConditions(
  current: Metadata | undefined,
  o: Omit<StatOptions, 'checksum'> & { ifNotExists?: boolean },
) {
  if (o.ifNotExists && current) condition('the target already exists');
  const matches = (v: string) =>
    !!current && v.split(',').some((t) => t.trim() === '*' || t.trim() === current.etag);
  if (o.ifMatch !== undefined && !matches(o.ifMatch)) condition('ETag mismatch');
  if (o.ifNoneMatch !== undefined && matches(o.ifNoneMatch)) condition('ETag already exists');
  if (o.ifVersionMatch !== undefined && o.ifVersionMatch !== current?.version) condition('version mismatch');
  if (o.ifVersionNotMatch !== undefined && o.ifVersionNotMatch === current?.version)
    condition('version already exists');
  if (current?.lastModified) {
    const time = Date.parse(current.lastModified);
    if (o.ifModifiedSince && time <= Date.parse(o.ifModifiedSince)) condition('file is unchanged');
    if (o.ifUnmodifiedSince && time > Date.parse(o.ifUnmodifiedSince)) condition('file has changed');
  }
}
export function requireCapability(cap: Capability, name: CapabilityName) {
  if (!cap[name]) unsupported(name);
}
const dependent = [
  'ifMatch',
  'ifNoneMatch',
  'ifVersionMatch',
  'ifVersionNotMatch',
  'ifModifiedSince',
  'ifUnmodifiedSince',
  'ifNotExists',
  'version',
  'sourceVersion',
  'userMetadata',
  'replaceMetadata',
  'expires',
  'recursive',
  'versions',
  'deleted',
  'startAfter',
  'glob',
] as const;
export function validateCapabilities(cap: Capability, op: CapabilityName, o: object) {
  requireCapability(cap, op);
  for (const key of dependent) {
    const value = (o as Record<string, unknown>)[key];
    if (value === undefined || value === false) continue;
    const flag = (op + 'With' + key[0]!.toUpperCase() + key.slice(1)) as CapabilityName;
    requireCapability(cap, flag);
  }
  if (op === 'write') {
    if ((o as WriteOptions).append) requireCapability(cap, 'writeCanAppend');
    if ((o as WriteOptions).checksum) requireCapability(cap, 'writeWithChecksum');
  }
}
