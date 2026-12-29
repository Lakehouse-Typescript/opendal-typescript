import { invalid, OpenDALError, unsupported } from './errors.js';
import { Metadata, type Capability, type ObjectSnapshot, type ReadOptions } from './model.js';
import { integer, strongEtag } from './options.js';
import { filePath } from './path.js';
import { hasContentCoding } from './services/http.js';

function validVersion(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0 && !/[\x00-\x1f\x7f]/.test(value);
}

export function makeSnapshot(store: string, cap: Capability, path: string, meta: Metadata): ObjectSnapshot {
  const name = filePath(path);
  if (!(meta instanceof Metadata) || !meta.isFile() || meta.isDeleted())
    invalid('a snapshot requires file metadata');
  if (meta.contentLength === null) unsupported('snapshots require a known object size');
  if (/^https?:/.test(store) && hasContentCoding(meta.contentEncoding))
    unsupported('HTTP snapshots require identity encoding');
  const version = cap.readWithVersion ? meta.version : null;
  if (version !== null && !validVersion(version)) invalid('invalid snapshot version');
  const etag = cap.readWithIfMatch ? (strongEtag(meta.etag) ?? null) : null;
  if ((!version || version === 'null') && !etag)
    unsupported('snapshots require an immutable version or a strong ETag');
  return Object.freeze({
    store,
    path: name,
    size: integer(meta.contentLength, 'object size'),
    version,
    etag,
  });
}

export function snapshotConditions(store: string, snapshot: ObjectSnapshot): ReadOptions {
  if (!snapshot || typeof snapshot !== 'object' || snapshot.store !== store)
    invalid('snapshot belongs to another storage root');
  const { path, size, version, etag } = snapshot;
  if (path !== filePath(path)) invalid('snapshot requires a normalized path');
  if (typeof size !== 'number' || !Number.isSafeInteger(size) || size < 0) invalid('invalid snapshot size');
  if (version !== null && !validVersion(version)) invalid('invalid snapshot version');
  if (etag !== null && (typeof etag !== 'string' || !strongEtag(etag))) invalid('invalid snapshot ETag');
  // An S3 null version can be replaced in place, even in a bucket with version history.
  if ((!version || version === 'null') && !etag) invalid('snapshot requires a version or ETag');
  const conditions: ReadOptions = {};
  if (version) conditions.version = version;
  if (etag && (!version || version === 'null' || store.startsWith('s3://'))) conditions.ifMatch = etag;
  return conditions;
}

export async function* exactStream(source: AsyncIterable<Uint8Array>, size: number) {
  let remaining = size;
  for await (const chunk of source) {
    remaining -= chunk.length;
    if (remaining < 0) throw new OpenDALError('Unexpected', 'snapshot body exceeds its declared size');
    yield chunk;
  }
  if (remaining !== 0) throw new OpenDALError('Unexpected', 'incomplete snapshot body', { temporary: true });
}
