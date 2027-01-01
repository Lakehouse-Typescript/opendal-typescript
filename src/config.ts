import type { Backend } from './backend.js';
import { invalid, unsupported } from './errors.js';
import { normalizePath } from './path.js';
import { AzblobBackend, type AzblobConfig } from './services/azblob.js';
import { GcsBackend, type GcsConfig } from './services/gcs.js';
import { FsBackend } from './services/fs.js';
import { HttpBackend, type HttpConfig } from './services/http.js';
import { MemoryBackend } from './services/memory.js';
import { S3Backend } from './services/s3.js';
import type { S3Config } from './s3-config.js';

export interface OperatorOptions
  extends Partial<HttpConfig>, Partial<S3Config>, Partial<AzblobConfig>, Partial<GcsConfig> {
  versioning?: boolean | string;
}

/** Configuration for one built-in storage service. */
export type OperatorConfig =
  | { scheme: 'memory'; versioning?: boolean | 'true' | 'false' }
  | { scheme: 'fs' | 'file'; root: string }
  | ({ scheme: 'http' | 'https' } & HttpConfig)
  | ({ scheme: 's3' } & S3Config)
  | ({ scheme: 'gs' | 'gcs' } & GcsConfig)
  | ({ scheme: 'azblob' } & AzblobConfig & ({ account_name: string } | { endpoint: string }));

function boolean(value: boolean | string | undefined) {
  if (value === true || value === 'true') return true;
  if (value === false || value === 'false' || value === undefined) return false;
  return invalid('expected true or false');
}
export function createBackend(scheme: string, o: OperatorOptions): Backend {
  switch (scheme.toLowerCase()) {
    case 'memory':
      return new MemoryBackend(boolean(o.versioning));
    case 'fs':
    case 'file':
      return new FsBackend(o.root ?? '');
    case 'http':
    case 'https':
      return new HttpBackend({ ...o, endpoint: o.endpoint ?? '', root: normalizePath(o.root ?? '') });
    case 'azblob':
      return new AzblobBackend({ ...o, container: o.container ?? '', root: normalizePath(o.root ?? '') });
    case 'gcs':
    case 'gs':
      return new GcsBackend({
        ...o,
        bucket: o.bucket ?? '',
        root: normalizePath(o.root ?? ''),
        skip_signature: boolean(o.skip_signature),
      });
    case 's3':
      return new S3Backend({
        ...o,
        bucket: o.bucket ?? '',
        root: normalizePath(o.root ?? ''),
        enable_virtual_host_style: boolean(o.enable_virtual_host_style),
      });
    default:
      return unsupported('unknown storage scheme ' + scheme);
  }
}
export function parseUri(uri: string, overrides: OperatorOptions) {
  let url: URL, path: string;
  try {
    url = new URL(uri);
    path = decodeURIComponent(url.pathname);
    if (decodeURIComponent(uri.split(/[?#]/, 1)[0]!).split(/[\\/]/).includes('..'))
      invalid('parent traversal in URI');
  } catch {
    invalid('invalid storage URI');
  }
  if (url.username || url.password || url.hash) invalid('use separate options for credentials and fragments');
  const scheme = url.protocol.slice(0, -1);
  const query = Object.fromEntries(url.searchParams);
  const options: OperatorOptions = { ...query, ...overrides };
  switch (scheme) {
    case 'file':
    case 'fs':
      if (url.host && url.host !== 'localhost') invalid('expected a local filesystem URI');
      options.root = overrides.root ?? path;
      break;
    case 'http':
    case 'https':
      options.endpoint = overrides.endpoint ?? url.origin;
      options.root = overrides.root ?? path;
      break;
    case 'azblob':
      options.container = overrides.container ?? url.host;
      options.root = overrides.root ?? path;
      break;
    case 'gcs':
    case 'gs':
    case 's3':
      options.bucket = overrides.bucket ?? url.host;
      options.root = overrides.root ?? path;
      break;
    case 'memory':
      break;
    default:
      unsupported('unknown storage URI scheme ' + scheme);
  }
  return { scheme, options };
}
