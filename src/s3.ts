import { invalid } from './errors.js';
import { Operator } from './operator.js';
import { normalizePath } from './path.js';
import { S3Backend, type S3ClientLike } from './services/s3.js';

export type { S3ClientLike };

/** Use an existing AWS SDK client. The caller owns its configuration and lifetime. */
export function fromS3Client(client: S3ClientLike, options: { bucket: string; root?: string }): Operator {
  if (typeof client?.send !== 'function') invalid('expected an S3 client');
  const { bucket, root = '' } = options;
  return Operator.fromBackend(new S3Backend({ bucket, root: normalizePath(root) }, client));
}
