import type { S3Client } from '@aws-sdk/client-s3';
import { invalid } from './errors.js';
import { Operator } from './operator.js';
import { normalizePath } from './path.js';
import { S3Backend } from './services/s3.js';

/** Use an existing AWS SDK client. The caller owns its configuration and lifetime. */
export function fromS3Client(client: S3Client, options: { bucket: string; root?: string }): Operator {
  if (typeof client?.send !== 'function') invalid('expected an S3 client');
  const { bucket, root = '' } = options;
  return Operator.fromBackend(new S3Backend({ bucket, root: normalizePath(root) }, client));
}
