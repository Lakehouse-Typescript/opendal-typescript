export { Operator } from './operator.js';
export { deltaStorage } from './delta.js';
export { OpenDALError, type ErrorContext, type ErrorKind } from './errors.js';
export type {
  Backend,
  BlockingBackend,
  WriteSink,
  BlockingWriteSink,
  ReadRequest,
  ByteRange,
} from './backend.js';
export type { OperatorConfig, OperatorOptions } from './config.js';
export type { S3Config } from './s3-config.js';
export type { AzblobConfig } from './services/azblob.js';
export type { GcsConfig } from './services/gcs.js';
export type { HttpConfig } from './services/http.js';
export * from './layers.js';
export * from './model.js';
export * from './streams.js';

import { Operator } from './operator.js';
import * as streams from './streams.js';
import * as middleware from './layers.js';
import { Capability, Entry, EntryMode, Hints, Metadata } from './model.js';
export default { Operator, Capability, Entry, EntryMode, Hints, Metadata, ...streams, ...middleware };
