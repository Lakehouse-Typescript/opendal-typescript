import type {
  Capability,
  CopyOptions,
  DeleteOptions,
  Entry,
  Hints,
  ListOptions,
  Metadata,
  OperationOptions,
  PresignedRequest,
  PresignOperation,
  ReadOptions,
  RenameOptions,
  RestoreOptions,
  StatOptions,
  WriteOptions,
} from './model.js';

export interface ByteRange {
  offset: number;
  length?: number;
  /** Expected whole-object size from a snapshot or stat, independent of this range's length. */
  objectSize?: number;
  exact: boolean;
  limited: boolean;
}
export interface ReadRequest extends ReadOptions {
  range: ByteRange;
}
export interface WriteSink {
  write(chunk: Buffer): Promise<void>;
  close(): Promise<Metadata>;
  abort(): Promise<void>;
}
export interface BlockingWriteSink {
  write(chunk: Buffer): void;
  close(): Metadata;
  abort(): void;
}
export interface BlockingBackend {
  statSync(path: string, options: StatOptions): Metadata;
  readSync(path: string, options: ReadRequest): Iterable<Buffer>;
  writerSync?(path: string, options: WriteOptions): BlockingWriteSink;
  createDirSync?(path: string): void;
  deleteSync?(path: string, options: DeleteOptions): void;
  listSync?(prefix: string, options: ListOptions): Iterable<Entry>;
  copySync?(from: string, to: string, options: CopyOptions): void;
  renameSync?(from: string, to: string, options: RenameOptions): void;
  restoreSync?(path: string, options: RestoreOptions): void;
}
export interface Backend extends Partial<BlockingBackend> {
  readonly scheme: string;
  /** Public storage namespace for snapshot receipts. Include bucket and path prefix, exclude credentials. */
  readonly snapshotRoot?: string;
  readonly capability: Capability;
  readonly hints: Hints;
  check?(options: OperationOptions): Promise<void>;
  stat(path: string, options: StatOptions): Promise<Metadata>;
  read(path: string, options: ReadRequest): AsyncIterable<Buffer>;
  writer?(path: string, options: WriteOptions): Promise<WriteSink>;
  createDir?(path: string, options: OperationOptions): Promise<void>;
  delete?(path: string, options: DeleteOptions): Promise<void>;
  list?(prefix: string, options: ListOptions): AsyncIterable<Entry>;
  copy?(from: string, to: string, options: CopyOptions): Promise<void>;
  rename?(from: string, to: string, options: RenameOptions): Promise<void>;
  restore?(path: string, options: RestoreOptions): Promise<void>;
  presign?(
    op: PresignOperation,
    path: string,
    expires: number,
    options: ReadOptions | WriteOptions | StatOptions | DeleteOptions,
  ): Promise<PresignedRequest>;
  close?(): Promise<void> | void;
}
