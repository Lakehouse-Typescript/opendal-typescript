# Storage capabilities

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

[Data and paths](#data-and-paths) · [Reading and writing](#reading-and-writing) · [Listing and cleanup](#listing-and-cleanup) · [Extending storage](#extending-storage) · [Compatibility checks](#compatibility-checks)

Inspect `op.capability()` and `op.hints()` to choose operations for a service. The table describes the
built-in implementations. Use the `Unsupported` error kind to select a fallback when a service offers a
different capability set.

| Service         | Read and stat      | Write                                    | List and delete                                            | Extra capabilities                                                          |
| --------------- | ------------------ | ---------------------------------------- | ---------------------------------------------------------- | --------------------------------------------------------------------------- |
| `memory`        | Async and sync     | Staged, create-only, append, ETag checks | Async and sync                                             | Copy, rename, compose, optional versions and restore                        |
| `fs`, `file`    | Async and sync     | Staged, create-only, append              | Async and sync                                             | Copy, rename, compose, file timestamps                                      |
| `http`, `https` | Async GET and HEAD | Read-only                                | Direct object paths                                        | Public request URLs, header conditions, custom fetch                        |
| `s3`            | Async, versioned   | PUT and multipart                        | Paginated, versions, delete markers, batch prefix deletion | Copy, compose, restore, four presigned request methods                      |
| `azblob`        | Async              | Block blobs                              | Hierarchical and flat pages                                | Streaming copy, compose, SAS URLs with account keys                         |
| `gcs`, `gs`     | Async, generations | Resumable upload                         | Prefixes and version pages                                 | Provider copy, compose, signed GET, PUT and DELETE with signing credentials |

## Data and paths

- Input accepts UTF-8 strings, Node buffers, and selected `Uint8Array` views. A write takes a snapshot of the
  selected bytes. Reads return independent buffers.
- Paths use forward slashes. Leading and repeated slashes and dot components normalize to the same object.
  Parent traversal, backslashes, and NUL bytes produce `ConfigInvalid`.
- Filesystem roots are created on construction. Choose a directory managed by your application. The filesystem
  operator checks path components for symbolic links and skips links in listings. Host-level permissions and
  isolation govern other processes that can modify the root.
- Filesystem writers stage bytes in the destination directory. Replacements preserve the previous permission
  bits. Create-only publication uses a hard link. Async commits to the same path serialize within one
  JavaScript process. Coordinate independent processes externally for read-modify-write transactions.
- Memory keys and cloud object keys support a file and directory sharing a name. Memory operators have
  independent storage. Operators derived through `layer()` share the original store.
- Root and directory listings reflect service conventions. Filesystem listings include the directory itself,
  memory listings include explicit directory markers, and cloud services return keys and prefixes. Use
  `entry.metadata().isFile()` to select files.

## Reading and writing

- `snapshot` turns write or stat metadata into a JSON receipt for a known size and a stable version or strong
  ETag. `openSnapshot` reopens it as both an async byte stream and a random-access range source.
- `fromS3Client` in `opendal-typescript/s3` reuses a caller-owned AWS SDK v3 client and its configuration.
- HTTP and S3 check returned file ETags against `ifMatch` and `ifNoneMatch` for `stat`, `exists` and `read`. A
  different version from the one requested raises `ConditionNotMatch`. Use `exists` to distinguish a missing
  file (`false`) from a change to an existing file.
- `read` collects a range into a buffer. `reader` and `createReadStream` consume incremental chunks. A reader
  returns `0n` from `read` and `null` from `readChunk` at EOF.
- `size` requires the full range. `limit` accepts a shorter result from a valid start. Combine `limit` with
  sequential reads. For parallel HTTP and S3 reads, set `chunk` and `concurrent`. The operator orders the
  results and pins each range to one strong ETag or object version. A single response supplies the chunks when
  the object offers a weak ETag alone or omits both identifiers.
- `write` returns metadata. `writer.close()` commits staged bytes and sets `writer.metadata`. Use `abort()` to
  release a partial upload. Reader, writer, lister, deleter and operator handles support explicit resource
  management.
- Memory verifies MD5, SHA-1, and SHA-256 checksums. S3 accepts provider checksums for single PUTs. The S3
  multipart threshold defaults to 8 MiB, with a 5 MiB minimum part size. Use `chunk` and `concurrent` to
  control buffering. Google resumable upload chunks use multiples of 256 KiB.
- `copy` transfers a file within a service. Use `replaceMetadata: true` with new headers on supported
  services. `copyTo` streams objects between operators. `compose` concatenates source files in order and
  commits the result after every source succeeds.
- Copies and queued deletions capture options at submission. You can reuse the options object for the next
  request. To cancel pending work, abort the controller associated with the original signal.
- Filesystem reads check the size observed at open. HTTP reads check the declared length for identity
  responses. If the source ends early, a staged transfer keeps the previous destination intact. A retry layer
  can restart a buffered read or a stream that has yet to deliver its first chunk.
- `append: true` adds bytes to memory, local files and cloud objects. S3, Azure and Google stream the existing
  object into a replacement and check its ETag or generation at commit. Budget for one full read and one full
  write when appending to a cloud object.
- `ifNotChanged` checks the previous version or Google generation when the operation supports version
  matching. It falls back to the ETag. In versioned memory, rewriting the same bytes creates a new version and
  a stale update raises `ConditionNotMatch`. Use `ifMatch` to compare ETags explicitly. Versioned memory and
  S3 support `restore` from a previous version.

## Listing and cleanup

- `list` collects entries. `lister` provides a resumable cursor. `startAfter` uses an exclusive, root-relative
  path. `recursive` selects all levels.
- Globs support `*`, `?`, component-wide `**`, sets like `[a-z]`, negation like `[!0-9]`, alternatives like
  `{csv,json}`, and backslash escapes. A trailing slash selects directories. Matching is case-sensitive.
- `delete` is idempotent for a missing path. `remove` consumes an iterable or async iterable. A `deleter`
  accepts paths incrementally. Call `close()` to await all accepted operations. Use `removeAll('reports/')`
  for a directory tree. Object stores treat recursive deletion as a prefix operation. Use a trailing slash to
  keep sibling keys such as `reports-old/`.
- Async layers provide logging, timeouts, retry, concurrency limits, throttling, and capability overrides.
  Sync methods use the local blocking backend directly with the effective capabilities.

## Extending storage

Implement the exported `Backend` interface and pass an instance to `Operator.fromBackend`. Supply a scheme,
capability flags, hints, `stat`, and an async iterable for `read`. Implement optional operations as needed.
The operator normalizes paths, validates options, and applies layers. A `WriteSink` receives byte chunks and
commits on `close()`. A custom `Layer` can wrap `run(context, next)` for metrics or policy.

## Compatibility checks

The reference suite checks the public Operator method names, metadata modes and lengths, byte-range outcomes,
normalized paths, prefix and glob listing, and 500 seeded operations on memory and filesystem services. The
package uses typed storage error kinds. The comparison checks input-validation errors alongside the native
binding's argument errors.

The local S3 suite uses an independent S3-compatible server with AWS request signing. The optional Azure and
Google suite uses real JavaScript SDKs against local emulators. Production deployments can additionally verify
their selected provider, credentials, IAM policy, and service configuration.
