import type { S3Client, CompletedPart, PutObjectCommandInput } from '@aws-sdk/client-s3';
import type { WriteSink } from '../backend.js';
import { aborted, invalid, OpenDALError, unsupported } from '../errors.js';
import { Metadata, type ObjectHeaders, type WriteOptions } from '../model.js';
import { integer } from '../options.js';

export const minPart = 5 * 1024 * 1024;
export function objectHeaders(o: ObjectHeaders) {
  return {
    ContentType: o.contentType,
    CacheControl: o.cacheControl,
    ContentDisposition: o.contentDisposition,
    ContentEncoding: o.contentEncoding,
    ContentLanguage: o.contentLanguage,
    Metadata: o.userMetadata,
  };
}
function checksumOptions(o: WriteOptions): Partial<PutObjectCommandInput> {
  const requested = o.checksum;
  if (!requested) return {};
  const name =
    typeof requested === 'object' ? requested.algorithm : requested === 'any' ? 'sha256' : requested;
  const value = typeof requested === 'object' ? Buffer.from(requested.value).toString('base64') : undefined;
  switch (name) {
    case 'sha256':
      return { ChecksumAlgorithm: 'SHA256', ChecksumSHA256: value };
    case 'sha1':
      return { ChecksumAlgorithm: 'SHA1', ChecksumSHA1: value };
    case 'crc32c':
      return { ChecksumAlgorithm: 'CRC32C', ChecksumCRC32C: value };
    case 'crc64nvme':
      return { ChecksumAlgorithm: 'CRC64NVME', ChecksumCRC64NVME: value };
    case 'md5':
      if (value) return { ContentMD5: value };
      break;
  }
  return unsupported('S3 checksum ' + name);
}
export function putOptions(o: WriteOptions) {
  return {
    ...objectHeaders(o),
    ...checksumOptions(o),
    IfMatch: o.ifMatch,
    IfNoneMatch: o.ifNotExists ? '*' : o.ifNoneMatch,
    Expires: o.expires === undefined ? undefined : new Date(Date.now() + o.expires * 1000),
  };
}
export function s3Writer(
  sdk: typeof import('@aws-sdk/client-s3'),
  client: Pick<S3Client, 'send'>,
  address: { Bucket: string; Key: string },
  o: WriteOptions,
): WriteSink {
  const size = integer(o.chunk ?? 8 * 1024 * 1024, 'S3 multipart chunk', minPart, 5 * 1024 ** 3);
  const parallel = integer(o.concurrent ?? 1, 'concurrent', 1, 10000);
  const options = putOptions(o);
  const sendOptions = { abortSignal: o.signal };
  const chunks: Buffer[] = [];
  let buffered = 0,
    total = 0,
    uploadId: string | undefined;
  const parts: CompletedPart[] = [];
  let partNumber = 0;
  let failure: unknown;
  const pending = new Set<Promise<void>>();
  const drain = () => {
    const buffer = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, buffered);
    buffered = 0;
    chunks.length = 0;
    return buffer;
  };
  async function upload() {
    if (failure) throw failure;
    if (!uploadId) {
      if (o.checksum) unsupported('multipart uploads with an explicit checksum');
      const start = await client.send(
        new sdk.CreateMultipartUploadCommand({ ...address, ...objectHeaders(o), Expires: options.Expires }),
        sendOptions,
      );
      uploadId = start.UploadId;
      if (!uploadId) throw new OpenDALError('Unexpected', 'S3 omitted the upload ID');
    }
    if (partNumber >= 10000) invalid('S3 multipart upload exceeds 10000 parts');
    const n = ++partNumber,
      body = drain();
    const promise = client
      .send(
        new sdk.UploadPartCommand({
          ...address,
          UploadId: uploadId,
          PartNumber: n,
          Body: body,
          ContentLength: body.length,
        }),
        sendOptions,
      )
      .then((res) => {
        if (!res.ETag) throw new OpenDALError('Unexpected', 'S3 omitted a part ETag');
        parts[n - 1] = { PartNumber: n, ETag: res.ETag };
      })
      .catch((e) => {
        failure ??= e;
      })
      .finally(() => pending.delete(promise));
    pending.add(promise);
    if (pending.size >= parallel) await Promise.race(pending);
    if (failure) throw failure;
  }
  return {
    async write(data) {
      let pos = 0;
      while (pos < data.length) {
        aborted(o.signal);
        if (buffered === size) await upload();
        const count = Math.min(size - buffered, data.length - pos);
        chunks.push(data.subarray(pos, pos + count));
        buffered += count;
        total += count;
        pos += count;
      }
    },
    async close() {
      aborted(o.signal);
      let result;
      if (!uploadId) {
        result = await client.send(
          new sdk.PutObjectCommand({ ...address, ...options, Body: drain(), ContentLength: total }),
          sendOptions,
        );
      } else {
        if (buffered) await upload();
        await Promise.all(pending);
        if (failure) throw failure;
        result = await client.send(
          new sdk.CompleteMultipartUploadCommand({
            ...address,
            UploadId: uploadId,
            MultipartUpload: { Parts: parts },
            IfMatch: options.IfMatch,
            IfNoneMatch: options.IfNoneMatch,
          }),
          sendOptions,
        );
        uploadId = undefined;
      }
      return new Metadata({
        ...o,
        checksum: typeof o.checksum === 'object' ? o.checksum : undefined,
        contentLength: BigInt(total),
        etag: result.ETag,
        version: result.VersionId,
      });
    },
    async abort() {
      chunks.length = 0;
      await Promise.all(pending);
      if (uploadId)
        await client.send(new sdk.AbortMultipartUploadCommand({ ...address, UploadId: uploadId }));
    },
  };
}
