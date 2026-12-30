import { invalid, OpenDALError, unsupported } from './errors.js';
import type { Metadata } from './model.js';
import type { Operator } from './operator.js';
import { integer } from './options.js';
import { filePath } from './path.js';

// Delta has already decoded each path component. Keep literal percent escapes intact.
function key(path: string) {
  if (filePath(path) !== path) {
    invalid('expected a table-relative object key');
  }
  return path;
}
function prefix(directory: string) {
  return directory === '' ? '' : key(directory) + '/';
}

function timestamp(meta: Metadata): { modifiedAt?: number } {
  const modifiedAt = Date.parse(meta.lastModified ?? '');
  return Number.isFinite(modifiedAt) ? { modifiedAt } : {};
}

// Delta uses ENOENT to distinguish an available log version from an I/O failure.
function fileError(cause: unknown): never {
  if (cause instanceof OpenDALError && cause.kind === 'NotFound') {
    throw Object.assign(new Error(cause.message, { cause }), { code: 'ENOENT' });
  }
  throw cause;
}

async function publish(op: Operator, name: string, bytes: Uint8Array): Promise<boolean> {
  try {
    await op.write(name, bytes, { ifNotExists: true });
    return true;
  } catch (error) {
    if (error instanceof OpenDALError) {
      if (error.kind === 'ConditionNotMatch') {
        return false;
      }
      // A concurrent S3 delete can also cause 409. Only an existing object proves a collision.
      if (error.status === 409 && (await op.exists(name))) {
        return false;
      }
    }
    throw error;
  }
}

// A fixed marker also works with append-only S3 roles. Check enforcement before the first commit.
async function checkConditions(op: Operator) {
  const marker = '.delta-lake-ts-internal/.delta-lake-ts-condition-check-v1';
  const contents = Buffer.from('delta');
  if ((await publish(op, marker, contents)) && (await publish(op, marker, contents))) {
    unsupported('Delta commits require conditional object creation');
  }
}

/** Use an operator rooted at one table with delta-typescript. The caller owns the operator. */
export function deltaStorage(op: Operator) {
  const cap = op.capability();
  if (!cap.list || !cap.read || !cap.stat) {
    unsupported('Delta tables require listing, reading and stat');
  }
  let checked: Promise<void> | undefined;

  async function listFrom(directory: string, firstName: string) {
    const root = prefix(directory);
    // The cursor is exclusive. Starting one digit early includes an exact match and its suffixes.
    const options =
      cap.listWithStartAfter && /^\d{20}$/.test(firstName)
        ? { startAfter: root + firstName.slice(0, -1) }
        : {};
    const result = [];
    for await (const entry of await op.lister(root, options)) {
      const meta = entry.metadata();
      if (!meta.isFile() || meta.isDeleted()) {
        continue;
      }
      const name = entry.path().slice(root.length);
      if (name && !name.includes('/') && name >= firstName) {
        result.push({ name, ...timestamp(meta) });
      }
    }
    return result;
  }

  return {
    verifyLogIdentity: true,
    list: (directory: string) => listFrom(directory, ''),
    listFrom,
    async read(
      name: string,
      range?: { start: number; end: number },
      signal?: AbortSignal,
    ): Promise<Uint8Array> {
      signal?.throwIfAborted();
      const offset = range ? integer(range.start, 'start') : 0;
      const size = range ? integer(range.end, 'end', offset) - offset : undefined;
      try {
        const bytes = await op.read(key(name), { offset, size, signal });
        return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      } catch (error) {
        signal?.throwIfAborted();
        fileError(error);
      }
    },
    async create(name: string, contents: Uint8Array) {
      key(name);
      if (!cap.writeWithIfNotExists) {
        unsupported('Delta commits require conditional object creation');
      }
      if (op.scheme === 's3') {
        checked ??= checkConditions(op).catch((error) => {
          checked = undefined;
          throw error;
        });
        await checked;
      }
      return publish(op, name, contents);
    },
    async replace(name: string, contents: Uint8Array) {
      await op.write(key(name), contents);
    },
    async remove(name: string) {
      await op.delete(key(name));
    },
    async removeBatch(names: readonly string[]) {
      await op.remove(names.map(key));
    },
    async stat(name: string) {
      const meta = await op.stat(key(name)).catch(fileError);
      if (!meta.isFile()) {
        throw new OpenDALError('IsADirectory', 'expected a table file');
      }
      if (meta.contentLength === null) {
        unsupported('Delta files require a known object size');
      }
      return { size: integer(meta.contentLength, 'file size'), ...timestamp(meta) };
    },
    async *walk(directory: string, include?: (name: string, directory: boolean) => boolean) {
      const root = prefix(directory);
      files: for await (const entry of await op.lister(root, { recursive: true })) {
        const meta = entry.metadata();
        if (!meta.isFile() || meta.isDeleted()) {
          continue;
        }
        const name = entry.path();
        if (include) {
          for (let i = name.indexOf('/', root.length); i >= 0; i = name.indexOf('/', i + 1)) {
            if (!include(name.slice(0, i), true)) {
              continue files;
            }
          }
          if (!include(name, false)) {
            continue;
          }
        }
        const { modifiedAt } = timestamp(meta);
        if (modifiedAt === undefined) {
          unsupported('walking Delta files requires a modification time');
        }
        yield { key: key(name), modifiedAt };
      }
    },
  };
}
