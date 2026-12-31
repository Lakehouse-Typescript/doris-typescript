import { createHash, randomUUID } from 'node:crypto';
import { mkdir, open, readFile, realpath, rename, rm } from 'node:fs/promises';
import { join } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import type { Catalog } from './schema.js';
import { DorisError, fail } from './sql.js';

const magic = Buffer.from('DORISTS\x01');
const checksum = (bytes: Buffer) => createHash('sha256').update(bytes).digest();
export interface Storage {
  read(): Promise<Catalog | undefined>;
  write(catalog: Catalog): Promise<void>;
  close(): Promise<void>;
}

// Keep a write reservation on one stable file. The OS releases it on process
// exit, even after SIGKILL. Unlinking the file would let a second writer in.
async function lockDirectory(dir: string): Promise<DatabaseSync> {
  let lock: DatabaseSync | undefined;
  try {
    const { DatabaseSync } = await import('node:sqlite');
    lock = new DatabaseSync(join(dir, '.doris.lock.sqlite'));
    lock.exec('BEGIN IMMEDIATE');
    return lock;
  } catch (cause) {
    lock?.close();
    throw new DorisError('STORAGE', 'Cannot lock database directory ' + dir, { cause });
  }
}

export async function storage(path: string): Promise<Storage> {
  await mkdir(path, { recursive: true, mode: 0o700 });
  const dir = await realpath(path),
    file = join(dir, 'doris.bin');
  const lock = await lockDirectory(dir);
  return {
    async read() {
      let bytes: Buffer;
      try {
        bytes = await readFile(file);
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code === 'ENOENT') return;
        throw e;
      }
      const payload = bytes.subarray(magic.length + 32);
      if (
        !bytes.subarray(0, magic.length).equals(magic) ||
        !bytes.subarray(magic.length, magic.length + 32).equals(checksum(payload))
      )
        fail('STORAGE', 'Invalid snapshot version or checksum at ' + file);
      const catalog = deserialize(payload);
      if (!(catalog?.databases instanceof Map) || !Number.isSafeInteger(catalog.nextId))
        fail('STORAGE', 'Invalid catalog at ' + file);
      return catalog;
    },
    async write(catalog) {
      const tmp = join(dir, '.doris-' + randomUUID() + '.tmp'),
        payload = serialize(catalog);
      const handle = await open(tmp, 'wx', 0o600);
      try {
        try {
          await handle.writeFile(Buffer.concat([magic, checksum(payload), payload]));
          await handle.sync();
        } finally {
          await handle.close();
        }
        await rename(tmp, file);
      } catch (e) {
        await rm(tmp, { force: true });
        throw e;
      }
      if (process.platform !== 'win32') {
        const directory = await open(dir, 'r');
        try {
          await directory.sync();
        } finally {
          await directory.close();
        }
      }
    },
    async close() {
      lock.close();
    },
  };
}
