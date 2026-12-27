import { createHash, randomUUID } from 'node:crypto';
import { mkdir, open, readFile, realpath, rename, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { join } from 'node:path';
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
export async function storage(path: string): Promise<Storage> {
  await mkdir(path, { recursive: true, mode: 0o700 });
  const dir = await realpath(path),
    file = join(dir, 'doris.bin');
  const lock = createServer((socket) => socket.destroy());
  const id = checksum(Buffer.from(dir)).toString('hex');
  const socket =
    process.platform === 'linux'
      ? '\0doris-ts-' + id
      : process.platform === 'win32'
        ? '\\\\.\\pipe\\doris-ts-' + id
        : join(dir, '.doris.lock');
  await new Promise<void>((resolve, reject) => {
    lock.once('error', (cause) =>
      reject(new DorisError('STORAGE', 'Cannot lock database directory ' + dir, { cause })),
    );
    lock.listen(socket, resolve);
  });
  lock.unref();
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
    close() {
      return new Promise<void>((resolve, reject) => lock.close((e) => (e ? reject(e) : resolve())));
    },
  };
}
