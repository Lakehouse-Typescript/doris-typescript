import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { promisify } from 'node:util';
import { open } from 'doris-typescript';

async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), 'doris-ts-'));
  t.after(() => rm(path, { force: true, recursive: true }));
  return path;
}
async function dbFor(t) {
  const db = await open();
  t.after(() => db.close());
  await db.exec('create table t(k int, v int sum) aggregate key(k);insert into t values (1,1)');
  return db;
}
const all = async (db) => (await db.query('select * from t order by k')).rows;

test('sessions isolate database selection and variables', async (t) => {
  const db = await dbFor(t);
  await db.query('create database b');
  const other = db.connect('b');
  await other.exec(
    'set enable_unique_key_partial_update=true;create table t(k int);insert into t values (5)',
  );
  assert.deepEqual(await all(db), [{ k: 1, v: 1 }]);
  assert.deepEqual(await all(other), [{ k: 5 }]);
  assert.equal(
    (await db.query("show variables like 'enable_unique_key_partial_update'")).rows[0].Value,
    'false',
  );
  assert.equal(
    (await other.query('select @@enable_unique_key_partial_update as enabled')).rows[0].enabled,
    'true',
  );
  await assert.rejects(other.query('USE unknown'), /Unknown database/);
  assert.equal(other.database, 'b');
  await other.close();
  await assert.rejects(other.query('select 1'), { code: 'CLOSED' });
});

test('rollback abandons provisional values and readers see repeatable snapshots', async (t) => {
  const db = await dbFor(t),
    other = db.connect();
  await other.exec('begin; insert into t values(1,10)');
  assert.deepEqual(await all(other), [{ k: 1, v: 11 }]);
  assert.deepEqual(await all(db), [{ k: 1, v: 1 }]);
  await db.query('insert into t values(1,5)');
  assert.deepEqual(await all(other), [{ k: 1, v: 11 }]);
  await assert.rejects(other.query('commit'), { code: 'CONFLICT' });
  await other.query('rollback');
  assert.deepEqual(await all(other), [{ k: 1, v: 6 }]);
  await other.exec('start transaction; insert into t values(1,10);commit');
  assert.deepEqual(await all(db), [{ k: 1, v: 16 }]);
});

test('a managed callback commits exactly once, rollback runs on exceptions', async (t) => {
  const db = await dbFor(t);
  const out = await db.transaction(async (tx) => {
    await tx.query('insert into t values(2,2)');
    await tx.insert('t', [{ k: 1, v: 5 }]);
    assert.equal((await all(db)).length, 1);
    return (await all(tx)).length;
  });
  assert.equal(out, 2);
  await assert.rejects(
    db.transaction(async (tx) => {
      await tx.exec('truncate table t; drop table t');
      throw new Error('abort');
    }),
    /abort/,
  );
  await assert.rejects(
    db.transaction((tx) => tx.query('commit')),
    /callback/,
  );
  assert.deepEqual(await all(db), [
    { k: 1, v: 6 },
    { k: 2, v: 2 },
  ]);
});

test('concurrent writers and readers preserve all committed increments', async (t) => {
  const db = await dbFor(t);
  await Promise.all(
    Array.from({ length: 80 }, (_, i) =>
      i % 2 ? db.connect().insert('t', [{ k: 1, v: 1 }]) : db.query('insert into t values (1,1)'),
    ),
  );
  assert.deepEqual(await all(db), [{ k: 1, v: 81 }]);
  const pending = db.query('insert into t values (1,1)');
  await Promise.all([pending, db.close(), db.close()]);
  await assert.rejects(db.query('select 1'), { code: 'CLOSED' });
  assert.throws(() => db.connect(), { code: 'CLOSED' });
});

test('snapshots persist views, decimal data, labels and prepared transactions', async (t) => {
  const path = await directory(t),
    db = await open(path, { database: 'sales' });
  await db.exec('create table t(k bigint, v decimal(30,2)) unique key(k);create view q as select * from t');
  await db.streamLoad('t', '9007199254740999\t20.75', { label: 'first' });
  const prepared = await db.streamLoad('t', '2\t5.25', { twoPhaseCommit: true, label: 'second' });
  await assert.rejects(open(path), { code: 'STORAGE' });
  await db.close();
  const reopened = await open(path);
  t.after(() => reopened.close());
  assert.equal(reopened.database, 'sales');
  assert.equal((await reopened.streamLoad('t', '3\t1', { label: 'first' })).Status, 'Label Already Exists');
  assert.deepEqual(await all(reopened), [{ k: 9007199254740999n, v: '20.75' }]);
  await reopened.finishLoad(prepared.TxnId, 'commit');
  assert.deepEqual((await reopened.query('select sum(v) as total from q')).rows, [{ total: '26.00' }]);
});

test('a prepared delete preserves sequence order across commit and restart', async (t) => {
  const path = await directory(t);
  const db = await open(path);
  t.after(() => db.close());
  await db.exec(`create table t(k int, v bigint) unique key(k)
    properties("function_column.sequence_col"="v");
    insert into t values(1,1)`);
  const prepared = await db.streamLoad('t', '1\t10', { mergeType: 'DELETE', twoPhaseCommit: true });
  assert.equal(prepared.Status, 'Success', prepared.Message);
  await db.close();
  const staged = await open(path);
  t.after(() => staged.close());
  assert.deepEqual(await all(staged), [{ k: 1, v: 1 }]);
  await staged.finishLoad(prepared.TxnId, 'commit');
  await staged.close();
  const reopened = await open(path);
  t.after(() => reopened.close());
  await reopened.query('insert into t values(1,9)');
  assert.deepEqual(await all(reopened), []);
  await reopened.query('insert into t values(1,11)');
  assert.deepEqual(await all(reopened), [{ k: 1, v: 11 }]);
});

test('a process exit leaves the last durable commit and releases its directory', async (t) => {
  const path = await directory(t);
  const script = `import { open } from "doris-typescript";const db=await open(process.argv[1]);
    await db.exec('create table t(k int);insert into t values (1);begin;insert into t values (2)');process.exit(0);`;
  await promisify(execFile)(process.execPath, ['--input-type=module', '-e', script, path]);
  const db = await open(path);
  t.after(() => db.close());
  assert.deepEqual(await all(db), [{ k: 1 }]);
});

test('a live writer excludes other processes until killed', async (t) => {
  const path = await directory(t);
  const script = `import { open } from 'doris-typescript';
    const db = await open(process.argv[1]);
    await db.exec('create table t(k int);insert into t values(7)');
    process.on('disconnect', () => process.exit(1));
    process.send('locked');`;
  const child = spawn(process.execPath, ['--input-type=module', '-e', script, path], {
    stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
  });
  const exited = once(child, 'exit');
  try {
    const [status] = await Promise.race([once(child, 'message'), exited]);
    assert.equal(status, 'locked');
    await assert.rejects(open(path), { code: 'STORAGE' });
  } finally {
    child.kill('SIGKILL');
    await exited;
  }
  const db = await open(path);
  t.after(() => db.close());
  assert.deepEqual(await all(db), [{ k: 7 }]);
});

test('snapshot checksum errors release the directory for recovery', async (t) => {
  const path = await directory(t),
    db = await open(path);
  await db.close();
  const file = join(path, 'doris.bin'),
    original = await readFile(file),
    damaged = Buffer.from(original);
  damaged[damaged.length - 1] ^= 1;
  await writeFile(file, damaged);
  await assert.rejects(open(path), /checksum/);
  await writeFile(file, original);
  await (await open(path)).close();
});

test('rolling back a new database restores a usable session', async (t) => {
  const db = await dbFor(t);
  await db.exec('begin;create database scratch;use scratch;create table temporary_table(id int);rollback');
  assert.equal(db.database, 'test');
  assert.deepEqual((await db.query('select * from t')).rows, [{ k: 1, v: 1 }]);
  await assert.rejects(db.query('use scratch'), /Unknown database/);
});
