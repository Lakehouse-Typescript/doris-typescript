import assert from 'node:assert/strict';
import test from 'node:test';
import { open } from 'doris-typescript';

async function setup(t, partition = '') {
  const db = await open();
  t.after(() => db.close());
  await db.query(`create table events(id int, v bigint, state string default 'fresh') unique key(id)
    ${partition} properties("function_column.sequence_col"="v")`);
  return db;
}

async function remove(db, data, options = {}) {
  const r = await db.streamLoad('events', data, { mergeType: 'DELETE', columns: 'id,v', ...options });
  assert.equal(r.Status, 'Success', r.Message);
  return r.TxnId;
}

const rows = async (db) => (await db.query('select * from events order by id')).rows;

test('MERGE orders deletes and updates in the same load, even for an unseen key', async (t) => {
  const db = await setup(t);
  await db.query("insert into events values (1,5,'old'),(3,11,'live')");
  const r = await db.streamLoad('events', '1\t10\tdrop\n1\t9\tlate\n2\t10\tdrop\n2\t7\tlate\n3\t8\tdrop', {
    mergeType: 'MERGE',
    delete: "state='drop'",
  });
  assert.equal(r.Status, 'Success', r.Message);
  assert.equal(r.NumberLoadedRows, 5);
  assert.deepEqual(await rows(db), [{ id: 3, v: 11, state: 'live' }]);
  await db.query("insert into events values(1,10,'equal'),(2,11,'new')");
  assert.deepEqual(await rows(db), [
    { id: 1, v: 10, state: 'equal' },
    { id: 2, v: 11, state: 'new' },
    { id: 3, v: 11, state: 'live' },
  ]);
});

test('older deletes and upserts cannot lower a sequence across loads or SQL deletes', async (t) => {
  const db = await setup(t);
  await remove(db, '1\t9007199254740993\n2\t0');
  await remove(db, '1\t7');
  await db.insert('events', [
    { id: 1, v: 9007199254740992n },
    { id: 2, v: null },
  ]);
  assert.deepEqual(await rows(db), []);
  await db.exec("insert into events values(1,9007199254740994,'new'); delete from events where id=1");
  const late = await db.streamLoad('events', '1\t9007199254740993\tlate');
  assert.equal(late.Status, 'Success', late.Message);
  assert.deepEqual(await rows(db), []);
});

test('partial writes after deletion inherit only the sequence', async (t) => {
  const db = await setup(t);
  await db.query("insert into events values(1,1,'old')");
  await remove(db, '1\t10');
  await db.insert('events', [{ id: 1 }], { partial: true });
  assert.deepEqual(await rows(db), [{ id: 1, v: 10, state: 'fresh' }]);
});

test('a stale partial update needs no new payload and cannot reject other updates', async (t) => {
  const db = await setup(t);
  await db.exec(`alter table events modify column state string not null;
    insert into events values(2,1,'live')`);
  await remove(db, '1\t10');
  const options = { columns: 'id,v', partialColumns: true };
  const mixed = await db.streamLoad('events', '1\t9\n2\t11', options);
  assert.equal(mixed.Status, 'Success', mixed.Message);
  assert.equal(mixed.NumberFilteredRows, 0);
  assert.deepEqual(await rows(db), [{ id: 2, v: 11, state: 'live' }]);
  const newer = await db.streamLoad('events', '1\t11', options);
  assert.equal(newer.Status, 'Fail');
  assert.match(newer.Message, /Required column state/);
});

test('a renamed or converted sequence keeps ordering until a different column is selected', async (t) => {
  const db = await setup(t);
  await remove(db, '1\t300');
  await db.exec('alter table events rename column v to version; alter table events rename column id to k');
  await assert.rejects(db.query('alter table events modify column version tinyint'), /TINYINT/);
  await db.exec(`alter table events modify column version int;
    insert into events values(1,299,'late')`);
  assert.deepEqual((await db.query('select * from events')).rows, []);
  await db.exec(`alter table events add column newer int;
    alter table events set ("function_column.sequence_col"="newer");
    insert into events values(1,1,'new',1)`);
  assert.deepEqual((await db.query('select state from events')).rows, [{ state: 'new' }]);
});

test('aborts, failed loads and rollbacks leave the last committed delete intact', async (t) => {
  const db = await setup(t);
  await remove(db, '1\t10\n2\t10');
  const txn = await remove(db, '1\t20', { twoPhaseCommit: true });
  await db.finishLoad(txn, 'abort');
  const failed = await db.streamLoad('events', '2\t30\tnew\n2\tbad\tinvalid');
  assert.equal(failed.Status, 'Fail');
  await db.exec("begin; insert into events values(2,30,'new'); rollback");
  await db.query("insert into events values(1,15,'accepted'),(2,9,'late')");
  assert.deepEqual(await rows(db), [{ id: 1, v: 15, state: 'accepted' }]);
});

test('partition resets clear only their own delete history and LIKE starts empty', async (t) => {
  const db = await setup(t, 'partition by list(id) (partition a values in (1), partition b values in (2))');
  await remove(db, '1\t10\n2\t10');
  await db.exec(`create table copy like events;
    insert into copy values(2,1,'copy');
    truncate table events partition(a);
    insert into events values(1,1,'restored'),(2,1,'late')`);
  assert.deepEqual((await db.query('select id from copy')).rows, [{ id: 2 }]);
  assert.deepEqual(await rows(db), [{ id: 1, v: 1, state: 'restored' }]);
  await db.exec(`alter table events drop partition b;
    alter table events add partition b values in (2);
    insert into events values(2,1,'restored')`);
  assert.equal((await rows(db)).length, 2);
  await remove(db, '1\t20\n2\t20');
  await db.query("insert overwrite table events values(1,1,'reloaded')");
  assert.deepEqual(await rows(db), [{ id: 1, v: 1, state: 'reloaded' }]);
});
