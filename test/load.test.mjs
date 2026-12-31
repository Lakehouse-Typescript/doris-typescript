import assert from 'node:assert/strict';
import test from 'node:test';
import { gzipSync } from 'node:zlib';
import { SessionContext } from 'datafusion-typescript';
import { MemorySink, writeParquet } from 'datafusion-typescript/files';
import { open } from 'doris-typescript';
async function database(
  t,
  sql = 'create table orders(id int not null, city varchar(24), price decimal(9,2) default 0) unique key(id)',
) {
  const db = await open();
  t.after(() => db.close());
  await db.exec(sql);
  return db;
}
const list = async (db) => (await db.query('select * from orders order by id')).rows;

test('Stream Load rejects entire bad batches and failed labels remain reusable', async (t) => {
  const db = await database(t);
  const label = 'orders_42';
  const data = '1\tHanoi\t10.2\n2\tOslo\toops\n3\tBerlin\t2.51\n';
  const bad = await db.streamLoad('orders', data, { label });
  assert.equal(bad.Status, 'Fail');
  assert.equal(bad.NumberFilteredRows, 1);
  assert.equal(bad.NumberTotalRows, 3);
  assert.deepEqual(await list(db), []);
  const good = await db.streamLoad('orders', data, { label, maxFilterRatio: 1 / 3 });
  assert.equal(good.Status, 'Success');
  assert.equal(good.NumberLoadedRows, 2);
  assert.equal(good.NumberFilteredRows, 1);
  const repeated = await db.streamLoad('orders', '2\tX\t55', { label });
  assert.equal(repeated.Status, 'Label Already Exists');
  assert.equal(repeated.ExistingJobStatus, 'FINISHED');
  assert.deepEqual(await list(db), [
    { id: 1, city: 'Hanoi', price: '10.20' },
    { id: 3, city: 'Berlin', price: '2.51' },
  ]);
  assert.equal((await db.query("show stream load where label='orders_42'")).rows[0].LoadedRows, 2);
});

test('filter ratio accepts the exact limit after excluding unselected rows', async (t) => {
  const db = await database(t, 'create table orders(id int) duplicate key(id)');
  const data = 'bad\n'.repeat(29) + '1\n'.repeat(71) + '0\n';
  const options = { where: 'id > 0', maxFilterRatio: 0.29 };
  const over = await db.streamLoad('orders', data + 'bad\n', options);
  assert.equal(over.Status, 'Fail');
  const at = await db.streamLoad('orders', data, options);
  assert.equal(at.Status, 'Success', at.Message);
  assert.equal(at.NumberFilteredRows, 29);
  assert.equal(at.NumberUnselectedRows, 1);
  assert.equal(at.NumberLoadedRows, 71);
  assert.equal((await list(db)).length, 71);
});

test('CSV names, custom separators, quoted fields, embedded newlines, escapes and NULL', async (t) => {
  const db = await database(t);
  const r = await db.streamLoad(
    'orders',
    'id||city||price\r\n1||"M||N"||2.51\r\n2||"quoted ""text""\n!"||1\r\n3||\\N||2\r\n',
    { format: 'csv_with_names', columnSeparator: '||', enclose: '"' },
  );
  assert.equal(r.Status, 'Success', r.Message);
  assert.deepEqual(await list(db), [
    { id: 1, city: 'M||N', price: '2.51' },
    { id: 2, city: 'quoted "text"\n!', price: '1.00' },
    { id: 3, city: null, price: '2.00' },
  ]);
  const next = await db.streamLoad('orders', gzipSync('4\x01Paris\x013.4\n'), {
    columnSeparator: '\\x01',
    compression: 'gzip',
  });
  assert.equal(next.Status, 'Success', next.Message);
  assert.equal((await list(db))[3].price, '3.40');
});

test('JSON lines, outer arrays and paths project fields and honor defaults', async (t) => {
  const db = await database(t);
  const r = await db.streamLoad('orders', '{"id":1,"city":"Paris"}\nnope\n{"id":2,"price":10.5}', {
    format: 'json',
    maxFilterRatio: 0.4,
  });
  assert.equal(r.Status, 'Success', r.Message);
  assert.equal(r.NumberLoadedRows, 2);
  assert.equal(r.NumberFilteredRows, 1);
  const nested = await db.streamLoad(
    'orders',
    JSON.stringify({ data: [{ order: { number: 3, place: 'Kyoto', prices: [3.75] } }] }),
    {
      format: 'json',
      stripOuterArray: true,
      jsonRoot: '$.data',
      jsonPaths: ['$.order.number', '$.order.place', '$.order.prices[0]'],
    },
  );
  assert.equal(nested.Status, 'Success', nested.Message);
  assert.deepEqual(await list(db), [
    { id: 1, city: 'Paris', price: '0.00' },
    { id: 2, city: null, price: '10.50' },
    { id: 3, city: 'Kyoto', price: '3.75' },
  ]);
});

test('JSON numeric lexemes keep large ids and decimals exact', async (t) => {
  const db = await database(t, 'create table orders(id bigint, amount decimal(35,9)) unique key(id)');
  const r = await db.streamLoad(
    'orders',
    '[{"id":9007199254740993,"amount":12345678901234567890.012345678}]',
    { format: 'json', stripOuterArray: true, numAsString: true },
  );
  assert.equal(r.Status, 'Success', r.Message);
  assert.deepEqual(await list(db), [{ id: 9007199254740993n, amount: '12345678901234567890.012345678' }]);
});

test('temporary source columns, transforms, filters and partial updates', async (t) => {
  const db = await database(t);
  const r = await db.streamLoad('orders', '1,oslo,0.5\n2,rome,12.42\n3,lima,4.95', {
    columns: 'id,raw,price,city=upper(raw)',
    where: 'price>=1',
    columnSeparator: ',',
  });
  assert.equal(r.Status, 'Success', r.Message);
  assert.equal(r.NumberUnselectedRows, 1);
  const update = await db.streamLoad('orders', '2\t20', { columns: 'id,price', partialColumns: true });
  assert.equal(update.Status, 'Success', update.Message);
  assert.deepEqual(await list(db), [
    { id: 2, city: 'ROME', price: '20.00' },
    { id: 3, city: 'LIMA', price: '4.95' },
  ]);
  const merge = await db.streamLoad('orders', '2\tRome\t0\n4\tLyon\t4', {
    mergeType: 'MERGE',
    delete: 'price=0',
  });
  assert.equal(merge.Status, 'Success', merge.Message);
  assert.deepEqual(
    (await list(db)).map((r) => r.id),
    [3, 4],
  );
  const del = await db.streamLoad('orders', '3', { columns: 'id', mergeType: 'DELETE' });
  assert.equal(del.Status, 'Success', del.Message);
  assert.deepEqual(await list(db), [{ id: 4, city: 'Lyon', price: '4.00' }]);
});

test('Parquet ingestion uses field names, respects types and closes readers', async (t) => {
  const db = await database(t);
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  const data = ctx.fromRows([
    { price: 0.25, id: 7, city: 'Tokyo' },
    { price: 2.5, id: 8, city: 'Manila' },
  ]);
  const sink = new MemorySink();
  await writeParquet(sink, data.schema, data.batches());
  const r = await db.streamLoad('orders', sink.bytes(), { format: 'parquet' });
  assert.equal(r.Status, 'Success', r.Message);
  assert.deepEqual(await list(db), [
    { id: 7, city: 'Tokyo', price: '0.25' },
    { id: 8, city: 'Manila', price: '2.50' },
  ]);
});

test('two phase preparation reserves a label, and commit and abort change visibility atomically', async (t) => {
  const db = await database(t);
  const prepared = await db.streamLoad('orders', [{ id: 1, city: 'Paris' }], {
    twoPhaseCommit: true,
    label: 'batch_a',
  });
  assert.equal(prepared.Status, 'Success');
  assert.equal(prepared.TwoPhaseCommit, 'true');
  assert.deepEqual(await list(db), []);
  assert.equal(
    (await db.streamLoad('orders', [{ id: 1 }], { label: 'batch_a' })).ExistingJobStatus,
    'RUNNING',
  );
  await db.finishLoad(prepared.TxnId, 'commit');
  assert.equal((await list(db)).length, 1);
  const aborted = await db.streamLoad('orders', [{ id: 2 }], { twoPhaseCommit: true, label: 'batch_b' });
  await db.finishLoad(aborted.Label, 'abort');
  assert.equal((await list(db)).length, 1);
  assert.equal((await db.streamLoad('orders', [{ id: 2 }], { label: 'batch_b' })).Status, 'Success');
  await assert.rejects(db.finishLoad('batch_b', 'commit'), /Unknown prepared/);
});

test('a prepared batch preserves intervening writes and reports conflicts', async (t) => {
  const db = await database(t);
  const prepared = await db.streamLoad('orders', [{ id: 1 }], { twoPhaseCommit: true });
  await db.insert('orders', [{ id: 3 }]);
  await assert.rejects(db.finishLoad(prepared.TxnId, 'commit'), (e) => e.code === 'CONFLICT');
  await db.finishLoad(prepared.TxnId, 'abort');
  assert.deepEqual(
    (await list(db)).map((r) => r.id),
    [3],
  );
});

test('many simultaneous retries publish a single batch per database', async (t) => {
  const db = await database(
    t,
    'create table orders (id int) duplicate key(id);create database shop;create table shop.orders like orders',
  );
  const answers = await Promise.all(
    Array.from({ length: 20 }, () => db.streamLoad('orders', '1\n2', { label: 'common' })),
  );
  assert.equal(answers.filter((r) => r.Status === 'Success').length, 1);
  assert.equal(answers.filter((r) => r.Status === 'Label Already Exists').length, 19);
  assert.equal((await db.streamLoad('orders', '3', { label: 'common', database: 'shop' })).Status, 'Success');
  assert.equal((await list(db)).length, 2);
  assert.deepEqual((await db.query('select * from shop.orders')).rows, [{ id: 3 }]);
});

test('invalid load options fail atomically', async (t) => {
  const db = await database(t);
  for (const [data, o] of [
    ['1\tx\t5', { maxFilterRatio: -1 }],
    ['1\tx\t5', { partitions: ['bad'] }],
    ['{}', { format: 'json', stripOuterArray: true }],
    ['1,x,3', { columnSeparator: '' }],
    ['1\t"bad\t5', { enclose: '"' }],
    ['1\tx\t3', { label: 'bad label' }],
    ['1\tx\t3', { format: 'unknown' }],
    ['1\tx\t3', { mergeType: 'MERGE' }],
  ]) {
    assert.equal((await db.streamLoad('orders', data, o)).Status, 'Fail');
  }
  assert.deepEqual(await list(db), []);
});

test('WHERE and MERGE evaluate mapped values and keep user columns that share internal names', async (t) => {
  const db = await database(
    t,
    'create table orders(id int,city varchar(15),__row int,__remove int) unique key(id)',
  );
  const columns = 'id,raw,__row,__remove,city=upper(raw)';
  const loaded = await db.streamLoad('orders', '1\toslo\t80\t9\n2\trome\t90\t7', {
    columns,
    where: "city='OSLO'",
  });
  assert.equal(loaded.Status, 'Success', loaded.Message);
  assert.equal(loaded.NumberUnselectedRows, 1);
  assert.deepEqual(await list(db), [{ id: 1, city: 'OSLO', __row: 80, __remove: 9 }]);
  const merged = await db.streamLoad('orders', '1\tdrop\t80\t0\n2\trome\t90\t7', {
    columns,
    mergeType: 'MERGE',
    delete: "city='DROP'",
  });
  assert.equal(merged.Status, 'Success', merged.Message);
  assert.deepEqual(await list(db), [{ id: 2, city: 'ROME', __row: 90, __remove: 7 }]);
});
