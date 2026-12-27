import assert from 'node:assert/strict';
import test from 'node:test';
import { open } from 'doris-typescript';

test('batches hold a snapshot while other sessions write and return metadata for empty results', async (t) => {
  const db = await open();
  t.after(() => db.close());
  await db.exec("create table events as select number as n from numbers('number'='25000')");
  let total = 0,
    chunks = 0;
  for await (const { rows, columns } of db.batches('select n from events')) {
    if (chunks === 0) await db.connect().query('truncate table events');
    assert.equal(columns[0].name, 'n');
    total += rows.length;
    chunks++;
  }
  assert.ok(chunks > 1);
  assert.equal(total, 25000);
  const empty = await Array.fromAsync(db.batches('select * from events'));
  assert.equal(empty.length, 1);
  assert.equal(empty[0].columns[0].name, 'n');
  assert.deepEqual(empty[0].rows, []);
});

test('streaming supports bound values, early exit, cancellation and small limits on large series', async (t) => {
  const db = await open();
  t.after(() => db.close());
  const sql = "select number from numbers('number'='10000000') where number>=?";
  assert.deepEqual(await Array.fromAsync(db.stream(sql, [10], { maxRows: 2 })), [
    { number: 10 },
    { number: 11 },
  ]);
  let n = 0;
  for await (const row of db.stream(sql, [0])) {
    assert.equal(row.number, n++);
    if (n === 3) break;
  }
  const controller = new AbortController();
  const iterator = db.stream(sql, [0], { signal: controller.signal });
  assert.equal((await iterator.next()).value.number, 0);
  controller.abort();
  await assert.rejects(iterator.next(), { name: 'AbortError' });
  await assert.rejects(db.stream('create table t(id int)').next(), /single read/);
  assert.deepEqual((await db.query('show tables')).rows, []);
});

test('streaming HTTP query matches the full SQL result and keeps exact numeric text', async (t) => {
  const db = await open();
  t.after(() => db.close());
  const server = await db.listen({ mysqlPort: false });
  const url = 'http://127.0.0.1:' + server.http.port + '/api/query/internal/test';
  const res = await fetch(url, {
    method: 'POST',
    body: JSON.stringify({
      stmt: "select number,cast(7.03 as decimal(12,2))/3 as q from numbers('number'='21000')",
      limit: 2,
    }),
  });
  const text = await res.text();
  assert.match(text, /\[0,2\.343333\]/);
  const { data } = JSON.parse(text);
  assert.equal(data.data.length, 21000);
  assert.deepEqual(data.data.at(-1), [20999, 2.343333]);
});

test('Doris metadata uses SQL types and tracks schema changes and partitions', async (t) => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(
    "create table orders(k int not null, v varchar(20)) unique key(k) partition by range(k) (partition a values less than(100));insert into orders values (1,'yes')",
  );
  const read = async (sql) => (await db.query(sql)).rows;
  assert.deepEqual(
    await read(
      "select column_name,data_type,column_key,is_nullable from information_schema.columns where table_schema=database() and table_name='orders' order by ordinal_position",
    ),
    [
      { column_name: 'k', data_type: 'int', column_key: 'UNI', is_nullable: 'NO' },
      { column_name: 'v', data_type: 'varchar', column_key: '', is_nullable: 'YES' },
    ],
  );
  assert.deepEqual(
    await read("select table_rows,engine from information_schema.tables where table_name='orders'"),
    [{ table_rows: 1, engine: 'Doris' }],
  );
  assert.deepEqual(
    await read("select partition_name from information_schema.partitions where table_name='orders'"),
    [{ partition_name: 'a' }],
  );
  await db.query('use information_schema');
  assert.deepEqual(await read('select column_name from key_column_usage'), [{ column_name: 'k' }]);
});

test('division, null concatenation and partition names use Doris rules', async (t) => {
  const db = await open();
  t.after(() => db.close());
  const r = await db.query(
    "select 7.03/3 as a, 1/2.0 as b, 1.0/0 as z, concat('a',null) as s, auto_partition_name('range','month','2024-02-29') as p",
  );
  assert.deepEqual(r.rows, [{ a: '2.343333', b: '0.5000', z: null, s: null, p: 'p20240201000000' }]);
});
