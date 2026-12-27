import test from 'node:test';
import assert from 'node:assert/strict';
import { open } from 'doris-typescript';

async function dbFor(t, sql) {
  const db = await open();
  t.after(() => db.close());
  await db.exec(sql);
  return db;
}
const rows = async (db, sql) => (await db.query(sql)).rows;
const names = async (db) => (await rows(db, 'show partitions from sales')).map((p) => p.PartitionName).sort();

test('auto range creates only partitions committed by a successful batch', async (t) => {
  const db = await dbFor(
    t,
    `create table sales (d date not null, n int not null) duplicate key(d)
    auto partition by range(date_trunc(d,'month')) () distributed by hash(d) buckets 2`,
  );
  assert.deepEqual(await names(db), []);
  await assert.rejects(db.exec("insert into sales values ('2024-03-01',1),('2024-02-30',1)"));
  assert.deepEqual(await names(db), []);
  await db.exec("insert into sales values ('2024-02-29',2),('2024-01-31',1),('2024-02-01',3)");
  assert.deepEqual(await names(db), ['p20240101000000', 'p20240201000000']);
  assert.deepEqual(await rows(db, 'select s.n from sales partition(p20240201000000) s order by n'), [
    { n: 2 },
    { n: 3 },
  ]);
  assert.deepEqual(
    await rows(
      db,
      'select a.n as x,b.n as y from sales partition(p20240101000000) a join sales partition(p20240201000000) b on b.n=a.n+1',
    ),
    [{ x: 1, y: 2 }],
  );
  await db.exec('alter table sales drop partition p20240201000000');
  assert.deepEqual(await names(db), ['p20240101000000']);
  const r = await db.streamLoad('sales', '2024-02-10\t5\n2025-01-01\t7');
  assert.equal(r.Status, 'Success', r.Message);
  assert.deepEqual(await names(db), ['p20240101000000', 'p20240201000000', 'p20250101000000']);
  await assert.rejects(db.query('select * from sales partition(unknown)'), /partition/);
});

test('automatic list names retain case and encode punctuation, Unicode and NULL', async (t) => {
  const db = await dbFor(
    t,
    `create table sales (region varchar(24), n int) duplicate key(region) auto partition by list(region) ();
    insert into sales values ('Hanoi',1),('New York',2),(NULL,3),('中',4),('Hanoi',5)`,
  );
  assert.deepEqual(await names(db), ['p4e2d1', 'pHanoi5', 'pNew20York8', 'pX']);
  assert.deepEqual(await rows(db, 'select sum(n) as n from sales partition(pHanoi5,pX)'), [{ n: 9 }]);
  await db.query('truncate table sales partition(pHanoi5)');
  assert.deepEqual(await rows(db, 'select n from sales order by n'), [{ n: 2 }, { n: 3 }, { n: 4 }]);
});

test('batch range partitions use half-open boundaries and clip the final interval', async (t) => {
  const db = await dbFor(
    t,
    `create table sales(k int) partition by range(k)(from (0) to (10) interval 3);
    insert into sales select number from numbers('number'='10')`,
  );
  assert.deepEqual(
    (await rows(db, 'show partitions from sales')).map((r) => r.Rows),
    [3, 3, 3, 1],
  );
  await assert.rejects(db.query('insert into sales values(10)'), /partition/);
  await db.exec(`create table monthly(d date) partition by range(d)(from ('2024-01-01') to ('2024-04-01') interval 1 month);
    insert into monthly values('2024-02-29')`);
  assert.deepEqual(await rows(db, 'select * from monthly partition(p_202402)'), [{ d: '2024-02-29' }]);
});

test('auto range rejects invalid precision and nullable keys', async (t) => {
  const db = await dbFor(t, 'select 1');
  for (const sql of [
    "create table a(d date) auto partition by range(date_trunc(d,'day'))()",
    "create table a(d date not null) auto partition by range(date_trunc(d,'hour'))()",
    "create table a(d datetime not null) auto partition by range(date_trunc(d,'week'))()",
    'create table a(d int) partition by range(d)(from (0) to (10) interval 0)',
  ])
    await assert.rejects(db.query(sql));
});

test('multi-column range boundaries with a MAXVALUE suffix round trip through SHOW CREATE', async (t) => {
  const db = await dbFor(
    t,
    `create table sales(y int,m int,v int) duplicate key(y,m)
    partition by range(y,m) (partition early values less than (2024,MAXVALUE),partition rest values less than MAXVALUE);
    insert into sales values(2024,12,1),(2025,1,2)`,
  );
  const sql = (await rows(db, 'show create table sales'))[0]['Create Table'];
  await db.query(sql.replace('`sales`', '`restored`'));
  await db.query('insert into restored select * from sales');
  assert.deepEqual(await rows(db, 'select v from restored partition(early)'), [{ v: 1 }]);
  assert.deepEqual(await rows(db, 'select v from restored partition(rest)'), [{ v: 2 }]);
});
