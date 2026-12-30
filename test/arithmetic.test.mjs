import assert from 'node:assert/strict';
import { test } from 'node:test';
import mysql from 'mysql2/promise';
import { open } from 'doris-typescript';

const value = 4611686014132420617n;
const stock =
  'select warehouse, count(*) as items, sum(qty) as units, sum(qty * price) as cents from stock group by warehouse order by warehouse';

async function inventory(t) {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`create table stock(warehouse varchar(30), qty int, price int) duplicate key(warehouse);
    insert into stock values('Berlin',2147483647,2147483647),('Berlin',2,4),('東京',null,2000)`);
  return db;
}

test('INT products widen before the sum and stay exact in text and prepared MySQL results', async (t) => {
  const db = await inventory(t);
  const actual = await db.query(stock);
  assert.deepEqual(actual.rows, [
    { warehouse: 'Berlin', items: 2, units: 2147483649, cents: value },
    { warehouse: '東京', items: 1, units: null, cents: null },
  ]);
  const server = await db.listen({ httpPort: false });
  const conn = await mysql.createConnection({
    host: '127.0.0.1',
    port: server.mysql.port,
    user: 'root',
    database: db.database,
    supportBigNumbers: true,
    bigNumberStrings: true,
  });
  try {
    for (const op of ['query', 'execute']) {
      const [rows, fields] = await conn[op](stock);
      assert.deepEqual(
        fields.map((f) => f.columnType),
        [253, 8, 8, 8],
      );
      assert.deepEqual(rows, [
        { warehouse: 'Berlin', items: '2', units: '2147483649', cents: String(value) },
        { warehouse: '東京', items: '1', units: null, cents: null },
      ]);
    }
  } finally {
    await conn.end();
    await server.close();
  }
});

test('each arithmetic step promotes one signed width and keeps its output label', async (t) => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`create table limits(a tinyint, b smallint, c int, d int) duplicate key(a);
   insert into limits values(127,32767,2147483647,-2147483648)`);
  const r = await db.query(
    'select a+a as aa, b*b as bb, c-d as cd, c+c as cc, d*d as dd, a+b as ab, (a+a)*b as nested from limits',
  );
  assert.deepEqual(
    r.columns.map((c) => c.type),
    ['SMALLINT', 'INT', 'BIGINT', 'BIGINT', 'BIGINT', 'INT', 'INT'],
  );
  assert.deepEqual(r.rows, [
    {
      aa: 254,
      bb: 1073676289,
      cd: 4294967295,
      cc: 4294967294,
      dd: 4611686018427387904n,
      ab: 32894,
      nested: 8322818,
    },
  ]);
  const repeated = await db.query('select c*c, c*c from limits');
  assert.deepEqual(Object.values(repeated.rows[0]), [value - 8n, value - 8n]);
  assert.deepEqual(
    repeated.columns.map((c) => c.name),
    Object.keys(repeated.rows[0]),
  );
  assert.ok(repeated.columns.every((c) => !c.name.toLowerCase().includes('cast')));
});

test('promoted types flow through subqueries, views, predicates, windows and joins', async (t) => {
  const db = await inventory(t);
  await db.exec('create view v as select warehouse,qty*price as amount from stock');
  const probes = [
    'select sum(amount) as cents from v',
    'select (select sum(qty*price) from stock) as cents',
    'with v2 as (select qty*price as amount from stock) select sum(amount) as cents from v2',
    'select sum(qty*price) over() as cents from stock limit 1',
    'select sum(a.qty*b.price) as cents from stock a join stock b on a.qty=b.qty',
    'select sum(qty*price) as cents from stock where qty*price >= 8',
  ];
  for (const sql of probes) {
    assert.deepEqual((await db.query(sql)).rows, [{ cents: value }], sql);
  }
});

test('temporal, fractional and decimal arithmetic retain the original operand types', async (t) => {
  const db = await inventory(t);
  const rows = (
    await db.query(
      "select cast('2024-02-28' as date) + interval 1 day as tomorrow, cast(2.75 as decimal(8,2)) * qty as money, cast(1.5 as double)*qty as half from stock where qty=2",
    )
  ).rows;
  assert.deepEqual(rows, [{ tomorrow: '2024-02-29', money: '5.50', half: 3 }]);
});
