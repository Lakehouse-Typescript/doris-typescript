import test from 'node:test';
import assert from 'node:assert/strict';
import { Doris, DorisError, open } from 'doris-typescript';

const rows = async (db, sql, params) => (await db.query(sql, params)).rows;
async function database(t, sql) {
  const db = await open();
  t.after(() => db.close());
  if (sql) await db.exec(sql);
  return db;
}

test('duplicate tables retain every row and aggregate with exact decimals', async (t) => {
  const db = await database(
    t,
    `CREATE DATABASE shop; USE shop;
    CREATE TABLE sales(day DATE NOT NULL, city VARCHAR(10), price DECIMAL(14,2))
    ENGINE=OLAP DUPLICATE KEY(day) DISTRIBUTED BY HASH(day) BUCKETS 3 PROPERTIES ("replication_num"="1");
    INSERT INTO sales VALUES('2024-01-01','Zürich',10.10),('2024-01-01','Zürich',2.25),('2024-01-02','Hanoi',19.95);`,
  );
  assert.deepEqual(
    await rows(
      db,
      'SELECT city, SUM(price) AS revenue, AVG(price) AS mean_price, count(*) AS n FROM sales GROUP BY city ORDER BY revenue DESC',
    ),
    [
      { city: 'Hanoi', revenue: '19.95', mean_price: '19.9500', n: 1 },
      { city: 'Zürich', revenue: '12.35', mean_price: '6.1750', n: 2 },
    ],
  );
  assert.equal((await rows(db, 'SELECT COUNT(*) FROM internal.shop.sales'))[0]['count(*)'], 3);
  assert.deepEqual(await rows(db, 'SHOW TABLES'), [{ Tables_in_shop: 'sales' }]);
  assert.equal((await rows(db, 'DESC sales'))[0].Key, 'true');
  assert.match((await rows(db, 'SHOW CREATE TABLE sales'))[0]['Create Table'], /DUPLICATE KEY.*day/);
});

test('unique full replacements apply defaults and partial replacements preserve missing fields', async (t) => {
  const db = await database(
    t,
    `create table users(id bigint not null, name varchar(60), points int default '4') unique key(id);
    insert into users values (1,'Ada',10),(1,'Bo',11);
    insert into users(id,name) values(1,'Cyd')`,
  );
  assert.deepEqual(await rows(db, 'select * from users'), [{ id: 1, name: 'Cyd', points: 4 }]);
  await db.exec('set enable_unique_key_partial_update=true;insert into users(id,points) values(1,91)');
  await db.insert('users', [{ id: 1, name: null }], { partial: true });
  assert.deepEqual(await rows(db, 'select * from users'), [{ id: 1, name: null, points: 91 }]);
  await assert.rejects(db.insert('users', [{ points: 2 }], { partial: true }), /Missing key/);
  await assert.rejects(db.query('update users set id=2 where id=1'), /key column/);
  assert.equal(
    (await db.query('UPDATE users SET points=points+?, name=? WHERE id=?', [9, 'Di', 1])).affectedRows,
    1,
  );
  assert.deepEqual(await rows(db, 'select * from users'), [{ id: 1, name: 'Di', points: 100 }]);
  assert.equal((await db.query('DELETE FROM users WHERE id=?', [1])).affectedRows, 1);
});

test('partial updates distinguish omitted keys from explicit SQL nulls', async (t) => {
  const db = await database(
    t,
    "create table users(id int, label string) unique key(id); insert into users values (null,'initial')",
  );
  await assert.rejects(
    db.insert(
      'users',
      [
        { id: 1, label: 'first' },
        { id: undefined, label: 'second' },
      ],
      { partial: true },
    ),
    /Missing key column id/,
  );
  assert.deepEqual(await rows(db, 'select * from users'), [{ id: null, label: 'initial' }]);
  await db.insert('users', [{ id: null, label: 'updated' }], { partial: true });
  assert.deepEqual(await rows(db, 'select * from users'), [{ id: null, label: 'updated' }]);
});

test('composite unique keys and sequence order also apply to batch updates', async (t) => {
  const db = await database(
    t,
    `create table statuses (id int, region varchar(20), v bigint, status string)
    unique key(id,region) distributed by hash(id) buckets auto properties("function_column.sequence_col"="v");
    insert into statuses values(1,'x',3,'new'),(1,'x',1,'old'),(1,'y',1,'ok'),(1,null,10,'A'),(1,null,11,'B')`,
  );
  await db.insert('statuses', [{ id: 1, region: 'x', v: 3, status: 'equal' }]);
  await assert.rejects(
    db.insert('statuses', [{ id: 2, region: 'x', v: undefined, status: 'new' }]),
    /sequence/,
  );
  await assert.rejects(db.query("insert into statuses(id,region,status) values(1,'x','lost')"), /sequence/);
  assert.deepEqual(await rows(db, 'select region,status from statuses order by region'), [
    { region: null, status: 'B' },
    { region: 'x', status: 'equal' },
    { region: 'y', status: 'ok' },
  ]);
});

test('aggregate reducers merge across batches, skip nullable values and apply replacement in order', async (t) => {
  const db = await database(
    t,
    `CREATE TABLE measures (id INT, total DECIMAL(20,3) SUM, peak INT MAX, low INT MIN, gender CHAR(1) REPLACE, note STRING REPLACE_IF_NOT_NULL)
    AGGREGATE KEY(id) DISTRIBUTED BY HASH(id);
    INSERT INTO measures VALUES (1,0.1,4,4,'a','hello'),(1,0.2,5,2,'b','last'),(2,null,null,null,null,null);
    INSERT INTO measures VALUES(1,null,null,3,null,null),(2,0.0005,1,1,null,null)`,
  );
  assert.deepEqual(await rows(db, 'select * from measures order by id'), [
    { id: 1, total: '0.300', peak: 5, low: 2, gender: null, note: 'last' },
    { id: 2, total: '0.001', peak: 1, low: 1, gender: null, note: null },
  ]);
  await assert.rejects(db.query('UPDATE measures SET peak=1'), /UNIQUE/);
  await assert.rejects(db.query('DELETE FROM measures WHERE peak=5'), /key predicates/);
  await db.query('delete from measures where id=1');
  assert.deepEqual(await rows(db, 'select id from measures'), [{ id: 2 }]);
});

test('bitmap and HLL value aggregation keeps distinct values across overlapping batches', async (t) => {
  const db = await database(
    t,
    `create table visitors(day date, ids bitmap bitmap_union, people hll hll_union) aggregate key(day);
    insert into visitors values('2025-08-01',to_bitmap(3),hll_hash('a')),('2025-08-01',to_bitmap(9),hll_hash('b')),('2025-08-01',to_bitmap(3),hll_hash('a'));
    insert into visitors values('2025-08-02',to_bitmap(9),hll_hash('b'))`,
  );
  assert.deepEqual(
    await rows(db, 'select bitmap_union_count(ids) as n,hll_union_agg(people) as users from visitors'),
    [{ n: 2, users: 2 }],
  );
  assert.deepEqual(
    await rows(
      db,
      'select bitmap_to_string(ids) as ids, bitmap_contains(ids,9) as seen from visitors order by day',
    ),
    [
      { ids: '3,9', seen: true },
      { ids: '9', seen: true },
    ],
  );
});

test('strict type limits, rounding and atomic failure', async (t) => {
  const db = await database(
    t,
    'create table typed(i tinyint not null, v varchar(3), d date, x decimal(5,2), ts datetime(6), b boolean) duplicate key(i)',
  );
  await db.query("insert into typed values(127,'猫','2024-02-29',-1.235,'2024-02-29 12:34:56.123456',true)");
  for (const s of [
    "(128,'x',NULL,0,NULL,0)",
    "(1,'猫猫',NULL,0,NULL,0)",
    "(1,'x','2025-02-29',0,NULL,0)",
    "(1,'x',NULL,999.999,NULL,0)",
    '(NULL,NULL,NULL,NULL,NULL,NULL)',
  ]) {
    await assert.rejects(
      db.query("insert into typed values(2,'ok',null,null,null,null)," + s),
      (e) => e instanceof DorisError && e.code === 'DATA',
    );
  }
  assert.deepEqual(await rows(db, 'select * from typed'), [
    { i: 127, v: '猫', d: '2024-02-29', x: '-1.24', ts: '2024-02-29 12:34:56.123456', b: true },
  ]);
});

test('64-bit and 128-bit integers preserve distinct identities beyond Number precision', async (t) => {
  const db = await database(
    t,
    `create table big(id bigint, amount largeint) unique key(id);
    insert into big values (9223372036854775807,170141183460469231731687303715884105727),(-9223372036854775808,-170141183460469231731687303715884105728)`,
  );
  assert.deepEqual(await rows(db, 'select * from big order by id'), [
    { id: -9223372036854775808n, amount: '-170141183460469231731687303715884105728' },
    { id: 9223372036854775807n, amount: '170141183460469231731687303715884105727' },
  ]);
  await assert.rejects(db.query('insert into big values(9223372036854775808,1)'), /BIGINT/);
  await assert.rejects(
    db.query('insert into big values(0,170141183460469231731687303715884105728)'),
    /LARGEINT/,
  );
});

test('arbitrary JSON, arrays, maps and structs round trip through the typed projection', async (t) => {
  const db = await database(
    t,
    'create table nested(id int, props json, items array<int>, tags map<string,int>, addr struct<city:string,n:int>) duplicate key(id)',
  );
  await db.insert('nested', [
    {
      id: 1,
      props: { event: 'open', data: [4] },
      items: [1, null, 3],
      tags: { a: 5 },
      addr: { city: 'Oslo', n: 7 },
    },
  ]);
  assert.deepEqual(
    await rows(
      db,
      "SELECT get_json_string(props,'$.event') AS event,get_json_int(props,'$.data[0]') AS n, array_sum(items) AS total, tags, addr FROM nested",
    ),
    [{ event: 'open', n: 4, total: 4, tags: new Map([['a', 5]]), addr: { city: 'Oslo', n: 7 } }],
  );
  await assert.rejects(db.insert('nested', [{ id: 2, props: 'not JSON' }]), /JSON/);
});

test('partitions route boundary values and scope overwrites, truncation and deletes', async (t) => {
  const db = await database(
    t,
    `create table t (d date, n int) duplicate key(d)
    partition by range(d) (partition a values less than ('2024-02-01'),partition b values [('2024-02-01'),('2024-03-01')))
    distributed by hash(d) buckets 1;
    insert into t values ('2024-01-31',1),('2024-02-01',2)`,
  );
  await assert.rejects(db.query("insert into t values ('2024-03-01',3)"), /partition/);
  await assert.rejects(
    db.query("insert overwrite table t partition(a) values ('2024-02-02',1)"),
    /partition/,
  );
  await db.query("insert overwrite table t partition(a) values ('2024-01-05',5)");
  assert.deepEqual(
    (await rows(db, 'show partitions from t')).map((p) => [p.PartitionName, p.Rows]),
    [
      ['a', 1],
      ['b', 1],
    ],
  );
  await db.query('truncate table t partition(b)');
  await db.query('alter table t add partition c values less than (maxvalue)');
  await db.query("insert into t values ('2024-06-01',8)");
  await db.query('alter table t drop partition a');
  assert.deepEqual(await rows(db, 'select * from t'), [{ d: '2024-06-01', n: 8 }]);
  const sql = (await rows(db, 'show create table t'))[0]['Create Table'];
  await db.query(sql.replace('CREATE TABLE `t`', 'CREATE TABLE `t2`'));
  await assert.rejects(db.query("insert into t2 values('2024-01-30',1)"), /partition/);
});

test('list partition values, including multiple columns, reject overlap and unmatched data', async (t) => {
  const db = await database(
    t,
    `create table regions(city varchar(20), code int, n int) duplicate key(city,code)
    partition by list(city,code)(partition eu values in (('Oslo',1),('Berlin',2)),partition apac values in (('Tokyo',3)));
    insert into regions values('Oslo',1,3),('Tokyo',3,4)`,
  );
  await assert.rejects(db.query("insert into regions values ('Oslo',2,7)"), /partition/);
  await assert.rejects(
    db.query("alter table regions add partition more values in (('Berlin',2))"),
    /Duplicate partition/,
  );
  await db.exec('delete from regions partition(eu) where n>0');
  assert.deepEqual(await rows(db, 'select city from regions'), [{ city: 'Tokyo' }]);
});

test('catalog rejects invalid definitions before publication', async (t) => {
  const db = await database(t);
  for (const stmt of [
    'create table t(a int,b int) unique key(b)',
    'create table t(a int,a int)',
    'create table t(a int,b int) aggregate key(a)',
    'create table t(a int,b int sum) duplicate key(a)',
    'create table t(a int,b string sum) aggregate key(a)',
    'create table t(a int,b int) unique key(a) distributed by hash(b)',
    'create table t(a int,b int) unique key(a) distributed by random',
    'create table t(a int) distributed by hash(a) buckets 0',
    'create table t(a float) unique key(a)',
    'create table t(a int,b decimal(7,8))',
    'create table t(a int,b datetime(7))',
    'create table t(a int) partition by range(a)(partition lo values less than (5), partition hi values less than (4))',
    'create table t(a int) engine=hive',
  ])
    await assert.rejects(db.query(stmt), DorisError, stmt);
  assert.deepEqual(await rows(db, 'show tables'), []);
});

test('schema changes, LIKE and CTAS keep data independent', async (t) => {
  const db = await database(
    t,
    `create table original(id int, note string) unique key(id);
    insert into original values (1,'abc');alter table original add column score int not null default 3;
    alter table original rename column id k;alter table original rename to first_table;
    create table duplicate_schema like first_table;insert into duplicate_schema select * from first_table;
    create table totals as select k, sum(score) AS total from first_table group by k;
    alter table first_table drop column note;alter table first_table modify column score bigint`,
  );
  assert.deepEqual(await rows(db, 'select * from first_table'), [{ k: 1, score: 3 }]);
  assert.deepEqual(await rows(db, 'select * from duplicate_schema'), [{ k: 1, note: 'abc', score: 3 }]);
  assert.deepEqual(await rows(db, 'select * from totals'), [{ k: 1, total: 3 }]);
  await assert.rejects(db.query('alter table first_table drop column k'));
  assert.deepEqual(await rows(db, "SHOW TABLES LIKE 'first%'"), [{ Tables_in_test: 'first_table' }]);
});

test('views resolve the defining database, track changes and reject recursion', async (t) => {
  const db = await database(
    t,
    `create database other; create table x(k int);insert into x values (4);
    create view v as select k*2 as twice from x;use other;create table x(k int);insert into x values(11);insert into test.x values(5);`,
  );
  assert.deepEqual(await rows(db, 'select * from test.v order by twice'), [{ twice: 8 }, { twice: 10 }]);
  await assert.rejects(db.query('create or replace view test.v as select * from test.v'), /recursive/i);
  assert.equal((await rows(db, 'select count(*) as n from test.v'))[0].n, 2);
});

test('script parsing treats quoted question marks, semicolons and comments as data', async (t) => {
  const db = await database(
    t,
    "create table t(id int, s string);/* ;? */ insert into t values(1,'a;?');-- ;\n# ;\n",
  );
  const q = db.prepare("select s, '?' as mark from t where id=?");
  assert.deepEqual((await q.query([1])).rows, [{ s: 'a;?', mark: '?' }]);
  await assert.rejects(q.query([]), /Missing SQL parameter/);
  await assert.rejects(q.query([1, 2]), /Too many/);
  await assert.rejects(db.query('select 1;select 2'), /exactly one/);
  const s = "it's a \\ ; ? /* literal */";
  assert.deepEqual(await rows(db, 'SELECT ? AS msg', [s]), [{ msg: s }]);
  q.close();
  await assert.rejects(q.query([1]), /closed/);
  await assert.rejects(db.query("select 'unfinished"), /Unterminated/);
  await assert.rejects(db.query('select 1 /*'), /Unterminated/);
});

test('joins, correlated filters, grouping, windows, explain and limits', async (t) => {
  const db = await database(
    t,
    `create table a as select number as id, number % 2 as team from numbers('number'='8');
    create table b(team int, city varchar(10)) unique key(team);insert into b values (0,'Hanoi'),(1,'Oslo')`,
  );
  assert.deepEqual(
    await rows(
      db,
      `with stats as (select b.city,sum(a.id) as total from a join b on a.team=b.team group by b.city)
    select city,total,rank() over (order by total desc) as position from stats order by position`,
    ),
    [
      { city: 'Oslo', total: 16, position: 1 },
      { city: 'Hanoi', total: 12, position: 2 },
    ],
  );
  assert.deepEqual(
    await rows(
      db,
      'select id from a where exists (select 1 from b where b.team=a.team) order by id limit 2,2',
    ),
    [{ id: 2 }, { id: 3 }],
  );
  assert.ok((await rows(db, 'explain select * from a')).length > 0);
  assert.equal((await db.query('select * from a', [], { maxRows: 0 })).rows.length, 0);
  await assert.rejects(db.query('select * from a', [], { signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
});

test('scalar expressions follow Doris date, decimal and division rules', async (t) => {
  const db = await database(t);
  assert.deepEqual(
    await rows(
      db,
      `select (1+2)/4 as x,1/0 as y, date_add('2024-02-27',interval 2 day) as d,
    date_format('2024-02-29 14:16:45','%Y-%m-%d %H:%i:%s') as stamp, year('2024-01-02') as year_number,
    if(true,'a','b') as pick, length('猫') as bytes, char_length('猫') as chars, version() as version`,
    ),
    [
      {
        x: 0.75,
        y: null,
        d: '2024-02-29',
        stamp: '2024-02-29 14:16:45',
        year_number: 2024,
        pick: 'a',
        bytes: 3,
        chars: 1,
        version: '5.7.99',
      },
    ],
  );
});

test('auto increment fills omitted ids and defaults are evaluated at write time', async (t) => {
  const db = await database(
    t,
    'create table logs(id bigint not null auto_increment(100), message string, d date default current_date) duplicate key(id)',
  );
  await db.query("insert into logs(message) values('hello'),('world')");
  assert.deepEqual(await rows(db, 'select id from logs order by id'), [{ id: 100 }, { id: 101 }]);
  assert.equal((await rows(db, 'select d from logs'))[0].d, new Date().toISOString().slice(0, 10));
});

test('opening an embedded instance constructs a standard session', async () => {
  const db = await Doris.open({ database: 'shop' });
  try {
    assert.equal(db.database, 'shop');
  } finally {
    await db.close();
  }
});

test('generated columns evaluate in order across SQL, partial updates, imports and schema evolution', async (t) => {
  const db = await database(
    t,
    `create table lines(id int, qty int, price decimal(8,2),
    total decimal(12,2) generated always as (qty*price), bulk boolean as (total>=20)) unique key(id);
    insert into lines values (1,4,5.10,default,default);
    insert into lines(id,qty,price) values(2,2,4.25)`,
  );
  assert.deepEqual(await rows(db, 'select total,bulk from lines order by id'), [
    { total: '20.40', bulk: true },
    { total: '8.50', bulk: false },
  ]);
  await db.insert('lines', [{ id: 2, qty: 10 }], { partial: true });
  await db.query('update lines set qty=1 where id=1');
  assert.equal((await db.streamLoad('lines', '3\t2\t15')).Status, 'Success');
  assert.deepEqual(await rows(db, 'select total,bulk from lines order by id'), [
    { total: '5.10', bulk: false },
    { total: '42.50', bulk: true },
    { total: '30.00', bulk: true },
  ]);
  await assert.rejects(db.query('update lines set total=0'), /generated/);
  await assert.rejects(db.query('insert into lines values (4,1,2,3,default)'), /DEFAULT/);
  await assert.rejects(db.query('alter table lines drop column price'));
  await db.query('alter table lines add column discount decimal(12,2) as (total*0.1)');
  assert.equal((await rows(db, 'select discount from lines where id=3'))[0].discount, '3.00');
  await assert.rejects(db.query('create table broken(id int, other int as (missing+3))'));
  const statement = (await rows(db, 'show create table lines'))[0]['Create Table'];
  await db.query(statement.replace('`lines`', '`new_lines`'));
});

test('an insert-select spanning multiple batches is atomic, including overwrite from the same table', async (t) => {
  const db = await database(t, `create table t(k smallint) duplicate key(k);insert into t values(1),(2),(3)`);
  await assert.rejects(
    db.query("insert overwrite table t select number from numbers('number'='33000')"),
    /SMALLINT/,
  );
  assert.deepEqual(await rows(db, 'select k from t order by k'), [{ k: 1 }, { k: 2 }, { k: 3 }]);
  await db.query('insert overwrite table t select k+1 from t');
  assert.deepEqual(await rows(db, 'select k from t order by k'), [{ k: 2 }, { k: 3 }, { k: 4 }]);
});

test('JSON constructors, date conversions and bitmap hashes match Doris values', async (t) => {
  const db = await database(t);
  const [row] = await rows(
    db,
    `SELECT str_to_date('2024-02-23','%Y-%m-%d') as d,
    convert_tz('2024-01-02 00:00:00','UTC','Asia/Tokyo') as t,
    timestampdiff(month,'2024-01-31','2024-02-29') as n,
    json_object('a',1,'x',true) as j, json_array('a',1,true,null) as a,
    bitmap_to_string(bitmap_hash('abc')) as h, bitmap_to_string(bitmap_hash64('abc')) as h64,
    split_by_regexp('a-1--b','-+') as parts`,
  );
  assert.deepEqual(row, {
    d: '2024-02-23',
    t: '2024-01-02 09:00:00',
    n: 0,
    j: '{"a":1,"x":true}',
    a: '["a",1,true,null]',
    h: '3409700625',
    h64: '4021449166862159587',
    parts: ['a', '1', 'b'],
  });
});

test('ordered aggregation and descending windows put nulls last by default', async (t) => {
  const db = await database(
    t,
    'create table ranks(id int, score int);insert into ranks values(1,10),(2,20),(3,null)',
  );
  assert.deepEqual(
    await rows(
      db,
      "select percentile(number,0.5) as p, group_concat(cast(number as string),':' order by number desc) as g from numbers('number'='4')",
    ),
    [{ p: 1.5, g: '3:2:1:0' }],
  );
  assert.deepEqual(
    await rows(db, 'select id,dense_rank() over (order by score desc) as r from ranks order by score desc'),
    [
      { id: 2, r: 1 },
      { id: 1, r: 2 },
      { id: 3, r: 3 },
    ],
  );
  assert.deepEqual(await rows(db, 'select id from ranks order by score desc nulls first'), [
    { id: 3 },
    { id: 2 },
    { id: 1 },
  ]);
});

test('DIV truncates operands before division and repeated projections keep their own values', async (t) => {
  const db = await database(t);
  const answer = await db.query(
    'select 15.2 div 2.5, -15.8 div -2.9, 12.5 div 0.5, cast(15.2 as double) div cast(2.5 as double)',
  );
  assert.deepEqual(
    answer.columns.map((c) => answer.rows[0][c.name]),
    [7, 7, null, 7],
  );
  assert.deepEqual(await rows(db, 'select 1, 1, 3 as n, 4 as n'), [{ 1: 1, '1_1': 1, n: 3, n_1: 4 }]);
  await assert.rejects(
    db.query('create table bad(k int, v int as (sum(k))) duplicate key(k)'),
    /scalar expression/,
  );
});

test('Doris substrings use Unicode positions and zero divisors yield null', async (t) => {
  const db = await database(t);
  assert.deepEqual(
    await rows(
      db,
      `select substring('山猫', -1) as a, substr('abc', 0) as b,
    substring('abc', -4, 2) as c, substring('abc', 1, -1) as d, substring('abc', 2, NULL) as e`,
    ),
    [{ a: '猫', b: '', c: '', d: '', e: null }],
  );
  assert.deepEqual(
    await rows(
      db,
      `select number % (number-1) as remainder,mod(number,0) as missing
    from numbers('number'='3') order by number`,
    ),
    [
      { remainder: 0, missing: null },
      { remainder: null, missing: null },
      { remainder: 0, missing: null },
    ],
  );
});

test('bitmap and HLL constructors map nulls to empty sets', async (t) => {
  const db = await database(t);
  assert.deepEqual(
    await rows(
      db,
      `select bitmap_count(to_bitmap(NULL)) as a,
    bitmap_count(bitmap_hash(NULL)) as b,bitmap_count(bitmap_hash64(NULL)) as c,
    hll_cardinality(hll_hash(NULL)) as d`,
    ),
    [{ a: 0, b: 0, c: 0, d: 0 }],
  );
});

test('date arithmetic handles calendar boundaries and per-row intervals', async (t) => {
  const db = await database(t);
  assert.deepEqual(
    await rows(
      db,
      `select minutes_add('2024-12-31 23:59:00',number) as dt,
    months_add('2024-01-31',number) as d from numbers('number'='3') order by number`,
    ),
    [
      { dt: '2024-12-31 23:59:00', d: '2024-01-31' },
      { dt: '2025-01-01 00:00:00', d: '2024-02-29' },
      { dt: '2025-01-01 00:01:00', d: '2024-03-31' },
    ],
  );
});
