import assert from 'node:assert/strict';
import { request } from 'node:http';
import { randomUUID } from 'node:crypto';
import mysql from 'mysql2/promise';
import { Doris } from '../dist/index.js';

const host = process.env.DORIS_REFERENCE_HOST;
if (!host) throw new Error('Set DORIS_REFERENCE_HOST to an isolated Apache Doris server');
const remote = await mysql.createConnection({
  host,
  port: Number(process.env.DORIS_REFERENCE_PORT ?? 9030),
  user: process.env.DORIS_REFERENCE_USER ?? 'root',
  password: process.env.DORIS_REFERENCE_PASSWORD ?? '',
  rowsAsArray: true,
  dateStrings: true,
  supportBigNumbers: true,
  bigNumberStrings: true,
});
const db = await Doris.open();
const name = 'doris_ts_' + randomUUID().replaceAll('-', '');
let created = false,
  passed = 0,
  failed = 0;
const normalize = (v) =>
  v === null
    ? null
    : typeof v === 'boolean'
      ? String(+v)
      : typeof v === 'object'
        ? JSON.stringify(v)
        : String(v);
async function both(sql) {
  await remote.query(sql);
  await db.query(sql);
}
async function compare(sql) {
  try {
    const [rows] = await remote.query(sql);
    const result = await db.query(sql);
    assert.deepEqual(
      result.rows.map((row) => result.columns.map((c) => normalize(row[c.name]))),
      rows.map((row) => row.map(normalize)),
    );
    passed++;
  } catch (e) {
    failed++;
    console.error(sql + '\n' + e.message);
  }
}
async function loadReference(table, body, headers) {
  const url = new URL(
    'http://' +
      host +
      ':' +
      process.env.DORIS_REFERENCE_HTTP_PORT +
      '/api/' +
      name +
      '/' +
      table +
      '/_stream_load',
  );
  function send(target, allowRedirect) {
    return new Promise((resolve, reject) => {
      const req = request(
        target,
        {
          method: 'PUT',
          headers: { ...headers, Expect: '100-continue', 'Content-Length': Buffer.byteLength(body) },
          auth:
            (process.env.DORIS_REFERENCE_USER ?? 'root') + ':' + (process.env.DORIS_REFERENCE_PASSWORD ?? ''),
        },
        (res) => {
          if (res.statusCode === 307 && allowRedirect) {
            res.resume();
            const redirected = new URL(res.headers.location, target);
            if (redirected.hostname !== target.hostname || redirected.protocol !== target.protocol) {
              reject(new Error('Use a single-host reference instance for Stream Load'));
              return;
            }
            resolve(send(redirected, false));
            return;
          }
          let text = '';
          res.on('data', (chunk) => {
            text += chunk;
          });
          res.on('end', () => {
            try {
              resolve(JSON.parse(text));
            } catch {
              reject(
                new Error('Unexpected Stream Load response ' + res.statusCode + ': ' + text.slice(0, 300)),
              );
            }
          });
        },
      );
      req.setTimeout(15000, () => req.destroy(new Error('Stream Load timeout')));
      req.on('error', reject);
      req.on('continue', () => req.end(body));
      req.flushHeaders();
    });
  }
  return send(url, true);
}
async function compareLoad(body, headers, options) {
  const ref = await loadReference('imports', body, headers),
    ours = await db.streamLoad('imports', body, options);
  const fields = [
    'Status',
    'NumberTotalRows',
    'NumberLoadedRows',
    'NumberFilteredRows',
    'NumberUnselectedRows',
  ];
  try {
    assert.deepEqual(
      fields.map((k) => ours[k]),
      fields.map((k) => ref[k]),
    );
    passed++;
  } catch (e) {
    failed++;
    console.error('Stream Load', headers, e.message, ours.Message, ref.Message);
  }
}
const suffix = " BUCKETS 1 PROPERTIES ('replication_num'='1')";
try {
  await remote.query('CREATE DATABASE ' + name);
  created = true;
  await db.query('CREATE DATABASE ' + name);
  await both('USE ' + name);
  await both("SET time_zone='+00:00'");
  await both(
    'CREATE TABLE events (id INT NOT NULL, city VARCHAR(16), amount DECIMAL(12,2), day DATE) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)' +
      suffix,
  );
  await both(
    "INSERT INTO events VALUES(1,'Oslo',10.25,'2024-01-01'),(1,'Oslo',2.50,'2024-01-02'),(2,'Tokyo',20.00,'2024-01-02'),(3,NULL,NULL,'2024-01-03')",
  );
  for (const sql of [
    'SELECT * FROM events ORDER BY id, day',
    'SELECT city, COUNT(*), SUM(amount), MIN(day), MAX(day) FROM events GROUP BY city ORDER BY city',
    'SELECT count(distinct city), sum(id), count(amount), min(amount), max(amount) FROM events',
    'SELECT city, sum(amount) AS revenue FROM events GROUP BY city HAVING sum(amount)>10 ORDER BY revenue DESC',
    'SELECT day, amount, sum(amount) over (order by day, id rows between unbounded preceding and current row) AS total FROM events ORDER BY day,id',
    'SELECT id, rank() over (order by id) AS r, row_number() over (order by id,day) AS n FROM events ORDER BY id,day',
    'WITH users AS (SELECT DISTINCT id FROM events) SELECT count(*) AS n FROM users',
    'SELECT id FROM events ORDER BY id LIMIT 1,2',
    'SELECT id FROM events WHERE amount IS NULL OR (amount BETWEEN 2 AND 5) ORDER BY id',
    "SELECT concat(upper(city),'-',cast(id as string)) AS label FROM events WHERE city IS NOT NULL ORDER BY id",
    "SELECT ifnull(city,'NA'), if(amount>5,1,0), coalesce(amount,0.00) FROM events ORDER BY id,day",
    "SELECT year(day),month(day),day(day),date_format(day,'%Y-%m-%d') FROM events ORDER BY id,day",
    "SELECT datediff('2024-03-01','2024-02-28'), date_add('2024-02-27',interval 2 day)",
    "SELECT date_trunc('2024-06-15 12:30:27','month')",
    'SELECT 1/2,1/0,7%3,abs(-3),pow(2,3)',
    'SELECT round(1.255,2),cast(1234.567 as decimal(10,2))',
    "SELECT get_json_string('{\"city\":\"Oslo\"}','$.city'),get_json_int('{\"a\":[1,2]}','$.a[1]')",
    'SELECT array_sum([1,2,3]),array_size([4,5]),array_contains([1,2,3],2)',
    "SELECT sum(number),avg(number),min(number),max(number) FROM numbers('number'='10')",
    "SELECT bitmap_union_count(to_bitmap(number%3)),count(distinct number%3) FROM numbers('number'='100')",
    'SELECT AVG(amount) AS mean_value FROM events',
    'SELECT id,city FROM events WHERE id IN (SELECT id FROM events WHERE amount>15) ORDER BY id',
    'SELECT id FROM events WHERE id<2 UNION ALL SELECT id FROM events WHERE id>=2 ORDER BY id',
    'SELECT database(),current_catalog(),version()',
  ])
    await compare(sql);
  await both(
    'CREATE TABLE users (id INT NOT NULL, city VARCHAR(16), score INT DEFAULT "0") UNIQUE KEY(id) DISTRIBUTED BY HASH(id)' +
      suffix,
  );
  await both("INSERT INTO users VALUES (1,'A',2),(2,'B',4)");
  await both("INSERT INTO users (id,city) VALUES (1,'C')");
  await compare('SELECT * FROM users ORDER BY id');
  await compare(
    'SELECT e.id,u.city,count(*) FROM events e LEFT JOIN users u ON e.id=u.id GROUP BY e.id,u.city ORDER BY e.id',
  );
  await both('UPDATE users SET score=score+5 WHERE id=1');
  await compare('SELECT * FROM users ORDER BY id');
  await both('DELETE FROM users WHERE id=2');
  await compare('SELECT * FROM users ORDER BY id');
  await both(
    'CREATE TABLE visits (id INT, clicks BIGINT SUM, highest INT MAX, lowest INT MIN, last_city VARCHAR(20) REPLACE_IF_NOT_NULL) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id)' +
      suffix,
  );
  await both("INSERT INTO visits VALUES (1,2,8,8,'Oslo'),(2,1,5,5,'Tokyo')");
  await both('INSERT INTO visits VALUES(1,3,9,7,NULL)');
  await compare('SELECT * FROM visits ORDER BY id');
  await both(
    'CREATE TABLE seq (id INT, revision INT, v VARCHAR(12)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1","function_column.sequence_col"="revision")',
  );
  await both("INSERT INTO seq VALUES (1,2,'new')");
  await both("INSERT INTO seq VALUES (1,1,'old')");
  await compare('SELECT * FROM seq ORDER BY id');
  await both(
    "CREATE TABLE daily (d DATE, hits INT SUM) AGGREGATE KEY(d) PARTITION BY RANGE(d)(PARTITION jan VALUES LESS THAN ('2024-02-01'), PARTITION feb VALUES LESS THAN ('2024-03-01')) DISTRIBUTED BY HASH(d)" +
      suffix,
  );
  await both("INSERT INTO daily VALUES ('2024-01-31',2),('2024-02-01',1),('2024-01-31',3)");
  await compare('SELECT * FROM daily ORDER BY d');
  await both('CREATE VIEW city_summary AS SELECT city,sum(amount) AS revenue FROM events GROUP BY city');
  await compare('SELECT * FROM city_summary ORDER BY city');
  await both('CREATE TABLE copy_events LIKE events');
  await both('INSERT INTO copy_events SELECT * FROM events WHERE id=1');
  await compare('SELECT * FROM copy_events ORDER BY day');
  await both('TRUNCATE TABLE copy_events');
  await compare('SELECT COUNT(*) FROM copy_events');
  for (const sql of [
    'SELECT * FROM daily PARTITION (jan) ORDER BY d',
    "SELECT CONCAT(NULL,'abc'), CONCAT('ab','c'), CONCAT_WS(',', 'a',NULL,'b')",
    'SELECT 7.03 / 3, 1 / 2.0, 7.0 / 3.0, 1.234 / 3.456, 9.0 / 0',
    'SELECT amount/3 AS q FROM events ORDER BY id,day',
    'SELECT avg(cast(1.123456 as decimal(12,6))) FROM events',
    "SELECT date_format('2024-02-29 14:16:45','%Y-%m-%d %H:%i:%s')",
    'SELECT date_add(day,interval 1 day),date_sub(day,interval 2 month) FROM events ORDER BY id,day',
    "SELECT length('猫'),char_length('猫'),substring('abcd',2,2),split_part('a|b','|',2)",
    "SELECT bitmap_to_string(bitmap_union(to_bitmap(number%3))) FROM numbers('number'='8')",
    "SELECT hll_union_agg(hll_hash(cast(number%5 as string))) FROM numbers('number'='25')",
    "SELECT sum(if(city='Oslo',1,0)),count(null),if(1=1,'yes','no') FROM events",
    "SELECT table_schema,table_name,table_type,engine FROM information_schema.tables WHERE table_schema=database() and table_name='events'",
    "SELECT column_name,ordinal_position,is_nullable,data_type,column_key FROM information_schema.columns WHERE table_schema=database() AND table_name='events' ORDER BY ordinal_position",
    "SELECT partition_name,partition_method,partition_expression FROM information_schema.partitions WHERE table_schema=database() AND table_name='daily' ORDER BY partition_name",
    "SELECT auto_partition_name('list','New York'),auto_partition_name('range','month','2024-02-29')",
  ])
    await compare(sql);
  await both(
    "CREATE TABLE auto_month (d DATE NOT NULL, n INT) DUPLICATE KEY(d) AUTO PARTITION BY RANGE(date_trunc(d,'month')) () DISTRIBUTED BY HASH(d)" +
      suffix,
  );
  await both("INSERT INTO auto_month VALUES('2024-02-29',8),('2024-03-01',9)");
  await compare('SELECT * FROM auto_month PARTITION(p20240201000000)');
  await both(
    'CREATE TABLE auto_list (city VARCHAR(16), n INT) DUPLICATE KEY(city) AUTO PARTITION BY LIST(city) () DISTRIBUTED BY HASH(city)' +
      suffix,
  );
  await both("INSERT INTO auto_list VALUES('Hanoi',2),('New York',4),(NULL,1)");
  await compare('SELECT n FROM auto_list PARTITION(pNew20York8,pX) ORDER BY n');
  await both(
    'CREATE TABLE generated_sales (id INT, qty INT, price DECIMAL(8,2), total DECIMAL(12,2) GENERATED ALWAYS AS (qty*price)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id)' +
      suffix,
  );
  await both('INSERT INTO generated_sales VALUES (1,3,5.50,DEFAULT),(2,4,5.10,DEFAULT)');
  await compare('SELECT * FROM generated_sales ORDER BY id');
  for (const sql of [
    'select 1.00/3.00, 2.00/3.00, 2.7182818/3, 1/3.00, -2.00/3.00, 1%0',
    'select bitmap_count(to_bitmap(NULL)),bitmap_count(to_bitmap(-1)),bitmap_count(bitmap_hash(NULL)),hll_cardinality(hll_hash(NULL)),bitmap_to_string(bitmap_empty())',
    'select array_size([]),array_size([1,null,2]),array_sum([1,2,NULL]),array_size(array_distinct([1,2,1,2]))',
    "select hours_add('2025-02-28',1),date_sub('2025-03-01',interval 1 day),dayofweek('2024-02-29'),weekday('2024-02-29'),last_day('2024-02-01')",
    "select concat('a',NULL),ifnull(NULL,'abc'),nullif(1,1),length('猫'),char_length('猫'),substring('abc',-1),right('abc',2),substr('alphabet',0,3)",
    "select avg(number), sum(number),group_concat(cast(number as string),',' order by number),count(*) from numbers('number'='0')",
    "select 1<=>NULL, NULL<=>NULL, TRUE && FALSE, TRUE || FALSE, 'ABC' regexp '^[a-z]'",
    "select substring('abc',-4,2),substring('abc',-3,2),substring('abc',1,-1),substring('abc',0),substring('山猫',-1),substring('abc',NULL),substring('abc',2,NULL)",
    "select days_add('2024-02-28',1),months_add('2024-01-31',1),years_add('2024-02-29',1),hours_sub('2024-03-01 12:10:00',13),date_add('2024-02-29',1)",
    "select minutes_add('2024-12-31 23:59:00',number),days_sub('2024-01-01',number),number % (number-1) from numbers('number'='3') order by number",
    'select mod(10,0),mod(-10,3),mod(5.25,2.5)',
    "SELECT json_object('a',1,'x',true),json_array('a',1,true,null)",
    "SELECT str_to_date('2024-02-23','%Y-%m-%d'),str_to_date('2024-02-23 12:30:20','%Y-%m-%d %H:%i:%s')",
    "SELECT timestampdiff(month,'2024-01-31','2024-02-29'),timestampdiff(day,'2024-02-11 15:00:00','2024-02-12 12:00:00')",
    "SELECT date_add('2024-02-29',interval 1 year),convert_tz('2024-01-02 00:00:00','UTC','Asia/Tokyo')",
    'SELECT 5 div 2, -5 div 2, 6 div 0, 15.2 div 2.5, -15.8 div -2.9, 12.5 div 0.5, cast(15.2 as double) div cast(2.5 as double)',
    "SELECT group_concat(cast(number as string),':' order by number desc) FROM numbers('number'='4')",
    "SELECT bitmap_to_string(bitmap_hash('abc')),bitmap_to_string(bitmap_hash64('abc'))",
    "SELECT bitmap_to_string(bitmap_hash('Hello world!猫')),bitmap_to_string(bitmap_hash64('Hello world!猫'))",
    "SELECT length('👋'),char_length('👋'),upper('aBc'),lower('ThIs')",
    'SELECT max_by(city, amount), min_by(city, amount) FROM events',
    'SELECT day, sum(amount) AS total, dense_rank() over(order by sum(amount) desc) as r FROM events GROUP BY day ORDER BY day',
    'SELECT row_number() over(partition by city order by day) as rn, city, day FROM events ORDER BY city,day',
  ])
    await compare(sql);
  if (process.env.DORIS_REFERENCE_HTTP_PORT) {
    await both(
      'CREATE TABLE imports (id INT NOT NULL, city VARCHAR(20), amount DECIMAL(10,2)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id)' +
        suffix,
    );
    await compareLoad(
      '1,Hanoi,4.25\n2,Oslo,2.50\n',
      { column_separator: ',', label: 'first_batch' },
      { columnSeparator: ',', label: 'first_batch' },
    );
    await compareLoad(
      '[{"id":3,"city":"Tokyo","amount":"10.00"}]',
      { format: 'json', strip_outer_array: 'true' },
      { format: 'json', stripOuterArray: true },
    );
    await compareLoad(
      '1\tParis\n',
      { columns: 'id,city', partial_columns: 'true' },
      { columns: 'id,city', partialColumns: true },
    );
    await compareLoad('5\tBerlin\t1.25\nabc\tx\t3.2\n', { max_filter_ratio: '0.5' }, { maxFilterRatio: 0.5 });
    await compareLoad(
      '6\toslo\t42\n7\trome\t21\n',
      { columns: 'id,raw,amount,city=upper(raw)', where: "city='OSLO'" },
      { columns: 'id,raw,amount,city=upper(raw)', where: "city='OSLO'" },
    );
    await compare('SELECT * FROM imports ORDER BY id');
  }
  console.log(passed + ' comparisons passed, ' + failed + ' failed');
  if (failed) process.exitCode = 1;
} finally {
  try {
    if (created) await remote.query('DROP DATABASE ' + name + ' FORCE');
  } finally {
    await remote.end();
    await db.close();
  }
}
