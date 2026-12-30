import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SessionContext } from 'datafusion-typescript';
import { open } from 'doris-typescript';

async function setup(t) {
  const db = await open(),
    ctx = new SessionContext();
  t.after(async () => {
    await ctx.close();
    await db.close();
  });
  await db.exec(`create table inventory (sku bigint not null, qty int, price int, label string, amount decimal(22,3)) unique key(sku);
    insert into inventory values (-9223372036854775808,1,0,null,1.125),
    (9223372036854775807,2147483647,2147483647,'café 東京',9007199254740993.001)`);
  return { db, ctx };
}

const select = 'select sku, qty*price as extended, label, amount from inventory where qty>=? order by sku';
const expected = [
  { sku: -(1n << 63n), extended: 0n, label: null, amount: '1.125' },
  {
    sku: (1n << 63n) - 1n,
    extended: 4611686014132420609n,
    label: 'café 東京',
    amount: '9007199254740993.001',
  },
];

for (const format of ['stream', 'file']) {
  test('queryArrow ' + format + ' keeps bound values, nulls, SQL labels and types', async (t) => {
    const { db, ctx } = await setup(t);
    for (const compression of ['uncompressed', 'lz4_frame', 'zstd']) {
      const answer = await db.queryArrow(select, [1], { format, compression });
      const frame = await ctx.fromArrow(answer);
      assert.equal(Buffer.from(answer.subarray(0, 6)).equals(Buffer.from('ARROW1')), format === 'file');
      assert.deepEqual(frame.columns, ['sku', 'extended', 'label', 'amount']);
      assert.deepEqual(
        frame.schema.fields.map((f) => [f.type.kind, f.nullable]),
        [
          ['Int64', false],
          ['Int64', true],
          ['Utf8', true],
          ['Decimal128', true],
        ],
      );
      assert.deepEqual(await frame.toRows({ integers: 'bigint' }), expected);
    }
    for (const limit of [0, 1, 2]) {
      const frame = await ctx.fromArrow(await db.queryArrow(select, [1], { format, maxRows: limit }));
      assert.deepEqual(frame.columns, ['sku', 'extended', 'label', 'amount']);
      assert.deepEqual(await frame.toRows({ integers: 'bigint' }), expected.slice(0, limit));
    }
    const repeated = 'select sku,sku,qty*price,qty*price from inventory where qty<0';
    const empty = await ctx.fromArrow(await db.queryArrow(repeated, [], { format }));
    assert.deepEqual(
      empty.columns,
      (await db.query(repeated)).columns.map((c) => c.name),
    );
    assert.deepEqual(await empty.toRows(), []);
  });
}

test('streaming Arrow transfers a stable read snapshot over multiple batches', async (t) => {
  const { db, ctx } = await setup(t);
  await db.exec("create table series as select number from numbers('number'='24000')");
  const chunks = db.arrowStream('select number from series');
  const first = await chunks.next();
  assert.ok(first.value.length > 0);
  await db.exec('truncate table series');
  async function* capture() {
    yield first.value;
    yield* chunks;
  }
  const read = await ctx.fromArrow(capture());
  const { number } = await read.toColumns();
  assert.equal(number.length, 24000);
  assert.equal(number[0], 0);
  assert.equal(number.at(-1), 23999);
  assert.deepEqual((await db.query('select * from series')).rows, []);
});

test('cancellation, close and early return stop Arrow iteration', async (t) => {
  const { db } = await setup(t);
  const sql = "select number from numbers('number'='24000')";
  const controller = new AbortController();
  const chunks = db.arrowStream(sql, [], { signal: controller.signal });
  assert.ok((await chunks.next()).value.length);
  const reason = new Error('consumer finished');
  controller.abort(reason);
  await assert.rejects(chunks.next(), (e) => e === reason);
  await assert.rejects(db.queryArrow(sql, [], { signal: controller.signal }), (e) => e === reason);
  const session = db.connect();
  const it = session.arrowStream(sql);
  await it.next();
  await session.close();
  await assert.rejects(it.next(), { name: 'AbortError' });
  const stopped = db.arrowStream(sql);
  await stopped.next();
  await stopped.return();
  assert.ok((await stopped.next()).done);
  await assert.rejects(db.queryArrow(sql, [], { format: 'csv' }), /Invalid Arrow format/);
  await assert.rejects(db.queryArrow(sql, [], { compression: 'gzip' }), /Invalid Arrow compression/);
  await assert.rejects(db.queryArrow(sql, [], { maxRows: -1 }), /Invalid row limit/);
  await assert.rejects(db.queryArrow('truncate table inventory'), /single read/);
  await assert.rejects(db.queryArrow('select 1;truncate table inventory'), /single read/);
  assert.equal((await db.query('select * from inventory')).rows.length, 2);
});

test('HTTP Arrow query output feeds Stream Load directly and JSON stays the default', async (t) => {
  const { db, ctx } = await setup(t);
  const server = await db.listen({ mysqlPort: false });
  const url = 'http://127.0.0.1:' + server.http.port + '/api/';
  const request = (accept, stmt, opts = {}) =>
    fetch(url + 'query/internal/test', {
      method: 'POST',
      headers: { accept, 'x-doris-stream': String(opts.stream ?? true) },
      body: JSON.stringify({ stmt, limit: opts.limit }),
    });
  const sql = select.replace('?', '1');
  for (const format of ['file', 'stream']) {
    const mime = 'application/vnd.apache.arrow.' + format;
    const answer = await request('application/json;q=0.3, ' + mime, sql);
    assert.equal(answer.headers.get('content-type'), mime);
    assert.equal(answer.headers.get('vary'), 'Accept');
    const frame = await ctx.fromArrow(new Uint8Array(await answer.arrayBuffer()));
    assert.deepEqual(await frame.toRows({ integers: 'bigint' }), expected);
    const some = await request(mime, sql, { stream: false, limit: 1 });
    assert.deepEqual(
      await (await ctx.fromArrow(new Uint8Array(await some.arrayBuffer()))).toRows({ integers: 'bigint' }),
      expected.slice(0, 1),
    );
    const table = 'snapshot_' + format;
    await db.exec('create table ' + table + ' like inventory');
    const response = await request(mime, 'select * from inventory order by sku');
    const out = await fetch(url + 'test/' + table + '/_stream_load', {
      method: 'PUT',
      headers: { 'content-type': response.headers.get('content-type') },
      body: response.body,
      duplex: 'half',
    });
    const load = await out.json();
    assert.equal(load.Status, 'Success', load.Message);
    assert.equal(load.NumberLoadedRows, 2);
    assert.deepEqual(
      (await db.query('select * from ' + table + ' order by sku')).rows,
      (await db.query('select * from inventory order by sku')).rows,
    );
    const error = await request(mime, 'truncate table inventory');
    assert.equal((await error.json()).code, 1);
  }
  for (const accept of [
    '*/*',
    'application/vnd.apache.arrow.file;q=0',
    'application/vnd.apache.arrow.stream;q=0.5, application/json',
  ]) {
    const result = await request(accept, 'select 3');
    assert.match(result.headers.get('content-type'), /application\/json/);
    assert.equal((await result.json()).data.data[0][0], 3);
  }
});

test('an embedded read can feed a second table in the same session', async (t) => {
  const { db } = await setup(t);
  await db.exec('create table copy_stock like inventory');
  const read = db.arrowStream('select * from inventory where qty>=?', [1], { compression: 'zstd' });
  const load = await db.streamLoad('copy_stock', read, { format: 'arrowstream' });
  assert.equal(load.Status, 'Success', load.Message);
  assert.deepEqual(
    (await db.query('select * from copy_stock order by sku')).rows,
    (await db.query('select * from inventory order by sku')).rows,
  );
});
