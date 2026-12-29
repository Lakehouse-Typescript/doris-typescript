import assert from 'node:assert/strict';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';
import { DataType as D, Field, RecordBatch, Schema } from 'datafusion-typescript';
import { IpcWriter, vectorOf } from 'datafusion-typescript/arrow';
import { open } from 'doris-typescript';

const first = 9007199254740993n;
const orders = {
  embedding: [D.List(D.Float32), [[1, 0, 0], [0, 1, 0], null]],
  ID: [D.Int64, [first, first + 1n, first + 2n]],
  label: [D.Utf8, ['Oslo', null, 'Lima']],
  amount: [D.Decimal128(20, 4), ['1234567890123456.7890', '-23.0001', '0.0001']],
  created: [
    D.Timestamp('Microsecond', 'UTC'),
    ['2026-01-01T00:00:00.123456Z', '1969-12-31T23:59:59.999999Z', null],
  ],
  ignored: [D.Utf8, ['a', 'b', 'c']],
};
const expected = [
  {
    id: first,
    amount: '1234567890123456.7890',
    label: 'Oslo',
    embedding: [1, 0, 0],
    created: '2026-01-01 00:00:00.123456',
    region: 'EU',
  },
  {
    id: first + 1n,
    amount: '-23.0001',
    label: null,
    embedding: [0, 1, 0],
    created: '1969-12-31 23:59:59.999999',
    region: 'EU',
  },
  { id: first + 2n, amount: '0.0001', label: 'Lima', embedding: null, created: null, region: 'EU' },
];

function ipc(format, columns = orders, compression = 'lz4_frame') {
  const schema = new Schema(Object.entries(columns).map(([k, [type]]) => new Field(k, type)));
  const batch = new RecordBatch(
    schema,
    Object.values(columns).map(([type, values]) => vectorOf(type, values)),
  );
  const writer = new IpcWriter(schema, { format, compression });
  return Buffer.concat([writer.encode(batch.slice(0, 2)), writer.encode(batch.slice(2)), writer.finish()]);
}

async function setup(t) {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`create table orders(
    id bigint not null, amount decimal(20,4), label string, embedding array<float>, created datetime(6),
    region varchar(8) default 'EU'
  ) unique key(id)`);
  return db;
}

const list = async (db) => (await db.query('select * from orders order by id')).rows;

for (const format of ['file', 'stream']) {
  test(
    'an Arrow IPC ' + format + ' preserves typed values across record batches and label replay',
    async (t) => {
      const db = await setup(t);
      const bytes = ipc(format, orders, format === 'file' ? 'zstd' : 'lz4_frame');
      const opts = { format: 'arrow', label: 'orders_42' };
      const result = await db.streamLoad('orders', bytes, opts);
      assert.equal(result.Status, 'Success', result.Message);
      assert.equal(result.NumberTotalRows, 3);
      assert.equal(result.NumberLoadedRows, 3);
      assert.equal(result.LoadBytes, bytes.length);
      assert.deepEqual(await list(db), expected);
      const replay = await db.streamLoad('orders', new Uint8Array(), opts);
      assert.equal(replay.Status, 'Label Already Exists');
      assert.equal(replay.TxnId, result.TxnId);
      assert.equal(replay.ExistingJobStatus, 'FINISHED');
    },
  );
}

test('chunk boundaries can split IPC headers and bodies while a prepared load stays invisible', async (t) => {
  const db = await setup(t);
  const bytes = ipc('stream');
  let closed = false;
  async function* chunks() {
    try {
      for (let i = 0; i < bytes.length; i += 13) yield bytes.subarray(i, i + 13);
    } finally {
      closed = true;
    }
  }
  const opts = { format: 'arrowstream', label: 'ready', twoPhaseCommit: true };
  const result = await db.streamLoad('orders', chunks(), opts);
  assert.equal(result.Status, 'Success', result.Message);
  assert.equal(result.LoadBytes, bytes.length);
  assert.equal(closed, true);
  assert.deepEqual(await list(db), []);
  const replay = await db.streamLoad('orders', chunks(), opts);
  assert.equal(replay.ExistingJobStatus, 'RUNNING');
  assert.equal(replay.LoadBytes, 0);
  await db.finishLoad('ready', 'commit');
  assert.deepEqual(await list(db), expected);
});

test('a late IPC failure rolls back earlier batches and leaves the label available', async (t) => {
  const db = await setup(t);
  const bytes = ipc('stream');
  const opts = { format: 'arrowstream', label: 'retry' };
  const short = bytes.subarray(0, -24);
  async function* broken() {
    yield short;
    throw new Error('reader interrupted');
  }
  for (const body of [short, broken()]) {
    const failed = await db.streamLoad('orders', body, opts);
    assert.equal(failed.Status, 'Fail');
    assert.equal(failed.NumberTotalRows, 2);
    assert.equal(failed.NumberLoadedRows, 0);
    assert.deepEqual(await list(db), []);
  }
  assert.equal((await db.streamLoad('orders', bytes, opts)).Status, 'Success');
  assert.deepEqual(await list(db), expected);
});

test('IPC projection supports temporary columns, filters and partial updates', async (t) => {
  const db = await setup(t);
  const r = await db.streamLoad('orders', ipc('file'), {
    format: 'arrow',
    columns: 'id,label,amount,region=upper(label)',
    where: 'amount>0',
  });
  assert.equal(r.Status, 'Success', r.Message);
  assert.equal(r.NumberUnselectedRows, 1);
  assert.equal(r.NumberLoadedRows, 2);
  const partial = await db.streamLoad('orders', ipc('stream'), {
    format: 'arrowstream',
    columns: 'id,embedding',
    partialColumns: true,
    where: 'id<>9007199254740994',
  });
  assert.equal(partial.Status, 'Success', partial.Message);
  const rows = await list(db);
  assert.deepEqual(
    rows.map((x) => [x.id, x.region, x.amount, x.embedding]),
    [
      [first, 'OSLO', expected[0].amount, [1, 0, 0]],
      [first + 2n, 'LIMA', expected[2].amount, null],
    ],
  );
});

test('invalid, ambiguous and unrelated IPC inputs leave the target unchanged', async (t) => {
  const db = await setup(t);
  const duplicate = ipc('stream', { ID: orders.ID, id: orders.ID });
  let closed = false;
  async function* source() {
    try {
      yield duplicate;
    } finally {
      closed = true;
    }
  }
  for (const [body, format] of [
    [ipc('file'), 'arrowstream'],
    [ipc('file').subarray(0, -4), 'arrow'],
    [source(), 'arrowstream'],
    [ipc('stream', { other: orders.ID }), 'arrow'],
    ['plain text', 'arrow'],
  ]) {
    const failed = await db.streamLoad('orders', body, { format, maxFilterRatio: 1 });
    assert.equal(failed.Status, 'Fail', failed.Message);
    assert.deepEqual(await list(db), []);
  }
  assert.equal(closed, true);
});

test('Arrow row errors respect the load-wide filter ratio', async (t) => {
  const db = await setup(t);
  const bytes = ipc('stream', { id: [D.Int64, [first, first + 1n, null]] });
  const failed = await db.streamLoad('orders', bytes, { format: 'arrowstream' });
  assert.equal(failed.Status, 'Fail');
  assert.equal(failed.NumberFilteredRows, 1);
  assert.deepEqual(await list(db), []);
  const loaded = await db.streamLoad('orders', bytes, { format: 'arrowstream', maxFilterRatio: 1 / 3 });
  assert.equal(loaded.Status, 'Success', loaded.Message);
  assert.equal(loaded.NumberLoadedRows, 2);
  assert.equal(loaded.NumberFilteredRows, 1);
});

test('Arrow binary text preserves UTF-8 and filters malformed bytes before committing', async (t) => {
  const db = await setup(t);
  const bytes = ipc('stream', {
    id: orders.ID,
    label: [D.Binary, [Buffer.from('Oslo'), Buffer.from('\uFEFF東京'), Buffer.from([0xc3, 0x28])]],
  });
  const opts = { format: 'arrowstream', label: 'binary_text' };
  const failed = await db.streamLoad('orders', bytes, opts);
  assert.equal(failed.Status, 'Fail');
  assert.match(failed.Message, /UTF-8.*label/);
  assert.equal(failed.NumberFilteredRows, 1);
  assert.deepEqual(await list(db), []);
  const loaded = await db.streamLoad('orders', bytes, { ...opts, maxFilterRatio: 1 / 3 });
  assert.equal(loaded.Status, 'Success', loaded.Message);
  assert.equal(loaded.NumberLoadedRows, 2);
  assert.equal(loaded.NumberFilteredRows, 1);
  assert.deepEqual(
    (await list(db)).map((row) => row.label),
    ['Oslo', '\uFEFF東京'],
  );
});

test('Arrow structs match nested fields by name and decode binary text inside arrays', async (t) => {
  const db = await setup(t);
  await db.exec(
    'create table places(id bigint, addr struct<city:string,tags:array<struct<code:varchar(4)>>>) unique key(id)',
  );
  const addr = D.Struct([
    new Field('TAGS', D.List(D.Struct([new Field('Code', D.LargeBinary)]))),
    new Field('CITY', D.Utf8),
  ]);
  const bytes = ipc('file', {
    id: orders.ID,
    ADDR: [
      addr,
      [
        { CITY: 'Oslo', TAGS: [{ Code: Buffer.from('Å') }, { Code: null }] },
        null,
        { CITY: 'Lima', TAGS: [{ Code: Buffer.from([0xff]) }] },
      ],
    ],
  });
  const loaded = await db.streamLoad('places', bytes, { format: 'arrow', maxFilterRatio: 1 / 3 });
  assert.equal(loaded.Status, 'Success', loaded.Message);
  assert.equal(loaded.NumberFilteredRows, 1);
  assert.deepEqual((await db.query('select * from places order by id')).rows, [
    { id: first, addr: { city: 'Oslo', tags: [{ code: 'Å' }, { code: null }] } },
    { id: first + 1n, addr: null },
  ]);
});

test('an ambiguous Arrow struct schema fails even when every nested value is null', async (t) => {
  const db = await setup(t);
  await db.exec('create table places(id bigint, addresses array<struct<city:string>>) unique key(id)');
  const type = D.List(D.Struct([new Field('CITY', D.Utf8), new Field('city', D.Utf8)]));
  const bytes = ipc('stream', { id: orders.ID, addresses: [type, [null, [], [null]]] });
  const result = await db.streamLoad('places', bytes, { format: 'arrowstream', maxFilterRatio: 1 });
  assert.equal(result.Status, 'Fail');
  assert.match(result.Message, /Duplicate Arrow.*addresses/);
  assert.equal(result.NumberTotalRows, 0);
  assert.deepEqual((await db.query('select * from places')).rows, []);
});

test('HTTP Stream Load accepts IPC media types and an explicit format with outer compression', async (t) => {
  const db = await setup(t);
  const server = await db.listen({ mysqlPort: false });
  const url = 'http://127.0.0.1:' + server.http.port + '/api/test/orders/_stream_load';
  const put = async (headers, body) => {
    const response = await fetch(url, { method: 'PUT', headers, body });
    assert.equal(response.status, 200);
    return response.json();
  };
  for (const format of ['stream', 'file']) {
    const headers = {
      'content-type': 'application/vnd.apache.arrow.' + format + '; charset=binary',
      label: 'http_' + format,
    };
    const bytes = ipc(format);
    const r = await put(headers, bytes);
    assert.equal(r.Status, 'Success', r.Message);
    assert.equal(r.LoadBytes, bytes.length);
    const duplicate = await put(headers, bytes);
    assert.equal(duplicate.Status, 'Label Already Exists');
    assert.equal(duplicate.LoadBytes, bytes.length);
    assert.deepEqual(await list(db), expected);
  }
  const zipped = gzipSync(ipc('stream'));
  const r = await put({ format: 'ArrowStream', 'content-encoding': 'gzip' }, zipped);
  assert.equal(r.Status, 'Success', r.Message);
  assert.equal(r.LoadBytes, zipped.length);
  assert.deepEqual(await list(db), expected);
});

test('offset-bearing Arrow timestamps retain the UTC instant at microsecond precision', async (t) => {
  const db = await setup(t);
  const bytes = ipc('file', {
    id: orders.ID,
    created: [D.Timestamp('Microsecond', 'Asia/Kolkata'), orders.created[1]],
  });
  const result = await db.streamLoad('orders', bytes, { format: 'arrow' });
  assert.equal(result.Status, 'Success', result.Message);
  assert.deepEqual(
    (await list(db)).map((row) => row.created),
    expected.map((row) => row.created),
  );
});

test('cancellation while an Arrow stream closes prevents publication and frees its label', async (t) => {
  const db = await setup(t);
  const controller = new AbortController();
  async function* input() {
    try {
      yield ipc('stream');
    } finally {
      controller.abort();
    }
  }
  const options = { format: 'arrowstream', label: 'cancelled' };
  const result = await db.streamLoad('orders', input(), { ...options, signal: controller.signal });
  assert.equal(result.Status, 'Fail');
  assert.match(result.Message, /cancel/i);
  assert.equal(result.NumberLoadedRows, 0);
  assert.equal(result.TxnId, 0);
  assert.deepEqual(await list(db), []);
  assert.equal((await db.streamLoad('orders', ipc('stream'), options)).Status, 'Success');
  assert.deepEqual(await list(db), expected);
});
