import assert from 'node:assert/strict';
import { request } from 'node:http';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { DataType as D, Field, RecordBatch, Schema } from 'datafusion-typescript';
import { IpcWriter, vectorOf } from 'datafusion-typescript/arrow';
import { IpcStreamReader } from 'datafusion-typescript/files';
import { open } from 'doris-typescript';

const schema = new Schema([new Field('id', D.Int64)]);
const writer = new IpcWriter(schema, { format: 'stream' });
const batch = (id) => writer.encode(new RecordBatch(schema, [vectorOf(D.Int64, [id])]));
const first = batch(9007199254740993n);
const last = Buffer.concat([batch(9007199254740994n), writer.finish()]);
const bytes = Buffer.concat([first, last]);
const expected = [{ id: 9007199254740993n }, { id: 9007199254740994n }];

async function setup(t) {
  const db = await open();
  t.after(() => db.close());
  await db.exec('create table orders(id bigint not null) duplicate key(id)');
  const server = await db.listen({ mysqlPort: false, maxBodyBytes: bytes.length });
  const url = 'http://127.0.0.1:' + server.http.port + '/api/test/orders/_stream_load';
  const rows = async () => (await db.query('select id from orders order by id')).rows;
  const retry = async (label) => {
    const response = await fetch(url, {
      method: 'PUT',
      headers: { label, format: 'ArrowStream' },
      body: bytes,
    });
    assert.equal(response.status, 200);
    const result = await response.json();
    assert.equal(result.Status, 'Success', result.Message);
    assert.equal(result.LoadBytes, bytes.length);
    return result;
  };
  return { db, url, rows, retry };
}

// Hold the client open until the writer has consumed a real decoded batch.
// A server that buffers the entire upload cannot reach this point.
async function startUpload(t, url, label, prefix = first, extra = {}) {
  const consumed = Promise.withResolvers();
  const batches = IpcStreamReader.prototype.batches;
  t.mock.method(IpcStreamReader.prototype, 'batches', async function* (...args) {
    for await (const batch of batches.call(this, ...args)) {
      yield batch;
      consumed.resolve(true);
    }
  });
  const result = Promise.withResolvers();
  const headers = { 'content-type': 'application/vnd.apache.arrow.stream', label, ...extra };
  const req = request(url, { method: 'PUT', headers }, async (res) => {
    let body = '';
    for await (const chunk of res) body += chunk;
    result.resolve({ status: res.statusCode, body: JSON.parse(body) });
  });
  req.on('error', (error) => result.resolve({ error }));
  t.after(() => req.destroy());
  req.write(prefix);
  assert.equal(
    await Promise.race([consumed.promise, delay(3000, false, { ref: false })]),
    true,
    'The first batch must reach the writer while the HTTP request is still open',
  );
  return { req, response: result.promise };
}

test('ArrowStream writes before HTTP EOF and lets concurrent readers and unrelated commits proceed', async (t) => {
  const { db, url, rows } = await setup(t);
  const { req, response } = await startUpload(t, url, 'incremental');
  assert.deepEqual(await rows(), []);
  await db.exec('create table other(id int) duplicate key(id)');
  const other = await db.streamLoad('other', [{ id: 7 }], { label: 'other' });
  req.end(last);
  const { status, body } = await response;
  assert.equal(status, 200);
  assert.equal(body.Status, 'Success', body.Message);
  assert.equal(body.NumberLoadedRows, 2);
  assert.equal(body.LoadBytes, bytes.length);
  assert.ok(body.TxnId > other.TxnId);
  assert.deepEqual(await rows(), expected);
  assert.deepEqual((await db.query('select * from other')).rows, [{ id: 7 }]);
});

test('a late chunk over the byte limit after IPC EOS cancels preparation and releases the label', async (t) => {
  const { url, rows, retry } = await setup(t);
  const { req, response } = await startUpload(t, url, 'limit', bytes, { two_phase_commit: 'true' });
  assert.deepEqual(await rows(), []);
  req.end('!');
  const { status, body } = await response;
  assert.equal(status, 413);
  assert.match(body.msg, /limit/);
  assert.deepEqual(await rows(), []);
  await retry('limit');
  assert.deepEqual(await rows(), expected);
});

test('disconnect after IPC EOS rolls back unpublished batches and allows a label retry', async (t) => {
  const { db, url, rows, retry } = await setup(t);
  const finished = Promise.withResolvers();
  const load = db.streamLoad.bind(db);
  t.mock.method(db, 'streamLoad', async (...args) => {
    try {
      return await load(...args);
    } finally {
      finished.resolve();
    }
  });
  const { req } = await startUpload(t, url, 'disconnected', bytes);
  assert.deepEqual(await rows(), []);
  req.destroy();
  await finished.promise;
  assert.deepEqual(await rows(), []);
  await retry('disconnected');
  assert.deepEqual(await rows(), expected);
});

test('a late malformed batch fails the entire HTTP load with the original row counts', async (t) => {
  const { url, rows, retry } = await setup(t);
  const { req, response } = await startUpload(t, url, 'malformed');
  req.end(last.subarray(0, -12));
  const { status, body } = await response;
  assert.equal(status, 200);
  assert.equal(body.Status, 'Fail');
  assert.equal(body.NumberTotalRows, 1);
  assert.equal(body.NumberLoadedRows, 0);
  assert.equal(body.LoadBytes, bytes.length - 12);
  assert.deepEqual(await rows(), []);
  await retry('malformed');
  assert.deepEqual(await rows(), expected);
});

test('an in-flight upload preserves concurrent changes to its destination and can retry', async (t) => {
  const { db, url, rows, retry } = await setup(t);
  const { req, response } = await startUpload(t, url, 'changed');
  await db.insert('orders', [{ id: 8 }]);
  req.end(last);
  const { body } = await response;
  assert.equal(body.Status, 'Fail');
  assert.match(body.Message, /table changed/i);
  assert.equal(body.NumberLoadedRows, 0);
  assert.equal(body.TxnId, 0);
  assert.deepEqual(await rows(), [{ id: 8 }]);
  await retry('changed');
  assert.deepEqual(await rows(), [{ id: 8 }, ...expected]);
});

test('an in-flight upload rechecks a concurrently prepared label and honors its transaction', async (t) => {
  const { db, url, rows } = await setup(t);
  const { req, response } = await startUpload(t, url, 'race');
  const other = await db.streamLoad('orders', [{ id: 9 }], { label: 'race', twoPhaseCommit: true });
  req.end(last);
  const { body } = await response;
  assert.equal(body.Status, 'Label Already Exists');
  assert.equal(body.ExistingJobStatus, 'RUNNING');
  assert.equal(body.TxnId, other.TxnId);
  assert.equal(body.NumberLoadedRows, 0);
  assert.deepEqual(await rows(), []);
  await db.finishLoad(other.TxnId, 'commit');
  assert.deepEqual(await rows(), [{ id: 9 }]);
});

test('a replay still enforces the chunked request limit when the label bypasses the reader', async (t) => {
  const { url, rows, retry } = await setup(t);
  const label = 'replay_limit';
  const committed = await retry(label);
  async function* body() {
    yield bytes;
    yield Buffer.from('!');
  }
  const headers = { format: 'ArrowStream', label };
  const response = await fetch(url, { method: 'PUT', headers, body: body(), duplex: 'half' });
  assert.equal(response.status, 413);
  assert.match((await response.json()).msg, /limit/);
  const replay = await (await fetch(url, { method: 'PUT', headers, body: bytes })).json();
  assert.equal(replay.Status, 'Label Already Exists');
  assert.equal(replay.TxnId, committed.TxnId);
  assert.equal(replay.LoadBytes, bytes.length);
  assert.deepEqual(await rows(), expected);
});
