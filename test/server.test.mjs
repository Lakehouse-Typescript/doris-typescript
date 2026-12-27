import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { request } from 'node:http';
import { promisify } from 'node:util';
import mysql from 'mysql2/promise';
import { MySqlProtocolClient } from 'mysql-protocol';
import { open } from 'doris-typescript';

const exec = promisify(execFile);
async function setup(t, options = {}) {
  const db = await open();
  t.after(() => db.close());
  await db.exec('create table events (id int, note string, amount decimal(15,2)) unique key(id)');
  const server = await db.listen(options);
  const url = 'http://127.0.0.1:' + server.http?.port;
  const auth = {
    host: '127.0.0.1',
    port: server.mysql?.port,
    user: options.user ?? 'root',
    password: options.password ?? '',
    database: 'test',
  };
  return { db, server, url, auth };
}

test('prepared mysql2 statements round trip types and share the embedded catalog', async (t) => {
  const { db, auth } = await setup(t, { password: 'test-password', user: 'writer' });
  const client = await mysql.createConnection(auth);
  try {
    const [insert] = await client.execute('INSERT INTO events VALUES(?,?,?)', [8, "Bob's café", '12.34']);
    assert.equal(insert.affectedRows, 1);
    const [rows] = await client.execute('SELECT * FROM events WHERE id=?', [8]);
    assert.deepEqual(rows, [{ id: 8, note: "Bob's café", amount: '12.34' }]);
    assert.deepEqual(rows, (await db.query('select * from events')).rows);
    await assert.rejects(client.query('select * from missing'), /missing/i);
    await client.query('begin');
    await client.query("insert into events values(2,'new',5)");
    assert.equal((await db.query('select * from events')).rows.length, 1);
    await client.query('rollback');
    assert.equal((await client.query('select * from events'))[0].length, 1);
  } finally {
    await client.end();
  }
  await assert.rejects(mysql.createConnection({ ...auth, password: 'incorrect' }), (e) => e.errno === 1045);
});

test('the protocol client handles multi-result scripts, database selection and metadata', async (t) => {
  const { auth, db } = await setup(t);
  const client = await MySqlProtocolClient.connect({ ...auth, multiStatements: true });
  try {
    assert.equal((await client.query('SELECT 1 AS a; SELECT 2 AS b')).length, 2);
    await client.query('create database b');
    await client.selectDatabase('b');
    assert.deepEqual(await client.queryRows('select database() as db'), [{ db: 'b' }]);
    assert.equal(db.database, 'test');
    await client.selectDatabase('test');
    assert.deepEqual(
      (await client.listFields('events')).map((c) => c.name),
      ['id', 'note', 'amount'],
    );
    assert.deepEqual(await client.queryRows('SELECT ? AS message', ['one;two']), [{ message: 'one;two' }]);
    await client.query('select 1');
  } finally {
    await client.close();
  }
});

test('HTTP query endpoint returns positional results, limits, and error envelopes', async (t) => {
  const { url } = await setup(t, { httpPort: 0, mysqlPort: false });
  const query = async (stmt, limit) =>
    await (
      await fetch(url + '/api/query/internal/test', {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'X-Doris-Stream': 'false' },
        body: JSON.stringify({ stmt, limit }),
      })
    ).json();
  assert.equal(
    (await query("insert into events values(1,'one',1.25),(2,'two',2.50)")).data.type,
    'exec_status',
  );
  const r = await query('select * from events order by id', 1);
  assert.equal(r.code, 0);
  assert.equal(r.data.type, 'result_set');
  assert.deepEqual(
    r.data.meta.map((c) => c.name),
    ['id', 'note', 'amount'],
  );
  assert.deepEqual(r.data.data, [[1, 'one', 1.25]]);
  assert.equal((await query('select * from events', 0)).data.data.length, 0);
  assert.equal((await query('select * from nowhere')).code, 1);
  assert.equal((await query('select 1; select 2')).code, 1);
  assert.equal((await fetch(url + '/api/health')).status, 200);
  assert.equal((await fetch(url + '/elsewhere')).status, 404);
});

test('HTTP Stream Load, deduplication, two phase commit and Basic authentication', async (t) => {
  const { url, auth, db } = await setup(t, { password: 'secret', user: 'user' });
  const authorization = 'Basic ' + Buffer.from(auth.user + ':' + auth.password).toString('base64');
  const endpoint = url + '/api/test/events/_stream_load';
  const headers = {
    authorization,
    label: 'batch',
    format: 'json',
    strip_outer_array: 'true',
    two_phase_commit: 'true',
  };
  const body = JSON.stringify([{ id: 3, note: 'hey', amount: 1.5 }]);
  const put = async (h) => fetch(endpoint, { method: 'PUT', headers: h, body });
  assert.equal((await put({})).status, 401);
  const prepared = await (await put(headers)).json();
  assert.equal(prepared.Status, 'Success', prepared.Message);
  assert.equal(prepared.TwoPhaseCommit, 'true');
  assert.equal((await db.query('select * from events')).rows.length, 0);
  const completed = await (
    await fetch(endpoint + '_2pc', {
      method: 'PUT',
      headers: { authorization, txn_id: String(prepared.TxnId), txn_operation: 'commit' },
    })
  ).json();
  assert.equal(completed.status, 'Success');
  assert.equal((await (await put(headers)).json()).Status, 'Label Already Exists');
  assert.deepEqual((await db.query('select * from events')).rows, [{ id: 3, note: 'hey', amount: '1.50' }]);
});

test('100-continue and chunked bodies preserve Unicode; size checks run before ingestion', async (t) => {
  const { url, db } = await setup(t, { maxBodyBytes: 50 });
  const endpoint = url + '/api/test/events/_stream_load';
  const response = await new Promise((resolve, reject) => {
    const req = request(
      endpoint,
      { method: 'PUT', headers: { expect: '100-continue', column_separator: ',', label: 'continued' } },
      (res) => {
        let body = '';
        res.on('data', (v) => {
          body += v;
        });
        res.on('end', () => resolve(JSON.parse(body)));
      },
    );
    req.on('error', reject);
    req.on('continue', () => {
      const bytes = Buffer.from('1,🌍,2.00\n');
      req.write(bytes.subarray(0, 4));
      req.end(bytes.subarray(4));
    });
    req.flushHeaders();
  });
  assert.equal(response.Status, 'Success');
  assert.equal((await fetch(endpoint, { method: 'PUT', body: 'a'.repeat(51) })).status, 413);
  assert.deepEqual((await db.query('select note from events')).rows, [{ note: '🌍' }]);
});

test('mysql command line can query the server', async (t) => {
  try {
    await exec('mysql', ['--version']);
  } catch (e) {
    if (e.code === 'ENOENT') return t.skip('mysql client unavailable');
    throw e;
  }
  const { auth } = await setup(t, { httpPort: false });
  const { stdout } = await exec('mysql', [
    '--no-defaults',
    '--protocol=TCP',
    '-h127.0.0.1',
    '-P' + auth.port,
    '-uroot',
    '-BN',
    '-e',
    "insert into events values(7,'yes',10.25);select * from events;",
    'test',
  ]);
  assert.equal(stdout.trim(), '7\tyes\t10.25');
});

test('listeners close independently and release ports on failed startup', async (t) => {
  const { db, server, url } = await setup(t);
  await assert.rejects(db.listen({ host: '0.0.0.0' }), /password/);
  await assert.rejects(db.listen({ mysqlPort: false, httpPort: false }), /listener/);
  await assert.rejects(db.listen({ httpPort: server.http.port }), (e) => e.code === 'EADDRINUSE');
  await server.close();
  await server.close();
  await assert.rejects(fetch(url + '/api/health'));
  const other = await db.listen({ mysqlPort: server.mysql.port, httpPort: server.http.port });
  assert.equal(other.mysql.port, server.mysql.port);
  await db.close();
  await assert.rejects(db.listen(), { code: 'CLOSED' });
});

test('CLI accepts scripts, stdin, help and reports invalid statements', async () => {
  const cli = (...args) => exec(process.execPath, ['dist/cli.js', ...args]);
  assert.match((await cli('--help')).stdout, /--server/);
  assert.equal(
    (await cli('-e', "select sum(number) as total from numbers('number'='10')")).stdout,
    'total\n45\n',
  );
  const task = cli('--json');
  task.child.stdin.end(
    'create table ints(i int);insert into ints values(1),(2);select * from ints order by i;',
  );
  assert.equal((await task).stdout, '{"i":1}\n{"i":2}\n');
  await assert.rejects(
    cli('-e', 'select * from missing'),
    (e) => e.code === 1 && e.stderr.includes('missing'),
  );
});
