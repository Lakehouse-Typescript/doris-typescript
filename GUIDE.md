# Doris SQL, embedded queries and local servers

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Server setup](#start-a-local-server) · [Development](#development)

## Query an embedded database

Save this as `sales.mjs` in the built checkout and run `node sales.mjs` to try aggregate keys in a single process.
To send SQL from another application, follow [Start a local server](#start-a-local-server).

```js
import { Doris } from 'doris-typescript';

const db = await Doris.open();
try {
  await db.query(`
    CREATE TABLE sales (
      store VARCHAR(24) NOT NULL,
      units BIGINT SUM,
      revenue DECIMAL(18,2) SUM
    ) AGGREGATE KEY(store)
    DISTRIBUTED BY HASH(store) BUCKETS 4
  `);

  await db.insert('sales', [
    { store: 'Oslo', units: 2, revenue: '10.25' },
    { store: 'Oslo', units: 1, revenue: '4.50' },
    { store: 'Kyoto', units: 2, revenue: '12.00' },
  ]);

  const result = await db.query('SELECT * FROM sales WHERE units >= ?', [3]);
  console.log(result.rows);
  // [{ store: 'Oslo', units: 3, revenue: '14.75' }]
} finally {
  await db.close();
}
```

Use `Doris.open('./data')` for persistence. A fresh catalog starts with the database `test`. To choose its name, pass `{ database: 'shop' }` as the second argument. Give each directory one owner and open extra sessions with `db.connect()`.

Stop older writers before upgrading a persistent directory. Earlier versions used a socket lock. Current versions hold a write reservation on `.doris.lock.sqlite` through Node's built-in SQLite module. Use a local filesystem with file locking and leave this file in place. Closing the database or terminating its process releases the reservation. The catalog and data stay in `doris.bin`.

| Method | Behavior |
| --- | --- |
| `query(sql, params?, options?)` | Runs one statement and returns `columns`, `rows`, and `affectedRows` |
| `prepare(sql)` | Returns a reusable statement with `query(params)` and `close()` |
| `exec(script)` | Runs statements in order and returns the last result |
| `run(script, [], true)` | Returns every result in order |
| `stream(sql, params?, options?)` | Yields individual rows from a read snapshot |
| `batches(sql, params?, options?)` | Yields batches with column metadata, including an empty batch for an empty result |
| `queryArrow(sql, params?, options?)` | Returns an Arrow IPC stream or file as a `Uint8Array` |
| `arrowStream(sql, params?, options?)` | Yields Arrow IPC chunks from a read snapshot |
| `insert(table, rows, options?)` | Writes objects in one batch, with optional `partial`, `partitions`, or `overwrite` |
| `streamLoad(table, input, options?)` | Loads [CSV, JSON, Parquet or Arrow](FEATURES.md#stream-load) and returns row counts and a label |
| `transaction(async tx => ...)` | Commits the callback's session on success and discards its changes on error |

Pass values through `?` parameters. Query options include `maxRows` and an `AbortSignal` named `signal`. For TypeScript, use `db.query<{ store: string; revenue: string }>(sql)` to describe a result row.

Query results include both column names and rows. If your application also
uses `daft-typescript`, pass the entire result to `fromQueryResult(result)`
to keep the column order even when a filter selects zero rows.

For a partial update on a `UNIQUE KEY` table, supply every key column and the values you want to change. Use `null` to target a nullable key explicitly. Omitted fields and `undefined` both count as absent, so existing values in other columns stay intact.

Integers in the safe JavaScript range return as numbers. Larger signed 64-bit integers return as `bigint`. Use strings for decimal and 128-bit integer inputs to preserve every digit. Both types return as strings. Dates and datetimes use SQL text.

## Load Arrow from ClickHouse

Read a ClickHouse HTTP result directly into a Doris table. This example uses
Node.js 22.18 or later and a ClickHouse endpoint on port 8123.

```js
import { Doris } from 'doris-typescript';

const db = await Doris.open();
try {
  await db.exec('CREATE TABLE orders(id BIGINT, cents INT) UNIQUE KEY(id)');
  const response = await fetch('http://127.0.0.1:8123/', {
    method: 'POST',
    body: 'SELECT toInt64(9007199254740993) AS id, toInt32(1250) AS cents FORMAT ArrowStream',
  });
  if (!response.ok) throw new Error(await response.text());
  const load = await db.streamLoad('orders', response.body, {
    format: 'arrowstream',
    label: 'orders_42',
  });
  if (load.Status !== 'Success') throw new Error(load.Message);
  console.log((await db.query('SELECT * FROM orders')).rows);
  // [{ id: 9007199254740993n, cents: 1250 }]
} finally {
  await db.close();
}
```

Use `format: 'arrow'` for a `Uint8Array` holding an IPC file or a stream.
For streaming IPC, either Arrow format also accepts an async iterable of
byte chunks, including a Node.js readable. A load reads one IPC stream.
Each record batch uses the same label and transaction. Repeating a committed
label returns `Label Already Exists` and its original transaction ID.

The reader matches columns and nested `STRUCT` fields by name, ignoring case
and order. Use distinct names at each level. Binary values bound to `STRING`,
`VARCHAR` or `CHAR` use UTF-8. Malformed text counts toward `maxFilterRatio`.
Plain loads project the requested fields and pass each batch to the table writer.
SQL expressions and filters work over the combined input. BIGINT, DECIMAL,
nullable values and nested arrays keep their types. Zoned timestamps use
UTC with up to six fractional digits in `DATETIME(6)`.

Use the HTTP `format` header or forward the IPC media type
`application/vnd.apache.arrow.stream` or `application/vnd.apache.arrow.file`.
With `format: ArrowStream` or the stream media type, the server reads chunks
as the decoder requests them. IPC buffers can use LZ4 or Zstandard compression.
IPC files and uploads wrapped in gzip or deflate use a buffered path.

Queries can read the last committed rows during a streaming upload. The server
checks `maxBodyBytes` through the end of the HTTP request, then publishes the
load atomically. A request over the limit returns HTTP 413. After a disconnect
mid-upload or a concurrent change to the destination table, retry with the same
label. Embedded callers can pass an `AbortSignal` as `signal` to cancel between
Arrow batches or before commit.

## Return query results as Arrow

Pass an Arrow stream straight from a read query to another table. This example keeps both the stock codes and the extended prices as signed 64-bit integers.

```js
import { open } from 'doris-typescript';

const db = await open();
try {
  await db.exec(`
    CREATE TABLE stock (sku BIGINT, qty INT, cents INT) UNIQUE KEY(sku);
    INSERT INTO stock VALUES (9007199254740993, 1000000, 100000);
    CREATE TABLE totals (sku BIGINT, value_cents BIGINT) UNIQUE KEY(sku);
  `);
  const sales = db.arrowStream('SELECT sku, qty * cents AS value_cents FROM stock WHERE qty >= ?', [1]);
  const load = await db.streamLoad('totals', sales, { format: 'arrowstream' });
  if (load.Status !== 'Success') throw new Error(load.Message);
  const file = await db.queryArrow('SELECT * FROM totals', [], { format: 'file' });
  console.log(file.byteLength);
} finally {
  await db.close();
}
```

Both methods accept a single read query, positional parameters, `maxRows` and `signal`. The default output is an uncompressed IPC stream. Choose `format: 'file'` for a seekable file, or `compression: 'lz4_frame'` or `'zstd'` for compressed batches. An empty result retains its field names and types.

Use `Accept: application/vnd.apache.arrow.stream` or `Accept: application/vnd.apache.arrow.file` with `POST /api/query/internal/test` to receive IPC over HTTP. JSON remains the default. Check the response content type before passing the body to an Arrow reader. Query errors use the JSON error response.

## Start a local server

```sh
node dist/cli.js --data ./data --server \
  -e 'CREATE TABLE IF NOT EXISTS visits (id INT, city VARCHAR(40)) UNIQUE KEY(id)'
```

The CLI binds MySQL to `127.0.0.1:9030` and HTTP to `127.0.0.1:8030`. In a second terminal, send a named CSV batch and read it back through either protocol.

```sh
printf '1,Oslo\n2,Kyoto\n1,Berlin\n' | curl -sS -u root: -T - \
  -H 'label: visits_1' -H 'column_separator: ,' \
  http://127.0.0.1:8030/api/test/visits/_stream_load

mysql -h 127.0.0.1 -P 9030 -u root test -e 'SELECT * FROM visits ORDER BY id'

curl -sS -u root: -H 'Content-Type: application/json' \
  --data '{"stmt":"SELECT * FROM visits ORDER BY id"}' \
  http://127.0.0.1:8030/api/query/internal/test
```

The unique key keeps Berlin for row 1 and Kyoto for row 2. Repeating the same label returns `Label Already Exists`. Choose a fresh label for each new batch.

Use trusted local connections. The configured user has full catalog access. Set `DORIS_PASSWORD` for both protocols and `--user` for the login name. The CLI requires a password for external addresses. For embedded tests, `await db.listen({ password })` picks free ports and exposes them through `server.mysql.port` and `server.http.port`. Set `mysqlPort` or `httpPort` to `false` to serve just one protocol.

## Development

```sh
npm run typecheck
npm test
npm run format:check
npm pack
```

The test suite uses local temporary directories and loopback sockets. The optional [reference suite](FEATURES.md#reference-checks) compares the same operations with a running Apache Doris instance.

`npm pack` builds a local tarball for installation in another project. The package includes ESM exports, TypeScript declarations, both examples, and the `doris-ts` and `doris-typescript` commands. Run `doris-ts --help` for script, interactive, JSON output, and server options.
