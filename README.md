# Doris TypeScript — Embedded analytics and SQL server

Run Doris SQL in a Node.js process. Create OLAP tables, load rows, and query the same catalog through TypeScript, a MySQL client, or HTTP.

Node.js 22.18+ · [Quick start](#quick-start) · [Features](FEATURES.md) · [Examples](examples) · [Development](#development) · [License](#license)

This independent implementation targets Apache Doris 4.1.6 behavior for local analytics, development, and integration tests. It keeps the working set in memory and can save each commit to a local directory. See [supported features and scope](FEATURES.md) for details.

## Quick start

From the project directory, install the dependencies and compile the package.

```sh
npm ci
npm run build
node examples/sales.mjs
node examples/server.mjs
```

[Daily sales](examples/sales.mjs) loads three rows with Stream Load. The two Oslo rows share the same day and store, so `AGGREGATE KEY(day, store)` combines their units and revenue.

| Store | Units | Revenue |
| --- | ---: | ---: |
| Oslo | 3 | `14.75` |
| Kyoto | 2 | `12.00` |

[The server example](examples/server.mjs) loads CSV over HTTP, reads the rows through MySQL, and closes both listeners. It prints Kyoto for ID 1 and Berlin for ID 2.

To use the embedded engine in another project, run `npm pack` in this checkout.
From the consuming project, run `npm install /path/to/doris-typescript-0.1.0.tgz`.
The example below runs in one process and opens the database in memory.

## Query an embedded database

Use the embedded connection to try aggregate keys in a single process.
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

| Method | Behavior |
| --- | --- |
| `query(sql, params?, options?)` | Runs one statement and returns `columns`, `rows`, and `affectedRows` |
| `prepare(sql)` | Returns a reusable statement with `query(params)` and `close()` |
| `exec(script)` | Runs statements in order and returns the last result |
| `run(script, [], true)` | Returns every result in order |
| `stream(sql, params?, options?)` | Yields individual rows from a read snapshot |
| `batches(sql, params?, options?)` | Yields batches with column metadata, including an empty batch for an empty result |
| `insert(table, rows, options?)` | Writes objects in one batch, with optional `partial`, `partitions`, or `overwrite` |
| `transaction(async tx => ...)` | Commits the callback's session on success and discards its changes on error |

Pass values through `?` parameters. Query options include `maxRows` and an `AbortSignal` named `signal`. For TypeScript, use `db.query<{ store: string; revenue: string }>(sql)` to describe a result row.

Query results include both column names and rows. If your application also
uses `daft-typescript`, pass the entire result to `fromQueryResult(result)`
to keep the column order even when a filter selects zero rows.

For a partial update on a `UNIQUE KEY` table, supply every key column and the values you want to change. Use `null` to target a nullable key explicitly. Omitted fields and `undefined` both count as absent, so existing values in other columns stay intact.

Integers in the safe JavaScript range return as numbers. Larger signed 64-bit integers return as `bigint`. Use strings for decimal and 128-bit integer inputs to preserve every digit. Both types return as strings. Dates and datetimes use SQL text.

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

## License

[Apache License 2.0](LICENSE)
