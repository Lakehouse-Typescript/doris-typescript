# Supported behavior

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Data and SQL](#data-and-sql) · [Stream Load](#stream-load) · [Execution and storage](#execution-and-storage) · [Reference checks](#reference-checks)

The compatibility target is [Apache Doris 4.1.6](https://doris.apache.org/download/). The tables below describe the implemented subset and the local execution model.

## Data and SQL

| Area | Supported operations |
| --- | --- |
| [Duplicate Key](https://doris.apache.org/docs/4.x/key-features/data-model/) | Retain all input rows, including identical keys |
| Unique Key | Replace full rows, merge partial rows, resolve updates using `function_column.sequence_col`, and update or delete matching rows |
| Aggregate Key | Merge rows by key using `SUM`, `MIN`, `MAX`, `REPLACE`, `REPLACE_IF_NOT_NULL`, `BITMAP_UNION`, and `HLL_UNION` |
| [Table definitions](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/CREATE-TABLE/) | OLAP tables, defaults, nullability, auto-increment, stored generated values, `LIKE`, `AS SELECT`, schema changes, and views |
| [Partitions](https://doris.apache.org/docs/4.x/table-design/data-partitioning/auto-partitioning/) | List and half-open range routing, multi-column bounds, batch range creation, automatic list and date ranges, partition selection and scoped writes |
| Writes | `INSERT INTO`, `VALUES`, `INSERT SELECT`, `WITH LABEL`, `INSERT OVERWRITE`, `UPDATE` on unique keys, `DELETE`, and `TRUNCATE` |
| [Queries](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/data-query/SELECT/) | Joins, CTEs, subqueries, grouping, `HAVING`, windows, set operations, sorting, limits, `EXPLAIN`, and the `numbers` table function |
| Expressions | Conditional, string, date, decimal, JSON, array, bitmap, HLL, and statistical functions. Examples include `IF`, `GROUP_CONCAT`, `DATE_TRUNC`, `GET_JSON_STRING`, `NDV`, and `BITMAP_UNION_COUNT` |
| Metadata | `SHOW`, `DESCRIBE`, and `information_schema` tables for schemata, tables, columns, partitions, views, and key usage |

Database, table, and column identifiers use lowercase lookup. Partition names retain their spelling. Repeated result names receive numeric suffixes so each value has a separate property.

Column types include signed integers through `LARGEINT`, boolean, float, double, decimal with up to 76 digits, date, datetime with up to six fractional digits, character strings with byte limits, JSON, variant, arrays, maps, structs, bitmaps, and HLL. The embedded API represents JSON and variant as JSON text. Arrays, maps, and structs use native JavaScript collections and objects.

Integer addition, subtraction and multiplication promote the wider operand by one step from `TINYINT` through `BIGINT` before evaluation. For two `INT` columns, `SUM(qty * price)` uses a `BIGINT` product for each row.

[Arrow query output](GUIDE.md#return-query-results-as-arrow) preserves typed columns through the embedded API and HTTP. Both paths support IPC streams and files.

## Stream Load

Use [Stream Load](https://doris.apache.org/docs/4.x/data-operate/import/import-way/stream-load-manual/) through `db.streamLoad(table, data, options)` or `PUT /api/{database}/{table}/_stream_load`. Both paths share validation, column mappings, filters, and key handling.

```js
const batch = await db.streamLoad('visits', '1,oslo\n2,kyoto\n', {
  columnSeparator: ',',
  columns: 'id,raw,city=upper(raw)',
  where: "city='OSLO'",
  label: 'visits_2',
  twoPhaseCommit: true,
});
if (batch.Status !== 'Success') throw new Error(batch.Message);
await db.finishLoad(batch.TxnId, 'commit');
```

| Input or operation | TypeScript options | HTTP headers |
| --- | --- | --- |
| CSV, named CSV, JSON, Parquet, [Arrow IPC](GUIDE.md#load-arrow-from-clickhouse) | `format`, `compression` | `format`, `compress_type` |
| Delimited fields | `columnSeparator`, `lineDelimiter`, `enclose`, `escape`, `skipLines` | `column_separator`, `line_delimiter`, `enclose`, `escape`, `skip_lines` |
| JSON documents and lines | `stripOuterArray`, `readJsonByLine`, `jsonRoot`, `jsonPaths`, `numAsString` | `strip_outer_array`, `read_json_by_line`, `json_root`, `jsonpaths`, `num_as_string` |
| Projection and routing | `columns`, `where`, `partitions`, `maxFilterRatio` | `columns`, `where`, `partitions`, `max_filter_ratio` |
| Unique Key changes | `partialColumns`, `mergeType`, `delete` | `partial_columns`, `merge_type`, `delete` |
| Retry and commit | `label`, `twoPhaseCommit` | `label`, `two_phase_commit` |

Choose `format: 'arrow'` for Arrow IPC file or stream bytes. For incremental HTTP uploads, use `format: ArrowStream` or `Content-Type: application/vnd.apache.arrow.stream`. The decoder pulls chunks as it needs them. Each load shares one label and one commit across its record batches.

CSV defaults to tab-separated fields and newline-separated records. An unquoted `\N` represents SQL null. Use `stripOuterArray: true` for a JSON array, or pass row objects directly. Gzip and deflate compression are supported. HTTP buffers up to 64 MiB per request by default. Set `maxBodyBytes` in `listen` to change that limit.

Check `Status`, `Message`, and the total, loaded, filtered, and unselected row counts. The default filter ratio is zero. An invalid row then fails the batch atomically. Labels are scoped to the database and remain available across restarts with persistence enabled.

A prepared load becomes visible on commit. Use `finishLoad(label, 'abort')` to release a prepared batch. HTTP clients can use `PUT /api/{database}/_stream_load_2pc` with `txn_id` or `label` and `txn_operation` set to `commit` or `abort`. If the table changes after preparation, abort and retry with fresh data.

### Out-of-order deletes

On a `UNIQUE KEY` table with `function_column.sequence_col`, a Stream Load delete at version 10 prevents a late version 9 from bringing the row back. SQL `DELETE` uses the row's current version. An equal or newer version can insert the key again. A partial write that omits the sequence inherits the deleted version and uses defaults for other omitted fields.

The catalog keeps one marker per deleted key, including its sequence and partition, across loads and restarts. A replacement row removes its marker. Truncating, overwriting or dropping a partition clears its markers. Changing the sequence mapping to a different column resets the table's delete history.

## Execution and storage

- One Node.js process owns a catalog. Distribution keys, buckets, and replica settings are logical table metadata. Physical distribution, replication, and cluster administration belong to Apache Doris.
- Queries use the TypeScript DataFusion planner and Arrow execution engine. The Doris layer handles syntax, types, key merges, partition routing, functions, and catalog changes. Decimal arithmetic uses decimal.js. MySQL connections use mysql-protocol.
- Bitmap and HLL operations use local sets of distinct values. This gives exact local cardinalities for HLL and uses a package-specific representation. Native Doris sketch files and physical table formats belong to the Apache server.
- Each statement publishes its changes atomically. Explicit transactions read a stable snapshot. A competing catalog commit can cause a writing transaction to return `CONFLICT`. Roll back and retry the transaction. Stream Load manages its own commit.
- The working set fits in memory. Persistent commits write a checksummed snapshot of the entire catalog to `doris.bin` and replace the previous snapshot atomically. Batch related writes in a transaction to share that cost.
- The MySQL and HTTP listeners use a single account over plaintext connections. Use a trusted interface or a protected tunnel. The HTTP query endpoint streams result batches by default. Send `X-Doris-Stream: false` to use the request's row limit, which defaults to 1,000.

## Reference checks

Run [the comparison script](scripts/reference.mjs) against an isolated Apache Doris installation with permission to create and drop a temporary database. The script uses a unique database name and removes it on completion.

```sh
DORIS_REFERENCE_HOST=127.0.0.1 \
DORIS_REFERENCE_PORT=9030 \
DORIS_REFERENCE_HTTP_PORT=8030 \
npm run test:reference
```

Set `DORIS_REFERENCE_USER` and `DORIS_REFERENCE_PASSWORD` for a configured account. The defaults are `root` and an empty password. Supply the HTTP port for single-host Stream Load checks. Omit it for SQL-only comparisons.

The suite compares ordered result values by position and normalizes driver representations, including booleans and JSON. Stream Load comparisons check status and row counts, then query the imported rows. The local tests also exercise transactions, durability, prepared queries, cancellation, and both network interfaces.
