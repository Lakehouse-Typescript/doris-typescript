# Doris TypeScript - Embedded OLAP database with MySQL and HTTP interfaces

Run analytical SQL in Node.js and access the same tables through TypeScript, MySQL or HTTP. This independent implementation targets Apache Doris 4.1.6 for local analytics and integration tests. Keep data in memory or save commits to a local directory.

Node.js 22.18+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/doris-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/doris-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Two rows share a key in each example. One table adds their values together. The other keeps the latest value. Build the engine and run both examples from the repository root.

```sh
npm ci
npm run build
node examples/sales.mjs
node examples/server.mjs
```

[Daily sales](examples/sales.mjs) sends three rows through Stream Load. Both Oslo sales happened on the same day, so `AGGREGATE KEY(day, store)` adds their units and revenue together.

| Store | Units | Revenue |
| --- | ---: | ---: |
| Oslo | 3 | `14.75` |
| Kyoto | 2 | `12.00` |

The [server example](examples/server.mjs) sends three CSV rows over HTTP to a table with `UNIQUE KEY(id)`. The last row for ID `1` replaces Paris with Kyoto. A MySQL query reads back Kyoto for ID `1` and Berlin for ID `2`, then the example closes both listeners.

[Load an Arrow stream from ClickHouse](GUIDE.md#load-arrow-from-clickhouse) and keep a 64-bit order ID exact across both engines.

## Use the embedded engine

Use `await Doris.open()` for an in-memory catalog or `await Doris.open('./data')` to keep it across runs. The [embedded example](GUIDE.md#query-an-embedded-database) shows how to create a table and query it with parameters.

To install the library in a separate project, run `npm pack` in the checkout and install the resulting archive there.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `doris-ts`.

Run `node dist/cli.js -e "SELECT 42 AS answer" --json` to print `{"answer":42}`. To see how an imported table is queried, follow the [ledger export](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/ledger-search.md) from ClickHouse to Doris.

[SQL guide](GUIDE.md) · [Local server](GUIDE.md#start-a-local-server) · [Development](GUIDE.md#development)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/sales.mjs). Check how the two Oslo sales combine into one row with three units.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `doris-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `doris-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/doris-ts" --version
```
