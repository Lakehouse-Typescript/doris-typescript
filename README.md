# Doris TypeScript — Embedded OLAP database and SQL server

Run analytical SQL in Node.js and query the same tables through TypeScript, MySQL or HTTP. This independent implementation targets Apache Doris 4.1.6 for local analytics and integration tests. Keep data in memory or save commits to a local directory.

Node.js 22.18+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/doris-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/doris-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

From the checkout, run the sales and server examples.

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

## Use the embedded engine

Use `await Doris.open()` for an in-memory catalog or `await Doris.open('./data')` to keep it across runs. The [embedded example](GUIDE.md#query-an-embedded-database) shows how to create a table and query it with parameters.

To install the library in a separate project, run `npm pack` in the checkout and install the resulting archive there.

[SQL guide](GUIDE.md) · [Local server](GUIDE.md#start-a-local-server) · [Development](GUIDE.md#development)
