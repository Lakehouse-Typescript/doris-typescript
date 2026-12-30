import { once } from 'node:events';
import { timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import {
  createMySqlProtocolServer,
  MySqlColumnType as M,
  MySqlError,
  MySqlServerStatus,
  type MySqlQueryResultSet,
  type MySqlSessionContext,
} from 'mysql-protocol';
import type { Doris, Session } from './database.js';
import { version } from './dialect.js';
import type { LoadOptions } from './load.js';
import { DorisError, fail, lex, like, lower, quote } from './sql.js';
import { json, type QueryResult, type ResultColumn, type Value } from './types.js';

export interface ServerOptions {
  host?: string;
  mysqlPort?: number | false;
  httpPort?: number | false;
  user?: string;
  password?: string;
  maxBodyBytes?: number;
  multiStatements?: boolean;
}
export interface DorisServer extends AsyncDisposable {
  mysql: AddressInfo | null;
  http: AddressInfo | null;
  close(): Promise<void>;
}
const wireTypes: Record<string, M> = {
  BOOLEAN: M.Tiny,
  TINYINT: M.Tiny,
  SMALLINT: M.Short,
  INT: M.Long,
  BIGINT: M.LongLong,
  FLOAT: M.Float,
  DOUBLE: M.Double,
  DECIMAL: M.NewDecimal,
  DATE: M.Date,
  DATETIME: M.DateTime,
};
const kind = (column: ResultColumn) => column.type.split(/[<(]/)[0].toUpperCase();
function wireColumn(col: ResultColumn) {
  const type = wireTypes[kind(col)] ?? M.VarString;
  const digits = col.type.match(/(?:,|DATETIME\()(\d+)\)$/)?.[1];
  return {
    name: col.name,
    type,
    decimals: Number(digits ?? 0),
    flags: col.nullable ? 0 : 1,
    characterSet: type === M.VarString ? 45 : 63,
  };
}
function scalar(v: Value) {
  if (v === null || typeof v !== 'object' || v instanceof Uint8Array) return v;
  return json(v);
}
function wireResult(r: QueryResult): MySqlQueryResultSet {
  if (!r.columns.length) return { affectedRows: r.affectedRows };
  return {
    columns: r.columns.map(wireColumn),
    rows: r.rows.map((row) => r.columns.map((col) => scalar(row[col.name]))),
  };
}
function wireError(e: unknown): never {
  if (e instanceof MySqlError) throw e;
  const message = e instanceof Error ? e.message : String(e);
  const code =
    e instanceof DorisError && e.code === 'SYNTAX'
      ? 'ER_PARSE_ERROR'
      : message.startsWith('Unknown database')
        ? 'ER_BAD_DB_ERROR'
        : message.startsWith('Unknown table')
          ? 'ER_NO_SUCH_TABLE'
          : 'ER_UNKNOWN_ERROR';
  throw new MySqlError(message, { code, cause: e });
}
function mysqlServer(db: Doris, options: ServerOptions, user: string, password: string) {
  const sessions = new Map<number, Session>();
  function remove(context: Readonly<MySqlSessionContext>) {
    const session = sessions.get(context.connectionId);
    sessions.delete(context.connectionId);
    return session?.close();
  }
  function current(context: MySqlSessionContext) {
    let s = sessions.get(context.connectionId);
    if (!s) {
      s = db.connect(context.database || db.database, context.user);
      sessions.set(context.connectionId, s);
      context.database = s.database;
    }
    return s;
  }
  async function selected(context: MySqlSessionContext) {
    const session = current(context);
    if (context.database && lower(context.database) !== session.database) {
      try {
        await session.query('USE ' + quote(context.database));
      } finally {
        context.database = session.database;
      }
    }
    return session;
  }
  return createMySqlProtocolServer({
    host: options.host ?? '127.0.0.1',
    port: options.mysqlPort || 0,
    serverVersion: version,
    authPluginName: 'mysql_native_password',
    multiStatements: options.multiStatements ?? true,
    authentication: { mode: 'password', getPassword: (request) => (request.user === user ? password : null) },
    onConnect(context) {
      try {
        current(context);
      } catch (e) {
        wireError(e);
      }
    },
    onClose: remove,
    onResetConnection: remove,
    async listFields({ context, table, wildcard }) {
      try {
        const session = await selected(context);
        const answer = await session.query('DESCRIBE ' + quote(table));
        return answer.rows
          .filter((r) => !wildcard || like(String(r.Field), wildcard))
          .map((r) =>
            wireColumn({ name: String(r.Field), type: String(r.Type), nullable: r.Null === 'Yes' }),
          );
      } catch (e) {
        return wireError(e);
      }
    },
    async execute({ context, input, multiStatementsEnabled, signal }) {
      try {
        const s = await selected(context);
        try {
          const sets = await s.run(
            input.sql,
            input.parameters,
            input.mode === 'query' && multiStatementsEnabled,
            { signal },
          );
          return sets.length > 1 ? sets.map(wireResult) : sets.length ? wireResult(sets[0]) : {};
        } finally {
          context.database = s.database;
          context.statusFlags =
            MySqlServerStatus.AutoCommit | (s.inTransaction ? MySqlServerStatus.InTransaction : 0);
        }
      } catch (e) {
        return wireError(e);
      }
    },
  });
}

function header(req: IncomingMessage, key: string) {
  const raw = req.headers[key];
  return Array.isArray(raw) ? raw[0] : raw;
}
const arrowTypes = {
  stream: 'application/vnd.apache.arrow.stream',
  file: 'application/vnd.apache.arrow.file',
} as const;
function queryFormat(accept = '') {
  let best = 0,
    format: keyof typeof arrowTypes | undefined;
  for (const range of accept.toLowerCase().split(',')) {
    const [mime, ...parameters] = range.trim().split(/\s*;\s*/);
    const weight = parameters.find((p) => p.startsWith('q='));
    const quality = weight ? Number(weight.slice(2)) : 1;
    if (!(quality > best && quality <= 1)) {
      continue;
    }
    if (mime === arrowTypes.stream) {
      format = 'stream';
    } else if (mime === arrowTypes.file) {
      format = 'file';
    } else if (mime === 'application/json') {
      format = undefined;
    } else {
      continue;
    }
    best = quality;
  }
  return format;
}
function headers(req: IncomingMessage): LoadOptions {
  const get = (name: string) => header(req, name);
  const bool = (name: string) => {
    const v = get(name);
    if (v === undefined) return;
    if (!/^(true|false|0|1)$/i.test(v)) fail('SYNTAX', 'Invalid ' + name);
    return /^(true|1)$/i.test(v);
  };
  const paths = get('jsonpaths');
  const mime = get('content-type')?.split(';', 1)[0].trim().toLowerCase();
  const arrow = mime === arrowTypes.stream ? 'arrowstream' : mime === arrowTypes.file ? 'arrow' : undefined;
  return {
    label: get('label'),
    format: (get('format')?.toLowerCase() ?? arrow) as LoadOptions['format'],
    columns: get('columns'),
    columnSeparator: get('column_separator'),
    lineDelimiter: get('line_delimiter'),
    enclose: get('enclose'),
    escape: get('escape'),
    skipLines: Number(get('skip_lines') ?? 0),
    trimDoubleQuotes: bool('trim_double_quotes'),
    stripOuterArray: bool('strip_outer_array'),
    readJsonByLine: bool('read_json_by_line'),
    jsonRoot: get('json_root'),
    jsonPaths: paths ? JSON.parse(paths) : undefined,
    numAsString: bool('num_as_string'),
    maxFilterRatio: Number(get('max_filter_ratio') ?? 0),
    partialColumns: bool('partial_columns'),
    partitions: get('partitions')
      ?.split(',')
      .map((s) => s.trim()),
    where: get('where'),
    mergeType: get('merge_type')?.toUpperCase() as LoadOptions['mergeType'],
    delete: get('delete'),
    twoPhaseCommit: bool('two_phase_commit'),
    compression: (
      get('compress_type') ?? get('content-encoding')
    )?.toLowerCase() as LoadOptions['compression'],
  };
}

const jdbcTypes: Record<string, string> = {
  INT: 'INTEGER',
  STRING: 'CHAR',
  VARCHAR: 'CHAR',
  DATETIME: 'DATETIME',
  BOOLEAN: 'BIT',
};
function meta(columns: ResultColumn[]) {
  return columns.map((col) => ({ name: col.name, type: jdbcTypes[kind(col)] ?? kind(col) }));
}
// Emit SQL numbers directly so all decimal places survive the JSON round trip.
function httpRows(batch: QueryResult) {
  const numeric = batch.columns.map((col) => ['LARGEINT', 'DECIMAL'].includes(kind(col)));
  return batch.rows
    .map(
      (row) =>
        '[' +
        batch.columns
          .map((col, i) => {
            const value = row[col.name];
            if (
              typeof value === 'bigint' ||
              (numeric[i] && typeof value === 'string' && /^-?(0|[1-9]\d*)(\.\d+)?$/.test(value))
            )
              return String(value);
            return json(value);
          })
          .join(',') +
        ']',
    )
    .join(',');
}
async function sendArrow(
  res: ServerResponse,
  chunks: AsyncIterable<Uint8Array>,
  format: keyof typeof arrowTypes,
  signal: AbortSignal,
) {
  for await (const chunk of chunks) {
    if (!res.headersSent) {
      res.writeHead(200, { 'content-type': arrowTypes[format] });
    }
    if (!res.write(chunk)) {
      await once(res, 'drain', { signal });
    }
  }
  res.end();
}
async function sendResult(
  res: ServerResponse,
  batches: AsyncIterable<QueryResult>,
  start: number,
  signal: AbortSignal,
  stream: boolean,
) {
  let started = false,
    hasRows = false;
  for await (const batch of batches) {
    if (!started) {
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
      res.write(
        '{"code":0,"msg":"success","data":{"type":"result_set","meta":' +
          json(meta(batch.columns)) +
          ',"data":[',
      );
      started = true;
    }
    if (!batch.rows.length) continue;
    if (!res.write((hasRows ? ',' : '') + httpRows(batch))) await once(res, 'drain', { signal });
    hasRows = true;
  }
  res.end('],"time":' + Math.ceil(performance.now() - start) + '}' + (stream ? '' : ',"count":0') + '}\n');
}
function httpServer(db: Doris, options: ServerOptions, user: string, password: string) {
  const limit = options.maxBodyBytes ?? 64 * 1024 * 1024;
  if (!Number.isSafeInteger(limit) || limit < 1) fail('DATA', 'Invalid HTTP body limit');
  const expected = Buffer.from('Basic ' + Buffer.from(user + ':' + password).toString('base64'));
  const handler = async (req: IncomingMessage, res: ServerResponse) => {
    const send = (body: unknown, status = 200) => {
      if (res.destroyed || res.writableEnded) return;
      res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
      res.end(json(body) + '\n');
    };
    const abort = new AbortController();
    res.once('close', () => {
      if (!res.writableFinished) abort.abort();
    });
    try {
      const url = new URL(req.url ?? '/', 'http://localhost');
      const parts = url.pathname
        .split('/')
        .slice(1)
        .map((s) => decodeURIComponent(s));
      const [api, a, b, action] = parts;
      if (api !== 'api') return send({ msg: 'Unknown endpoint' }, 404);
      if (req.method === 'GET' && a === 'health')
        return send({ code: 0, msg: 'success', data: { total_backend_num: 1, online_backend_num: 1 } });
      const supplied = Buffer.from(req.headers.authorization ?? '');
      if (
        (password || supplied.length) &&
        (supplied.length !== expected.length || !timingSafeEqual(supplied, expected))
      ) {
        res.setHeader('www-authenticate', 'Basic realm="Doris"');
        return send({ msg: 'Access denied' }, 401);
      }
      const tooLarge = () => {
        res.setHeader('connection', 'close');
        send({ msg: 'Request body exceeds configured limit' }, 413);
      };
      if (Number(req.headers['content-length']) > limit) return tooLarge();
      if (req.headers.expect?.toLowerCase() === '100-continue') res.writeContinue();
      let size = 0;
      async function* chunks(): AsyncGenerator<Buffer> {
        for await (const chunk of req.iterator({ destroyOnReturn: false })) {
          size += chunk.length;
          if (size > limit) {
            tooLarge();
            req.resume();
            throw new Error('Request body exceeds configured limit');
          }
          yield chunk;
        }
        if (!req.complete) throw new Error('Incomplete request body');
      }
      const load =
        req.method === 'PUT' && parts.length === 4 && action === '_stream_load'
          ? { ...headers(req), database: a }
          : undefined;
      if (load?.format === 'arrowstream' && (!load.compression || load.compression === 'plain')) {
        // IPC can end before HTTP. Check all remaining bytes before the reader
        // returns, including a disconnect or body limit violation after IPC EOS.
        const drain = async () => {
          if (!req.readableEnded && !res.writableEnded) {
            for await (const _ of chunks()) {
              /* discard */
            }
          }
        };
        async function* body() {
          try {
            yield* chunks();
          } finally {
            await drain();
          }
        }
        const result = await db.streamLoad(b, body(), { ...load, signal: abort.signal });
        // A duplicate label or an invalid mapping can skip the reader entirely.
        await drain();
        return send({ ...result, LoadBytes: size });
      }
      const buffers: Buffer[] = [];
      for await (const chunk of chunks()) buffers.push(chunk);
      const data = Buffer.concat(buffers, size);
      if (load) return send(await db.streamLoad(b, data, load));
      if (
        req.method === 'PUT' &&
        ((parts.length === 4 && action === '_stream_load_2pc') ||
          (parts.length === 3 && b === '_stream_load_2pc'))
      ) {
        const id = header(req, 'txn_id'),
          label = header(req, 'label'),
          op = header(req, 'txn_operation');
        if ((!id && !label) || (op !== 'commit' && op !== 'abort'))
          return send({ status: 'Fail', msg: 'Expected txn_id or label and txn_operation' }, 400);
        try {
          return send(await db.finishLoad(id ? Number(id) : label!, op, a));
        } catch (e) {
          return send({ status: 'Fail', msg: (e as Error).message });
        }
      }
      if (
        req.method === 'POST' &&
        parts.length === 4 &&
        a === 'query' &&
        ['internal', 'default_cluster'].includes(b)
      ) {
        const start = performance.now(),
          body = JSON.parse(data.toString('utf8'));
        if (typeof body?.stmt !== 'string' || !body.stmt.trim())
          return send({ code: 1, msg: 'Missing statement request body' }, 400);
        if (body.is_sync === false || body.is_sync === 0)
          return send({ code: 1, msg: 'Error', data: 'Async queries are unavailable' });
        const maxRows = body.limit ?? 1000;
        if (!Number.isSafeInteger(maxRows) || maxRows < 0)
          return send({ code: 1, msg: 'Invalid limit' }, 400);
        try {
          await using session = db.connect(action, user);
          const stream = header(req, 'x-doris-stream')?.toLowerCase() !== 'false';
          const signal = abort.signal;
          res.setHeader('vary', 'Accept');
          const format = queryFormat(header(req, 'accept'));
          if (format) {
            const chunks = session.arrowStream(body.stmt, [], {
              format,
              signal,
              maxRows: stream ? undefined : maxRows,
            });
            return await sendArrow(res, chunks, format, signal);
          }
          if (stream && ['SELECT', 'WITH', 'VALUES', 'EXPLAIN', '('].includes(lex(body.stmt)[0]?.key)) {
            return await sendResult(res, session.batches(body.stmt, [], { signal }), start, signal, true);
          }
          const result = await session.query(body.stmt, [], {
            maxRows: stream ? undefined : maxRows,
            signal,
          });
          if (result.columns.length) {
            async function* single() {
              yield result;
            }
            return await sendResult(res, single(), start, signal, stream);
          }
          return send({
            code: 0,
            msg: 'success',
            data: { type: 'exec_status', status: {}, time: Math.ceil(performance.now() - start) },
            ...(stream ? {} : { count: 0 }),
          });
        } catch (e) {
          if (res.headersSent) {
            res.destroy();
            return;
          }
          return send({
            code: 1,
            msg: 'Error',
            data: 'Failed to execute sql: ' + (e as Error).message,
            count: 0,
          });
        }
      }
      return send({ msg: 'Unknown endpoint' }, 404);
    } catch (e) {
      return send({ code: 1, msg: (e as Error).message }, 400);
    }
  };
  const server = createServer(handler);
  server.on('checkContinue', handler);
  return server;
}
export async function listen(db: Doris, options: ServerOptions): Promise<DorisServer> {
  const { host = '127.0.0.1', user = 'root', password = '' } = options;
  if (options.mysqlPort === false && options.httpPort === false)
    fail('DATA', 'Enable an HTTP or MySQL listener');
  if (!password && !['127.0.0.1', '::1', 'localhost'].includes(host))
    fail('DATA', 'Set a password to listen beyond loopback');
  const mysql = options.mysqlPort === false ? undefined : mysqlServer(db, options, user, password);
  const http = options.httpPort === false ? undefined : httpServer(db, options, user, password);
  let closing: Promise<void> | undefined;
  function close() {
    if (!closing) {
      const stop = new Promise<void>((resolve) => {
        if (!http?.listening) {
          resolve();
          return;
        }
        http.close(() => resolve());
        http.closeAllConnections();
      });
      closing = Promise.all([mysql?.close(), stop]).then(() => {});
    }
    return closing;
  }
  try {
    await mysql?.listen();
    if (http)
      await new Promise<void>((resolve, reject) => {
        http.once('error', reject);
        http.listen(options.httpPort || 0, host, () => {
          http.off('error', reject);
          resolve();
        });
      });
    return {
      mysql: (mysql?.address() as AddressInfo) ?? null,
      http: (http?.address() as AddressInfo) ?? null,
      close,
      [Symbol.asyncDispose]: close,
    };
  } catch (e) {
    await close();
    throw e;
  }
}
