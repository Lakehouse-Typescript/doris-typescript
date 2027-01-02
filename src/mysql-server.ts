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
import { DorisError, like, lower, quote } from './sql.js';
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

export const kind = (column: ResultColumn) => column.type.split(/[<(]/)[0].toUpperCase();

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

export function mysqlServer(db: Doris, options: ServerOptions, user: string, password: string) {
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
