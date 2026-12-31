import { randomUUID } from 'node:crypto';
import type { Environment } from './dialect.js';
import { select } from './query.js';
import {
  columnOf,
  dbOf,
  newTable,
  tableOf,
  unique,
  type Catalog,
  type Database,
  type Label,
  type Table,
} from './schema.js';
import { Cursor, DorisError, fail, lex, quote, split, type Token } from './sql.js';
import { coerce, json, scalar } from './types.js';
import { Writer, type InputRow } from './write.js';
import { isStream, readRows } from './load-input.js';
export { isStream } from './load-input.js';

export interface LoadOptions {
  /** Checked before reading, between Arrow batches and at publication. */
  signal?: AbortSignal;
  database?: string;
  label?: string;
  /** Arrow accepts IPC files and streams. ArrowStream selects streaming IPC explicitly. */
  format?:
    'csv' | 'csv_with_names' | 'csv_with_names_and_types' | 'json' | 'parquet' | 'arrow' | 'arrowstream';
  columns?: string;
  columnSeparator?: string;
  lineDelimiter?: string;
  enclose?: string;
  escape?: string;
  skipLines?: number;
  trimDoubleQuotes?: boolean;
  stripOuterArray?: boolean;
  readJsonByLine?: boolean;
  jsonRoot?: string;
  jsonPaths?: string[];
  numAsString?: boolean;
  maxFilterRatio?: number;
  partialColumns?: boolean;
  partitions?: string[];
  where?: string;
  mergeType?: 'APPEND' | 'DELETE' | 'MERGE';
  delete?: string;
  twoPhaseCommit?: boolean;
  compression?: 'gz' | 'gzip' | 'deflate' | 'plain';
}
export interface LoadResult {
  TxnId: number;
  Label: string;
  Status: 'Success' | 'Fail' | 'Label Already Exists';
  Message: string;
  NumberTotalRows: number;
  NumberLoadedRows: number;
  NumberFilteredRows: number;
  NumberUnselectedRows: number;
  LoadBytes: number;
  LoadTimeMs: number;
  ExistingJobStatus?: 'FINISHED' | 'RUNNING';
  TwoPhaseCommit?: 'true';
}
export type LoadInput = string | Uint8Array | readonly InputRow[] | AsyncIterable<Uint8Array>;
function mapping(t: Table, o: LoadOptions) {
  const names: string[] = [],
    expressions = new Map<string, Token[]>();
  if (o.columns) {
    for (const ts of split(lex(o.columns))) {
      const c = new Cursor(ts),
        name = c.id();
      if (c.eat('=')) {
        columnOf(t, name);
        if (expressions.has(name) || c.done) fail('SYNTAX', 'Invalid column mapping for ' + name);
        expressions.set(name, c.rest());
      } else {
        c.end();
        names.push(name);
      }
    }
  } else names.push(...t.columns.filter((col) => !col.generated).map((col) => col.name));
  unique(names);
  if (
    o.jsonPaths &&
    (!Array.isArray(o.jsonPaths) ||
      o.jsonPaths.length !== names.length ||
      o.jsonPaths.some((p) => typeof p !== 'string'))
  )
    fail('SYNTAX', 'One JSON path is required per input column');
  return { names, expressions };
}

async function transform(
  catalog: Catalog,
  env: Environment,
  t: Table,
  rows: InputRow[],
  map: ReturnType<typeof mapping>,
  o: LoadOptions,
  r: LoadResult,
) {
  const removed = new Set<InputRow>();
  const columns = new Set([...map.names, ...map.expressions.keys()]);
  const internal = (initial: string) => {
    let name = initial;
    while (columns.has(name)) name += '_';
    return name;
  };
  const index = internal('__row'),
    remove = internal('__remove');
  const table = newTable(
    '__doris_input',
    map.names.map((name) => {
      const target = t.columns.find((col) => col.name === name);
      return {
        name,
        type: target && !map.expressions.has(name) ? target.type : scalar('STRING'),
        nullable: true,
      };
    }),
  );
  const source: InputRow[] = [];
  for (const row of rows) {
    try {
      const values = table.columns.map((col) => [
        col.name,
        coerce(Object.hasOwn(row, col.name) ? row[col.name] : null, col.type, col.name),
      ]);
      values.push([index, source.length]);
      table.rows.push(Object.fromEntries(values));
      source.push(row);
    } catch (e) {
      if (!(e instanceof DorisError) || e.code !== 'DATA') throw e;
      r.NumberFilteredRows++;
    }
  }
  table.columns.push({ name: index, type: scalar('INT'), nullable: false });
  // Doris filters the projected values. Keep each source row linked to its
  // projection so missing fields still take defaults or retain old values.
  const mapped = lex('SELECT ' + quote(index));
  for (const name of map.names) if (!map.expressions.has(name)) mapped.push(...lex(', ' + quote(name)));
  for (const [name, expression] of map.expressions) {
    mapped.push(...lex(', ('), ...expression, ...lex(') AS ' + quote(name)));
  }
  mapped.push(...lex('FROM __doris_input'));
  const query = lex('SELECT *');
  if (o.delete) query.push(...lex(', (' + o.delete + ') AS ' + quote(remove)));
  query.push(...lex('FROM ('), ...mapped, ...lex(') AS mapped'));
  if (o.where) query.push(...lex('WHERE ' + o.where));
  const selected = await select(catalog, env, query, { extra: table });
  r.NumberUnselectedRows = source.length - selected.rows.length;
  const output = selected.rows.map((row) => {
    const out = source[Number(row[index])];
    for (const name of map.expressions.keys())
      Object.defineProperty(out, name, {
        value: row[name],
        enumerable: true,
        configurable: true,
        writable: true,
      });
    if (o.delete && row[remove]) removed.add(out);
    return out;
  });
  return { rows: output, removed };
}

export interface StagedLoad {
  result: LoadResult;
  publish?: (catalog: Catalog) => boolean;
}

export async function stageLoad(
  catalog: Catalog,
  env: Environment,
  name: string,
  data: LoadInput,
  o: LoadOptions,
): Promise<StagedLoad> {
  const start = performance.now();
  const r: LoadResult = {
    TxnId: 0,
    Label: o.label ?? randomUUID(),
    Status: 'Fail',
    Message: '',
    NumberTotalRows: 0,
    NumberLoadedRows: 0,
    NumberFilteredRows: 0,
    NumberUnselectedRows: 0,
    LoadBytes:
      typeof data === 'string'
        ? Buffer.byteLength(data)
        : data instanceof Uint8Array
          ? data.byteLength
          : isStream(data)
            ? 0
            : Buffer.byteLength(json(data)),
    LoadTimeMs: 0,
  };
  const duplicate = (db: Database) => {
    const old = db.labels.get(r.Label),
      pending = db.pending.get(r.Label);
    if (!old && !pending) return false;
    r.Status = 'Label Already Exists';
    r.ExistingJobStatus = old ? 'FINISHED' : 'RUNNING';
    r.TxnId = (old ?? pending!.info).id;
    r.Message = 'Label [' + r.Label + '] has already been used';
    return true;
  };
  try {
    env.signal?.throwIfAborted();
    const db = dbOf(catalog, env.database);
    if (!/^[-a-zA-Z0-9_:]{1,128}$/.test(r.Label)) fail('DATA', 'Invalid load label');
    if (duplicate(db)) return { result: r };
    const t = tableOf(db, name),
      ratio = o.maxFilterRatio ?? 0;
    if (!(ratio >= 0 && ratio <= 1)) fail('DATA', 'max_filter_ratio must be between 0 and 1');
    if (o.mergeType && !['APPEND', 'MERGE', 'DELETE'].includes(o.mergeType))
      fail('DATA', 'Invalid merge type');
    if ((o.mergeType === 'MERGE') !== !!o.delete) fail('DATA', 'MERGE requires a delete expression');
    const map = mapping(t, o),
      writer = new Writer(t, {
        partial: o.partialColumns,
        partitions: o.partitions,
        delete: o.mergeType === 'DELETE',
      });
    let firstError = '';
    const write = (row: InputRow, remove = false) => {
      try {
        writer.add(row, o.mergeType === 'DELETE' || remove);
      } catch (e) {
        if (!(e instanceof DorisError) || e.code !== 'DATA') throw e;
        r.NumberFilteredRows++;
        firstError ||= e.message;
      }
    };
    if (map.expressions.size || o.where || o.delete) {
      const rows: InputRow[] = [];
      await readRows(data, map.names, o, r, (row) => rows.push(row));
      const transformed = await transform(catalog, env, t, rows, map, o, r);
      for (const row of transformed.rows) write(row, transformed.removed.has(row));
    } else {
      await readRows(data, map.names, o, r, write);
    }
    if (r.NumberTotalRows === 0) fail('DATA', 'No data to load');
    const considered = r.NumberTotalRows - r.NumberUnselectedRows;
    if (considered > 0 && r.NumberFilteredRows / considered > ratio) {
      fail('DATA', 'Too many filtered rows' + (firstError ? ' — ' + firstError : ''));
    }
    const after = await writer.finish(catalog, env);
    // An upload may span other commits. Publish only its own change against
    // the latest catalog, assigning the transaction ID inside the commit queue.
    const publish = (next: Catalog) => {
      if (env.signal?.aborted) {
        r.Message = 'Stream Load cancelled';
        return false;
      }
      const current = next.databases.get(env.database);
      if (current && duplicate(current)) return false;
      if (!current || current.tables.get(name) !== t) {
        r.Message = 'Table changed during Stream Load. Retry the load.';
        return false;
      }
      r.NumberLoadedRows = writer.count;
      r.TxnId = next.nextId++;
      const info: Label = {
        id: r.TxnId,
        table: name,
        total: r.NumberTotalRows,
        loaded: writer.count,
        filtered: r.NumberFilteredRows,
        bytes: r.LoadBytes,
        time: new Date().toISOString(),
      };
      if (o.twoPhaseCommit) {
        current.pending.set(r.Label, { before: t, after, info });
        r.TwoPhaseCommit = 'true';
      } else {
        current.tables.set(name, after);
        current.labels.set(r.Label, info);
      }
      r.Status = 'Success';
      r.Message = 'OK';
      return true;
    };
    return { result: r, publish };
  } catch (e) {
    r.Message = e instanceof Error ? e.message : String(e);
  } finally {
    r.LoadTimeMs = Math.ceil(performance.now() - start);
  }
  return { result: r };
}
export function finishLoad(catalog: Catalog, database: string, id: number | string, op: 'commit' | 'abort') {
  const db = dbOf(catalog, database);
  const label = typeof id === 'number' ? [...db.pending].find(([, p]) => p.info.id === id)?.[0] : id;
  const pending = label && db.pending.get(label);
  if (!pending || !label) return fail('CATALOG', 'Unknown prepared load ' + id);
  if (op === 'commit') {
    if (db.tables.get(pending.info.table) !== pending.before)
      fail('CONFLICT', 'Table changed after prepare. Abort and retry the load.');
    db.tables.set(pending.info.table, pending.after);
    db.labels.set(label, { ...pending.info, time: new Date().toISOString() });
  } else if (op !== 'abort') fail('SYNTAX', 'Expected commit or abort');
  db.pending.delete(label);
  return { status: 'Success', msg: op === 'commit' ? 'transaction committed' : 'transaction aborted' };
}
