import { randomUUID } from 'node:crypto';
import { gunzipSync, inflateSync } from 'node:zlib';
import { batchRows } from 'datafusion-typescript/arrow';
import { MemorySource, openParquet } from 'datafusion-typescript/files';
import type { Environment } from './dialect.js';
import { pathValue } from './functions.js';
import { select } from './query.js';
import { columnOf, dbOf, newTable, tableOf, unique, type Catalog, type Label, type Table } from './schema.js';
import { Cursor, DorisError, fail, lex, quote, split, type Token } from './sql.js';
import { coerce, json, scalar } from './types.js';
import { normalize, Writer, type InputRow } from './write.js';

export interface LoadOptions {
  database?: string;
  label?: string;
  format?: 'csv' | 'csv_with_names' | 'csv_with_names_and_types' | 'json' | 'parquet';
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
export type LoadInput = string | Uint8Array | readonly InputRow[];
const decode = (s: string) =>
  s.replace(/\\(?:x([\da-f]{2})|([trn]))/gi, (_m, hex, k) =>
    hex ? String.fromCharCode(parseInt(hex, 16)) : k === 't' ? '\t' : k === 'r' ? '\r' : '\n',
  );

function* csv(text: string, o: LoadOptions): Generator<(string | null)[]> {
  const separator = decode(o.columnSeparator ?? '\t'),
    line = decode(o.lineDelimiter ?? '\n');
  const enclose = o.enclose ?? (o.trimDoubleQuotes ? '"' : ''),
    escape = o.escape ?? '';
  if (!separator || !line || separator === line || enclose.length > 1 || escape.length > 1)
    fail('DATA', 'Invalid CSV delimiters');
  let fields: (string | null)[] = [],
    value = '',
    inside = false,
    quoted = false;
  const push = () => {
    fields.push(!quoted && value === '\\N' ? null : value);
    value = '';
    quoted = false;
  };
  for (let i = 0; i < text.length;) {
    if (inside) {
      const c = text[i++];
      if (c === enclose) {
        if (text[i] === enclose) {
          value += enclose;
          i++;
        } else inside = false;
      } else if (c === escape && i < text.length) value += text[i++];
      else value += c;
    } else if (!quoted && value === '' && text[i] === enclose) {
      inside = quoted = true;
      i++;
    } else if (text.startsWith(line, i)) {
      if (line === '\n' && value.endsWith('\r')) value = value.slice(0, -1);
      if (fields.length || value || quoted) {
        push();
        yield fields;
        fields = [];
      }
      i += line.length;
    } else if (text.startsWith(separator, i)) {
      push();
      i += separator.length;
    } else value += text[i++];
  }
  if (inside) fail('DATA', 'Unclosed CSV field');
  if (fields.length || value || quoted) {
    push();
    yield fields;
  }
}

function parse(text: string, asString = false): unknown {
  return JSON.parse(text, (_k, v, context?: { source?: string }) => {
    if (typeof v === 'number' && (asString || (Number.isInteger(v) && !Number.isSafeInteger(v))))
      return context?.source ?? String(v);
    return v;
  });
}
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
async function readRows(data: LoadInput, names: string[], o: LoadOptions, r: LoadResult) {
  const rows: InputRow[] = [];
  function add(value: unknown) {
    r.NumberTotalRows++;
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      r.NumberFilteredRows++;
      return;
    }
    const row = normalize(value as InputRow);
    const pairs = o.jsonPaths
      ? names.map((k, i) => [k, pathValue(value, o.jsonPaths![i])])
      : names.filter((k) => Object.hasOwn(row, k)).map((k) => [k, row[k]]);
    if (!pairs.some(([, v]) => v !== undefined)) {
      r.NumberFilteredRows++;
      return;
    }
    rows.push(Object.fromEntries(pairs.filter(([, v]) => v !== undefined)));
  }
  if (typeof data !== 'string' && !(data instanceof Uint8Array)) {
    for (const row of data) add(row);
    return rows;
  }
  let bytes: Uint8Array = typeof data === 'string' ? Buffer.from(data) : data;
  const opts = { maxOutputLength: 256 * 1024 * 1024 };
  if (o.compression === 'gzip' || o.compression === 'gz') bytes = gunzipSync(bytes, opts);
  else if (o.compression === 'deflate') bytes = inflateSync(bytes, opts);
  else if (o.compression && o.compression !== 'plain') fail('UNSUPPORTED', 'Unknown compression');
  if (o.format === 'parquet') {
    const file = await openParquet(new MemorySource(bytes));
    try {
      for await (const batch of file.read())
        for (const row of batchRows(batch, { dates: 'string', integers: 'bigint' })) add(row);
    } finally {
      await file.close();
    }
    return rows;
  }
  const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  if (o.format === 'json') {
    const lines = o.readJsonByLine ?? !o.stripOuterArray;
    for (const chunk of lines ? text.split(decode(o.lineDelimiter ?? '\n')) : [text]) {
      if (!chunk.trim()) continue;
      let value: unknown;
      try {
        value = parse(chunk, o.numAsString);
      } catch {
        r.NumberTotalRows++;
        r.NumberFilteredRows++;
        continue;
      }
      if (o.jsonRoot) value = pathValue(value, o.jsonRoot);
      if (o.stripOuterArray) {
        if (!Array.isArray(value)) fail('DATA', 'Expected an outer JSON array');
        for (const row of value) add(row);
      } else add(value);
    }
  } else {
    if (o.format && !['csv', 'csv_with_names', 'csv_with_names_and_types'].includes(o.format))
      fail('UNSUPPORTED', 'Unknown load format ' + o.format);
    let skip =
      o.format === 'csv_with_names' ? 1 : o.format === 'csv_with_names_and_types' ? 2 : (o.skipLines ?? 0);
    if (!Number.isSafeInteger(skip) || skip < 0) fail('DATA', 'Invalid skip_lines');
    for (const fields of csv(text, o)) {
      if (skip-- > 0) continue;
      r.NumberTotalRows++;
      if (fields.length !== names.length) r.NumberFilteredRows++;
      else rows.push(Object.fromEntries(names.map((k, i) => [k, fields[i]])));
    }
  }
  return rows;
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
  if (!map.expressions.size && !o.where && !o.delete) return { rows, removed };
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

export async function load(
  catalog: Catalog,
  env: Environment,
  name: string,
  data: LoadInput,
  o: LoadOptions,
): Promise<LoadResult> {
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
          : Buffer.byteLength(json(data)),
    LoadTimeMs: 0,
  };
  try {
    const db = dbOf(catalog, env.database);
    if (!/^[-a-zA-Z0-9_:]{1,128}$/.test(r.Label)) fail('DATA', 'Invalid load label');
    const old = db.labels.get(r.Label),
      pending = db.pending.get(r.Label);
    if (old || pending) {
      r.Status = 'Label Already Exists';
      r.ExistingJobStatus = old ? 'FINISHED' : 'RUNNING';
      r.TxnId = (old ?? pending!.info).id;
      r.Message = 'Label [' + r.Label + '] has already been used';
      return r;
    }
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
    const rows = await readRows(data, map.names, o, r);
    const transformed = await transform(catalog, env, t, rows, map, o, r);
    let firstError = '';
    for (const row of transformed.rows) {
      try {
        writer.add(row, o.mergeType === 'DELETE' || transformed.removed.has(row));
      } catch (e) {
        if (!(e instanceof DorisError) || e.code !== 'DATA') throw e;
        r.NumberFilteredRows++;
        firstError ||= e.message;
      }
    }
    if (r.NumberTotalRows === 0) fail('DATA', 'No data to load');
    if (r.NumberFilteredRows > ratio * (r.NumberTotalRows - r.NumberUnselectedRows))
      fail('DATA', 'Too many filtered rows' + (firstError ? ' — ' + firstError : ''));
    r.NumberLoadedRows = writer.count;
    r.TxnId = catalog.nextId++;
    const info: Label = {
      id: r.TxnId,
      table: name,
      total: r.NumberTotalRows,
      loaded: writer.count,
      filtered: r.NumberFilteredRows,
      bytes: r.LoadBytes,
      time: new Date().toISOString(),
    };
    const after = await writer.finish(catalog, env);
    if (o.twoPhaseCommit) {
      db.pending.set(r.Label, { before: t, after, info });
      r.TwoPhaseCommit = 'true';
    } else {
      db.tables.set(name, after);
      db.labels.set(r.Label, info);
    }
    r.Status = 'Success';
    r.Message = 'OK';
  } catch (e) {
    r.Message = e instanceof Error ? e.message : String(e);
  } finally {
    r.LoadTimeMs = Math.ceil(performance.now() - start);
  }
  return r;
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
