import { batchPartitions, checkRange, rangeUnit, tupleCompare } from './partition.js';
export { partitionOf } from './partition.js';
import { display, Cursor, fail, literal, lower, quote, split, type Token } from './sql.js';
import { canKey, coerce, isNumeric, readType, typeSQL, type Row, type Type, type Value } from './types.js';

const reducers = [
  'SUM',
  'MAX',
  'MIN',
  'REPLACE',
  'REPLACE_IF_NOT_NULL',
  'BITMAP_UNION',
  'HLL_UNION',
] as const;
type Reducer = (typeof reducers)[number];
export type Model = 'DUPLICATE' | 'UNIQUE' | 'AGGREGATE';
export interface Column {
  name: string;
  type: Type;
  nullable: boolean;
  aggregate?: Reducer;
  default?: Value;
  dynamic?: 'CURRENT_TIMESTAMP' | 'CURRENT_DATE';
  auto?: bigint;
  comment?: string;
  generated?: Token[];
}
export interface Partition {
  name: string;
  lower?: Value[];
  upper?: Value[];
  values?: Value[][];
}
export interface Partitioning {
  method: 'RANGE' | 'LIST';
  auto?: boolean;
  unit?: string;
  columns: string[];
  partitions: Partition[];
}
export interface Deletion {
  sequence: Value;
  partition?: string;
}
export interface Table {
  name: string;
  model: Model;
  columns: Column[];
  keys: string[];
  properties: Record<string, string>;
  comment?: string;
  distribution?: string[];
  buckets?: number | 'AUTO';
  partitioning?: Partitioning;
  rows: Row[];
  deletions?: ReadonlyMap<string, Deletion>;
  next: bigint;
  view?: Token[];
}
export interface Label {
  id: number;
  table: string;
  loaded: number;
  filtered: number;
  total: number;
  bytes: number;
  time: string;
}
export interface Pending {
  before: Table;
  after: Table;
  info: Label;
}
export interface Database {
  tables: Map<string, Table>;
  labels: Map<string, Label>;
  pending: Map<string, Pending>;
}
export interface Catalog {
  databases: Map<string, Database>;
  nextId: number;
}
export function emptyDB(): Database {
  return { tables: new Map(), labels: new Map(), pending: new Map() };
}
export const dbOf = (catalog: Catalog, name: string) =>
  catalog.databases.get(name) ?? fail('CATALOG', 'Unknown database ' + name);
export const tableOf = (db: Database, name: string) =>
  db.tables.get(name) ?? fail('CATALOG', 'Unknown table ' + name);
export function columnOf(t: Table, name: string) {
  return (
    t.columns.find((col) => col.name === name) ?? fail('CATALOG', 'Unknown column ' + name + ' in ' + t.name)
  );
}
export function unique(names: string[], what = 'column') {
  if (new Set(names).size !== names.length) fail('SYNTAX', 'Duplicate ' + what + ' name');
}
export function column(c: Cursor): Column {
  const name = c.id(),
    type = readType(c);
  const col: Column = { name, type, nullable: true };
  while (!c.done) {
    if (c.eat('NOT', 'NULL')) col.nullable = false;
    else if (c.eat('NULL')) col.nullable = true;
    else if (c.eat('COMMENT')) col.comment = c.value();
    else if (c.eat('GENERATED', 'ALWAYS', 'AS') || c.eat('AS')) {
      col.generated = c.group();
      if (
        !col.generated.length ||
        col.generated.some(
          (t) =>
            [
              'SELECT',
              'WITH',
              'OVER',
              'RAND',
              'RANDOM',
              'NOW',
              'CURRENT_TIMESTAMP',
              'CURRENT_DATE',
              'UUID',
            ].includes(t.key) || t.key.startsWith('@'),
        )
      )
        fail('SYNTAX', 'Expected a deterministic expression of earlier columns');
      c.eat('STORED');
    } else if (c.eat('AUTO_INCREMENT')) {
      col.auto = 1n;
      if (c.eat('(')) {
        col.auto = BigInt(c.int());
        c.expect(')');
      }
    } else if (c.eat('DEFAULT')) {
      if (c.eat('NULL')) col.default = null;
      else if (c.eat('CURRENT_TIMESTAMP') || c.eat('NOW')) {
        col.dynamic = 'CURRENT_TIMESTAMP';
        if (c.eat('(')) {
          if (!c.eat(')')) {
            c.int();
            c.expect(')');
          }
        }
      } else if (c.eat('CURRENT_DATE')) {
        col.dynamic = 'CURRENT_DATE';
        c.eat('(', ')');
      } else col.default = coerce(c.value(), type, name);
    } else if (reducers.includes(c.key as Reducer) && !col.aggregate) col.aggregate = c.next().key as Reducer;
    else c.error('column definition');
  }
  if (col.dynamic && !['DATE', 'DATETIME'].includes(type.kind))
    fail('SYNTAX', 'Expected a date or datetime column for ' + col.dynamic);
  if (col.default === null && !col.nullable) fail('SYNTAX', 'NULL default for required column ' + name);
  return col;
}
export function newTable(name: string, columns: Column[]): Table {
  return {
    name,
    columns,
    model: 'DUPLICATE',
    keys: [],
    properties: {},
    rows: [],
    next: columns.find((col) => col.auto != null)?.auto ?? 1n,
  };
}
export function properties(c: Cursor) {
  const entries = split(c.group()).map((ts) => {
    const entry = new Cursor(ts),
      key = lower(entry.value());
    entry.expect('=');
    const value = entry.value();
    entry.end();
    return [key, value] as const;
  });
  unique(
    entries.map(([k]) => k),
    'property',
  );
  return Object.fromEntries(entries);
}
export function readPartition(c: Cursor, p: Partitioning, t: Table): Partition {
  c.expect('PARTITION');
  const name = c.id(true);
  c.expect('VALUES');
  const cols = p.columns.map((k) => columnOf(t, k));
  function tuple(ts: Token[], range = false) {
    const values: Value[] = [];
    const items = split(ts);
    if (items.length !== cols.length && !(range && items.length === 1 && ts[0].key === 'MAXVALUE'))
      fail('SYNTAX', 'Wrong number of partition columns');
    for (const [i, part] of items.entries()) {
      const item = new Cursor(part);
      if (range && item.eat('MAXVALUE')) {
        item.end();
        if (items.slice(i + 1).some((rest) => rest.length !== 1 || rest[0].key !== 'MAXVALUE'))
          fail('SYNTAX', 'Expected a MAXVALUE suffix');
        break;
      }
      const v = item.eat('NULL') ? null : coerce(item.value(), cols[i].type, cols[i].name);
      item.end();
      values.push(v);
    }
    return values;
  }
  if (p.method === 'RANGE') {
    let lo: Value[] | undefined, hi: Value[];
    if (c.eat('LESS', 'THAN')) {
      lo = p.partitions.at(-1)?.upper;
      hi = c.eat('MAXVALUE') ? [] : tuple(c.group(), true);
    } else {
      c.expect('[');
      lo = tuple(c.group(), true);
      c.expect(',');
      hi = tuple(c.group(), true);
      c.expect(')');
    }
    checkRange(p, cols, { name, lower: lo, upper: hi });
    return { name, lower: lo, upper: hi };
  }
  c.expect('IN');
  const values = split(c.group()).map((part) => {
    if (part[0]?.key !== '(') return tuple(part);
    const sub = new Cursor(part);
    const v = tuple(sub.group());
    sub.end();
    return v;
  });
  const seen = p.partitions.flatMap((x) => x.values!);
  for (const v of values) {
    if (seen.some((s) => tupleCompare(s, v, cols) === 0)) fail('SYNTAX', 'Duplicate partition value');
    seen.push(v);
  }
  return { name, values };
}
export function definition(c: Cursor, name: string, columns?: Column[]) {
  if (!columns) {
    c.expect('(');
    columns = [];
    do {
      const start = c.pos;
      let nesting = 0,
        parens = 0;
      while (!c.done) {
        if (!nesting && [',', ')'].includes(c.key)) break;
        const k = c.next().key;
        if (k === '(') {
          parens++;
          nesting++;
        }
        if (k === ')') {
          parens--;
          nesting--;
        }
        if (!parens && k === '<') nesting++;
        if (!parens && k === '>') nesting--;
      }
      columns.push(column(new Cursor(c.tokens.slice(start, c.pos))));
    } while (c.eat(','));
    c.expect(')');
  }
  const table = newTable(name, columns);
  if (c.eat('ENGINE')) {
    c.eat('=');
    c.expect('OLAP');
  }
  if (['UNIQUE', 'DUPLICATE', 'AGGREGATE'].includes(c.key)) {
    table.model = c.next().key as Model;
    c.expect('KEY');
    table.keys = c.ids();
  } else {
    for (const col of columns) {
      if (!canKey(col.type) || col.generated || table.keys.length === 3) break;
      table.keys.push(col.name);
      if (col.type.kind === 'VARCHAR') break;
    }
  }
  if (c.eat('COMMENT')) table.comment = c.value();
  const auto = c.eat('AUTO');
  if (auto || c.key === 'PARTITION') {
    c.expect('PARTITION', 'BY');
    if (c.key !== 'RANGE' && c.key !== 'LIST') c.error('RANGE or LIST');
    const method = c.next().key as Partitioning['method'];
    const p: Partitioning = { method, auto, columns: [], partitions: [] };
    if (auto && method === 'RANGE') {
      c.expect('(', 'DATE_TRUNC', '(');
      p.columns = [c.id()];
      c.expect(',');
      p.unit = rangeUnit(c.value());
      c.expect(')', ')');
      const key = columnOf(table, p.columns[0]);
      if (key.nullable || !['DATE', 'DATETIME'].includes(key.type.kind))
        fail('SYNTAX', 'AUTO RANGE requires a non-nullable date or datetime');
      if (key.type.kind === 'DATE' && !['day', 'month', 'year'].includes(p.unit))
        fail('SYNTAX', 'Sub-day partitions require DATETIME');
    } else p.columns = c.ids();
    if (c.eat('(')) {
      if (!c.eat(')')) {
        do {
          if (c.current?.key === 'FROM' && p.method === 'RANGE' && p.columns.length === 1) {
            const key = columnOf(table, p.columns[0]);
            const batch = batchPartitions(c, key);
            for (const part of batch) checkRange(p, [key], part);
            p.partitions.push(...batch);
          } else p.partitions.push(readPartition(c, p, table));
        } while (c.eat(','));
        c.expect(')');
      }
    } else if (!auto) c.error('partition definitions');
    table.partitioning = p;
  }
  if (c.eat('DISTRIBUTED', 'BY')) {
    if (c.eat('HASH')) table.distribution = c.ids();
    else {
      c.expect('RANDOM');
      table.distribution = [];
    }
    if (c.eat('BUCKETS')) table.buckets = c.eat('AUTO') ? 'AUTO' : c.int();
  }
  if (c.eat('PROPERTIES')) table.properties = properties(c);
  if (table.model === 'DUPLICATE' && table.properties.enable_duplicate_without_keys_by_default === 'true')
    table.keys = [];
  validate(table);
  return table;
}
export function validate(t: Table) {
  if (!t.columns.length) fail('SYNTAX', 'Expected at least one column');
  unique(t.columns.map((col) => col.name));
  unique(t.keys, 'key');
  if (!t.keys.length && t.model !== 'DUPLICATE') fail('SYNTAX', 'Expected key columns');
  for (const [i, key] of t.keys.entries()) {
    const col = columnOf(t, key);
    if (t.columns[i] !== col) fail('SYNTAX', 'Key columns must be a leading prefix in schema order');
    if (!canKey(col.type)) fail('SYNTAX', typeSQL(col.type) + ' cannot be a key');
  }
  if (!t.distribution?.length && t.distribution && t.model !== 'DUPLICATE')
    fail('SYNTAX', 'RANDOM distribution requires DUPLICATE KEY');
  if (t.buckets === 0) fail('SYNTAX', 'BUCKETS must be positive');
  for (const names of [t.distribution ?? [], t.partitioning?.columns ?? []]) {
    unique(names);
    for (const k of names) {
      columnOf(t, k);
      if (t.model !== 'DUPLICATE' && !t.keys.includes(k))
        fail('SYNTAX', 'Partition and distribution columns must be key columns');
    }
  }
  if (t.partitioning) {
    unique(
      t.partitioning.partitions.map((p) => p.name),
      'partition',
    );
    for (const name of t.partitioning.columns) {
      const col = columnOf(t, name);
      if (
        !canKey(col.type) ||
        col.type.kind === 'DECIMAL' ||
        (t.partitioning.method === 'RANGE' && ['VARCHAR', 'CHAR', 'BOOLEAN'].includes(col.type.kind))
      )
        fail('SYNTAX', 'Invalid partition type ' + col.type.kind);
    }
  }
  for (const col of t.columns) {
    const agg = col.aggregate;
    if (
      col.generated &&
      (t.keys.includes(col.name) ||
        t.partitioning?.columns.includes(col.name) ||
        col.default !== undefined ||
        col.dynamic ||
        col.auto != null ||
        t.model === 'AGGREGATE' ||
        sequence(t) === col.name)
    )
      fail('SYNTAX', 'Generated expressions require a regular value column');
    if ((t.model === 'AGGREGATE' && !t.keys.includes(col.name)) !== Boolean(agg))
      fail('SYNTAX', 'Only AGGREGATE KEY value columns require an aggregation function: ' + col.name);
    if (agg === 'SUM' && !isNumeric(col.type)) fail('SYNTAX', 'SUM requires a numeric column');
    if (
      (agg === 'BITMAP_UNION' && col.type.kind !== 'BITMAP') ||
      (agg === 'HLL_UNION' && col.type.kind !== 'HLL')
    )
      fail('SYNTAX', 'Incompatible aggregation type for ' + col.name);
    if (
      col.auto != null &&
      (col.type.kind !== 'BIGINT' || col.nullable || t.model === 'AGGREGATE' || col.default !== undefined)
    )
      fail('SYNTAX', 'AUTO_INCREMENT requires BIGINT NOT NULL in a duplicate or unique key table');
  }
  if (t.columns.filter((col) => col.auto != null).length > 1)
    fail('SYNTAX', 'Only one AUTO_INCREMENT column is allowed');
  const seq = sequence(t);
  if (
    seq &&
    (t.model !== 'UNIQUE' ||
      !['TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'LARGEINT', 'DATE', 'DATETIME'].includes(
        columnOf(t, seq).type.kind,
      ))
  )
    fail('SYNTAX', 'A sequence needs an integer or date column on UNIQUE KEY');
  if (t.properties['function_column.sequence_type'])
    fail('UNSUPPORTED', 'Use function_column.sequence_col to map a sequence column');
}
export const sequence = (t: Table) => t.properties['function_column.sequence_col']?.toLowerCase();
const stringSQL = (s: string) => literal(s.replaceAll('\\', '\\\\'));
export const idsSQL = (keys: string[]) => '(' + keys.map(quote).join(', ') + ')';
export function columnSQL(col: Column) {
  let s =
    quote(col.name) +
    ' ' +
    typeSQL(col.type) +
    (col.aggregate ? ' ' + col.aggregate : '') +
    (col.nullable ? ' NULL' : ' NOT NULL');
  if (col.generated) s += ' GENERATED ALWAYS AS (' + display(col.generated) + ')';
  if (col.auto != null) s += ' AUTO_INCREMENT(' + col.auto + ')';
  if (col.dynamic) s += ' DEFAULT ' + col.dynamic;
  else if (col.default !== undefined)
    s += ' DEFAULT ' + (col.default === null ? 'NULL' : stringSQL(String(col.default)));
  return s + (col.comment ? ' COMMENT ' + stringSQL(col.comment) : '');
}
export function partitionSQL(p: Partition, width: number) {
  const tuple = (xs: Value[]) =>
    '(' +
    (xs.length
      ? xs
          .map((v) => (v === null ? 'NULL' : stringSQL(String(v))))
          .concat(Array(width - xs.length).fill('MAXVALUE'))
          .join(', ')
      : 'MAXVALUE') +
    ')';
  return (
    'PARTITION ' +
    quote(p.name) +
    ' VALUES ' +
    (p.values
      ? 'IN (' + p.values.map(tuple).join(', ') + ')'
      : p.lower
        ? '[' + tuple(p.lower) + ', ' + tuple(p.upper!) + ')'
        : 'LESS THAN ' + tuple(p.upper!))
  );
}
export function createSQL(t: Table) {
  let s =
    'CREATE TABLE ' + quote(t.name) + ' (\n  ' + t.columns.map(columnSQL).join(',\n  ') + '\n) ENGINE=OLAP';
  if (t.keys.length) s += '\n' + t.model + ' KEY' + idsSQL(t.keys);
  if (t.comment) s += '\nCOMMENT ' + stringSQL(t.comment);
  const p = t.partitioning;
  if (p)
    s +=
      '\n' +
      (p.auto ? 'AUTO ' : '') +
      'PARTITION BY ' +
      p.method +
      (p.unit ? '(date_trunc(' + quote(p.columns[0]) + ', ' + literal(p.unit) + '))' : idsSQL(p.columns)) +
      ' (\n  ' +
      p.partitions.map((part) => partitionSQL(part, p.columns.length)).join(',\n  ') +
      '\n)';
  if (t.distribution)
    s +=
      '\nDISTRIBUTED BY ' +
      (t.distribution.length ? 'HASH' + idsSQL(t.distribution) : 'RANDOM') +
      (t.buckets ? ' BUCKETS ' + t.buckets : '');
  if (Object.keys(t.properties).length)
    s +=
      '\nPROPERTIES (' +
      Object.entries(t.properties)
        .map(([k, v]) => stringSQL(k) + ' = ' + stringSQL(v))
        .join(', ') +
      ')';
  return s;
}
