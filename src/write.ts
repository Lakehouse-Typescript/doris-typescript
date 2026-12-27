import type { Environment } from './dialect.js';
import { select } from './query.js';
import { checkPartitions } from './partition.js';
import { columnOf, partitionOf, sequence, unique, type Catalog, type Column, type Table } from './schema.js';
import { fail, lower, lex } from './sql.js';
import { coerce, compare, Exact, json, type Row, type Value } from './types.js';

export interface WriteOptions {
  partial?: boolean;
  overwrite?: boolean;
  partitions?: string[];
  delete?: boolean;
}
export type InputRow = Record<string, unknown>;
export function checkNames(t: Table, names: string[], allowUnknown = false) {
  unique(names);
  if (!allowUnknown) for (const name of names) columnOf(t, name);
}
export function normalize(input: InputRow): InputRow {
  const entries = Object.entries(input).map(([k, v]) => [lower(k), v] as const);
  unique(entries.map(([k]) => k));
  return Object.fromEntries(entries);
}
export function defaultValue(col: Column, now: Date): Value {
  if (col.dynamic)
    return coerce(col.dynamic === 'CURRENT_DATE' ? now.toISOString().slice(0, 10) : now, col.type, col.name);
  return col.default ?? null;
}
function combine(col: Column, a: Value, b: Value) {
  if (col.aggregate === 'REPLACE') return b;
  if (b === null) return a;
  if (a === null) return b;
  switch (col.aggregate) {
    case 'REPLACE_IF_NOT_NULL':
      return b;
    case 'SUM':
      return coerce(new Exact(String(a)).add(String(b)).toFixed(), col.type, col.name);
    case 'MIN':
      return compare(a, b, col.type) <= 0 ? a : b;
    case 'MAX':
      return compare(a, b, col.type) >= 0 ? a : b;
    case 'HLL_UNION':
    case 'BITMAP_UNION':
      return json([...new Set([...JSON.parse(String(a)), ...JSON.parse(String(b))])].sort());
    default:
      return fail('SYNTAX', 'Missing aggregation function on ' + col.name);
  }
}

// A batch owns its row array. Committed rows stay immutable even when a later row fails.
export class Writer {
  private readonly positions = new Map<string, number>();
  private readonly rows: (Row | undefined)[];
  private readonly now = new Date();
  private readonly seq?: string;
  private readonly keys: Column[];
  private next: bigint;
  readonly table: Table;
  readonly options: WriteOptions;
  count = 0;
  constructor(t: Table, opts: WriteOptions = {}) {
    if (t.view) fail('SYNTAX', 'Cannot write to a view');
    if ((opts.partial || opts.delete) && t.model !== 'UNIQUE')
      fail('SYNTAX', 'Partial updates and marked deletions require UNIQUE KEY');
    if (opts.partial && t.properties.enable_unique_key_merge_on_write === 'false')
      fail('SYNTAX', 'Partial updates require merge on write');
    if (opts.partitions) checkPartitions(t, opts.partitions);
    this.options = opts;
    this.table = t.partitioning?.auto
      ? { ...t, partitioning: { ...t.partitioning, partitions: t.partitioning.partitions.slice() } }
      : t;
    this.seq = sequence(t);
    this.next = t.next;
    this.keys = t.keys.map((k) => columnOf(t, k));
    this.rows = opts.overwrite
      ? opts.partitions
        ? t.rows.filter((row) => !opts.partitions!.includes(partitionOf(t, row)))
        : []
      : t.rows.slice();
    if (t.model !== 'DUPLICATE') this.rows.forEach((row, i) => this.positions.set(this.key(row!), i));
  }
  private key(row: Row) {
    return json(this.table.keys.map((k) => row[k]));
  }
  add(input: InputRow, remove = this.options.delete) {
    const t = this.table;
    let next = this.next;
    const row: Row = Object.create(null);
    const supplied = (name: string) => Object.hasOwn(input, name) && input[name] !== undefined;
    const fill = (col: Column, old?: Row) => {
      const k = col.name;
      const specified = supplied(k);
      if (col.generated) {
        if (specified) fail('DATA', 'Use DEFAULT for generated column ' + k);
        return;
      }
      let v: Value;
      if (!specified && old && (this.options.partial || col.auto != null)) v = old[k];
      else if (col.auto != null && (!specified || input[k] === null)) v = coerce(next++, col.type, k);
      else v = specified ? coerce(input[k], col.type, k) : defaultValue(col, this.now);
      if (v === null && !col.nullable) fail('DATA', 'Required column ' + k + ' cannot be NULL');
      row[k] = v;
    };
    for (const col of this.keys) {
      if ((this.options.partial || remove) && !supplied(col.name))
        fail('DATA', 'Missing key column ' + col.name);
      fill(col);
    }
    const key = t.model === 'DUPLICATE' ? '' : this.key(row);
    const position = this.positions.get(key),
      old = position === undefined ? undefined : this.rows[position];
    if (remove && t.model !== 'UNIQUE') fail('SYNTAX', 'Marked deletions require UNIQUE KEY');
    if (this.seq && !this.options.partial && !supplied(this.seq) && !columnOf(t, this.seq).dynamic)
      fail('DATA', 'Missing sequence column ' + this.seq);
    for (const col of t.columns)
      if (!Object.hasOwn(row, col.name) && (!remove || col.name === this.seq)) fill(col, old);
    if (t.partitioning) {
      const p = partitionOf(t, row, !this.options.partitions);
      if (this.options.partitions && !this.options.partitions.includes(p))
        fail('DATA', 'Row falls outside selected partitions');
    }
    if (old && this.seq && compare(row[this.seq], old[this.seq], columnOf(t, this.seq).type) < 0) {
      this.count++;
      return;
    }
    if (old && t.model === 'AGGREGATE') {
      for (const col of t.columns)
        if (col.aggregate) row[col.name] = combine(col, old[col.name], row[col.name]);
    }
    if (remove) {
      if (position !== undefined) {
        this.rows[position] = undefined;
        this.positions.delete(key);
      }
    } else if (position !== undefined) this.rows[position] = row;
    else {
      if (t.model !== 'DUPLICATE') this.positions.set(key, this.rows.length);
      this.rows.push(row);
    }
    this.next = next;
    this.count++;
  }
  async finish(catalog: Catalog, env: Environment) {
    const t = {
      ...this.table,
      next: this.next,
      rows: this.rows.filter((row): row is Row => row !== undefined),
    };
    await generated(catalog, env, t);
    return t;
  }
}

// Generated values are evaluated in definition order. Only rows created by this batch lack those fields.
export async function generated(catalog: Catalog, env: Environment, t: Table, validateOnly = false) {
  for (const [i, col] of t.columns.entries()) {
    if (!col.generated) continue;
    const rows = validateOnly ? [] : t.rows.filter((row) => !Object.hasOwn(row, col.name));
    if (!rows.length && !validateOnly) continue;
    const source = { ...t, name: '__doris_generated', columns: t.columns.slice(0, i), rows };
    const query = [...lex('SELECT ('), ...col.generated, ...lex(') AS val FROM __doris_generated')];
    const projected = await select(catalog, env, query, {
      extra: source,
      schemaOnly: validateOnly,
      scalarProjection: true,
    });
    if (projected.rows.length !== rows.length) fail('DATA', 'Expected one generated value per row');
    for (const [idx, row] of rows.entries()) {
      const value = coerce(projected.rows[idx].val, col.type, col.name);
      if (value === null && !col.nullable) fail('DATA', 'Generated a NULL for ' + col.name);
      row[col.name] = value;
    }
  }
}
