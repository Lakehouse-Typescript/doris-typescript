import type { Environment } from './dialect.js';
import { select } from './query.js';
import { checkPartitions } from './partition.js';
import {
  columnOf,
  partitionOf,
  sequence,
  unique,
  type Catalog,
  type Column,
  type Deletion,
  type Table,
} from './schema.js';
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

function keyOf(t: Table, row: Row) {
  return json(t.keys.map((k) => row[k]));
}

// SQL DELETE already selected live rows. Keep their versions without rebuilding the key index.
export function deleteRows(t: Table, affected: ReadonlyMap<number, Row>): Table {
  const rows = t.rows.filter((_, i) => !affected.has(i));
  const seq = sequence(t);
  if (!seq || !affected.size) {
    return { ...t, rows };
  }
  const deletions = new Map(t.deletions);
  for (const i of affected.keys()) {
    const row = t.rows[i];
    const partition = t.partitioning ? partitionOf(t, row) : undefined;
    deletions.set(keyOf(t, row), { sequence: row[seq], partition });
  }
  return { ...t, rows, deletions };
}

// Replacing a partition resets its sequence history, including keys without live rows.
export function clearRows(t: Table, partitions?: string[]): Pick<Table, 'rows' | 'deletions'> {
  if (!partitions) {
    return { rows: [], deletions: undefined };
  }
  const selected = new Set(partitions);
  const rows = t.rows.filter((row) => !selected.has(partitionOf(t, row)));
  const deletions = t.deletions && new Map(t.deletions);
  if (deletions) {
    for (const [key, marker] of deletions) {
      if (selected.has(marker.partition ?? t.name)) {
        deletions.delete(key);
      }
    }
  }
  return { rows, deletions };
}

// A batch owns its row array. Committed rows stay immutable even when a later row fails.
export class Writer {
  private readonly positions = new Map<string, number>();
  private readonly rows: (Row | undefined)[];
  private readonly now = new Date();
  private readonly seq?: Column;
  private changedDeletions?: Map<string, Deletion>;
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
    this.table = opts.overwrite ? { ...t, ...clearRows(t, opts.partitions) } : t;
    if (t.partitioning?.auto) {
      this.table = {
        ...this.table,
        partitioning: { ...t.partitioning, partitions: t.partitioning.partitions.slice() },
      };
    }
    const seq = sequence(t);
    this.seq = seq ? columnOf(t, seq) : undefined;
    this.next = t.next;
    this.keys = t.keys.map((k) => columnOf(t, k));
    this.rows = opts.overwrite ? this.table.rows : t.rows.slice();
    if (t.model !== 'DUPLICATE') {
      this.rows.forEach((row, i) => this.positions.set(keyOf(t, row!), i));
    }
  }
  private get deletions() {
    return this.changedDeletions ?? this.table.deletions;
  }
  private route(row: Row) {
    if (!this.table.partitioning) {
      return;
    }
    const { partitions } = this.options;
    const partition = partitionOf(this.table, row, !partitions);
    if (partitions && !partitions.includes(partition)) {
      fail('DATA', 'Row falls outside selected partitions');
    }
    return partition;
  }
  private store(key: string, position: number | undefined, row: Row, remove: boolean, partition?: string) {
    // Only copy the map when a delete wins or a write replaces a delete.
    if (this.seq && (remove || this.deletions?.has(key))) {
      const changes = (this.changedDeletions ??= new Map(this.table.deletions));
      if (remove) {
        changes.set(key, { sequence: row[this.seq.name], partition });
      } else {
        changes.delete(key);
      }
    }
    if (remove) {
      if (position !== undefined) {
        this.rows[position] = undefined;
        this.positions.delete(key);
      }
    } else if (position !== undefined) {
      this.rows[position] = row;
    } else {
      if (this.table.model !== 'DUPLICATE') {
        this.positions.set(key, this.rows.length);
      }
      this.rows.push(row);
    }
  }
  add(input: InputRow, remove = this.options.delete ?? false) {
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
    const key = t.model === 'DUPLICATE' ? '' : keyOf(t, row);
    const position = this.positions.get(key),
      old = position === undefined ? undefined : this.rows[position];
    if (remove && t.model !== 'UNIQUE') fail('SYNTAX', 'Marked deletions require UNIQUE KEY');
    // Resolve the version first. A stale partial write need not supply the
    // required fields of a new row when its previous payload has been deleted.
    const isStale = (seq: Column) => {
      const { name, type, dynamic } = seq;
      const previous = old ? old[name] : this.deletions?.get(key)?.sequence;
      const specified = supplied(name);
      if (!specified && !this.options.partial && !dynamic) {
        fail('DATA', 'Missing sequence column ' + name);
      }
      if (!Object.hasOwn(row, name)) {
        if (this.options.partial && !specified && previous !== undefined) {
          row[name] = previous;
        } else {
          fill(seq, old);
        }
      }
      return previous !== undefined && compare(row[name], previous, type) < 0;
    };
    const stale = this.seq && isStale(this.seq);
    if (!remove) {
      for (const col of t.columns) {
        if (!Object.hasOwn(row, col.name) && (!stale || !this.options.partial || supplied(col.name))) {
          fill(col, old);
        }
      }
    }
    const partition = this.route(row);
    if (stale) {
      this.count++;
      return;
    }
    if (old && t.model === 'AGGREGATE') {
      for (const col of t.columns) {
        if (col.aggregate) {
          row[col.name] = combine(col, old[col.name], row[col.name]);
        }
      }
    }
    this.store(key, position, row, remove, partition);
    this.next = next;
    this.count++;
  }
  async finish(catalog: Catalog, env: Environment) {
    const t = {
      ...this.table,
      next: this.next,
      deletions: this.deletions?.size ? this.deletions : undefined,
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
