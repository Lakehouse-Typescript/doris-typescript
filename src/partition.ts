import type { Column, Partition, Partitioning, Table } from './schema.js';
import { Cursor, fail, lex, quote, type Token } from './sql.js';
import { coerce, compare, json, type Row, type Value } from './types.js';

const units = ['year', 'month', 'day', 'hour', 'minute', 'second'];
export function rangeUnit(value: string) {
  const unit = value.toLowerCase();
  if (!units.includes(unit)) fail('SYNTAX', 'Unknown partition interval ' + value);
  return unit;
}
function floor(value: string, unit: string) {
  const date = new Date(value.replace(' ', 'T') + (value.length === 10 ? 'T00:00:00' : '') + 'Z');
  if (!Number.isFinite(+date)) fail('DATA', 'Expected a date for the range partition');
  const level = units.indexOf(rangeUnit(unit));
  date.setUTCMilliseconds(0);
  if (level < 5) date.setUTCSeconds(0);
  if (level < 4) date.setUTCMinutes(0);
  if (level < 3) date.setUTCHours(0);
  if (level < 2) date.setUTCDate(1);
  if (level < 1) date.setUTCMonth(0);
  return date;
}
function advance(date: Date, unit: string, n: number) {
  const next = new Date(date);
  switch (unit) {
    case 'year':
      next.setUTCFullYear(date.getUTCFullYear() + n);
      break;
    case 'month':
      next.setUTCMonth(date.getUTCMonth() + n);
      break;
    case 'week':
      next.setUTCDate(date.getUTCDate() + 7 * n);
      break;
    case 'day':
      next.setUTCDate(date.getUTCDate() + n);
      break;
    case 'hour':
      next.setUTCHours(date.getUTCHours() + n);
      break;
    case 'minute':
      next.setUTCMinutes(date.getUTCMinutes() + n);
      break;
    case 'second':
      next.setUTCSeconds(date.getUTCSeconds() + n);
      break;
    default:
      fail('SYNTAX', 'Unknown partition interval ' + unit);
  }
  if (!Number.isFinite(+next) || next <= date) fail('DATA', 'Invalid partition step');
  return next;
}
const dateKey = (date: Date) => date.toISOString().slice(0, 19).replace(/\D/g, '');
export function autoName(values: (Value | undefined)[], unit?: string) {
  if (unit) return 'p' + dateKey(floor(String(values[0]), unit));
  return (
    'p' +
    values
      .map((v) => {
        if (v == null) return 'X';
        const s = String(v);
        return (
          (s.startsWith('-') ? '_' : '') +
          s.replace(/[^a-zA-Z0-9]/g, (c) => c.charCodeAt(0).toString(16)) +
          s.length
        );
      })
      .join('')
  );
}

export function batchPartitions(c: Cursor, col: Column) {
  c.expect('FROM', '(');
  const start = c.value();
  c.expect(')', 'TO', '(');
  const end = c.value();
  c.expect(')', 'INTERVAL');
  const step = c.int();
  if (!step) fail('SYNTAX', 'Partition step must be positive');
  const temporal = ['DATE', 'DATETIME'].includes(col.type.kind);
  const unit = temporal ? c.id() : '';
  const partitions: Partition[] = [];
  let lo = coerce(start, col.type, col.name);
  const stop = coerce(end, col.type, col.name);
  while (compare(lo, stop, col.type) < 0) {
    if (partitions.length >= 4096) fail('DATA', 'Too many generated partitions');
    let name: string, hi: Value;
    if (temporal) {
      const d = floor(String(lo), 'second');
      const count = unit === 'year' ? 4 : unit === 'month' ? 6 : unit === 'hour' ? 10 : 8;
      name = 'p_' + dateKey(d).slice(0, count);
      hi = coerce(advance(d, unit, step), col.type, col.name);
    } else {
      hi = coerce(String(BigInt(String(lo)) + BigInt(step)), col.type, col.name);
      name = 'p_' + lo + '_' + (compare(hi, stop, col.type) > 0 ? stop : hi);
    }
    if (compare(hi, stop, col.type) > 0) hi = stop;
    if (compare(lo, hi, col.type) >= 0) fail('DATA', 'Partition step must advance the key');
    partitions.push({ name, lower: [lo], upper: [hi] });
    lo = hi;
  }
  if (!partitions.length) fail('DATA', 'Expected an increasing partition interval');
  return partitions;
}

export function tupleCompare(a: Value[], b: Value[], cols: Column[]) {
  for (let i = 0; i < cols.length; i++) {
    if (a[i] === undefined || b[i] === undefined) return a[i] === b[i] ? 0 : a[i] === undefined ? 1 : -1;
    const d = compare(a[i], b[i], cols[i].type);
    if (d) return d;
  }
  return 0;
}
export function checkRange(p: Partitioning, cols: Column[], item: Partition) {
  const { lower: lo, upper: hi, name } = item;
  if (lo && tupleCompare(lo, hi!, cols) >= 0) fail('SYNTAX', 'Empty or reversed range ' + name);
  for (const other of p.partitions)
    if (
      (!lo || tupleCompare(lo, other.upper!, cols) < 0) &&
      (!other.lower || tupleCompare(other.lower, hi!, cols) < 0)
    )
      fail('SYNTAX', 'Overlapping range ' + name);
}

class Routing {
  readonly columns: Column[];
  readonly ranges: Partition[] = [];
  readonly listed = new Map<string, string>();
  readonly names = new Set<string>();
  constructor(
    readonly p: Partitioning,
    t: Table,
  ) {
    this.columns = p.columns.map((name) => t.columns.find((c) => c.name === name)!);
    for (const part of p.partitions) this.register(part);
  }
  private position(tuple: Value[]) {
    let lo = 0,
      hi = this.ranges.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (tupleCompare(tuple, this.ranges[mid].upper!, this.columns) < 0) hi = mid;
      else lo = mid + 1;
    }
    return lo;
  }
  private register(part: Partition) {
    this.names.add(part.name);
    if (part.values) for (const v of part.values) this.listed.set(json(v), part.name);
    else this.ranges.splice(this.position(part.upper!), 0, part);
  }
  find(tuple: Value[], create: boolean) {
    const p = this.p;
    if (p.method === 'LIST') {
      const hit = this.listed.get(json(tuple));
      if (hit) return hit;
    } else {
      const hit = this.ranges[this.position(tuple)];
      if (hit && (!hit.lower || tupleCompare(tuple, hit.lower, this.columns) >= 0)) return hit.name;
    }
    if (!create || !p.auto) return;
    const name = autoName(tuple, p.unit);
    if (name.length > 50 || this.names.has(name)) fail('DATA', 'Invalid automatic partition name ' + name);
    const part: Partition = { name };
    if (p.method === 'LIST') part.values = [tuple];
    else {
      const col = this.columns[0],
        date = floor(String(tuple[0]), p.unit!);
      part.lower = [coerce(date, col.type, col.name)];
      part.upper = [coerce(advance(date, p.unit!, 1), col.type, col.name)];
      checkRange(p, this.columns, part);
    }
    this.register(part);
    p.partitions.push(part);
    return name;
  }
}
const routes = new WeakMap<Partitioning, Routing>();
export function partitionOf(t: Table, row: Row, create = false) {
  const p = t.partitioning;
  if (!p) return t.name;
  let router = routes.get(p);
  if (!router) {
    router = new Routing(p, t);
    routes.set(p, router);
  }
  return (
    router.find(
      p.columns.map((k) => row[k]),
      create,
    ) ?? fail('DATA', 'No matching partition in ' + t.name)
  );
}
export function checkPartitions(t: Table, names: string[]) {
  if (new Set(names).size !== names.length) fail('SYNTAX', 'Duplicate partition name');
  for (const name of names)
    if (t.partitioning ? !t.partitioning.partitions.some((p) => p.name === name) : name !== t.name)
      fail('CATALOG', 'Unknown partition ' + name);
}

// Bind each selected partition set to its own scan, including self-joins.
export function bindPartitions(
  tokens: Token[],
  database: string,
  resolve: (db: string, name: string, parts: string[]) => string,
) {
  const out: Token[] = [];
  const c = new Cursor(tokens);
  while (!c.done) {
    const t = c.next();
    out.push(t);
    if (!['FROM', 'JOIN'].includes(t.key) || !['word', 'id'].includes(c.current?.kind ?? '')) continue;
    const start = c.pos,
      ref = c.name(database);
    if (!c.eat('PARTITION')) {
      c.pos = start;
      continue;
    }
    const parts = c.ids(true),
      key = resolve(ref.database, ref.name, parts);
    out.push(...lex(quote(ref.database) + '.' + quote(key)));
    if (
      c.done ||
      [
        'WHERE',
        'GROUP',
        'ORDER',
        'LIMIT',
        'INNER',
        'LEFT',
        'RIGHT',
        'FULL',
        'CROSS',
        'JOIN',
        'ON',
        'UNION',
        'HAVING',
        'QUALIFY',
        ')',
        ',',
      ].includes(c.key)
    ) {
      out.push(...lex('AS ' + quote(ref.name)));
    }
  }
  return out;
}
