import { DataType as D, Field, type DataType } from 'datafusion-typescript';
import { Decimal } from 'decimal.js';
import { Cursor, fail, lower, quote } from './sql.js';

export const Exact = Decimal.clone({ precision: 160, rounding: Decimal.ROUND_HALF_UP });
export type Value =
  | string
  | number
  | bigint
  | boolean
  | null
  | Value[]
  | { [name: string]: Value }
  | Map<Value, Value>
  | Uint8Array;
export type Row = Record<string, Value>;
export interface ResultColumn {
  name: string;
  type: string;
  nullable: boolean;
}
export interface QueryResult<R = Row> {
  columns: ResultColumn[];
  rows: R[];
  affectedRows: number;
}
export function result(rows: Row[] = [], fields: string[] = [], affectedRows = 0): QueryResult {
  return {
    rows,
    affectedRows,
    columns: fields.map((name) => {
      const sample = rows.find((r) => r[name] != null)?.[name];
      return {
        name,
        type:
          typeof sample === 'number' || typeof sample === 'bigint'
            ? 'BIGINT'
            : typeof sample === 'boolean'
              ? 'BOOLEAN'
              : 'STRING',
        nullable: true,
      };
    }),
  };
}

export interface Type {
  kind: string;
  args: number[];
  children?: Type[];
  fields?: string[];
}
export const scalar = (kind: string, ...args: number[]): Type => ({ kind, args });
const ints: Record<string, number> = { TINYINT: 8, SMALLINT: 16, INT: 32, BIGINT: 64, LARGEINT: 128 };
const simple: Record<string, DataType> = {
  TINYINT: D.Int8,
  SMALLINT: D.Int16,
  INT: D.Int32,
  BIGINT: D.Int64,
  LARGEINT: D.Decimal256(39, 0),
  BOOLEAN: D.Boolean,
  FLOAT: D.Float32,
  DOUBLE: D.Float64,
  DATE: D.Date32,
  STRING: D.Utf8,
  VARCHAR: D.Utf8,
  CHAR: D.Utf8,
  JSON: D.Utf8,
  VARIANT: D.Utf8,
  BITMAP: D.Utf8,
  HLL: D.Utf8,
};
const aliases: Record<string, string> = {
  INTEGER: 'INT',
  BOOL: 'BOOLEAN',
  DATEV2: 'DATE',
  DATETIMEV2: 'DATETIME',
  DECIMALV2: 'DECIMAL',
  DECIMALV3: 'DECIMAL',
  TEXT: 'STRING',
  JSONB: 'JSON',
  REAL: 'DOUBLE',
};
export function readType(c: Cursor, depth = 0): Type {
  if (depth > 12) fail('SYNTAX', 'Nested type exceeds 12 levels');
  const word = c.id().toUpperCase(),
    kind = aliases[word] ?? word;
  if (['ARRAY', 'MAP', 'STRUCT'].includes(kind)) {
    c.expect('<');
    const children: Type[] = [],
      fields: string[] = [];
    do {
      if (kind === 'STRUCT') {
        fields.push(c.id());
        c.expect(':');
      }
      children.push(readType(c, depth + 1));
    } while (c.eat(','));
    c.expect('>');
    if (
      (kind === 'ARRAY' && children.length !== 1) ||
      (kind === 'MAP' && children.length !== 2) ||
      new Set(fields).size !== fields.length
    )
      fail('SYNTAX', 'Invalid ' + kind + ' fields');
    return { kind, args: [], children, fields };
  }
  if (!simple[kind] && kind !== 'DECIMAL' && kind !== 'DATETIME') fail('UNSUPPORTED', 'Unknown type ' + kind);
  let args: number[] = [];
  if (c.eat('(')) {
    do {
      args.push(c.int());
    } while (c.eat(','));
    c.expect(')');
  }
  if (kind === 'DECIMAL') {
    if (!args.length) args = [9, 0];
    else if (args.length === 1) args.push(0);
    if (args.length !== 2 || args[0] < 1 || args[0] > 76 || args[1] > args[0])
      fail('SYNTAX', 'Expected DECIMAL precision 1 to 76 and scale at most precision');
  } else if (kind === 'VARCHAR' || kind === 'CHAR') {
    if (!args.length) args = [kind === 'CHAR' ? 1 : 65533];
    if (args.length !== 1 || args[0] < 1 || args[0] > (kind === 'CHAR' ? 255 : 65533))
      fail('SYNTAX', 'Invalid ' + kind + ' length');
  } else if (kind === 'DATETIME') {
    if (args.length > 1 || args[0] > 6) fail('SYNTAX', 'DATETIME precision must be 0 to 6');
  } else if (ints[kind] && args.length === 1) args = [];
  else if (args.length) fail('SYNTAX', 'Unexpected precision for ' + kind);
  return { kind, args };
}
export function typeSQL(t: Type): string {
  if (t.children)
    return (
      t.kind +
      '<' +
      t.children.map((x, i) => (t.fields?.length ? quote(t.fields[i]) + ':' : '') + typeSQL(x)).join(', ') +
      '>'
    );
  return t.kind + (t.args.length ? '(' + t.args.join(',') + ')' : '');
}
export function arrow(t: Type): DataType {
  const [p, s] = t.args;
  switch (t.kind) {
    case 'ARRAY':
      return D.List(arrow(t.children![0]));
    case 'MAP':
      return D.Map(arrow(t.children![0]), arrow(t.children![1]));
    case 'STRUCT':
      return D.Struct(t.children!.map((child, i) => new Field(t.fields![i], arrow(child))));
    case 'DATETIME':
      return D.Timestamp(!p ? 'Second' : p <= 3 ? 'Millisecond' : 'Microsecond');
    case 'DECIMAL':
      return p <= 38 ? D.Decimal128(p, s) : D.Decimal256(p, s);
    default:
      return simple[t.kind];
  }
}
export function fromArrow(t: DataType): Type {
  switch (t.kind) {
    case 'Int8':
      return scalar('TINYINT');
    case 'Int16':
      return scalar('SMALLINT');
    case 'Int32':
      return scalar('INT');
    case 'Int64':
    case 'UInt64':
    case 'UInt32':
      return scalar('BIGINT');
    case 'Boolean':
      return scalar('BOOLEAN');
    case 'Float16':
    case 'Float32':
      return scalar('FLOAT');
    case 'Float64':
      return scalar('DOUBLE');
    case 'Decimal32':
    case 'Decimal64':
    case 'Decimal128':
    case 'Decimal256':
      return t.precision === 39 && t.scale === 0
        ? scalar('LARGEINT')
        : scalar('DECIMAL', t.precision, t.scale);
    case 'Date32':
    case 'Date64':
      return scalar('DATE');
    case 'Timestamp':
      return scalar('DATETIME', t.unit === 'Second' ? 0 : t.unit === 'Millisecond' ? 3 : 6);
    case 'List':
    case 'LargeList':
    case 'FixedSizeList':
      return { kind: 'ARRAY', args: [], children: [fromArrow(t.item.type)] };
    case 'Struct':
      return {
        kind: 'STRUCT',
        args: [],
        fields: t.fields.map((f) => f.name),
        children: t.fields.map((f) => fromArrow(f.type)),
      };
    case 'Map': {
      const pair = t.entries.type;
      if (pair.kind === 'Struct')
        return { kind: 'MAP', args: [], children: pair.fields.map((f) => fromArrow(f.type)) };
      return scalar('STRING');
    }
    default:
      return scalar('STRING');
  }
}
export const isNumeric = (t: Type) =>
  Boolean(ints[t.kind]) || ['FLOAT', 'DOUBLE', 'DECIMAL'].includes(t.kind);
export const canKey = (t: Type) =>
  !!ints[t.kind] || ['CHAR', 'VARCHAR', 'BOOLEAN', 'DATE', 'DATETIME', 'DECIMAL'].includes(t.kind);
export function json(v: unknown): string {
  return JSON.stringify(v, (_k, x) =>
    typeof x === 'bigint' ? String(x) : x instanceof Map ? Object.fromEntries(x) : x,
  );
}
export const safeInt = (v: bigint) =>
  v >= Number.MIN_SAFE_INTEGER && v <= Number.MAX_SAFE_INTEGER ? Number(v) : v;
export function output(v: unknown): Value {
  if (typeof v === 'bigint') return safeInt(v);
  if (Array.isArray(v)) return v.map(output);
  if (v instanceof Map) return new Map(Array.from(v, ([k, x]) => [output(k), output(x)]));
  if (v && typeof v === 'object' && !(v instanceof Uint8Array))
    return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, output(x)]));
  return v as Value;
}

function dateTime(value: string, t: Type): string | undefined {
  const m = /^(\d{4}-\d{2}-\d{2})(?:[ T](\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(?:Z|([+-]\d{2}:\d{2}))?)?$/.exec(
    value,
  );
  if (!m) return;
  const full = m[1] + 'T' + (m[2] ?? '00:00:00');
  const date = new Date(full + 'Z');
  if (!Number.isFinite(+date) || date.toISOString().slice(0, 19) !== full) return;
  // Zoned Arrow timestamps include a numeric offset. Normalize whole seconds
  // to UTC and retain the original fraction for DATETIME precision and rounding.
  if (m[4]) {
    date.setTime(Date.parse(full + m[4]));
    if (!Number.isFinite(+date) || date.getUTCFullYear() < 0 || date.getUTCFullYear() > 9999) return;
  }
  if (t.kind === 'DATE') return date.toISOString().slice(0, 10);
  const digits = t.args[0] ?? 0,
    part = (m[3] ?? '').padEnd(digits + 1, '0');
  let ticks = Number(part.slice(0, digits)) + (part[digits] >= '5' ? 1 : 0);
  if (ticks === 10 ** digits) {
    date.setUTCSeconds(date.getUTCSeconds() + 1);
    ticks = 0;
  }
  if (date.getUTCFullYear() > 9999) return;
  return (
    date.toISOString().slice(0, 19).replace('T', ' ') +
    (digits ? '.' + String(ticks).padStart(digits, '0') : '')
  );
}

// Each binary cell is a complete value. A leading U+FEFF belongs to the text.
const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
function decodeText(bytes: Uint8Array, name: string): string {
  try {
    return utf8.decode(bytes);
  } catch {
    return fail('DATA', 'Invalid UTF-8 text for ' + name);
  }
}

export function coerce(v: unknown, t: Type, name: string): Value {
  if (v == null) return null;
  const bad = (): never =>
    fail('DATA', 'Invalid ' + typeSQL(t) + ' value for ' + name + ': ' + String(v).slice(0, 100));
  const text = () => (v instanceof Date ? v.toISOString() : String(v).trim());
  if (ints[t.kind]) {
    if (typeof v === 'number' && !Number.isSafeInteger(v)) bad();
    const s = typeof v === 'boolean' ? String(+v) : text();
    if (!/^[+-]?\d+$/.test(s) || s.length > 100) return bad();
    const x = BigInt(s),
      limit = 1n << BigInt(ints[t.kind] - 1);
    if (x >= limit || x < -limit) return bad();
    return t.kind === 'LARGEINT' ? String(x) : safeInt(x);
  }
  switch (t.kind) {
    case 'BOOLEAN':
      if (/^(true|1)$/i.test(text())) return true;
      if (/^(false|0)$/i.test(text())) return false;
      return bad();
    case 'DECIMAL': {
      const [p, s] = t.args;
      if (!/^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(text())) return bad();
      const n = new Exact(text()).toDecimalPlaces(s);
      if (!n.isFinite() || n.abs().gte(new Exact(10).pow(p - s))) return bad();
      return n.toFixed(s);
    }
    case 'DOUBLE':
    case 'FLOAT': {
      const n = t.kind === 'FLOAT' ? Math.fround(Number(v)) : Number(v);
      return text() && Number.isFinite(n) ? n : bad();
    }
    case 'DATE':
    case 'DATETIME':
      return dateTime(text(), t) ?? bad();
    case 'CHAR':
    case 'VARCHAR':
    case 'STRING': {
      const s = v instanceof Uint8Array ? decodeText(v, name) : typeof v === 'object' ? json(v) : String(v);
      if (t.args.length && Buffer.byteLength(s) > t.args[0]) return bad();
      return s;
    }
    case 'JSON':
    case 'VARIANT': {
      if (typeof v === 'string') {
        try {
          JSON.parse(v);
          return v;
        } catch {
          if (t.kind === 'JSON') return bad();
        }
      }
      return json(v);
    }
    case 'BITMAP':
    case 'HLL': {
      const parts =
        typeof v === 'string' && v.startsWith('[') ? parseJSON(v, bad) : Array.isArray(v) ? v : [v];
      if (!Array.isArray(parts)) return bad();
      const keys = parts.map((x) => String(x));
      if (t.kind === 'BITMAP' && keys.some((s) => !/^\d+$/.test(s) || BigInt(s) > 18446744073709551615n))
        return bad();
      return json([...new Set(keys)].sort());
    }
    case 'ARRAY': {
      const a = typeof v === 'string' ? parseJSON(v, bad) : v;
      return Array.isArray(a) ? a.map((x) => coerce(x, t.children![0], name)) : bad();
    }
    case 'MAP':
    case 'STRUCT': {
      const obj = typeof v === 'string' ? parseJSON(v, bad) : v;
      if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return bad();
      if (t.kind === 'MAP') {
        const entries = obj instanceof Map ? [...obj] : Object.entries(obj);
        return new Map(
          entries.map(([k, x]) => [coerce(k, t.children![0], name), coerce(x, t.children![1], name)]),
        );
      }
      const fields: Row = Object.create(null);
      for (const key of Object.keys(obj)) {
        const field = lower(key);
        if (Object.hasOwn(fields, field)) fail('DATA', 'Duplicate STRUCT field ' + field + ' in ' + name);
        fields[field] = (obj as Row)[key];
      }
      return Object.fromEntries(
        t.fields!.map((key, i) => [key, coerce(fields[lower(key)], t.children![i], name + '.' + key)]),
      );
    }
    default:
      return bad();
  }
}
function parseJSON(v: string, bad: () => never): unknown {
  try {
    return JSON.parse(v);
  } catch {
    return bad();
  }
}
export function compare(a: Value, b: Value, t: Type) {
  if (a === b) return 0;
  if (a === null) return -1;
  if (b === null) return 1;
  if (isNumeric(t)) return new Exact(String(a)).cmp(String(b));
  return a < b ? -1 : 1;
}
