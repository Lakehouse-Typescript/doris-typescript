import { bitmapHash, bitmapHash64 } from './bitmap.js';
import { DataType as D, type SessionContext, udf, udaf } from 'datafusion-typescript';
import {
  isDecimal,
  isFloat,
  vectorValues,
  Scalar,
  Vector,
  type Datum,
  type Raw,
} from 'datafusion-typescript/arrow';
import { signature } from 'datafusion-typescript/engine';
import { autoName } from './partition.js';
import { fail } from './sql.js';
import { json } from './types.js';

export function pathValue(value: unknown, path: string) {
  if (!path.startsWith('$')) return undefined;
  const segment = /\.(?:"((?:\\.|[^"\\])*)"|([^.\[\]]+))|\[(\d+)\]/gy;
  let pos = 1;
  while (pos < path.length) {
    segment.lastIndex = pos;
    const match = segment.exec(path);
    if (!match || !value || typeof value !== 'object') return undefined;
    const key = match[1] !== undefined ? JSON.parse('"' + match[1] + '"') : (match[2] ?? match[3]);
    if (!Object.hasOwn(value, key)) return undefined;
    value = (value as Record<string, unknown>)[key];
    pos = segment.lastIndex;
  }
  return value;
}
function extract(s: string, path: string) {
  try {
    return pathValue(JSON.parse(s), path);
  } catch {
    return undefined;
  }
}
function elements(s: string): string[] {
  const v = JSON.parse(s);
  if (!Array.isArray(v)) fail('DATA', 'Expected a bitmap or HLL value');
  return v.map(String);
}
const text = D.Utf8,
  ts = D.Timestamp('Microsecond');
function timestampDiff(unit: string, a: Date, b: Date): number {
  if (a > b) return -timestampDiff(unit, b, a);
  const millis = b.getTime() - a.getTime();
  switch (unit) {
    case 'year':
    case 'quarter':
    case 'month': {
      const earlier = b.toISOString().slice(8) < a.toISOString().slice(8);
      const months =
        (b.getUTCFullYear() - a.getUTCFullYear()) * 12 + b.getUTCMonth() - a.getUTCMonth() - Number(earlier);
      return Math.trunc(months / (unit === 'year' ? 12 : unit === 'quarter' ? 3 : 1));
    }
    case 'week':
      return Math.trunc(millis / 604800000);
    case 'day':
      return Math.trunc(millis / 86400000);
    case 'hour':
      return Math.trunc(millis / 3600000);
    case 'minute':
      return Math.trunc(millis / 60000);
    case 'second':
      return Math.trunc(millis / 1000);
    case 'millisecond':
      return millis;
    default:
      return fail('SYNTAX', 'Unknown difference unit ' + unit);
  }
}
function substring(value: string, position: number, length: number) {
  if (!position || length <= 0) return '';
  const characters = Array.from(value);
  const start = position < 0 ? characters.length + position : position - 1;
  return start < 0 ? '' : characters.slice(start, start + length).join('');
}
const functions = [
  udf({ name: '__doris_substring', args: [text, D.Int64, D.Int64], returns: text, run: substring }),
  udf({ name: '__timestampdiff', args: [text, ts, ts], returns: D.Int64, run: timestampDiff }),
  udf({
    name: '__bitmap_hash',
    args: [text],
    returns: text,
    nulls: true,
    run: (s) => (s === null ? '[]' : json([String(bitmapHash(s))])),
  }),
  udf({
    name: '__bitmap_hash64',
    args: [text],
    returns: text,
    nulls: true,
    run: (s) => (s === null ? '[]' : json([String(bitmapHash64(s))])),
  }),
  udf({
    name: 'split_by_regexp',
    args: [text, text],
    returns: D.List(text),
    run: (s, p) => s.split(new RegExp(p, 'u')),
  }),
  udf({
    name: 'get_json_string',
    aliases: ['json_extract_string', 'json_extract_scalar'],
    args: [text, text],
    returns: text,
    run: (s, p) => {
      const v = extract(s, p);
      return v == null ? null : typeof v === 'string' ? v : json(v);
    },
  }),
  udf({
    name: 'json_extract',
    args: [text, text],
    returns: text,
    run: (s, p) => {
      const v = extract(s, p);
      return v === undefined ? null : json(v);
    },
  }),
  udf({
    name: 'get_json_int',
    aliases: ['json_extract_int', 'json_extract_bigint'],
    args: [text, text],
    returns: D.Int64,
    run: (s, p) => {
      const v = extract(s, p);
      return typeof v === 'number' && Number.isSafeInteger(v) ? v : null;
    },
  }),
  udf({
    name: 'get_json_double',
    aliases: ['json_extract_double'],
    args: [text, text],
    returns: D.Float64,
    run: (s, p) => {
      const v = extract(s, p);
      return typeof v === 'number' ? v : null;
    },
  }),
  udf({
    name: 'json_valid',
    args: [text],
    returns: D.Boolean,
    run: (s) => {
      try {
        JSON.parse(s);
        return true;
      } catch {
        return false;
      }
    },
  }),
  udf({
    name: 'json_length',
    args: [text],
    returns: D.Int64,
    run: (s) => {
      const v = extract(s, '$');
      return v === undefined ? null : v && typeof v === 'object' ? Object.keys(v).length : 1;
    },
  }),
  udf({
    name: 'datediff',
    args: [ts, ts],
    returns: D.Int64,
    run: (a, b) => Math.floor(+a / 86400000) - Math.floor(+b / 86400000),
  }),
  udf({ name: 'to_days', args: [ts], returns: D.Int64, run: (d) => Math.floor(+d / 86400000) + 719528 }),
  udf({
    name: 'last_day',
    args: [ts],
    returns: D.Date32,
    run: (d) => {
      d.setUTCMonth(d.getUTCMonth() + 1, 0);
      return d;
    },
  }),
  udf({ name: 'dayofweek', args: [ts], returns: D.Int32, run: (d) => d.getUTCDay() + 1 }),
  udf({ name: 'weekday', args: [ts], returns: D.Int32, run: (d) => (d.getUTCDay() + 6) % 7 }),
  udf({
    name: '__to_bitmap',
    nulls: true,
    args: [text],
    returns: text,
    run: (s) =>
      s !== null && /^\d+$/.test(s) && BigInt(s) <= 18446744073709551615n ? json([String(BigInt(s))]) : '[]',
  }),
  udf({
    name: '__sketch',
    args: [text],
    returns: text,
    nulls: true,
    run: (s) => (s === null ? '[]' : json([s])),
  }),
  udf({ name: 'bitmap_empty', aliases: ['hll_empty'], args: [], returns: text, run: () => '[]' }),
  udf({
    name: 'bitmap_from_string',
    args: [text],
    returns: text,
    run: (s) => (s === '' ? '[]' : json([...new Set(s.split(',').map((x) => String(BigInt(x))))])),
  }),
  udf({
    name: 'bitmap_to_string',
    args: [text],
    returns: text,
    run: (s) =>
      elements(s)
        .sort((a, b) => (BigInt(a) < BigInt(b) ? -1 : 1))
        .join(','),
  }),
  udf({
    name: 'bitmap_count',
    aliases: ['hll_cardinality'],
    args: [text],
    returns: D.Int64,
    run: (s) => elements(s).length,
  }),
  udf({
    name: 'bitmap_contains',
    args: [text, D.Int64],
    integers: 'bigint',
    returns: D.Boolean,
    run: (s, v) => elements(s).includes(String(v)),
  }),
  udf({
    name: 'bitmap_or',
    args: [text, text],
    returns: text,
    run: (a, b) => json([...new Set([...elements(a), ...elements(b)])]),
  }),
  udf({
    name: 'bitmap_and',
    args: [text, text],
    returns: text,
    run: (a, b) => {
      const set = new Set(elements(b));
      return json(elements(a).filter((x) => set.has(x)));
    },
  }),
  udaf({
    name: 'bitmap_union',
    aliases: ['hll_raw_agg', 'hll_union'],
    args: [text],
    returns: text,
    init: () => new Set<string>(),
    update: (set, s) => {
      for (const v of elements(s)) set.add(v);
    },
    result: (set) => json([...set].sort()),
  }),
  udaf({
    name: 'bitmap_union_count',
    aliases: ['hll_union_agg'],
    args: [text],
    returns: D.Int64,
    init: () => new Set<string>(),
    update: (set, s) => {
      for (const v of elements(s)) set.add(v);
    },
    result: (set) => set.size,
  }),
];
function evaluate(args: readonly Datum[], n: number, type: D, run: (values: Raw[]) => Raw) {
  if (args.every((x) => x instanceof Scalar)) return new Scalar(type, run(args.map((x) => x.value)));
  return Vector.from(
    type,
    Array.from({ length: n }, (_, i) => run(args.map((x) => (x instanceof Scalar ? x.value : x.get(i))))),
  );
}
export function registerFunctions(ctx: SessionContext) {
  const functionsByName = ctx.state.functions.scalar;
  functionsByName.add({
    name: '__doris_divide',
    signature: signature.signature(signature.sig.any(2)),
    strict: true,
    returnType({ types: [a, b] }) {
      if ((isDecimal(a) || isDecimal(b)) && !isFloat(a) && !isFloat(b)) {
        const scale = Math.min(76, (isDecimal(a) ? a.scale : 0) + 4);
        return scale > 38 || a.kind === 'Decimal256' || b.kind === 'Decimal256'
          ? D.Decimal256(76, scale)
          : D.Decimal128(38, scale);
      }
      return D.Float64;
    },
    invoke(args, { n, returnType: type }) {
      const [a, b] = args.map((x) => (isDecimal(x.type) ? x.type.scale : 0));
      const factor = isDecimal(type) ? 10n ** BigInt(type.scale + b - a) : 1n;
      return evaluate(args, n, type, ([x, y]) => {
        if (x === null || y === null || !Number(y)) return null;
        if (isDecimal(type)) {
          const v = (BigInt(String(x)) * factor) / BigInt(String(y));
          if (v.toString().replace('-', '').length > type.precision)
            fail('DATA', 'Decimal division overflow');
          return v;
        }
        return (Number(x) / Number(y)) * 10 ** (b - a);
      });
    },
  });
  functionsByName.add({
    name: 'concat',
    signature: signature.signature(signature.sig.userDefined),
    coerceTypes(types) {
      if (!types.length) fail('SYNTAX', 'CONCAT expects arguments');
      return types.map(() => D.Utf8);
    },
    strict: true,
    returnType: () => D.Utf8,
    invoke: (args, { n }) => evaluate(args, n, D.Utf8, (x) => (x.includes(null) ? null : x.join(''))),
  });
  functionsByName.add({
    name: 'auto_partition_name',
    signature: signature.signature(signature.sig.userDefined),
    coerceTypes(types) {
      return types.map(() => D.Utf8);
    },
    returnType: () => D.Utf8,
    invoke: (args, { n }) =>
      evaluate(args, n, D.Utf8, ([method, ...values]) => {
        if (String(method).toLowerCase() === 'range' && values.length === 2)
          return autoName([String(values[1])], String(values[0]));
        if (String(method).toLowerCase() === 'list' && values.length)
          return autoName(values.map((v) => (v === null ? null : String(v))));
        return fail('SYNTAX', 'Expected range and a unit or list and values');
      }),
  });
  for (const fn of functions) ctx.register(fn);
  functionsByName.add({
    name: '__doris_div',
    signature: signature.signature(signature.sig.any(2)),
    strict: true,
    returnType: () => D.Int64,
    invoke: (args, { n }) => {
      // Doris casts both operands to integers before applying DIV.
      const [left, right] = args.map(({ type }) => {
        if (isFloat(type)) return (value: Raw) => BigInt(Math.trunc(Number(value)));
        const divisor = isDecimal(type) ? 10n ** BigInt(type.scale) : 1n;
        return (value: Raw) => BigInt(String(value)) / divisor;
      });
      return evaluate(args, n, D.Int64, ([x, y]) => {
        if (x === null || y === null) return null;
        const divisor = right(y);
        return divisor === 0n ? null : left(x) / divisor;
      });
    },
  });
  for (const name of ['json_object', 'json_array']) {
    functionsByName.add({
      name,
      signature: signature.signature(signature.sig.oneOf(signature.sig.nullary, signature.sig.variadicAny)),
      returnType: () => D.Utf8,
      invoke: (args, { n }) => {
        if (name === 'json_object' && args.length % 2)
          fail('SYNTAX', 'JSON_OBJECT expects key and value pairs');
        const scalar = args.every((v) => v instanceof Scalar);
        const cols = args.map((arg) =>
          vectorValues(arg instanceof Scalar ? arg.toVector(1) : arg, {
            dates: 'string',
            integers: 'bigint',
          }),
        );
        const values = Array.from({ length: scalar ? 1 : n }, (_, i) => {
          const row = cols.map((v, j) => v[args[j] instanceof Scalar ? 0 : i]);
          if (name === 'json_array')
            return json(
              row.map((v) => (typeof v === 'bigint' && Number.isSafeInteger(Number(v)) ? Number(v) : v)),
            );
          const obj: Record<string, unknown> = Object.create(null);
          for (let j = 0; j < row.length; j += 2) {
            if (row[j] == null) fail('DATA', 'A JSON key cannot be NULL');
            const v = row[j + 1];
            obj[String(row[j])] = typeof v === 'bigint' && Number.isSafeInteger(Number(v)) ? Number(v) : v;
          }
          return json(obj);
        });
        return scalar ? Scalar.utf8(values[0]) : Vector.from(D.Utf8, values);
      },
    });
  }
  const aggregates = ctx.state.functions.aggregate;
  const avg = aggregates.get('avg')!;
  aggregates.replace(avg, {
    ...avg,
    returnType(args) {
      const input = args[0];
      if (!isDecimal(input)) return avg.returnType(args);
      const scale = Math.max(4, input.scale);
      return input.precision <= 38 ? D.Decimal128(38, scale) : D.Decimal256(76, scale);
    },
  });
}
