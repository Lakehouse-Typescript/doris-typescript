import { promoteArithmetic } from './arithmetic.js';
import { information } from './information.js';
import { bindPartitions, checkPartitions, partitionOf } from './partition.js';
import {
  DataFrame,
  defineTable,
  Field,
  Schema,
  SessionContext,
  type RecordBatch,
  type TableProvider,
} from 'datafusion-typescript';
import { IpcWriter, type IpcWriteOptions, vectorValues } from 'datafusion-typescript/arrow';
import { Engine, ViewTable, type Statement } from 'datafusion-typescript/engine';
import { render, type Environment } from './dialect.js';
import { registerFunctions } from './functions.js';
import { dbOf, tableOf, type Catalog, type Column, type Table } from './schema.js';
import { display, DorisError, fail, lower, split, type Token } from './sql.js';
import { arrow, fromArrow, output, typeSQL, type QueryResult, type Row, type Value } from './types.js';

export function provider(t: Table): TableProvider {
  return defineTable({
    schema: new Schema(t.columns.map((col) => new Field(col.name, arrow(col.type), col.nullable))),
    *scan({ limit, signal }) {
      const count = Math.min(limit ?? Infinity, t.rows.length);
      for (let i = 0; i < count; i += 4096) {
        signal.throwIfAborted();
        yield t.rows.slice(i, Math.min(count, i + 4096));
      }
    },
  });
}

function scalarCall(name: string, operands: unknown[]) {
  return {
    k: 'function',
    name: [{ value: name, quote: null }],
    args: operands.map((value) => ({ name: null, op: null, value })),
    parameters: null,
    bare: false,
    distinct: false,
    orderBy: [],
    limit: null,
    separator: null,
    clauses: [],
    withinGroup: [],
    filter: null,
    nullTreatment: null,
    nullTreatmentInside: false,
    over: null,
    subquery: null,
  };
}

// Adapt complete operands after parsing, including nested arithmetic and window expressions.
function adapt(value: unknown): void {
  if (!value || typeof value !== 'object') return;
  const node = value as Record<string, unknown>;
  if (node.k === 'select' && node.into) fail('UNSUPPORTED', 'SELECT INTO');
  for (const child of Object.values(value)) adapt(child);
  if (node.k !== 'binary') return;
  if (node.op === '%') {
    const zero = { k: 'value', value: { k: 'number', text: '0', long: false } };
    node.right = scalarCall('nullif', [node.right, zero]);
  } else if (node.op === '/' || node.op === '//') {
    const fn = scalarCall(node.op === '/' ? '__doris_divide' : '__doris_div', [node.left, node.right]);
    delete node.left;
    delete node.right;
    delete node.op;
    Object.assign(node, fn);
  }
}
function readOnly(stmt: Statement) {
  if (stmt.k !== 'query' && !(stmt.k === 'explain' && stmt.statement.k === 'query'))
    fail('UNSUPPORTED', 'Expected a read query');
  adapt(stmt);
}
// The planner requires distinct projection names. A cast keeps its input's
// name, so two differently typed expressions can still need separate slots.
function disambiguate(stmt: Statement) {
  const renamed = new Map<string, number>();
  if (stmt.k !== 'query' || stmt.query.body.k !== 'select') return renamed;
  const items = stmt.query.body.items;
  if (items.length < 2 || items.some((item) => item.k !== 'expr')) return renamed;
  const seen = new Map<string, number>();
  const reserved = new Set(items.map((item) => (item.k === 'expr' ? item.alias?.value : null)));
  for (const [i, item] of items.entries()) {
    if (item.k !== 'expr') continue;
    const key =
      item.alias?.value ?? JSON.stringify(item.expr, (_k, node) => (node?.k === 'cast' ? node.expr : node));
    const prior = seen.get(key);
    if (prior === undefined) {
      seen.set(key, i);
      continue;
    }
    let name = '__doris_repeat_' + i;
    while (reserved.has(name)) name += '_';
    renamed.set(name, prior);
    Object.assign(item, { alias: { value: name, quote: '"' } });
  }
  return renamed;
}
function labels(tokens: Token[], names: string[]) {
  if (tokens[0]?.key !== 'SELECT') return names;
  let end = 1,
    depth = 0;
  for (; end < tokens.length; end++) {
    const k = tokens[end].key;
    if (k === '(' || k === '[') depth++;
    if (k === ')' || k === ']') depth--;
    if (depth === 0 && ['FROM', 'WHERE', 'ORDER', 'LIMIT', 'UNION', 'GROUP', 'HAVING'].includes(k)) break;
  }
  const items = split(tokens.slice(tokens[1]?.key === 'DISTINCT' ? 2 : 1, end));
  if (items.length !== names.length) return names;
  return items.map((item, i) => {
    const original = names[i],
      last = item.at(-1);
    if (!last || last.key === '*' || item.at(-2)?.key === 'AS' || last.kind === 'id') return original;
    if (
      item.length === 1 &&
      (last.kind === 'number' ||
        last.kind === 'string' ||
        last.key === 'TRUE' ||
        last.key === 'FALSE' ||
        last.key.startsWith('@'))
    )
      return last.value;
    if (last.key === ')' && item[1]?.key === '(' && item[0].kind === 'word')
      return lower(item[0].value) + '(' + display(item.slice(2, -1)).replaceAll(' . ', '.') + ')';
    if (/(?:Int\d+|Decimal\d+|Float\d+|Utf8|Boolean|__doris_\w+)\(/.test(original)) return display(item);
    return original;
  });
}
export interface Selection extends QueryResult {
  fields: Column[];
}
interface SelectOptions {
  scalarProjection?: boolean;
  schemaOnly?: boolean;
  extra?: Table;
  maxRows?: number;
}
export async function select(
  catalog: Catalog,
  env: Environment,
  tokens: Token[],
  options: SelectOptions = {},
): Promise<Selection> {
  let answer: Selection | undefined;
  for await (const batch of selectBatches(catalog, env, tokens, options)) {
    if (!answer) answer = batch;
    else for (const row of batch.rows) answer.rows.push(row);
  }
  return answer!;
}
type Batches = AsyncIterable<RecordBatch> | readonly RecordBatch[];

async function* rows(schema: Schema, batches: Batches): AsyncGenerator<Selection> {
  const fields = schema.fields.map((f) => ({ name: f.name, type: fromArrow(f.type), nullable: f.nullable }));
  const columns = fields.map((f) => ({ ...f, type: typeSQL(f.type) }));
  let sent = false;
  for await (const batch of batches) {
    if (!batch.numRows) {
      continue;
    }
    const rows: Row[] = [];
    const vectors = batch.columns.map((v) => vectorValues(v, { integers: 'bigint', dates: 'string' }));
    for (let i = 0; i < batch.numRows; i++) {
      const pairs = fields.map((f, j) => {
        let v: Value = output(vectors[j][i]);
        if (f.type.kind === 'DATETIME' && typeof v === 'string') {
          v = v.replace('T', ' ').replace(/(Z|\+00:00)$/, '');
        }
        return [f.name, v] as const;
      });
      rows.push(Object.fromEntries(pairs));
    }
    sent = true;
    yield { fields, columns, rows, affectedRows: 0 };
  }
  if (!sent) {
    yield { fields, columns, rows: [], affectedRows: 0 };
  }
}

export function selectBatches(
  catalog: Catalog,
  env: Environment,
  tokens: Token[],
  options: SelectOptions = {},
) {
  return read(catalog, env, tokens, options, rows);
}

export function selectArrow(
  catalog: Catalog,
  env: Environment,
  tokens: Token[],
  options: SelectOptions & Pick<IpcWriteOptions, 'format' | 'compression'>,
) {
  return read(catalog, env, tokens, options, async function* (schema, batches) {
    const writer = new IpcWriter(schema, {
      format: options.format ?? 'stream',
      compression: options.compression ?? 'uncompressed',
    });
    for await (const batch of batches) {
      if (batch.numRows) {
        yield writer.encode(batch.withSchema(schema));
      }
    }
    yield writer.finish();
  });
}

async function* read<T>(
  catalog: Catalog,
  env: Environment,
  tokens: Token[],
  options: SelectOptions,
  consume: (schema: Schema, batches: Batches) => AsyncGenerator<T>,
): AsyncGenerator<T> {
  const signal = env.signal ?? new AbortController().signal;
  signal.throwIfAborted();
  await using ctx = new SessionContext({
    settings: {
      'catalog.default_catalog': 'internal',
      'catalog.default_schema': env.database,
      'catalog.information_schema': false,
      'sql_parser.parse_float_as_decimal': true,
      'sql_parser.default_null_ordering': 'nulls_min',
      'execution.time_zone': env.variables.get('time_zone') ?? '+00:00',
    },
  });
  const engine = new Engine(ctx.state);
  registerFunctions(ctx);
  const root = ctx.state.catalog('internal');
  root.registerSchema!('information_schema', information(catalog));
  const scans = new Map<string, Table>();
  function sql(ts: Token[], database: string) {
    return render(
      bindPartitions(ts, database, (schema, name, parts) => {
        const db = dbOf(catalog, schema),
          t = tableOf(db, name);
        checkPartitions(t, parts);
        let key = '__doris_partition_' + scans.size;
        while (db.tables.has(key) || scans.has(key)) key += '_';
        scans.set(key, { ...t, rows: t.rows.filter((row) => parts.includes(partitionOf(t, row))) });
        return key;
      }),
      { ...env, database },
    );
  }
  const providers = new Map<Table, TableProvider>();
  const resolving = new Set<Table>();
  for (const [dbName, db] of catalog.databases) {
    root.registerSchema!(dbName, {
      tableNames: () => [...db.tables.keys()],
      async table(name) {
        const t =
          options.extra?.name === name && env.database === dbName
            ? options.extra
            : (db.tables.get(name) ?? scans.get(name));
        if (!t) return;
        let p = providers.get(t);
        if (p) return p;
        if (t.view) {
          if (resolving.has(t)) fail('CATALOG', 'Recursive view ' + t.name);
          resolving.add(t);
          try {
            const stmt = engine.parseOne(sql(t.view, dbName));
            readOnly(stmt);
            qualify(stmt, dbName);
            p = new ViewTable(await ctx.state.plan(stmt), display(t.view));
          } finally {
            resolving.delete(t);
          }
        } else p = provider(t);
        providers.set(t, p);
        return p;
      },
    });
  }
  try {
    const stmt = engine.parseOne(sql(tokens, env.database));
    readOnly(stmt);
    const repeated = disambiguate(stmt);
    const plan = promoteArithmetic(await ctx.state.plan(stmt));
    if (options.scalarProjection && (plan.kind !== 'projection' || plan.input.kind !== 'tableScan'))
      fail('SYNTAX', 'Generated columns require a scalar expression');
    if (['ddl', 'dml', 'copy', 'statement'].includes(plan.kind)) fail('UNSUPPORTED', 'Expected a query plan');
    const frame = new DataFrame({ engine, signal }, plan);
    const names = labels(tokens, frame.schema.names());
    const used = new Set<string>();
    const fields = frame.schema.fields.map((f, i) => {
      const base = names[repeated.get(names[i]) ?? i];
      let name = base,
        n = 1;
      while (used.has(name)) name = base + '_' + n++;
      used.add(name);
      return f.withName(name);
    });
    const schema = new Schema(fields, frame.schema.metadata);
    const data = options.maxRows === undefined ? frame : frame.limit(options.maxRows);
    yield* consume(schema, options.schemaOnly || options.maxRows === 0 ? [] : data.batches({ signal }));
  } catch (e) {
    if (e instanceof DorisError || signal.aborted) throw e;
    throw new DorisError('QUERY', e instanceof Error ? e.message : String(e), { cause: e });
  }
}

function qualify(value: unknown, database: string, ctes = new Set<string>()) {
  if (!value || typeof value !== 'object') return;
  const node = value as Record<string, unknown>;
  if (node.k === 'fullQuery' && Array.isArray(node.ctes)) {
    ctes = new Set(ctes);
    for (const cte of node.ctes) ctes.add(lower(cte.alias.name.value));
  }
  if (
    node.k === 'table' &&
    node.args === null &&
    Array.isArray(node.name) &&
    node.name.length === 1 &&
    !ctes.has(lower(node.name[0].value))
  ) {
    node.name.unshift({ value: database, quote: '"' });
  }
  for (const child of Object.values(value)) qualify(child, database, ctes);
}
