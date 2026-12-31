import { checkPartitions } from './partition.js';
import { type Environment } from './dialect.js';
import { metadata } from './metadata.js';
import { select, selectBatches, type Selection } from './query.js';
import {
  column,
  columnOf,
  dbOf,
  definition,
  emptyDB,
  newTable,
  partitionOf,
  properties,
  readPartition,
  sequence,
  tableOf,
  unique,
  validate,
  type Catalog,
  type Column,
  type Table,
} from './schema.js';
import { Cursor, fail, lex, lower, quote, split, type Token } from './sql.js';
import { coerce, result, type QueryResult, type Row, type Value } from './types.js';
import {
  checkNames,
  clearRows,
  defaultValue,
  deleteRows,
  generated,
  Writer,
  type InputRow,
} from './write.js';

export function copyCatalog(source: Catalog): Catalog {
  const databases = new Map(
    [...source.databases].map(([name, db]) => [
      name,
      { tables: new Map(db.tables), labels: new Map(db.labels), pending: new Map(db.pending) },
    ]),
  );
  return { databases, nextId: source.nextId };
}

function asRows(selected: Selection, names: string[]) {
  if (selected.columns.length !== names.length)
    fail('DATA', 'Expected ' + names.length + ' columns, got ' + selected.columns.length);
  return selected.rows.map((row) =>
    Object.fromEntries(selected.columns.map((col, i) => [names[i], row[col.name]])),
  );
}
function constant(ts: Token[]): { value: unknown } | undefined {
  if (ts.length === 2 && ['+', '-'].includes(ts[0].key) && ts[1].kind === 'number')
    return { value: ts[0].value + ts[1].value };
  if (ts.length !== 1) return;
  const t = ts[0];
  if (t.kind === 'number' || t.kind === 'string') return { value: t.value };
  if (t.key === 'NULL') return { value: null };
  if (t.key === 'TRUE' || t.key === 'FALSE') return { value: t.key === 'TRUE' };
  if (t.key === 'DEFAULT') return { value: undefined };
}
async function values(c: Cursor, names: string[], catalog: Catalog, env: Environment) {
  const rows: InputRow[] = [];
  do {
    const ts = c.group(),
      items = ts.length ? split(ts) : [];
    if (items.length !== names.length)
      fail('DATA', 'Expected ' + names.length + ' values, got ' + items.length);
    const row: InputRow = Object.create(null),
      expressions: Token[][] = [],
      targets: string[] = [];
    for (const [i, item] of items.entries()) {
      const v = constant(item);
      if (v) {
        if (v.value !== undefined) row[names[i]] = v.value;
      } else {
        if (!item.length) fail('SYNTAX', 'Missing value');
        expressions.push([...item, ...lex('AS ' + quote('v' + i))]);
        targets.push(names[i]);
      }
    }
    if (expressions.length) {
      const query = lex('SELECT');
      for (const [i, expr] of expressions.entries()) query.push(...(i ? lex(',') : []), ...expr);
      const selected = await select(catalog, env, query);
      if (selected.rows.length !== 1) fail('SYNTAX', 'Expected one row of values');
      Object.assign(row, asRows(selected, targets)[0]);
    }
    rows.push(row);
  } while (c.eat(','));
  c.end();
  return rows;
}

async function insert(c: Cursor, catalog: Catalog, env: Environment) {
  const overwrite = c.eat('OVERWRITE');
  if (!overwrite) c.expect('INTO');
  c.eat('TABLE');
  const ref = c.name(env.database),
    db = dbOf(catalog, ref.database),
    t = tableOf(db, ref.name);
  const partitions = c.eat('PARTITION') ? c.ids(true) : undefined;
  const label = c.eat('WITH', 'LABEL') ? c.value() : undefined;
  if (label && (db.labels.has(label) || db.pending.has(label)))
    fail('CONFLICT', 'Label Already Exists: ' + label);
  const names = c.key === '(' ? c.ids() : t.columns.map((col) => col.name);
  checkNames(t, names);
  const partial =
    t.model === 'UNIQUE' &&
    names.length < t.columns.length &&
    /^(true|1|on)$/i.test(env.variables.get('enable_unique_key_partial_update') ?? '');
  const writer = new Writer(t, { partial, overwrite, partitions });
  if (c.eat('VALUES')) {
    for (const row of await values(c, names, catalog, env)) writer.add(row);
  } else {
    for await (const batch of selectBatches(catalog, env, c.rest())) {
      for (const row of asRows(batch, names)) writer.add(row);
    }
  }
  db.tables.set(t.name, await writer.finish(catalog, env));
  if (label)
    db.labels.set(label, {
      id: catalog.nextId++,
      table: t.name,
      loaded: writer.count,
      filtered: 0,
      total: writer.count,
      bytes: 0,
      time: new Date().toISOString(),
    });
  return result([], [], writer.count);
}

async function create(c: Cursor, catalog: Catalog, env: Environment) {
  const replace = c.eat('OR', 'REPLACE');
  if (c.eat('DATABASE') || c.eat('SCHEMA')) {
    const optional = c.eat('IF', 'NOT', 'EXISTS'),
      name = c.id();
    if (c.eat('PROPERTIES')) properties(c);
    c.end();
    if (name === 'information_schema') fail('CATALOG', 'Reserved database name');
    if (catalog.databases.has(name)) {
      if (!optional) fail('CATALOG', 'Database already exists: ' + name);
    } else catalog.databases.set(name, emptyDB());
    return result();
  }
  const view = c.eat('VIEW');
  if (!view) c.expect('TABLE');
  if (replace && !view) fail('SYNTAX', 'OR REPLACE requires a view');
  const optional = c.eat('IF', 'NOT', 'EXISTS');
  const { database, name } = c.name(env.database),
    db = dbOf(catalog, database);
  const existing = db.tables.get(name);
  if (existing) {
    if (optional) return result();
    if (!replace || !existing.view) fail('CATALOG', 'Table already exists: ' + name);
  }
  if (view) {
    c.expect('AS');
    const tokens = c.rest();
    const { fields } = await select(catalog, { ...env, database }, tokens, { schemaOnly: true });
    db.tables.set(name, { ...newTable(name, fields), view: tokens });
    if (existing)
      await select(catalog, { ...env, database }, lex('SELECT * FROM ' + quote(name)), { schemaOnly: true });
    return result();
  }
  if (c.eat('LIKE')) {
    const ref = c.name(env.database);
    c.end();
    const source = tableOf(dbOf(catalog, ref.database), ref.name);
    if (source.view) fail('SYNTAX', 'Expected a table');
    db.tables.set(name, {
      ...source,
      name,
      ...clearRows(source),
      next: source.columns.find((col) => col.auto != null)?.auto ?? 1n,
    });
    return result();
  }
  let target: Table | undefined;
  let selected: Selection | undefined;
  if (c.key === '(') {
    const probe = new Cursor(c.tokens.slice(c.pos));
    const items = split(probe.group());
    if (items.every((a) => a.length === 1)) {
      const names = c.ids();
      c.expect('AS');
      selected = await select(catalog, env, c.rest());
      if (names.length !== selected.fields.length) fail('SYNTAX', 'Column count mismatch');
      target = definition(
        new Cursor([]),
        name,
        selected.fields.map((f, i) => ({ ...f, name: names[i] })),
      );
    } else target = definition(c, name);
  }
  if (!target) {
    const chunks = split(c.rest(), 'AS');
    if (chunks.length < 2) fail('SYNTAX', 'Expected a column definition or AS SELECT');
    const options = new Cursor(chunks.shift()!);
    selected = await select(
      catalog,
      env,
      chunks.flatMap((chunk, i) => (i ? [...lex('AS'), ...chunk] : chunk)),
    );
    target = definition(options, name, selected.fields);
    options.end();
  } else if (c.eat('AS')) selected = await select(catalog, env, c.rest());
  c.end();
  await generated(catalog, env, target, true);
  if (selected) {
    const writer = new Writer(target);
    for (const row of asRows(
      selected,
      target.columns.map((col) => col.name),
    ))
      writer.add(row);
    target = await writer.finish(catalog, env);
  }
  db.tables.set(name, target);
  return result([], [], selected?.rows.length ?? 0);
}

function modifyColumn(t: Table, col: Column) {
  const old = columnOf(t, col.name);
  if (t.keys.includes(col.name) || t.partitioning?.columns.includes(col.name))
    fail('UNSUPPORTED', 'Changing key or partition types');
  t.columns[t.columns.indexOf(old)] = col;
  const convert = (input: Value) => {
    const value = coerce(input, col.type, col.name);
    if (!col.nullable && value === null) fail('DATA', 'Existing NULL in ' + col.name);
    return value;
  };
  t.rows = t.rows.map((row) => ({ ...row, [col.name]: convert(row[col.name]) }));
  if (t.deletions && col.name === sequence(t)) {
    const deletions = new Map(t.deletions);
    for (const [key, marker] of deletions) {
      deletions.set(key, { ...marker, sequence: convert(marker.sequence) });
    }
    t.deletions = deletions;
  }
}

async function alter(c: Cursor, catalog: Catalog, env: Environment) {
  c.expect('TABLE');
  const ref = c.name(env.database),
    db = dbOf(catalog, ref.database),
    source = tableOf(db, ref.name);
  if (source.view) fail('SYNTAX', 'Expected a table');
  const t = { ...source, columns: source.columns.slice() };
  if (c.eat('ADD', 'PARTITION')) {
    const current = t.partitioning ?? fail('SYNTAX', 'Expected a partitioned table');
    c.pos--;
    const item = readPartition(c, current, t);
    t.partitioning = { ...current, partitions: [...current.partitions, item] };
  } else if (c.eat('DROP', 'PARTITION')) {
    const optional = c.eat('IF', 'EXISTS'),
      name = c.id(true);
    c.eat('FORCE');
    const current = t.partitioning ?? fail('SYNTAX', 'Expected a partitioned table');
    if (!optional) checkPartitions(t, [name]);
    Object.assign(t, clearRows(t, [name]));
    t.partitioning = { ...current, partitions: current.partitions.filter((p) => p.name !== name) };
  } else if (c.eat('ADD')) {
    c.eat('COLUMN');
    const col = column(c);
    const value = defaultValue(col, new Date());
    if (!col.generated && t.rows.length && value === null && !col.nullable)
      fail('DATA', 'New required column needs a default');
    t.columns.push(col);
    t.rows = t.rows.map((row) => ({ ...row, [col.name]: value }));
  } else if (c.eat('DROP', 'COLUMN')) {
    const name = c.id();
    columnOf(t, name);
    t.columns = t.columns.filter((col) => col.name !== name);
    t.rows = t.rows.map((row) => {
      const copy = { ...row };
      delete copy[name];
      return copy;
    });
  } else if (c.eat('MODIFY', 'COLUMN')) {
    modifyColumn(t, column(c));
  } else if (c.eat('RENAME', 'COLUMN')) {
    const from = c.id();
    c.eat('TO');
    const to = c.id();
    columnOf(t, from);
    const rename = (k: string) => (k === from ? to : k);
    t.columns = t.columns.map((col) => ({ ...col, name: rename(col.name) }));
    t.keys = t.keys.map(rename);
    t.distribution = t.distribution?.map(rename);
    if (t.partitioning) t.partitioning = { ...t.partitioning, columns: t.partitioning.columns.map(rename) };
    if (sequence(t) === from) t.properties = { ...t.properties, 'function_column.sequence_col': to };
    t.rows = t.rows.map((row) => Object.fromEntries(Object.entries(row).map(([k, v]) => [rename(k), v])));
  } else if (c.eat('RENAME')) {
    c.eat('TO');
    t.name = c.id();
    if (db.tables.has(t.name)) fail('CATALOG', 'Table already exists: ' + t.name);
  } else if (c.eat('SET')) {
    t.properties = { ...t.properties, ...properties(c) };
    if (sequence(t) !== sequence(source)) {
      t.deletions = undefined;
    }
  } else c.error('ADD, DROP, MODIFY, RENAME or SET');
  c.end();
  validate(t);
  if (t.columns.some((col) => col.generated)) {
    const generatedNames = t.columns.filter((col) => col.generated).map((col) => col.name);
    t.rows = t.rows.map((row) => {
      const copy = { ...row };
      for (const key of generatedNames) delete copy[key];
      return copy;
    });
    await generated(catalog, env, t, true);
    await generated(catalog, env, t);
  }
  db.tables.delete(source.name);
  db.tables.set(t.name, t);
  return result();
}

async function mutate(c: Cursor, catalog: Catalog, env: Environment, remove: boolean) {
  if (remove) c.expect('FROM');
  const ref = c.name(env.database),
    db = dbOf(catalog, ref.database),
    t = tableOf(db, ref.name);
  if (t.view) fail('SYNTAX', 'Expected a table');
  if (!remove && t.model !== 'UNIQUE') fail('SYNTAX', 'UPDATE requires a UNIQUE KEY table');
  const partitions = remove && c.eat('PARTITION') ? c.ids(true) : undefined;
  if (partitions) checkPartitions(t, partitions);
  if (!remove) c.expect('SET');
  const parts = split(c.rest(), 'WHERE');
  if (parts.length > 2 || (parts.length === 2 && !parts[1].length)) fail('SYNTAX', 'Invalid WHERE clause');
  if (remove && parts[0].length) fail('SYNTAX', 'Expected WHERE clause');
  const names: string[] = [];
  let idx = '__doris_row_index';
  while (t.columns.some((col) => col.name === idx)) idx += '_';
  const indexed = {
    ...t,
    columns: [...t.columns, { name: idx, type: { kind: 'BIGINT', args: [] }, nullable: false }],
    rows: t.rows.map((row, i) => ({ ...row, [idx]: i })),
  };
  const query = lex('SELECT ' + quote(idx));
  if (!remove)
    for (const assignment of split(parts[0])) {
      const a = new Cursor(assignment),
        name = a.id();
      a.expect('=');
      columnOf(t, name);
      if (columnOf(t, name).generated) fail('SYNTAX', 'Cannot update generated column ' + name);
      if (t.keys.includes(name)) fail('SYNTAX', 'Cannot update key column ' + name);
      names.push(name);
      query.push(...lex(','), ...a.rest(), ...lex('AS ' + quote(name)));
    }
  unique(names);
  query.push(...lex('FROM ' + quote(t.name)));
  if (parts[1]) {
    if (
      t.model === 'AGGREGATE' &&
      parts[1].some(
        (tok) =>
          tok.kind !== 'string' && t.columns.some((col) => col.aggregate && col.name === lower(tok.value)),
      )
    )
      fail('SYNTAX', 'Aggregate deletes require key predicates');
    query.push(...lex('WHERE'), ...parts[1]);
  }
  const selected = await select(catalog, { ...env, database: ref.database }, query, { extra: indexed });
  const affected = new Map<number, Row>();
  for (const row of selected.rows) {
    const i = Number(row[idx]);
    if (!partitions || partitions.includes(partitionOf(t, t.rows[i]))) affected.set(i, row);
  }
  let changed: Table;
  if (remove) {
    changed = deleteRows(t, affected);
  } else {
    const writer = new Writer(t, { partial: true });
    for (const [i, row] of affected) {
      delete row[idx];
      const updated = { ...t.rows[i], ...row };
      for (const col of t.columns) if (col.generated) delete updated[col.name];
      writer.add(updated);
    }
    changed = await writer.finish(catalog, env);
  }
  db.tables.set(t.name, changed);
  return result([], [], affected.size);
}
export async function execute(
  catalog: Catalog,
  env: Environment,
  tokens: Token[],
  maxRows?: number,
): Promise<QueryResult> {
  const c = new Cursor(tokens);
  if (['SELECT', 'WITH', 'VALUES', 'EXPLAIN', '('].includes(c.key)) {
    const { rows, columns, affectedRows } = await select(catalog, env, tokens, { maxRows });
    return { rows, columns, affectedRows };
  }
  if (['SHOW', 'DESC', 'DESCRIBE'].includes(c.key)) return metadata(c, catalog, env);
  if (c.eat('USE')) {
    let db = c.id();
    if (db === 'internal' && c.eat('.')) db = c.id();
    c.end();
    if (db !== 'information_schema') dbOf(catalog, db);
    env.database = db;
    return result();
  }
  if (c.eat('SET')) {
    if (c.eat('NAMES')) {
      env.variables.set('character_set_client', c.value());
      if (c.eat('COLLATE')) c.value();
      c.end();
      return result();
    }
    c.eat('SESSION') || c.eat('LOCAL');
    const updates = new Map<string, string>();
    for (const part of split(c.rest())) {
      const entry = new Cursor(part);
      let key = entry.id().replace(/^@@?/, '');
      if (key === 'session' && entry.eat('.')) key = entry.id();
      if (!entry.eat('=')) entry.expect(':=');
      const val = entry.value();
      entry.end();
      if (key === 'query_timeout' && (!/^\d+$/.test(val) || Number(val) > 2147483))
        fail('DATA', 'Invalid query timeout');
      if (key === 'autocommit' && !/^(1|true|on)$/i.test(val))
        fail('UNSUPPORTED', 'Use BEGIN to start a transaction');
      updates.set(key, val);
    }
    for (const [k, v] of updates) env.variables.set(k, v);
    return result();
  }
  if (c.eat('CREATE')) return create(c, catalog, env);
  if (c.eat('ALTER')) return alter(c, catalog, env);
  if (c.eat('INSERT')) return insert(c, catalog, env);
  if (c.eat('DELETE')) return mutate(c, catalog, env, true);
  if (c.eat('UPDATE')) return mutate(c, catalog, env, false);
  if (c.eat('TRUNCATE')) {
    c.eat('TABLE');
    const ref = c.name(env.database),
      db = dbOf(catalog, ref.database),
      t = tableOf(db, ref.name);
    const partitions = c.eat('PARTITION') ? c.ids(true) : undefined;
    c.end();
    if (t.view) fail('SYNTAX', 'Expected a table');
    db.tables.set(t.name, await new Writer(t, { partitions, overwrite: true }).finish(catalog, env));
    return result();
  }
  if (c.eat('DROP')) {
    const database = c.eat('DATABASE') || c.eat('SCHEMA'),
      view = !database && c.eat('VIEW');
    if (!database && !view) c.expect('TABLE');
    const optional = c.eat('IF', 'EXISTS');
    if (database) {
      const name = c.id();
      c.eat('FORCE');
      c.end();
      if (!catalog.databases.delete(name) && !optional) fail('CATALOG', 'Unknown database ' + name);
      if (env.database === name) env.database = catalog.databases.keys().next().value ?? '';
    } else {
      const ref = c.name(env.database),
        db = dbOf(catalog, ref.database),
        t = db.tables.get(ref.name);
      c.eat('FORCE');
      c.end();
      if (t && !!t.view !== view) fail('CATALOG', 'Unexpected object type: ' + ref.name);
      if (!db.tables.delete(ref.name) && !optional) fail('CATALOG', 'Unknown table ' + ref.name);
    }
    return result();
  }
  return fail('UNSUPPORTED', 'Unsupported statement: ' + c.current?.value);
}
