import { informationTables } from './information.js';
import { type Environment } from './dialect.js';
import { createSQL, dbOf, partitionOf, partitionSQL, tableOf, type Catalog, type Table } from './schema.js';
import { display, Cursor, fail, like, quote } from './sql.js';
import { result, typeSQL, type QueryResult, type Row } from './types.js';

export function describe(t: Table, full = false) {
  const rows = t.columns.map((col) => {
    const row: Row = {
      Field: col.name,
      Type: col.type.kind === 'STRING' ? 'text' : typeSQL(col.type).toLowerCase(),
      Null: col.nullable ? 'Yes' : 'No',
      Key: t.keys.includes(col.name) ? 'true' : 'false',
      Default: col.dynamic ?? (col.default == null ? null : String(col.default)),
      Extra: col.aggregate ?? (col.auto != null ? 'AUTO_INCREMENT' : t.keys.includes(col.name) ? '' : 'NONE'),
    };
    if (col.generated) row.Extra += ',STORED GENERATED';
    if (full) row.Comment = col.comment ?? '';
    return row;
  });
  return result(rows, Object.keys(rows[0]));
}
function filter(c: Cursor, values: string[]) {
  const pattern = c.eat('LIKE') ? c.value() : '%';
  c.end();
  return values.filter((s) => like(s, pattern)).sort();
}
function fromDB(c: Cursor, env: Environment) {
  return c.eat('FROM') || c.eat('IN') ? c.id() : env.database;
}
export function metadata(c: Cursor, catalog: Catalog, env: Environment): QueryResult {
  const table = () => {
    const ref = c.name(env.database);
    return tableOf(dbOf(catalog, ref.database), ref.name);
  };
  if (c.eat('DESC') || c.eat('DESCRIBE')) {
    const t = table(),
      full = c.eat('ALL');
    c.end();
    return describe(t, full);
  }
  c.expect('SHOW');
  const full = c.eat('FULL');
  if (c.eat('DATABASES') || c.eat('SCHEMAS'))
    return result(
      filter(c, [...catalog.databases.keys(), 'information_schema']).map((Database) => ({ Database })),
      ['Database'],
    );
  if (c.eat('CATALOGS')) {
    c.end();
    return result(
      [{ CatalogId: 0, CatalogName: 'internal', Type: 'internal', IsCurrent: 'Yes' }],
      ['CatalogId', 'CatalogName', 'Type', 'IsCurrent'],
    );
  }
  if (c.eat('TABLES') || c.eat('VIEWS')) {
    const views = c.tokens[c.pos - 1].key === 'VIEWS';
    const db = fromDB(c, env),
      key = 'Tables_in_' + db;
    if (db === 'information_schema')
      return result(
        filter(c, informationTables).map((name) => ({ [key]: name })),
        [key],
      );
    const tables = dbOf(catalog, db).tables;
    return result(
      filter(
        c,
        [...tables.keys()].filter((k) => !views || tables.get(k)!.view),
      ).map((name) =>
        full ? { [key]: name, Table_type: tables.get(name)?.view ? 'VIEW' : 'BASE TABLE' } : { [key]: name },
      ),
      full ? [key, 'Table_type'] : [key],
    );
  }
  if (c.eat('CREATE')) {
    if (c.eat('DATABASE')) {
      const name = c.id();
      c.end();
      dbOf(catalog, name);
      return result(
        [{ Database: name, 'Create Database': 'CREATE DATABASE ' + quote(name) }],
        ['Database', 'Create Database'],
      );
    }
    if (!c.eat('TABLE')) c.expect('VIEW');
    const t = table();
    c.end();
    return t.view
      ? result(
          [{ View: t.name, 'Create View': 'CREATE VIEW ' + quote(t.name) + ' AS ' + display(t.view) }],
          ['View', 'Create View'],
        )
      : result([{ Table: t.name, 'Create Table': createSQL(t) }], ['Table', 'Create Table']);
  }
  if (c.eat('COLUMNS') || c.eat('FIELDS')) {
    if (!c.eat('FROM')) c.expect('IN');
    const ref = c.name(env.database);
    if (['FROM', 'IN'].includes(c.key)) ref.database = fromDB(c, env);
    const info = describe(tableOf(dbOf(catalog, ref.database), ref.name), full);
    const names = filter(
      c,
      info.rows.map((r) => String(r.Field)),
    );
    info.rows = info.rows.filter((r) => names.includes(String(r.Field)));
    return info;
  }
  if (c.eat('PARTITIONS', 'FROM')) {
    const t = table();
    c.end();
    const counts = new Map<string, number>();
    for (const row of t.rows) {
      const p = partitionOf(t, row);
      counts.set(p, (counts.get(p) ?? 0) + 1);
    }
    const rows = (t.partitioning?.partitions ?? [{ name: t.name }]).map((p, i) => ({
      PartitionId: i + 1,
      PartitionName: p.name,
      State: 'NORMAL',
      PartitionKey: t.partitioning?.columns.join(', ') ?? '',
      Range: t.partitioning ? partitionSQL(p, t.partitioning.columns.length) : '',
      DistributionKey: t.distribution?.join(', ') ?? '',
      Buckets: t.buckets ?? 'AUTO',
      Rows: counts.get(p.name) ?? 0,
    }));
    return result(rows, [
      'PartitionId',
      'PartitionName',
      'State',
      'PartitionKey',
      'Range',
      'DistributionKey',
      'Buckets',
      'Rows',
    ]);
  }
  if (c.eat('STREAM', 'LOAD') || c.eat('LOAD')) {
    const db = dbOf(catalog, fromDB(c, env));
    let match = '%';
    if (c.eat('WHERE')) {
      c.expect('LABEL');
      if (!c.eat('=')) c.expect('LIKE');
      match = c.value();
    }
    c.end();
    return result(
      [...db.labels]
        .filter(([k]) => like(k, match))
        .map(([Label, l]) => ({
          Label,
          Id: l.id,
          Table: l.table,
          State: 'FINISHED',
          TotalRows: l.total,
          LoadedRows: l.loaded,
          FilteredRows: l.filtered,
          LoadBytes: l.bytes,
          FinishTime: l.time,
        })),
      ['Label', 'Id', 'Table', 'State', 'TotalRows', 'LoadedRows', 'FilteredRows', 'LoadBytes', 'FinishTime'],
    );
  }
  c.eat('SESSION') || c.eat('GLOBAL');
  if (c.eat('VARIABLES'))
    return result(
      filter(c, [...env.variables.keys()]).map((Variable_name) => ({
        Variable_name,
        Value: env.variables.get(Variable_name)!,
      })),
      ['Variable_name', 'Value'],
    );
  if (c.eat('WARNINGS')) {
    c.end();
    return result([], ['Level', 'Code', 'Message']);
  }
  return fail('UNSUPPORTED', 'Unsupported SHOW statement near ' + c.current?.value);
}
