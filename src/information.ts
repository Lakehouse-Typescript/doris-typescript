import { display } from './sql.js';
import { DataType as D, defineTable, type SchemaProvider } from 'datafusion-typescript';
import { partitionSQL, type Catalog, type Column, type Table } from './schema.js';
import { typeSQL } from './types.js';

const columns: Record<string, string[]> = {
  schemata: [
    'catalog_name',
    'schema_name',
    'default_character_set_name',
    'default_collation_name',
    'sql_path',
    'default_encryption',
  ],
  tables: [
    'table_catalog',
    'table_schema',
    'table_name',
    'table_type',
    'engine',
    'table_rows',
    'table_comment',
    'create_options',
    'table_collation',
    'auto_increment',
  ],
  columns: [
    'table_catalog',
    'table_schema',
    'table_name',
    'column_name',
    'ordinal_position',
    'column_default',
    'is_nullable',
    'data_type',
    'character_maximum_length',
    'character_octet_length',
    'numeric_precision',
    'numeric_scale',
    'datetime_precision',
    'character_set_name',
    'collation_name',
    'column_type',
    'column_key',
    'extra',
    'column_comment',
  ],
  partitions: [
    'table_catalog',
    'table_schema',
    'table_name',
    'partition_name',
    'partition_ordinal_position',
    'partition_method',
    'partition_expression',
    'partition_description',
    'table_rows',
  ],
  views: ['table_catalog', 'table_schema', 'table_name', 'view_definition', 'check_option', 'is_updatable'],
  key_column_usage: [
    'constraint_catalog',
    'constraint_schema',
    'constraint_name',
    'table_catalog',
    'table_schema',
    'table_name',
    'column_name',
    'ordinal_position',
  ],
};
const numeric = new Set([
  'table_rows',
  'ordinal_position',
  'partition_ordinal_position',
  'character_maximum_length',
  'character_octet_length',
  'numeric_precision',
  'numeric_scale',
  'datetime_precision',
  'auto_increment',
]);
export const informationTables = Object.keys(columns);
const limits: Record<string, number> = { TINYINT: 3, SMALLINT: 5, INT: 10, BIGINT: 19, LARGEINT: 39 };
function describeColumn(table: Table, col: Column, i: number) {
  const { kind, args } = col.type;
  const sql = typeSQL(col.type).toLowerCase();
  const length = kind === 'STRING' ? 2147483643 : kind === 'CHAR' || kind === 'VARCHAR' ? args[0] : null;
  const width = limits[kind];
  return {
    column_name: col.name,
    ordinal_position: i + 1,
    column_default: col.dynamic ?? (col.default == null ? null : String(col.default)),
    is_nullable: col.nullable ? 'YES' : 'NO',
    data_type: kind === 'STRING' ? 'varchar' : kind.toLowerCase(),
    character_maximum_length: length,
    character_octet_length: length,
    numeric_precision: width ?? (kind === 'DECIMAL' ? args[0] : null),
    numeric_scale: width ? 0 : kind === 'DECIMAL' ? args[1] : null,
    datetime_precision: kind === 'DATETIME' ? (args[0] ?? 0) : null,
    character_set_name: length ? 'utf8mb4' : null,
    collation_name: length ? 'utf8mb4_0900_bin' : null,
    column_type: width
      ? sql + '(' + (width + 1) + ')'
      : kind === 'DECIMAL'
        ? 'decimalv3(' + args.join(', ') + ')'
        : sql,
    column_key: table.keys.includes(col.name) ? table.model.slice(0, 3) : '',
    extra: col.generated ? 'STORED GENERATED' : col.auto != null ? 'auto_increment' : '',
    column_comment: col.comment ?? '',
  };
}
function* records(
  catalog: Catalog,
  name: string,
): Generator<Record<string, string | number | bigint | null>> {
  for (const [schema, db] of catalog.databases) {
    if (name === 'schemata') {
      yield {
        catalog_name: 'internal',
        schema_name: schema,
        default_character_set_name: 'utf8mb4',
        default_collation_name: 'utf8mb4_0900_bin',
        sql_path: null,
        default_encryption: 'NO',
      };
      continue;
    }
    for (const t of db.tables.values()) {
      const base = { table_catalog: 'internal', table_schema: schema, table_name: t.name };
      if (name === 'tables')
        yield {
          ...base,
          table_type: t.view ? 'VIEW' : 'BASE TABLE',
          engine: t.view ? null : 'Doris',
          table_rows: t.rows.length,
          table_comment: t.comment ?? '',
          create_options: '',
          table_collation: 'utf8mb4_0900_bin',
          auto_increment: t.columns.some((c) => c.auto != null) ? t.next : null,
        };
      if (name === 'columns')
        for (const [i, col] of t.columns.entries()) yield { ...base, ...describeColumn(t, col, i) };
      if (name === 'partitions' && !t.view) {
        const p = t.partitioning;
        for (const part of p?.partitions ?? [{ name: t.name }])
          yield {
            ...base,
            partition_name: part.name,
            partition_ordinal_position: 0,
            partition_method: p?.method ?? 'UNPARTITIONED',
            partition_expression: p?.columns.join(', ') ?? '',
            partition_description: p ? partitionSQL(part, p.columns.length) : '',
            table_rows: p ? null : t.rows.length,
          };
      }
      if (name === 'views' && t.view)
        yield { ...base, view_definition: display(t.view), check_option: 'NONE', is_updatable: 'NO' };
      if (name === 'key_column_usage' && t.model === 'UNIQUE')
        for (const [i, key] of t.keys.entries())
          yield {
            ...base,
            constraint_catalog: 'internal',
            constraint_schema: schema,
            constraint_name: 'PRIMARY',
            column_name: key,
            ordinal_position: i + 1,
          };
    }
  }
}
export function information(catalog: Catalog): SchemaProvider {
  return {
    tableNames: () => informationTables,
    table(name) {
      if (!Object.hasOwn(columns, name)) return;
      const schema = Object.fromEntries(columns[name].map((k) => [k, numeric.has(k) ? D.Int64 : D.Utf8]));
      return defineTable({ schema, scan: () => records(catalog, name) });
    },
  };
}
