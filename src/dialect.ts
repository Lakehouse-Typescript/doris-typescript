import { Cursor, fail, lower, literal, nameSQL, split, type Token } from './sql.js';
import { properties } from './schema.js';
export const version = '5.7.99-doris-typescript-0.1.0';
export interface Environment {
  database: string;
  user: string;
  id: number;
  variables: Map<string, string>;
  signal?: AbortSignal;
}
export const defaults: Record<string, string> = {
  version: '5.7.99',
  version_comment: 'Doris TypeScript',
  character_set_client: 'utf8mb4',
  character_set_results: 'utf8mb4',
  character_set_connection: 'utf8mb4',
  character_set_server: 'utf8mb4',
  collation_connection: 'utf8mb4_general_ci',
  collation_server: 'utf8mb4_general_ci',
  max_allowed_packet: '67108864',
  sql_mode: '',
  autocommit: '1',
  lower_case_table_names: '1',
  time_zone: '+00:00',
  system_time_zone: 'UTC',
  transaction_isolation: 'REPEATABLE-READ',
  tx_isolation: 'REPEATABLE-READ',
  enable_unique_key_partial_update: 'false',
  enable_insert_strict: 'true',
  query_timeout: '300',
  wait_timeout: '28800',
  interactive_timeout: '28800',
  net_write_timeout: '60',
  auto_increment_increment: '1',
  license: 'Apache-2.0',
  performance_schema: '0',
  language: 'english',
  init_connect: '',
};
const aliases: Record<string, string> = {
  ARRAY: 'make_array',
  COLLECT_LIST: 'array_agg',
  APPROX_COUNT_DISTINCT: 'approx_distinct',
  SPLIT_BY_STRING: 'string_to_array',
  ARRAY_SIZE: 'array_length',
  ARRAY_DISTINCT: 'array_distinct',
  CURDATE: 'current_date',
  LCASE: 'lower',
  UCASE: 'upper',
  CHARACTER_LENGTH: 'char_length',
  LENGTH: 'octet_length',
  SIGN: 'signum',
  MAX_BY: 'arg_max',
  MIN_BY: 'arg_min',
  STDDEV: 'stddev_pop',
  VARIANCE: 'var_pop',
  PERCENTILE_APPROX: 'approx_percentile_cont',
};
const parts = [
  'YEAR',
  'MONTH',
  'QUARTER',
  'DAY',
  'DAYOFMONTH',
  'DAYOFYEAR',
  'HOUR',
  'MINUTE',
  'SECOND',
  'WEEKOFYEAR',
];
const rewrites = new Set([
  ...Object.keys(aliases),
  ...parts,
  'DATABASE',
  'SCHEMA',
  'USER',
  'CURRENT_USER',
  'CONNECTION_ID',
  'VERSION',
  'DORIS_VERSION',
  'CURRENT_CATALOG',
  'IF',
  'COUNT_IF',
  'COUNTIF',
  'GROUP_CONCAT',
  'NDV',
  'COLLECT_SET',
  'NUMBERS',
  'DATE_TRUNC',
  'DATE',
  'DATE_FORMAT',
  'STR_TO_DATE',
  'UNIX_TIMESTAMP',
  'FROM_UNIXTIME',
  'TO_BITMAP',
  'HLL_HASH',
  'BITMAP_HASH',
  'BITMAP_HASH64',
  'BITMAP_UNION_INT',
  'SUBSTRING',
  'SUBSTR',
  'MOD',
  'DATE_ADD',
  'DATE_SUB',
  'ADDDATE',
  'SUBDATE',
  'DAYS_ADD',
  'DAYS_SUB',
  'MONTHS_ADD',
  'MONTHS_SUB',
  'YEARS_ADD',
  'YEARS_SUB',
  'HOURS_ADD',
  'HOURS_SUB',
  'MINUTES_ADD',
  'MINUTES_SUB',
  'SECONDS_ADD',
  'SECONDS_SUB',
  'WEEKS_ADD',
  'WEEKS_SUB',
  'TIMESTAMPDIFF',
  'JSON_PARSE',
  'JSON_STRING',
  'JSON_EXTRACT_STRING',
  'CONVERT_TZ',
  'PERCENTILE',
  'ISNULL',
  'IFNULL',
  'NOW',
]);
function call(name: string, inner: Token[], env: Environment): string {
  const args = inner.length ? split(inner) : [];
  const rendered = args.map((a) => render(a, env));
  const [a, b, c] = rendered;
  const arity = (n: number) => {
    if (args.length !== n) fail('SYNTAX', name + ' expects ' + n + ' argument(s)');
  };
  if (parts.includes(name)) {
    arity(1);
    const unit =
      ({ DAYOFMONTH: 'day', DAYOFYEAR: 'doy', WEEKOFYEAR: 'week' } as Record<string, string>)[name] ??
      lower(name);
    return "CAST(date_part('" + unit + "', CAST(" + a + ' AS timestamp)) AS integer)';
  }
  switch (name) {
    case 'DATABASE':
    case 'SCHEMA':
      arity(0);
      return literal(env.database);
    case 'CURRENT_CATALOG':
      arity(0);
      return "'internal'";
    case 'CURRENT_USER':
    case 'USER':
      arity(0);
      return literal(literal(env.user) + '@' + literal(name === 'USER' ? '127.0.0.1' : '%'));
    case 'CONNECTION_ID':
      arity(0);
      return String(env.id);
    case 'VERSION':
      arity(0);
      return literal('5.7.99');
    case 'DORIS_VERSION':
      arity(0);
      return literal(version);
    case 'NUMBERS': {
      const p = properties(
        new Cursor([
          { kind: 'symbol', key: '(', value: '(' },
          ...inner,
          { kind: 'symbol', key: ')', value: ')' },
        ]),
      );
      if (!/^\d+$/.test(p.number) || !Number.isSafeInteger(Number(p.number)))
        fail('SYNTAX', 'numbers requires a nonnegative number');
      if (p.const_value !== undefined && !/^-?\d+$/.test(p.const_value))
        fail('SYNTAX', 'Invalid const_value');
      return (
        '(SELECT ' + (p.const_value ?? 'n') + ' AS number FROM range(' + p.number + ') AS numbers_source(n))'
      );
    }
    case 'IF':
      arity(3);
      return '(CASE WHEN ' + a + ' THEN ' + b + ' ELSE ' + c + ' END)';
    case 'COUNT_IF':
    case 'COUNTIF':
      arity(1);
      return 'count(CASE WHEN ' + a + ' THEN 1 END)';
    case 'ISNULL':
      arity(1);
      return '(' + a + ' IS NULL)';
    case 'COLLECT_SET':
      arity(1);
      return 'array_agg(DISTINCT ' + a + ')';
    case 'BITMAP_UNION_INT':
    case 'NDV':
      arity(1);
      return 'count(DISTINCT ' + a + ')';
    case 'GROUP_CONCAT': {
      const [inputs, order] = split(inner, 'ORDER');
      const pieces = split(inputs);
      if (pieces.length > 2 || !pieces[0].length)
        fail('SYNTAX', 'Expected GROUP_CONCAT(value [, separator] [ORDER BY ...])');
      const value = render(pieces[0], env),
        sep = pieces[1] ? render(pieces[1], env) : "','";
      return 'string_agg(' + value + ', ' + sep + (order ? ' ORDER ' + render(order, env) : '') + ')';
    }
    case 'TIMESTAMPDIFF': {
      arity(3);
      return (
        '__timestampdiff(' +
        literal(lower(args[0][0].value)) +
        ',cast(' +
        b +
        ' as timestamp),cast(' +
        c +
        ' as timestamp))'
      );
    }
    case 'CONVERT_TZ':
      arity(3);
      return 'timezone(' + c + ',timezone(' + b + ',cast(' + a + ' as timestamp)))';
    case 'DATE':
      arity(1);
      return 'cast(' + a + ' as date)';
    case 'DATE_TRUNC':
      arity(2);
      return 'date_trunc(' + b + ', cast(' + a + ' as timestamp))';
    case 'STR_TO_DATE':
    case 'DATE_FORMAT':
    case 'FROM_UNIXTIME': {
      if (name === 'FROM_UNIXTIME' && args.length === 1) return 'from_unixtime(' + a + ')';
      arity(2);
      const fmt = args[1][0];
      const pattern =
        fmt.kind === 'string'
          ? literal(fmt.value.replace(/%[iMs]/g, (x) => (x === '%i' ? '%M' : x === '%M' ? '%B' : '%S')))
          : b;
      if (name === 'STR_TO_DATE')
        return (/%[HhisST]/.test(fmt.value) ? 'to_timestamp' : 'to_date') + '(' + a + ', ' + pattern + ')';
      if (name === 'FROM_UNIXTIME') return 'date_format(from_unixtime(' + a + '), ' + pattern + ')';
      return 'date_format(cast(' + a + ' as timestamp), ' + pattern + ')';
    }
    case 'UNIX_TIMESTAMP':
      return 'to_unixtime(' + (a ? 'cast(' + a + ' as timestamp)' : 'now()') + ')';
    case 'TO_BITMAP':
    case 'HLL_HASH':
    case 'BITMAP_HASH':
    case 'BITMAP_HASH64':
      arity(1);
      return (
        (name === 'TO_BITMAP' ? '__to_bitmap' : name === 'HLL_HASH' ? '__sketch' : '__' + lower(name)) +
        '(cast(' +
        a +
        ' as varchar))'
      );
    case 'MOD':
      arity(2);
      return '((' + a + ') % (' + b + '))';
    case 'SUBSTRING':
    case 'SUBSTR':
      if (args.length === 1 && inner.some((t) => t.key === 'FROM')) return 'substring(' + a + ')';
      if (args.length !== 2 && args.length !== 3)
        fail('SYNTAX', 'Expected a string, a starting position and an optional length');
      return '__doris_substring(' + a + ', ' + b + ', ' + (c ?? '2147483647') + ')';
    case 'MINUTES_ADD':
    case 'MINUTES_SUB':
    case 'SECONDS_ADD':
    case 'SECONDS_SUB':
    case 'WEEKS_ADD':
    case 'WEEKS_SUB':
    case 'DATE_ADD':
    case 'DATE_SUB':
    case 'ADDDATE':
    case 'SUBDATE':
    case 'DAYS_ADD':
    case 'DAYS_SUB':
    case 'HOURS_ADD':
    case 'HOURS_SUB':
    case 'MONTHS_ADD':
    case 'MONTHS_SUB':
    case 'YEARS_ADD':
    case 'YEARS_SUB': {
      arity(2);
      const unit = lower(name.match(/^(YEAR|MONTH|WEEK|DAY|HOUR|MINUTE|SECOND)S_/)?.[1] ?? 'day');
      const duration =
        args[1][0].key === 'INTERVAL'
          ? b
          : /^-?\d+$/.test(b)
            ? 'INTERVAL ' + literal(b + ' ' + unit)
            : 'cast(concat(cast(' + b + ' as varchar), ' + literal(' ' + unit) + ') as interval)';
      const hasTime = /(hour|minute|second)/i.test(duration);
      const literalDate =
        args[0].length === 1 && args[0][0].kind === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(args[0][0].value);
      const operand =
        args[0][0].kind === 'string' || hasTime
          ? 'cast(' + a + ' as ' + (literalDate && !hasTime ? 'date' : 'timestamp') + ')'
          : a;
      return '(' + operand + ' ' + (name.includes('SUB') ? '-' : '+') + ' ' + duration + ')';
    }
    case 'JSON_PARSE':
    case 'JSON_STRING':
      arity(1);
      return 'cast(' + a + ' as varchar)';
    case 'PERCENTILE':
      arity(2);
      return 'percentile_cont(' + b + ') within group (order by ' + a + ')';
  }
  return (aliases[name] ?? name) + '(' + rendered.join(', ') + ')';
}

export function render(tokens: Token[], env: Environment): string {
  const c = new Cursor(tokens),
    out: string[] = [];
  while (!c.done) {
    const t = c.next();
    if (t.kind === 'string') out.push(literal(t.value));
    else if (t.kind === 'id') out.push(nameSQL(lower(t.value)));
    else if (t.key.startsWith('@')) {
      let key = lower(t.value.replace(/^@@?/, ''));
      if ((key === 'session' || key === 'global') && c.eat('.')) key = c.id();
      const value = env.variables.get(key);
      out.push(value === undefined ? 'NULL' : /^-?\d+$/.test(value) ? String(BigInt(value)) : literal(value));
    } else if (t.key === 'INTERVAL' && c.current?.kind === 'number') {
      const amount = c.int(),
        unit = c.id();
      if (!/^(year|month|week|day|hour|minute|second|millisecond|microsecond)s?$/.test(unit))
        fail('SYNTAX', 'Unknown interval unit ' + unit);
      out.push('INTERVAL ' + literal(amount + ' ' + unit));
    } else if (c.key === '(' && rewrites.has(t.key)) out.push(call(t.key, c.group(), env));
    else if (t.key === 'DATETIME' || t.key === 'DATETIMEV2') out.push('TIMESTAMP');
    else if (t.key === 'LARGEINT') out.push('DECIMAL(39,0)');
    else if (t.key === 'DIV') out.push('//');
    else if (t.key === '&&') out.push('AND');
    else if (t.key === '||') out.push('OR');
    else if (t.key === '<=>') out.push('IS NOT DISTINCT FROM');
    else if (t.key === 'REGEXP' || t.key === 'RLIKE') out.push('~');
    else out.push(t.value);
  }
  return out.join(' ');
}
