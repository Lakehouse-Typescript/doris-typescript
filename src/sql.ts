export type ErrorCode =
  'SYNTAX' | 'UNSUPPORTED' | 'CATALOG' | 'DATA' | 'CONFLICT' | 'CLOSED' | 'STORAGE' | 'QUERY';

export class DorisError extends Error {
  override name = 'DorisError';
  constructor(
    readonly code: ErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}
export function fail(code: ErrorCode, message: string): never {
  throw new DorisError(code, message);
}

export type Parameter = string | number | bigint | boolean | null | Date | Uint8Array;
export type Token = {
  kind: 'word' | 'id' | 'string' | 'number' | 'symbol' | 'param';
  value: string;
  key: string;
};
export const quote = (name: string) => '`' + name.replaceAll('`', '``') + '`';
export const literal = (s: string) => "'" + s.replaceAll("'", "''") + "'";
export const nameSQL = (s: string) => '"' + s.replaceAll('"', '""') + '"';
export const lower = (s: string) => s.toLowerCase();

function token(kind: Token['kind'], value: string): Token {
  return { kind, value, key: kind === 'word' || kind === 'symbol' ? value.toUpperCase() : '' };
}

const escapes: Record<string, string> = { n: '\n', t: '\t', r: '\r', b: '\b', '0': '\0', Z: '\x1a' };
const numeric = /(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?/y;
const word = /[\p{L}_$@][\p{L}\p{M}\p{N}_$@]*/uy;
export function lex(text: string): Token[] {
  const out: Token[] = [];
  let i = 0;
  while (i < text.length) {
    const c = text[i++];
    if (/\s/.test(c)) continue;
    if (c === '#' || (c === '-' && text[i] === '-')) {
      const end = text.indexOf('\n', i);
      i = end < 0 ? text.length : end + 1;
      continue;
    }
    if (c === '/' && text[i] === '*') {
      const end = text.indexOf('*/', i + 1);
      if (end < 0) fail('SYNTAX', 'Unterminated SQL comment');
      i = end + 2;
      continue;
    }
    if (c === "'" || c === '"' || c === '`') {
      let s = '',
        closed = false;
      while (i < text.length) {
        const ch = text[i++];
        if (ch === c) {
          if (text[i] === c) {
            i++;
            s += c;
            continue;
          }
          closed = true;
          break;
        }
        if (ch === '\\' && c !== '`' && i < text.length) {
          const next = text[i++];
          s += escapes[next] ?? (next === '%' || next === '_' ? '\\' + next : next);
        } else s += ch;
      }
      if (!closed) fail('SYNTAX', 'Unterminated quoted SQL token');
      out.push(token(c === '`' ? 'id' : 'string', s));
      continue;
    }
    numeric.lastIndex = word.lastIndex = i - 1;
    const n = numeric.exec(text);
    if (n) {
      i = numeric.lastIndex;
      out.push(token('number', n[0]));
      continue;
    }
    const w = word.exec(text);
    if (w) {
      i = word.lastIndex;
      out.push(token('word', w[0]));
      continue;
    }
    const op = ['<=>', '>=', '<=', '<>', '!=', '||', '&&', '::', '->', '=>', ':='].find((s) =>
      text.startsWith(s, i - 1),
    );
    if (op) i += op.length - 1;
    out.push(token(c === '?' ? 'param' : 'symbol', op ?? c));
  }
  return out;
}

function parameter(v: Parameter): Token {
  if (v === null) return token('word', 'NULL');
  if (typeof v === 'boolean') return token('word', v ? 'TRUE' : 'FALSE');
  if (typeof v === 'bigint' || typeof v === 'number') {
    if (typeof v === 'number' && !Number.isFinite(v)) fail('DATA', 'Parameters must be finite');
    return token('number', String(v));
  }
  if (v instanceof Date) return token('string', v.toISOString().slice(0, -1).replace('T', ' '));
  if (v instanceof Uint8Array) return token('string', Buffer.from(v).toString('utf8'));
  if (typeof v !== 'string') fail('DATA', 'Invalid parameter type');
  return token('string', v);
}

export function statements(text: string, params: readonly Parameter[] = []): Token[][] {
  const all: Token[][] = [];
  let stmt: Token[] = [],
    i = 0;
  for (const t of lex(text)) {
    if (t.key === ';') {
      if (stmt.length) all.push(stmt);
      stmt = [];
      continue;
    }
    if (t.kind === 'param' && i >= params.length) fail('SYNTAX', 'Missing SQL parameter ' + (i + 1));
    stmt.push(t.kind === 'param' ? parameter(params[i++]) : t);
  }
  if (i !== params.length) fail('SYNTAX', 'Too many SQL parameters');
  if (stmt.length) all.push(stmt);
  return all;
}

export function split(tokens: Token[], separator = ','): Token[][] {
  const list: Token[][] = [];
  let start = 0,
    depth = 0;
  for (let i = 0; i < tokens.length; i++) {
    const k = tokens[i].key;
    if (k === '(' || k === '[') depth++;
    if (k === ')' || k === ']') depth--;
    if (depth < 0) fail('SYNTAX', 'Unexpected closing bracket');
    if (!depth && k === separator) {
      list.push(tokens.slice(start, i));
      start = i + 1;
    }
  }
  if (depth) fail('SYNTAX', 'Unclosed SQL expression');
  list.push(tokens.slice(start));
  return list;
}
export class Cursor {
  pos = 0;
  constructor(readonly tokens: Token[]) {}
  get done() {
    return this.pos >= this.tokens.length;
  }
  get current(): Token | undefined {
    return this.tokens[this.pos];
  }
  get key(): string {
    return this.current?.key ?? '';
  }
  eat(...words: string[]) {
    if (!words.every((w, j) => this.tokens[this.pos + j]?.key === w)) return false;
    this.pos += words.length;
    return true;
  }
  expect(...words: string[]) {
    if (!this.eat(...words)) this.error(words.join(' '));
  }
  error(expected: string): never {
    return fail('SYNTAX', 'Expected ' + expected + ' near ' + (this.current?.value ?? 'end of statement'));
  }
  next(): Token {
    return this.tokens[this.pos++] ?? this.error('another token');
  }
  id(preserve = false) {
    const t = this.current;
    if (!t || !['word', 'id'].includes(t.kind) || !t.value || t.value.includes('\0'))
      this.error('an identifier');
    this.pos++;
    return preserve ? t.value : lower(t.value);
  }
  name(database: string) {
    let name = this.id();
    if (this.eat('.')) {
      database = name;
      name = this.id();
      if (this.eat('.')) {
        if (database !== 'internal') fail('CATALOG', 'Unknown catalog ' + database);
        database = name;
        name = this.id();
      }
    }
    return { database, name };
  }
  value() {
    const sign = this.eat('-') ? '-' : '';
    const t = this.next();
    if (t.kind === 'symbol' || t.kind === 'param' || (sign && t.kind !== 'number')) this.error('a literal');
    return sign + t.value;
  }
  int() {
    const t = this.next();
    if (t.kind !== 'number' || !/^\d+$/.test(t.value) || !Number.isSafeInteger(+t.value))
      this.error('an unsigned integer');
    return +t.value;
  }
  group(open = '(', close = ')') {
    this.expect(open);
    const start = this.pos;
    let depth = 1;
    while (!this.done) {
      const t = this.next();
      if (t.key === open) depth++;
      if (t.key === close && !--depth) return this.tokens.slice(start, this.pos - 1);
    }
    return this.error(close);
  }
  ids(preserve = false) {
    return split(this.group()).map((ts) => {
      const c = new Cursor(ts),
        id = c.id(preserve);
      c.end();
      return id;
    });
  }
  rest() {
    const ts = this.tokens.slice(this.pos);
    this.pos = this.tokens.length;
    return ts;
  }
  end() {
    if (!this.done) this.error('end of statement');
  }
}

export function like(text: string, pattern: string) {
  let source = '^';
  for (const ch of pattern)
    source += ch === '%' ? '.*' : ch === '_' ? '.' : ch.replace(/[.*+?^$\x7b\x7d()|[\]\\]/g, '\\$&');
  return new RegExp(source + '$', 'isu').test(text);
}

export function display(tokens: Token[]) {
  return tokens
    .map((t) =>
      t.kind === 'string'
        ? literal(t.value.replaceAll('\\', '\\\\'))
        : t.kind === 'id'
          ? quote(t.value)
          : t.value,
    )
    .join(' ');
}
