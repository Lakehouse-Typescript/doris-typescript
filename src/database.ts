import { selectArrow, selectBatches } from './query.js';
import { defaults, type Environment } from './dialect.js';
import {
  finishLoad,
  isStream,
  stageLoad,
  type LoadInput,
  type LoadOptions,
  type StagedLoad,
} from './load.js';
import { dbOf, emptyDB, tableOf, type Catalog } from './schema.js';
import { Cursor, DorisError, fail, lower, statements, type Parameter, type Token } from './sql.js';
import { copyCatalog, execute } from './statements.js';
import { storage, type Storage } from './storage.js';
import { result, type QueryResult, type Row } from './types.js';
import { checkNames, normalize, Writer, type InputRow, type WriteOptions } from './write.js';
import { listen, type ServerOptions, type DorisServer } from './server.js';

export interface OpenOptions {
  path?: string;
  database?: string;
}
export interface QueryOptions {
  signal?: AbortSignal;
  maxRows?: number;
}
export interface ArrowQueryOptions extends QueryOptions {
  /** IPC stream by default. Files include a random access footer. */
  format?: 'stream' | 'file';
  compression?: 'uncompressed' | 'lz4_frame' | 'zstd';
}
export interface InsertOptions extends Omit<WriteOptions, 'delete'> {
  database?: string;
}
interface Transaction {
  base: Catalog;
  current: Catalog;
  database: string;
}

class Runtime {
  private tail = Promise.resolve();
  closed = false;
  readonly controller = new AbortController();
  nextSession = 1;
  constructor(
    public state: Catalog,
    readonly disk?: Storage,
  ) {}
  schedule<T>(fn: () => Promise<T>): Promise<T> {
    if (this.closed) return Promise.reject(new DorisError('CLOSED', 'Database is closed'));
    const pending = this.tail.then(fn);
    this.tail = pending.then(
      () => {},
      () => {},
    );
    return pending;
  }
  async commit(state: Catalog) {
    await this.disk?.write(state);
    this.state = state;
  }
  async close() {
    await this.tail;
    await this.disk?.close();
  }
}

export class Session {
  readonly #runtime: Runtime;
  readonly #env: Environment;
  #transaction?: Transaction;
  #managed = false;
  #closed = false;
  #controller = new AbortController();
  constructor(runtime: Runtime, database: string, user = 'root') {
    this.#runtime = runtime;
    this.#env = { database, user, id: runtime.nextSession++, variables: new Map(Object.entries(defaults)) };
  }
  get database() {
    return this.#env.database;
  }
  get inTransaction() {
    return !!this.#transaction;
  }
  get #catalog() {
    return this.#transaction?.current ?? this.#runtime.state;
  }
  #schedule<T>(run: () => Promise<T>) {
    if (this.#closed) return Promise.reject(new DorisError('CLOSED', 'Session is closed'));
    return this.#runtime.schedule(run);
  }
  async #publish(next: Catalog) {
    if (this.#transaction) this.#transaction.current = next;
    else await this.#runtime.commit(next);
  }
  async #statement(tokens: Token[], options: QueryOptions) {
    const first = tokens[0]?.key,
      c = new Cursor(tokens);
    if (c.eat('BEGIN') || c.eat('START', 'TRANSACTION')) {
      c.eat('WORK');
      c.end();
      if (this.#transaction) fail('CONFLICT', 'Transaction already active');
      this.#transaction = {
        base: this.#runtime.state,
        current: this.#runtime.state,
        database: this.database,
      };
      return result();
    }
    if (c.eat('COMMIT') || c.eat('ROLLBACK')) {
      c.eat('WORK');
      c.end();
      if (this.#managed) fail('CONFLICT', 'Transaction control belongs to the callback');
      const tx = this.#transaction;
      if (tx && first === 'COMMIT' && tx.current !== tx.base) {
        if (tx.base !== this.#runtime.state)
          fail('CONFLICT', 'Concurrent commit. Roll back and retry the transaction.');
        await this.#runtime.commit(tx.current);
      }
      if (
        tx &&
        first === 'ROLLBACK' &&
        this.database !== 'information_schema' &&
        !this.#runtime.state.databases.has(this.database)
      ) {
        this.#env.database = this.#runtime.state.databases.has(tx.database) ? tx.database : '';
      }
      this.#transaction = undefined;
      return result();
    }
    const write = ['INSERT', 'DELETE', 'UPDATE', 'TRUNCATE', 'CREATE', 'ALTER', 'DROP'].includes(first);
    const next = write ? copyCatalog(this.#catalog) : this.#catalog;
    const timeout = Number(this.#env.variables.get('query_timeout')) * 1000;
    const signals = options.signal ? [options.signal] : [];
    if (timeout > 0) signals.push(AbortSignal.timeout(timeout));
    this.#env.signal = signals.length ? AbortSignal.any(signals) : undefined;
    this.#env.signal?.throwIfAborted();
    const oldDB = this.database;
    try {
      const answer = await execute(next, this.#env, tokens, options.maxRows);
      this.#env.signal?.throwIfAborted();
      if (write) await this.#publish(next);
      return answer;
    } catch (e) {
      this.#env.database = oldDB;
      throw e;
    } finally {
      this.#env.signal = undefined;
    }
  }
  async run(
    sql: string,
    params: readonly Parameter[] = [],
    multi = false,
    options: QueryOptions = {},
  ): Promise<QueryResult[]> {
    const parts = statements(sql, params);
    if (!multi && parts.length !== 1) fail('SYNTAX', 'Expected exactly one statement');
    if (options.maxRows !== undefined && (!Number.isSafeInteger(options.maxRows) || options.maxRows < 0))
      fail('DATA', 'Invalid row limit');
    return this.#schedule(async () => {
      const all: QueryResult[] = [];
      for (const part of parts) {
        options.signal?.throwIfAborted();
        all.push(await this.#statement(part, options));
      }
      return all;
    });
  }
  async query<R = Row>(
    sql: string,
    parameters: readonly Parameter[] = [],
    options: QueryOptions = {},
  ): Promise<QueryResult<R>> {
    return (await this.run(sql, parameters, false, options))[0] as QueryResult<R>;
  }
  async #snapshot(sql: string, parameters: readonly Parameter[], options: QueryOptions) {
    const parts = statements(sql, parameters);
    if (parts.length !== 1 || !['SELECT', 'WITH', 'VALUES', 'EXPLAIN', '('].includes(parts[0][0].key)) {
      fail('SYNTAX', 'Streaming requires a single read query');
    }
    if (options.maxRows !== undefined && (!Number.isSafeInteger(options.maxRows) || options.maxRows < 0)) {
      fail('DATA', 'Invalid row limit');
    }
    return this.#schedule(async () => {
      const signals = [this.#controller.signal, this.#runtime.controller.signal];
      if (options.signal) {
        signals.push(options.signal);
      }
      const timeout = Number(this.#env.variables.get('query_timeout')) * 1000;
      if (timeout > 0) {
        signals.push(AbortSignal.timeout(timeout));
      }
      return {
        tokens: parts[0],
        catalog: this.#catalog,
        env: { ...this.#env, variables: new Map(this.#env.variables), signal: AbortSignal.any(signals) },
      };
    });
  }
  /** Emit the query's physical columns as Arrow IPC chunks. */
  async *arrowStream(
    sql: string,
    parameters: readonly Parameter[] = [],
    options: ArrowQueryOptions = {},
  ): AsyncGenerator<Uint8Array> {
    if (options.format !== undefined && !['file', 'stream'].includes(options.format)) {
      fail('DATA', 'Invalid Arrow format');
    }
    if (
      options.compression !== undefined &&
      !['uncompressed', 'lz4_frame', 'zstd'].includes(options.compression)
    ) {
      fail('DATA', 'Invalid Arrow compression');
    }
    const { catalog, env, tokens } = await this.#snapshot(sql, parameters, options);
    for await (const chunk of selectArrow(catalog, env, tokens, options)) {
      env.signal.throwIfAborted();
      yield chunk;
    }
  }
  /** Collect the query as one Arrow IPC stream or file. */
  async queryArrow(
    sql: string,
    parameters: readonly Parameter[] = [],
    options: ArrowQueryOptions = {},
  ): Promise<Uint8Array> {
    const chunks: Uint8Array[] = [];
    for await (const chunk of this.arrowStream(sql, parameters, options)) {
      chunks.push(chunk);
    }
    return chunks.length === 1 ? chunks[0] : Buffer.concat(chunks);
  }
  async *batches<R = Row>(
    sql: string,
    parameters: readonly Parameter[] = [],
    options: QueryOptions = {},
  ): AsyncGenerator<QueryResult<R>> {
    const { catalog, env, tokens } = await this.#snapshot(sql, parameters, options);
    for await (const { columns, rows, affectedRows } of selectBatches(catalog, env, tokens, options)) {
      env.signal.throwIfAborted();
      yield { columns, rows: rows as R[], affectedRows };
    }
  }
  async *stream<R = Row>(
    sql: string,
    parameters: readonly Parameter[] = [],
    options: QueryOptions = {},
  ): AsyncGenerator<R> {
    for await (const batch of this.batches<R>(sql, parameters, options)) {
      for (const row of batch.rows) {
        options.signal?.throwIfAborted();
        this.#controller.signal.throwIfAborted();
        this.#runtime.controller.signal.throwIfAborted();
        yield row;
      }
    }
  }
  async exec(sql: string, options: QueryOptions = {}) {
    const results = await this.run(sql, [], true, options);
    return results.at(-1) ?? result();
  }
  prepare<R = Row>(sql: string) {
    return new PreparedStatement<R>(this, sql);
  }
  insert(table: string, rows: readonly InputRow[], options: InsertOptions = {}) {
    return this.#schedule(async () => {
      const next = copyCatalog(this.#catalog),
        db = dbOf(next, lower(options.database ?? this.database)),
        t = tableOf(db, lower(table));
      const writer = new Writer(t, options);
      for (const input of rows) {
        const row = normalize(input);
        checkNames(t, Object.keys(row));
        writer.add(row);
      }
      db.tables.set(t.name, await writer.finish(next, this.#env));
      await this.#publish(next);
      return result([], [], writer.count);
    });
  }
  async streamLoad(table: string, data: LoadInput, options: LoadOptions = {}) {
    const snapshot = () => {
      if (this.#transaction) fail('CONFLICT', 'Stream Load manages its own transaction');
      const database = lower(options.database ?? this.database);
      return {
        catalog: this.#catalog,
        env: { ...this.#env, database, variables: new Map(this.#env.variables), signal: options.signal },
      };
    };
    const stage = ({ catalog, env }: ReturnType<typeof snapshot>) =>
      stageLoad(catalog, env, lower(table), data, options);
    const commit = async ({ result, publish }: StagedLoad) => {
      if (publish) {
        if (this.#transaction) fail('CONFLICT', 'Stream Load manages its own transaction');
        const next = copyCatalog(this.#catalog);
        if (publish(next)) await this.#publish(next);
      }
      return result;
    };
    // Waiting for the next network chunk must not hold the database queue.
    if (isStream(data)) {
      const base = await this.#schedule(async () => snapshot());
      const staged = await stage(base);
      return this.#schedule(() => commit(staged));
    }
    return this.#schedule(async () => commit(await stage(snapshot())));
  }
  finishLoad(id: number | string, operation: 'commit' | 'abort', database?: string) {
    return this.#schedule(async () => {
      if (this.#transaction) fail('CONFLICT', 'Stream Load manages its own transaction');
      const next = copyCatalog(this.#catalog);
      const answer = finishLoad(next, lower(database ?? this.database), id, operation);
      await this.#publish(next);
      return answer;
    });
  }
  async transaction<T>(fn: (session: Session) => Promise<T> | T): Promise<T> {
    const session = new Session(this.#runtime, this.database, this.#env.user);
    if (this.#closed) fail('CLOSED', 'Session is closed');
    if (this.#transaction) fail('CONFLICT', 'Transaction already active');
    session.#env.variables = new Map(this.#env.variables);
    await session.query('BEGIN');
    try {
      session.#managed = true;
      const value = await fn(session);
      session.#managed = false;
      await session.query('COMMIT');
      return value;
    } finally {
      await session.close();
    }
  }
  async close() {
    this.#closed = true;
    this.#controller.abort();
  }
  [Symbol.asyncDispose]() {
    return this.close();
  }
}

export class PreparedStatement<R = Row> {
  #closed = false;
  constructor(
    private readonly session: Session,
    readonly sql: string,
  ) {}
  async query(parameters: readonly Parameter[] = [], options?: QueryOptions) {
    if (this.#closed) fail('CLOSED', 'Prepared statement is closed');
    return this.session.query<R>(this.sql, parameters, options);
  }
  close() {
    this.#closed = true;
  }
  [Symbol.dispose]() {
    this.close();
  }
}

export class Doris extends Session {
  readonly #runtime: Runtime;
  readonly #servers = new Set<DorisServer>();
  #closing?: Promise<void>;
  private constructor(runtime: Runtime, database: string) {
    super(runtime, database);
    this.#runtime = runtime;
  }
  static async open(pathOrOptions: string | OpenOptions = {}, options: OpenOptions = {}): Promise<Doris> {
    const { path, database } =
      typeof pathOrOptions === 'string' ? { ...options, path: pathOrOptions } : pathOrOptions;
    if (
      path === '' ||
      database === '' ||
      database?.includes('\0') ||
      database?.toLowerCase() === 'information_schema'
    )
      throw new TypeError('Expected a valid path and database name');
    const disk = path && path !== ':memory:' ? await storage(path) : undefined;
    try {
      const initial = lower(database ?? 'test');
      let state = await disk?.read();
      if (!state) {
        state = { databases: new Map([[initial, emptyDB()]]), nextId: 1 };
        await disk?.write(state);
      }
      const selected = database
        ? initial
        : state.databases.has('test')
          ? 'test'
          : (state.databases.keys().next().value ?? '');
      if (selected) dbOf(state, selected);
      return new Doris(new Runtime(state, disk), selected);
    } catch (e) {
      await disk?.close();
      throw e;
    }
  }
  connect(database = this.database, user = 'root') {
    if (this.#runtime.closed) fail('CLOSED', 'Database is closed');
    database = lower(database);
    if (database && database !== 'information_schema') dbOf(this.#runtime.state, database);
    return new Session(this.#runtime, database, user);
  }
  async listen(options: ServerOptions = {}) {
    if (this.#runtime.closed) fail('CLOSED', 'Database is closed');
    const server = await listen(this, options);
    if (this.#runtime.closed) {
      await server.close();
      fail('CLOSED', 'Database is closed');
    }
    this.#servers.add(server);
    return server;
  }
  override close() {
    if (!this.#closing) {
      this.#runtime.closed = true;
      this.#runtime.controller.abort();
      this.#closing = Promise.all([...this.#servers].map((server) => server.close()))
        .then(() => {})
        .finally(async () => {
          this.#servers.clear();
          await this.#runtime.close();
        });
    }
    return this.#closing;
  }
}
