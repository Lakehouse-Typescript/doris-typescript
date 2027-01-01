#!/usr/bin/env node
import { createRequire } from 'node:module';
import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline/promises';
import { parseArgs } from 'node:util';
import { Doris } from './database.js';
import { lex } from './sql.js';
import { json, type QueryResult } from './types.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'doris-typescript' ? invokedName : 'doris-ts';

const usage = `Usage: ${cliName} [options]

  -e, --execute SQL       Execute a script and print its result sets
  -f, --file PATH         Read a SQL script
  -d, --data DIR          Keep snapshots in a directory (default in memory)
  -D, --database NAME     Select the initial database (default test)
      --json              Print one JSON object per row
      --server            Serve MySQL and HTTP until interrupted
      --host ADDRESS      Listener address (default 127.0.0.1)
      --mysql-port PORT   MySQL port (default 9030, 0 for a free port)
      --http-port PORT    HTTP port (default 8030, 0 for a free port)
  -u, --user NAME         Login name (default root). Set DORIS_PASSWORD for both listeners
  -h, --help              Show this help
      --version           Print the installed version

Example:
  ${cliName} -e "SELECT 1" --json

Use an interactive terminal for the SQL prompt, or pipe a script to standard input.`;
function port(value: string) {
  if (!/^\d+$/.test(value) || Number(value) > 65535) throw new Error('Invalid port ' + value);
  return Number(value);
}
function print(r: QueryResult, asJson = false) {
  const names = r.columns.map((col) => col.name);
  if (!names.length) return;
  if (!asJson) console.log(names.join('\t'));
  for (const row of r.rows)
    console.log(
      asJson
        ? json(row)
        : names
            .map((k) => {
              const v = row[k];
              return v === null ? 'NULL' : typeof v === 'object' ? json(v) : String(v);
            })
            .join('\t'),
    );
}
async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return;
  }
  const { values: v } = parseArgs({
    options: {
      execute: { type: 'string', short: 'e' },
      file: { type: 'string', short: 'f' },
      data: { type: 'string', short: 'd' },
      database: { type: 'string', short: 'D' },
      server: { type: 'boolean' },
      host: { type: 'string' },
      'mysql-port': { type: 'string', default: '9030' },
      'http-port': { type: 'string', default: '8030' },
      user: { type: 'string', short: 'u' },
      json: { type: 'boolean' },
      help: { type: 'boolean', short: 'h' },
    },
  });
  if (v.help) {
    console.log(usage);
    return;
  }
  if (v.execute !== undefined && v.file !== undefined) throw new Error('Choose --execute or --file');
  await using db = await Doris.open({ path: v.data, database: v.database });
  const run = async (sql: string) => {
    for (const answer of await db.run(sql, [], true)) print(answer, v.json);
  };
  if (v.execute !== undefined) await run(v.execute);
  if (v.file !== undefined) await run(await readFile(v.file, 'utf8'));
  if (v.server) {
    const server = await db.listen({
      host: v.host,
      user: v.user,
      password: process.env.DORIS_PASSWORD,
      mysqlPort: port(v['mysql-port']),
      httpPort: port(v['http-port']),
    });
    console.log(
      'MySQL ' +
        server.mysql!.address +
        ':' +
        server.mysql!.port +
        '  HTTP ' +
        server.http!.address +
        ':' +
        server.http!.port,
    );
    await new Promise<void>((resolve) => {
      const stop = () => {
        process.off('SIGINT', stop);
        process.off('SIGTERM', stop);
        resolve();
      };
      process.on('SIGINT', stop);
      process.on('SIGTERM', stop);
    });
  } else if (v.file === undefined && v.execute === undefined) {
    if (!process.stdin.isTTY) {
      const chunks: Buffer[] = [];
      for await (const chunk of process.stdin) chunks.push(chunk);
      await run(Buffer.concat(chunks).toString('utf8'));
      return;
    }
    const reader = createInterface({ input: process.stdin, output: process.stdout });
    let pending = '';
    reader.setPrompt('doris> ');
    reader.prompt();
    for await (const line of reader) {
      if (!pending && /^(?:quit|exit|\\q);?$/i.test(line.trim())) break;
      pending += line + '\n';
      let complete = false;
      try {
        complete = lex(pending).at(-1)?.key === ';';
      } catch {}
      if (complete) {
        try {
          await run(pending);
        } catch (e) {
          console.error((e as Error).message);
        }
        pending = '';
      }
      reader.setPrompt(pending ? '    -> ' : 'doris> ');
      reader.prompt();
    }
    reader.close();
  }
}
main().catch((e) => {
  if (e instanceof Error && 'code' in e && e.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    e.message =
      e.message.split('. To specify a positional argument')[0] + `\nRun ${cliName} --help for usage.`;
  }
  console.error(e.message);
  process.exitCode = 1;
});
