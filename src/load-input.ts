import { gunzipSync, inflateSync } from 'node:zlib';
import { batchRows, isList, vectorValues, type ArrowType } from 'datafusion-typescript/arrow';
import { IpcFileReader, IpcStreamReader, MemorySource, openParquet } from 'datafusion-typescript/files';
import { pathValue } from './functions.js';
import { unique } from './schema.js';
import { fail, lower } from './sql.js';
import { normalize, type InputRow } from './write.js';
import type { LoadInput, LoadOptions, LoadResult } from './load.js';

type WriteRow = (row: InputRow) => void;

export function isStream(data: LoadInput): data is AsyncIterable<Uint8Array> {
  return typeof data === 'object' && Symbol.asyncIterator in data;
}

async function* counted(data: AsyncIterable<Uint8Array>, r: LoadResult) {
  for await (const chunk of data) {
    if (!(chunk instanceof Uint8Array)) fail('DATA', 'Expected Arrow IPC byte chunks');
    r.LoadBytes += chunk.byteLength;
    yield chunk;
  }
}

// Validate before decoding. A struct can have ambiguous names even when every row is null.
function checkArrowFields(type: ArrowType, path: string): void {
  if (type.kind === 'Struct') {
    unique(
      type.fields.map((field) => lower(field.name)),
      'Arrow field in ' + path,
    );
    for (const field of type.fields) checkArrowFields(field.type, path + '.' + field.name);
  } else if (isList(type)) checkArrowFields(type.item.type, path);
  else if (type.kind === 'Map') checkArrowFields(type.entries.type, path);
  else if (type.kind === 'Dictionary') checkArrowFields(type.value, path);
  else if (type.kind === 'RunEndEncoded') checkArrowFields(type.values.type, path);
  else if (type.kind === 'Union') {
    for (const [, field] of type.fields) checkArrowFields(field.type, path + '.' + field.name);
  }
}

// Read only the requested fields. The writer owns the resulting rows, so the
// decoded columns can be released before advancing to the next record batch.
async function readArrow(
  data: Uint8Array | AsyncIterable<Uint8Array>,
  names: string[],
  o: LoadOptions,
  r: LoadResult,
  write: WriteRow,
  add: (value: unknown) => void,
) {
  let stream: ReturnType<typeof counted> | undefined;
  const options = { dates: 'string', integers: 'bigint' } as const;
  try {
    let reader: IpcFileReader | IpcStreamReader;
    if (
      data instanceof Uint8Array &&
      Buffer.from(data.buffer, data.byteOffset, Math.min(6, data.byteLength)).toString() === 'ARROW1'
    ) {
      if (o.format === 'arrowstream') fail('DATA', 'Expected an Arrow IPC stream, received a file');
      reader = await IpcFileReader.open(new MemorySource(data));
    } else if (data instanceof Uint8Array) {
      reader = await IpcStreamReader.open([data]);
    } else {
      stream = counted(data, r);
      reader = await IpcStreamReader.open(stream);
    }
    const fields = reader.schema.names().map(lower);
    unique(fields, 'Arrow column');
    const wanted = new Set(names);
    const projection = fields.flatMap((field, i) => (o.jsonPaths || wanted.has(field) ? [i] : []));
    if (!projection.length) fail('DATA', 'Arrow schema has no matching input columns');
    for (const i of projection) checkArrowFields(reader.schema.fields[i].type, fields[i]);
    const keys = projection.map((i) => fields[i]);
    for await (const batch of reader.batches({ projection })) {
      o.signal?.throwIfAborted();
      if (o.jsonPaths) {
        for (const row of batchRows(batch, options)) add(row);
        continue;
      }
      const values = batch.columns.map((column, i) => vectorValues(column, options, keys[i]));
      for (let i = 0; i < batch.numRows; i++) {
        const row: InputRow = Object.create(null);
        for (let j = 0; j < keys.length; j++) row[keys[j]] = values[j][i];
        r.NumberTotalRows++;
        write(row);
      }
    }
  } finally {
    await stream?.return(undefined);
  }
}

const decode = (s: string) =>
  s.replace(/\\(?:x([\da-f]{2})|([trn]))/gi, (_m, hex, k) =>
    hex ? String.fromCharCode(parseInt(hex, 16)) : k === 't' ? '\t' : k === 'r' ? '\r' : '\n',
  );

function* csv(text: string, o: LoadOptions): Generator<(string | null)[]> {
  const separator = decode(o.columnSeparator ?? '\t'),
    line = decode(o.lineDelimiter ?? '\n');
  const enclose = o.enclose ?? (o.trimDoubleQuotes ? '"' : ''),
    escape = o.escape ?? '';
  if (!separator || !line || separator === line || enclose.length > 1 || escape.length > 1)
    fail('DATA', 'Invalid CSV delimiters');
  let fields: (string | null)[] = [],
    value = '',
    inside = false,
    quoted = false;
  const push = () => {
    fields.push(!quoted && value === '\\N' ? null : value);
    value = '';
    quoted = false;
  };
  for (let i = 0; i < text.length;) {
    if (inside) {
      const c = text[i++];
      if (c === enclose) {
        if (text[i] === enclose) {
          value += enclose;
          i++;
        } else inside = false;
      } else if (c === escape && i < text.length) value += text[i++];
      else value += c;
    } else if (!quoted && value === '' && text[i] === enclose) {
      inside = quoted = true;
      i++;
    } else if (text.startsWith(line, i)) {
      if (line === '\n' && value.endsWith('\r')) value = value.slice(0, -1);
      if (fields.length || value || quoted) {
        push();
        yield fields;
        fields = [];
      }
      i += line.length;
    } else if (text.startsWith(separator, i)) {
      push();
      i += separator.length;
    } else value += text[i++];
  }
  if (inside) fail('DATA', 'Unclosed CSV field');
  if (fields.length || value || quoted) {
    push();
    yield fields;
  }
}

function parse(text: string, asString = false): unknown {
  return JSON.parse(text, (_k, v, context?: { source?: string }) => {
    if (typeof v === 'number' && (asString || (Number.isInteger(v) && !Number.isSafeInteger(v))))
      return context?.source ?? String(v);
    return v;
  });
}
export async function readRows(
  data: LoadInput,
  names: string[],
  o: LoadOptions,
  r: LoadResult,
  write: WriteRow,
) {
  function add(value: unknown) {
    r.NumberTotalRows++;
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      r.NumberFilteredRows++;
      return;
    }
    const row = normalize(value as InputRow);
    const pairs = o.jsonPaths
      ? names.map((k, i) => [k, pathValue(value, o.jsonPaths![i])])
      : names.filter((k) => Object.hasOwn(row, k)).map((k) => [k, row[k]]);
    if (!pairs.some(([, v]) => v !== undefined)) {
      r.NumberFilteredRows++;
      return;
    }
    write(Object.fromEntries(pairs.filter(([, v]) => v !== undefined)));
  }
  const arrow = o.format === 'arrow' || o.format === 'arrowstream';
  if (isStream(data)) {
    if (!arrow || (o.compression && o.compression !== 'plain'))
      fail('UNSUPPORTED', 'Use Arrow IPC streams with internal compression for async byte chunks');
    return readArrow(data, names, o, r, write, add);
  }
  if (arrow && !(data instanceof Uint8Array)) fail('DATA', 'Expected Arrow IPC bytes');
  if (typeof data !== 'string' && !(data instanceof Uint8Array)) {
    for (const row of data) add(row);
    return;
  }
  let bytes: Uint8Array = typeof data === 'string' ? Buffer.from(data) : data;
  const opts = { maxOutputLength: 256 * 1024 * 1024 };
  if (o.compression === 'gzip' || o.compression === 'gz') bytes = gunzipSync(bytes, opts);
  else if (o.compression === 'deflate') bytes = inflateSync(bytes, opts);
  else if (o.compression && o.compression !== 'plain') fail('UNSUPPORTED', 'Unknown compression');
  if (arrow) return readArrow(bytes, names, o, r, write, add);
  if (o.format === 'parquet') {
    const file = await openParquet(new MemorySource(bytes));
    try {
      for await (const batch of file.read())
        for (const row of batchRows(batch, { dates: 'string', integers: 'bigint' })) add(row);
    } finally {
      await file.close();
    }
    return;
  }
  const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  if (o.format === 'json') {
    const lines = o.readJsonByLine ?? !o.stripOuterArray;
    for (const chunk of lines ? text.split(decode(o.lineDelimiter ?? '\n')) : [text]) {
      if (!chunk.trim()) continue;
      let value: unknown;
      try {
        value = parse(chunk, o.numAsString);
      } catch {
        r.NumberTotalRows++;
        r.NumberFilteredRows++;
        continue;
      }
      if (o.jsonRoot) value = pathValue(value, o.jsonRoot);
      if (o.stripOuterArray) {
        if (!Array.isArray(value)) fail('DATA', 'Expected an outer JSON array');
        for (const row of value) add(row);
      } else add(value);
    }
  } else {
    if (o.format && !['csv', 'csv_with_names', 'csv_with_names_and_types'].includes(o.format))
      fail('UNSUPPORTED', 'Unknown load format ' + o.format);
    let skip =
      o.format === 'csv_with_names' ? 1 : o.format === 'csv_with_names_and_types' ? 2 : (o.skipLines ?? 0);
    if (!Number.isSafeInteger(skip) || skip < 0) fail('DATA', 'Invalid skip_lines');
    for (const fields of csv(text, o)) {
      if (skip-- > 0) continue;
      r.NumberTotalRows++;
      if (fields.length !== names.length) r.NumberFilteredRows++;
      else write(Object.fromEntries(names.map((k, i) => [k, fields[i]])));
    }
  }
}
