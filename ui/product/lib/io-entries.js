// io-entries.js — pure read/mutate helpers for a component's `inputs` and
// `outputs` entries (the shape of pkg/pipeline/iospec). No DOM, no imports.
//
// The pipeline builder edits the stored entry objects IN PLACE, one field at a
// time, so keys the form has no control for (anything unknown) ride along
// untouched. The patterns and lists below only drive client-side hints
// and select options; the server's validate endpoint stays the authority.

export const TABLE_PATTERN = /^[a-z_][a-z0-9_]{0,127}$/;
export const BUCKET_PATTERN = /^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/;
export const WRITE_MODES = { table: ['replace', 'append', 'replace_partitions', 'upsert'], bucket: ['replace', 'append'] };
export const STRATEGIES = [['equality_delete', 'equality_delete'], ['copy_on_write', 'copy_on_write']];
export const TRANSFORMS = ['identity', 'year', 'month', 'day', 'hour', 'void'];
export const COLUMN_TYPES = ['int', 'long', 'float', 'double', 'boolean', 'string', 'variant', 'date', 'timestamp', 'timestamptz'];
export const READ_MODES = ['all', 'window', 'new'];
export const ON_REWRITE = ['fail', 'rebuild'];
export const LAST_PATTERN = /^[1-9][0-9]{0,4}[dh]$/;
export const PARAM_TRANSFORM_PATTERN = /^(bucket|truncate)\[([1-9]\d*)\]$/;

const TABLE_ONLY = {
  inputs: ['alias', 'read'],
  outputs: ['alias', 'partitionBy', 'clusterBy', 'columns'],
};

export const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
const has = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
const text = (v) => (v == null ? '' : String(v));

export function entryKind(e) {
  return !has(e, 'table') && has(e, 'bucket') ? 'bucket' : 'table';
}

// splitRef splits `<bucket>.<table>` at the first dot. A ref without a dot is
// shown as a table name with no bucket.
export function splitRef(ref) {
  const s = text(ref);
  const i = s.indexOf('.');
  return i < 0 ? { bucket: '', table: s } : { bucket: s.slice(0, i), table: s.slice(i + 1) };
}

export function joinRef(bucket, table) {
  return bucket || table ? `${bucket}.${table}` : '';
}

const listText = (v) => (Array.isArray(v) ? v.map(text).join(', ') : text(v));
const columnList = (value) => value.split(',').map((s) => s.trim()).filter(Boolean);

// entryView is what the form shows for one entry.
export function entryView(e) {
  const kind = entryKind(e);
  const ref = kind === 'bucket' ? { bucket: text(e.bucket), table: '' } : splitRef(e.table);
  return {
    kind,
    bucket: ref.bucket,
    table: ref.table,
    alias: text(e.alias),
    mode: text(isObject(e.write) ? e.write.mode : ''),
    writeKey: listText(isObject(e.write) ? e.write.key : ''),
    strategy: text(isObject(e.write) ? e.write.strategy : ''),
    readMode: text(isObject(e.read) ? e.read.mode : ''),
    readColumn: text(isObject(e.read) ? e.read.column : ''),
    readLast: text(isObject(e.read) ? e.read.last : ''),
    onRewrite: text(isObject(e.read) ? e.read.onRewrite : ''),
    clusterBy: listText(e.clusterBy),
  };
}

// advancedOpen says whether the "Advanced" disclosure of an entry starts open:
// `strategy` of an output or `onRewrite` of an input is not the default, or a
// finding (of placeFindings().row(e)) is about one of them.
export function advancedOpen(e, list, findings) {
  const v = entryView(e);
  const [value, fallback] = list === 'outputs' ? [v.strategy, 'equality_delete'] : [v.onRewrite, 'fail'];
  return (value !== '' && value !== fallback)
    || findings.some((f) => /\.(read\.mode|read\.onRewrite|write\.strategy)$/.test(f.path));
}

// invalidFields lists the keys an entry carries that its kind does not allow.
export function invalidFields(e, list) {
  const bad = entryKind(e) === 'bucket' ? TABLE_ONLY[list] : ['bucket'];
  return bad.filter((k) => has(e, k));
}

export function dropInvalidFields(e, list) {
  for (const k of invalidFields(e, list)) delete e[k];
}

// setRef writes the bucket and table name fields of an entry.
export function setRef(e, bucket, table) {
  if (entryKind(e) === 'bucket') e.bucket = bucket;
  else e.table = joinRef(bucket, table);
}

export function setAlias(e, alias) {
  if (alias) e.alias = alias;
  else delete e.alias;
}

// setKind switches an entry between table and bucket, keeping the key's place
// and dropping the fields the new kind does not allow. The caller tells the
// user which those are (see fieldsLostBy) before calling.
export function setKind(e, list, kind) {
  if (entryKind(e) === kind) return;
  const { bucket } = entryView(e);
  if (kind === 'bucket') {
    dropWrite(e, incompatibleWrite(e, list));
    renameKey(e, 'table', 'bucket', bucket);
  } else renameKey(e, 'bucket', 'table', joinRef(bucket, ''));
  dropInvalidFields(e, list);
}

export function fieldsLostBy(e, list, kind) {
  if (kind !== 'bucket') return [];
  const settings = incompatibleWrite(e, list)
    .map((k) => (k === 'mode' ? `write.mode ${e.write.mode}` : `write.${k}`));
  return [...TABLE_ONLY[list].filter((k) => has(e, k)), ...settings];
}

// incompatibleWrite lists the `write` keys of an output that a bucket entry
// cannot have: a mode of tables only, and the settings of upsert.
function incompatibleWrite(e, list) {
  if (list !== 'outputs' || !isObject(e.write)) return [];
  const { mode } = e.write;
  return [
    ...(mode && !WRITE_MODES.bucket.includes(mode) ? ['mode'] : []),
    ...['key', 'strategy'].filter((k) => has(e.write, k)),
  ];
}

function dropWrite(e, keys) {
  if (!keys.length) return;
  const write = { ...e.write };
  for (const k of keys) delete write[k];
  if (Object.keys(write).length) e.write = write;
  else delete e.write;
}

// renameKey keeps the object identity and key order. defineProperty keeps a
// stored key named "__proto__" an own property.
function renameKey(obj, from, to, value) {
  const entries = Object.entries(obj);
  if (!has(obj, from)) entries.push([from, undefined]);
  for (const k of Object.keys(obj)) delete obj[k];
  for (const [k, v] of entries) {
    if (k === to) continue;
    Object.defineProperty(obj, k === from ? to : k, {
      value: k === from ? value : v, enumerable: true, writable: true, configurable: true,
    });
  }
}

// setWriteMode stores no `write.mode` for the unset state: the backend treats
// an explicit mode differently from the default. `key` and `strategy` belong to
// upsert only, so they go with it.
export function setWriteMode(e, mode) {
  const write = isObject(e.write) ? { ...e.write } : {};
  if (mode !== 'upsert') {
    delete write.key;
    delete write.strategy;
  }
  if (mode) write.mode = mode;
  else delete write.mode;
  if (Object.keys(write).length) e.write = write;
  else if (isObject(e.write)) delete e.write;
}

// setWriteKey stores the comma-separated key columns of an upsert, in order.
export function setWriteKey(e, value) {
  const key = columnList(value);
  const write = isObject(e.write) ? { ...e.write } : {};
  if (key.length) write.key = key;
  else delete write.key;
  e.write = write;
}

// setStrategy stores no `write.strategy` for the default.
export function setStrategy(e, strategy) {
  const write = isObject(e.write) ? { ...e.write } : {};
  if (strategy) write.strategy = strategy;
  else delete write.strategy;
  e.write = write;
}

// setReadMode stores no `read.mode` for the unset state. `column` and `last`
// belong to window only and `onRewrite` to new, so they go with it.
export function setReadMode(e, mode) {
  const read = isObject(e.read) ? { ...e.read } : {};
  if (mode !== 'window') {
    delete read.column;
    delete read.last;
  }
  if (mode !== 'new') delete read.onRewrite;
  if (mode) read.mode = mode;
  else delete read.mode;
  if (Object.keys(read).length) e.read = read;
  else delete e.read;
}

// setReadField writes `read.column` or `read.last` of a window input, or
// `read.onRewrite` of a new one.
export function setReadField(e, key, value) {
  const read = isObject(e.read) ? { ...e.read } : {};
  if (value) read[key] = value;
  else delete read[key];
  e.read = read;
}

// setClusterBy stores the comma-separated column names, in order.
export function setClusterBy(e, value) {
  const columns = columnList(value);
  if (columns.length) e.clusterBy = columns;
  else delete e.clusterBy;
}

// expandAliases copies a parsed YAML value so that no two places in it share an
// object: js-yaml returns the same object for an anchor and its aliases, and
// editing one entry would silently edit the others. (structuredClone would keep
// the sharing.) A self-referencing document has no expansion and throws.
export function expandAliases(v, open = new Set()) {
  if (v === null || typeof v !== 'object' || v instanceof Date || ArrayBuffer.isView(v)) return v;
  if (open.has(v)) throw new Error('an alias refers to its own anchor');
  open.add(v);
  const out = Array.isArray(v)
    ? v.map((x) => expandAliases(x, open))
    : Object.fromEntries(Object.entries(v).map(([k, x]) => [k, expandAliases(x, open)]));
  open.delete(v);
  return out;
}

// ---- partitionBy / columns rows ----

export function addRow(e, key, row) {
  if (!Array.isArray(e[key])) e[key] = [];
  e[key].push(row);
}

export function removeRow(e, key, j) {
  e[key].splice(j, 1);
  if (e[key].length === 0) delete e[key];
}

export function setRowField(row, key, value) {
  if (value) row[key] = value;
  else if (key === 'transform') delete row[key];
  else row[key] = '';
}

// ---- Client-side hints ----

export function entryHints(e) {
  const v = entryView(e);
  const hints = [];
  if (v.bucket && !BUCKET_PATTERN.test(v.bucket)) {
    hints.push('Bucket: 3-63 lowercase letters, digits or hyphens, starting and ending with a letter or digit.');
  }
  for (const [label, value] of [['Table name', v.table], ['Alias', v.alias]]) {
    if (value && !TABLE_PATTERN.test(value)) {
      hints.push(`${label}: lowercase letters, digits or _, not starting with a digit, at most 128.`);
    }
  }
  if (v.readMode === 'window') {
    if (!v.readColumn) hints.push('Window: column is required.');
    if (!LAST_PATTERN.test(v.readLast)) hints.push('Window: last is whole days or hours, 1 to 99999, such as 7d or 36h.');
  }
  return [...hints, ...upsertHints(e), ...clusterHints(e)];
}

// upsertHints mirrors the server's checks of write.key.
function upsertHints(e) {
  if (entryView(e).mode !== 'upsert') return [];
  const key = Array.isArray(e.write.key) ? e.write.key.map(text) : [];
  if (!key.length) return ['upsert: key is required, the columns that identify a row.'];
  const hints = [];
  for (const name of new Set(key.filter((c, i) => key.indexOf(c) !== i))) {
    hints.push(`key: duplicate column ${name}.`);
  }
  for (const name of new Set(key.filter((c) => c.includes('.')))) {
    hints.push(`key: ${name} must be a top-level column, without dots.`);
  }
  const partitions = (Array.isArray(e.partitionBy) ? e.partitionBy : [])
    .filter((f) => f?.column && f.transform !== 'void').map((f) => String(f.column));
  for (const name of new Set(partitions.filter((c) => !key.includes(c)))) {
    hints.push(`key: add the partitionBy column ${name}.`);
  }
  return hints;
}

// clusterHints mirrors the server's clusterBy checks: a column is a top-level
// one, and the server only knows the type of declared columns.
function clusterHints(e) {
  if (!Array.isArray(e.clusterBy)) return [];
  const columns = e.clusterBy.map(text);
  const variant = (Array.isArray(e.columns) ? e.columns : []).filter((c) => c?.type === 'variant').map((c) => c.name);
  const hints = [];
  for (const name of new Set(columns.filter((c, i) => columns.indexOf(c) !== i))) {
    hints.push(`clusterBy: duplicate column ${name}.`);
  }
  for (const name of new Set(columns.filter((c) => c.includes('.')))) {
    hints.push(`clusterBy: ${name} must be a top-level column, without dots.`);
  }
  for (const name of new Set(columns.filter((c) => variant.includes(c)))) {
    hints.push(`clusterBy: cannot cluster by ${name}, it is a variant column.`);
  }
  return hints;
}

export function transformHint(t) {
  const s = text(t);
  if (!s || TRANSFORMS.includes(s)) return '';
  const m = PARAM_TRANSFORM_PATTERN.exec(s);
  return m && Number(m[2]) <= 2147483647 ? '' : 'Use bucket[N] or truncate[W], N and W positive integers.';
}

// ---- Findings → rows ----

const IO_PATH = /^stages\[(\d+)\]\.components\[(\d+)\]\.(inputs|outputs)(?:\[(\d+)\](?:\.(.*))?)?$/;
const SUB_PATH = /^(partitionBy|columns)\[(\d+)\]/;

// placeFindings ties each inputs/outputs finding to the object it is about (a
// partitionBy/columns row, an entry, or the component for a list-level one),
// so it stays with its row when earlier rows are removed.
export function placeFindings(doc, findings) {
  const rows = new WeakMap();
  const lists = new WeakMap();
  for (const f of findings || []) {
    const m = IO_PATH.exec(f.path || '');
    if (!m) continue;
    const [, s, c, list, k, rest] = m;
    const comp = doc?.stages?.[s]?.components?.[c];
    if (!isObject(comp)) continue;
    if (k === undefined) {
      const at = lists.get(comp) || { inputs: [], outputs: [] };
      at[list].push(f);
      lists.set(comp, at);
      continue;
    }
    let target = comp[list]?.[k];
    if (!isObject(target)) continue;
    const sub = SUB_PATH.exec(rest || '');
    if (sub && isObject(target[sub[1]]?.[sub[2]])) target = target[sub[1]][sub[2]];
    rows.set(target, [...(rows.get(target) || []), f]);
  }
  return {
    row: (obj) => (isObject(obj) && rows.get(obj)) || [],
    list: (comp, list) => lists.get(comp)?.[list] || [],
  };
}
