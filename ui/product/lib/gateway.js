// gateway.js — the pipeline-level `gateway` settings the builder has controls
// for. Pure: no DOM, no imports. Bounds are those of pkg/pipeline/config.

export const GATEWAY_FIELDS = [
  { key: 'chunkSize', label: 'Chunk size (bytes)', placeholder: 'default: 33554432 (32 MiB)', min: 0 },
  { key: 'targetFileSize', label: 'Target file size (bytes)', placeholder: 'default: 134217728 (128 MiB)', min: 0 },
  { key: 'bufferSize', label: 'Write buffer (bytes)', placeholder: 'default: 64 MiB with clusterBy, else none', min: 1048576, max: 1073741824, advanced: true },
  { key: 'rowGroupSize', label: 'Row group size (rows)', placeholder: 'default: 229376', min: 1024, max: 1048576, advanced: true },
  { key: 'upsertMaxKeys', label: 'Upsert keys per run', placeholder: 'default: the lower of the pending deletes limit and the operator’s limit; at most the latter', min: 1, max: 100000000, advanced: true },
  { key: 'maxPendingDeleteKeys', label: 'Pending deletes per upserted table', placeholder: 'default and most: the operator’s limit', min: 1, max: 100000000, advanced: true },
];

// mergeGateway returns the new `doc.gateway` for the typed values, or undefined
// to drop it (never `{}`). Defaults are not stored: an empty field contributes
// nothing. Keys the form doesn't render are preserved.
export function mergeGateway(current, values) {
  // Null-prototype: a stored key named "__proto__" stays an own property.
  const g = Object.create(null);
  const rendered = GATEWAY_FIELDS.map((f) => f.key);
  for (const k of Object.keys(current || {})) {
    if (!rendered.includes(k)) g[k] = current[k];
  }
  for (const k of rendered) {
    const v = String(values[k] ?? '').trim();
    if (/^\d+$/.test(v)) g[k] = parseInt(v, 10);
  }
  return Object.keys(g).length ? g : undefined;
}
