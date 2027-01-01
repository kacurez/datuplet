// The "Inputs and commits" block of a run page, from GET …/runs/:id/commits.

function readLabel(input, committed) {
  if (input.to_snapshot_id) {
    return input.from_snapshot_id
      ? `increment ${input.from_snapshot_id} → ${input.to_snapshot_id}`
      : `full refresh to ${input.to_snapshot_id}`;
  }
  if (input.mode === 'window') return input.last ? `window, last ${input.last}` : 'window';
  if (input.mode === 'new') return committed ? 'not read' : 'not committed';
  return 'full read';
}

// summarizeRunCommits keeps the components that read or committed something.
// tables is null for one that made no commit.
export function summarizeRunCommits(resp) {
  return ((resp && resp.components) || [])
    .map((c) => ({
      component: c.component,
      inputs: (c.inputs || []).map((i) => ({
        label: i.table || i.bucket || i.name, mode: i.mode, read: readLabel(i, !!c.commit),
      })),
      tables: c.commit
        ? (c.commit.tables || []).map((t) => ({ table: t.table, snapshot: t.snapshot_id || '', rows: t.rows, files: t.files }))
        : null,
    }))
    .filter((c) => c.inputs.length || c.tables);
}
