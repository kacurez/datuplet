// The "Incremental state" block of a pipeline page, from GET …/pipelines/:name/state.
// Read-only: a commit is dropped, and state reset, with the CLI.

// summarizeState keeps the components that have something stored.
export function summarizeState(resp, pipeline) {
  const out = [];
  for (const c of (resp && resp.components) || []) {
    const checkpoints = Object.entries(c.checkpoints || {})
      .map(([input, cp]) => ({ input, table: cp.table, snapshot: String(cp.snapshot_id) }))
      .sort((a, b) => a.input.localeCompare(b.input));
    const u = c.unresolved;
    if (!checkpoints.length && !c.last_commit && !u) continue;
    let warning = null;
    if (u) {
      const command = `datuplet pipeline state ${pipeline} --component ${c.component} --abandon`;
      // A prepared commit of a running run is just a commit in progress.
      if (c.active_run_id) {
        if (u.state === 'blocked') {
          warning = { title: 'Commit blocked', reason: u.reason, note: `Wait for run ${c.active_run_id} or cancel it, then run:`, command };
        }
      } else if (u.state === 'blocked') {
        warning = { title: 'Commit blocked: the component cannot run', reason: u.reason, note: 'To drop it, run:', command };
      } else {
        warning = { title: 'Unresolved commit', reason: '', note: 'The next run carries it out. To drop it instead, run:', command };
      }
    }
    out.push({ component: c.component, checkpoints, commit: c.last_commit || null, committing: !!(u && !warning), warning });
  }
  return out;
}
