// Trigger-run page: POST /api/v1/projects/:pid/pipelines/:name/runs
// with `{}`, or `{"fullRefresh":true}` when the box is ticked (the server
// re-parses the stored YAML to derive token capabilities). On success we
// redirect to the run detail page so the user can watch the status reconcile
// from Pending → Running → Succeeded/Failed. An answer with a `warning`
// stays here, since the run page does not have that text.

import { api, esc } from '/ui/api.js';
import { triggerBody, afterTrigger } from '/ui/lib/trigger.js';

export async function renderPipelineTrigger(ctx) {
  const app = document.getElementById('app');
  const head = document.getElementById('page-head');
  const pid = window.__datupletActiveProjectID;
  if (!pid) {
    if (head) head.innerHTML = '';
    app.innerHTML = `<p>No active project.</p>`;
    return;
  }
  const name = ctx.params[0];

  if (head) {
    head.innerHTML = `
      <h1>Trigger run <code class="inline">${esc(name)}</code></h1>
      <div class="actions"></div>
    `;
  }

  app.innerHTML = `
    <p>This runs the latest saved YAML. The pipeline-api operator will
    create a PipelineRun and a scoped run-token for TableGateway;
    progress appears on the next page.</p>
    <label><input type="checkbox" id="full-refresh" aria-describedby="full-refresh-desc"> <strong>Full refresh</strong></label>
    <p class="hint" id="full-refresh-desc">Reads every <code class="inline">read.mode: new</code> input from the start and starts components without their stored state.
    The run replaces the pipeline's <code class="inline">append</code> outputs. Those tables should have no other writer: its rows
    would be lost.</p>
    <div class="actions">
      <button type="button" id="trigger-btn" class="btn btn--primary">Trigger run</button>
      <a class="btn btn--ghost" href="/ui/pipelines/${encodeURIComponent(name)}">Cancel</a>
    </div>
    <div id="trigger-msg" style="margin-top:var(--s-4);"></div>
  `;

  document.getElementById('trigger-btn').addEventListener('click', async () => {
    const btn = document.getElementById('trigger-btn');
    const msg = document.getElementById('trigger-msg');
    msg.innerHTML = '';
    btn.disabled = true;
    // Stays true once a run has started, so a second click cannot start another.
    let started = false;
    try {
      const out = await api(
        `/api/v1/projects/${encodeURIComponent(pid)}/pipelines/${encodeURIComponent(name)}/runs`,
        { method: 'POST', body: triggerBody(document.getElementById('full-refresh').checked) },
      );
      const next = afterTrigger(out);
      if (next.action === 'open') {
        started = true;
        window.history.replaceState({}, '', `/ui/runs/${encodeURIComponent(next.id)}`);
        if (typeof window.renderRoute === 'function') window.renderRoute();
        return;
      }
      if (next.action === 'stay') {
        started = true;
        msg.innerHTML = `<div class="callout callout--warn">${esc(next.warning)}
          <a href="/ui/runs/${encodeURIComponent(next.id)}">Open run</a></div>`;
        return;
      }
      msg.innerHTML = `<div class="banner success">Triggered.</div>`;
    } catch (err) {
      if (String(err.message) !== 'not authenticated') {
        msg.innerHTML = `<div class="banner error">${esc(err.message)}</div>`;
      }
    } finally {
      if (!started) btn.disabled = false;
    }
  });
}
