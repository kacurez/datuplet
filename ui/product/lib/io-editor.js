// io-editor.js — the list editor for a component's `inputs` or `outputs`.
// Renders into a host element and edits comp[list] in place through
// io-entries.js. Typing never re-renders (inputs keep focus); adding, removing
// and switching a select that changes the row's layout do.

import { esc } from '/ui/api.js';
import {
  WRITE_MODES, TRANSFORMS, COLUMN_TYPES, isObject, entryKind, entryView, invalidFields,
  dropInvalidFields, setRef, setAlias, setKind, fieldsLostBy, setWriteMode, addRow, removeRow,
  setRowField, entryHints, transformHint, READ_MODES, ON_REWRITE, setReadMode, setReadField, setClusterBy,
  STRATEGIES, setWriteKey, setStrategy, advancedOpen,
} from '/ui/lib/io-entries.js';

const CUSTOM = '__custom';
// Partition rows whose transform is being typed as bucket[N] / truncate[W].
const customRows = new WeakSet();

/**
 * @param {HTMLElement} host   - replaced contents; one per list.
 * @param {object} comp        - the component object in the doc.
 * @param {'inputs'|'outputs'} list
 * @param {object} opts
 * @param {object} opts.findings       - placeFindings() result.
 * @param {Function} [opts.onPick]     - "+ Add input table…" (catalog picker).
 */
export function renderIOEditor(host, comp, list, opts) {
  const entries = Array.isArray(comp[list]) ? comp[list] : [];
  const noun = list === 'inputs' ? 'input' : 'output';
  const rerender = () => renderIOEditor(host, comp, list, opts);

  host.innerHTML = `
    ${findingsHTML(opts.findings.list(comp, list))}
    ${entries.map((e, i) => entryHTML(e, i, list, opts.findings)).join('')}
    <div class="out-actions">
      ${opts.onPick ? '<button type="button" class="btn" data-act="pick">+ Add input table…</button>' : ''}
      <button type="button" class="btn" data-act="add-table">+ Add ${noun} table</button>
      <button type="button" class="btn" data-act="add-bucket">+ Add ${noun} bucket</button>
    </div>`;

  const add = (entry) => {
    if (!Array.isArray(comp[list])) comp[list] = [];
    comp[list].push(entry);
    rerender();
  };

  host.onclick = (ev) => {
    const btn = ev.target.closest('[data-act]');
    if (!btn) return;
    const i = Number(btn.closest('[data-i]')?.dataset.i);
    const e = entries[i];
    const j = Number(btn.dataset.j);
    switch (btn.dataset.act) {
      case 'pick': opts.onPick(); return;
      case 'add-table': add({ table: '' }); return;
      case 'add-bucket': add({ bucket: '' }); return;
      case 'remove':
        comp[list].splice(i, 1);
        if (comp[list].length === 0) delete comp[list];
        break;
      case 'drop-invalid': dropInvalidFields(e, list); break;
      case 'add-partitionBy': addRow(e, 'partitionBy', { column: '' }); break;
      case 'add-columns': addRow(e, 'columns', { name: '', type: 'string' }); break;
      case 'rm-partitionBy': removeRow(e, 'partitionBy', j); break;
      case 'rm-columns': removeRow(e, 'columns', j); break;
      default: return;
    }
    rerender();
  };

  host.oninput = (ev) => {
    const el = ev.target;
    const card = el.closest('[data-i]');
    const f = el.dataset.f;
    if (!card || !f || el.tagName === 'SELECT') return;
    const e = entries[Number(card.dataset.i)];
    const value = el.value.trim();
    if (f === 'bucket' || f === 'table') {
      // From the controls, not the stored ref: a dot typed into the bucket
      // would otherwise move text into the table name.
      const control = (name) => card.querySelector(`[data-f="${name}"]`)?.value.trim() ?? '';
      setRef(e, control('bucket'), control('table'));
    } else if (f === 'alias') {
      setAlias(e, value);
    } else if (f === 'readColumn' || f === 'readLast') {
      setReadField(e, f === 'readColumn' ? 'column' : 'last', value);
    } else if (f === 'clusterBy') {
      setClusterBy(e, value);
    } else if (f === 'writeKey') {
      setWriteKey(e, value);
    } else {
      const row = e[el.dataset.list][Number(el.dataset.j)];
      setRowField(row, f, value);
      if (f === 'transform') el.closest('.io-sub').querySelector('.io-hint').textContent = transformHint(value);
      card.querySelector('.io-hints').textContent = entryHints(e).join(' ');
      return;
    }
    card.querySelector('.io-hints').textContent = entryHints(e).join(' ');
  };

  host.onchange = (ev) => {
    const el = ev.target;
    const card = el.closest('[data-i]');
    const f = el.dataset.f;
    if (!card || !f || el.tagName !== 'SELECT') return;
    const e = entries[Number(card.dataset.i)];
    if (f === 'kind') {
      const lost = fieldsLostBy(e, list, el.value);
      if (lost.length && !confirm(`A bucket entry has no ${lost.join(', ')}. Remove ${lost.length > 1 ? 'them' : 'it'}?`)) {
        el.value = entryKind(e);
        return;
      }
      setKind(e, list, el.value);
    } else if (f === 'mode') {
      setWriteMode(e, el.value);
    } else if (f === 'strategy') {
      setStrategy(e, el.value);
      return;
    } else if (f === 'readMode') {
      setReadMode(e, el.value);
    } else if (f === 'onRewrite') {
      setReadField(e, f, el.value);
      return;
    } else {
      const row = e[el.dataset.list][Number(el.dataset.j)];
      if (f === 'transform' && el.value === CUSTOM) {
        customRows.add(row);
        setRowField(row, f, '');
      } else {
        if (f === 'transform') customRows.delete(row);
        setRowField(row, f, el.value);
      }
    }
    rerender();
  };
}

function findingsHTML(findings) {
  return findings.map((f) => `
    <div class="io-finding${f.severity === 'warning' ? ' io-finding--warning' : ''}">
      <code class="mono">${esc(f.path)}</code> ${esc(f.message)}
    </div>`).join('');
}

// optionsHTML keeps a stored value that is not one of the choices selectable,
// so rendering never changes it.
function optionsHTML(choices, value) {
  const all = choices.some(([v]) => v === value) ? choices : [...choices, [value, `${value} (unsupported)`]];
  return all.map(([v, label]) => `<option value="${esc(v)}"${v === value ? ' selected' : ''}>${esc(label)}</option>`).join('');
}

function textField(label, f, value, extra = '') {
  return `<label class="field">${esc(label)}
    <input class="input input--mono" data-f="${f}" value="${esc(value)}" spellcheck="false" autocapitalize="off" ${extra}>
  </label>`;
}

function entryHTML(e, i, list, findings) {
  const remove = '<button type="button" class="icon-btn io-rm" data-act="remove" title="Remove entry" aria-label="Remove entry">✕</button>';
  if (!isObject(e)) {
    return `<div class="io-card" data-i="${i}">${remove}<p class="hint">This entry is not a table or bucket entry; fix it in YAML mode.</p></div>`;
  }
  const v = entryView(e);
  const table = v.kind === 'table';
  const output = list === 'outputs';
  const invalid = invalidFields(e, list);
  return `
    <div class="io-card" data-i="${i}">
      ${remove}
      <div class="io-fields">
        <label class="field">kind
          <select class="input" data-f="kind">${optionsHTML([['table', 'table'], ['bucket', 'bucket']], v.kind)}</select>
        </label>
        ${textField('bucket', 'bucket', v.bucket)}
        ${table ? textField('table', 'table', v.table) : ''}
        ${table ? textField('alias', 'alias', v.alias, `placeholder="${esc(v.table || 'optional')}"`) : ''}
        ${output ? `<label class="field">write mode
          <select class="input" data-f="mode">${optionsHTML([['', 'default (replace)'], ...WRITE_MODES[v.kind].map((m) => [m, m])], v.mode)}</select>
        </label>` : ''}
        ${output && v.mode === 'upsert' ? upsertHTML(v) : ''}
        ${!output && table ? readHTML(v) : ''}
      </div>
      <div class="hint io-hint io-hints">${esc(entryHints(e).join(' '))}</div>
      ${invalid.length ? `<p class="hint">${esc(invalid.join(', '))} not allowed on a ${v.kind} entry.
        <button type="button" class="btn btn--ghost" data-act="drop-invalid">Remove</button></p>` : ''}
      ${findingsHTML(findings.row(e))}
      ${advancedHTML(e, v, list, findings.row(e))}
      ${output && table ? partitionHTML(e, findings) + clusterHTML(v) + columnsHTML(e, findings) : ''}
    </div>`;
}

function readHTML(v) {
  return `<label class="field">read mode
    <select class="input" data-f="readMode">${optionsHTML([['', 'default (all)'], ...READ_MODES.map((m) => [m, m])], v.readMode)}</select>
  </label>
  ${v.readMode === 'window' ? textField('column', 'readColumn', v.readColumn, 'placeholder="timestamp column"')
    + textField('last', 'readLast', v.readLast, 'placeholder="7d or 12h"') : ''}`;
}

function upsertHTML(v) {
  return textField('key (columns, comma-separated)', 'writeKey', v.writeKey, 'placeholder="order_id"');
}

// advancedHTML holds the settings whose default is right for most users: only a
// `new` input and an `upsert` output have one.
function advancedHTML(e, v, list, findings) {
  const select = (label, f, choices, value) => `<label class="field">${label}
    <select class="input" data-f="${f}">${optionsHTML(choices, value)}</select>
  </label>`;
  let field = '';
  if (list === 'outputs' && v.mode === 'upsert') {
    field = select('strategy', 'strategy', [['', 'default (equality_delete)'], ...STRATEGIES], v.strategy);
  } else if (list === 'inputs' && v.kind === 'table' && v.readMode === 'new') {
    field = select('if the table was rewritten', 'onRewrite', [['', 'default (fail)'], ...ON_REWRITE.map((m) => [m, m])], v.onRewrite);
  }
  if (!field) return '';
  return `
    <details class="sform-group sform-advanced"${advancedOpen(e, list, findings) ? ' open' : ''}>
      <summary>Advanced</summary>
      <div class="sform-group-body">${field}</div>
    </details>`;
}

function clusterHTML(v) {
  return `<div class="io-sublist">${textField('clusterBy (columns in sort order, comma-separated)', 'clusterBy', v.clusterBy, 'placeholder="customer_id, order_ts"')}</div>`;
}

function subListHTML(e, key, title, addLabel, rowHTML, findings) {
  const rows = Array.isArray(e[key]) ? e[key] : [];
  return `
    <div class="io-sublist">
      <div class="io-sub-h">${esc(title)}</div>
      ${rows.map((r, j) => `
        <div class="io-sub" data-sub="${key}">
          ${isObject(r) ? rowHTML(r, `data-list="${key}" data-j="${j}"`) : '<span class="hint">fix in YAML mode</span>'}
          <button type="button" class="icon-btn" data-act="rm-${key}" data-j="${j}" title="Remove" aria-label="Remove">✕</button>
          <div class="hint io-hint">${esc(key === 'partitionBy' && isObject(r) ? transformHint(r.transform) : '')}</div>
          ${findingsHTML(findings.row(r))}
        </div>`).join('')}
      <button type="button" class="btn btn--ghost" data-act="add-${key}">${esc(addLabel)}</button>
    </div>`;
}

function partitionHTML(e, findings) {
  return subListHTML(e, 'partitionBy', 'partitionBy', '+ Add partition field', (r, attrs) => {
    const t = r.transform == null ? '' : String(r.transform);
    const custom = customRows.has(r) || (t !== '' && !TRANSFORMS.includes(t));
    const choices = [['', 'default (identity)'], ...TRANSFORMS.map((x) => [x, x]), [CUSTOM, 'bucket[N] / truncate[W]…']];
    return `
      <input class="input input--mono" data-f="column" ${attrs} value="${esc(r.column ?? '')}" placeholder="column" aria-label="Partition column" spellcheck="false">
      <select class="input" data-f="transform" ${attrs} aria-label="Partition transform">${optionsHTML(choices, custom ? CUSTOM : t)}</select>
      ${custom ? `<input class="input input--mono" data-f="transform" ${attrs} value="${esc(t)}" placeholder="bucket[16]" aria-label="Custom transform" spellcheck="false">` : ''}`;
  }, findings);
}

function columnsHTML(e, findings) {
  return subListHTML(e, 'columns', 'columns (empty: inferred by the component)', '+ Add column', (r, attrs) => `
    <input class="input input--mono" data-f="name" ${attrs} value="${esc(r.name ?? '')}" placeholder="name" aria-label="Column name" spellcheck="false">
    <select class="input" data-f="type" ${attrs} aria-label="Column type">${optionsHTML(COLUMN_TYPES.map((t) => [t, t]), String(r.type ?? ''))}</select>`, findings);
}
