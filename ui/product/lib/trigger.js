// trigger.js — the logic of the trigger-run page. No DOM, no imports.

/**
 * @param {boolean} fullRefresh
 * @returns {string} JSON body of POST …/pipelines/:name/runs
 */
export function triggerBody(fullRefresh) {
  return JSON.stringify(fullRefresh ? { fullRefresh: true } : {});
}

/**
 * What the page does with the answer of that POST.
 * @param {{id?:string, warning?:string}|null|undefined} out
 * @returns {{action:'open', id:string}|{action:'stay', id:string, warning:string}|{action:'done'}}
 */
export function afterTrigger(out) {
  if (!out || !out.id) return { action: 'done' };
  if (out.warning) return { action: 'stay', id: out.id, warning: out.warning };
  return { action: 'open', id: out.id };
}
