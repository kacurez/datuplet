// newRender starts a page render and returns whether it is stale: another
// render has started since, or the user left the page. The path alone does not
// tell: pages keep their state in module variables, and the user may come back
// to the same path. Check it after every await, before touching the DOM.
let renders = 0;

export function newRender() {
  const render = ++renders;
  const path = window.location.pathname;
  return () => render !== renders || window.location.pathname !== path;
}

// oneAtATime returns a function that calls fn unless its last call has not
// ended yet. A timer that repaints a page with it cannot paint an old answer
// over a newer one, however slow the answers are.
export function oneAtATime(fn) {
  let running = false;
  return async () => {
    if (running) return;
    running = true;
    try {
      await fn();
    } finally {
      running = false;
    }
  };
}
