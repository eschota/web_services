/*
 * Autosave, and save-then-reload when the site is updated (owner, 2026-09-28).
 *
 * - Autosave: 2.5 s after the last change to a graph that has a link, a PUT
 *   with its revision (never a new graph).
 * - Live sync (owner, 2026-09-29: "one source of truth"): every tab polls the
 *   stored revision and follows it. A newer graph is pulled in without a
 *   reload; edits this tab has not saved yet are merged on top of it and
 *   saved at once. A refused save (409, changed in another tab or by an
 *   agent) takes the same path, so no tab keeps a conflicting copy.
 * - Update detection: /api/ai/build (backend start time + live editor build)
 *   polled every 15 s, the editor_outdated refusal, or the backend being away.
 *   Then: wait until nobody is typing or dragging (idle 3 s), show
 *   "Site updated — reloading in 5 s (Cancel)", save, wait for the backend,
 *   reload, and put the viewport and the selection back.
 */
(function () {
  'use strict';
  const H = () => window.AINodesHost;
  const KEY_VIEW = 'autoreload.view';
  const backupKey = id => 'autoreload.backup.' + id;
  let baseline = null;
  let lastChange = 0;
  let saving = false;
  let stopped = false;
  let known = null;       // {start, build} the page started with
  let pending = false;    // a reload is wanted
  let lastInput = Date.now();
  let dragging = false;
  let baseDoc = null;     // the stored graph this tab last agreed with (no results)

  const store = {
    get: (k, session) => { try { return (session ? sessionStorage : localStorage).getItem(k); } catch (_) { return null; } },
    set: (k, v, session) => { try { (session ? sessionStorage : localStorage).setItem(k, v); return true; } catch (_) { return false; } },
    del: (k, session) => { try { (session ? sessionStorage : localStorage).removeItem(k); } catch (_) { /* ignore */ } }
  };

  function toast(text) { if (H() && H().toast) H().toast(text); }

  // ---------------------------------------------------------------- autosave
  async function save(reason) {
    const host = H();
    if (!host || !host.graphId() || saving || stopped) return true;
    const signature = host.signature();
    if (signature === baseline) return true;
    if (host.stale()) { setTimeout(() => sync('stale'), 0); return false; }
    saving = true;
    try {
      const {response, data} = await host.save();
      if (response.ok) {
        baseline = host.signature();
        try { baseDoc = JSON.parse(baseline); } catch (_) { baseDoc = null; }
        if (reason === 'autosave' || reason === 'sync') autoRender();
        return true;
      }
      const code = ((data || {}).detail || {}).error_string;
      if (code === 'graph_stale' || response.status === 409) {
        // Changed in another tab or by an agent: pull it, merge this tab's
        // edits into it and save again (live sync) — never a kept copy.
        setTimeout(() => sync('conflict'), 0);
        return false;
      }
      if (response.status === 428) {
        // An editor build older than the revision guard: the reload after a
        // site update brings it up to date; keep the edits meanwhile.
        keepBackup(signature);
        stopped = true;
        toast('This page runs an older editor — it reloads with the site update; your edits are kept.');
      }
      return false;
    } catch (_) {
      return false;   // offline / restarting: try again later
    } finally {
      saving = false;
    }
  }

  function keepBackup(signature) {
    const host = H();
    if (!host || !host.graphId()) return;
    store.set(backupKey(host.graphId()), JSON.stringify({at: Date.now(), graph: signature}));
  }

  // --------------------------------------------------------------- live sync
  const SYNC_PENDING = '\u0000sync';   // a baseline no canvas has: forces the save
  const js = v => JSON.stringify(v === undefined ? null : v);
  const copy = v => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));
  const stable = v => JSON.stringify(v, (k, x) => (x && typeof x === 'object' && !Array.isArray(x))
    ? Object.keys(x).sort().reduce((o, key) => { o[key] = x[key]; return o; }, {}) : x);
  const linkKey = l => [l.from, l.output, l.to, l.input].map(String).join('\u0001');
  function nodesById(doc) {
    const map = new Map();
    ((doc && doc.nodes) || []).forEach(n => map.set(String(n.id), n));
    return map;
  }
  /**
   * Three-way merge in stored ids: what this tab changed since `base` goes on
   * top of `remote`. Per node field and per params key, so two people editing
   * different settings of one node both keep theirs; the same key edited in
   * both places takes this tab's (newer, unsaved) value; a node deleted on the
   * server stays deleted; a node added here is added; links merge as a set
   * (one wire per input socket).
   */
  function merge3(base, local, remote) {
    const out = copy(remote);
    new Set([...Object.keys(local), ...Object.keys(base)]).forEach(key => {
      if (key === 'nodes' || key === 'links' || key === 'results') return;
      if (js(local[key]) !== js(base[key])) {
        if (local[key] === undefined) delete out[key]; else out[key] = copy(local[key]);
      }
    });
    const B = nodesById(base), L = nodesById(local), R = nodesById(out);
    const rename = new Map();
    L.forEach((ln, id) => {
      const bn = B.get(id);
      if (!bn) {                                   // added in this tab
        if (R.has(id) && js(R.get(id)) !== js(ln)) {
          const fresh = id + '_' + Math.random().toString(36).slice(2, 6);
          rename.set(id, fresh);
          R.set(fresh, Object.assign(copy(ln), {id: fresh}));
        } else {
          R.set(id, copy(ln));
        }
        return;
      }
      if (js(ln) === js(bn)) return;              // untouched here
      const rn = R.get(id);
      if (!rn) return;                             // deleted on the server: it stays deleted
      ['kind', 'service', 'entity_type', 'value', 'x', 'y'].forEach(f => {
        if (js(ln[f]) !== js(bn[f])) { if (ln[f] === undefined) delete rn[f]; else rn[f] = copy(ln[f]); }
      });
      const lp = ln.params || {}, bp = bn.params || {};
      rn.params = rn.params || {};
      new Set([...Object.keys(lp), ...Object.keys(bp)]).forEach(k => {
        if (js(lp[k]) !== js(bp[k])) { if (lp[k] === undefined) delete rn.params[k]; else rn.params[k] = copy(lp[k]); }
      });
    });
    B.forEach((bn, id) => { if (!L.has(id)) R.delete(id); });   // deleted in this tab
    out.nodes = [...R.values()];
    const alive = new Set(R.keys());
    const moved = id => rename.get(String(id)) || String(id);
    const links = new Map((out.links || []).map(l => [linkKey(l), l]));
    const baseLinks = new Set((base.links || []).map(linkKey));
    const localLinks = new Map((local.links || []).map(l => [linkKey(l), l]));
    localLinks.forEach((l, key) => {
      if (baseLinks.has(key)) return;
      const wire = Object.assign({}, l, {from: moved(l.from), to: moved(l.to)});
      [...links.values()].forEach(o => {
        if (String(o.to) === String(wire.to) && o.input === wire.input) links.delete(linkKey(o));
      });
      links.set(linkKey(wire), wire);
    });
    baseLinks.forEach(key => { if (!localLinks.has(key)) links.delete(key); });
    out.links = [...links.values()].filter(l => alive.has(String(l.from)) && alive.has(String(l.to)));
    return out;
  }

  let syncing = null;
  let forceSync = false;
  function sync(reason, opts) {
    if (opts && opts.force) forceSync = true;
    if (syncing) return syncing;
    syncing = runSync(reason).catch(() => false).finally(() => { syncing = null; forceSync = false; });
    return syncing;
  }
  async function runSync(reason) {
    const host = H();
    if (!host || !host.graphId() || !host.adoptRemote) return false;
    // Not under a running render, a drag, the caret or an open dialog; a save
    // or a run waiting on the sync forces it.
    for (let i = 0; !forceSync && ((host.running && host.running()) || !idle(1200)); i++) {
      if (i > 3600) return false;
      await new Promise(r => setTimeout(r, 1000));
    }
    const id = String(host.graphId());
    let doc = null;
    try {
      const response = await fetch('/api/ai/graphs/' + encodeURIComponent(id), {cache: 'no-store'});
      if (!response.ok) return false;
      doc = await response.json();
    } catch (_) { return false; }
    if (!doc || !doc.success_bool || doc.template_bool || String(host.graphId()) !== id) return false;
    const remoteAll = doc.graph_object || {};
    const remote = Object.assign({}, remoteAll);
    delete remote.results;
    const localSig = host.signature();
    const dirty = baseline !== null && baseline !== SYNC_PENDING ? localSig !== baseline : true;
    let merged = remote;
    if (dirty && baseDoc) {
      try { merged = merge3(baseDoc, JSON.parse(localSig), remote); } catch (_) { merged = remote; }
    }
    const mine = stable(JSON.parse(localSig));
    const changedHere = dirty && stable(merged) !== stable(remote);
    const results = Object.assign({}, (host.full() || {}).results || {}, remoteAll.results || {});
    if (stable(merged) !== mine) host.adoptRemote(Object.assign({}, merged, {results}), doc.revision_int);
    else if (host.adoptRevision) host.adoptRevision(doc.revision_int);
    if (!changedHere) {
      baseline = host.signature();
      try { baseDoc = JSON.parse(baseline); } catch (_) { baseDoc = null; }
      // Pulled changes are shown, not auto-rendered here: the tab that made
      // them decides (the node says "changed — render to update").
      try { lastRendered = nodesDoc(); } catch (_) { /* next tick */ }
      if (stable(merged) !== mine) toast('Updated: this graph was changed elsewhere.');
      return true;
    }
    baseDoc = remote;
    baseline = SYNC_PENDING;
    const saved = await save('sync');
    if (saved) toast('This graph was changed elsewhere — your edits were merged and saved.');
    return saved;
  }

  async function pollRevision() {
    const host = H();
    if (!host || !host.graphId() || !host.revision || host.revision() == null || syncing || saving) return;
    try {
      const response = await fetch('/api/ai/graphs/' + encodeURIComponent(host.graphId()) + '/revision', {cache: 'no-store'});
      if (!response.ok) return;
      const data = await response.json();
      const mine = host.revision();
      if (data && data.revision_int != null && mine != null && Number(data.revision_int) > Number(mine)) sync('remote');
    } catch (_) { /* offline or restarting: the next tick */ }
  }
  (function pollLoop() {
    setTimeout(async () => { try { await pollRevision(); } finally { pollLoop(); } }, document.hidden ? 15000 : 4000);
  })();
  document.addEventListener('visibilitychange', () => { if (!document.hidden) pollRevision(); });

  setInterval(() => {
    const host = H();
    if (!host || !host.graphId() || stopped) return;
    let signature;
    try { signature = host.signature(); } catch (_) { return; }
    if (baseline === null) {
      baseline = signature;
      try { baseDoc = JSON.parse(signature); } catch (_) { baseDoc = null; }
      // The auto-render reference is taken at the same moment: an autosave
      // that beats the toggle's own 3 s timer used to find no reference,
      // baseline itself and render nothing (2026-09-29).
      if (!lastRendered) { try { lastRendered = nodesDoc(); } catch (_) { /* next tick */ } }
      return;
    }
    if (signature !== baseline) {
      if (!lastChange) lastChange = Date.now();
      // 2.5 s after the last real edit (2026-09-29; was 10 s), once typing
      // and dragging have stopped for 1.5 s.
      if (Date.now() - lastChange >= 2500 && idle(1500)) { lastChange = 0; save('autosave'); }
    } else {
      lastChange = 0;
    }
  }, 1000);

  // ------------------------------------------------------- rendering glow
  // Owner 2026-09-30: a node the farm is rendering a job of pulses along its
  // bottom edge, so it is plain where the next result comes from.
  let glowing = new Set();
  async function paintRendering() {
    const host = H();
    if (!host || document.hidden || !host.graphId || !host.graphId() || !host.elementFor) return;
    let farm = null;
    try {
      const response = await fetch('/renderfin/api-render/graph/' + encodeURIComponent(host.graphId()), {cache: 'no-store'});
      farm = response.ok ? await response.json() : null;
    } catch (_) { return; }
    if (!farm) return;
    const now = new Set();
    (farm.tasks_array || []).forEach(task => {
      const state = String(task.status_string || task.status || '').toLowerCase();
      if (state !== 'rendering' && state !== 'running' && state !== 'processing') return;
      const el = host.elementFor(String(task.node_id_string || ''));
      if (el) now.add(el);
    });
    glowing.forEach(el => { if (!now.has(el)) el.classList.remove('node-rendering'); });
    now.forEach(el => el.classList.add('node-rendering'));
    glowing = now;
  }
  setInterval(paintRendering, 4000);

  // ------------------------------------------------------------- auto-render
  // Owner, 2026-09-28: ON by default, per graph. After the autosave tick the
  // changed nodes (and what depends on them) are rendered: the save already
  // makes the server cancel their stale queued jobs; with "interrupt running"
  // their running jobs are cancelled too. Results never count as changes.
  const AUTO_KEY = id => 'autorender.' + id;
  const INT_KEY = id => 'autorender.interrupt.' + id;
  let lastRendered = null;   // per-node document at the last auto-render
  let askedBig = false;
  function autoOn() { const host = H(); const v = host && host.graphId() ? store.get(AUTO_KEY(host.graphId())) : null; return v !== '0'; }
  function interruptOn() { const host = H(); const v = host && host.graphId() ? store.get(INT_KEY(host.graphId())) : null; return v !== '0'; }
  function nodesDoc() {
    const host = H();
    // Normalised render identity per node (host.nodeKeys, same rule as the
    // server): what a run writes back (seed, auto size) is not a change, so
    // auto-render never re-renders — or interrupts — a node nobody edited.
    if (host.nodeKeys) return host.nodeKeys();
    const graph = JSON.parse(host.signature());
    const map = {};
    (graph.nodes || []).forEach(n => { map[n.id] = JSON.stringify({p: n.params, v: n.value, s: n.service}); });
    return {map, links: graph.links || [], nodes: graph.nodes || []};
  }
  async function autoRender() {
    const host = H();
    if (!host || !host.autoRender || !autoOn()) return;
    const now = nodesDoc();
    if (!lastRendered) { lastRendered = now; return; }
    const changed = Object.keys(now.map).filter(id => now.map[id] !== lastRendered.map[id]);
    if (!changed.length) return;
    completePaused = false;   // an edit is a request to render again
    // A failed node upstream of a change runs again too: a failure is never
    // sticky, or the changed node would only ever report "input did not
    // arrive: failed" (owner, 2026-09-29).
    const priorResults = (host.full() || {}).results || {};
    const upstream = new Set(changed);
    let more = true;
    while (more) {
      more = false;
      now.links.forEach(l => { if (upstream.has(String(l.to)) && !upstream.has(String(l.from))) { upstream.add(String(l.from)); more = true; } });
    }
    upstream.forEach(id => {
      if (priorResults[id] && priorResults[id].status === 'failed' && !changed.includes(id)) changed.push(id);
    });
    // What runs: the changed nodes and everything downstream of them.
    const affected = new Set(changed);
    let grew = true;
    while (grew) {
      grew = false;
      now.links.forEach(l => { if (affected.has(String(l.from)) && !affected.has(String(l.to))) { affected.add(String(l.to)); grew = true; } });
    }
    const byId = new Map(now.nodes.map(n => [String(n.id), n]));
    const jobs = [...affected].reduce((sum, id) => {
      const n = byId.get(id);
      if (!n || n.kind !== 'service' || (n.params || {})._disabled) return sum;
      const xn = (n.params || {})._x9;
      return sum + (xn === true ? 9 : Number(xn) > 1 ? Math.min(9, Math.round(Number(xn))) : 1);
    }, 0);
    if (!jobs) { lastRendered = now; return; }
    if (jobs > 30 && !askedBig) {
      askedBig = true;
      if (!window.confirm('Auto-render would queue ' + jobs + ' jobs for these changes. Render them now?')) { lastRendered = now; return; }
    }
    // Owner 2026-09-29: a change restarts the render from that node at once,
    // and every job still queued for it or for anything depending on it is
    // dropped (a job already on a card finishes; its result is not used).
    // The new run starts even while another is going: a node that did not
    // change takes over its job still on the farm instead of queueing a twin.
    try {
      const drop = host.inflight ? host.inflight([...affected]) : [];
      if (drop.length) host.cancelTasks(drop, 'replaced by newer settings');
    } catch (_) { /* best effort */ }
    // The changed nodes and what depends on them run, and so does anything
    // else unfinished (owner, 2026-09-29: a graph always completes); a node
    // that did not change and is done is continued, one still on the farm is
    // taken over. Only what auto-complete holds stays as it is - and a node
    // just changed is never held. Inputs are never skipped.
    const skip = heldIds(host.full(), now.map, new Set(changed));
    lastRendered = now;
    toast('Auto-render: ' + jobs + ' job' + (jobs === 1 ? '' : 's') + ' queued');
    try { await host.autoRender(skip); } catch (_) { /* the run reports itself */ }
    // What the run itself wrote (a fixed random seed) is not a new change.
    setTimeout(() => { try { lastRendered = nodesDoc(); } catch (_) { /* ignore */ } }, 1500);
  }
  // ---------------------------------------------------------- auto-complete
  // Owner 2026-09-29: "if a graph exists it must always be rendered". With
  // Auto on, a step or shot that failed, went stale or never rendered is
  // rendered again - a Continue run, so finished work is reused - up to 5
  // times per node and settings, 20 s -> 10 min apart. Left as it is until
  // the node is changed or Render is pressed: a person's stop (Cancel, farm
  // reset, "cancel this graph's queue") and inputs or settings the farm
  // refused. One tab per graph does it (a lock in localStorage), and a node
  // the farm still holds a job for - from any tab or device - is waited for.
  const COMPLETE_PAUSES = [20000, 60000, 180000, 360000, 600000];
  const HELD = /cancelled by the composition|farm reset|queue was cleared|no picture or clip|not a link|empty input|unsupported|too (long|large|many)|at most \d+ per node|HTTP 4(00|01|03|13|22)\b|validation|content policy|loops back|bypassed/i;
  const completeTries = new Map();   // stored id -> {key, count, next, error, told}
  // Cancel, a farm reset or "Cancel this graph's queue" pause auto-complete
  // until the next edit or Render.
  let completePaused = false;
  window.addEventListener('ai:stopped', () => { completePaused = true; });
  window.addEventListener('ai:render-pressed', () => { completePaused = false; completeTries.clear(); });
  const TAB = Math.random().toString(36).slice(2, 10);
  const LOCK = id => 'autocomplete.lock.' + id;
  let completing = false;
  function holdsLock(gid) {
    const now = Date.now();
    let lock = null;
    try { lock = JSON.parse(store.get(LOCK(gid)) || 'null'); } catch (_) { lock = null; }
    if (lock && lock.tab !== TAB && now - lock.t < 30000) return false;
    store.set(LOCK(gid), JSON.stringify({tab: TAB, t: now}));
    return true;
  }
  /** '' when the node's result is complete, otherwise why it is not. */
  function unfinished(record) {
    if (!record) return 'never rendered';
    if (['failed', 'stale', 'error', 'cancelled'].includes(record.status)) return record.error || record.status;
    if (Array.isArray(record.items) && record.items.length) {
      const bad = record.items.find(item => ['failed', 'stale', 'queued', 'running'].includes(item.status));
      if (bad) return bad.error || ('a shot is ' + bad.status);
      const starved = record.items.find(item => item.status === 'skipped' && /^no input/.test(item.error || ''));
      if (starved) return starved.error;
    }
    if (Array.isArray(record.x9) && record.x9.some(cell => cell.status === 'error')) return 'an X9 cell failed';
    if (record.status === 'running') return 'was running when the page closed';
    return '';
  }
  function closeDownstream(set, links) {
    let grew = true;
    while (grew) {
      grew = false;
      (links || []).forEach(link => {
        if (set.has(String(link.from)) && !set.has(String(link.to))) { set.add(String(link.to)); grew = true; }
      });
    }
    return set;
  }
  /**
   * Stored ids that must not run now: nodes held by their error (a person's
   * stop, input or settings refused) or out of tries for their settings, and
   * everything that hangs off them. `release` = ids a person just changed.
   */
  function heldIds(doc, keys, release) {
    const results = (doc && doc.results) || {};
    const held = new Set();
    ((doc && doc.nodes) || []).forEach(node => {
      const id = String(node.id);
      if (node.kind !== 'service' || (release && release.has(id))) return;
      const why = unfinished(results[id]);
      if (!why) return;
      const entry = completeTries.get(id);
      if (HELD.test(why) || (entry && entry.key === (keys[id] || '') && entry.count >= COMPLETE_PAUSES.length)) held.add(id);
    });
    return [...closeDownstream(held, doc && doc.links)];
  }
  function tellGaveUp(node, entry) {
    const label = (node.params || {})._label || node.service || ('node ' + node.id);
    const text = label + ': still not rendered after ' + COMPLETE_PAUSES.length + ' tries — ' +
      String(entry.error || '').slice(0, 160) + '. Change the node or press Render to try again.';
    if (window.AINotify && window.AINotify.push) {
      try { window.AINotify.push({kind: 'error', title: 'Auto-complete stopped', text}, 'autocomplete:' + node.id + ':' + entry.key.length); return; }
      catch (_) { /* fall through */ }
    }
    toast(text);
  }
  async function autoComplete() {
    const host = H();
    if (completing || stopped || !host || !host.graphId() || !host.autoRender || !host.full || !autoOn()) return;
    if (completePaused || host.running() || (host.isolated && host.isolated())) return;
    const gid = host.graphId();
    if (!holdsLock(gid)) return;
    let doc;
    try { doc = host.full(); } catch (_) { return; }
    const nodes = (doc.nodes || []).filter(n => n.kind === 'service' && !(n.params || {})._disabled);
    if (!nodes.length) return;
    const results = doc.results || {};
    const keys = nodesDoc().map;
    // What the farm holds for this graph (any tab or device); unknown = wait.
    let farm = null;
    try {
      const response = await fetch('/renderfin/api-render/graph/' + encodeURIComponent(gid), {cache: 'no-store'});
      farm = response.ok ? await response.json() : null;
    } catch (_) { farm = null; }
    if (!farm || H() !== host || host.running()) return;
    const busy = new Set((farm.tasks_array || []).map(task => String(task.node_id_string || '')));
    // Video tools (scene split, extract frames, concat) run on the site itself, not on
    // the farm, so the farm list above never names them. A long scene split started by
    // another tab or before a reload is still working: wait for it (2026-10-01, c9c5 gave
    // up on twelve nodes while its scene split was still cutting a 3800-frame clip).
    for (const node of nodes) {
      const record = results[String(node.id)];
      const task = record && String(record.task_id || '');
      if (!record || record.status !== 'running' || !/^vt_[a-f0-9]{24}$/.test(task)) continue;
      try {
        const response = await fetch('/api/ai/video-tools/status/' + encodeURIComponent(task), {cache: 'no-store'});
        const data = response.ok ? await response.json() : null;
        if (data && ['queued', 'processing'].includes(data.status_string)) busy.add(String(node.id));
      } catch (_) { busy.add(String(node.id)); }
    }
    if (H() !== host || host.running()) return;
    const now = Date.now();
    const due = [];
    const stay = new Set(heldIds(doc, keys));
    nodes.forEach(node => {
      const id = String(node.id);
      const why = unfinished(results[id]);
      if (!why) { completeTries.delete(id); return; }
      if (busy.has(id) || (host.inflight && host.inflight([id]).length)) { stay.add(id); return; }
      if (HELD.test(why)) { stay.add(id); return; }
      let entry = completeTries.get(id);
      if (!entry || entry.key !== keys[id]) {
        entry = {key: keys[id] || '', count: 0, next: 0, error: '', told: false};
        completeTries.set(id, entry);
      }
      entry.error = why;
      if (entry.count >= COMPLETE_PAUSES.length) {
        stay.add(id);
        if (!entry.told) { entry.told = true; tellGaveUp(node, entry); }
        return;
      }
      if (now < entry.next) { stay.add(id); return; }
      due.push(id);
    });
    if (!due.length) return;
    // What hangs off a node that waits or is held waits with it.
    closeDownstream(stay, doc.links);
    const run = due.filter(id => !stay.has(id));
    if (!run.length) return;
    // Only the first unfinished node of a chain spends a try: what hangs off it is
    // rendered with it, but it is not its own fault that it is not done, so it never
    // runs out of tries or reports on its own (it was twelve notes for one scene split).
    const pending = new Set(run);
    const riders = closeDownstream(new Set(), []);
    (doc.links || []).forEach(link => { if (pending.has(String(link.from))) riders.add(String(link.to)); });
    closeDownstream(riders, doc.links);
    // A server restart forgets the jobs it held; that is not the node's fault either
    // (up to three times per node and settings).
    const WIPED = /no longer knows this job|server restarted|queue wiped/i;
    let most = 0;
    run.forEach(id => {
      const entry = completeTries.get(id);
      if (riders.has(id)) { entry.next = 0; return; }
      if (WIPED.test(entry.error || '') && (entry.free || 0) < 3) {
        entry.free = (entry.free || 0) + 1;
        entry.next = now + COMPLETE_PAUSES[0];
        return;
      }
      entry.next = now + COMPLETE_PAUSES[entry.count];
      entry.count += 1;
      most = Math.max(most, entry.count);
    });
    completing = true;
    try {
      toast('Auto-complete: rendering ' + run.length + ' unfinished step' + (run.length === 1 ? '' : 's') +
            ' again (try ' + Math.max(1, most) + ' of ' + COMPLETE_PAUSES.length + ')');
      // What is rendered again is rendered through: a result downstream built
      // on the old output is not kept (finished shots with the same input are).
      if (host.invalidate) host.invalidate(run);
      await host.autoRender([...stay]);
    } catch (_) { /* the run reports itself */ }
    finally {
      completing = false;
      setTimeout(() => { try { lastRendered = nodesDoc(); } catch (_) { /* ignore */ } }, 1500);
    }
  }
  setInterval(() => { autoComplete().catch(() => {}); }, 15000);

  function mountToggle() {
    const host = H();
    const run = document.getElementById('continue');
    if (!host || !host.graphId() || !run || document.getElementById('autorender-toggle')) { if (!document.getElementById('autorender-toggle')) setTimeout(mountToggle, 1000); return; }
    const box = document.createElement('span');
    box.id = 'autorender-toggle';
    box.style.cssText = 'display:inline-flex;gap:6px;align-items:center;margin-left:8px;font:600 12px system-ui';
    box.innerHTML = '<button type="button" data-a="auto"></button><label style="display:inline-flex;gap:4px;align-items:center;opacity:.8;cursor:pointer">' +
      '<input type="checkbox" data-a="int">interrupt running</label>';
    const button = box.querySelector('[data-a="auto"]');
    const check = box.querySelector('[data-a="int"]');
    const paint = () => {
      button.textContent = autoOn() ? 'Auto ● on' : 'Auto ○ off';
      button.style.cssText = 'padding:6px 10px;border-radius:9px;border:1px solid ' + (autoOn() ? '#22c55e' : 'rgba(255,255,255,.2)') +
        ';background:' + (autoOn() ? 'rgba(34,197,94,.15)' : 'transparent') + ';color:inherit;cursor:pointer';
      button.title = 'Auto-render: changed nodes render about 10 s after your last edit (click to turn ' + (autoOn() ? 'off' : 'on') + ')';
      check.checked = interruptOn();
      check.parentElement.style.display = autoOn() ? '' : 'none';
    };
    button.addEventListener('click', () => { store.set(AUTO_KEY(host.graphId()), autoOn() ? '0' : '1'); lastRendered = null; paint(); });
    check.addEventListener('change', () => { store.set(INT_KEY(host.graphId()), check.checked ? '1' : '0'); paint(); });
    run.insertAdjacentElement('afterend', box);
    paint();
    // The graph as opened is the starting point: opening a graph renders nothing.
    setTimeout(() => { try { lastRendered = nodesDoc(); } catch (_) { /* ignore */ } }, 3000);
  }
  setTimeout(mountToggle, 1500);
  window.AIAutoRender = {on: autoOn, run: autoRender, complete: autoComplete};

  // ---------------------------------------------------------------- idleness
  ['keydown', 'pointerdown', 'wheel'].forEach(type => document.addEventListener(type, () => { lastInput = Date.now(); }, true));
  document.addEventListener('pointerdown', () => { dragging = true; }, true);
  document.addEventListener('pointerup', () => { dragging = false; lastInput = Date.now(); }, true);
  function typing() {
    const el = document.activeElement;
    return !!(el && (/^(INPUT|TEXTAREA|SELECT)$/.test(el.tagName) || el.isContentEditable));
  }
  function idle(ms) { return !dragging && !typing() && Date.now() - lastInput >= ms && !document.querySelector('dialog[open]'); }

  // --------------------------------------------------------- update detection
  async function probe() {
    try {
      const r = await fetch('/api/ai/build', {cache: 'no-store'});
      if (!r.ok) return null;
      return await r.json();
    } catch (_) { return null; }
  }

  // Every script / stylesheet version the live /nodes page links: any static
  // release changes it, even one that leaves ai-nodes.js alone.
  async function pageFingerprint() {
    try {
      const r = await fetch('/nodes', {cache: 'no-store'});
      if (!r.ok) return null;
      return ((await r.text()).match(/\?v=[0-9a-zA-Z_.-]+/g) || []).join('|');
    } catch (_) { return null; }
  }
  let ownFingerprint = null;   // the page as served when this tab started watching

  async function watch() {
    const now = await probe();
    if (now && now.started_at_float) {
      if (!known) known = {start: now.started_at_float, build: now.build_string};
      else if (now.started_at_float !== known.start || now.build_string !== known.build) { requestReload(); return; }
      const page = await pageFingerprint();
      if (page && ownFingerprint === null) ownFingerprint = page;
      else if (page && page !== ownFingerprint) requestReload();
    }
  }
  setInterval(watch, 20000);
  setTimeout(watch, 2000);
  // The editor was refused as outdated (ai-nodes.js shows its banner too).
  new MutationObserver(() => { if (document.getElementById('editor-outdated')) requestReload(); })
    .observe(document.body || document.documentElement, {childList: true});

  // An update never cuts a render (owner, 2026-09-29: every static release
  // reloaded the tabs and list runs came back "interrupted"). A list's shots
  // keep rendering after the run request itself settles, so a node that says
  // it is running counts too.
  // A node stuck as running cannot hold an update back for more than 45 min.
  let reloadAsked = 0;
  const rendering = () => Date.now() - reloadAsked < 45 * 60000 &&
    !!((H() && H().running && H().running()) || document.querySelector('#canvas .nstate.running'));

  function requestReload() {
    if (pending) return;
    pending = true;
    reloadAsked = Date.now();
    const waitIdle = () => {
      if (!idle(3000) || rendering()) { setTimeout(waitIdle, 1500); return; }
      countdown(5);
    };
    waitIdle();
  }

  function countdown(seconds) {
    const old = document.getElementById('autoreload-toast');
    if (old) old.remove();
    const bar = document.createElement('div');
    bar.id = 'autoreload-toast';
    bar.setAttribute('role', 'status');
    bar.style.cssText = 'position:fixed;z-index:10002;left:50%;bottom:24px;transform:translateX(-50%);display:flex;gap:12px;align-items:center;' +
      'padding:10px 12px 10px 16px;border-radius:12px;background:#1e1b4b;border:1px solid #818cf8;color:#fff;font:600 14px system-ui;box-shadow:0 8px 30px rgba(0,0,0,.5)';
    bar.innerHTML = '<span></span><button type="button" style="padding:6px 14px;border:1px solid #a5b4fc;border-radius:8px;background:transparent;color:#fff;cursor:pointer">Cancel</button>';
    document.body.appendChild(bar);
    let left = seconds, cancelled = false;
    const label = bar.querySelector('span');
    bar.querySelector('button').addEventListener('click', () => {
      cancelled = true; bar.remove(); pending = false;
      known = null;   // re-arm on the next detection
    });
    const tick = async () => {
      if (cancelled) return;
      if (rendering()) { label.textContent = 'Site updated — reloads when this render finishes'; setTimeout(tick, 2000); return; }
      if (!idle(0) && typing()) { label.textContent = 'Site updated — waiting until you finish typing…'; setTimeout(tick, 1000); return; }
      if (left > 0) { label.textContent = 'Site updated — reloading in ' + left + ' s'; left -= 1; setTimeout(tick, 1000); return; }
      label.textContent = 'Saving your graph…';
      await save('reload');
      label.textContent = 'Waiting for the site…';
      for (let i = 0; i < 120 && !cancelled; i++) {
        const ok = await probe();
        if (ok && ok.started_at_float) break;
        await new Promise(r => setTimeout(r, 1000));
      }
      if (cancelled) return;
      rememberView();
      location.reload();
    };
    tick();
  }

  // ------------------------------------------------ viewport across the reload
  function rememberView() {
    const host = H();
    if (!host) return;
    store.set(KEY_VIEW, JSON.stringify({graph: host.graphId(), view: host.viewport(), selection: host.selection(),
                                        at: Date.now()}), true);
  }
  function restoreView() {
    const raw = store.get(KEY_VIEW, true);
    if (!raw) return;
    store.del(KEY_VIEW, true);
    let saved;
    try { saved = JSON.parse(raw); } catch (_) { return; }
    if (!saved || Date.now() - saved.at > 120000) return;
    const apply = tries => {
      const host = H();
      if (!host || String(host.graphId()) !== String(saved.graph)) { if (tries < 40) setTimeout(() => apply(tries + 1), 250); return; }
      // After the page's own fit-to-window has run.
      setTimeout(() => {
        host.setViewport(saved.view);
        if (saved.selection && saved.selection.length) host.select(saved.selection);
        toast('Reloaded after a site update — your graph was saved.');
      }, 1800);
    };
    apply(0);
  }
  function offerBackup() {
    const host = H();
    if (!host || !host.graphId()) { setTimeout(offerBackup, 1000); return; }
    const raw = store.get(backupKey(host.graphId()));
    if (!raw) return;
    const saved = JSON.parse(raw);
    const bar = document.createElement('div');
    bar.style.cssText = 'position:fixed;z-index:10002;left:50%;bottom:24px;transform:translateX(-50%);display:flex;gap:10px;align-items:center;' +
      'padding:10px 12px 10px 16px;border-radius:12px;background:#1e1b4b;border:1px solid #818cf8;color:#fff;font:600 13px system-ui;box-shadow:0 8px 30px rgba(0,0,0,.5)';
    bar.innerHTML = '<span></span><button type="button" data-a="restore">Open as a copy</button><button type="button" data-a="discard">Discard</button>';
    bar.querySelector('span').textContent = 'An older copy of this graph from this browser (' + new Date(saved.at).toLocaleTimeString() +
      ') is kept. This graph now follows the saved version automatically.';
    bar.querySelectorAll('button').forEach(b => { b.style.cssText = 'padding:6px 12px;border:1px solid #a5b4fc;border-radius:8px;background:transparent;color:#fff;cursor:pointer'; });
    bar.addEventListener('click', event => {
      const action = event.target.dataset && event.target.dataset.a;
      if (action === 'restore') {
        // Never over the stored graph (that reverted other people's edits,
        // 2026-09-29): the kept copy becomes a separate graph in a new tab.
        try {
          const graph = JSON.parse(saved.graph);
          graph.name = (graph.name || 'Graph') + ' · kept copy ' + new Date(saved.at).toLocaleString();
          graph.instance_id = 'kept-' + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
          fetch('/api/ai/graphs', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(graph)})
            .then(r => r.json())
            .then(d => {
              if (d && d.graph_id_string) { window.open('/nodes?g=' + encodeURIComponent(d.graph_id_string), '_blank'); toast('Your kept copy opened as a separate graph.'); }
              else toast('The kept copy could not be saved.');
            })
            .catch(() => toast('The kept copy could not be saved.'));
        } catch (_) { toast('The kept copy could not be read.'); }
      }
      if (action === 'restore' || action === 'discard') { store.del(backupKey(host.graphId())); bar.remove(); }
    });
    document.body.appendChild(bar);
  }
  window.AIAutoReload = {
    backup: () => { const host = H(); const raw = host && store.get(backupKey(host.graphId())); return raw ? JSON.parse(raw).graph : null; },
    discardBackup: () => { const host = H(); if (host) store.del(backupKey(host.graphId())); },
    saveNow: () => save('manual'),
    simulateUpdate: () => requestReload(),
    // Live sync: pull the stored graph, merge this tab's unsaved edits, save.
    // Resolves true when the tab is in step with the server again.
    sync: (reason, opts) => sync(reason || 'manual', opts),
    merge3
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', () => { restoreView(); setTimeout(offerBackup, 3000); });
  else { restoreView(); setTimeout(offerBackup, 3000); }
})();
// release marker 1790607101
