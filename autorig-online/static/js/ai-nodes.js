/**
 * The node editor behind /nodes.
 *
 * Everything the editor knows about a service comes from `/api/ai/services`:
 * its inputs, its outputs and the parameters it accepts. Nothing about vision
 * or video is written down here, so a service added to the catalogue appears
 * in the palette with working controls without this file changing.
 *
 * Running a composition is done here in the browser, by calling the same
 * public endpoints a person would. That keeps the graph honest — it can never
 * ask for more than the services already offer — and it means a long render is
 * watched the same way the single-service pages watch one.
 */
(function () {
  'use strict';

  const KIND_INPUT = 'input';
  const KIND_SERVICE = 'service';
  const ROW_HEIGHT = 26;      // one port row; the port dots are spaced to match
  const HEADER_HEIGHT = 46;

  let editor = null;
  let nodeDisplay = null;
  let nodeGroups = null;
  let nodePlacement = null;
  let nodePipelines = null;
  let graphAgent = null;
  let graphBridge = null;
  let graphInstanceId = '';
  // Graph-wide render quality (ai-render-quality.js): scales every width and
  // height at submit time; node params keep the base size.
  // New documents start as drafts (every size / 4); a saved graph keeps its own.
  const NEW_GRAPH_QUALITY = 'preview';
  let renderQuality = NEW_GRAPH_QUALITY;
  let renderQualityToolbar = null;
  let renderQualityBadges = null;
  let comparisonAnchorId = '';
  let nodeCompare = null;
  let catalogue = null;
  let models = [];
  // Drawflow addresses ports by index, the catalogue by field name. This holds
  // the translation for every node on the canvas.
  const nodeMeta = new Map();

  /** Drawflow reports node ids as numbers in some callbacks and strings in
   *  others, so every read and write of the map goes through these two. */
  function meta(id) { return nodeMeta.get(String(id)); }
  function setMeta(id, value) { nodeMeta.set(String(id), value); }

  // What this run has produced so far, keyed by node id. Kept on the server
  // alongside the graph so a deep link shows the run and not only the wiring:
  // somebody handed the link while a clip renders should see it arrive.
  const runState = new Map();
  // Incremental runner state. A task is identified by the node, the exact
  // resolved request and the canvas incarnation that launched it. This lets a
  // second Render click append changed/new work without duplicating anything
  // already active.
  const activeExecutions = new Map();
  const completedExecutions = new Map();
  const continuableResults = new Map();
  const restoredExecutions = new Map();
  const desiredSignatures = new Map();
  const nodeRunVersions = new Map();
  const latestPlannedRequests = new Map();
  const runRequests = new Set();
  let nextRunRequestId = 0;
  let canvasEpoch = 1;
  // Which Render press a submit belongs to (owner, 2026-09-28): one value per
  // tab per Render, sent as X-Submit-Session. The farm stands down a node's
  // older queued job when the same node is rendered again from another press.
  const TAB_SESSION = (window.crypto && crypto.randomUUID) ? crypto.randomUUID().slice(0, 8)
    : 't' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  let runSession = TAB_SESSION + ':0';
  const pendingImageUploads = new Map();
  const pendingModelSelections = new Map();
  let graphId = null;
  // The store's revision this tab opened; a save based on an older one is
  // refused (409 graph_stale) instead of overwriting somebody's newer graph.
  let graphRevision = null;
  let graphStale = false;
  // Branch isolation: the node isolated and every node's bypass state before.
  let isolation = null;
  // Nodes this page could not draw (a service it does not know yet) are kept
  // verbatim, with their wires and results, and written back on every save.
  let unplacedNodes = [];
  let unplacedLinks = [];
  let unplacedResults = {};
  let safeSavedResults = null;
  let loadMapping = new Map();
  const LEGACY_MEDIA_INPUTS = ['image', 'video'];
  let resultsTimer = null;
  // Set by Cancel. It only stops work that has not been handed to the farm
  // yet: a job already on a card is left to finish, because killing it wastes
  // the GPU minutes it has already spent and the result is wanted anyway.

  function stableJson(value) {
    if (Array.isArray(value)) return '[' + value.map(stableJson).join(',') + ']';
    if (value && typeof value === 'object') {
      return '{' + Object.keys(value).sort().map(key =>
        JSON.stringify(key) + ':' + stableJson(value[key])).join(',') + '}';
    }
    return JSON.stringify(value);
  }

  function executionKey(epoch, id, signature) {
    return epoch + ':' + String(id) + ':' + signature;
  }

  /**
   * Seed 0 means "pick one for me". It is picked once and written into the
   * node, so the result is cached and a later Render (for example after
   * wiring its output somewhere) does not roll a new picture (2026-09-27).
   */
  /**
   * The random seed a node's ALIVE job (queued or rendering) was given, so a
   * Render pressed again — or auto-render — does not roll a new one and
   * replace a job that is still wanted (owner, 2026-09-29: every re-render
   * cancelled the previous job "by the composition" for no change at all).
   */
  function aliveSeed(nodeId) {
    const id = String(nodeId);
    for (const execution of activeExecutions.values()) {
      if (execution.id === id && execution.seed > 0) return execution.seed;
    }
    const x9 = x9Active.get(id);
    if (x9 && x9.baseSeed > 0) return x9.baseSeed;
    return 0;
  }

  function fixRandomSeed(node, params) {
    if (!params || !('seed' in params) || ![undefined, null, '', 0, '0'].includes(params.seed)) return;
    const field = nodeElement(node.id) && nodeElement(node.id).querySelector('[data-param="seed"]');
    if (!field) return;
    const top = Math.min(Number(field.max) || 2147483647, 2147483647);
    const seed = aliveSeed(node.id) || (1 + Math.floor(Math.random() * (top - 1)));
    params.seed = seed;
    if (node.params) node.params.seed = seed;
    field.dataset.silentUpdate = 'yes';
    field.value = String(seed);
    field.dispatchEvent(new Event('input', {bubbles: true}));
    field.dispatchEvent(new Event('change', {bubbles: true}));
    delete field.dataset.silentUpdate;
  }

  function reusableCompleted(service, body) {
    if (['vision', 'text', 'video_frame', 'video_storyboard'].includes(service) ||
        service.startsWith('control_')) return true;
    if (!/image|video|animation|render/.test(service)) return true;
    return ![undefined, null, '', 0, '0'].includes(body.seed);
  }

  function executionIsCurrent(execution) {
    return execution.epoch === canvasEpoch &&
      meta(execution.id) && nodeElement(execution.id) &&
      desiredSignatures.get(String(execution.id)) === execution.signature &&
      nodeRunVersions.get(String(execution.id)) === execution.version;
  }

  function finishTaskTracker(task, ok, execution, progress) {
    if (!task) return;
    const current = executionIsCurrent(execution);
    task.finish(ok);
    if (current || !progress) return;
    progress.classList.remove('done', 'failed', 'queued', 'running');
    const record = runState.get(String(execution.id));
    if (record?.status === 'done') progress.classList.add('done');
    else if (record?.status === 'failed') progress.classList.add('failed');
    else {
      const wanted = desiredSignatures.get(String(execution.id));
      if (wanted && activeExecutions.has(executionKey(canvasEpoch, execution.id, wanted))) {
        progress.classList.add('running');
      }
    }
  }

  function forgetNodes(ids) {
    let anchorCleared = false;
    (ids || []).map(String).forEach(id => {
      activeExecutions.forEach((execution, key) => {
        if (String(execution.id) === id) activeExecutions.delete(key);
      });
      nodeMeta.delete(id);
      if (comparisonAnchorId === id) { comparisonAnchorId = ''; anchorCleared = true; }
      runState.delete(id);
      continuableResults.delete(id);
      const restored = restoredExecutions.get(id);
      if (restored) restored.invalidated = true;
      restoredExecutions.delete(id);
      pendingImageUploads.delete(id);
      desiredSignatures.delete(id);
      completedExecutions.delete(id);
      latestPlannedRequests.delete(id);
      nodeRunVersions.set(id, (nodeRunVersions.get(id) || 0) + 1);
    });
    if (anchorCleared && nodeCompare) requestAnimationFrame(() => nodeCompare.refresh());
    pushResults();
    refreshRunningControls();
  }

  /**
   * Did the page write this value, or did the person?
   *
   * Follow-input-size rewrites width and height whenever a graph is loaded or
   * rewired, and it announces those writes with the same events a typed value
   * fires. The canvas answers such an event by invalidating the node and
   * everything downstream of it, so merely opening a saved composition threw
   * away every finished picture in it and stopped following a run that was
   * still in flight. A control marked by its own code is still read and
   * redrawn; it is simply not treated as an edit.
   */
  function programmaticParamEvent(event) {
    const target = event && event.target;
    return !!(target && target.dataset && target.dataset.silentUpdate === 'yes');
  }

  function invalidateNodeAndDownstream(startId) {
    if (!editor) return;
    const graph = graphFromCanvas();
    const affected = new Set([String(startId)]);
    let changed = true;
    while (changed) {
      changed = false;
      graph.links.forEach(link => {
        if (affected.has(String(link.from)) && !affected.has(String(link.to))) {
          affected.add(String(link.to));
          changed = true;
        }
      });
    }
    affected.forEach(id => {
      desiredSignatures.delete(id);
      latestPlannedRequests.delete(id);
      nodeRunVersions.set(id, (nodeRunVersions.get(id) || 0) + 1);
      const prior = runState.get(id);
      if (prior && ['done', 'stale'].includes(prior.status) && prior.value) {
        runState.set(id, {...prior, status:'stale'});
      } else if (prior?.history?.length) {
        const last = prior.history[0];
        runState.set(id, {...last, status:'stale', task_id:'', history:prior.history.slice(1)});
      } else runState.delete(id);
      continuableResults.delete(id);
      const restored = restoredExecutions.get(id);
      if (restored) restored.invalidated = true;
      restoredExecutions.delete(id);
      const element = nodeElement(id);
      if (element && meta(id)?.kind === KIND_SERVICE) {
        const state = element.querySelector('.nstate');
        if (state) {
          state.textContent = 'changed — render to update';
          state.className = 'nstate';
        }
      }
    });
    pushResults();
  }

  function resetCanvasExecutionState() {
    canvasEpoch += 1;
    restoredExecutions.forEach(execution => { execution.invalidated = true; });
    restoredExecutions.clear();
    continuableResults.clear();
    desiredSignatures.clear();
    completedExecutions.clear();
    nodeRunVersions.clear();
    latestPlannedRequests.clear();
  }

  function recordResult(id, record) {
    if (record && !record.params_used && pendingParams.has(String(id)) && !Array.isArray(record.items)) {
      record.params_used = pendingParams.get(String(id));
    }
    if (record && record.status === 'done' && record.params_used) pendingParams.delete(String(id));
    if (record && record.status === 'done' && looksLikeVideo(record.value)) scheduleAutoFrames();
    if (nodeCompare) record = nodeCompare.enhanceRecord(record, runState.get(String(id)));
    runState.set(String(id), record);
    if (nodeCompare) requestAnimationFrame(() => nodeCompare.refresh(String(id)));
    if (record.status === 'done' && record.value) {
      continuableResults.set(String(id), {type:record.type, value:record.value,
        task_id:record.task_id || '', outputs:record.outputs || null, items:record.items || null});
      // A finished step is new information about size: a ControlNet map that
      // has just landed is what the image below it must now be drawn at.
      if (nodeGroups && nodeGroups.refreshSizes) nodeGroups.refreshSizes();
    } else if (record.status === 'failed') {
      continuableResults.delete(String(id));
    }
    pushResults();
  }

  /** Written a beat after the change so a burst of finishes is one request. */
  /** Drawflow id -> the id the stored graph knows the node by. */
  function storedIdMap() {
    const map = new Map();
    const used = new Set();
    nodeMeta.forEach((item, id) => {
      if (item && item.storedId && !used.has(item.storedId)) { map.set(String(id), item.storedId); used.add(item.storedId); }
    });
    unplacedNodes.forEach(item => used.add(String(item.id)));
    nodeMeta.forEach((item, id) => {
      if (map.has(String(id))) return;
      let candidate = String(id);
      while (used.has(candidate)) candidate = 'n' + candidate;
      map.set(String(id), candidate);
      used.add(candidate);
      if (item) item.storedId = candidate;
    });
    return map;
  }

  /** The canvas graph with stored ids (nodes, links, results, anchors). */
  function toStoredIds(graph) {
    const map = storedIdMap();
    const to = id => map.get(String(id)) || String(id);
    const out = Object.assign({}, graph);
    out.nodes = (graph.nodes || []).map(node => Object.assign({}, node, {id: to(node.id)}));
    out.links = (graph.links || []).map(link => Object.assign({}, link, {from: to(link.from), to: to(link.to)}));
    out.results = {};
    Object.keys(graph.results || {}).forEach(key => { out.results[to(key)] = graph.results[key]; });
    if (graph.comparison_anchor_id) out.comparison_anchor_id = to(graph.comparison_anchor_id);
    if (graph.isolation) {
      const prior = {};
      Object.keys(graph.isolation.prior || {}).forEach(key => { prior[to(key)] = graph.isolation.prior[key]; });
      out.isolation = {target: to(graph.isolation.target), prior};
    }
    return out;
  }

  function pushResults() {
    if (!graphId || safeSavedResults) return;
    clearTimeout(resultsTimer);
    resultsTimer = setTimeout(() => {
      if (safeSavedResults) return;  // safe mode never overwrites saved results
      const body = {};
      const map = storedIdMap();
      runState.forEach((value, key) => { body[map.get(String(key)) || key] = value; });
      fetch('/api/ai/graphs/' + encodeURIComponent(graphId) + '/results', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
      }).catch(() => {});
    }, 800);
  }

  /* ------------------------------------------------------------- catalogue */

  async function loadCatalogue() {
    if (catalogue) return catalogue;
    const [services, modelList] = await Promise.all([
      fetch('/api/ai/services').then(r => r.json()),
      fetch('/api/ai/models').then(r => r.json()).catch(() => ({}))
    ]);
    catalogue = services;
    models = modelList.models_array || modelList.models || [];
    return catalogue;
  }

  function serviceById(id) {
    return (catalogue.services_array || []).find(s => s.id === id);
  }

  function typeIcon(type) {
    const entry = (catalogue.entity_types_array || []).find(t => t.id === type);
    return entry ? entry.icon : '•';
  }

  /* ------------------------------------------------------------- node HTML */

  function paramControl(param) {
    const name = escapeAttr(param.name);
    const help = param.help ? ` title="${escapeAttr(param.help)}"` : '';
    let control;
    if (param.type === 'select') {
      const options = param.source === 'ai_models'
        ? models.map(m => ({ value: m.id, title: m.title + (m.uncensored ? ' · uncensored' : '') }))
        : (param.options || []);
      control = `<select data-param="${name}"${help}>` + options.map(option =>
        `<option value="${escapeAttr(option.value)}"${String(option.value) === String(param.default) ? ' selected' : ''}${option.disabled ? ' disabled' : ''}>${escapeHtml(option.title)}</option>`
      ).join('') + '</select>';
    } else if (param.type === 'range') {
      // Zero on these sliders means "leave the workflow's own value", so it is
      // shown as `auto` rather than as a number that looks like a setting.
      control = `<input type="range" data-param="${name}" min="${param.min}" max="${param.max}" `
              + `step="${param.step}" value="${param.default}"${help}>`
              + `<output data-for="${name}">${rangeLabel(param.default)}</output>`;
    } else if (param.type === 'number' && !['seed', 'width', 'height'].includes(param.name)
               && param.min != null && param.max != null && Number(param.max) - Number(param.min) <= 100000) {
      // Bounded numbers (frames, CFG, token budget) are sliders like the rest.
      control = `<input type="range" data-param="${name}" min="${param.min}" max="${param.max}" `
              + `step="${param.step || 1}" value="${param.default}"${help}>`
              + `<output data-for="${name}">${rangeLabel(param.default)}</output>`;
    } else if (param.type === 'number') {
      control = `<input type="number" data-param="${name}" min="${param.min}" max="${param.max}" `
              + `step="${param.step || 1}" value="${param.default}"${help}>`
              + (param.name === 'seed'
                ? `<button type="button" class="nseed-rand" data-seed-for="${name}" title="Random seed">🎲</button>` : '');
    } else if (param.type === 'model') {
      // Filled in after the node exists: the picker needs a live element to
      // mount into, which the HTML string cannot give it.
      control = `<span class="mpick-slot" data-model-param="${name}" `
              + `data-model-source="${escapeAttr(param.source || 'loras')}"></span>`
              + `<input type="hidden" data-param="${name}" value="">`;
    } else if (param.type === 'lora_stack') {
      // Civitai/A1111 tags, applied in order. The same tags also work inside
      // the prompt; the server parses both the same way.
      control = `<input type="text" data-param="${name}" value="${escapeAttr(param.default || '')}" `
              + `placeholder="&lt;lora:name:0.8&gt;" spellcheck="false" autocomplete="off"${help}>`
              + `<select class="lstack-add" title="Add a LoRA to the stack"><option value="">+</option></select>`;
    } else if (param.type === 'textarea') {
      control = `<textarea data-param="${name}" rows="3"${help}>${escapeHtml(param.default || '')}</textarea>`;
    } else {
      control = `<input type="text" data-param="${name}" value="${escapeAttr(param.default || '')}"${help}>`;
    }
    const wide = param.type === 'textarea' ? ' nparam-wide' : '';
    return `<label class="nparam${wide}"><span>${escapeHtml(param.title)}</span>${control}</label>`;
  }

  function rangeLabel(value) {
    return Number(value) === 0 ? 'auto' : String(value);
  }

  function updateSamplingReadout(control) {
    if (!control) return;
    const element = control.closest('.drawflow-node');
    const readout = element && element.querySelector('[data-for="' + CSS.escape(control.dataset.param || '') + '"]');
    if (!readout) return;
    if (control.dataset.policyFixedLabel) readout.textContent = control.dataset.policyFixedLabel;
    else if (Number(control.value) === 0 && control.dataset.policyAutoLabel) readout.textContent = control.dataset.policyAutoLabel;
    else readout.textContent = rangeLabel(control.value);
  }

  function samplingNote(control, text) {
    if (!control) return;
    const row = control.closest('.nparam');
    if (!row) return;
    let note = row.querySelector('.sampling-policy-note');
    if (!text) { if (note) note.remove(); return; }
    if (!note) {
      note = document.createElement('small');
      note.className = 'sampling-policy-note';
      note.style.cssText = 'display:block;flex:1 0 100%;color:#8ab4ff;font-size:10px;text-align:right';
      row.appendChild(note);
    }
    note.textContent = text;
  }

  function unlockPolicyControl(control, emptyValue) {
    if (!control) return;
    if (control.dataset.policyGenerated !== undefined &&
        String(control.value) === control.dataset.policyGenerated) control.value = emptyValue;
    control.disabled = false;
    delete control.dataset.policyGenerated;
    delete control.dataset.policyFixedLabel;
    delete control.dataset.policyAutoLabel;
    samplingNote(control, '');
  }

  function applySamplingPolicy(id, policy) {
    const element = nodeElement(id);
    if (!element) return [];
    policy = policy || {};
    const steps = element.querySelector('[data-param="steps"]');
    const cfg = element.querySelector('[data-param="cfg"]');
    const scheduler = element.querySelector('[data-param="scheduler"]');
    const descriptions = [];

    unlockPolicyControl(steps, '0');
    unlockPolicyControl(cfg, '0');
    unlockPolicyControl(scheduler, '');
    if (steps) {
      if (!steps.dataset.originalMin) steps.dataset.originalMin = steps.min;
      if (!steps.dataset.originalMax) steps.dataset.originalMax = steps.max;
      // Zero remains the Auto sentinel even when explicit manual steps start at 1.
      steps.min = '0';
      steps.max = policy.steps_max != null ? String(policy.steps_max) : steps.dataset.originalMax;
      const autoSteps = Number(policy.auto_steps);
      if (autoSteps > 0) steps.dataset.policyAutoLabel = 'Auto (' + autoSteps + ')';
      const fixedSteps = Number(policy.fixed_steps);
      if (fixedSteps > 0) {
        steps.value = String(fixedSteps); steps.disabled = true;
        steps.dataset.policyGenerated = String(fixedSteps);
        steps.dataset.policyFixedLabel = 'Fixed (' + fixedSteps + ')';
        samplingNote(steps, 'Workflow requires exactly ' + fixedSteps + ' steps');
        descriptions.push('steps fixed ' + fixedSteps);
      } else if (autoSteps > 0) {
        samplingNote(steps, 'Auto uses ' + autoSteps + ' steps; manual values stay explicit');
        descriptions.push('steps Auto ' + autoSteps);
      }
      updateSamplingReadout(steps);
    }
    if (cfg && policy.cfg_mode === 'fixed') {
      const value = Number.isFinite(Number(policy.cfg_value)) ? Number(policy.cfg_value) : 1;
      cfg.value = String(value); cfg.disabled = true; cfg.dataset.policyGenerated = String(value);
      samplingNote(cfg, 'Fixed CFG ' + value + (value === 1 ? ' · no extra guidance' : ''));
      descriptions.push('CFG fixed ' + value);
    }
    if (scheduler && policy.scheduler_mode === 'native') {
      scheduler.value = ''; scheduler.disabled = true; scheduler.dataset.policyGenerated = '';
      const label = policy.scheduler_label || 'Native scheduler';
      samplingNote(scheduler, label); descriptions.push(label);
    }
    element._samplingPolicy = policy;
    return descriptions;
  }

  function refreshModeOptions(id, checkpointEntry) {
    const mode = nodeElement(id)?.querySelector('[data-param="mode"]');
    if (!mode) return;
    const family = String(checkpointEntry?.family || '').toLowerCase();
    // The typed modes run their own Z-Image graphs (FLUX.1 until 2026-09-23).
    const zimageOnly = new Set(['z_depth', 't_pose', 'open_pose', 'inpaint']);
    Array.from(mode.options).forEach(option => {
      if (zimageOnly.has(option.value)) {
        option.disabled = !!family && family !== 'zimage';
        option.title = option.disabled ? 'Z-Image checkpoints only' : '';
      }
    });
    // Keep a restored legacy choice visible even when disabled. Submission
    // validation will explain why it cannot run; silently changing it to Plain
    // would alter the user's graph.
    if (mode.selectedOptions[0]?.disabled) {
      samplingNote(mode, 'Unavailable for the selected checkpoint family');
    } else samplingNote(mode, '');
  }

  function serviceNodeHtml(entry) {
    const inputs = entry.inputs || [];
    const outputs = entry.outputs || [];
    const params = entry.params_array || [];
    const slow = entry.slow ? '<em class="nslow">minutes</em>' : '';
    return `
      <div class="nhead"><b>${escapeHtml(entry.title)}</b>${slow}</div>
      <div class="nports">
        ${inputs.map(inputRowHtml).join('')}
        ${outputs.map(item => `<div class="prow pout">${escapeHtml(item.title || item.field)} ${typeIcon(item.type)}</div>`).join('')}
      </div>
      ${params.length ? `<details class="nparams"><summary>Settings</summary>${params.map(paramControl).join('')}</details>` : ''}
      <div class="nrec"></div>
      <div class="nstate"></div>
      <div class="nprog task-prog"></div>
      <div class="nout"></div>`;
  }

  /* --------------------------------------------------- reference sockets */

  // A multi-reference node (Qwen-Image 2.1 turbo, the one edit model) numbers its
  // picture sockets 1..N because the prompt counts them ("the jacket from
  // image 2"). Socket 1 is the node's ordinary `image`; the rest appear one at
  // a time as the previous one is wired. Each also takes a video, which the
  // server reads as its first frame.
  const REFERENCE_FIELD = /^reference_(\d+)$/;

  function inputRowHtml(item) {
    const video = (item.also_accepts || []).includes('video');
    if (item.ref_index) {
      const tip = `Image ${item.ref_index}` + (video ? ' — picture, or a video (its first frame)' : '');
      return `<div class="prow pin pref" data-ref="${item.ref_index}" title="${escapeAttr(tip)}">`
        + `${typeIcon(item.type)}<b class="refn">${item.ref_index}</b>`
        + (video ? `<span class="refvid" aria-label="video: first frame">${typeIcon('video')}</span>` : '')
        + '</div>';
    }
    return `<div class="prow pin">${typeIcon(item.type)} ${escapeHtml(item.title || item.field)}${item.required ? '' : ' <i>optional</i>'}</div>`;
  }

  function referenceIndex(field) {
    if (field === 'image') return 1;
    const match = REFERENCE_FIELD.exec(String(field || ''));
    return match ? parseInt(match[1], 10) : 0;
  }

  /** Which reference sockets to show: every wired one, and the next free one. */
  function visibleReferenceSockets(entries, connected) {
    let last = 0;
    entries.forEach(item => {
      if (item.ref_index && connected[item.field]) last = Math.max(last, item.ref_index);
    });
    const shown = {};
    entries.forEach(item => {
      if (!item.ref_index) return;
      shown[item.field] = item.ref_index <= 1 || !!connected[item.field] || item.ref_index <= last + 1;
    });
    return shown;
  }

  /** Extra reference fields in socket order, for the request's list. */
  function referenceList(resolved) {
    return Object.keys(resolved || {})
      .map(field => ({field, index: referenceIndex(field)}))
      .filter(item => item.index >= 2 && resolved[item.field])
      .sort((a, b) => a.index - b.index)
      .map(item => resolved[item.field]);
  }

  function refreshReferenceSockets(id) {
    const node = meta(id);
    const element = nodeElement(id);
    if (!node || node.kind !== KIND_SERVICE || !element) return;
    const entries = (serviceById(node.service) || {}).inputs || [];
    if (!entries.some(item => item.ref_index >= 2 || item.hide_when_empty)) return;
    const data = editor.getNodeFromId(id);
    const connected = {};
    node.inFields.forEach((field, index) => {
      connected[field] = !!(((data && data.inputs || {})['input_' + (index + 1)] || {}).connections || []).length;
    });
    const shown = visibleReferenceSockets(entries, connected);
    const rows = element.querySelectorAll('.nports .prow.pin');
    let visible = 0;
    node.inFields.forEach((field, index) => {
      const entry = entries.find(item => item.field === field) || {};
      // A socket kept only for older graphs appears once one wires it.
      const show = entry.hide_when_empty ? !!connected[field]
                 : (entry.ref_index ? shown[field] !== false : true);
      const port = element.querySelector('.inputs .input_' + (index + 1));
      if (port) {
        port.style.display = show ? '' : 'none';
        if ((entry.also_accepts || []).includes('video')) {
          port.classList.add('accepts-video');
          port.title = `Image ${entry.ref_index || ''} · picture or video (first frame)`.replace('  ', ' ');
        }
      }
      if (rows[index]) rows[index].style.display = show ? '' : 'none';
      if (show) visible += 1;
    });
    alignPorts(id, visible, node.outFields.length);
    try { editor.updateConnectionNodes('node-' + id); } catch (error) { /* not drawn yet */ }
  }

  /**
   * A second picture wired into an Image node makes it an edit, and since
   * 2026-09-26 the farm has one edit model: Qwen-Image 2.1 turbo (3 pictures).
   * The server redirects the request; the toast says so once per node.
   */
  function ensureMultiReferenceModel(id, inField) {
    const node = meta(id);
    if (!node || node.service !== 'image' || referenceIndex(inField) < 2) return;
    if (node._editToast) return;
    node._editToast = true;
    toast('Several pictures → edit on Qwen-Image 2.1 turbo (up to 3)');
  }

  function inputNodeHtml(entityType) {
    if (entityType === 'media') return `
      <div class="nhead"><b>Media in</b></div>
      <div class="nports"><div class="prow pout">image / video ${typeIcon('media')}</div></div>
      <div class="ninput"><input type="text" data-value placeholder="Any link (Civitai too), drop a file or Ctrl+V">
        <input type="file" data-file accept="image/*,video/mp4,video/webm,video/quicktime,.glb,.gltf,model/gltf-binary,model/gltf+json" hidden>
        <button type="button" data-pick class="npick">Choose a file or Ctrl+V</button>
        <img data-preview alt="" hidden><video data-vpreview muted autoplay loop playsinline hidden></video></div>
      <div class="nstate"></div>`;
    if (entityType === 'avatar') return '<div class="nhead"><b>Avatar</b></div>'
      + '<div class="nports"><div class="prow pout">character 👤</div></div>'
      + '<div class="ninput"><select data-value aria-label="Saved Avatar"><option value="">Choose an Avatar…</option></select>'
      + '<a href="/avatars" target="_blank" rel="noopener">Manage Avatars</a><img data-preview hidden alt="Avatar reference"></div>'
      + '<div class="nstate"></div>';
    const isText = entityType === 'text';
    const isVideo = entityType === 'video';
    const field = isText
      ? '<textarea data-value rows="3" placeholder="Type the text…"></textarea>'
      : '<input type="text" data-value placeholder="https://… or drop a file">'
        + `<input type="file" data-file accept="${isVideo ? 'video/mp4,video/webm,video/quicktime' : 'image/*'}" hidden>`
        + '<button type="button" data-pick class="npick">Choose a file</button>'
        + (isVideo
          ? '<video data-preview muted autoplay loop playsinline hidden></video>'
          : '<img data-preview alt="" hidden>');
    const title = isText ? 'Text in' : isVideo ? 'Video in' : 'Image in';
    const output = isText ? 'text' : isVideo ? 'video' : 'image';
    return `
      <div class="nhead"><b>${title}</b></div>
      <div class="nports"><div class="prow pout">${output} ${typeIcon(entityType)}</div></div>
      <div class="ninput">${field}</div>
      <div class="nstate"></div>`;
  }

  /* ------------------------------------------------------------ node adding */

  function addServiceNode(serviceId, x, y, params) {
    const entry = serviceById(serviceId);
    if (!entry) return null;
    const inputs = entry.inputs || [];
    const outputs = entry.outputs || [];
    const parameterNames = new Set((entry.params_array || []).map(item => item.name));
    const hasDimensions = parameterNames.has('width') && parameterNames.has('height');
    const id = editor.addNode(
      serviceId, inputs.length, outputs.length, x, y,
      'ainode svc-' + serviceId, { service: serviceId }, serviceNodeHtml(Object.assign({}, entry, {title: (params && params._label) || entry.title}))
    );
    setMeta(id, {
      kind: KIND_SERVICE,
      service: serviceId,
      displayMode: params && params._display_mode,
      nodeSize: nodeSizeFrom(params),
      label: (params && params._label) || '',
      followInputSize: hasDimensions ? sizeFollowsInput(entry, params) : undefined,
      framesAuto: parameterNames.has('frame_count') ? framesFollowInput(entry, params) : undefined,
      disabled: !!(params && params._disabled),
      when: (params && params._when && typeof params._when === 'object') ? params._when : null,
      chainNext: (params && typeof params._chain_next === 'string') ? params._chain_next : '',
      // A node that can carry a standing instruction is born with the default
      // one, so a graph saved before this existed opens with it too.
      // A saved copy of an earlier default (system_prompt_legacy) is the
      // default: the node takes today's (vivid emotions, 2026-09-29).
      systemPrompt: entry.system_prompt_capable
        ? (params && typeof params._system_prompt === 'string' &&
           !(entry.system_prompt_legacy || []).some(old => String(old).trim() === params._system_prompt.trim())
          ? params._system_prompt : String(entry.system_prompt_default || ''))
        : undefined,
      inFields: inputs.map(i => i.field),
      outFields: outputs.map(o => o.field)
    });
    applySystemPromptMarker(id);
    addIsolateButton(id);
    if (window.AINodeLists) window.AINodeLists.decorate(id, params);
    if (X9_SERVICES.has(serviceId)) addX9Button(id, params && params._x9);
    alignPorts(id, inputs.length, outputs.length);
    installResizeHandle(id);
    refreshReferenceSockets(id);
    mountModelPickers(id, serviceId);
    if (params) applyParams(id, params);
    if (params && params._disabled) applyBypass(id, true);
    materializeDefaultModel(id);
    // A Qwen-Image node saved with no model runs on the farm's one edit model;
    // show that instead of "Choose a model" (owner, 2026-09-27).
    if (serviceId === 'qwen_image' && !(params && String(params.checkpoint || '').trim())) {
      setTimeout(() => {
        const hidden = nodeElement(id) && nodeElement(id).querySelector('[data-param="checkpoint"]');
        if (hidden && !hidden.value) applyParams(id, {checkpoint: QWEN_DEFAULT_CHECKPOINT});
      }, 600);
    }
    return id;
  }

  /**
   * Auto (follow the input) or manual size, for a node being drawn.
   * `_size_auto` is the saved choice; a graph from before it existed follows
   * its input only if its size is one of the old stock defaults (owner rule).
   */
  const STOCK_SIZES = new Set(['960x540', '960x640', '540x960', '640x960', '1024x1024', '1024x576', '576x1024',
    '768x768', '512x512', '1280x720', '720x1280', '832x480', '480x832', '1024x768', '768x1024']);
  function sizeFollowsInput(entry, params) {
    if (!params) return true;
    if (params._follow_input_size === false) return false;
    if (typeof params._size_auto === 'boolean') return params._size_auto;
    // Saved by the earlier follow mode and never edited by hand (an edit
    // wrote false): it was following its input, so it keeps doing so.
    if (params._follow_input_size === true) return true;
    const w = Number(params.width), h = Number(params.height);
    if (!(w > 0 && h > 0)) return true;
    const find = name => ((entry.params_array || []).find(item => item.name === name) || {}).default;
    return STOCK_SIZES.has(w + 'x' + h) || (Number(find('width')) === w && Number(find('height')) === h);
  }

  const QWEN_DEFAULT_CHECKPOINT = 'qwen_image_2.1_int8_convrot.safetensors';

  const PROMPT_EDIT_SERVICES = new Set(['image', 'video', 'qwen_image']);

  /* ------------------------------------ parameters used by a result (owner, 2026-09-28)
     Every result keeps what the server actually rendered it with: the final
     prompt (LoRA triggers, prompt edit, translation), negative prompt, seed,
     steps, CFG, sampler, model, LoRAs, size, frames. Stored on the record
     (params_used), so it is saved with the graph and survives a reload; an X9
     cell and a list item keep their own. */
  const pendingParams = new Map();
  const USED_KEYS = ['prompt', 'negative_prompt', 'noise_seed', 'seed', 'steps', 'cfg', 'sampler', 'scheduler',
    'checkpoint', 'lora', 'lora_strength', 'loras', 'main_size_width', 'main_size_height', 'width', 'height',
    'frame_count', 'fps', 'work_flow', 'model', 'mode', 'duration', 'upscale_model', 'prompt_edit'];
  function paramsUsed(body, accepted) {
    const out = {};
    USED_KEYS.forEach(key => { if (body && body[key] !== undefined && body[key] !== '') out[key] = body[key]; });
    const server = (accepted && accepted.effective_params_object) || {};
    Object.keys(server).forEach(key => { if (server[key] !== undefined && server[key] !== '') out[key] = server[key]; });
    if (accepted) {
      if (accepted.prompt_string) out.prompt = accepted.prompt_string;
      if (accepted.checkpoint_string) out.checkpoint = accepted.checkpoint_string;
      if (accepted.width_int && accepted.height_int) { out.main_size_width = accepted.width_int; out.main_size_height = accepted.height_int; }
      if (accepted.model_string) out.model = accepted.model_string;
      if (accepted.task_id_string) out.task_id = accepted.task_id_string;
    }
    if (out.noise_seed !== undefined && out.seed === undefined) out.seed = out.noise_seed;
    delete out.noise_seed;
    out.recorded_at = new Date().toISOString();
    return out;
  }

  function paramsDialog(used, title, nodeId) {
    let dialog = document.getElementById('params-used');
    if (!dialog) {
      dialog = document.createElement('dialog');
      dialog.id = 'params-used';
      dialog.className = 'civ-dialog';
      dialog.style.width = 'min(760px, 94vw)';
      document.body.appendChild(dialog);
      dialog.addEventListener('click', event => { if (event.target === dialog) dialog.close(); });
    }
    const esc = value => String(value).replace(/[&<>"]/g, ch => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'})[ch]);
    const row = (label, value) => value === undefined || value === null || value === '' ? '' :
      '<tr><th style="text-align:left;padding:3px 10px 3px 0;color:#9aa0b5;font-weight:500;white-space:nowrap;vertical-align:top">' +
      esc(label) + '</th><td style="padding:3px 0;word-break:break-word">' + esc(typeof value === 'object' ? JSON.stringify(value) : value) + '</td></tr>';
    const size = used.main_size_width ? used.main_size_width + '×' + used.main_size_height : (used.width ? used.width + '×' + used.height : '');
    const loras = [used.lora ? used.lora + (used.lora_strength ? ' · ' + used.lora_strength : '') : '']
      .concat((Array.isArray(used.loras) ? used.loras : []).map(item => (item.name || item.file) + ' · ' + (item.strength_model ?? item.weight ?? ''))
      .concat(typeof used.loras === 'string' && used.loras ? [used.loras] : [])).filter(Boolean).join(', ');
    dialog.innerHTML = '<form method="dialog"><b>' + esc(title || 'Parameters used') + '</b>' +
      '<div style="margin:8px 0 4px;color:#9aa0b5;font-size:12px">Final prompt</div>' +
      '<div class="pu-prompt" style="white-space:pre-wrap;padding:10px 12px;border-radius:9px;background:rgba(10,11,22,.85);' +
      'border:1px solid rgba(255,255,255,.12);font-size:14px;line-height:1.45;max-height:40vh;overflow:auto">' + esc(used.prompt || '(none)') + '</div>' +
      '<table style="margin-top:10px;font-size:13px;border-collapse:collapse">' +
      row('Negative prompt', used.negative_prompt) + row('Seed', used.seed) + row('Steps', used.steps) + row('CFG', used.cfg) +
      row('Sampler', [used.sampler, used.scheduler].filter(Boolean).join(' · ')) + row('Model', used.checkpoint || used.model) +
      row('LoRAs', loras) + row('Size', size) + row('Frames', used.frame_count) + row('Workflow', used.work_flow) +
      row('Instruction applied', used.prompt_edit) + row('Task', used.task_id) + row('Recorded', used.recorded_at) + '</table>' +
      '<div style="display:flex;gap:8px;flex-wrap:wrap;justify-content:flex-end;margin-top:12px">' +
      '<button type="button" data-pu="copy">Copy prompt</button><button type="button" data-pu="json">Copy all params (JSON)</button>' +
      (nodeId != null ? '<button type="button" data-pu="use" class="civ-go">Use this prompt</button>' : '') +
      '<button type="button" data-pu="close">Close</button></div></form>';
    dialog.onclick = event => {
      const action = event.target && event.target.dataset && event.target.dataset.pu;
      if (!action) { if (event.target === dialog) dialog.close(); return; }
      if (action === 'copy') copyText(used.prompt || '').then(() => toast('Prompt copied.'));
      if (action === 'json') copyText(JSON.stringify(used, null, 2)).then(() => toast('Parameters copied as JSON.'));
      if (action === 'close') dialog.close();
      if (action === 'use') {
        // Into the node's own field; the wire into "prompt", if any, is removed
        // so this prompt is the one that renders.
        const element = nodeElement(nodeId);
        const field = element && element.querySelector('textarea[data-param="prompt"]');
        if (!field) { toast('This node has no prompt field.'); return; }
        const graph = graphFromCanvas();
        graph.links.filter(link => String(link.to) === String(nodeId) && link.input === 'prompt').forEach(link => {
          const from = meta(link.from), to = meta(link.to);
          const out = from ? from.outFields.indexOf(link.output) : -1, inp = to ? to.inFields.indexOf(link.input) : -1;
          if (out >= 0 && inp >= 0) editor.removeSingleConnection(String(link.from), String(link.to), 'output_' + (out + 1), 'input_' + (inp + 1));
        });
        field.value = used.prompt || '';
        field.dispatchEvent(new Event('input', {bubbles: true}));
        field.dispatchEvent(new Event('change', {bubbles: true}));
        dialog.close();
        toast('Prompt placed in the node (its prompt wire was removed).');
      }
    };
    if (!dialog.open) dialog.showModal();
  }

  /** The node's parameters: its own result, or the X9 output cell. */
  function showNodeParams(id) {
    const record = runState.get(String(id));
    let used = record && record.params_used;
    if (record && Array.isArray(record.x9) && record.x9.length) {
      const pick = x9Pick(record);
      const cell = record.x9[pick >= 0 ? pick : 0];
      if (cell && cell.params_used) used = cell.params_used;
    }
    if (!used) { toast('No parameters recorded for this node yet — render it once.'); return; }
    paramsDialog(used, ((meta(id) || {}).label || (serviceById((meta(id) || {}).service) || {}).title || 'Node') + ' · parameters used', id);
  }
  // The lightbox's info panel: what a node / result is, and its actions.
  function nodeInfo(nodeId, used) {
    const item = meta(nodeId) || {};
    const record = runState.get(String(nodeId)) || {};
    return {node: item.label || (serviceById(item.service) || {}).title || 'Node', params: used || null,
            graphUrl: graphId ? location.origin + '/nodes?g=' + graphId : '', civitaiUrl: record.civitai_url || ''};
  }
  function usePromptIn(nodeId, prompt) {
    const element = nodeElement(nodeId);
    const field = element && element.querySelector('textarea[data-param="prompt"]');
    if (!field) { toast('This node has no prompt field.'); return; }
    graphFromCanvas().links.filter(link => String(link.to) === String(nodeId) && link.input === 'prompt').forEach(link => {
      const from = meta(link.from), to = meta(link.to);
      const out = from ? from.outFields.indexOf(link.output) : -1, inp = to ? to.inFields.indexOf(link.input) : -1;
      if (out >= 0 && inp >= 0) editor.removeSingleConnection(String(link.from), String(link.to), 'output_' + (out + 1), 'input_' + (inp + 1));
    });
    field.value = prompt || '';
    field.dispatchEvent(new Event('input', {bubbles: true}));
    field.dispatchEvent(new Event('change', {bubbles: true}));
  }
  function openNode(nodeId) {
    if (nodeGroups && nodeGroups.selectIds) nodeGroups.selectIds([String(nodeId)]);
    const element = nodeElement(nodeId);
    if (element) { element.classList.add('rl-flash'); setTimeout(() => element.classList.remove('rl-flash'), 1600); }
  }
  window.AINodeParams = {show: showNodeParams, dialog: paramsDialog, fromRecord: paramsUsed, info: nodeInfo, usePrompt: usePromptIn, openNode};
  // For ai-autoreload.js (owner, 2026-09-28): autosave and save-then-reload
  // when the site restarts or is updated.
  window.AINodesHost = {
    graphId: () => graphId,
    stale: () => graphStale,
    // Live sync (owner, 2026-09-29): the server is the one source of truth.
    // ai-autoreload.js polls the stored revision and hands the newer graph
    // (with this tab's unsaved edits merged in) to adoptRemote, which redraws
    // the canvas in place and keeps the view and the selection.
    revision: () => graphRevision,
    adoptRemote: (graph, revision) => {
      const view = {x: Number(editor.canvas_x) || 0, y: Number(editor.canvas_y) || 0, zoom: Number(editor.zoom) || 1};
      const ids = storedIdMap();
      const selected = selectedIds().map(id => ids.get(String(id)) || String(id));
      loadGraph(JSON.parse(JSON.stringify(graph)));
      if (revision != null) graphRevision = revision;
      graphStale = false;
      const run = document.getElementById('run');
      if (run && /changed elsewhere/.test(run.title || '')) run.title = '';
      editor.canvas_x = view.x; editor.canvas_y = view.y; editor.zoom = view.zoom;
      editor.precanvas.style.transform = 'translate(' + view.x + 'px, ' + view.y + 'px) scale(' + view.zoom + ')';
      const back = selected.map(stored => loadMapping.get(stored)).filter(id => id != null).map(String);
      if (back.length && nodeGroups && nodeGroups.selectIds) nodeGroups.selectIds(back);
    },
    // The stored revision moved on but the graph did not change: no redraw.
    adoptRevision: revision => {
      if (revision != null) graphRevision = revision;
      graphStale = false;
      const run = document.getElementById('run');
      if (run && /changed elsewhere/.test(run.title || '')) run.title = '';
    },
    signature: () => {
      const graph = toStoredIds(graphFromCanvas());
      delete graph.results;
      return stableJson(graph);
    },
    save: async () => {
      const result = await persistGraph();
      if (result.response.ok) adoptSavedId(result.data);
      return result;
    },
    viewport: () => ({x: Number(editor.canvas_x) || 0, y: Number(editor.canvas_y) || 0, zoom: Number(editor.zoom) || 1}),
    setViewport: v => {
      if (!v) return;
      editor.canvas_x = v.x; editor.canvas_y = v.y; editor.zoom = v.zoom;
      editor.precanvas.style.transform = 'translate(' + v.x + 'px, ' + v.y + 'px) scale(' + v.zoom + ')';
    },
    selection: () => selectedIds(),
    select: ids => { if (nodeGroups && nodeGroups.selectIds) nodeGroups.selectIds(ids); },
    toast: message => toast(message),
    load: graph => loadGraph(JSON.parse(JSON.stringify(graph))),
    // The whole graph document with results, in stored ids (ai-undo.js).
    full: () => toStoredIds(graphFromCanvas()),
    // Auto-render (ai-autoreload.js): the Continue run, leaving failed and
    // unchanged nodes alone; ids are stored ids.
    autoRender: skipStoredIds => {
      autoSkip = new Set();
      (skipStoredIds || []).forEach(stored => {
        nodeMeta.forEach((item, key) => { if (item && (item.storedId === stored || String(key) === String(stored))) autoSkip.add(String(key)); });
      });
      return runGraph('auto');
    },
    running: () => runRequests.size > 0,
    cancelTasks: (ids, reason) => supersedeTasks(ids, reason || 'replaced by newer settings'),
    // Farm jobs still open for these stored node ids, and this tab's session
    // prefix (auto-complete, 2026-09-29).
    inflight: storedIds => inflightTasks((storedIds || []).map(canvasIdForStored).filter(id => id != null)),
    tabSession: () => TAB_SESSION,
    elementFor: stored => { const canvas = canvasIdForStored(stored); return canvas == null ? null : nodeElement(canvas); },
    // Mark these nodes and everything downstream as changed, so a Continue
    // renders them again instead of reusing a result built on an old input.
    invalidate: storedIds => (storedIds || []).forEach(stored => {
      const id = canvasIdForStored(stored);
      if (id != null) invalidateNodeAndDownstream(id);
    }),
    isolated: () => !!isolation,
    // What makes a node's render identity, per stored id — the same
    // normalisation as the server's ai_graph.node_signatures (2026-09-29):
    // drawing-only params, the seed the run fixed, auto sizes/frames and
    // unset values are not changes, so neither autosave nor auto-render nor
    // the server treats a run's own writes as a person editing the node.
    nodeKeys: () => {
      const graph = toStoredIds(graphFromCanvas());
      const map = {};
      (graph.nodes || []).forEach(n => {
        map[n.id] = stableJson({s: n.service || null, k: n.kind, v: n.kind === KIND_INPUT ? (n.value || '') : null,
                                p: signatureParams(n.params || {})});
      });
      return {map, links: graph.links || [], nodes: graph.nodes || []};
    },
  };

  const SIGNATURE_UI_ONLY = new Set(['_display_mode', '_node_size', '_label', '_tint']);
  const SIGNATURE_RUNTIME = new Set(['seed']);
  function signatureParams(params) {
    const out = {};
    const autoSize = !!(params._size_auto || params._follow_input_size);
    const autoFrames = !!params._frames_auto;
    Object.keys(params).forEach(key => {
      const value = params[key];
      if (SIGNATURE_UI_ONLY.has(key) || SIGNATURE_RUNTIME.has(key)) return;
      if (value === '' || value === null || value === undefined) return;
      if (autoSize && (key === 'width' || key === 'height')) return;
      if (autoFrames && key === 'frame_count') return;
      out[key] = (typeof value === 'number' && Number.isInteger(value)) ? value : value;
    });
    return out;
  }

  /** "sent: <final prompt>" under a generator's prompt field, from the server's answer. */
  function paintSentPrompt(id, accepted) {
    const element = nodeElement(id);
    const item = meta(id);
    if (!element || !item || !PROMPT_EDIT_SERVICES.has(item.service) || !accepted) return;
    const sent = String((accepted.effective_params_object || {}).prompt || accepted.prompt_string || '').trim();
    if (!sent) return;
    const field = element.querySelector('textarea[data-param="prompt"]');
    const row = field && (field.closest('.nparam') || field.parentNode);
    if (!row) return;
    // One "sent:" line per node: a re-rendered prompt row (edit fields shown
    // or hidden) left an older box behind, so two lines showed (2026-09-29).
    const boxes = element.querySelectorAll('.nsent');
    boxes.forEach((old, index) => { if (index < boxes.length - 1) old.remove(); });
    let box = boxes.length ? boxes[boxes.length - 1] : null;
    if (box && !(row.nextElementSibling === box)) { box.remove(); box = null; }
    if (!box) {
      box = document.createElement('div');
      box.className = 'nsent';
      box.style.cssText = 'margin:2px 0 6px;font:10.5px/1.35 ui-monospace,Consolas,monospace;color:#a5b4fc;opacity:.9;' +
        'white-space:nowrap;overflow:hidden;text-overflow:ellipsis;cursor:pointer';
      box.addEventListener('mousedown', event => event.stopPropagation());
      box.addEventListener('click', event => {
        event.stopPropagation();
        if (window.AITextFields && window.AITextFields.open) {
          const holder = document.createElement('div');
          holder.className = 'ntext';
          holder.textContent = box.dataset.full || '';
          element.appendChild(holder);
          window.AITextFields.open(holder);
          holder.remove();
        }
      });
      row.insertAdjacentElement('afterend', box);
    }
    box.dataset.full = sent;
    box.textContent = 'sent: ' + sent;
    box.title = sent;
    // The LoRA-trigger preview ("sent: sura, ‹incoming prompt›") is a guess
    // made before the run; once the real sent prompt is known it only reads
    // as a second, competing state (owner, 2026-09-29).
    element.querySelectorAll('.ltrig-sent').forEach(guess => { guess.hidden = true; });
  }

  /** "What should happen / edit the incoming prompt" while a prompt is wired in. */
  function paintPromptLabels() {
    if (!editor) return;
    let graph;
    try { graph = graphFromCanvas(); } catch (_) { return; }
    const wired = new Set(graph.links.filter(link => link.input === 'prompt').map(link => String(link.to)));
    graph.nodes.forEach(node => {
      if (!PROMPT_EDIT_SERVICES.has(node.service)) return;
      const element = nodeElement(node.id);
      const field = element && element.querySelector('textarea[data-param="prompt"]');
      const label = field && field.closest('label') && field.closest('label').querySelector(':scope > span');
      if (!label) return;
      if (!label.dataset.base) label.dataset.base = label.textContent;
      const on = wired.has(String(node.id));
      const text = on ? label.dataset.base + ' / edit the incoming prompt' : label.dataset.base;
      if (label.textContent !== text) label.textContent = text;
      field.placeholder = on ? 'Instruction for the incoming prompt, any language (e.g. "she blows a kiss at the end")' : '';
    });
  }
  setInterval(() => { try { paintPromptLabels(); } catch (_) { /* display only */ } }, 1500);

  /* --------------------------------------------- node resize (owner, 2026-09-28)
     A handle in the node's bottom-right corner: dragging it sets the node's
     width, and the extra height goes to the node's text fields (shared
     equally). Saved with the graph as params._node_size {w, extra}. */
  function nodeSizeFrom(params) {
    const size = params && params._node_size;
    if (!size || typeof size !== 'object') return null;
    const w = Number(size.w), extra = Number(size.extra);
    return {w: Number.isFinite(w) && w >= 180 ? Math.min(1400, Math.round(w)) : 0,
            extra: Number.isFinite(extra) ? Math.max(0, Math.min(2400, Math.round(extra))) : 0};
  }

  function applyNodeSize(id) {
    const element = nodeElement(id);
    const size = meta(id) && meta(id).nodeSize;
    if (!element) return;
    if (size && size.w) element.style.setProperty('width', size.w + 'px', 'important');
    else element.style.removeProperty('width');
    const fields = element.querySelectorAll('textarea, .ntext').length || 1;
    const each = size && size.extra ? Math.round(size.extra / fields) : 0;
    element.style.setProperty('--tf-h', (150 + each) + 'px');
    element.style.setProperty('--tf-ah', (190 + each) + 'px');
  }

  function installResizeHandle(id) {
    const element = nodeElement(id);
    if (!element || element.querySelector(':scope > .nresize')) { applyNodeSize(id); return; }
    const grip = document.createElement('div');
    grip.className = 'nresize';
    grip.title = 'Drag to resize the node (the extra height goes to its text fields); double-click resets';
    element.appendChild(grip);
    applyNodeSize(id);
    grip.addEventListener('dblclick', event => {
      event.stopPropagation();
      const item = meta(id); if (!item) return;
      item.nodeSize = null; applyNodeSize(id); refreshNodeLinks(id);
    });
    grip.addEventListener('pointerdown', event => {
      if (event.button !== 0) return;
      event.preventDefault(); event.stopPropagation();
      const item = meta(id); if (!item) return;
      const zoomNow = Number(editor.zoom) || 1;
      const start = {x: event.clientX, y: event.clientY, w: element.offsetWidth,
                     extra: (item.nodeSize && item.nodeSize.extra) || 0};
      grip.setPointerCapture(event.pointerId);
      const move = e => {
        const w = Math.max(180, Math.min(1400, Math.round(start.w + (e.clientX - start.x) / zoomNow)));
        const extra = Math.max(0, Math.min(2400, Math.round(start.extra + (e.clientY - start.y) / zoomNow)));
        item.nodeSize = {w, extra};
        applyNodeSize(id);
        refreshNodeLinks(id);
      };
      const up = () => {
        grip.removeEventListener('pointermove', move);
        grip.removeEventListener('pointerup', up);
        grip.removeEventListener('pointercancel', up);
      };
      grip.addEventListener('pointermove', move);
      grip.addEventListener('pointerup', up);
      grip.addEventListener('pointercancel', up);
    });
  }

  function refreshNodeLinks(id) {
    try { editor.updateConnectionNodes('node-' + id); } catch (_) { /* not drawn */ }
  }

  function addInputNode(entityType, x, y, value, params) {
    // Image in / Video in were folded into one Media node; old graphs,
    // pasted groups and agent edits open as Media with value and wires kept.
    if (LEGACY_MEDIA_INPUTS.includes(entityType) &&
        (catalogue.entity_types_array || []).some(item => item.id === 'media')) entityType = 'media';
    if (!(catalogue.entity_types_array || []).some(item => item.id === entityType)) return null;
    const id = editor.addNode(
      'input-' + entityType, 0, 1, x, y,
      'ainode input-node', { entity_type: entityType }, inputNodeHtml(entityType)
    );
    setMeta(id, { kind: KIND_INPUT, entityType: entityType, displayMode: params && params._display_mode,
                  nodeSize: nodeSizeFrom(params),
                  disabled: !!(params && params._disabled), inFields: [], outFields: ['value'] });
    installResizeHandle(id);
    alignPorts(id, 0, 1);
    if (params && params._disabled) applyBypass(id, true);
    if (value) {
      const field = nodeElement(id).querySelector('[data-value]');
      if (field) {
        if (entityType === 'avatar') field.add(new Option(value, value));
        field.value = value;
      }
    }
    wireInputNode(id, entityType);
    return id;
  }

  /** Turn every `model` parameter on a node into a picture dropdown. */
  function commitModelValue(hidden, value, notify) {
    if (!hidden) return;
    hidden.value = value;
    // Re-assert after picker policy/recommendation work. Production QA caught
    // the visible card changing while this request field stayed empty.
    if (notify) hidden.dispatchEvent(new Event('change', {bubbles:true}));
  }

  function mountModelPickers(id, serviceId) {
    const element = nodeElement(id);
    if (!element || !window.AIEntities || !window.AIEntities.modelPicker) return;
    element.querySelectorAll('.mpick-slot').forEach(slot => {
      const name = slot.dataset.modelParam;
      const hidden = element.querySelector('input[data-param="' + CSS.escape(name) + '"]');
      const picker = window.AIEntities.modelPicker(slot, serviceId, slot.dataset.modelSource, {
        value: hidden ? hidden.value : '',
        onReady: (value, entry) => {
          if (name === 'checkpoint' && entry) {
            applySamplingPolicy(id, entry.sampling_policy_object || entry.sampling_policy || {});
            refreshModeOptions(id, entry);
            const pending = applyRecommended(id, entry, { annotateOnly: true });
            pendingModelSelections.set(String(id), pending);
            pending.finally(() => {
              if (pendingModelSelections.get(String(id)) === pending) pendingModelSelections.delete(String(id));
            });
          }
        },
        onChange: (value, entry, reason) => {
          if (name === 'checkpoint' && value && !modelAcceptsConnectedControls(id, entry)) {
            picker.value = hidden ? hidden.value : '';
            if (!reason?.materialized) toastControlRefusal(connectedControlChannel(id) || 'control', serviceId);
            return;
          }
          commitModelValue(hidden, value, false);
          if (reason && reason.materialized) {
            commitModelValue(hidden, value, true);
            return;
          }
          if (name === 'checkpoint') {
            applySamplingPolicy(id, entry?.sampling_policy_object || entry?.sampling_policy || {});
            refreshModeOptions(id, entry);
            // A LoRA of another family is kept on its row, marked red
            // "not compatible with <model> — removed from render", and left
            // out of the request (AINodeLoraStack.filterBody) — owner, 2026-09-28.
            // It used to be cleared here, which lost the choice on a model switch.
          }
          const pending = applyRecommended(id, entry);
          pendingModelSelections.set(String(id), pending);
          pending.finally(() => { if(pendingModelSelections.get(String(id))===pending) pendingModelSelections.delete(String(id)); });
          commitModelValue(hidden, value, true);
        }
      });
      slot._picker = picker;
    });
  }

  /**
   * Put the author's own settings on the node when their model is chosen.
   *
   * These come off the model's Civitai page — mostly from the metadata of the
   * example images, which is what the author actually ran. Runtime sampling
   * policy remains authoritative: Auto stays the zero sentinel and fixed
   * workflow knobs are shown read-only instead of impersonating author input.
   *
   * A value the person has already changed by hand is left alone. Choosing a
   * model should not quietly undo a decision they made.
   */
  const RECOMMENDED_TO_PARAM = {
    steps: 'steps', strength: 'lora_strength'
  };

  function annotateAutoSampling(id, effective, policy) {
    const element = nodeElement(id);
    if (!element) return [];
    const notes = [];
    [['cfg', 'CFG'], ['sampler', 'Sampler'], ['scheduler', 'Scheduler']].forEach(([name, title]) => {
      const control = element.querySelector('[data-param="' + name + '"]');
      if (!control || control.disabled || ![0, '0', ''].includes(control.value)) return;
      const value = effective && effective[name];
      if (value === undefined || value === null || value === '') return;
      const option = control.tagName === 'SELECT'
        ? Array.from(control.options).find(item => String(item.value) === String(value))
        : null;
      const shown = option ? option.textContent : value;
      samplingNote(control, 'Auto (' + shown + ')');
      notes.push(title + ' Auto ' + shown);
    });
    return notes;
  }

  async function applyRecommended(id, entry, options) {
    options = options || {};
    const element = nodeElement(id);
    if (!element) return;
    const generation = (element._settingsGeneration || 0) + 1;
    element._settingsGeneration = generation;
    const serviceId = meta(id).service;
    const selection = new URLSearchParams({ service: serviceId });
    ['checkpoint', 'lora'].forEach(name => {
      const control = element.querySelector('[data-param="' + name + '"]');
      if (control && control.value) selection.set(name, control.value);
    });
    addWorkflowSelectionContext(id, selection);
    let policyApplied = [];
    try {
      const response = await fetch('/api/ai/model-settings?' + selection);
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail?.message_string || 'Settings unavailable');
      if (element._settingsGeneration !== generation) return;
      const checkpointControl = element.querySelector('[data-param="checkpoint"]');
      if (checkpointControl && !checkpointControl.value && data.checkpoint_string) {
        checkpointControl.value = data.checkpoint_string;
        const picker = element.querySelector('[data-model-param="checkpoint"]')?._picker;
        if (picker) picker.value = data.checkpoint_string;
      }
      const effective = data.effective_params_object || {};
      const samplingPolicy = data.sampling_policy_object || {};
      policyApplied = applySamplingPolicy(id, samplingPolicy);
      policyApplied = policyApplied.concat(annotateAutoSampling(id, effective, samplingPolicy));
      entry = { recommended: effective };
    } catch (error) {
      const note = element.querySelector('.nrec');
      if (note) note.textContent = error.message;
      return;
    }
    const applied = [];
    Object.keys(entry.recommended).forEach(key => {
      if (options.annotateOnly) return;
      const name = RECOMMENDED_TO_PARAM[key] || ({cfg:'cfg', sampler:'sampler', scheduler:'scheduler', lora_strength:'lora_strength'})[key];
      if (!name) return;
      // Sampling values remain Auto sentinels or the person's explicit saved
      // choices. Effective backend values describe what Auto will resolve to;
      // materialising them here would turn Auto into a stale manual override.
      if (['steps', 'cfg', 'sampler', 'scheduler'].includes(name)) return;
      const control = element.querySelector('[data-param="' + CSS.escape(name) + '"]');
      if (!control || control.dataset.touched === 'yes') return;
      const value = entry.recommended[key];
      // A select only takes a value it actually offers.
      if (control.tagName === 'SELECT' &&
          ![...control.options].some(o => String(o.value) === String(value))) return;
      control.value = value;
      const readout = element.querySelector('[data-for="' + CSS.escape(name) + '"]');
      if (readout) updateSamplingReadout(control);
      applied.push(name + ' ' + value);
    });
    const note = element.querySelector('.nrec');
    if (note) {
      note.textContent = applied.length || policyApplied.length
        ? 'Applied settings: ' + policyApplied.concat(applied).join(', ')
        : (Object.keys(entry.recommended).length
            ? 'the model page suggests ' +
              Object.keys(entry.recommended).sort()
                .map(k => k + ' ' + entry.recommended[k]).join(', ')
            : 'this model publishes no recommended settings');
    }
  }

  function nodeElement(id) {
    return document.getElementById('node-' + id);
  }

  /* ------------------------------------------ how many can run it right now */

  /**
   * The number in the top-right of a node's header.
   *
   * It is how many computers could take this job this moment, and it comes
   * from the fleet's own `capacity_object`, which is computed from the same
   * rules as the support matrix on /models: a box has to be reachable, carry
   * the template, and — once a checkpoint is chosen — carry that model file.
   * Choosing a video model is exactly the case this exists for: the same node
   * goes from four computers to one the moment a 22B checkpoint is picked,
   * and nothing on the node used to say so.
   *
   * A service with no farm behind it (frame extraction runs on this host)
   * gets no badge at all rather than a "1" that means something else.
   */
  let fleetCapacity = null;
  let capacityPaintTimer = 0;

  function capacityFor(id) {
    const item = meta(id);
    if (!fleetCapacity || !item || item.kind !== KIND_SERVICE) return null;
    const entry = fleetCapacity[item.service];
    if (!entry || entry.kind_string === 'local') return null;
    const element = nodeElement(id);
    const picker = element && element.querySelector('[data-param="checkpoint"]');
    const chosen = picker ? String(picker.value || '') : '';
    const forModel = chosen && (entry.checkpoints_object || {})[chosen];
    return forModel ? Object.assign({checkpoint: chosen}, forModel) : entry;
  }

  function capacityTitle(entry) {
    const model = entry.checkpoint ? ' with ' + entry.checkpoint : '';
    const total = Number(entry.total_int) || 0;
    if (!total) return 'No computer can run this right now' + model + '.';
    return total + ' computer' + (total === 1 ? '' : 's') + ' can run this now' +
      model + ': ' + (entry.computers_array || []).join(', ') + '; ' +
      (Number(entry.idle_int) || 0) + ' idle';
  }

  function applyCapacityBadge(id) {
    const element = nodeElement(id);
    const head = element && element.querySelector('.nhead');
    if (!head) return false;
    const entry = capacityFor(id);
    let tag = head.querySelector('.ncap');
    if (!entry) { if (tag) tag.remove(); return false; }
    if (!tag) {
      tag = document.createElement('em');
      tag.className = 'ncap';
      head.appendChild(tag);
    }
    const total = Number(entry.total_int) || 0;
    tag.textContent = String(total);
    tag.title = capacityTitle(entry);
    tag.classList.toggle('none', !total);
    tag.classList.toggle('free', total > 0 && (Number(entry.idle_int) || 0) > 0);
    return true;
  }

  function paintCapacityBadges() {
    nodeMeta.forEach((item, id) => {
      if (item && item.kind === KIND_SERVICE) applyCapacityBadge(id);
    });
  }

  function refreshCapacity() {
    if (!window.AIEntities || !window.AIEntities.getFleet) return Promise.resolve();
    return window.AIEntities.getFleet().then(data => {
      fleetCapacity = (data && data.capacity_object) || null;
      paintCapacityBadges();
    }).catch(() => {});
  }

  function startCapacityBadges() {
    refreshCapacity();
    // The fleet strip already polls this and the answer is cached for five
    // seconds, so riding along costs nothing on the wire.
    setInterval(() => { if (!document.hidden) refreshCapacity(); }, 5000);
    // A checkpoint is what moves a node from one set of computers to another,
    // so the number follows the picker rather than the clock.
    document.addEventListener('change', event => {
      const target = event.target;
      if (!target || !target.dataset || target.dataset.param !== 'checkpoint') return;
      const node = target.closest && target.closest('.ainode');
      if (node && node.id) applyCapacityBadge(node.id.replace(/^node-/, ''));
    }, true);
    // A node added, pasted or restored has a header the moment it is on the
    // canvas; painting on the next frame beats waiting for the next poll.
    const stage = document.getElementById('canvas');
    if (stage && window.MutationObserver) {
      new MutationObserver(() => {
        clearTimeout(capacityPaintTimer);
        capacityPaintTimer = setTimeout(paintCapacityBadges, 180);
      }).observe(stage, {childList: true, subtree: true});
    }
  }

  /**
   * The socket on a node that hands out a picture, if it has one.
   *
   * Only a plain `image` counts. A ControlNet node publishes a pose or a depth
   * map, which no image input accepts, so offering it the picture functions
   * would only build wires the editor immediately refuses.
   */
  function imageOutputField(id) {
    const node = meta(id);
    if (!node) return '';
    if (node.kind === KIND_INPUT) return ['image', 'media'].includes(node.entityType) ? 'value' : '';
    const entry = serviceById(node.service);
    const output = ((entry && entry.outputs) || []).find(item => item.type === 'image');
    return output ? output.field : '';
  }

  /**
   * Drawflow stacks the port dots in one column centred on the node; the
   * labels live in the body. Spacing both on the same pitch is what makes a
   * dot sit beside the name of the thing it carries.
   */
  function alignPorts(id, inCount, outCount) {
    const element = nodeElement(id);
    if (!element) return;
    const inputs = element.querySelector('.inputs');
    const outputs = element.querySelector('.outputs');
    if (inputs) inputs.style.marginTop = (HEADER_HEIGHT + 6) + 'px';
    if (outputs) outputs.style.marginTop = (HEADER_HEIGHT + 6 + inCount * ROW_HEIGHT) + 'px';
  }

  /** Civitai pages and CDN links, resolved once per address. */
  const mediaResolveCache = new Map();
  function isCivitai(url) {
    try { return /(^|\.)civitai\.(com|red|green)$/i.test(new URL(url).hostname); } catch (error) { return false; }
  }
  function resolveMediaLink(url) {
    if (!isCivitai(url)) return Promise.resolve({url, type: looksLikeVideo(url) ? 'video' : 'image'});
    if (!mediaResolveCache.has(url)) {
      mediaResolveCache.set(url, fetch('/api/ai/media/resolve?url=' + encodeURIComponent(url))
        .then(async response => {
          const data = await response.json().catch(() => ({}));
          if (!response.ok) throw new Error((data.detail && data.detail.message_string) || 'The link could not be resolved');
          const resolved = data.url_string || data.url || url;
          const type = data.type_string || data.type || (looksLikeVideo(resolved) ? 'video' : 'image');
          return {url: resolved, type: type === 'video' ? 'video' : 'image'};
        })
        .catch(error => { mediaResolveCache.delete(url); throw error; }));
    }
    return mediaResolveCache.get(url);
  }

  /** A clip's first frame, for a socket that takes only a picture. */
  const firstFrameCache = new Map();
  function firstFrameOf(videoUrl) {
    if (!firstFrameCache.has(videoUrl)) {
      const runner = RUNNERS.video_frame;
      firstFrameCache.set(videoUrl, submitJson(runner.api, {video_url: videoUrl, view: 'first_frame'})
        .then(accepted => runner.finish(accepted, runner, null))
        .then(finished => splitMulti(finished).value)
        .catch(error => { firstFrameCache.delete(videoUrl); throw error; }));
    }
    return firstFrameCache.get(videoUrl);
  }

  const CLIP_AS_PICTURE = new Set(['image', 'qwen_image']);

  function socketAcceptsVideo(serviceId, field) {
    if (CLIP_AS_PICTURE.has(serviceId)) return false;
    const entry = catalogue ? serviceById(serviceId) : null;
    const input = ((entry || {}).inputs || []).find(item => item.field === field);
    return !!input && (input.type === 'video' || (input.also_accepts || []).includes('video'));
  }

  /**
   * What a Media node hands one socket: a video consumer gets the clip, a
   * picture consumer gets the picture or, for a clip, its first frame.
   */
  function isModelLink(value) { return /^https?:\/\/\S+\.(glb|gltf)(\?|#|$)/i.test(String(value || '').trim()); }
  function isModelFile(file) { return !!file && (/^model\/gltf/.test(file.type || '') || /\.(glb|gltf)$/i.test(file.name || '')); }

  /** A front view of a 3D model as a picture (rendered in the page, uploaded once). */
  const modelViewCache = new Map();
  function renderedModelView(url) {
    if (!modelViewCache.has(url)) {
      modelViewCache.set(url, ensureModelViewer().then(() => new Promise((resolve, reject) => {
        const stage = document.createElement('div');
        stage.style.cssText = 'position:fixed;left:-2000px;top:0;width:768px;height:768px;pointer-events:none';
        const viewer = modelViewerElement(url, '', true);
        viewer.removeAttribute('auto-rotate');
        viewer.setAttribute('loading', 'eager');
        viewer.style.height = '768px';
        viewer.style.background = '#d9dbe3';
        stage.appendChild(viewer);
        document.body.appendChild(stage);
        const timer = setTimeout(() => { stage.remove(); reject(new Error('the 3D model did not load')); }, 60000);
        viewer.addEventListener('load', async () => {
          try {
            await new Promise(r => setTimeout(r, 400));
            const blob = await viewer.toBlob({mimeType: 'image/png', idealAspect: false});
            const form = new FormData();
            form.append('file', blob, 'model-view.png');
            const response = await fetch('/dev/api/scratch', {method: 'POST', body: form});
            const data = await response.json();
            if (!response.ok || !data.url) throw new Error('the 3D view upload failed');
            clearTimeout(timer); stage.remove(); resolve(data.url);
          } catch (error) { clearTimeout(timer); stage.remove(); reject(error); }
        }, {once: true});
      })).catch(error => { modelViewCache.delete(url); throw error; }));
    }
    return modelViewCache.get(url);
  }

  async function adaptMediaValue(value, serviceId, field) {
    const text = String(value || '').trim();
    if (!text || text.startsWith('data:image/')) return text;
    if (isModelLink(text)) {
      const entry = catalogue ? serviceById(serviceId) : null;
      const socket = ((entry || {}).inputs || []).find(item => item.field === field) || {};
      if (socket.type === 'model3d' || (socket.also_accepts || []).includes('model3d')) return text;
      return renderedModelView(text);
    }
    let url = text;
    let kind = looksLikeVideo(text) ? 'video' : 'image';
    if (text.startsWith('data:video/')) kind = 'video';
    else if (isCivitai(text)) ({url, type: kind} = await resolveMediaLink(text));
    if (kind !== 'video' || socketAcceptsVideo(serviceId, field)) return url;
    if (url.startsWith('data:')) throw new Error('Upload the clip first; an inline video has no first frame yet');
    return firstFrameOf(url);
  }

  function wireMediaNode(id, element) {
    const file = element.querySelector('[data-file]');
    const pick = element.querySelector('[data-pick]');
    const picture = element.querySelector('[data-preview]');
    const clip = element.querySelector('[data-vpreview]');
    const text = element.querySelector('[data-value]');
    const status = element.querySelector('.nstate');
    const host = element.querySelector('.ninput');
    [picture, clip].forEach(item => {
      item.classList.add('preview-expandable');
      item.title = 'Click to enlarge';
      item.addEventListener('click', event => {
        event.stopPropagation();
        if (item.src) openPreview(item === clip ? 'video' : 'image', item.src);
      });
    });
    function show(url, kind) {
      const active = kind === 'video' ? clip : picture;
      const other = kind === 'video' ? picture : clip;
      other.hidden = true;
      if (other === clip) clip.pause();
      other.removeAttribute('src');
      if (!url) { active.hidden = true; active.removeAttribute('src'); return; }
      active.src = url;
      active.hidden = false;
      if (active === clip) clip.play().catch(() => {});
      markResolution(host, active);
    }
    let generation = 0;
    async function refresh() {
      const value = text.value.trim();
      const mine = ++generation;
      const oldModel = element.querySelector('.ninput .nmodel');
      if (oldModel) oldModel.remove();
      if (isModelLink(value)) {
        // A 3D model (owner, 2026-09-27): the same viewer as the 3D node.
        show('', 'image');
        showModel(host, value, '');
        status.textContent = '3D model · picture sockets get a rendered view';
        status.className = 'nstate done';
        return;
      }
      if (!/^(https?:\/\/|data:(image|video)\/)/.test(value)) { show('', 'image'); return; }
      if (value.startsWith('data:')) { show(value, value.startsWith('data:video/') ? 'video' : 'image'); return; }
      if (!isCivitai(value)) { show(value, looksLikeVideo(value) ? 'video' : 'image'); return; }
      status.textContent = 'resolving link…';
      status.className = 'nstate running';
      try {
        const resolved = await resolveMediaLink(value);
        if (mine !== generation) return;
        show(resolved.url, resolved.type);
        status.textContent = resolved.type === 'video' ? 'video · picture sockets get its first frame' : 'image';
        status.className = 'nstate done';
      } catch (error) {
        if (mine !== generation) return;
        show('', 'image');
        status.textContent = error.message;
        status.className = 'nstate failed';
      }
    }
    async function acceptMedia(chosen) {
      if (!chosen) return;
      const isModel = isModelFile(chosen);
      if (!isModel && !/^(image|video)\//.test(chosen.type || '')) return;
      if (isModel) { await acceptModel(chosen); return; }
      const isVideo = chosen.type.startsWith('video/');
      const limit = (isVideo ? 100 : 12) * 1024 * 1024;
      if (chosen.size > limit) { toast(`${isVideo ? 'Videos' : 'Images'} must be at most ${isVideo ? 100 : 12} MB.`); return; }
      const mine = (element._uploadGeneration || 0) + 1;
      element._uploadGeneration = mine;
      generation += 1;
      status.textContent = `uploading ${isVideo ? 'video' : 'image'}...`;
      status.className = 'nstate running';
      text.value = '';
      if (element._previewObjectUrl) URL.revokeObjectURL(element._previewObjectUrl);
      element._previewObjectUrl = URL.createObjectURL(chosen);
      show(element._previewObjectUrl, isVideo ? 'video' : 'image');
      const form = new FormData();
      form.append('file', chosen, chosen.name || (isVideo ? 'input.mp4' : 'clipboard.png'));
      const upload = fetch('/dev/api/scratch', {method: 'POST', body: form})
        .then(async response => {
          const data = await response.json();
          if (!response.ok || !data.url) throw new Error(`The ${isVideo ? 'video' : 'image'} upload failed`);
          if (element._uploadGeneration !== mine) return;
          text.value = data.url;
          text.dispatchEvent(new Event('change', {bubbles: true}));
          status.textContent = `${isVideo ? 'video' : 'image'} ready`;
          status.className = 'nstate done';
        }).catch(error => {
          if (element._uploadGeneration !== mine) return;
          status.textContent = error.message;
          status.className = 'nstate failed';
        }).finally(() => {
          if (pendingImageUploads.get(String(id)) === upload) pendingImageUploads.delete(String(id));
        });
      pendingImageUploads.set(String(id), upload);
      await upload;
    }
    async function acceptModel(chosen) {
      if (chosen.size > 200 * 1024 * 1024) { toast('3D files must be at most 200 MB.'); return; }
      status.textContent = 'uploading 3D model...';
      status.className = 'nstate running';
      const form = new FormData();
      form.append('file', chosen, chosen.name || 'model.glb');
      const upload = fetch('/dev/api/scratch', {method: 'POST', body: form}).then(async response => {
        const data = await response.json();
        if (!response.ok || !data.url) throw new Error('The 3D upload failed');
        text.value = data.url;
        text.dispatchEvent(new Event('change', {bubbles: true}));
      }).catch(error => { status.textContent = error.message; status.className = 'nstate failed'; })
        .finally(() => { if (pendingImageUploads.get(String(id)) === upload) pendingImageUploads.delete(String(id)); });
      pendingImageUploads.set(String(id), upload);
      await upload;
    }
    function acceptText(value) {
      const link = String(value || '').trim();
      if (!/^(https?:\/\/|data:(image|video)\/)/.test(link)) return false;
      text.value = link;
      text.dispatchEvent(new Event('change', {bubbles: true}));
      return true;
    }
    element._acceptImage = acceptMedia;
    element._acceptVideo = acceptMedia;
    element._acceptMedia = acceptMedia;
    element._acceptText = acceptText;
    element.tabIndex = 0;
    pick.addEventListener('click', () => file.click());
    file.addEventListener('change', event => acceptMedia(event.target.files[0]));
    element.addEventListener('dragover', event => event.preventDefault());
    element.addEventListener('drop', event => {
      event.preventDefault();
      const dropped = [...event.dataTransfer.files].find(item => /^(image|video)\//.test(item.type) || isModelFile(item));
      if (dropped) { acceptMedia(dropped); return; }
      acceptText(event.dataTransfer.getData('text/uri-list') || event.dataTransfer.getData('text/plain'));
    });
    let timer = null;
    // Only links and files belong here. Copied nodes (AUTORIG_NODES_V1…) or
    // stray text pasted into the field used to become the node's "picture"
    // and every consumer failed with "Provide image_url" (2026-09-27).
    text.addEventListener('paste', event => {
      const pasted = event.clipboardData ? event.clipboardData.getData('text/plain') : '';
      if (/^AUTORIG_NODES_V1:/.test(pasted)) {
        event.preventDefault();
        toast('Those are copied nodes, not a link: click the empty canvas and press Ctrl+V to paste them.');
      } else if (pasted && !/^\s*(https?:\/\/|data:(image|video)\/)/.test(pasted)) {
        event.preventDefault();
        toast('Media in takes a link (http…), a file or a pasted picture.');
      }
    });
    text.addEventListener('change', refresh);
    let lastValue = text.value.trim();
    text.addEventListener('change', () => {
      const value = text.value.trim();
      if (value === lastValue) return;
      lastValue = value;
      invalidateNodeAndDownstream(id);
    });
    text.addEventListener('input', () => { clearTimeout(timer); timer = setTimeout(refresh, 250); });
    refresh();
  }

  function wireInputNode(id, entityType) {
    const element = nodeElement(id);
    if (element && entityType === 'avatar') {
      const select = element.querySelector('[data-value]');
      const state = element.querySelector('.nstate');
      const preview = element.querySelector('[data-preview]');
      const update = async () => {
        if (!select.value) { preview.hidden = true; return; }
        const [avatarId, version] = select.value.split('@');
        try {
          const response = await fetch('/api/ai/avatars/' + encodeURIComponent(avatarId) + (version ? '?version=' + encodeURIComponent(version) : ''));
          const data = await response.json();
          if (!response.ok || !data.avatar_object) throw new Error('Avatar is unavailable in this account');
          const avatar = data.avatar_object;
          const pinned = avatar.avatar_id + '@' + avatar.version;
          const existingOption = Array.from(select.options).find(item => item.value === pinned);
          if (existingOption) existingOption.textContent = avatar.display_name + ' · v' + avatar.version;
          else select.add(new Option(avatar.display_name + ' · v' + avatar.version, pinned));
          select.value = pinned;
          const ref = avatar.references.find(item => item.media_type === 'image' && item.role === 'face') || avatar.references.find(item => item.media_type === 'image');
          preview.hidden = !ref;
          if (ref) preview.src = ref.canonical_url;
          markResolution(element.querySelector('.ninput'), preview);
          state.textContent = 'Saved character · version ' + avatar.version;
          state.className = 'nstate done';
        } catch (error) { state.textContent = error.message; state.className = 'nstate failed'; }
      };
      select.addEventListener('change', update);
      preview.addEventListener('click', () => { if (!preview.hidden) openPreview('image', preview.src); });
      fetch('/api/ai/avatars').then(response => response.json()).then(data => {
        for (const item of data.avatars_array || []) {
          const key = item.avatar_id + '@' + item.current_version;
          const existingOption = Array.from(select.options).find(option => option.value === key);
          if (existingOption) existingOption.textContent = item.display_name + ' · v' + item.current_version;
          else select.add(new Option(item.display_name + ' · v' + item.current_version, key));
        }
        update();
      }).catch(() => { state.textContent = 'Could not load Avatars'; });
      return;
    }
    if (element && entityType === 'media') { wireMediaNode(id, element); return; }
    if (!element || !['image', 'video'].includes(entityType)) return;
    const isVideo = entityType === 'video';
    const file = element.querySelector('[data-file]');
    const pick = element.querySelector('[data-pick]');
    const preview = element.querySelector('[data-preview]');
    const text = element.querySelector('[data-value]');
    preview.classList.add('preview-expandable');
    preview.title = 'Click to enlarge';
    preview.addEventListener('click', event => {
      event.stopPropagation();
      if (preview.src) openPreview(isVideo ? 'video' : 'image', preview.src);
    });
    const previewHost = element.querySelector('.ninput');
    markResolution(previewHost, preview);
    if (/^(https?:\/\/|data:image\/)/.test(text.value.trim())) {
      preview.src = text.value.trim();
      preview.hidden = false;
      if (isVideo) preview.play().catch(() => {});
      markResolution(previewHost, preview);
    }
    pick.addEventListener('click', () => file.click());
    async function acceptMedia(chosen) {
      const expected = isVideo ? 'video/' : 'image/';
      if (!chosen || !chosen.type.startsWith(expected)) return;
      const limit = (isVideo ? 100 : 12) * 1024 * 1024;
      if (chosen.size > limit) {
        toast(`${isVideo ? 'Videos' : 'Images'} must be at most ${isVideo ? 100 : 12} MB.`);
        return;
      }
      const generation = (element._uploadGeneration || 0) + 1;
      element._uploadGeneration = generation;
      const status = element.querySelector('.nstate');
      status.textContent = `uploading ${isVideo ? 'video' : 'image'}...`;
      status.className = 'nstate running';
      text.value = '';
      if (isVideo) {
        if (element._previewObjectUrl) URL.revokeObjectURL(element._previewObjectUrl);
        element._previewObjectUrl = URL.createObjectURL(chosen);
        preview.src = element._previewObjectUrl;
        preview.hidden = false;
        markResolution(previewHost, preview);
        preview.play().catch(() => {});
      } else {
        const reader = new FileReader();
        reader.onload = () => {
          if (element._uploadGeneration !== generation) return;
          preview.src = reader.result;
          preview.hidden = false;
          markResolution(previewHost, preview);
        };
        reader.readAsDataURL(chosen);
      }
      const form = new FormData();
      form.append('file', chosen, chosen.name || (isVideo ? 'input.mp4' : 'clipboard.png'));
      const upload = fetch('/dev/api/scratch', {method: 'POST', body: form})
        .then(async response => {
          const data = await response.json();
          if (!response.ok || !data.url) throw new Error(`The ${isVideo ? 'video' : 'image'} upload failed`);
          if (element._uploadGeneration !== generation) return;
          text.value = data.url;
          text.dispatchEvent(new Event('change', {bubbles:true}));
          preview.src = data.url;
          status.textContent = `${isVideo ? 'video' : 'image'} ready`;
          status.className = 'nstate done';
        }).catch(error => {
          if (element._uploadGeneration !== generation) return;
          status.textContent = error.message;
          status.className = 'nstate failed';
        }).finally(() => {
          if (pendingImageUploads.get(String(id)) === upload) pendingImageUploads.delete(String(id));
        });
      pendingImageUploads.set(String(id), upload);
      await upload;
    }
    if (isVideo) element._acceptVideo = acceptMedia;
    else element._acceptImage = acceptMedia;
    element.tabIndex = 0;
    element.querySelector('.npick').textContent = isVideo ? 'Choose a video file' : 'Choose a file or Ctrl+V';
    file.addEventListener('change', event => acceptMedia(event.target.files[0]));
    element.addEventListener('dragover', event => event.preventDefault());
    element.addEventListener('drop', event => {
      event.preventDefault();
      acceptMedia([...event.dataTransfer.files].find(item => item.type.startsWith(isVideo ? 'video/' : 'image/')));
    });
    let previewTimer = null;
    const refreshInputPreview = () => {
      clearTimeout(previewTimer);
      if (/^https?:\/\//.test(text.value.trim())) {
        preview.src = text.value.trim();
        preview.hidden = false;
        if (isVideo) preview.play().catch(() => {});
      } else {
        if (isVideo) preview.pause();
        preview.removeAttribute('src');
        preview.hidden = true;
      }
    };
    text.addEventListener('change', refreshInputPreview);
    text.addEventListener('input', () => {
      clearTimeout(previewTimer);
      previewTimer = setTimeout(refreshInputPreview, 180);
    });
  }

  function applyParams(id, params) {
    const element = nodeElement(id);
    if (!element) return;
    Object.keys(params || {}).forEach(name => {
      const control = element.querySelector('[data-param="' + CSS.escape(name) + '"]');
      if (!control) return;
      if (['width','height'].includes(name) && control.tagName === 'SELECT' &&
          ![...control.options].some(option => option.value === String(params[name]))) {
        control.add(new Option(String(params[name]), String(params[name])));
      }
      control.value = params[name];
      const slot = element.querySelector('.mpick-slot[data-model-param="' + CSS.escape(name) + '"]');
      if (slot && slot._picker) slot._picker.value = params[name];
      const readout = element.querySelector('[data-for="' + CSS.escape(name) + '"]');
      if (readout) updateSamplingReadout(control);
    });
  }

  const loraMenuCache = new Map();

  function fillLoraStackMenu(select) {
    const node = select.closest('.drawflow-node');
    const service = node ? (meta(node.id.replace(/^node-/, '')) || {}).service : '';
    select.dataset.filled = '1';
    const cached = loraMenuCache.get(service);
    if (cached && Date.now() - cached.at > 60000) loraMenuCache.delete(service);
    if (!loraMenuCache.has(service)) {
      loraMenuCache.set(service, fetch('/api/ai/model-catalogue?service=' + encodeURIComponent(service || 'image'))
        .then(r => r.json()).then(body => (body.loras_array || []).filter(entry => entry.usable))
        .catch(() => []));
      loraMenuCache.get(service).at = Date.now();
    }
    loraMenuCache.get(service).then(loras => {
      loras.forEach(entry => {
        const stem = String(entry.file || '').replace(/\.[^.]+$/, '');
        const weight = (entry.recommended || {}).strength || 1;
        const option = new Option(`${entry.title || stem} · ${entry.base || entry.family || ''}`,
                                  `<lora:${stem}:${weight}>`);
        option.title = entry.file;
        select.add(option);
      });
    });
  }

  function readParams(id) {
    const element = nodeElement(id);
    const values = {};
    if (meta(id)?.label) values._label = meta(id).label;
    if (meta(id)?.displayMode) values._display_mode = meta(id).displayMode;
    if (meta(id)?.nodeSize) values._node_size = Object.assign({}, meta(id).nodeSize);
    if (typeof meta(id)?.followInputSize === 'boolean') {
      values._follow_input_size = meta(id).followInputSize;
      values._size_auto = meta(id).followInputSize;
    }
    if (typeof meta(id)?.framesAuto === 'boolean') values._frames_auto = meta(id).framesAuto;
    if (meta(id)?.disabled) values._disabled = true;
    if (meta(id)?.x9) values._x9 = xnCount(meta(id).x9);
    if (meta(id)?.when) values._when = meta(id).when;
    if (meta(id)?.chainNext) values._chain_next = meta(id).chainNext;
    if (systemPromptService(id)) values._system_prompt = systemPromptOf(id);
    if (!element) return values;
    element.querySelectorAll('[data-param]').forEach(control => {
      const raw = control.value;
      values[control.dataset.param] =
        (control.type === 'range' || control.type === 'number') ? Number(raw) : raw;
    });
    return values;
  }

  /* ------------------------------------------------------------- bypassing */

  /**
   * A node that stays on the canvas but is not run.
   *
   * Deleting a step to try the composition without it costs the wiring, and
   * the wiring is the expensive part to rebuild. Bypass keeps the node, its
   * settings and every wire attached to it, and takes it out of the run: the
   * node is dimmed, and everything downstream of it is reported as skipped
   * rather than started and failed, because a step whose input never arrives
   * did not fail — it was never asked.
   *
   * The flag rides in `params._disabled` so it goes wherever the node goes:
   * saved links, copy and paste, and the graph agent's edits.
   */
  function isBypassed(id) {
    const item = meta(id);
    return !!(item && item.disabled);
  }

  function applyBypass(id, disabled) {
    const item = meta(id);
    const element = nodeElement(id);
    if (!item || !element) return false;
    item.disabled = !!disabled;
    element.classList.toggle('bypassed', !!disabled);
    // Drawflow wraps the node body in `.drawflow_content_node`, so the header
    // is a descendant of the node element rather than a child of it.
    const head = element.querySelector('.nhead');
    let tag = head && head.querySelector('.nbypass');
    if (disabled && head && !tag) {
      tag = document.createElement('em');
      tag.className = 'nbypass';
      tag.textContent = 'bypassed';
      const heading = head.querySelector('b');
      head.insertBefore(tag, heading ? heading.nextSibling : head.firstChild);
    }
    if (!disabled && tag) tag.remove();
    return true;
  }

  /** Ctrl+P and the context menu both land here. */
  function toggleBypass(ids) {
    const list = [...new Set((ids || []).map(String))].filter(id => meta(id) && nodeElement(id));
    if (!list.length) {
      toast('Select a node first — B (or Ctrl+B) then takes it out of the run.');
      return false;
    }
    // A mixed selection is bypassed as a whole; a fully bypassed one comes back.
    const enable = list.every(isBypassed);
    list.forEach(id => { applyBypass(id, !enable); invalidateNodeAndDownstream(id); });
    const count = list.length + (list.length === 1 ? ' node' : ' nodes');
    toast(enable
      ? count + ' back in the run.'
      : count + ' bypassed — Render will skip it and everything that needs it.');
    return true;
  }

  /* ------------------------------------------------------ branch isolation */

  /** Every node the given one reads from, itself included. */
  function upstreamOf(id) {
    const data = editor.export().drawflow.Home.data;
    const seen = new Set();
    const queue = [String(id)];
    while (queue.length) {
      const current = queue.pop();
      if (seen.has(current) || !data[current]) continue;
      seen.add(current);
      Object.values(data[current].inputs || {}).forEach(input =>
        (input.connections || []).forEach(connection => queue.push(String(connection.node))));
    }
    return seen;
  }

  function paintIsolation() {
    let banner = document.getElementById('isolation-banner');
    document.querySelectorAll('#canvas .niso').forEach(button =>
      button.classList.toggle('on', !!isolation && button.dataset.node === String(isolation.target)));
    if (!isolation) { if (banner) banner.remove(); return; }
    if (!banner) {
      banner = document.createElement('div');
      banner.id = 'isolation-banner';
      banner.style.cssText = 'position:absolute;bottom:14px;left:50%;transform:translateX(-50%);z-index:20;' +
        'background:#7c3aed;color:#fff;padding:6px 12px;border-radius:8px;font:600 13px system-ui;cursor:pointer;' +
        'box-shadow:0 2px 10px rgba(0,0,0,.35)';
      banner.title = 'Click, or press I (or Ctrl+I), to restore every node';
      banner.addEventListener('click', () => toggleIsolation());
      const host = document.getElementById('canvas');
      (host && host.parentElement ? host.parentElement : document.body).appendChild(banner);
    }
    const item = meta(isolation.target) || {};
    const element = nodeElement(isolation.target);
    const heading = element && element.querySelector('.nhead b');
    const name = item.label || (heading && heading.textContent) || ('node ' + isolation.target);
    banner.textContent = 'Isolated: ' + name + ' — I or Ctrl+I (or click) to restore';
  }

  function restoreIsolation(quiet) {
    if (!isolation) return false;
    Object.entries(isolation.prior || {}).forEach(([id, wasBypassed]) => {
      if (!meta(id) || !nodeElement(id)) return;
      if (isBypassed(id) !== !!wasBypassed) { applyBypass(id, !!wasBypassed); invalidateNodeAndDownstream(id); }
    });
    isolation = null;
    paintIsolation();
    if (!quiet) toast('Isolation lifted — every node is back as it was.');
    return true;
  }

  /**
   * Ctrl+I on a selected node: bypass everything that is not upstream of it,
   * so Render computes that branch only. Again (or the banner) restores each
   * node's own earlier state, including nodes that were bypassed before.
   */
  function toggleIsolation(targetId) {
    const target = targetId != null ? String(targetId) : null;
    if (isolation && (!target || target === String(isolation.target))) return restoreIsolation();
    if (!target || !meta(target) || !nodeElement(target)) {
      toast('Select a node first — I (or Ctrl+I) then isolates its branch.');
      return false;
    }
    if (isolation) restoreIsolation(true);
    const keep = upstreamOf(target);
    const prior = {};
    nodeMeta.forEach((item, id) => { if (item) prior[String(id)] = !!item.disabled; });
    Object.keys(prior).forEach(id => {
      if (!keep.has(id) && !prior[id]) { applyBypass(id, true); invalidateNodeAndDownstream(id); }
      // Everything the target needs runs, even if it was bypassed before;
      // restoring puts it back as it was.
      if (keep.has(id) && prior[id]) { applyBypass(id, false); invalidateNodeAndDownstream(id); }
    });
    isolation = {target, prior};
    paintIsolation();
    toast('Branch isolated: ' + keep.size + ' node(s) will run. I or Ctrl+I restores.');
    return true;
  }

  /** Ids selected on the canvas (the groups module owns selection). */
  function selectedIds() {
    if (nodeGroups && nodeGroups.selected && nodeGroups.selected.size) return [...nodeGroups.selected].map(String);
    const element = document.querySelector('#canvas .drawflow-node.selected');
    return element && element.id ? [element.id.replace(/^node-/, '')] : [];
  }

  function selectedNodeId() {
    const ids = selectedIds();
    if (ids.length === 1) return ids[0];
    const element = document.querySelector('#canvas .drawflow-node.selected');
    if (element && element.id) return element.id.replace(/^node-/, '');
    return editor && editor.node_selected && editor.node_selected.id
      ? String(editor.node_selected.id).replace(/^node-/, '') : null;
  }

  function addIsolateButton(id) {
    const element = nodeElement(id);
    const head = element && element.querySelector('.nhead');
    if (!head || head.querySelector('.niso')) return;
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'niso';
    button.dataset.node = String(id);
    button.textContent = '◎';
    button.title = 'Isolate this branch: run only what this node needs (I or Ctrl+I)';
    button.setAttribute('aria-label', 'Isolate branch');
    button.style.cssText = 'margin-left:4px;border:0;background:transparent;color:inherit;cursor:pointer;font-size:13px;padding:0 3px;opacity:.75';
    button.addEventListener('mousedown', event => event.stopPropagation());
    button.addEventListener('click', event => { event.stopPropagation(); toggleIsolation(id); });
    head.appendChild(button);
  }

  /**
   * Node hotkeys, on window in the capture phase so nothing on the page sees
   * them first. Plain letters work everywhere (no browser or extension owns
   * them): I isolate, B or M bypass. Ctrl+I / Ctrl+B / Ctrl+M / Ctrl+P too.
   * Ignored while typing.
   */
  const HOTKEYS = {isolate: 'I or Ctrl+I', bypass: 'B / M or Ctrl+B / Ctrl+P', render: 'Space', reseed: 'R: new seed + render, Shift+R: new seed only'};
  function typingIn(target) {
    return !!(target && ((/^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName || '') && !target.readOnly) ||
      target.isContentEditable || (target.closest && target.closest('dialog, .mpick-panel'))));
  }
  // By physical key (event.code), so a Russian layout works the same (2026-09-27).
  function hotkeyAction(event) {
    if (event.altKey) return null;
    const code = String(event.code || '');
    const command = event.ctrlKey || event.metaKey;
    if (code === 'Space' && !command && !event.shiftKey) return 'render';
    if (code === 'KeyR' && !command) return event.shiftKey ? 'reseed' : 'reseed-run';
    if (event.shiftKey) return null;
    if (code === 'KeyI') return 'isolate';
    if (code === 'KeyB' || code === 'KeyM') return 'bypass';
    if (code === 'KeyP' && command) return 'bypass';
    return null;
  }

  /** A new random seed on every selected node that has one (X9 base seed too). */
  function reseedSelected() {
    const changed = [];
    selectedIds().forEach(id => {
      const element = nodeElement(id);
      const field = element && element.querySelector('[data-param="seed"]');
      if (!field || field.disabled || field.readOnly) return;
      const top = Math.min(Number(field.max) || 2147483647, 2147483647);
      field.value = String(1 + Math.floor(Math.random() * (top - 1)));
      field.dispatchEvent(new Event('input', {bubbles: true}));
      field.dispatchEvent(new Event('change', {bubbles: true}));
      changed.push(id);
    });
    return changed;
  }
  window.addEventListener('keydown', event => {
    if (!document.getElementById('canvas')) return;
    const action = hotkeyAction(event);
    if (!action) return;
    if (window.AILightbox && window.AILightbox.isOpen()) return;
    if (typingIn(event.target) || typingIn(document.activeElement)) {
      // Ctrl+P must still never open the print dialog on this page.
      if (action === 'bypass' && (event.ctrlKey || event.metaKey)) event.preventDefault();
      return;
    }
    // In a lightbox or dialog, Space and R keep their own meaning (play/pause).
    if ((action === 'render' || action.startsWith('reseed')) && document.querySelector('dialog[open]')) return;
    if (action === 'render' && event.target && event.target.closest && event.target.closest('button, a, video, audio')) return;
    event.preventDefault();
    event.stopImmediatePropagation();
    if (action === 'render') {
      const run = document.getElementById('run');
      if (run && !run.disabled) run.click();
      return;
    }
    if (action.startsWith('reseed')) {
      const changed = reseedSelected();
      if (!changed.length) { toast('Select nodes with a seed first (R gives them new seeds).'); return; }
      if (action === 'reseed') { toast('New seed on ' + changed.length + ' node' + (changed.length === 1 ? '' : 's') + ' (Shift+R: not queued).'); return; }
      toast('New seed on ' + changed.length + ' node' + (changed.length === 1 ? '' : 's') + ' — queued.');
      runGraph(true);
      return;
    }
    if (action === 'isolate') {
      const id = selectedNodeId();
      if (isolation && (!id || id === String(isolation.target))) toggleIsolation();
      else toggleIsolation(id);
    } else {
      toggleBypass(selectedIds());
    }
    paintQuickbar();
  }, true);

  /* ------------------------------------------------------- media throttle */

  /**
   * A graph of 25 nodes holds dozens of looping clips and full-size pictures.
   * Only clips that are on screen and big enough to see play; pictures decode
   * lazily and off the main thread (2026-09-27, owner: node actions slow).
   */
  function installMediaThrottle(canvas) {
    if (!canvas || typeof IntersectionObserver === 'undefined') return;
    const visible = new WeakMap();
    const worth = video => {
      const rect = video.getBoundingClientRect();
      return visible.get(video) && rect.width >= 80 && !document.hidden;
    };
    const apply = video => {
      if (worth(video)) { if (video.paused) video.play().catch(() => {}); }
      else if (!video.paused) video.pause();
    };
    const io = new IntersectionObserver(entries => entries.forEach(entry => {
      visible.set(entry.target, entry.isIntersecting);
      if (entry.isIntersecting && entry.target.preload === 'none') entry.target.preload = 'metadata';
      apply(entry.target);
    }), {threshold: 0.2});
    const prep = element => {
      if (element.tagName === 'IMG') {
        if (element.loading !== 'lazy') element.loading = 'lazy';
        element.decoding = 'async';
      } else if (element.tagName === 'VIDEO' && !element._throttled) {
        element._throttled = true;
        // Nothing is fetched for a clip nobody can see (63 clips on one graph
        // made ~450 media requests while it opened, 2026-09-28).
        element.preload = 'none';
        element.removeAttribute('autoplay');
        element.autoplay = false;
        // Code that calls play() on a new source must not wake a clip nobody sees.
        element.addEventListener('play', () => { if (!worth(element)) element.pause(); });
        io.observe(element);
      }
    };
    canvas.querySelectorAll('img, video').forEach(prep);
    new MutationObserver(records => records.forEach(record => record.addedNodes.forEach(node => {
      if (node.nodeType !== 1) return;
      if (node.tagName === 'IMG' || node.tagName === 'VIDEO') prep(node);
      if (node.querySelectorAll) node.querySelectorAll('img, video').forEach(prep);
    }))).observe(canvas, {childList: true, subtree: true});
    let timer = null;
    const recheck = () => { clearTimeout(timer); timer = setTimeout(() => canvas.querySelectorAll('video').forEach(apply), 200); };
    document.addEventListener('visibilitychange', recheck);
    if (editor && typeof editor.on === 'function') editor.on('zoom', recheck);
  }

  /* ------------------------------------------------------------------- X9 */

  /**
   * X9 (owner, 2026-09-27): one Render runs an image or video node with nine
   * seeds in parallel. The grid shows all nine; the cell last opened in the
   * lightbox is the node's output. An X9 node fed by an X9 node pairs them:
   * picture i -> clip i.
   */
  const X9_SERVICES = new Set(['image', 'qwen_image', 'video', 'video_control']);
  const x9Active = new Map();
  // Variants per Render: X1 is off; the saved `_x9` is the count (legacy true = 9).
  const XN_STEPS = [0, 3, 5, 9];
  function xnCount(value) {
    if (value === true) return 9;
    const n = Math.round(Number(value) || 0);
    return n > 1 ? Math.min(9, n) : 0;
  }
  // Cell marks (the same marks the shot lists use, owner 2026-10-01): green
  // ring turning = a worker renders it, orange clock = waiting its turn.
  const XN_ART = {
    running: '<svg viewBox="0 0 24 24" fill="none" stroke-width="2.4" stroke-linecap="round">' +
      '<circle cx="12" cy="12" r="9" stroke="rgba(34,197,94,.22)"/>' +
      '<path class="nx9-turn" d="M21 12a9 9 0 0 0-9-9" stroke="#22c55e"/></svg>',
    queued: '<svg viewBox="0 0 24 24" fill="none" stroke-width="2" stroke-linecap="round">' +
      '<circle cx="12" cy="12" r="9" stroke="rgba(245,158,11,.55)"/>' +
      '<path class="nx9-hand" d="M12 12V6.6" stroke="#f59e0b"/>' +
      '<path d="M12 12h3.6" stroke="rgba(245,158,11,.7)"/></svg>',
    error: '<svg viewBox="0 0 24 24" fill="none" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">' +
      '<path d="M12 4.5 21 20H3z" stroke="#fb7185"/><path d="M12 10v4.4" stroke="#fb7185"/>' +
      '<circle cx="12" cy="17.2" r="1.05" fill="#fb7185" stroke="none"/></svg>'
  };
  (function xnStyles() {
    if (typeof document === 'undefined' || document.getElementById('nx9-style')) return;
    const style = document.createElement('style');
    style.id = 'nx9-style';
    style.textContent = '@keyframes nx9spin { to { transform: rotate(360deg); } }' +
      '.nx9-turn { transform-origin: 12px 12px; animation: nx9spin 1.1s linear infinite; }' +
      '.nx9-hand { transform-origin: 12px 12px; animation: nx9spin 3.2s steps(12, end) infinite; }' +
      '.nx9-art { position:absolute; inset:0 0 14px 0; display:flex; align-items:center; justify-content:center; pointer-events:none; }' +
      '.nx9-art svg { width:42%; max-width:30px; min-width:14px; height:auto; overflow:visible; }' +
      '.nx9-note { position:absolute; left:2px; right:2px; bottom:7px; text-align:center; font:700 8px system-ui;' +
      ' white-space:nowrap; overflow:hidden; text-overflow:ellipsis; pointer-events:none; }' +
      '.nx9-bar { position:absolute; left:4px; right:4px; bottom:3px; height:3px; border-radius:2px;' +
      ' background:rgba(255,255,255,.12); overflow:hidden; pointer-events:none; }' +
      '.nx9-bar i { display:block; height:100%; width:3%; background:#22c55e; transition:width .9s linear; }' +
      '.nx9-badge-swap { animation: nx9swap .28s ease-out; }' +
      '@keyframes nx9swap { 0% { transform: translateY(-70%); opacity: 0; } 100% { transform: none; opacity: 1; } }';
    document.head.appendChild(style);
  })();
  // A rendering cell's bar: the service's measured median from the moment the
  // worker took it, easing toward 95% (the same estimate a single node shows).
  const xnTypical = {};
  function xnTimingService(serviceId) {
    return serviceId === 'video_control' ? 'video' : serviceId;
  }
  function xnProgress(cell, serviceId) {
    const since = Number(cell.activeSince) || 0;
    if (!since) return 3;
    const floor = 3;
    const typical = xnTypical[xnTimingService(serviceId)] || 0;
    const scale = typical || 30;
    const elapsed = Math.max(0, Date.now() / 1000 - since);
    return Math.max(floor, Math.min(95, (1 - Math.exp(-elapsed / (scale * 0.65))) * 95));
  }
  function xnLoadTypical(serviceId) {
    const key = xnTimingService(serviceId);
    if (xnTypical[key] || !window.AIEntities || !window.AIEntities.getFleet) return;
    window.AIEntities.getFleet().then(data => {
      const service = ((data || {}).services_object || {})[key] || {};
      if (service.median_seconds_float) xnTypical[key] = service.median_seconds_float;
    }).catch(() => {});
  }
  const xnTickers = new Map();
  function xnTick(id) {
    if (xnTickers.has(String(id))) return;
    const timer = setInterval(() => {
      const record = x9Record(id);
      const element = nodeElement(id);
      const node = meta(id) || {};
      if (!record || !element || !record.x9.some(cell => cell.status === 'running')) {
        clearInterval(timer); xnTickers.delete(String(id)); return;
      }
      element.querySelectorAll('.nx9cell').forEach((box, index) => {
        const cell = record.x9[index];
        const fill = box.querySelector('.nx9-bar i');
        if (cell && fill) fill.style.width = xnProgress(cell, node.service || '').toFixed(1) + '%';
      });
    }, 1000);
    xnTickers.set(String(id), timer);
  }

  function addX9Button(id, on) {
    const element = nodeElement(id);
    const head = element && element.querySelector('.nhead');
    const item = meta(id);
    if (!head || !item || head.querySelector('.nx9')) return;
    item.x9 = xnCount(on);
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'nx9';
    button.title = 'Variants per Render: click to cycle X1 (off) → X3 → X5 → X9. Seeds run in parallel; ' +
      'the cell you open last is the output';
    const face = document.createElement('span');
    face.style.cssText = 'display:inline-block';
    button.appendChild(face);
    const paint = () => {
      face.textContent = 'X' + (item.x9 || 1);
      button.style.cssText = 'margin-left:4px;border:1px solid rgba(255,255,255,.25);border-radius:6px;cursor:pointer;overflow:hidden;' +
        'font:700 10px system-ui;padding:1px 5px;min-width:26px;' + (item.x9 ? 'background:#f59e0b;color:#111;border-color:#f59e0b' : 'background:transparent;color:inherit;opacity:.7');
    };
    paint();
    ['mousedown', 'pointerdown', 'touchstart', 'dblclick'].forEach(type => button.addEventListener(type, event => event.stopPropagation()));
    button.addEventListener('click', event => {
      event.stopPropagation();
      const at = XN_STEPS.indexOf(item.x9);
      item.x9 = XN_STEPS[(at + 1) % XN_STEPS.length];
      paint();
      // Carousel: the new count slides in from above.
      face.classList.remove('nx9-badge-swap'); void face.offsetWidth; face.classList.add('nx9-badge-swap');
      invalidateNodeAndDownstream(id);
      toast(item.x9 ? 'X' + item.x9 + ': the next Render makes ' + item.x9 + ' variants.' : 'X1: one render (variants off).');
    });
    head.appendChild(button);
  }

  function x9Record(id) {
    const record = runState.get(String(id));
    return record && Array.isArray(record.x9) && record.x9.length ? record : null;
  }

  function x9Pick(record) {
    if (!record) return -1;
    if (record.pick >= 0 && record.x9[record.pick] && record.x9[record.pick].value) return record.pick;
    return record.x9.findIndex(cell => cell.status === 'done' && cell.value);
  }

  function paintX9(id) {
    const element = nodeElement(id);
    const record = x9Record(id);
    if (!element || !record) return;
    const host = element.querySelector('.nout');
    if (!host) return;
    const params = readParams(id);
    const w = Number(params.width) || 16, h = Number(params.height) || 9;
    const portrait = h > w;
    const pick = x9Pick(record);
    let grid = host.querySelector(':scope > .nx9grid');
    if (!grid) {
      host.innerHTML = '';
      grid = document.createElement('div');
      grid.className = 'nx9grid';
      host.appendChild(grid);
    }
    const columns = Math.min(3, record.x9.length) || 3;
    grid.style.cssText = 'display:grid;grid-template-columns:repeat(' + columns + ',1fr);gap:3px;margin:0 auto;' +
      'width:100%;max-width:' + (portrait ? 220 : 330) + 'px';
    grid.innerHTML = '';
    record.x9.forEach((cell, index) => {
      const box = document.createElement('div');
      box.className = 'nx9cell';
      box.style.cssText = 'position:relative;aspect-ratio:' + w + '/' + h + ';border-radius:4px;overflow:hidden;cursor:pointer;' +
        'background:rgba(255,255,255,.06);outline:' + (index === pick ? '2px solid #f59e0b' : '1px solid rgba(255,255,255,.12)');
      box.title = 'Seed ' + cell.seed + ' · ' + cell.status + (cell.where ? ' · ' + cell.where : '') +
        (cell.error ? ': ' + cell.error : '') + ' — click to open';
      if (cell.status === 'done' && cell.value) {
        const media = document.createElement(looksLikeVideo(cell.value) ? 'video' : 'img');
        media.src = media.tagName === 'IMG' && /^https:\/\/(autorig\.online|image\.civitai\.)/.test(cell.value)
          ? '/api/ai/thumb?w=240&url=' + encodeURIComponent(cell.value) : cell.value;
        media.style.cssText = 'width:100%;height:100%;object-fit:cover;display:block';
        if (media.tagName === 'VIDEO') { media.muted = true; media.loop = true; media.preload = 'metadata'; media.playsInline = true; }
        else { media.loading = 'lazy'; media.decoding = 'async'; media.alt = 'Seed ' + cell.seed; }
        box.appendChild(media);
      } else {
        // A mark, not a word (owner 2026-10-01); the tooltip spells it out.
        const kind = cell.status === 'error' ? 'error' : cell.status === 'running' ? 'running' : 'queued';
        const mark = document.createElement('div');
        mark.className = 'nx9-art';
        mark.innerHTML = XN_ART[kind];
        box.appendChild(mark);
        const note = document.createElement('span');
        note.className = 'nx9-note';
        note.textContent = kind === 'error' ? 'error' : cell.where || (kind === 'running' ? 'rendering' : 'queued');
        note.style.color = kind === 'error' ? '#fb7185' : kind === 'running' ? '#86efac' : '#fbbf24';
        box.appendChild(note);
        if (kind === 'running') {
          const bar = document.createElement('div');
          bar.className = 'nx9-bar';
          const fill = document.createElement('i');
          fill.style.width = xnProgress(cell, (meta(id) || {}).service || '').toFixed(1) + '%';
          bar.appendChild(fill);
          box.appendChild(bar);
        }
      }
      const tag = document.createElement('i');
      tag.textContent = String(index + 1);
      tag.style.cssText = 'position:absolute;left:3px;top:2px;font:600 9px system-ui;font-style:normal;color:#fff;text-shadow:0 0 3px #000';
      box.appendChild(tag);
      ['mousedown', 'pointerdown'].forEach(type => box.addEventListener(type, event => event.stopPropagation()));
      box.addEventListener('click', event => { event.stopPropagation(); openX9Lightbox(id, index); });
      grid.appendChild(box);
    });
    xnAfterPaint(id);
  }

  function xnAfterPaint(id) {
    const record = x9Record(id);
    if (record && record.x9.some(cell => cell.status === 'running')) {
      xnLoadTypical((meta(id) || {}).service || '');
      xnTick(id);
    }
  }

  /** The chosen cell becomes the node's output; nodes downstream re-run on it. */
  function setX9Pick(id, index) {
    const record = x9Record(id);
    if (!record || !record.x9[index] || record.x9[index].status !== 'done') return;
    if (record.pick === index && record.value === record.x9[index].value) return;
    record.pick = index;
    record.value = record.x9[index].value;
    recordResult(id, record);
    continuableResults.set(String(id), {type: record.type, value: record.value, outputs: null, task_id: ''});
    paintX9(id);
    const graph = graphFromCanvas();
    // An X9 node downstream used all nine (cell i -> cell i), so a new pick
    // changes nothing for it; a normal node reads the pick and must re-run.
    graph.links.filter(link => String(link.from) === String(id) && !(meta(link.to) || {}).x9)
      .forEach(link => invalidateNodeAndDownstream(link.to));
  }

  function openX9Lightbox(id, start) {
    if (!x9Record(id)) return;
    const node = String(id);
    const useCell = index => {
      setX9Pick(node, index);
      // The node's Seed becomes that cell's seed (owner, 2026-09-27): with
      // X9 off the same render is reproduced from the cache; with X9 on
      // the next set starts from it. Set quietly: nothing is re-rendered.
      const record = x9Record(node);
      const cell = record && record.x9[index];
      const field = nodeElement(node) && nodeElement(node).querySelector('[data-param="seed"]');
      if (cell && field && cell.seed) {
        field.dataset.silentUpdate = 'yes';
        field.value = String(cell.seed);
        field.dispatchEvent(new Event('input', {bubbles: true}));
        field.dispatchEvent(new Event('change', {bubbles: true}));
        delete field.dataset.silentUpdate;
      }
      toast('Cell ' + (index + 1) + ' is the output' + (cell && cell.seed ? '; Seed set to ' + cell.seed + '.' : '.'));
    };
    window.AILightbox.open({
      kind: 'x9', start,
      count: () => { const r = x9Record(node); return r ? r.x9.length : 0; },
      item: index => {
        const record = x9Record(node);
        const cell = record && record.x9[index];
        if (!cell) return {};
        return {url: cell.value, status: cell.status === 'done' ? 'done' : cell.status, seed: cell.seed, error: cell.error,
                used: x9Pick(record) === index, info: nodeInfo(node, cell.params_used)};
      },
      title: index => { const r = x9Record(node); const n = r ? r.x9.length : 9;
        return 'X' + n + ' · ' + ((meta(node) || {}).title || 'node') + ' · cell ' + (index + 1) + ' / ' + n; },
      actions: {use: useCell, useTip: 'Use this cell as the node output',
        post: index => { const r = x9Record(node); const cell = r && r.x9[index]; openCivitaiDialog(node, cell && cell.value); },
        postLater: index => { const r = x9Record(node); const cell = r && r.x9[index]; openCivitaiDialog(node, cell && cell.value, true); },
        postHidden: index => { const r = x9Record(node); const cell = r && r.x9[index]; return !cell || cell.status !== 'done' || !CIV_MEDIA.test(String(cell.value || '')); },
        usePrompt: (index, prompt) => usePromptIn(node, prompt), openNode: () => openNode(node)},
      // The last cell looked at is the node's output (owner rule).
      onShow: index => { const r = x9Record(node); if (r && r.x9[index] && r.x9[index].status === 'done') setX9Pick(node, index); }
    });
  }

  /** Nine seeds of one node, in parallel; `fan` pairs cell i with upstream cell i. */
  async function runX9(id, node, resolved, fan, params, epoch, keepDone) {
    const runner = runnerFor(node.service);
    const element = nodeElement(id);
    const state = element && element.querySelector('.nstate');
    const base = Number(params.seed) > 0 ? Number(params.seed) : (aliveSeed(id) || Math.floor(Math.random() * 2147483000));
    const bodies = [];
    const variants = xnCount(params._x9) || 9;
    for (let index = 0; index < variants; index += 1) {
      const inputs = {...resolved};
      Object.keys(fan).forEach(field => { if (fan[field][index]) inputs[field] = fan[field][index]; });
      bodies.push(bodyFor(node.service, inputs, {...params, seed: base + index}));
    }
    const signature = stableJson({x9: bodies.map(body => ({...body, seed: Number(params.seed) > 0 ? body.seed : 0}))});
    const previous = x9Record(id);
    if (keepDone && previous && previous.x9sig === signature && previous.x9.every(cell => cell.status === 'done')) {
      paintX9(id);
      if (state) { state.textContent = 'continued · X' + previous.x9.length; state.className = 'nstate done'; }
      return {type: previous.type, value: previous.value, x9: previous.x9.map(cell => cell.value)};
    }
    const cells = bodies.map(body => ({seed: body.seed, status: 'queued', value: '', error: ''}));
    // A Continue (or auto-complete) of the same nine keeps the cells that
    // finished and renders only the others (2026-09-29).
    if (keepDone && previous && previous.x9sig === signature && Array.isArray(previous.x9)) {
      previous.x9.forEach((cell, index) => {
        if (cells[index] && cell && cell.status === 'done' && cell.value) cells[index] = {...cell};
      });
    }
    const mine = {signature, tasks: [], baseSeed: base};
    const older = x9Active.get(String(id));
    // The older set is cancelled only after this one is on the farm, and never a task
    // this set reuses: the farm hands an identical body (same seed) its running task,
    // so X9 -> X3 used to cancel its own cell 1 (owner 2026-10-01).
    const olderTasks = older && older.signature !== signature ? older.tasks.slice() : [];
    let pendingSubmits = cells.filter(cell => cell.status !== 'done').length;
    const submitted = () => {
      pendingSubmits -= 1;
      if (pendingSubmits > 0 || !olderTasks.length) return;
      const keep = new Set(mine.tasks);
      supersedeTasks(olderTasks.filter(task => !keep.has(task)));
    };
    if (!pendingSubmits && olderTasks.length) supersedeTasks(olderTasks);
    x9Active.set(String(id), mine);
    const current = () => x9Active.get(String(id)) === mine;
    const record = {status: 'running', type: runnerType(runner, ''), value: '', x9: cells,
                    pick: previous ? previous.pick : -1, x9sig: signature, started_at: Date.now() / 1000};
    runState.set(String(id), record);
    paintX9(id);
    const report = () => {
      if (epoch !== canvasEpoch || !nodeElement(id) || !current()) return;
      const done = cells.filter(cell => cell.status === 'done').length;
      const failed = cells.filter(cell => cell.status === 'error').length;
      const running = cells.filter(cell => cell.status === 'running').length;
      const waiting = cells.filter(cell => cell.status === 'queued').length;
      if (state) {
        state.textContent = 'X' + cells.length + ' · ' + done + '/' + cells.length + ' done' + (running ? ' · ' + running + ' rendering' : '') +
          (waiting ? ' · ' + waiting + ' queued' : '') + (failed ? ' · ' + failed + ' failed' : '');
        state.className = 'nstate running';
      }
      paintX9(id);
    };
    await Promise.all(bodies.map(async (body, index) => {
      const cell = cells[index];
      if (cell.status === 'done') return;
      const post = body._post_upscale;
      delete body._post_upscale;
      try {
        let value = '';
        for (let round = 0; ; round += 1) {
          let accepted;
          try { accepted = await submitJson(runner.api, body, undefined, {nodeId: id}); }
          catch (error) { if (round === 0) submitted(); throw error; }
          if (accepted.task_id_string) mine.tasks.push(accepted.task_id_string);
          if (round === 0) submitted();
          try { cell.params_used = paramsUsed(body, accepted); } catch (_) { /* display only */ }
          if (!current()) { cell.status = 'error'; cell.error = 'replaced by a newer render'; supersedeTasks([accepted.task_id_string]); return; }
          // Accepted is not rendering (owner 2026-10-01: "nine cannot render at
          // once"): a cell says queued, with its place in line, until the farm
          // reports that a worker took it - the same status a single run shows.
          cell.status = 'queued';
          report();
          const cellState = data => {
            if (!current()) return;
            const status = String(data.status_string || data.status || 'queued').toLowerCase();
            const active = ['rendering', 'processing', 'running', 'in_progress', 'generating', 'converting'].includes(status);
            const worker = data.node_string || data.render_server_name || '';
            const place = !active && window.AIEntities
              ? window.AIEntities.queuePlaceLabel(data.queue_position_int, data.queue_length_int) : '';
            const next = active ? 'running' : 'queued';
            const where = active ? worker : place;
            if (active && !cell.activeSince) cell.activeSince = Number(data.started_at_unix_float) || Date.now() / 1000;
            if (cell.status !== next || cell.where !== where) { cell.status = next; cell.where = where; report(); }
          };
          try {
            ({value} = splitMulti(await runner.finish(accepted, runner, cellState)));
            break;
          } catch (error) {
            // A restart wipe is final (owner rule 2026-09-28): no resubmit.
            throw error;
          }
        }
        if (post && value) value = await upscaleClip2x(value, null, id);
        if (!value) throw new Error('no result');
        cell.value = value;
        cell.status = 'done';
        delete cell.where;
        delete cell.activeSince;
        cell.type = runnerType(runner, value);
      } catch (error) {
        cell.status = 'error';
        cell.error = String(error.message || error).slice(0, 300);
      }
      report();
    }));
    if (!current()) {
      // A newer X9 for this node owns the grid now; this set is stale.
      throw new Error('replaced by a newer render');
    }
    x9Active.delete(String(id));
    const pick = x9Pick(record);
    if (pick < 0) {
      record.status = 'failed';
      record.error = 'all ' + cells.length + ' seeds failed: ' + (cells[0].error || '');
      recordResult(id, record);
      if (state) { state.textContent = record.error; state.className = 'nstate failed'; }
      throw new Error(record.error);
    }
    record.status = 'done';
    record.pick = pick;
    record.value = cells[pick].value;
    record.type = runnerType(runner, record.value);
    recordResult(id, record);
    paintX9(id);
    if (state) {
      const failed = cells.filter(cell => cell.status === 'error').length;
      state.textContent = 'done · X' + cells.length + (failed ? ' (' + failed + ' failed)' : '') + ' — click a cell to view / choose';
      state.className = 'nstate done';
    }
    return {type: record.type, value: record.value, x9: cells.map(cell => cell.value)};
  }

  /* ------------------------------------------------------- post to Civitai */

  /**
   * "Post to Civitai" on a node's output (owner only, 2026-09-27). The server
   * posts a picture with its own token (draft by default); a clip, music, or
   * any refusal comes back as a manual path: download, copy, open the page.
   */
  let civitaiAdmin = null;
  function civitaiIsAdmin() {
    if (civitaiAdmin === null) {
      civitaiAdmin = fetch('/auth/me', {credentials: 'same-origin'}).then(r => r.ok ? r.json() : null)
        .then(data => !!(data && data.user && data.user.is_admin)).catch(() => false);
    }
    return civitaiAdmin;
  }

  function nodePromptText(id) {
    const graph = graphFromCanvas();
    const link = graph.links.find(item => String(item.to) === String(id) && item.input === 'prompt');
    if (!link) return '';
    const from = graph.nodes.find(node => String(node.id) === String(link.from));
    if (from && from.kind === KIND_INPUT) return String(from.value || '');
    const record = runState.get(String(link.from));
    return record && record.value ? String(record.value) : '';
  }

  // Render outputs upstream of a node: a tool that only joins, muxes or cuts
  // renders has no prompt or model of its own; the server reads them from
  // these renders (render log), newest of the same kind first.
  function nodeSourceUrls(id) {
    const graph = graphFromCanvas();
    const seen = new Set();
    const urls = new Set();
    const stack = [String(id)];
    while (stack.length && seen.size < 200) {
      const current = stack.pop();
      if (seen.has(current)) continue;
      seen.add(current);
      const record = runState.get(current);
      if (record) {
        let text = '';
        try { text = JSON.stringify(record); } catch (error) { text = ''; }
        (text.match(/https:\/\/autorig\.online\/renderfin\/render\/[^"\s]+?\.(?:png|jpg|webp|mp4|webm)/g) || []).forEach(u => urls.add(u));
      }
      graph.links.filter(link => String(link.to) === current).forEach(link => stack.push(String(link.from)));
    }
    return [...urls].slice(0, 60);
  }

  async function nodeResources(id) {
    const params = readParams(id);
    const item = meta(id) || {};
    const files = [params.checkpoint, params.lora].filter(Boolean).map(String);
    String(params.loras || '').replace(/<lora:([^:>]+)/g, (_, name) => { files.push(name.trim()); return ''; });
    // Curated models the catalogue does not tag with a Civitai version.
    const KNOWN = {
      'z_image_turbo_fp8_e4m3fn.safetensors': [2442439, 'Z-Image Turbo'],
      'krea2_turbo_fp8_scaled.safetensors': [3091481, 'Krea 2 Turbo'],
      'qwen-image-2512-Q3_K_S.gguf': [2552908, 'Qwen-Image-2512'],
      'qwen_image_2.1_int8_convrot.safetensors': [3352534, 'Qwen Image 2.1'],
      'minimax_h3_fl2va_pruned_int8_convrot.safetensors': [3216500, 'MiniMax H3']
    };
    const known = files.filter(file => KNOWN[file]).map(file => ({model_version_id: KNOWN[file][0], name: KNOWN[file][1]}));
    if (!files.length || !window.AIEntities) return known;
    try {
      const data = await window.AIEntities.loadModels(item.service || 'image');
      const all = [].concat((data && data.checkpoints_array) || [], (data && data.loras_array) || []);
      const found = files.map(file => all.find(entry => entry.file === file || (entry.file || '').replace(/\.safetensors$/, '') === file))
        .filter(entry => entry && entry.source_version_id)
        .map(entry => ({model_version_id: Number(entry.source_version_id), name: entry.title || entry.file,
          type: String(entry.file || '') === String(params.checkpoint || '') ? 'checkpoint' : 'lora',
          weight: String(entry.file || '') === String(params.lora || '') ? Number(params.lora_strength) || 1
            : (() => { const m = new RegExp('<lora:' + String(entry.file || '').replace(/\\.safetensors$/, '').replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + ':([-0-9.]+)').exec(String(params.loras || '')); return m ? Number(m[1]) : undefined; })()}));
      return known.concat(found.filter(item => !known.some(k => k.model_version_id === item.model_version_id)));
    } catch (error) { return known; }
  }

  const CIV_MEDIA = /^https?:\/\/[^\s"]+\.(png|jpe?g|webp|mp4|webm|mov|m4v)(\?[^\s"]*)?$/i;
  // Only what this farm rendered may be posted (owner 2026-09-30): an input
  // of a graph belongs to somebody else.
  const OUR_MEDIA = /^https:[/][/](www[.])?autorig[.]online[/](renderfin[/]render[/]|dev[/]api[/]scratch[/]|static[/]|render[/]|api[/]ai[/])/i;

  // Every file a node shows: its value, its X9 cells and its list items.
  function nodeOutputUrls(nodeId) {
    const record = runState.get(String(nodeId));
    if (!record) return [];
    const urls = [];
    const add = value => {
      const url = value && typeof value === 'object' ? value.value : value;
      if (typeof url === 'string' && CIV_MEDIA.test(url) && !urls.includes(url)) urls.push(url);
    };
    add(record.value);
    (Array.isArray(record.x9) ? record.x9 : []).forEach(add);
    (Array.isArray(record.items) ? record.items : []).forEach(add);
    return urls;
  }

  // Other finished outputs the owner can add to the same post: this node's
  // X9 cells / list items first, then every other node's output.
  function civitaiCandidates(nodeId, mainUrl) {
    const list = [];
    const seen = new Set([mainUrl]);
    const push = (url, from) => { if (!seen.has(url)) { seen.add(url); list.push({url, from}); } };
    nodeOutputUrls(nodeId).forEach(url => push(url, String(nodeId)));
    runState.forEach((record, otherId) => {
      if (String(otherId) === String(nodeId)) return;
      nodeOutputUrls(otherId).forEach(url => push(url, String(otherId)));
    });
    return list;
  }

  let civitaiLimit = null;
  // Files already sent to Civitai from this tab (key -> when), against double posts.
  const civitaiStarted = new Map();
  async function civitaiLimitState() {
    try {
      const response = await fetch('/api/ai/civitai/limit', {credentials: 'same-origin'});
      civitaiLimit = response.ok ? await response.json() : null;
    } catch (error) { civitaiLimit = null; }
    return civitaiLimit;
  }

  /**
   * Any gallery posts what it shows (owner, 2026-09-29): `mediaUrl` is the
   * file being viewed (an X9 cell, a shot, a recent render) and `id` the node
   * that made it, or null when no node on this canvas did. The server reads
   * the prompt, seed and models of that exact file from the render ledger, so
   * the node's own prompt is only sent for the node's main output.
   */
  async function openCivitaiDialog(id, mediaUrl, later) {
    const hasNode = id != null && !!meta(id) && !!nodeElement(id);
    const record = hasNode ? runState.get(String(id)) : null;
    const url = mediaUrl || (record && record.value);
    if (!url || !/^https?:/.test(url)) { toast(hasNode ? 'Render the node first.' : 'Nothing to post here.'); return; }
    const mainOutput = !!record && record.value === url;
    const item = (hasNode && meta(id)) || {service: looksLikeVideo(url) ? 'video' : 'image'};
    const params = hasNode ? readParams(id) : {};
    const resources = hasNode ? await nodeResources(id) : [];
    const prompt = hasNode && mainOutput ? nodePromptText(id) : '';
    // The owner only presses Post: the rating (Civitai's own five; R until a
    // choice is remembered) and its confirmation are preset, draft/publish is
    // whatever was chosen last time (draft until then).
    // No dialog any more (owner, 2026-09-30): the button publishes at once.
    const lastMode = 'publish';
    const ratings = [
      ['PG', 'Safe for work. No naughty stuff'],
      ['PG-13', 'Revealing clothing, violence, or light gore'],
      ['R', 'Adult themes and situations, partial nudity, graphic violence, or death'],
      ['X', 'Graphic nudity, adult objects, or settings'],
      ['XXX', 'Overtly sexual or disturbing graphic content']];
    const order = ratings.map(r => r[0]);
    let rating = 'R';
    try { const saved = localStorage.getItem('civ.rating'); if (order.includes(saved)) rating = saved; } catch (error) { /* private mode */ }
    // A model or prompt that is plainly adult raises the preset, never lowers it.
    const adultText = [params.checkpoint, params.lora, params.loras, prompt, item.label,
      resources.map(r => r.name).join(' ')].join(' ');
    const suggested = /porn|xxx|hentai|\bsex|cum\b|cumshot|penis|pussy|vagina|blowjob|nsfw|eros\b|breast play|jiggle|nipple|orgasm|semen|spread/i.test(adultText) ? 'XXX'
      : /nude|naked|topless|lewd|erotic|lingerie|boob|breast|ass\b|butt/i.test(adultText) ? 'X' : '';
    let raisedNote = '';
    if (suggested && order.indexOf(suggested) > order.indexOf(rating)) { raisedNote = `raised from ${rating} by the model/prompt`; rating = suggested; }
    let dialog = document.getElementById('civitai-post');
    if (dialog) dialog.remove();
    dialog = document.createElement('dialog');
    dialog.id = 'civitai-post';
    dialog.className = 'civ-dialog';
    const esc = value => escapeHtml(String(value || ''));
    dialog.innerHTML = `<form method="dialog" style="display:grid;gap:8px">
      <b style="font-size:15px">Post to Civitai (NoDeadLine)</b>
      <label>Title<input name="title" style="width:100%" value="" placeholder="written by the text model…"></label>
      <label>Description<textarea name="description" rows="4" style="width:100%">${esc(prompt)}</textarea></label>
      <label>Tags (comma separated; Civitai keeps the first 5, existing tags first)<input name="tags" style="width:100%" value="autorig, ${esc(item.service || '')}"></label>
      <div class="civ-rating-row"><span>Rating</span><div class="civ-seg" role="radiogroup" aria-label="Rating">${ratings.map(([r, tip]) =>
        `<label class="civ-seg-opt" title="${esc(r + ': ' + tip)}"><input type="radio" name="rating" value="${r}"${r === rating ? ' checked' : ''}><span>${r}</span></label>`).join('')}</div>${raisedNote ? `<i class="civ-rating-note">${esc(raisedNote)}</i>` : ''}</div>
      <label><input type="checkbox" name="confirm" checked> I checked the rating</label>
      <details class="civ-batch"><summary>Add more outputs to this post <span class="civ-batch-count"></span></summary>
        <div class="civ-batch-grid"></div></details>
      <div class="civ-limit" style="color:#aab0c8;font-size:12px"></div>
      <div>Resources: ${resources.length ? resources.map(r => `<a href="https://civitai.red/model-versions/${r.model_version_id}" target="_blank" rel="noopener">${esc(r.name)}</a>`).join(', ') : '<i>none detected</i>'}</div>
      <div><button type="button" class="civ-regen">↻ Write title, description and tags</button> <span class="civ-meta-state"></span></div>
      <label><input type="radio" name="publish" value="draft"${lastMode === 'draft' ? ' checked' : ''}> Save as draft</label>
      <label><input type="radio" name="publish" value="publish"${lastMode === 'publish' ? ' checked' : ''}> Publish now</label>
      <div class="civ-out" style="white-space:pre-wrap"></div>
      <div style="display:flex;gap:8px;justify-content:flex-end"><button value="cancel">Close</button><button type="button" class="civ-go">Post</button></div></form>`;
    document.body.appendChild(dialog);
    ['mousedown', 'pointerdown', 'keydown'].forEach(type => dialog.addEventListener(type, event => event.stopPropagation()));
    const form = dialog.querySelector('form');
    const out = dialog.querySelector('.civ-out');
    const metaState = dialog.querySelector('.civ-meta-state');
    const go = dialog.querySelector('.civ-go');
    form.querySelectorAll('input[name=rating]').forEach(radio => radio.addEventListener('change', () => {
      try { localStorage.setItem('civ.rating', form.rating.value); } catch (error) { /* private mode */ }
      const note = form.querySelector('.civ-rating-note'); if (note) note.remove();
    }));
    form.querySelectorAll('input[name=publish]').forEach(radio => radio.addEventListener('change', () => {
      try { localStorage.setItem('civ.publishMode', form.publish.value); } catch (error) { /* private mode */ }
    }));
    // Metadata starts the moment the dialog opens and fills in as it comes:
    // the Vision caption first (description), then title and tags. A field
    // the owner has typed in is left alone.
    const touched = new Set();
    ['title', 'description', 'tags'].forEach(name => form[name].addEventListener('input', () => touched.add(name)));
    const setField = (name, value) => { if (value && !touched.has(name)) form[name].value = value; };
    const metaCall = extra => fetch('/api/ai/civitai/meta', {method: 'POST', credentials: 'same-origin',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(Object.assign({media_url: url, prompt, service: item.service || '',
                                          resources: resources.map(r => r.name)}, extra))}).then(r => r.json());
    let metaPromise = null;
    let metaRun = 0;
    const writeMeta = (force) => {
      const run = ++metaRun;
      if (force) touched.clear();
      metaState.textContent = 'looking at the output…';
      metaPromise = (async () => {
        let caption = '';
        try {
          const first = await metaCall({caption_only: true});
          caption = first.caption_string || '';
          if (run === metaRun && caption) { setField('description', caption); metaState.textContent = 'writing the title and tags…'; }
        } catch (error) { /* the text step still runs */ }
        try {
          const meta = await metaCall({caption});
          if (run !== metaRun) return;
          setField('title', meta.title_string);
          setField('description', meta.description_string);
          if (meta.tags_array && meta.tags_array.length) setField('tags', meta.tags_array.join(', '));
          metaState.textContent = meta.title_string ? 'written — edit freely' : 'the model gave no title; the server writes one while posting';
        } catch (error) {
          if (run === metaRun) metaState.textContent = 'could not write: ' + error.message + ' — the server writes them while posting';
        }
      })();
      return metaPromise;
    };
    dialog.querySelector('.civ-regen').addEventListener('click', () => writeMeta(true));
    // The server writes title, description and tags (auto_meta).
    const candidates = civitaiCandidates(id, url);
    const grid = dialog.querySelector('.civ-batch-grid');
    const batchBox = dialog.querySelector('.civ-batch');
    if (!candidates.length) batchBox.hidden = true;
    grid.innerHTML = candidates.slice(0, 60).map((c, i) => {
      const video = /\.(mp4|webm|mov|m4v)(\?|$)/i.test(c.url);
      return `<label class="civ-cell" title="${esc(c.url)}"><input type="checkbox" value="${i}">` +
        (video ? `<video src="${esc(c.url)}" muted preload="metadata"></video>` : `<img src="${esc(c.url)}" loading="lazy" alt="">`) + '</label>';
    }).join('');
    const picked = () => [...grid.querySelectorAll('input:checked')].map(box => candidates[Number(box.value)]);
    const syncBatch = () => {
      const extra = picked();
      grid.querySelectorAll('input:not(:checked)').forEach(box => { box.disabled = extra.length >= 19; });
      dialog.querySelector('.civ-batch-count').textContent = extra.length ? `(${extra.length} added)` : '';
      if (!civitaiLimit || !civitaiLimit.limited_bool) go.textContent = extra.length ? `Post ${extra.length + 1} as one post` : 'Post';
    };
    grid.addEventListener('change', syncBatch);
    civitaiLimitState().then(limit => {
      const line = dialog.querySelector('.civ-limit');
      if (!limit) return;
      if (limit.limited_bool) {
        go.disabled = true;
        go.textContent = 'Daily limit reached';
        line.innerHTML = '<b style="color:#fbbf24">' + esc(limit.message_string) + '</b>';
      } else {
        line.textContent = `Posts created in the last 24 h: ${limit.created_last_24h_int} · Civitai allows ${limit.tiers_string}`;
      }
    });
    // Press and forget (owner, 2026-09-29): the dialog closes at once and the
    // post runs as a server job that retries until Civitai takes it. Fields
    // the owner typed, or the text model already wrote, go as they are; the
    // server writes the rest while posting. The same files are not sent twice:
    // this tab remembers them for 30 minutes and the server answers a repeat
    // with the job it already has.
    dialog.querySelector('.civ-go').addEventListener('click', async () => {
      if (go.disabled) return;
      if (civitaiLimit && civitaiLimit.limited_bool) { out.textContent = civitaiLimit.message_string; return; }
      if (!form.rating.value || !form.confirm.checked) { out.textContent = 'Choose the rating and confirm it.'; return; }
      go.disabled = true;
      const publish = form.publish.value === 'publish';
      const extras = picked().slice(0, 19);
      const key = [url].concat(extras.map(c => c.url)).join('|') + (publish ? '|publish' : '|draft');
      const earlier = civitaiStarted.get(key);
      if (earlier && Date.now() - earlier < 30 * 60 * 1000) {
        dialog.remove();
        toast('Already posting this to Civitai — see the Civitai jobs panel.');
        return;
      }
      if (later) civitaiStarted.delete(key);   // the queue holds it, a repeat is answered by the queue
      else civitaiStarted.set(key, Date.now());
      metaRun += 1;   // the dialog's own writer stops; the server writes what is missing
      const title = form.title.value.trim();
      const body = {media_url: url, title, description: form.description.value, prompt,
        tags: form.tags.value.split(',').map(tag => tag.trim()).filter(Boolean), nsfw_level: form.rating.value,
        resources: resources.map(r => ({model_version_id: r.model_version_id, name: r.name, type: r.type || 'checkpoint',
          weight: typeof r.weight === 'number' && isFinite(r.weight) ? r.weight : null})),
        publish, background: true, auto_meta: true, title_is_placeholder: !title,
        source_urls: hasNode ? nodeSourceUrls(id) : [],
        extra_items: extras.map(c => ({media_url: c.url, source_urls: nodeSourceUrls(c.from)})),
        generation: hasNode ? {seed: params.seed, steps: params.steps, sampler: params.sampler, cfg: params.cfg,
                     width: params.width, height: params.height, model: params.checkpoint} : {}};
      dialog.remove();
      if (!later) toast('Civitai post job created — keep watching, it runs in the background.');
      try {
        const response = await fetch(later ? '/api/ai/civitai/schedule' : '/api/ai/civitai/post',
          {method: 'POST', credentials: 'same-origin',
           headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
        const data = await response.json().catch(() => ({}));
        if (!response.ok) throw new Error((data.detail && (data.detail.message_string || data.detail)) || ('HTTP ' + response.status));
        if (later && response.ok) {
          const mins = Math.max(1, Math.round((data.wait_seconds_int || 0) / 60));
          toast(data.duplicate_bool ? 'Already in the queue (' + (data.queued_int || 0) + ' waiting).'
            : 'Queued for Civitai: ' + (data.queued_int || 0) + ' waiting, next post in ~' + mins + ' min.');
          return;
        }
        if (data.limited_bool) {
          civitaiStarted.delete(key);
          civitaiLimit = data.limit || {limited_bool: true, message_string: data.reason_string};
          notes.push({kind: 'error', title: 'Civitai: daily limit', text: data.reason_string || 'Civitai daily post limit reached'});
          return;
        }
        if (data.job_id_string) {
          if (data.duplicate_bool) toast('Civitai: this is already being posted — the same job goes on.');
          civitaiJobs.watch(data.job_id_string, id, () => {});
        } else if (data.success_bool && data.post_url_string) {
          notes.push({kind: 'ok', title: data.draft_bool ? 'Civitai: draft saved' : 'Civitai: posted', link: data.post_url_string});
          const current = runState.get(String(id));
          if (current) { current.civitai_url = data.post_url_string; recordResult(id, current); }
        } else {
          civitaiStarted.delete(key);
          notes.push({kind: 'error', title: 'Civitai: post it by hand', text: data.reason_string || '',
                      link: data.open_url_string || '', linkLabel: 'Open Civitai'});
        }
      } catch (error) {
        civitaiStarted.delete(key);
        notes.push({kind: 'error', title: 'Civitai post did not start', text: error.message});
      }
    });
    // Press and forget: the job is created at once, nothing opens.
    go.click();
  }

  /* Notifications (owner, 2026-09-29): the result of a job that runs on its
     own - a Civitai post - stays on screen as a card until it is closed, is
     kept across reloads and shared by the tabs. The cards stack in the
     right-hand column under the top bar and the Civitai jobs badge and stop
     above the Recent gallery and the dock, so they never cover the static UI;
     a long stack scrolls. */
  const notes = (() => {
    const KEY = 'nodes.notes';
    const COLOURS = {ok: '#34d399', error: '#fb7185', info: '#7dd3fc'};
    let list = [];
    let host = null;
    const load = () => {
      try { const saved = JSON.parse(localStorage.getItem(KEY) || '[]'); list = Array.isArray(saved) ? saved : []; } catch (_) { list = []; }
    };
    const save = () => { try { localStorage.setItem(KEY, JSON.stringify(list.slice(0, 30))); } catch (_) { /* private mode */ } };
    const esc = value => escapeHtml(String(value == null ? '' : value));
    function bounds() {
      let top = 8;
      document.querySelectorAll('body > .bar, header, .topbar, #topbar').forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.top < 40 && r.height < 400 && r.width > window.innerWidth * 0.4) top = Math.max(top, r.bottom + 8);
      });
      const jobs = document.getElementById('civ-jobs');
      if (jobs && jobs.style.display !== 'none') {
        const r = jobs.getBoundingClientRect();
        if (r.height) top = Math.max(top, r.bottom + 8);
      }
      let bottom = window.innerHeight - 8;
      ['recent-gallery', 'palette'].forEach(id => {
        const el = document.getElementById(id);
        const r = el && el.getBoundingClientRect();
        // Only what sits in the right-hand column below the stack limits it.
        if (r && r.width && r.height && r.right > window.innerWidth - 380 && r.top > top) bottom = Math.min(bottom, r.top - 8);
      });
      return {top, bottom};
    }
    function place() {
      if (!host || host.style.display === 'none') return;
      const {top, bottom} = bounds();
      host.style.top = top + 'px';
      host.style.maxHeight = Math.max(60, bottom - top) + 'px';
    }
    function ensure() {
      if (host && document.body.contains(host)) return host;
      host = document.createElement('div');
      host.id = 'ai-notes';
      host.setAttribute('role', 'log');
      host.setAttribute('aria-label', 'Notifications');
      host.style.cssText = 'position:fixed;right:12px;width:min(340px,calc(100vw - 24px));z-index:8999;display:none;' +
        'flex-direction:column;gap:6px;overflow-y:auto;pointer-events:none;scrollbar-width:thin;font:12px/1.35 system-ui;color:#e5e7eb';
      ['mousedown', 'pointerdown', 'wheel', 'dblclick'].forEach(type => host.addEventListener(type, event => event.stopPropagation()));
      host.addEventListener('click', event => {
        const close = event.target.closest('[data-note-x]');
        if (close) { dismiss(close.dataset.noteX); return; }
        if (event.target.closest('[data-notes-clear]')) { list = []; save(); render(); }
      });
      document.body.appendChild(host);
      if (typeof ResizeObserver === 'function') {
        const watcher = new ResizeObserver(place);
        ['recent-gallery', 'palette', 'civ-jobs'].forEach(id => { const el = document.getElementById(id); if (el) watcher.observe(el); });
        const bar = document.querySelector('body > .bar');
        if (bar) watcher.observe(bar);
      }
      window.addEventListener('resize', place);
      setInterval(place, 2000);   // the jobs badge comes and goes
      return host;
    }
    function card(note) {
      const colour = COLOURS[note.kind] || COLOURS.info;
      const when = new Date(note.at || Date.now()).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit'});
      return `<div class="ai-note" style="position:relative;pointer-events:auto;background:rgba(10,12,30,.95);` +
        `border:1px solid rgba(255,255,255,.12);border-left:3px solid ${colour};border-radius:10px;box-shadow:0 4px 18px rgba(0,0,0,.4);` +
        `padding:7px 26px 8px 10px;word-break:break-word">` +
        `<button type="button" data-note-x="${esc(note.id)}" title="Close" aria-label="Close" style="position:absolute;top:3px;right:5px;` +
        `border:0;background:none;color:#aab0c8;font-size:16px;line-height:1;cursor:pointer;padding:2px 4px">×</button>` +
        `<b style="color:${colour}">${esc(note.title)}</b> <span style="color:#8b90a8;font-size:11px">${esc(when)}</span>` +
        (note.text ? `<div style="margin-top:2px;color:#cfd3e6">${esc(note.text)}</div>` : '') +
        (note.link ? `<div style="margin-top:3px"><a href="${esc(note.link)}" target="_blank" rel="noopener" style="color:#7dd3fc">` +
          `${esc(note.linkLabel || note.link)}</a></div>` : '') + '</div>';
    }
    function render() {
      ensure();
      host.style.display = list.length ? 'flex' : 'none';
      host.innerHTML = (list.length > 2 ? `<div style="pointer-events:auto;align-self:flex-end;color:#8b90a8;font-size:11px">` +
        `${list.length} notifications · <a href="#" data-notes-clear style="color:#aab0c8">clear all</a></div>` : '') +
        list.map(card).join('');
      place();
    }
    function push(note, id) {
      load();
      const entry = Object.assign({id: id || ('n' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6)), at: Date.now(), kind: 'info'}, note);
      if (list.some(item => item.id === entry.id)) return entry.id;   // another tab said it already
      list.unshift(entry);
      list = list.slice(0, 30);
      save();
      render();
      return entry.id;
    }
    function dismiss(id) { load(); list = list.filter(item => item.id !== id); save(); render(); }
    window.addEventListener('storage', event => { if (event.key === KEY) { load(); render(); } });
    load();
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', render); else setTimeout(render, 0);
    return {push, dismiss};
  })();
  window.AINotify = notes;

  /* Civitai post jobs: a small panel that lists every running post
     (writing -> upload % -> post -> done) with its stage and elapsed time;
     the dialog can close, the job keeps going. */
  const civitaiJobs = (() => {
    const watchers = new Map();
    const seenFinal = new Set();
    const WATCH_KEY = 'nodes.civWatch';
    const watchedSaved = () => { try { const v = JSON.parse(localStorage.getItem(WATCH_KEY) || '{}'); return v && typeof v === 'object' ? v : {}; } catch (_) { return {}; } };
    const watchedWrite = value => { try { localStorage.setItem(WATCH_KEY, JSON.stringify(value)); } catch (_) { /* private mode */ } };
    Object.entries(watchedSaved()).forEach(([jobId, at]) => {
      if (Date.now() - Number(at || 0) < 2 * 86400000) watchers.set(jobId, {nodeId: null, update: () => {}});
    });
    let timer = null;
    let panel = null;
    const esc = value => escapeHtml(String(value == null ? '' : value));
    const clock = seconds => {
      const s = Math.max(0, Math.round(Number(seconds) || 0));
      return s >= 60 ? Math.floor(s / 60) + 'm ' + String(s % 60).padStart(2, '0') + 's' : s + 's';
    };
    const link = job => {
      const result = job.result || {};
      return result.post_url_string ? `<a href="${esc(result.post_url_string)}" target="_blank" rel="noopener">${esc(result.post_url_string)}</a>` : '';
    };
    function describe(job, full) {
      if (!job) return '';
      const result = job.result || {};
      const parts = [`<b>${esc(job.stage_label || job.stage)}</b>`];
      if (job.box_string && /upscale/.test(job.stage || '')) parts.push('box ' + esc(job.box_string));
      parts.push(clock(job.elapsed_seconds_float));
      let html = parts.join(' · ');
      if (typeof job.progress_percent === 'number') {
        html += `<div style="height:4px;background:rgba(255,255,255,.15);border-radius:2px;margin-top:3px"><div style="height:4px;width:${Math.max(2, Math.min(100, job.progress_percent))}%;background:#7dd3fc;border-radius:2px"></div></div>`;
      }
      if (job.stage === 'done') {
        html = (result.warning_string ? '<b style="color:#fb7185">' + esc(result.warning_string) + '</b><br>' : '') +
          (result.draft_bool ? 'Draft saved: ' : 'Posted: ') + link(job) + ' · ' + clock(job.elapsed_seconds_float) +
          (result.rating_info_string ? '<br><span style="color:#aab0c8">' + esc(result.rating_info_string) + '</span>' : '');
      } else if (job.stage === 'manual' || job.stage === 'failed' || job.stage === 'interrupted') {
        html = '<b style="color:#fb7185">' + esc(job.stage_label) + '</b>' +
          (result.download_url_string ? `<br><a href="${esc(result.download_url_string)}" target="_blank" rel="noopener" download>Download the file</a> · <a href="${esc(result.open_url_string)}" target="_blank" rel="noopener">Open Civitai's post page</a>` : '');
      }
      if (full && job.title_string) html = 'Title: <i>' + esc(job.title_string) + '</i><br>' + html;
      return html;
    }
    // A badge in the top-right corner under the top bar ("Civitai 1" with a
    // progress ring); a click opens the card. It never sits over the dock or
    // the palette, lets clicks through around itself, and hides 8 s after
    // the last job finishes. × dismisses what is shown.
    let expanded = false;
    const dismissed = new Set();
    let lastJobs = [];
    function topOffset() {
      let bottom = 0;
      document.querySelectorAll('body > .bar, header, .topbar, #topbar').forEach(el => {
        const r = el.getBoundingClientRect();
        if (r.top < 40 && r.height < 400 && r.width > window.innerWidth * 0.4) bottom = Math.max(bottom, r.bottom);
      });
      return Math.round(bottom + 8);
    }
    function ensurePanel() {
      if (panel && document.body.contains(panel)) return panel;
      panel = document.createElement('div');
      panel.id = 'civ-jobs';
      panel.style.cssText = 'position:fixed;right:12px;z-index:9000;font:12px system-ui;color:#e5e7eb;display:none;' +
        'pointer-events:none;display:none;flex-direction:column;align-items:flex-end;gap:6px;max-width:min(360px,calc(100vw - 24px))';
      ['mousedown', 'pointerdown', 'wheel'].forEach(type => panel.addEventListener(type, event => event.stopPropagation()));
      panel.addEventListener('click', event => {
        const close = event.target.closest('.civ-x');
        if (close) { lastJobs.forEach(job => dismissed.add(job.id)); expanded = false; render(lastJobs); return; }
        if (event.target.closest('.civ-badge')) { expanded = !expanded; render(lastJobs); }
      });
      document.body.appendChild(panel);
      return panel;
    }
    function ring(percent, active) {
      const r = 7, c = 2 * Math.PI * r;
      const value = typeof percent === 'number' ? Math.max(0, Math.min(100, percent)) : null;
      const arc = value === null ? `stroke-dasharray="${c / 4} ${c}"` : `stroke-dasharray="${c * value / 100} ${c}"`;
      return `<svg width="18" height="18" viewBox="0 0 18 18" style="flex:none${value === null && active ? ';animation:civspin 1s linear infinite' : ''}">` +
        `<circle cx="9" cy="9" r="${r}" fill="none" stroke="rgba(255,255,255,.2)" stroke-width="2.5"/>` +
        (active ? `<circle cx="9" cy="9" r="${r}" fill="none" stroke="#7dd3fc" stroke-width="2.5" stroke-linecap="round" ${arc} transform="rotate(-90 9 9)"/>` : '') + '</svg>';
    }
    function render(jobs) {
      lastJobs = jobs;
      const host = ensurePanel();
      const now = Date.now() / 1000;
      const shown = jobs.filter(job => !dismissed.has(job.id) &&
        (job.active_bool || now - (job.finished_at || 0) < 8));
      if (!shown.length) { host.style.display = 'none'; expanded = false; return; }
      host.style.top = topOffset() + 'px';
      host.style.display = 'flex';
      const active = shown.filter(job => job.active_bool);
      const lead = active[0] || shown[0];
      const failed = shown.some(job => ['failed', 'manual', 'interrupted'].includes(job.stage));
      const label = active.length ? `Civitai ${active.length}` : (failed ? 'Civitai: failed' : 'Civitai: done');
      const box = 'pointer-events:auto;background:rgba(10,12,30,.94);border:1px solid rgba(125,211,252,.45);border-radius:10px;box-shadow:0 4px 18px rgba(0,0,0,.4)';
      let html = `<style>@keyframes civspin{to{transform:rotate(360deg)}}</style>` +
        `<div class="civ-badge" title="Civitai posts — click for details" style="${box};display:flex;align-items:center;gap:6px;padding:4px 6px 4px 8px;cursor:pointer;user-select:none">` +
        ring(lead.progress_percent, active.length > 0) + `<b style="color:${failed && !active.length ? '#fb7185' : '#7dd3fc'}">${label}</b>` +
        `<span class="civ-x" title="Hide" style="margin-left:4px;padding:0 4px;color:#aab0c8;font-size:14px;line-height:1;cursor:pointer">×</span></div>`;
      if (expanded) {
        html += `<div style="${box};padding:8px 10px;width:100%;box-sizing:border-box">` + shown.map((job, i) =>
          `<div style="${i ? 'margin-top:6px;border-top:1px solid rgba(255,255,255,.1);padding-top:5px' : ''}">${esc((job.title_string || job.kind_string || '').slice(0, 60))}<br>${describe(job, false)}</div>`).join('') + '</div>';
      }
      host.innerHTML = html;
    }
    async function poll() {
      timer = null;
      let jobs = [];
      try {
        const response = await fetch('/api/ai/civitai/jobs', {credentials: 'same-origin'});
        if (!response.ok) return;
        jobs = (await response.json()).jobs_array || [];
      } catch (error) { schedule(); return; }
      render(jobs);
      jobs.forEach(job => {
        const watcher = watchers.get(job.id);
        if (watcher) watcher.update(job);
        if (!job.active_bool && !seenFinal.has(job.id)) {
          seenFinal.add(job.id);
          if (watcher) {
            const result = job.result || {};
            if (job.stage === 'done') {
              notes.push({kind: 'ok', title: result.draft_bool ? 'Civitai: draft saved' : 'Civitai: posted',
                          text: (job.title_string || '') + (result.warning_string ? ' — ' + result.warning_string : ''),
                          link: result.post_url_string || ''}, 'civ:' + job.id);
              const current = watcher.nodeId != null ? runState.get(String(watcher.nodeId)) : null;
              if (current && result.post_url_string) { current.civitai_url = result.post_url_string; recordResult(watcher.nodeId, current); }
            } else {
              notes.push({kind: 'error', title: 'Civitai post failed', text: (job.title_string ? job.title_string + ' — ' : '') + job.stage_label,
                          link: result.open_url_string || '', linkLabel: 'Open Civitai to post by hand'}, 'civ:' + job.id);
            }
            watchers.delete(job.id);
            const saved = watchedSaved();
            delete saved[job.id];
            watchedWrite(saved);
          }
        }
      });
      // Keep ticking until the 8 s tail of the last finished job has passed.
      const tail = jobs.some(job => !job.active_bool && Date.now() / 1000 - (job.finished_at || 0) < 9);
      if (jobs.some(job => job.active_bool) || watchers.size || tail) schedule();
    }
    function schedule() { if (!timer) timer = setTimeout(poll, 3000); }
    function watch(jobId, nodeId, update) {
      watchers.set(jobId, {nodeId, update});
      watchedWrite(Object.assign(watchedSaved(), {[jobId]: Date.now()}));
      schedule();
    }
    // Jobs started earlier (another tab, a reload) show up for the owner.
    civitaiIsAdmin().then(admin => { if (admin) poll(); }).catch(() => {});
    return {watch, describe};
  })();

  function attachCivitaiButton(host) {
    if (!host || host.querySelector(':scope > .civ-btn')) return;
    const node = host.closest('.drawflow-node');
    if (!node) return;
    civitaiIsAdmin().then(admin => {
      if (!admin || host.querySelector(':scope > .civ-btn')) return;
      if (!host.querySelector('img, video, audio, .nx9grid')) return;
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'civ-btn';
      button.textContent = 'C↑';
      button.title = 'Post to Civitai (NoDeadLine) — draft by default';
      button.style.cssText = 'position:absolute;top:4px;right:4px;z-index:3;font:700 10px system-ui;padding:2px 5px;border-radius:6px;' +
        'border:1px solid rgba(255,255,255,.3);background:rgba(10,12,30,.8);color:#7dd3fc;cursor:pointer';
      ['mousedown', 'pointerdown', 'dblclick'].forEach(type => button.addEventListener(type, event => event.stopPropagation()));
      button.addEventListener('click', event => { event.stopPropagation(); openCivitaiDialog(node.id.replace(/^node-/, '')); });
      if (getComputedStyle(host).position === 'static') host.style.position = 'relative';
      host.appendChild(button);
    });
  }
  if (typeof MutationObserver !== 'undefined') {
    new MutationObserver(records => records.forEach(record => record.addedNodes.forEach(added => {
      if (added.nodeType !== 1) return;
      const host = added.classList && added.classList.contains('nout') ? added : (added.closest && added.closest('.nout'));
      if (host) attachCivitaiButton(host);
      if (added.querySelectorAll) added.querySelectorAll('.nout').forEach(attachCivitaiButton);
    }))).observe(document.documentElement, {childList: true, subtree: true});
  }

  /* ------------------------------------------------------ recent gallery */

  /**
   * The caller's last 10 finished renders, bottom right above the dock
   * (owner, 2026-09-27): live every 5 s, click opens a lightbox (← →, Esc,
   * open the node, copy link, Post to Civitai, drag onto the canvas as Media
   * in). Collapses to a pill; the choice is remembered.
   */
  /* ------------------------------------------------ delete a wire (owner, 2026-09-28)
     Hovering a wire highlights it (a ~10 px band around the line counts);
     middle-click — or Alt+click on a touchpad — removes that link, and Ctrl+Z
     puts it back. Middle-drag on empty canvas still pans. */
  function installWireDelete() {
    const canvas = document.getElementById('canvas');
    if (!canvas) return;
    const style = document.createElement('style');
    style.textContent = '#canvas .connection .main-path.wire-hover{stroke-width:7px!important;' +
      'filter:brightness(1.7) drop-shadow(0 0 5px rgba(165,180,252,.9));cursor:pointer}';
    document.head.appendChild(style);
    const removed = [];
    let hovered = null;
    const OFFSETS = [[0, 0], [5, 0], [-5, 0], [0, 5], [0, -5], [4, 4], [-4, -4], [4, -4], [-4, 4], [10, 0], [-10, 0], [0, 10], [0, -10]];
    function wireAt(x, y) {
      for (const [dx, dy] of OFFSETS) {
        const hit = document.elementsFromPoint(x + dx, y + dy).find(el => el.classList && el.classList.contains('main-path'));
        if (hit) return hit;
      }
      return null;
    }
    function setHover(path) {
      if (hovered === path) return;
      if (hovered) hovered.classList.remove('wire-hover');
      hovered = path;
      if (hovered) hovered.classList.add('wire-hover');
    }
    function linkOf(path) {
      const svg = path && path.closest('svg.connection');
      if (!svg) return null;
      const cls = [...svg.classList];
      const pick = re => { const c = cls.find(name => re.test(name)); return c ? c.match(re)[1] : null; };
      const from = pick(/^node_out_node-(.+)$/), to = pick(/^node_in_node-(.+)$/);
      const output = cls.find(name => /^output_\d+$/.test(name)), input = cls.find(name => /^input_\d+$/.test(name));
      return from && to && output && input ? {from, to, output, input} : null;
    }
    function removeWire(path) {
      const link = linkOf(path);
      if (!link) return false;
      setHover(null);
      editor.removeSingleConnection(link.from, link.to, link.output, link.input);
      (window.AIUndo = window.AIUndo || []).push(() => {
        if (!nodeElement(link.from) || !nodeElement(link.to)) { toast('That link cannot come back: a node is gone.'); return; }
        editor.addConnection(link.from, link.to, link.output, link.input);
        toast('Link restored.');
      });
      if (window.AIUndo.length > 50) window.AIUndo.shift();
      toast('Link removed (Ctrl+Z to undo)');
      return true;
    }
    let pending = 0;
    canvas.addEventListener('pointermove', event => {
      if (event.buttons) return;
      if (pending) return;
      pending = requestAnimationFrame(() => {
        pending = 0;
        const onNode = event.target.closest && event.target.closest('.drawflow-node');
        setHover(onNode ? null : wireAt(event.clientX, event.clientY));
      });
    });
    canvas.addEventListener('pointerleave', () => setHover(null));
    const intercept = event => {
      const middle = event.button === 1;
      const alt = event.button === 0 && event.altKey;
      if (!middle && !alt) return;
      const path = hovered || wireAt(event.clientX, event.clientY);
      if (!path) return;          // empty canvas: middle-drag pans as before
      event.preventDefault();     // no autoscroll, no middle-click paste
      event.stopImmediatePropagation();
      if (event.type === 'pointerdown') removeWire(path);
    };
    ['pointerdown', 'mousedown'].forEach(type => canvas.addEventListener(type, intercept, true));
    canvas.addEventListener('auxclick', event => { if (event.button === 1) event.preventDefault(); }, true);
    // Ctrl+Z is the graph-wide undo now (ai-undo.js): a removed wire is one
    // of its steps like any other edit.
  }

  // ?safe=1 (owner, 2026-09-28): open a graph without saved results, the
  // recent gallery or remembered UI state, to rescue a graph that hangs a tab.
  const SAFE_MODE = (() => { try { return new URLSearchParams(location.search).get('safe') === '1'; } catch (_) { return false; } })();
  if (SAFE_MODE) {
    try { ['nodes.recentGallery', 'civ.rating', 'civ.publishMode'].forEach(key => localStorage.removeItem(key)); } catch (_) { /* private mode */ }
    setTimeout(() => toast('Safe mode: saved results, the recent gallery and remembered UI state are not loaded. Remove ?safe=1 to leave it.'), 1500);
  }

  function installRecentGallery() {
    if (document.getElementById('recent-gallery')) return;
    const host = document.createElement('section');
    host.id = 'recent-gallery';
    host.setAttribute('aria-label', 'Your recent renders');
    host.innerHTML = '<header><button type="button" class="rg-toggle" title="Show or hide your recent renders"></button>' +
      '<span class="rg-queue">Queue: …</span>' +
      '<button type="button" class="rg-cancel-graph" hidden title="Stand down every queued job of this graph (running ones finish)">Cancel this graph\'s queue</button>' +
      '</header><div class="rg-strip"></div>';
    document.body.appendChild(host);
    const strip = host.querySelector('.rg-strip');
    const queueLabel = host.querySelector('.rg-queue');
    const cancelGraph = host.querySelector('.rg-cancel-graph');
    cancelGraph.addEventListener('click', async () => {
      if (!graphId) return;
      cancelGraph.disabled = true;
      try {
        const response = await fetch('/api/ai/graphs/' + encodeURIComponent(graphId) + '/cancel-queue', {method: 'POST', credentials: 'same-origin'});
        const data = await response.json().catch(() => ({}));
        if (!response.ok) throw new Error((data.detail || {}).message_string || 'The queue could not be reached');
        toast((data.cancelled_int || 0) + ' queued job(s) of this graph stood down; ' + (data.running_untouched_int || 0) + ' rendering and left to finish' +
          (data.denied_int ? '; ' + data.denied_int + ' submitted by somebody else were left' : '') + '.');
        try { window.dispatchEvent(new CustomEvent('ai:stopped')); } catch (_) { /* old browser */ }
        runRequests.forEach(token => { token.cancelled = true; });
      } catch (error) { toast(String(error.message || error)); }
      finally { cancelGraph.disabled = false; }
    });
    const toggle = host.querySelector('.rg-toggle');
    let collapsed = false;
    try { collapsed = localStorage.getItem('nodes.recentGallery') === 'collapsed'; } catch (error) { /* private mode */ }
    const paintCollapsed = () => {
      host.classList.toggle('collapsed', collapsed);
      toggle.textContent = collapsed ? '▴ Recent' : '▾';
    };
    paintCollapsed();
    toggle.addEventListener('click', () => {
      collapsed = !collapsed;
      try { localStorage.setItem('nodes.recentGallery', collapsed ? 'collapsed' : 'open'); } catch (error) { /* ignore */ }
      paintCollapsed();
    });
    let items = [];
    const shown = new Set();
    const nodeForTask = taskId => {
      let hit = null;
      runState.forEach((record, id) => {
        if (hit) return;
        if (record && (record.task_id === taskId || String(record.value || '').indexOf(taskId) !== -1 ||
            (Array.isArray(record.x9) && record.x9.some(cell => String(cell.value || '').indexOf(taskId) !== -1)) ||
            (Array.isArray(record.items) && record.items.some(item => item && String(item.value || '').indexOf(taskId) !== -1)))) hit = id;
      });
      return hit;
    };
    const thumb = item => {
      const cell = document.createElement('button');
      cell.type = 'button';
      cell.className = 'rg-cell';
      cell.title = (item.box_string ? item.box_string + ' · ' : '') + new Date(item.at_unix_float * 1000).toLocaleTimeString();
      if (item.kind_string === 'audio') cell.textContent = '🎵';
      else if (item.kind_string === 'model3d') {
        if (item.poster_string) { const img = document.createElement('img'); img.src = item.poster_string; img.loading = 'lazy'; img.alt = '3D'; cell.appendChild(img); }
        else cell.textContent = '🧊';
      }
      else {
        const media = document.createElement(item.kind_string === 'video' ? 'video' : 'img');
        media.src = item.kind_string === 'video' ? item.url_string + '#t=0.1' : '/api/ai/thumb?w=160&url=' + encodeURIComponent(item.url_string);
        if (media.tagName === 'VIDEO') { media.muted = true; media.preload = 'metadata'; media.playsInline = true; }
        else { media.loading = 'lazy'; media.decoding = 'async'; media.alt = ''; }
        cell.appendChild(media);
      }
      cell.draggable = true;
      cell.addEventListener('dragstart', event => {
        const spec = {kind: 'input', type: 'media', title: 'Media in', value: item.url_string};
        event.dataTransfer.setData('application/x-autorig-node', JSON.stringify(spec));
        event.dataTransfer.setData('text/plain', item.url_string);
      });
      cell.addEventListener('click', () => openRecentLightbox(items.findIndex(other => other.task_id_string === item.task_id_string)));
      return cell;
    };
    const paint = () => {
      const fresh = items.filter(item => !shown.has(item.task_id_string));
      strip.innerHTML = '';
      items.forEach(item => {
        const cell = thumb(item);
        if (fresh.includes(item) && shown.size) cell.classList.add('rg-new');
        strip.appendChild(cell);
      });
      items.forEach(item => shown.add(item.task_id_string));
    };
    const poll = async () => {
      if (document.hidden) return;
      try {
        const response = await fetch('/api/ai/my-tasks?limit=30' + (graphId ? '&graph=' + encodeURIComponent(graphId) : ''), {credentials: 'same-origin'});
        if (!response.ok) return;
        const data = await response.json();
        const q = data.queue_object || {};
        const mine = (q.mine_queued_int || 0) + (q.mine_running_int || 0);
        const thisGraph = graphId && q.graph_queued_int != null
          ? ' · this graph: ' + (q.graph_running_int || 0) + ' rendering, ' + (q.graph_queued_int || 0) + ' queued' +
            ' · other: ' + ((q.other_queued_int || 0) + (q.other_running_int || 0))
          : '';
        queueLabel.textContent = (q.running_int || 0) + ' rendering · ' + (q.queued_int || 0) + ' queued · yours ' + mine + thisGraph;
        queueLabel.classList.toggle('rg-busy', !!q.mine_running_int);
        cancelGraph.hidden = !(graphId && (q.graph_queued_int || 0) > 0);
        const next = data.items_array || [];
        if (next.map(item => item.task_id_string).join() !== items.map(item => item.task_id_string).join()) {
          items = next;
          paint();
        }
      } catch (error) { /* next poll */ }
    };
    // 5 s while the strip is open and the tab is in front; 30 s when it is
    // folded; nothing while the tab is hidden (every tab polls).
    let lastPoll = 0;
    const tick = () => {
      const every = collapsed ? 30000 : 5000;
      if (!document.hidden && Date.now() - lastPoll >= every) { lastPoll = Date.now(); poll(); }
    };
    poll(); lastPoll = Date.now();
    setInterval(tick, 5000);

    function openRecentLightbox(start) {
      const addMedia = url => {
        const rect = document.getElementById('canvas').getBoundingClientRect();
        const scale = Number(editor.zoom) || 1;
        const x = (rect.width / 2 - editor.canvas_x) / scale, y = (rect.height / 2 - editor.canvas_y) / scale;
        if (addInputNode('media', x, y, url)) { toast('Added as a Media in node.'); return true; }
        return false;
      };
      const box = window.AILightbox.open({
        kind: 'recent', start: start < 0 ? 0 : start,
        count: () => items.length,
        item: index => {
          const item = items[index];
          if (!item) return {};
          const model = item.kind_string === 'model3d';
          return {url: item.url_string, kind: model ? 'model' : item.kind_string === 'video' ? 'video' : item.kind_string === 'audio' ? 'audio' : 'image',
                  thumb: model ? item.poster_string || '' : '', status: 'done',
                  render: model && isGlb(item.url_string) ? host => ensureModelViewer().then(() => {
                    const viewer = modelViewerElement(item.url_string, item.poster_string || '', true);
                    viewer.style.height = '100%';
                    host.appendChild(viewer);
                  }) : null};
        },
        title: index => { const item = items[index]; return item ? 'Recent · ' + (item.box_string || item.kind_string || '') + ' · ' + new Date(item.at_unix_float * 1000).toLocaleTimeString() : ''; },
        actions: {
          // Every picture or clip here can be posted; the node that made it
          // (when it is on this canvas) only adds its models to the dialog.
          post: index => { const item = items[index]; if (item) openCivitaiDialog(nodeForTask(item.task_id_string), item.url_string); },
          postLater: index => { const item = items[index]; if (item) openCivitaiDialog(nodeForTask(item.task_id_string), item.url_string, true); },
          postHidden: index => !items[index] || !CIV_MEDIA.test(String(items[index].url_string || '')),
          extra: [
            {glyph: '◎', label: 'Select the node that made it', key: 'N',
             hidden: index => !items[index] || !nodeForTask(items[index].task_id_string),
             run: index => {
               const id = nodeForTask(items[index].task_id_string);
               if (!id) return;
               box.close();
               if (nodeGroups && nodeGroups.selectIds) nodeGroups.selectIds([id]);
               const element = nodeElement(id);
               if (element) { element.classList.add('rl-flash'); setTimeout(() => element.classList.remove('rl-flash'), 1600); }
               toast('Selected the node that made it.');
             }},
            {glyph: '＋', label: 'Add as Media in', key: 'M', run: index => { if (items[index] && addMedia(items[index].url_string)) box.close(); }}
          ]
        }
      });
    }
  }

  /* ---------------------------------------------------------- quick toolbar */

  let quickbar = null;
  function quickButton(glyph, title, onClick) {
    const button = document.createElement('button');
    button.type = 'button';
    button.textContent = glyph;
    button.title = title;
    button.setAttribute('aria-label', title);
    button.style.cssText = 'min-width:34px;height:30px;border:0;border-radius:7px;background:transparent;color:inherit;' +
      'font-size:16px;cursor:pointer;padding:0 6px';
    ['mousedown', 'pointerdown', 'touchstart', 'dblclick'].forEach(type =>
      button.addEventListener(type, event => { event.stopPropagation(); if (type !== 'touchstart') event.preventDefault(); }));
    button.addEventListener('click', event => { event.stopPropagation(); event.preventDefault(); onClick(); paintQuickbar(); });
    return button;
  }
  function ensureQuickbar() {
    if (quickbar) return quickbar;
    quickbar = document.createElement('div');
    quickbar.id = 'node-quickbar';
    quickbar.style.cssText = 'position:fixed;z-index:40;display:none;gap:2px;padding:3px;border-radius:10px;' +
      'background:#1f1b33;color:#fff;box-shadow:0 4px 14px rgba(0,0,0,.45);border:1px solid rgba(255,255,255,.12)';
    const id = () => selectedNodeId();
    quickbar._isolate = quickButton('◎', 'Isolate this branch / restore (' + HOTKEYS.isolate + ')', () => {
      const target = id();
      if (isolation && String(isolation.target) === String(target)) toggleIsolation(); else toggleIsolation(target);
    });
    quickbar._bypass = quickButton('⏻', 'Enable / disable (bypass) this node (' + HOTKEYS.bypass + ')', () => toggleBypass([id()]));
    quickbar._run = quickButton('▶', 'Run this branch: isolate it and render (keeps finished results). Space renders everything changed; ' + HOTKEYS.reseed, () => {
      const target = id();
      if (!target) return;
      if (!isolation || String(isolation.target) !== String(target)) toggleIsolation(target);
      runGraph(true);
    });
    quickbar.append(quickbar._isolate, quickbar._bypass, quickbar._run);
    document.body.appendChild(quickbar);
    return quickbar;
  }
  function paintQuickbar() {
    const bar = ensureQuickbar();
    const ids = selectedIds();
    const element = ids.length === 1 ? nodeElement(ids[0]) : null;
    if (!element || !meta(ids[0])) { bar.style.display = 'none'; return; }
    const rect = element.getBoundingClientRect();
    const canvasRect = document.getElementById('canvas').getBoundingClientRect();
    if (rect.bottom < canvasRect.top || rect.top > canvasRect.bottom || rect.right < canvasRect.left || rect.left > canvasRect.right) {
      bar.style.display = 'none'; return;
    }
    const isService = meta(ids[0]).kind === KIND_SERVICE;
    bar._isolate.style.display = isService ? '' : 'none';
    bar._run.style.display = isService ? '' : 'none';
    const isolatedHere = !!isolation && String(isolation.target) === String(ids[0]);
    bar._isolate.style.background = isolatedHere ? '#7c3aed' : 'transparent';
    bar._isolate.title = (isolatedHere ? 'Restore every node' : 'Isolate this branch') + ' (' + HOTKEYS.isolate + ')';
    const off = isBypassed(ids[0]);
    bar._bypass.style.background = off ? '#6b7280' : 'transparent';
    bar._bypass.title = (off ? 'Enable this node' : 'Disable (bypass) this node') + ' (' + HOTKEYS.bypass + ')';
    bar.style.display = 'flex';
    const width = bar.offsetWidth || 110;
    bar.style.left = Math.max(canvasRect.left + 4, Math.min(rect.left + rect.width / 2 - width / 2, canvasRect.right - width - 4)) + 'px';
    bar.style.top = Math.max(canvasRect.top + 4, rect.top - 40) + 'px';
  }
  setInterval(() => {
    if (typeof editor === 'undefined' || !editor) return;
    if (!quickbar && !selectedIds().length) return;
    if (quickbar && quickbar.style.display === 'none' && !selectedIds().length) return;
    paintQuickbar();
  }, 150);

  /* ------------------------------------------------------- system prompts */

  /**
   * The standing instruction a node gives its model.
   *
   * It is not a question about this picture, it is how this node is to answer
   * every question: plain text, English, prompt only. Kept on the node rather
   * than in a global setting because two Vision nodes in the same graph
   * routinely want different answers — one writing an image prompt, one
   * describing a photo for a person to read.
   *
   * It rides in `params._system_prompt`, so it survives saving, reloading,
   * duplicating, copy-and-paste and the graph agent's edits. It is never part
   * of the node's output: what the next node reads is the answer alone.
   */
  function systemPromptService(id) {
    const item = meta(id);
    if (!item || item.kind !== KIND_SERVICE) return null;
    const entry = serviceById(item.service);
    return entry && entry.system_prompt_capable ? entry : null;
  }

  function defaultSystemPrompt(id) {
    const entry = systemPromptService(id);
    return entry ? String(entry.system_prompt_default || '') : '';
  }

  function systemPromptOf(id) {
    const item = meta(id);
    if (!item || !systemPromptService(id)) return '';
    return typeof item.systemPrompt === 'string'
      ? item.systemPrompt : defaultSystemPrompt(id);
  }

  /** A quiet "S" on the header when this node no longer says the usual thing. */
  function applySystemPromptMarker(id) {
    const element = nodeElement(id);
    if (!element || !systemPromptService(id)) return;
    const head = element.querySelector('.nhead');
    if (!head) return;
    const text = systemPromptOf(id);
    const custom = text.trim() !== defaultSystemPrompt(id).trim();
    let tag = head.querySelector('.nsysprompt');
    if (custom && !tag) {
      tag = document.createElement('em');
      tag.className = 'nsysprompt';
      tag.textContent = 'S';
      const heading = head.querySelector('b');
      head.insertBefore(tag, heading ? heading.nextSibling : head.firstChild);
    }
    if (!custom && tag) { tag.remove(); return; }
    if (tag) {
      const preview = text.trim().slice(0, 80);
      tag.title = 'Custom system prompt: ' + preview + (text.trim().length > 80 ? '…' : '');
    }
  }

  function setSystemPrompt(id, text) {
    const item = meta(id);
    if (!item || !systemPromptService(id)) return false;
    const next = String(text == null ? '' : text);
    if (systemPromptOf(id) === next) return false;
    item.systemPrompt = next;
    applySystemPromptMarker(id);
    // A standing instruction is part of the request, so an answer produced
    // under the old one is no longer this node's answer.
    invalidateNodeAndDownstream(id);
    return true;
  }

  /** The nodes in a selection this dialog can act on. */
  function systemPromptTargets(ids) {
    return [...new Set((ids || []).map(String))].filter(id => systemPromptService(id));
  }

  function openSystemPromptEditor(ids) {
    const targets = systemPromptTargets(ids);
    if (!targets.length) {
      toast('Only Vision and Text nodes carry a system prompt.');
      return false;
    }
    const first = targets[0];
    const fallback = defaultSystemPrompt(first);
    let dialog = document.getElementById('system-prompt-editor');
    if (!dialog) {
      dialog = document.createElement('dialog');
      dialog.id = 'system-prompt-editor';
      dialog.setAttribute('aria-label', 'System prompt');
      document.body.appendChild(dialog);
    }
    dialog.innerHTML = '';
    const form = document.createElement('form');
    form.method = 'dialog';
    const title = document.createElement('strong');
    title.textContent = targets.length === 1
      ? 'System prompt · ' + (serviceById(meta(first).service) || {}).title
      : 'System prompt · ' + targets.length + ' nodes';
    const help = document.createElement('p');
    help.className = 'sysprompt-help';
    help.textContent = 'Standing instructions for the model. It is never part '
      + 'of the answer this node passes on.';
    const area = document.createElement('textarea');
    area.rows = 7;
    area.value = systemPromptOf(first);
    area.setAttribute('aria-label', 'System prompt text');
    const row = document.createElement('div');
    row.className = 'sysprompt-buttons';
    const reset = document.createElement('button');
    reset.type = 'button';
    reset.className = 'sysprompt-reset';
    reset.textContent = 'Reset to default';
    reset.addEventListener('click', () => { area.value = fallback; area.focus(); });
    const cancel = document.createElement('button');
    cancel.type = 'button';
    cancel.textContent = 'Cancel';
    cancel.addEventListener('click', () => dialog.close());
    const save = document.createElement('button');
    save.type = 'button';
    save.className = 'sysprompt-save';
    save.textContent = 'Save';
    save.addEventListener('click', () => {
      const changed = targets.filter(id => setSystemPrompt(id, area.value)).length;
      dialog.close();
      if (changed) {
        toast(changed === 1 ? 'System prompt updated.'
          : changed + ' nodes now share this system prompt.');
      }
    });
    row.append(reset, cancel, save);
    form.append(title, help, area, row);
    dialog.appendChild(form);
    dialog.showModal();
    area.focus();
    area.setSelectionRange(area.value.length, area.value.length);
    return true;
  }

  /* -------------------------------------------------------- type-safe links */

  function portIndex(className) {
    return parseInt(String(className).split('_')[1], 10) - 1;
  }

  function linkTypes(connection) {
    const from = meta(connection.output_id);
    const to = meta(connection.input_id);
    if (!from || !to) return null;
    const outField = from.outFields[portIndex(connection.output_class)];
    const inField = to.inFields[portIndex(connection.input_class)];
    const produced = from.kind === KIND_INPUT
      ? from.entityType
      : (serviceById(from.service).outputs.find(o => o.field === outField) || {}).type;
    const input = serviceById(to.service).inputs.find(i => i.field === inField) || {};
    const accepted = input.type;
    const alsoAccepts = input.also_accepts || [];
    return { outField, inField, produced, accepted, alsoAccepts };
  }

  /**
   * What each socket of a node carries, for the typed socket colours and the
   * drag highlighting (ai-node-sockets.js).
   */
  function socketTypes(id) {
    const node = meta(id);
    if (!node) return null;
    if (node.kind === KIND_INPUT) return {inputs: [], outputs: [node.entityType]};
    const entry = serviceById(node.service) || {};
    return {
      inputs: node.inFields.map(field => {
        const item = (entry.inputs || []).find(value => value.field === field) || {};
        return {type: item.type || '', also: item.also_accepts || [], title: item.title || field};
      }),
      outputs: node.outFields.map(field =>
        ((entry.outputs || []).find(value => value.field === field) || {}).type || '')
    };
  }

  /**
   * Whether a wire would be kept: the same checks onConnectionCreated makes
   * after the fact (type or also_accepts, then the ControlNet family rule),
   * asked before the drop so incompatible sockets can grey out.
   */
  /** Same type, listed in also_accepts, or a Media node into a picture/clip socket. */
  function typeFits(info) {
    if (!info || !info.produced) return false;
    if (info.produced === info.accepted || info.alsoAccepts.includes(info.produced)) return true;
    // A control map is a plain PNG: any picture socket takes it as a reference
    // (bodyFor tells the model what it is). Native control sockets are typed.
    if (info.produced.startsWith('control_') &&
        (info.accepted === 'image' || info.alsoAccepts.includes('image'))) return true;
    return (info.produced === 'media' && (['image', 'video', 'model3d'].includes(info.accepted) ||
      info.alsoAccepts.includes('image') || info.alsoAccepts.includes('video') || info.alsoAccepts.includes('model3d'))) ||
      // A 3D model feeds a picture socket through its rendered view.
      (info.produced === 'model3d' && (info.accepted === 'image' || info.alsoAccepts.includes('image')));
  }

  function linkAllowed(connection) {
    if (String(connection.output_id) === String(connection.input_id)) return false;
    if ((meta(connection.input_id) || {}).kind !== KIND_SERVICE) return false;
    const info = linkTypes(connection);
    if (!info || !info.produced) return false;
    if (!typeFits(info)) return false;
    if (info.produced.startsWith('control_') && String(info.accepted || '').startsWith('control_')) {
      const element = nodeElement(connection.input_id);
      const slot = element && element.querySelector('[data-model-param="checkpoint"]');
      const entry = slot && slot._picker && slot._picker.entry;
      const sourceService = serviceById((meta(connection.output_id) || {}).service || info.produced);
      const ok = controlChannelAccepted(info.produced.slice(8), entry, sourceService);
      const socket = element && element.querySelector('.inputs .' + connection.input_class);
      if (socket) {
        if (socket.dataset.typeTitle === undefined) socket.dataset.typeTitle = socket.title || '';
        socket.title = ok ? socket.dataset.typeTitle : ((entry && (entry.title || entry.file)) || 'This model') +
          ': no native ' + info.produced.slice(8) + ' ControlNet. Click this socket to switch the model to one ' +
          'that has it (Z-Image Turbo), or drop the map on a picture socket to use it as a reference image.';
        if (ok) delete socket.dataset.switchTo; else socket.dataset.switchTo = info.produced.slice(8);
      }
      return ok;
    }
    return true;
  }

  function onConnectionCreated(connection) {
    const info = linkTypes(connection);
    if (typeFits(info)) {
      if (info.produced.startsWith('control_') && String(info.inField || '').startsWith('control_')) {
        const channel = info.produced.slice(8);
        const element = nodeElement(connection.input_id);
        const slot = element && element.querySelector('[data-model-param="checkpoint"]');
        const entry = slot && slot._picker && slot._picker.entry;
        const node = editor.getNodeFromId(connection.input_id);
        const targetMeta = meta(connection.input_id);
        const sourceService = serviceById((meta(connection.output_id) || {}).service || info.produced);
        const controlLinks = targetMeta.inFields.reduce((count, field, index) =>
          count + (field.startsWith('control_') ? ((node.inputs['input_' + (index + 1)] || {}).connections || []).length : 0), 0);
        const accepted = controlChannelAccepted(channel, entry, sourceService);
        if (!accepted || controlLinks > 1) {
          editor.removeSingleConnection(connection.output_id, connection.input_id, connection.output_class, connection.input_class);
          if (controlLinks > 1) toast('Use a separate Image node for each ControlNet channel.');
          else toastControlRefusal(channel, targetMeta.service);
          return;
        }
      }
      replaceOlderInput(connection);
      ensureMultiReferenceModel(connection.input_id, info.inField);
      refreshReferenceSockets(connection.input_id);
      invalidateNodeAndDownstream(connection.input_id);
      return;
    }
    // A wrong wire is removed rather than left to fail at render time, when
    // the person has already waited for everything upstream of it.
    editor.removeSingleConnection(connection.output_id, connection.input_id,
                                  connection.output_class, connection.input_class);
    toast(info
      ? `That socket carries ${info.produced || 'nothing'}, and this one takes ${info.accepted || 'nothing'}.`
      : 'Those two cannot be connected.');
  }

  /**
   * One wire per socket: a new one replaces what was there.
   *
   * Every input here stands for a single field in a request — one picture to
   * look at, one prompt to draw — so two wires into it is not a richer input,
   * it is an ambiguity the runner would have to break arbitrarily. Drawflow
   * allows the second wire happily, which left sockets quietly holding two
   * and the graph doing whichever the resolver happened to read last.
   *
   * Dropping the older one is what dragging a new wire onto an occupied
   * socket is understood to mean everywhere else.
   */
  function replaceOlderInput(connection) {
    const target = editor.getNodeFromId(connection.input_id);
    if (!target) return;
    const port = (target.inputs || {})[connection.input_class];
    if (!port || !Array.isArray(port.connections) || port.connections.length < 2) return;
    let replaced = 0;
    port.connections.slice().forEach(existing => {
      const sameWire = String(existing.node) === String(connection.output_id) &&
                       String(existing.input) === String(connection.output_class);
      if (sameWire) return;
      editor.removeSingleConnection(existing.node, connection.input_id,
                                    existing.input, connection.input_class);
      replaced += 1;
    });
    if (replaced) toast('Replaced what was wired into that socket.');
  }

  /* ------------------------------------------------------------ the runner */

  /**
   * How each service is called and how its result is recognised as finished.
   *
   * They differ genuinely: the language models can hold the connection open,
   * the render farm publishes a URL that fills in later, and Hunyuan has a
   * status endpoint of its own. Rather than pretend to one shape, each says
   * what it does.
   */
  // None of these hold the connection open. A graph run wants the task id back
  // at once so the node can say it is running and the deep link can carry the
  // id; waiting on the submit would leave both blank for minutes.
  const RUNNERS = {
    avatar_from_image: { api: '/api/ai/avatar-from-image', finish: pollAvatarStatus, field: 'avatar_string', type: 'avatar' },
    // One job, many answers: the Avatar plus every view it drew (ai_avatar_build).
    avatar_build: { api: '/api/ai/avatar-build', finish: pollAvatarBuild, field: 'avatar_string', type: 'avatar', multi: true },
    avatar_image: { api: '/api/ai/avatar-image', finish: pollForFile, field: 'image_url_string', type: 'image' },
    avatar_video: { api: '/api/ai/avatar-video', finish: pollForFile, field: 'video_url_string', type: 'video' },
    video_frame: { api: '/api/ai/video-reference', finish: pollForFile, field: 'image_url_string', type: 'image' },
    video_storyboard: { api: '/api/ai/video-reference', finish: pollForFile, field: 'image_url_string', type: 'image' },
    video_control: { api: '/api/video', finish: pollForFile, field: 'video_url_string', type: 'video' },
    vision: { api: '/api/vision', finish: pollAiStatus, field: 'answer_string', type: 'text' },
    text: { api: '/api/text2text', finish: pollAiStatus, field: 'answer_string', type: 'text' },
    // Join texts (2026-09-30): answered at once, answer_string in the reply.
    text_join: { api: '/api/ai/text-join', finish: pollAiStatus, field: 'answer_string', type: 'text' },
    // Subgraph · Character swap (2026-10-02): the server runs the Vision loop and publishes the best
    // attempt at the announced address; the report's summary is the text output.
    character_swap: { api: '/api/ai/character-swap', finish: async (accepted, runner, report) => {
      const value = await pollForFile(accepted, runner, report);
      const outputs = {image_url_string: value};
      const rep = accepted.report_url_string
        ? await fetch(accepted.report_url_string).then(r => (r.ok ? r.json() : null)).catch(() => null)
        : null;
      if (rep && rep.summary_string) outputs.answer_string = String(rep.summary_string);
      return {value, outputs};
    }, field: 'image_url_string', type: 'image' },
    image: { api: '/api/image', finish: pollForFile, field: 'image_url_string', type: 'image' },
    video: { api: '/api/video', finish: pollForFile, field: 'video_url_string', type: 'video' },
    // Enhancement: a picture in, the same picture out, published at a URL the
    // farm fills in later — exactly the ControlNet shape.
    upscale: { api: '/api/upscale', finish: pollForFile, field: 'image_url_string', type: 'image' },
    // Picture or clip in, the same x2 out; the type follows what came back.
    upscale2x: { api: '/api/upscale2x', finish: async (accepted, runner, report) => {
      const value = await pollForFile(accepted, runner, report);
      return {value, outputs: looksLikeVideo(value) ? {video_url_string: value} : {image_url_string: value}};
    }, field: 'output_url_string', type: 'auto' },
    detail_enhance: { api: '/api/detail', finish: pollForFile, field: 'image_url_string', type: 'image' },
    face_fix: { api: '/api/facefix', finish: pollForFile, field: 'image_url_string', type: 'image' },
    // Draws or rewrites depending on whether a picture is wired in; the
    // endpoint reads the wiring, so the runner is the ordinary picture shape.
    qwen_image: { api: '/api/qwen-image', finish: pollForFile, field: 'image_url_string', type: 'image' },
    // Camera orbit (2026-09-27): a new camera position for a picture or a clip.
    camera_orbit_image: { api: '/api/camera-orbit/image', finish: async (accepted, runner, report) => {
      const value = await pollForFile(accepted, runner, report);
      return {value, outputs: {image_url_string: value, prompt_string: String(accepted.prompt_string || '')}};
    }, field: 'image_url_string', type: 'image' },
    camera_orbit_video: { api: '/api/camera-orbit/video', finish: async (accepted, runner, report) => {
      const value = await pollForFile(accepted, runner, report);
      return {value, outputs: {video_url_string: value, prompt_string: String(accepted.prompt_string || '')}};
    }, field: 'video_url_string', type: 'video' },
    '3dmodel': { api: '/api/3dmodel', finish: poll3dStatus, field: 'model_url_string', type: 'model3d' },
    // Stable Audio 3 (2026-09-26): the audio file, and for a clip the clip
    // with the music under it (muxed by the server once the audio exists).
    music: { api: '/api/music', finish: async (accepted, runner, report) => {
      const value = await pollForFile(accepted, runner, report);
      const outputs = {audio_url_string: value};
      if (accepted.prompt_string) outputs.prompt_string = String(accepted.prompt_string);
      if (accepted.video_url_string) {
        const clip = String(accepted.video_url_string);
        for (let attempt = 0; attempt < 60; attempt++) {
          const probe = await fetch(clip, { method: 'HEAD' }).catch(() => null);
          if (probe && probe.ok) { outputs.video_url_string = clip; break; }
          await sleep(3000);
        }
      }
      return {value, outputs};
    }, field: 'audio_url_string', type: 'audio' }
  };
  ['pose', 'depth', 'canny'].forEach(channel => {
    RUNNERS['control_' + channel] = { api: '/api/controlnet', finish: pollForFile,
      field: 'image_url_string', type: 'control_' + channel };
  });

  // For each shot (2026-09-27): Scene split, Concat shots, Audio from source
  // and the scene-aware Storyboard live in ai-node-lists.js.
  if (window.AINodeLists) {
    Object.assign(RUNNERS, window.AINodeLists.RUNNERS);
    window.AINodeLists.install({
      meta, nodeElement, runState, bodyFor, stableJson, runnerFor, runnerType, submitJson, splitMulti,
      upscaleClip2x, recordResult, looksLikeVideo, toast, openPreview, outputValue, adaptMediaValue,
      followInputSizeAtRun, startIncrementalService, graphFromCanvas, showResult,
      postToCivitai: (id, url) => openCivitaiDialog(id, url),
      postToCivitaiLater: (id, url) => openCivitaiDialog(id, url, true),
      runGraph: keep => runGraph(keep),
      mapChannels: () => mapChannels(),
      updatePorts: id => { try { editor.updateConnectionNodes('node-' + id); } catch (e) { /* not drawn */ } },
      ROW_HEIGHT, HEADER_HEIGHT, supersedeTasks: ids => supersedeTasks(ids),
      invalidate: id => invalidateNodeAndDownstream(id),
      inflightTasks: ids => inflightTasks(ids),
      epoch: () => canvasEpoch,
      get BUDGET_EXHAUSTED() { return BUDGET_EXHAUSTED; },
      findByStoredId: storedId => {
        let hit = null;
        nodeMeta.forEach((item, key) => { if (hit == null && item && item.storedId === storedId) hit = key; });
        if (hit == null && nodeMeta.has(storedId)) hit = storedId;
        return hit;
      }
    });
  }

  /** A runner's result type; 'auto' reads it off the address (picture or clip). */
  function runnerType(runner, value) {
    if (!runner || runner.type !== 'auto') return runner ? runner.type : 'image';
    return looksLikeVideo(value) ? 'video' : 'image';
  }

  function runnerFor(serviceId) {
    const runner = RUNNERS[serviceId];
    if (!runner) {
      throw new Error('This service was updated after this page loaded. Reload the page and try again.');
    }
    return runner;
  }

  /**
   * Turn a rejection into something a person can act on.
   *
   * FastAPI reports a validation failure as a *list* under `detail`, so
   * reading `detail.message_string` found nothing and the node showed a bare
   * "HTTP 422" — which says a field was wrong but not which one.
   */
  function describeError(body, status) {
    const detail = (body || {}).detail;
    if (Array.isArray(detail)) {
      const parts = detail.map(item => {
        const where = (item.loc || []).filter(x => x !== 'body').join('.');
        return (where ? where + ': ' : '') + (item.msg || 'invalid');
      });
      return parts.join('; ') || ('HTTP ' + status);
    }
    if (detail && typeof detail === 'object') {
      return detail.message_string || detail.error_string || ('HTTP ' + status);
    }
    if (typeof detail === 'string' && detail) return detail;
    return 'HTTP ' + status;
  }

  const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

  // Submissions are cheap HTTP calls but a large graph can make dozens at the
  // same instant. Space their starts and bound requests waiting for response
  // headers; the permit is released on HTTP acceptance, not after the GPU job.
  const submitQueue = [];
  let submitInFlight = 0;
  let submitLastStartedAt = 0;
  let submitPumpTimer = null;
  const SUBMIT_START_GAP_MS = 250;
  const SUBMIT_MAX_IN_FLIGHT = 4;

  function pumpSubmitQueue() {
    if (!submitQueue.length || submitInFlight >= SUBMIT_MAX_IN_FLIGHT) return;
    const wait = Math.max(0, SUBMIT_START_GAP_MS - (Date.now() - submitLastStartedAt));
    if (wait > 0) {
      if (!submitPumpTimer) {
        submitPumpTimer = setTimeout(() => {
          submitPumpTimer = null;
          pumpSubmitQueue();
        }, wait);
      }
      return;
    }
    const entry = submitQueue.shift();
    submitInFlight += 1;
    submitLastStartedAt = Date.now();
    Promise.resolve().then(entry.start).then(entry.resolve, entry.reject).finally(() => {
      submitInFlight -= 1;
      pumpSubmitQueue();
    });
    // Arrange the next spaced start even while this request is in flight.
    pumpSubmitQueue();
  }

  function materializeDefaultModel(id) {
    const element = nodeElement(id);
    const checkpoint = element && element.querySelector('[data-param="checkpoint"]');
    const serviceId = meta(id)?.service;
    if (!checkpoint || checkpoint.value || !['image', 'video'].includes(serviceId)) return;
    const lora = element.querySelector('[data-param="lora"]');
    const expectedLora = lora ? lora.value : '';
    const query = new URLSearchParams({service:serviceId});
    if (expectedLora) query.set('lora', expectedLora);
    const promise = Promise.resolve().then(() => {
      addWorkflowSelectionContext(id, query);
      return fetch('/api/ai/model-settings?' + query);
    }).then(async response => {
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail?.message_string || 'Choose a compatible model');
      if (!element.isConnected || checkpoint.value || (lora?.value || '') !== expectedLora) return;
      if (data.checkpoint_string) {
        checkpoint.value = data.checkpoint_string;
        const picker = element.querySelector('[data-model-param="checkpoint"]')?._picker;
        if (picker) picker.value = data.checkpoint_string;
      }
    }).catch(error => {
      if (element.isConnected && !checkpoint.value) element.querySelector('.nrec').textContent = error.message;
    }).finally(() => {
      if (pendingModelSelections.get(String(id)) === promise) pendingModelSelections.delete(String(id));
    });
    pendingModelSelections.set(String(id), promise);
  }

  async function prepareGraphSnapshot() {
    await Promise.all([...pendingImageUploads.values(), ...pendingModelSelections.values()]);
  }

  function addWorkflowSelectionContext(id, query) {
    const data = editor.getNodeFromId(id);
    const fields = meta(id)?.inFields || [];
    fields.forEach((field, index) => {
      if (field.startsWith('control_') && data?.inputs?.['input_' + (index + 1)]?.connections?.length)
        query.set('control_channel', field.slice(8));
    });
    const mode = nodeElement(id)?.querySelector('[data-param="mode"]')?.value;
    if (mode) query.set('mode', mode);
  }

  function pacedSubmitFetch(url, options) {
    return new Promise((resolve, reject) => {
      submitQueue.push({start: () => fetch(url, options), resolve, reject});
      pumpSubmitQueue();
    });
  }

  async function readJsonResponse(response) {
    const text = await response.text();
    if (!text.trim()) return {data:null, text:''};
    try {
      return {data:JSON.parse(text), text};
    } catch (error) {
      return {data:null, text};
    }
  }

  function retryAfterMilliseconds(response) {
    const raw = response.headers?.get?.('Retry-After');
    if (!raw) return 1000;
    const seconds = Number(raw);
    if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
    const at = Date.parse(raw);
    return Number.isFinite(at) ? Math.max(0, at - Date.now()) : 1000;
  }

  function nonJsonHttpError(response, text) {
    const status = Number(response.status) || 0;
    const kind = /^\s*</.test(text || '') ? 'an HTML error page' : 'a non-JSON response';
    const ambiguous = [502, 504].includes(status)
      ? ' It was not retried because the farm may already have accepted the task.' : '';
    return `HTTP ${status || 'error'} — the service returned ${kind}.${ambiguous}`;
  }

  /**
   * Every submit carries one request id for all its attempts; the server
   * answers a repeat with the first answer, so a 502/503/504 or a dropped
   * connection (a deploy restarting the backend) is retried safely instead
   * of failing the node (2026-09-27).
   */
  const RESTART_RETRY_MS = [2000, 4000, 8000, 12000, 16000, 20000];
  // The editor build (the content hash in this script's own ?v=): the server
  // refuses renders from an older build (owner, 2026-09-28: tabs opened before
  // a deploy resubmitted jobs a restart had wiped).
  const EDITOR_BUILD = (() => {
    try {
      const tag = document.querySelector('script[src*="/static/js/ai-nodes.js"]');
      return tag ? (new URL(tag.src, location.href).searchParams.get('v') || '') : '';
    } catch (_) { return ''; }
  })();
  function outdatedBanner() {
    if (document.getElementById('editor-outdated')) return;
    const bar = document.createElement('div');
    bar.id = 'editor-outdated';
    bar.setAttribute('role', 'alert');
    bar.style.cssText = 'position:fixed;z-index:10001;left:50%;top:10px;transform:translateX(-50%);display:flex;gap:14px;align-items:center;' +
      'padding:10px 12px 10px 18px;border-radius:12px;background:#1e1b4b;border:1px solid #818cf8;color:#fff;font:600 14px system-ui;' +
      'box-shadow:0 8px 30px rgba(0,0,0,.5)';
    bar.innerHTML = '<span>The site was updated — reload to keep rendering. Your graph and results are saved.</span>' +
      '<button type="button" style="padding:8px 18px;border:0;border-radius:9px;background:#6366f1;color:#fff;font:700 14px system-ui;cursor:pointer">Reload</button>';
    bar.querySelector('button').addEventListener('click', () => location.reload());
    document.body.appendChild(bar);
    const run = document.getElementById('run');
    if (run) { run.disabled = true; run.title = 'Reload the page first: the editor was updated'; }
  }

  /**
   * Headers that tie a submit to its graph node (owner, 2026-09-28): the
   * saved graph, the node's stored id and this Render press. The server keeps
   * them on the farm task; a save that drops or changes the node cancels the
   * job while it still waits, whichever tab submitted it.
   */
  function graphContextHeaders(context) {
    const headers = {};
    const nodeId = context && context.nodeId != null ? String(context.nodeId) : '';
    if (!graphId || !nodeId) return headers;
    const stored = storedIdMap().get(nodeId) || nodeId;
    headers['X-Graph-Id'] = graphId;
    headers['X-Node-Id'] = stored;
    headers['X-Submit-Session'] = runSession;
    return headers;
  }

  async function submitJson(url, body, onRetry, context) {
    const requestId = (window.crypto && crypto.randomUUID) ? crypto.randomUUID()
      : 'r' + Date.now().toString(36) + Math.random().toString(36).slice(2, 12);
    let outageTries = 0;
    for (let attempt = 0; attempt <= 6 + RESTART_RETRY_MS.length; attempt += 1) {
      let response;
      try {
        response = await pacedSubmitFetch(url, {
          method: 'POST',
          headers: Object.assign({'Content-Type': 'application/json', 'X-Client-Request-Id': requestId, 'X-Editor-Build': EDITOR_BUILD},
            graphContextHeaders(context)),
          body: JSON.stringify(body)
        });
      } catch (error) {
        if (outageTries < RESTART_RETRY_MS.length) {
          const delay = RESTART_RETRY_MS[outageTries++];
          if (onRetry) onRetry({attempt: attempt + 1, delay, restarting: true});
          await sleep(delay);
          continue;
        }
        throw new Error('Could not connect to the service after several tries.');
      }
      if ([502, 503, 504].includes(response.status) && outageTries < RESTART_RETRY_MS.length) {
        const delay = RESTART_RETRY_MS[outageTries++];
        if (onRetry) onRetry({attempt: attempt + 1, delay, restarting: true});
        await sleep(delay);
        continue;
      }
      let parsed;
      try {
        parsed = await readJsonResponse(response);
      } catch (error) {
        throw new Error('The service response could not be read. It was not retried because task acceptance is unknown.');
      }
      if (response.status === 429 && attempt < 6) {
        const delay = Math.min(15000, retryAfterMilliseconds(response)) +
          Math.floor(Math.random() * 126);
        if (onRetry) onRetry({attempt:attempt + 1, delay});
        await sleep(delay);
        continue;
      }
      if (!response.ok) {
        const code = parsed.data && parsed.data.detail && parsed.data.detail.error_string;
        if (response.status === 409 && code === 'editor_outdated') {
          // Not a node failure: nothing is marked failed or skipped. The run
          // simply stops here (this promise never settles) and the banner asks
          // for a reload, after which the saved graph and results come back.
          outdatedBanner();
          return new Promise(() => {});
        }
        if (parsed.data) throw new Error(describeError(parsed.data, response.status));
        throw new Error(nonJsonHttpError(response, parsed.text));
      }
      if (!parsed.data || typeof parsed.data !== 'object' || Array.isArray(parsed.data)) {
        throw new Error(nonJsonHttpError(response, parsed.text));
      }
      return parsed.data;
    }
    throw new Error('The service is still rate limited after 6 retries. Try Render again shortly.');
  }

  /**
   * One status line per node.
   *
   * The progress tracker (AIEntities.startTask) writes its own caption under
   * the bar — "f12 · ~1m 29s estimated", "Queued · f12 · 2nd · ~3m" — which
   * repeated what the node's state line already said. The caption is hidden
   * on this page and folded into the state line instead:
   * "rendering · f12 · ~1m 29s".
   */
  function compactStatus(etaText, phase) {
    const text = String(etaText || '').trim();
    if (!text) return '';
    if (/^queued\b/i.test(text)) return 'queued' + text.slice(6);
    const parts = text.split(' · ')
      .map(part => part.replace(/\s+estimated$/, '').trim())
      .filter(part => part && part.toLowerCase() !== 'rendering');
    return [phase || 'rendering'].concat(parts).join(' · ');
  }

  function syncStatusLine(node) {
    if (!node || !node.querySelector) return;
    const state = node.querySelector('.nstate');
    const eta = node.querySelector('.nprog .task-eta');
    const bar = eta && eta.closest('.nprog');
    if (!state || !bar || !(bar.classList.contains('running') || bar.classList.contains('queued'))) return;
    const text = compactStatus(eta.textContent, state.dataset.phase);
    if (text && state.textContent !== text) state.textContent = text;
  }

  /**
   * Keep the state line in step with the tracker, and carry the (hidden)
   * applied-settings note as the state line's tooltip.
   */
  function installStatusLines(canvas) {
    if (!canvas || typeof MutationObserver === 'undefined') return;
    const pending = new Set();
    let queued = false;
    const flush = () => {
      queued = false;
      pending.forEach(node => {
        syncStatusLine(node);
        const note = node.querySelector('.nrec');
        const state = node.querySelector('.nstate');
        if (note && state) state.title = note.textContent || '';
      });
      pending.clear();
    };
    new MutationObserver(records => {
      for (const record of records) {
        const target = record.target.nodeType === 1 ? record.target : record.target.parentElement;
        if (!target || !target.closest) continue;
        const holder = target.closest('.task-eta, .nrec');
        const node = holder && holder.closest('.drawflow-node');
        if (node) pending.add(node);
      }
      if (pending.size && !queued) { queued = true; setTimeout(flush, 60); }
    }).observe(canvas, {subtree: true, childList: true, characterData: true});
  }

  function taskStateReporter(element, tracker, accepted, execution) {
    return data => {
      if (execution && !executionIsCurrent(execution)) return;
      const status = String(data.status_string || data.status || 'queued').toLowerCase();
      const worker = data.node_string || data.render_server_name || accepted.node_string ||
        (String(accepted.task_id_string || '').includes('.') ? accepted.task_id_string.split('.')[0] : '');
      const active = ['rendering', 'processing', 'running', 'in_progress', 'generating', 'converting'].includes(status);
      const phase = data.stage_string || data.stage || (active ? 'rendering' : 'queued');
      // "waiting for a worker" is what we used to say because it was all we
      // knew; the farm now says where in the line the job actually is.
      const place = !active && window.AIEntities
        ? window.AIEntities.queuePlaceLabel(data.queue_position_int, data.queue_length_int) : '';
      element.textContent = (active ? phase : status === 'completed' ? 'completed' : 'queued') +
        (place ? ' · ' + place : '') +
        (worker ? ' · ' + worker : place ? '' : ' — waiting for a worker');
      element.dataset.phase = active ? phase : 'queued';
      if (tracker && tracker.setState) tracker.setState({active, worker, phase,
        startedAt: data.started_at_unix_float || 0,
        queuePosition: data.queue_position_int, queueLength: data.queue_length_int});
      syncStatusLine(element.closest && element.closest('.drawflow-node'));
      document.dispatchEvent(new CustomEvent('ai-task-status', {detail: {worker, status}}));
    };
  }

  async function pollAiStatus(accepted, runner, report) {
    if (accepted[runner.field]) return accepted[runner.field];
    const id = accepted.task_id_string;
    for (let attempt = 0; attempt < 120; attempt++) {
      await sleep(3000);
      const data = await fetch('/api/ai/status/' + encodeURIComponent(id)).then(r => r.json()).catch(() => null);
      if (!data) continue;
      if (report) report(data);
      if (data.finished_bool) {
        if (data[runner.field]) return data[runner.field];
        throw new Error(data.error_string || 'the model returned nothing');
      }
    }
    throw new Error('the answer did not arrive in time');
  }

  function avatarStatusUrl(raw, taskId) {
    const fallback = '/api/ai/avatar-from-image/status/' + encodeURIComponent(taskId || '');
    const parsed = new URL(raw || fallback, location.origin);
    if (parsed.origin !== location.origin ||
        !parsed.pathname.startsWith('/api/ai/avatar-from-image/status/')) {
      throw new Error('Avatar creation returned an unsafe status address.');
    }
    return parsed.pathname + parsed.search;
  }

  async function pollAvatarStatus(accepted, runner, report) {
    if (accepted[runner.field]) return accepted[runner.field];
    if (accepted.finished_bool) {
      throw new Error(accepted.error_string || 'Avatar creation finished without a saved profile.');
    }
    let url = avatarStatusUrl(accepted.status_url_string, accepted.task_id_string);
    let retrySeconds = Number(accepted.retry_after_seconds_float) || 2;
    for (let attempt = 0; attempt < 480; attempt++) {
      await sleep(Math.max(0.5, Math.min(10, retrySeconds)) * 1000);
      let response;
      try { response = await fetch(url); } catch (_) { continue; }
      if (response.status >= 500) continue;
      const parsed = await readJsonResponse(response);
      if (!response.ok) {
        if (parsed.data) throw new Error(describeError(parsed.data, response.status));
        throw new Error(nonJsonHttpError(response, parsed.text));
      }
      const data = parsed.data;
      if (!data || typeof data !== 'object') continue;
      if (report) report(data);
      if (data.status_url_string) url = avatarStatusUrl(data.status_url_string, accepted.task_id_string);
      retrySeconds = Number(data.retry_after_seconds_float) || 2;
      if (!data.finished_bool) continue;
      if (data.success_bool === false || String(data.status_string).toLowerCase() === 'failed') {
        throw new Error(data.error_string || 'Avatar creation failed.');
      }
      if (data[runner.field]) return data[runner.field];
      throw new Error('Avatar creation finished without a saved profile.');
    }
    throw new Error('Avatar creation did not arrive in time');
  }

  async function pollForFile(accepted, runner, report) {
    const url = accepted[runner.field];
    if (!url) throw new Error('the farm accepted the job without an output address');
    // The farm publishes where the file will be before it exists, so the file
    // appearing is the completion signal. Video is allowed half an hour.
    let missing = 0;
    for (let attempt = 0; attempt < 800; attempt++) {
      if (accepted.task_id_string) {
        const status = await fetch('/api/ai/render-status/' + encodeURIComponent(accepted.task_id_string))
          .then(response => response.status === 404 ? {gone: true} : (response.ok ? response.json() : null)).catch(() => null);
        // The farm no longer knows the task (cancelled and purged, or from an
        // old session): stop waiting unless the file is already there.
        if (status && status.gone) {
          missing += 1;
          if (missing >= 3) {
            const landed = await fetch(url, { method: 'HEAD' }).catch(() => null);
            if (landed && landed.ok) return url;
            throw new Error('the farm no longer has this task (cancelled or expired) — Render again');
          }
          await sleep(2500);
          continue;
        }
        missing = 0;
        if (status) {
          if (report) report(status);
          if (status.status_string === 'failed' || status.status_string === 'cancelled') {
            throw new Error(status.error_string || status.status_string);
          }
          if (status.status_string === 'completed') return status.output_url_string || url;
        }
      }
      const probe = await fetch(url, { method: 'HEAD' }).catch(() => null);
      if (probe && probe.ok) return url;
      await sleep(2500);
    }
    throw new Error('the render did not land in time; it may still be running');
  }

  /**
   * A node with several outputs finishes with {value, outputs}: `value` is its
   * first output (what a single-socket reader gets), `outputs` every output by
   * field. Everything else in the page still sees a plain value.
   */
  function splitMulti(finished) {
    if (finished && typeof finished === 'object' && !Array.isArray(finished) &&
        Object.prototype.hasOwnProperty.call(finished, 'outputs')) {
      return {value: finished.value, outputs: finished.outputs || null, items: finished.items || null, summary: finished.summary || ''};
    }
    return {value: finished, outputs: null};
  }

  /** What a wire carries: the named output when the node kept them apart. */
  function outputValue(upstream, field) {
    const outputs = upstream && upstream.outputs;
    if (outputs && field && Object.prototype.hasOwnProperty.call(outputs, field)) return outputs[field];
    return upstream ? upstream.value : '';
  }

  const AVATAR_BUILD_FIELDS = ['avatar_string', 'front_url_string', 'face_closeup_url_string',
    'full_body_url_string', 'three_quarter_left_url_string', 'three_quarter_right_url_string',
    'profile_left_url_string', 'profile_right_url_string', 'back_url_string', 'sheet_url_string',
    'source_frame_url_string', 'description_string'];

  function avatarBuildOutputs(data) {
    const outputs = {};
    AVATAR_BUILD_FIELDS.forEach(field => { if (data && data[field]) outputs[field] = String(data[field]); });
    return outputs;
  }

  async function pollAvatarBuild(accepted, runner, report) {
    const id = String(accepted.task_id_string || '');
    if (!/^avb_[a-f0-9]{24}$/.test(id)) throw new Error('the Avatar builder returned no job');
    let data = accepted;
    for (let attempt = 0; attempt < 1500; attempt++) {
      if (data && data.finished_bool) {
        if (data.success_bool === false || String(data.status_string) === 'failed') {
          throw new Error(data.error_string || 'the Avatar build failed');
        }
        if (!data.avatar_string) throw new Error('the Avatar build finished without saving');
        return {value: data.avatar_string, outputs: avatarBuildOutputs(data)};
      }
      await sleep(Math.max(2, Math.min(10, Number(data && data.retry_after_seconds_float) || 4)) * 1000);
      const response = await fetch('/api/ai/avatar-build/status/' + encodeURIComponent(id)).catch(() => null);
      if (!response || response.status >= 500) continue;
      const parsed = await readJsonResponse(response);
      if (!response.ok) {
        if (parsed.data) throw new Error(describeError(parsed.data, response.status));
        throw new Error('HTTP ' + response.status);
      }
      data = parsed.data || {};
      if (report && !data.finished_bool) {
        const views = Object.keys(data.views_object || {}).length;
        report({status_string: 'running', node_string: 'avatar',
                stage_string: (data.stage_string || 'building') + (views ? ' · ' + views + ' views' : '')});
      }
    }
    throw new Error('the Avatar build did not finish in time');
  }

  async function poll3dStatus(accepted, runner, report) {
    const id = accepted.task_id_string;
    for (let attempt = 0; attempt < 400; attempt++) {
      await sleep(5000);
      const data = await fetch('/api/3dmodel/status/' + encodeURIComponent(id))
        .then(r => r.json()).catch(() => null);
      if (!data) continue;
      if (report) report(data);
      if (data.finished_bool) {
        if (data.model_url_string) {
          return {value: data.model_url_string,
                  outputs: {model_url_string: data.model_url_string, preview_url_string: data.preview_url_string || ''}};
        }
        throw new Error(data.error_string || 'the node did not produce a model');
      }
    }
    throw new Error('the model did not arrive in time');
  }

  /** Whether this socket was declared to take a clip as well as a picture. */
  function socketTakesVideo(serviceId, field) {
    const entry = catalogue ? serviceById(serviceId) : null;
    const input = ((entry || {}).inputs || []).find(item => item.field === field);
    return !!input && (input.also_accepts || []).includes('video');
  }

  /** What arrived, judged by the address the farm published it at. */
  function looksLikeVideo(value) {
    const text = String(value || '');
    if (text.startsWith('data:')) return text.slice(5, 25).startsWith('video/');
    return /\.(mp4|webm|mov|m4v)(\?|#|$)/i.test(text);
  }

  /** Auto-size nodes take the size of what actually arrived on the primary socket. */
  /* ------------------------------------------------------------ auto frames */

  /**
   * Frames follow the input clip (owner rule 2026-09-27, like auto-size): a
   * video node's frame count = the upstream clip's duration x 24 fps, snapped
   * to the model's grid (min + n*step: 8n+1 for LTX) and clamped to its range
   * (MiniMax H3 124-362 etc.). Source: the node's own driving/control clip,
   * else its first-frame clip, else the nearest clip upstream. Manual with 🔓.
   * Per-shot list items already take each shot's own length.
   */
  const OUTPUT_FPS = 24;
  const VIDEO_SOCKET_ORDER = ['control_video_url', 'video_url', 'source_url', 'image', 'image_url_end'];
  const clipDurationCache = new Map();

  function framesFollowInput(entry, params) {
    if (!params) return true;
    if (typeof params._frames_auto === 'boolean') return params._frames_auto;
    const declared = ((entry.params_array || []).find(item => item.name === 'frame_count') || {}).default;
    const value = Number(params.frame_count);
    return !(value > 0) || value === Number(declared);
  }

  function clipDuration(url) {
    url = String(url || '').trim();
    if (!/^https?:/.test(url)) return Promise.resolve(0);
    if (!clipDurationCache.has(url)) {
      clipDurationCache.set(url, (isCivitai(url) ? resolveMediaLink(url).then(r => r.type === 'video' ? r.url : '') : Promise.resolve(url))
        .then(real => !real || !looksLikeVideo(real) && !isCivitai(url) ? 0 : new Promise(resolve => {
          const clip = document.createElement('video');
          clip.preload = 'metadata';
          clip.muted = true;
          const timer = setTimeout(() => resolve(0), 20000);
          clip.onloadedmetadata = () => { clearTimeout(timer); resolve(Number(clip.duration) || 0); };
          clip.onerror = () => { clearTimeout(timer); resolve(0); };
          clip.src = real;
        })).catch(() => 0));
    }
    return clipDurationCache.get(url);
  }

  /** The clip a node's frames follow: {url, from} or null. */
  function frameSourceFor(id, graph) {
    const byId = new Map(graph.nodes.map(node => [String(node.id), node]));
    const valueOf = nodeId => {
      const node = byId.get(String(nodeId));
      if (!node) return '';
      if (node.kind === KIND_INPUT) {
        const field = nodeElement(nodeId) && nodeElement(nodeId).querySelector('[data-value]');
        return String((field && field.value) || node.value || '');
      }
      const record = runState.get(String(nodeId));
      return record && record.value && record.status === 'done' ? String(record.value) : '';
    };
    const labelOf = nodeId => {
      const node = byId.get(String(nodeId)) || {};
      return (node.params || {})._label || (serviceById(node.service) || {}).title || (node.kind === KIND_INPUT ? 'Media in' : String(nodeId));
    };
    const isClip = value => looksLikeVideo(value) || (isCivitai(value) && /\.(mp4|webm|mov)|video|transcode=true/i.test(value));
    const into = graph.links.filter(link => String(link.to) === String(id));
    // Fed per shot (Scene split or any list upstream): each item takes its own
    // shot's length in the list runner, so there is no single number to show.
    // A per-shot branch: Scene split somewhere upstream, not closed by Concat.
    const perShotFrom = start => {
      const seenUp = new Set();
      let queue = [String(start)];
      while (queue.length) {
        const nodeId = queue.shift();
        if (seenUp.has(nodeId)) continue;
        seenUp.add(nodeId);
        const from = byId.get(nodeId) || {};
        const record = runState.get(nodeId);
        if (from.service === 'scene_split' || (record && Array.isArray(record.items) && record.items.length)) return true;
        if (from.service === 'video_concat') continue;
        graph.links.filter(link => String(link.to) === nodeId).forEach(link => queue.push(String(link.from)));
      }
      return false;
    };
    const listFeed = into.find(link => perShotFrom(link.from));
    if (listFeed && (meta(id) || {}).framesAuto !== false) return {perShot: true, from: labelOf(listFeed.from)};
    for (const field of VIDEO_SOCKET_ORDER) {
      const link = into.find(item => item.input === field);
      if (!link) continue;
      const value = valueOf(link.from);
      if (isClip(value)) return {url: value, from: labelOf(link.from)};
    }
    // Nearest clip upstream (breadth first).
    const seen = new Set([String(id)]);
    let frontier = into.map(link => String(link.from));
    for (let depth = 0; depth < 8 && frontier.length; depth += 1) {
      const next = [];
      for (const nodeId of frontier) {
        if (seen.has(nodeId)) continue;
        seen.add(nodeId);
        const value = valueOf(nodeId);
        if (isClip(value)) return {url: value, from: labelOf(nodeId)};
        graph.links.filter(link => String(link.to) === nodeId).forEach(link => next.push(String(link.from)));
      }
      frontier = next;
    }
    return null;
  }

  function snapFrames(frames, control) {
    const min = Number(control.min) || 9, max = Number(control.max) || 393, step = Number(control.step) || 8;
    const wanted = Math.round(frames);
    let snapped = min + Math.round((wanted - min) / step) * step;
    snapped = Math.max(min, Math.min(max - ((max - min) % step), snapped));
    return {value: snapped, capped: wanted > max, wanted};
  }

  function paintFramesRow(id, auto, text) {
    const element = nodeElement(id);
    const control = element && element.querySelector('[data-param="frame_count"]');
    const label = control && control.closest('label, .nparam');
    if (!label) return;
    let row = element.querySelector('.nframes-auto');
    if (!row) {
      row = document.createElement('div');
      row.className = 'nsize-auto nframes-auto';
      row.innerHTML = '<button type="button" class="nsize-lock"></button><span class="nsize-text"></span>';
      label.parentElement.insertBefore(row, label);
      const button = row.querySelector('.nsize-lock');
      ['mousedown', 'pointerdown', 'touchstart'].forEach(type => button.addEventListener(type, event => event.stopPropagation()));
      button.addEventListener('click', event => {
        event.stopPropagation();
        const item = meta(id) || {};
        item.framesAuto = !(item.framesAuto !== false);
        invalidateNodeAndDownstream(id);
        scheduleAutoFrames();
      });
    }
    row.querySelector('.nsize-lock').textContent = auto ? '🔒 Auto' : '🔓 Manual';
    row.querySelector('.nsize-lock').title = auto ? 'Frames follow the input clip. Click to set them by hand.' : 'Manual frames. Click to follow the input clip.';
    row.querySelector('.nsize-text').textContent = text;
    const box = control._aislider && control._aislider.box;
    if (box) { box.style.pointerEvents = auto ? 'none' : ''; box.style.opacity = auto ? '.6' : ''; }
  }

  let autoFramesTimer = null;
  function scheduleAutoFrames() {
    clearTimeout(autoFramesTimer);
    autoFramesTimer = setTimeout(refreshAutoFrames, 300);
  }

  async function refreshAutoFrames() {
    if (!editor) return;
    const graph = graphFromCanvas();
    for (const node of graph.nodes) {
      const id = String(node.id);
      const item = meta(id);
      const element = nodeElement(id);
      const control = element && element.querySelector('[data-param="frame_count"]');
      if (!item || !control || typeof item.framesAuto !== 'boolean') continue;
      if (!item.framesAuto) { paintFramesRow(id, false, 'Manual · ' + control.value + ' frames'); continue; }
      const source = frameSourceFor(id, graph);
      if (!source) { paintFramesRow(id, true, 'Auto · no input clip — ' + control.value + ' frames'); continue; }
      if (source.perShot) { paintFramesRow(id, true, 'Auto · per shot — each shot’s own length (from ' + source.from + ')'); continue; }
      const seconds = await clipDuration(source.url);
      if (!(seconds > 0)) { paintFramesRow(id, true, 'Auto · reading ' + source.from + '…'); continue; }
      const fit = snapFrames(seconds * OUTPUT_FPS, control);
      if (String(control.value) !== String(fit.value)) {
        control.dataset.silentUpdate = 'yes';
        control.value = String(fit.value);
        control.dispatchEvent(new Event('input', {bubbles: true}));
        delete control.dataset.silentUpdate;
      }
      paintFramesRow(id, true, 'Auto · ' + fit.value + ' (' + (fit.value / OUTPUT_FPS).toFixed(2) + ' s from ' + source.from + ')' +
        (fit.capped ? ' — ' + fit.value + ' of ' + fit.wanted + ': split with Scene split' : ''));
    }
  }

  /** At run time the clip that actually arrived decides. */
  async function followInputFramesAtRun(node, resolved, params) {
    if (!params || params.frame_count == null || params._frames_auto === false) return;
    const item = meta(node.id);
    if (item && item.framesAuto === false) return;
    const clip = VIDEO_SOCKET_ORDER.map(field => resolved[field]).find(value => typeof value === 'string' && looksLikeVideo(value));
    if (!clip) return;
    const control = nodeElement(node.id) && nodeElement(node.id).querySelector('[data-param="frame_count"]');
    if (!control) return;
    const seconds = await clipDuration(clip);
    if (seconds > 0) params.frame_count = snapFrames(seconds * OUTPUT_FPS, control).value;
  }

  async function followInputSizeAtRun(node, resolved, params) {
    if (!params || params.width == null || params.height == null) return;
    if (params._follow_input_size === false || params._size_auto === false) return;
    if (!nodeGroups || !nodeGroups.mediaDimensions) return;
    const order = ['image', 'image_url_end', 'video_url', 'control_video_url', 'source', 'source_url'];
    let source = order.map(field => resolved[field]).find(value => typeof value === 'string' && /^(https?:|data:)/.test(value));
    if (!source) source = Object.keys(resolved).filter(field => !/^control_(pose|depth|canny)$/.test(field))
      .map(field => resolved[field]).find(value => typeof value === 'string' && /^(https?:|data:)/.test(value) &&
        /\.(png|jpe?g|webp|gif|mp4|webm|mov|m4v)(\?|#|$)|^data:(image|video)\//i.test(value));
    if (!source) return;
    try {
      const size = nodeGroups.fitDimensions(await nodeGroups.mediaDimensions(source), node.service);
      if (size) { params.width = size.width; params.height = size.height; }
    } catch (error) { /* keep the canvas size */ }
  }

  const HALF_HD_LONG = 960;
  const VIDEO_SAMPLERS = new Set(['video', 'video_control', 'avatar_video']);

  /** Clip at half-HD -> x2 through /api/upscale2x (the post step of a big target). */
  async function upscaleClip2x(url, state, nodeId) {
    if (state) { state.textContent = 'upscaling 2× (half-HD render → target size)…'; state.className = 'nstate running'; }
    const accepted = await submitJson('/api/upscale2x', {video_url: url}, undefined, nodeId != null ? {nodeId} : undefined);
    return pollForFile(accepted, {field: 'output_url_string', type: 'video'}, null);
  }

  const MAP_RULES = {
    pose: 'an OpenPose skeleton map: pose the person exactly like it, same place and size in the frame',
    depth: 'a depth map (near = white) of the layout only: keep its perspective and every object\'s place',
    canny: 'an edge map of the layout only: follow its edges for the room, furniture and framing',
    normal: 'a grey shaded render of the scene geometry: use it only for shapes, layout and surface orientation, not for colours or lighting'
  };
  const MAP_PLACEHOLDER = ' Any person in the map is only a placeholder: draw the character from the other picture in that place instead.';
  /** Where the grey-shaded copy of a farm-made normal map is served. */
  function shadedNormalUrl(url) {
    const match = /\/renderfin\/render\/[^/]+\/([0-9a-f-]{36})\.png(?:[?#]|$)/i.exec(String(url || ''));
    return match ? location.origin + '/api/ai/normal-shade/' + match[1] + '.png' : '';
  }
  function mapChannels() {
    const channels = new Map();
    runState.forEach(record => {
      const type = String((record && record.type) || '');
      if (type.startsWith('control_') && record.value) channels.set(String(record.value), type.slice(8));
    });
    return channels;
  }
  /**
   * Qwen-Image 2.1 reads its pictures as <image1>..<image3>, and <image1> is
   * the one it edits: the canvas whose size and composition the answer keeps.
   * One rule for the order (2026-09-29): the ordinary pictures first, in socket
   * order, then the control maps (with a map in slot 1 Qwen redrew the map's
   * subject and ignored the character, 2026-09-28); empty sockets are closed
   * up. `renumber` maps a socket number to the picture's final number, and
   * every text that counts pictures by socket (the wired prompt, the typed
   * instruction, the node's standing instruction) is renumbered with it. The
   * map hints are written afterwards, in the final numbering.
   */
  function orderPictures(serviceId, resolved) {
    if (serviceId !== 'qwen_image' || !resolved) return {resolved, renumber: null};
    const channels = mapChannels();
    const wired = ['image', 'reference_2', 'reference_3']
      .map((field, index) => ({socket: index + 1, url: resolved[field]}))
      .filter(item => item.url);
    const isMap = item => !!channels.get(String(item.url));
    const ordered = wired.filter(item => !isMap(item)).concat(wired.filter(isMap));
    if (ordered.every((item, index) => item.socket === index + 1)) return {resolved, renumber: null};
    const out = Object.assign({}, resolved);
    const renumber = {};
    ['image', 'reference_2', 'reference_3'].forEach(field => delete out[field]);
    ordered.forEach((item, index) => {
      out[index === 0 ? 'image' : 'reference_' + (index + 1)] = item.url;
      renumber[item.socket] = index + 1;
    });
    return {resolved: out, renumber};
  }
  /** "image 2", "Picture 2", "<image2>" counted by socket, rewritten to the final number. */
  function renumberImages(text, renumber) {
    if (!renumber || typeof text !== 'string' || !text) return text;
    // One pass, so a number that was just rewritten is never rewritten again.
    return text.replace(/<\s*image\s*([1-3])\s*>|\b(image|picture)(\s*)([1-3])\b/gi,
      (whole, tagged, word, gap, plain) => {
        const n = renumber[tagged || plain];
        if (!n) return whole;
        return tagged ? '<image' + n + '>' : word + gap + n;
      });
  }
  /** Final picture numbers the author's own texts name ("<image3>", "image 3", "picture 3"). */
  function picturesNamed(texts) {
    const named = new Set();
    texts.filter(text => typeof text === 'string' && text).join(' ')
      .replace(/<\s*image\s*([1-3])\s*>|\b(?:image|picture)\s*([1-3])\b/gi, (whole, tagged, plain) => {
        named.add(Number(tagged || plain));
        return whole;
      });
    return named;
  }
  /** "Image N is a pose map: ..." for every control map among the pictures. */
  function controlMapHints(resolved, serviceId, named) {
    const channels = mapChannels();
    if (!channels.size) return '';
    if (serviceId === 'qwen_image') {
      // Qwen-Image names its pictures <image1>.. (the pictures are already in
      // their final order). "Draw the person from <imageK> there" only when a
      // single ordinary picture makes it unambiguous; with a scene and a
      // character both wired in, the prompt says who goes where (2026-09-29).
      // A map the node's own text already names gets no hint: appended after
      // a swap instruction that described the depth map, the hint turned 3 of
      // 4 seeds back into the scene's actor (sweep, 2026-09-29).
      const fields = ['image', 'reference_2', 'reference_3'].filter(field => resolved && resolved[field]);
      const plain = fields.filter(field => !channels.get(String(resolved[field])));
      const qwenHints = [];
      fields.forEach((field, index) => {
        const channel = channels.get(String(resolved[field]));
        if (!channel || !MAP_RULES[channel]) return;
        if (named && named.has(index + 1)) return;
        let hint = '<image' + (index + 1) + '> is ' + MAP_RULES[channel] + '; do not draw the map itself.';
        if (channel !== 'pose' && plain.length === 1) {
          hint += ' Any person in the map only marks a place and a pose: draw the person from <image' +
                  (fields.indexOf(plain[0]) + 1) + '> there instead.';
        }
        qwenHints.push(hint);
      });
      return qwenHints.join(' ');
    }
    const hints = [];
    Object.keys(resolved || {}).forEach(field => {
      const match = field === 'image' ? ['', '1'] : /^reference_(\d+)$/.exec(field);
      const channel = match && channels.get(String(resolved[field]));
      if (channel && MAP_RULES[channel]) {
        hints.push('Image ' + match[1] + ' is ' + MAP_RULES[channel] + '; do not draw the map itself.' +
                   (channel === 'pose' ? '' : MAP_PLACEHOLDER));
      }
    });
    return hints.join(' ');
  }

  function bodyFor(serviceId, resolved, params) {
    const body = {};
    const rawResolvedV10 = resolved;  // per-socket strengths read the original sockets
    // An empty LoRA slot carries a strength and nothing to apply it to.
    if (params && !String(params.lora || '').trim() && 'lora_strength' in params) {
      params = Object.assign({}, params);
      delete params.lora_strength;
    }
    const ordering = orderPictures(serviceId, resolved);
    resolved = ordering.resolved;
    const mapHints = controlMapHints(resolved, serviceId);
    // A normal map travels as its grey shaded copy: the RGB leaks into renders.
    if (mapHints) {
      const channels = mapChannels();
      resolved = Object.assign({}, resolved);
      Object.keys(resolved).forEach(field => {
        if ((field === 'image' || /^reference_\d+$/.test(field)) &&
            channels.get(String(resolved[field])) === 'normal') {
          resolved[field] = shadedNormalUrl(resolved[field]) || resolved[field];
        }
      });
    }
    if (serviceId === 'video' && resolved && !resolved.image && resolved.image_url_end) {
      resolved = Object.assign({}, resolved, {image: resolved.image_url_end});
      delete resolved.image_url_end;
    }
    if (serviceId.startsWith('control_')) body.channel = serviceId.slice('control_'.length);
    if (serviceId === 'video_frame') body.view = 'first_frame';
    if (serviceId === 'video_storyboard') body.view = 'storyboard';
    Object.keys(params || {}).forEach(name => {
      if (name.startsWith('_')) return;
      const value = params[name];
      // A zero or an empty string here means "leave the workflow's own value",
      // so it is left out rather than sent as an override.
      if (value !== '' && (value !== 0 || name.startsWith('control_')) && value !== null && value !== undefined) body[name] = value;
    });
    // Pictures 2..N of a multi-reference node travel as one ordered list; the
    // socket number is the order the prompt counts them in.
    const references = Object.keys(resolved)
      .map(field => ({field, match: /^reference_(\d+)$/.exec(field)}))
      .filter(item => item.match && resolved[item.field])
      .sort((a, b) => Number(a.match[1]) - Number(b.match[1]))
      .map(item => resolved[item.field]);
    if (references.length) body.reference_image_urls = references;
    // Owner rule 2026-09-28: in Image / Video / Qwen-Image the typed text is an
    // instruction applied to a wired prompt (the server's text LLM rewrites
    // it), not replaced by it; alone it is the prompt (translated if needed).
    const typedPrompt = PROMPT_EDIT_SERVICES.has(serviceId) ? String((params || {}).prompt || '').trim() : '';
    if (PROMPT_EDIT_SERVICES.has(serviceId) && 'prompt_translate' in body) body.prompt_translate = body.prompt_translate !== 'off';
    Object.keys(resolved).forEach(field => {
      const value = resolved[field];
      if (/^reference_\d+$/.test(field)) return;
      if (field === 'image' || field === 'image_url_end') {
        // A socket that declares both kinds routes by what arrived: the same
        // wire carries a picture to `image_url` and a clip to `video_url`.
        // Read off the value, not off a type passed alongside, so a retry and
        // a graph reopened from a link behave the same as the first run.
        // Qwen-Image and Image have no video_url field: a clip goes as image_url and
        // the server reads its first frame (sent as video_url it was dropped, and
        // the edit failed "needs a picture", 2026-09-27).
        if (field === 'image' && !CLIP_AS_PICTURE.has(serviceId) && socketTakesVideo(serviceId, 'image') && looksLikeVideo(value)) {
          body.video_url = value;
          return;
        }
        const key = field === 'image' ? 'image_url' : 'image_url_end';
        const inline = field === 'image' ? 'image_base64' : 'image_base64_end';
        if (String(value).startsWith('data:')) body[inline] = value; else body[key] = value;
      } else {
        body[field] = value;
      }
    });
    if (typedPrompt && typeof resolved.prompt === 'string' && resolved.prompt.trim()) body.prompt_edit = typedPrompt;
    // Owner 2026-09-29: in Text and Vision the typed instruction is no longer
    // dropped when a prompt is wired into the same socket; the typed text
    // leads and the wired text follows it.
    if ((serviceId === 'text' || serviceId === 'vision') && typeof resolved.prompt === 'string' && resolved.prompt.trim()) {
      const typed = String((params || {}).prompt || '').trim();
      if (typed && typed !== resolved.prompt.trim()) body.prompt = typed + '\n\n' + resolved.prompt.trim();
    }
    // Texts count the pictures by socket; the request counts them in their
    // final order (orderPictures). The map hints below are already final.
    if (ordering.renumber) {
      if (typeof body.prompt === 'string') body.prompt = renumberImages(body.prompt, ordering.renumber);
      if (typeof body.prompt_edit === 'string') body.prompt_edit = renumberImages(body.prompt_edit, ordering.renumber);
    }
    // Pictures the node's own texts already name, in final numbers: a custom
    // standing instruction, the prompt and the typed instruction (not the
    // service default). They get no automatic hint (controlMapHints) and no
    // strength hint (ai-node-lists.js applyRefStrength, via body._named).
    const declaration = catalogue ? serviceById(serviceId) : null;
    let named = null;
    if (serviceId === 'qwen_image') {
      const own = (params || {})._system_prompt;
      const custom = typeof own === 'string' && own.trim() &&
        own.trim() !== String((declaration && declaration.system_prompt_default) || '').trim() ? own : '';
      named = picturesNamed([renumberImages(custom, ordering.renumber), body.prompt, body.prompt_edit]);
      Object.defineProperty(body, '_named', {value: named, enumerable: false, configurable: true});
    }
    const hintText = serviceId === 'qwen_image' ? controlMapHints(resolved, serviceId, named) : mapHints;
    // A control map wired into a picture socket is a reference, not a photo:
    // say which picture it is and what to take from it.
    if (hintText) {
      if (typeof body.prompt === 'string' && body.prompt.trim()) body.prompt = body.prompt.trim() + ' ' + hintText;
      else if (serviceId === 'vision' || serviceId === 'text') body._map_hint = hintText;
    }
    // A node that carries a standing instruction always asks for the answer
    // alone: one JSON object in, `output_text` out. The instruction travels as
    // its own field so it never lands in the text the next node reads, and it
    // is part of the request signature, so editing it re-runs the node.
    if (declaration && declaration.system_prompt_capable) {
      const standing = (params || {})._system_prompt;
      const text = renumberImages(String(typeof standing === 'string'
        ? standing : (declaration.system_prompt_default || '')), ordering.renumber);
      const withHint = [text.trim(), body._map_hint || ''].filter(Boolean).join(' ');
      if (withHint) body.system_prompt = withHint;
      // Image and Video read their standing instruction only when the text is
      // empty; they are not answer-writing services.
      if (!['image', 'video'].includes(serviceId)) body.structured = true;
    }
    delete body._map_hint;
    // A LoRA of another model family (left in a slot when the checkpoint
    // changed) is left out, so the render runs with the ones that fit; the
    // slot says so inline (ai-node-lora-stack.js).
    if (typeof window !== 'undefined' && window.AINodeLoraStack && window.AINodeLoraStack.filterBody) {
      window.AINodeLoraStack.filterBody(serviceId, body);
    }
    // A service that takes the quality itself (the Avatar builder sizes its
    // own views) gets the graph's unless its node picked one.
    if (declaration && (declaration.params_array || []).some(item => item.name === 'render_quality') &&
        !body.render_quality) body.render_quality = renderQuality;
    // Render quality: every width/height scaled, rounded and clamped here, so
    // the scaled size is what the signature records and what the server gets.
    if (typeof window !== 'undefined' && window.AIRenderQuality && renderQuality !== 'normal') {
      window.AIRenderQuality.applyToBody(serviceId, body, renderQuality, declaration);
    }
    // Owner rule: video samples within half-HD at every quality. A larger
    // target (Full with a big manual size, 2x) renders at half-HD and is then
    // enlarged 2x by the Upscale 2x service; 1280x1920x297 frames ran a 24 GB
    // card out of memory (2026-09-27).
    if (VIDEO_SAMPLERS.has(serviceId) && Number(body.width) > 0 && Number(body.height) > 0) {
      const w = Number(body.width), h = Number(body.height);
      if (Math.max(w, h) > HALF_HD_LONG) {
        const s = HALF_HD_LONG / Math.max(w, h);
        body.width = Math.max(256, Math.round(w * s / 32) * 32);
        body.height = Math.max(256, Math.round(h * s / 32) * 32);
        body._post_upscale = 2;
      }
    }
    if (window.AINodeLists) window.AINodeLists.adjustBody(serviceId, body, rawResolvedV10, params);
    return body;
  }

  // The language models charge their reasoning to the answer budget, so a
  // budget that is merely a bit small produces no answer at all rather than a
  // short one. One retry at double covers the case the per-model default does
  // not, and says it is doing so instead of looking like a stall.
  const BUDGET_EXHAUSTED = 'model_spent_its_budget_thinking';

  async function runServiceNode(id, resolved, params, execution, budget) {
    const attempt = budget ? 1 : 0;
    const node = meta(id);
    if (!node) throw new Error('node was removed');
    let runner = null;
    const element = nodeElement(id);
    if (!element) throw new Error('node was removed');
    const state = element.querySelector('.nstate');
    const progress = element.querySelector('.nprog, .task-prog');
    const outBox = element.querySelector('.nout');
    if (executionIsCurrent(execution)) {
      state.textContent = 'sending…';
      state.className = 'nstate running';
      // Keep the last successful preview visible while its replacement renders.
    }
    let task = null;
    try {
      runner = runnerFor(node.service);
      task = window.AIEntities ? window.AIEntities.startTask(progress, node.service) : null;
      const submitBody = Object.assign(
        bodyFor(node.service, resolved, params),
        budget ? {max_output_tokens:budget} : {});
      const postUpscale = submitBody._post_upscale;
      delete submitBody._post_upscale;
      const accepted = await submitJson(runner.api, submitBody, retry => {
        if (!executionIsCurrent(execution)) return;
        state.textContent = retry.restarting
          ? `server restarting — retrying in ${Math.ceil(retry.delay / 1000)}s`
          : `queued by the site — retrying in ${Math.ceil(retry.delay / 1000)}s`;
        state.className = 'nstate running';
      }, {nodeId: id});
      execution.taskId = accepted.task_id_string || '';
      try { paintSentPrompt(id, accepted); } catch (_) { /* display only */ }
      try { pendingParams.set(String(id), paramsUsed(submitBody, accepted)); } catch (_) { /* display only */ }
      if (executionIsCurrent(execution)) state.textContent = 'queued — waiting for a worker';
      // Recorded before the wait, not after: the whole point is that a link
      // opened mid-render knows which task to carry on watching.
      if (executionIsCurrent(execution)) {
        recordResult(id, {
          status: 'running', type: runnerType(runner, accepted[runner.field] || ''),
          value: accepted[runner.field] || '',
          task_id: accepted.task_id_string || '',
          input_reference_url: execution.inputReference || '',
          started_at: Date.now() / 1000
        });
      }
      let value;
      let outputs = null;
      let listItems = null;
      let listSummary = '';
      try {
        ({value, outputs, items: listItems, summary: listSummary} = splitMulti(await runner.finish(accepted, runner,
          taskStateReporter(state, task, accepted, execution))));
        if (postUpscale && value) {
          value = await upscaleClip2x(value, executionIsCurrent(execution) ? state : null, id);
          if (outputs && outputs.video_url_string) outputs.video_url_string = value;
        }
      } catch (error) {
        if (!attempt && String(error.message || '').indexOf(BUDGET_EXHAUSTED) !== -1) {
          if (!executionIsCurrent(execution)) throw error;
          if (executionIsCurrent(execution)) {
            state.textContent = 'the answer budget ran out — retrying with more';
          }
          const body = bodyFor(node.service, resolved, params);
          const bigger = (Number(body.max_output_tokens) || 1024) * 2;
          if (task) task.clear();
          return runServiceNode(id, resolved, params, execution, Math.min(bigger, 8192));
        }
        // Owner rule (2026-09-28): a restart wipes the queue and it STAYS
        // empty — a job cancelled by it is not submitted again. The node says
        // "server restarted — press Render again" and waits for a person.
        throw error;
      }
      finishTaskTracker(task, true, execution, progress);
      if (executionIsCurrent(execution)) {
        state.textContent = accepted.cache_hit_bool ? 'cached' : 'done';
        state.className = 'nstate done';
        showResult(outBox, runnerType(runner, value), value, outputs);
        recordResult(id, Object.assign({ status: 'done', type: runnerType(runner, value), value: value,
                           input_reference_url: execution.inputReference || '',
                           task_id: accepted.task_id_string || '' }, outputs ? {outputs} : {},
                           listItems ? {items: listItems, summary: listSummary || ''} : {}));
        if (listItems && window.AINodeLists) window.AINodeLists.paint(id);
      }
      return Object.assign({ type: runnerType(runner, value), value: value }, outputs ? {outputs} : {},
                           listItems ? {items: listItems} : {});
    } catch (error) {
      finishTaskTracker(task, false, execution, progress);
      if (executionIsCurrent(execution)) {
        state.textContent = String(error.message || error);
        state.className = 'nstate failed';
        recordResult(id, { status: 'failed', type: runner?.type || '', value: '',
                           error: String(error.message || error) });
      }
      throw error;
    }
  }

  /* ------------------------------------------------------ preview metadata */

  /**
   * The pixel size of a preview, in its top-left corner.
   *
   * Read off the media itself once the browser has it, never from the width
   * and height parameters: those say what was asked for, and the interesting
   * question — especially with a ControlNet map or a model that rounds to its
   * own grid — is what actually came back. The gallery at /workflows shows the
   * same badge in the same corner, so the two pages agree on what a size looks
   * like. The badge never takes a click: the picture underneath it opens the
   * full-size preview and must keep doing so at every pixel.
   */
  // Frame counts of clips, by address: a number once known, a promise while
  // the server counts, null when it cannot (the badge then shows the size only).
  const clipFrames = new Map();
  function videoFrames(media, repaint) {
    const url = String(media.currentSrc || media.src || '').split('#')[0];
    if (!/^https:\/\/(autorig\.online|image\.civitai\.(com|red))\//.test(url)) return 0;
    const known = clipFrames.get(url);
    if (typeof known === 'number') return known;
    if (known === undefined) {
      clipFrames.set(url, fetch('/api/ai/media-size?url=' + encodeURIComponent(url))
        .then(response => response.ok ? response.json() : null)
        .then(data => { const n = Number(data && data.frames_int) || 0; clipFrames.set(url, n || null); if (n) repaint(); })
        .catch(() => clipFrames.set(url, null)));
    }
    return 0;
  }

  function markResolution(host, media) {
    if (!host || !media) return null;
    let badge = host.querySelector(':scope > .nres');
    if (!badge) {
      badge = document.createElement('span');
      badge.className = 'nres';
      host.insertBefore(badge, host.firstChild);
    }
    const show = () => {
      const width = media.naturalWidth || media.videoWidth || 0;
      const height = media.naturalHeight || media.videoHeight || 0;
      // `complete`/`readyState` go back to false the moment a new source is
      // set, so a changed picture blanks the badge instead of showing the
      // size of the one it replaced.
      const ready = media.tagName === 'VIDEO' ? media.readyState >= 1 : media.complete;
      const size = ready && width && height && !media.hidden ? width + '×' + height : '';
      // A clip also says how many frames it has, under its size (owner,
      // 2026-09-29), counted by the server (ffprobe) and cached per address.
      const frames = size && media.tagName === 'VIDEO' ? videoFrames(media, () => media._resolutionShow && media._resolutionShow()) : 0;
      badge.style.whiteSpace = 'pre-line';
      badge.textContent = size + (frames ? '\n' + frames + ' frames' : '');
      // An input box holds the address field and the file button above its
      // preview, so the corner of the box is not the corner of the picture.
      // The badge is placed against the media itself, wherever that sits.
      badge.style.top = (media.offsetTop + 6) + 'px';
      badge.style.left = (media.offsetLeft + 6) + 'px';
    };
    // An input preview is re-marked every time its picture changes, so the
    // listeners are bound once and read whichever badge is current.
    media._resolutionShow = show;
    if (!media._resolutionBound) {
      media._resolutionBound = true;
      ['load', 'loadedmetadata', 'emptied', 'error'].forEach(name =>
        media.addEventListener(name, () => media._resolutionShow && media._resolutionShow()));
      // Compact mode hides the address field, which moves the picture up.
      if (typeof ResizeObserver === 'function') {
        const watcher = new ResizeObserver(() => media._resolutionShow && media._resolutionShow());
        watcher.observe(host);
        watcher.observe(media);
      }
    }
    show();
    return badge;
  }

  /** Every picture a multi-output node made, small, each opening full size. */
  function showOutputs(host, outputs) {
    const pictures = Object.keys(outputs || {}).filter(field =>
      /_url_string$/.test(field) && /^https?:[/][/]/.test(String(outputs[field])));
    if (!pictures.length) return;
    const grid = document.createElement('div');
    grid.className = 'nviews';
    grid.style.cssText = 'display:grid;grid-template-columns:repeat(4,1fr);gap:3px;margin-top:4px';
    pictures.forEach(field => {
      const url = String(outputs[field]);
      // outputsV7: a clip (Scene split's 24 fps reference) is a <video>, never a broken <img>.
      const clip = looksLikeVideo(url);
      const picture = document.createElement(clip ? 'video' : 'img');
      picture.src = clip ? url + '#t=0.1' : url;
      if (clip) { picture.muted = true; picture.preload = 'metadata'; picture.playsInline = true; picture.loop = true;
        picture.addEventListener('mouseenter', () => picture.play().catch(() => {}));
        picture.addEventListener('mouseleave', () => picture.pause()); }
      else picture.loading = 'lazy';
      picture.title = field.replace(/_url_string$/, '').replace(/_/g, ' ');
      if (!clip) picture.alt = picture.title;
      picture.style.cssText = 'width:100%;aspect-ratio:2/3;object-fit:contain;border-radius:4px;cursor:zoom-in;background:#111';
      picture.addEventListener('click', event => { event.stopPropagation(); openPreview(clip ? 'video' : 'image', url); });
      grid.appendChild(picture);
    });
    host.appendChild(grid);
  }

  /* ------------------------------------------------------------- 3D viewer */

  /**
   * A finished 3D model is shown in the node (owner, 2026-09-27): Google's
   * <model-viewer> (orbit, zoom, pan, auto-rotate, lit, soft ground shadow),
   * loaded from jsDelivr the first time a model is shown. The Preview picture
   * is the poster until the GLB arrives; model-viewer itself waits until the
   * element is on screen.
   */
  let modelViewerLoading = null;
  function ensureModelViewer() {
    if (window.customElements && customElements.get('model-viewer')) return Promise.resolve();
    if (!modelViewerLoading) {
      modelViewerLoading = new Promise((resolve, reject) => {
        const script = document.createElement('script');
        script.type = 'module';
        script.src = 'https://cdn.jsdelivr.net/npm/@google/model-viewer@3.5.0/dist/model-viewer.min.js';
        script.onload = () => resolve();
        script.onerror = () => { modelViewerLoading = null; reject(new Error('the 3D viewer did not load')); };
        document.head.appendChild(script);
      });
    }
    return modelViewerLoading;
  }

  function modelViewerElement(url, poster, big) {
    const viewer = document.createElement('model-viewer');
    viewer.setAttribute('src', url);
    if (poster) viewer.setAttribute('poster', poster);
    ['camera-controls', 'auto-rotate', 'ar'].forEach(name => viewer.setAttribute(name, ''));
    viewer.setAttribute('loading', 'lazy');
    viewer.setAttribute('reveal', 'auto');
    viewer.setAttribute('shadow-intensity', '1');
    viewer.setAttribute('shadow-softness', '0.8');
    viewer.setAttribute('exposure', '1');
    viewer.setAttribute('environment-image', 'neutral');
    viewer.setAttribute('auto-rotate-delay', '1500');
    viewer.setAttribute('interaction-prompt', 'none');
    viewer.style.cssText = 'width:100%;height:' + (big ? '72vh' : '220px') + ';background:radial-gradient(#23253d,#0b0c18);border-radius:8px;display:block';
    ['mousedown', 'pointerdown', 'wheel', 'touchstart', 'dblclick'].forEach(type =>
      viewer.addEventListener(type, event => event.stopPropagation(), {passive: type === 'touchstart'}));
    return viewer;
  }

  function isGlb(url) { return /\.(glb|gltf)(\?|#|$)/i.test(String(url || '')); }

  function openModelLightbox(url, poster) {
    const box = window.AILightbox.open({
      kind: 'model', url, kind_: 'model', status: 'done', thumb: poster,
      title: () => '3D model · ' + String(url).split('/').pop().split('?')[0],
      render: host => ensureModelViewer().then(() => {
        const viewer = modelViewerElement(url, poster, true);
        viewer.style.height = '100%';
        host.appendChild(viewer);
      }),
      actions: {extra: [{glyph: '＋', label: 'Add as Media in', key: 'M', run: () => {
        const rect = document.getElementById('canvas').getBoundingClientRect();
        const scale = Number(editor.zoom) || 1;
        const nodeId = addInputNode('media', (rect.width / 2 - editor.canvas_x) / scale, (rect.height / 2 - editor.canvas_y) / scale, url);
        if (nodeId) { toast('Added as a Media in node.'); box.close(); }
      }}]}
    });
  }

  function showModel(host, url, poster) {
    const box = document.createElement('div');
    box.className = 'nmodel';
    box.style.cssText = 'position:relative';
    if (!isGlb(url)) {
      box.innerHTML = (poster ? '<img alt="3D preview" style="width:100%;border-radius:8px">' : '') +
        '<div class="ntext">3D model: <a target="_blank" rel="noopener"></a></div>';
      if (poster) box.querySelector('img').src = poster;
      const link = box.querySelector('a'); link.href = url; link.textContent = url.split('/').pop();
      host.appendChild(box);
      return;
    }
    if (poster) {
      const img = document.createElement('img');
      img.src = poster; img.alt = '3D preview'; img.loading = 'lazy'; img.decoding = 'async';
      img.style.cssText = 'width:100%;height:220px;object-fit:contain;background:#0b0c18;border-radius:8px;display:block';
      box.appendChild(img);
    }
    const open = document.createElement('button');
    open.type = 'button';
    open.textContent = '⤢';
    open.title = 'Open the 3D viewer full size';
    open.style.cssText = 'position:absolute;right:6px;bottom:6px;z-index:2;border:0;border-radius:6px;background:rgba(10,12,30,.8);color:#fff;cursor:pointer;padding:2px 7px';
    ['mousedown', 'pointerdown'].forEach(type => open.addEventListener(type, event => event.stopPropagation()));
    open.addEventListener('click', event => { event.stopPropagation(); openModelLightbox(url, poster); });
    box.appendChild(open);
    host.appendChild(box);
    // The viewer replaces the poster once the node is on screen.
    const start = () => ensureModelViewer().then(() => {
      if (!box.isConnected) return;
      const viewer = modelViewerElement(url, poster, false);
      const still = box.querySelector('img');
      if (still) still.replaceWith(viewer); else box.insertBefore(viewer, open);
    }).catch(() => {});
    if (typeof IntersectionObserver === 'undefined') { start(); return; }
    const io = new IntersectionObserver(entries => {
      if (entries.some(entry => entry.isIntersecting)) { io.disconnect(); start(); }
    });
    io.observe(box);
  }

  function showResult(host, type, value, outputs) {
    // Search shows one gallery of its items (ai-node-lists paint), no main preview.
    const owner = host && host.closest && host.closest('.drawflow-node');
    if (owner && owner.classList.contains('svc-civitai_search')) { host.innerHTML = ''; return; }
    if (type === 'model3d') {
      host.innerHTML = '';
      showModel(host, String(value || ''), (outputs && outputs.preview_url_string) || '');
      return;
    }
    host.innerHTML = '';
    if (type === 'text') {
      const block = document.createElement('div');
      block.className = 'ntext';
      block.textContent = value;
      host.appendChild(block);
    } else if (type === 'avatar') {
      const block = document.createElement('div');
      block.className = 'ntext';
      block.textContent = value;
      host.appendChild(block);
      } else if (type === 'image' || type.startsWith('control_')) {
      const picture = document.createElement('img');
        picture.src = value;
        picture.classList.add('preview-expandable');
        picture.title = 'Click to enlarge';
        picture.addEventListener('click', event => { event.stopPropagation(); openPreview('image', value); });
      host.appendChild(picture);
      markResolution(host, picture);
    } else if (type === 'audio') {
      const player = document.createElement('audio');
      player.src = value;
      player.controls = true;
      player.preload = 'metadata';
      player.className = 'naudio';
      player.style.width = '100%';
      player.addEventListener('click', event => event.stopPropagation());
      player.addEventListener('mousedown', event => event.stopPropagation());
      host.appendChild(player);
      const extra = outputs || {};
      if (extra.video_url_string) {
        const clip = document.createElement('video');
        clip.src = String(extra.video_url_string);
        clip.controls = true;
        clip.playsInline = true;
        clip.preload = 'metadata';
        clip.style.cssText = 'width:100%;margin-top:4px;border-radius:4px;background:#111';
        clip.addEventListener('click', event => event.stopPropagation());
        clip.addEventListener('mousedown', event => event.stopPropagation());
        host.appendChild(clip);
      }
      if (extra.prompt_string) {
        const block = document.createElement('div');
        block.className = 'ntext';
        block.style.cssText = 'font-size:11px;opacity:.75;margin-top:4px';
        block.textContent = String(extra.prompt_string);
        host.appendChild(block);
      }
    } else if (type === 'video') {
      const clip = document.createElement('video');
      clip.src = value;
        clip.controls = false;
      clip.loop = true;
      clip.muted = true;
        clip.autoplay = true;
        clip.playsInline = true;
        clip.classList.add('preview-expandable');
        clip.title = 'Click to enlarge';
        clip.tabIndex = 0;
        clip.addEventListener('keydown', event => {
          if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); openPreview('video', value); }
        });
        clip.addEventListener('click', event => { event.preventDefault(); event.stopPropagation(); openPreview('video', value); });
        host.appendChild(clip);
        markResolution(host, clip);
        clip.play().catch(() => {});
    }
    if (outputs && typeof outputs === 'object' && type !== 'audio') showOutputs(host, outputs);
    const link = document.createElement('a');
    link.href = type === 'avatar' ? '/avatars' : value;
    link.target = '_blank';
    link.rel = 'noopener';
    link.className = 'nlink';
    // The preview itself opens full size; only an Avatar keeps a link, to
    // its profile page, which the preview cannot stand for.
    link.textContent = type === 'avatar' ? 'open profile' : '';
    if (link.textContent) host.appendChild(link);
  }

  /* --------------------------------------------- control-channel agreement */

  /**
   * Whether a checkpoint may be handed a control map of this channel.
   *
   * This is the server's rule, written out once so the page cannot be stricter
   * than the thing that actually runs the job. The backend accepts the wire
   * when the checkpoint names the channel itself *or* when its family is one
   * the extractor says it has been validated against; the page used to demand
   * the first alone, which is why Depth stopped attaching to every FLUX
   * checkpoint even though the render behind it would have worked.
   *
   * No checkpoint chosen means no opinion: the service's own deployed default
   * workflow decides, exactly as the validator does.
   */
  function controlChannelAccepted(channel, checkpoint, controlService) {
    if (!checkpoint) return true;
    const named = ((checkpoint.control_channels) || []).map(value => String(value));
    if (named.includes(String(channel))) return true;
    const families = (((controlService || {}).compatible_image_families) || [])
      .map(value => String(value).toLowerCase());
    return families.includes(String(checkpoint.family || '').toLowerCase());
  }

  /** The checkpoints this channel would have connected to, for the refusal. */
  function controlChannelModels(channel, controlService, checkpoints) {
    return (checkpoints || [])
      .filter(item => item && item.usable !== false &&
                      controlChannelAccepted(channel, item, controlService))
      .map(item => String(item.title || item.base || item.file || item.id || ''))
      .filter(Boolean);
  }

  function controlRefusalMessage(channel, names) {
    const title = String(channel || '').charAt(0).toUpperCase() + String(channel || '').slice(1);
    if (!names || !names.length) {
      return title + ' control needs a model validated for it. Choose one of the '
           + 'checkpoints the catalogue lists for this channel, or disconnect the control.';
    }
    return title + ' control needs a model validated for it: '
         + names.slice(0, 4).join(', ') + (names.length > 4 ? '…' : '.');
  }

  /**
   * Say no, and say what would have worked.
   *
   * The catalogue the picker reads is already cached by the time any node has
   * a checkpoint on it, so the second toast normally lands in the same frame;
   * the first one is there for the rare cold start.
   */
  /** One click on a refused control socket: pick a model with that ControlNet. */
  document.addEventListener('click', event => {
    const socket = event.target && event.target.closest && event.target.closest('.input[data-switch-to]');
    if (!socket || !window.AIEntities || !window.AIEntities.loadModels) return;
    const element = socket.closest('.drawflow-node');
    const slot = element && element.querySelector('[data-model-param="checkpoint"]');
    const channel = socket.dataset.switchTo;
    if (!slot || !slot._picker) return;
    event.stopPropagation();
    const id = element.id.replace(/^node-/, '');
    window.AIEntities.loadModels((meta(id) || {}).service || 'image').then(data => {
      const controlService = serviceById('control_' + channel);
      const target = ((data && data.checkpoints_array) || []).find(item => item && item.usable !== false &&
        ((item.control_channels || []).map(String).includes(channel)));
      if (!target) { toast('No model on the fleet has a native ' + channel + ' ControlNet.'); return; }
      const item = slot.querySelector('.mpick-item[data-model-file="' + CSS.escape(target.file) + '"]');
      if (item) item.click(); else slot._picker.value = target.file;
      delete socket.dataset.switchTo;
      socket.title = socket.dataset.typeTitle || '';
      toast('Model switched to ' + (target.title || target.file) + ': it has a native ' + channel + ' ControlNet.');
      void controlService;
    }).catch(() => {});
  }, true);

  function toastControlRefusal(channel, serviceId) {
    const controlService = serviceById('control_' + channel);
    toast(controlRefusalMessage(channel, null));
    if (!(window.AIEntities && window.AIEntities.loadModels)) return;
    window.AIEntities.loadModels(serviceId || 'image').then(data => {
      const names = controlChannelModels(channel, controlService,
                                         (data && data.checkpoints_array) || []);
      if (names.length) toast(controlRefusalMessage(channel, names));
    }).catch(() => {});
  }

  /** The first control channel actually wired into this node, if any. */
  function connectedControlChannel(id) {
    const node = editor.getNodeFromId(id);
    const item = meta(id);
    if (!node || !item) return '';
    const field = item.inFields.find((name, index) => name.startsWith('control_') &&
      ((node.inputs['input_' + (index + 1)] || {}).connections || []).length);
    return field ? field.slice(8) : '';
  }

  function modelAcceptsConnectedControls(id, entry) {
    const node = editor.getNodeFromId(id);
    const item = meta(id);
    if (!node || !item) return true;
    return item.inFields.every((field, index) => {
      const connected = ((node.inputs['input_' + (index + 1)] || {}).connections || []).length;
      if (!field.startsWith('control_') || !connected) return true;
      // The input field and the extractor service share a name: `control_depth`
      // is both the socket and the service whose families are consulted.
      return controlChannelAccepted(field.slice(8), entry, serviceById(field));
    });
  }

  function openPreview(type, url) {
    // The node that shows this file: its main output, an X9 cell or a shot.
    let owner = null;
    let used = null;
    runState.forEach((record, id) => {
      if (owner || !record) return;
      if (record.value === url) { owner = id; used = record.params_used; return; }
      const part = (Array.isArray(record.x9) ? record.x9 : []).concat(Array.isArray(record.items) ? record.items : [])
        .find(entry => entry && entry.value === url);
      if (part) { owner = id; used = part.params_used || record.params_used; }
    });
    const postable = CIV_MEDIA.test(String(url || '')) && OUR_MEDIA.test(String(url || ''));
    window.AILightbox.open({kind: 'preview', url, status: 'done', kind_: type,
      info: owner ? nodeInfo(owner, used) : null,
      actions: owner ? {usePrompt: (i, prompt) => usePromptIn(owner, prompt), openNode: () => openNode(owner),
                        post: () => openCivitaiDialog(owner, url), postLater: () => openCivitaiDialog(owner, url, true),
                        postHidden: () => !postable}
        : {post: () => openCivitaiDialog(null, url), postLater: () => openCivitaiDialog(null, url, true),
           postHidden: () => !postable},
      title: () => owner ? nodeInfo(owner).node + ' · result' : String(url).split('/').pop().split('?')[0].slice(0, 80)});
  }

  /**
   * How large a socket should be drawn, as a fraction of its unzoomed size.
   *
   * A socket is a target for the mouse rather than part of the picture, so its
   * size on screen should not follow the camera. Pulling back, it grows — as
   * the square root, which is what the display modes did before this became
   * one function — or a dot on a distant node is unclickable. Closing in, it
   * shrinks toward a constant size on screen, because at full size it covers
   * the node's own text. Both ends are clamped and the halves meet at 1. The
   * result is rounded, because a wheel that moves the zoom by a hair must not
   * force every connection in the graph to be recomputed.
   */
  const SOCKET_SCALE_MIN = 0.55;
  const SOCKET_SCALE_MAX = 1.8;

  function socketScaleForZoom(zoom) {
    const value = Number(zoom);
    if (!Number.isFinite(value) || value <= 0) return 1;
    const wanted = value < 1 ? 1 / Math.sqrt(value) : 1 / value;
    const clamped = Math.min(SOCKET_SCALE_MAX, Math.max(SOCKET_SCALE_MIN, wanted));
    return Math.round(clamped * 100) / 100;
  }

  let socketScaleApplied = null;

  /**
   * Resize the sockets and tell Drawflow where the wires now end.
   *
   * The size is a layout size, not a transform, so `offsetWidth` moves with it
   * and the wire ends exactly on the dot at every zoom — but Drawflow only
   * recomputes a connection when its node moves, and this moves the sockets
   * without moving anything else, so the graph is asked to catch up.
   */
  function applySocketScale(zoom) {
    const scale = socketScaleForZoom(zoom);
    if (scale === socketScaleApplied) return scale;
    socketScaleApplied = scale;
    // On the canvas, not the document: that is where this has always been set
    // from, and a value on the document root would lose to it.
    const canvas = document.getElementById('canvas');
    if (canvas) canvas.style.setProperty('--socket-zoom-scale', String(scale));
    if (editor) {
      document.querySelectorAll('#canvas .drawflow-node').forEach(node => {
        try { editor.updateConnectionNodes(node.id); } catch (_) {}
      });
    }
    return scale;
  }

  function installWheelZoom() {
    const canvas = document.getElementById('canvas');
    editor.zoom_min = 0.15;
    editor.zoom_max = 2.5;
    applySocketScale(editor.zoom);
    canvas.addEventListener('wheel', event => {
      if (event.target.closest('input, textarea, select, .mpick-panel, .ntext, .aislider')) return;
      event.preventDefault();
      event.stopImmediatePropagation();
      const bounds = canvas.getBoundingClientRect();
      const x = event.clientX - bounds.left;
      const y = event.clientY - bounds.top;
      const oldZoom = editor.zoom;
      const nextZoom = Math.max(editor.zoom_min, Math.min(editor.zoom_max, oldZoom * Math.exp(-event.deltaY * 0.0015)));
      editor.canvas_x = x - (x - editor.canvas_x) * nextZoom / oldZoom;
      editor.canvas_y = y - (y - editor.canvas_y) * nextZoom / oldZoom;
      editor.zoom = nextZoom;
      editor.zoom_last_value = nextZoom;
      editor.precanvas.style.transform = `translate(${editor.canvas_x}px, ${editor.canvas_y}px) scale(${nextZoom})`;
      applySocketScale(nextZoom);
      editor.dispatch('zoom', nextZoom);
    }, { passive: false, capture: true });
  }

  function graphFromCanvas() {
    const data = editor.export().drawflow.Home.data;
    const nodes = [];
    const links = [];
    Object.keys(data).forEach(id => {
      const raw = data[id];
      const node = meta(id);
      if (!node) return;
      if (node.kind === KIND_INPUT) {
        const field = nodeElement(id) && nodeElement(id).querySelector('[data-value]');
        nodes.push({
          id: String(id), kind: KIND_INPUT, entity_type: node.entityType,
          // A pasted data URL would bloat a shared link, so only an address is
          // carried; a file chosen by hand is deliberately not saved.
          value: field && !String(field.value).startsWith('data:') ? field.value : '',
          x: raw.pos_x, y: raw.pos_y,
          params: node.disabled
            ? Object.assign({_display_mode: node.displayMode || 'medium', _disabled: true}, node.nodeSize ? {_node_size: node.nodeSize} : {})
            : Object.assign({_display_mode: node.displayMode || 'medium'}, node.nodeSize ? {_node_size: node.nodeSize} : {})
        });
      } else {
        nodes.push({
          id: String(id), kind: KIND_SERVICE, service: node.service,
          x: raw.pos_x, y: raw.pos_y, params: readParams(id)
        });
      }
      Object.keys(raw.inputs || {}).forEach(inputClass => {
        (raw.inputs[inputClass].connections || []).forEach(connection => {
          const fromMeta = meta(connection.node);
          if (!fromMeta) return;
          links.push({
            from: String(connection.node),
            output: fromMeta.outFields[portIndex(connection.input)] || 'value',
            to: String(id),
            input: node.inFields[portIndex(inputClass)]
          });
        });
      });
    });
    const results = {};
    runState.forEach((value, key) => { results[key] = value; });
    if (unplacedNodes.length) {
      // Written back untouched; wires to drawn nodes follow those nodes' ids.
      const live = new Set(nodes.map(item => item.id));
      const keptIds = new Map();
      unplacedNodes.forEach(item => {
        let keptId = String(item.id);
        while (live.has(keptId)) keptId = 'kept_' + keptId;
        live.add(keptId);
        keptIds.set(String(item.id), keptId);
        nodes.push(Object.assign({}, item, {id: keptId}));
        if (unplacedResults[item.id]) results[keptId] = unplacedResults[item.id];
      });
      const endpoint = original => {
        if (keptIds.has(String(original))) return keptIds.get(String(original));
        const drawn = loadMapping.get(original);
        return drawn != null && meta(drawn) ? String(drawn) : null;
      };
      unplacedLinks.forEach(link => {
        const from = endpoint(link.from);
        const to = endpoint(link.to);
        if (from && to) links.push(Object.assign({}, link, {from, to}));
      });
    }
    return { name: document.getElementById('graph-name').value.trim() || 'Untitled',
             instance_id: graphInstanceId, comparison_anchor_id: comparisonAnchorId,
             render_quality: renderQuality,
             isolation: isolation ? {target: String(isolation.target), prior: Object.assign({}, isolation.prior)} : null,
             nodes, links, results };
  }

  /** Nodes in an order where everything a node needs has already run. */
  function executionOrder(graph) {
    const links = graph.links.concat(window.AINodeLists ? window.AINodeLists.gateLinks(graph) : []);
    const incoming = new Map(graph.nodes.map(node => [node.id, 0]));
    links.forEach(link => incoming.set(link.to, (incoming.get(link.to) || 0) + 1));
    const ready = graph.nodes.filter(node => !incoming.get(node.id)).map(node => node.id);
    const order = [];
    while (ready.length) {
      const id = ready.shift();
      order.push(id);
      links.filter(link => link.from === id).forEach(link => {
        incoming.set(link.to, incoming.get(link.to) - 1);
        if (incoming.get(link.to) === 0) ready.push(link.to);
      });
    }
    return order;
  }

  /** Cancel is only offered while there is something to cancel. */
  function setRunning(running) {
    const cancel = document.getElementById('cancel');
    const carry = document.getElementById('continue');
    const run = document.getElementById('run');
    if (cancel) cancel.hidden = !running;
    if (carry) carry.hidden = running;
    if (run) {
      run.disabled = false;
      run.textContent = running ? 'Add to queue' : 'Render';
    }
  }

  function refreshRunningControls() {
    setRunning(runRequests.size > 0 || activeExecutions.size > 0 || restoredExecutions.size > 0);
  }

  /** A farm error in words; the raw text goes behind a details toggle. */
  function humanizeFailure(state) {
    // Once rewritten, the state holds a <details>; never touch it again (the
    // observer sees our own edit, and the raw text still matches below).
    if (!state || state._humanizing || state.querySelector('details.nerr')) return;
    const text = state.textContent || '';
    let human = '', raw = '';
    const marker = text.indexOf(' | details: ');
    if (marker > 0) { human = text.slice(0, marker); raw = text.slice(marker + 12); }
    else if (/comfy error: \{/.test(text)) {
      raw = text;
      const type = (/"exception_type": "([^"]+)"/.exec(text) || [])[1] || '';
      const node = (/"node_type": "([^"]+)"/.exec(text) || [])[1] || '';
      human = /OutOfMemory|out of memory/i.test(text)
        ? 'Out of GPU memory — lower the size or the frame count'
        : 'The render failed' + (node ? ' in ' + node : '') + (type ? ' (' + type + ')' : '');
    } else return;
    state._humanizing = true;
    state.textContent = human + ' ';
    const box = document.createElement('details');
    box.className = 'nerr';
    box.style.cssText = 'display:inline;font-size:11px;opacity:.8';
    const summary = document.createElement('summary');
    summary.textContent = 'details';
    summary.style.cursor = 'pointer';
    const pre = document.createElement('pre');
    pre.textContent = raw;
    pre.style.cssText = 'white-space:pre-wrap;max-height:160px;overflow:auto;user-select:text';
    ['mousedown', 'pointerdown'].forEach(type => box.addEventListener(type, event => event.stopPropagation()));
    box.append(summary, pre);
    state.appendChild(box);
    state._humanizing = false;
  }
  if (typeof MutationObserver !== 'undefined') {
    new MutationObserver(records => records.forEach(record => {
      const target = record.target.nodeType === 1 ? record.target : record.target.parentElement;
      const state = target && target.closest && target.closest('.nstate');
      if (state && state.classList.contains('failed')) humanizeFailure(state);
    })).observe(document.documentElement, {subtree: true, childList: true, characterData: true, attributes: true, attributeFilter: ['class']});
  }

  function markState(id, message, className) {
    const element = nodeElement(id);
    if (!element) return;
    const state = element.querySelector('.nstate');
    state.textContent = message;
    state.className = className;
  }

  /**
   * Save the canvas as one document.
   *
   * A graph that already has a link is updated under it (PUT), so editing and
   * rendering never add library entries; the link in the address bar stays
   * the same. Only the first save creates a document, and it gets a fresh
   * instance id so two people starting from the same template do not share
   * one. The server refuses an unknown id (404) — then this is a new
   * document after all. Only "Duplicate graph" makes a copy.
   */
  async function persistGraph() {
    const graph = toStoredIds(graphFromCanvas());
    if (safeSavedResults) graph.results = Object.assign({}, safeSavedResults, graph.results || {});
    if (graphId) {
      if (graphStale) {
        return { response: {ok: false, status: 409}, data: {detail: {error_string: 'graph_stale',
          message_string: 'This graph was changed elsewhere; reload the page before saving.'}}, created: false };
      }
      const headers = { 'Content-Type': 'application/json' };
      if (graphRevision != null) headers['X-Graph-Revision'] = String(graphRevision);
      const response = await fetch('/api/ai/graphs/' + encodeURIComponent(graphId), {
        method: 'PUT', headers, body: JSON.stringify(graph)
      });
      const data = await response.json().catch(() => ({}));
      if (response.status === 409 && (data.detail || {}).error_string === 'graph_stale') {
        // Never fork. Since 2026-09-29 the tab does not stay stale either:
        // live sync pulls the newer graph, merges this tab's edits into it
        // and saves (ai-autoreload.js); callers that need it wait for that.
        graphStale = true;
        const run = document.getElementById('run');
        if (run) { run.title = 'Syncing: this graph was changed elsewhere'; }
        if (window.AIAutoReload && window.AIAutoReload.sync) setTimeout(() => window.AIAutoReload.sync('conflict'), 0);
        return { response, data, created: false };
      }
      if (response.status !== 404) {
        // Only a graph that no longer exists anywhere (404) becomes a new
        // document below; every other refusal (409 stale/template, 428
        // older editor, 400, 5xx) is reported, never turned into a copy.
        if (response.ok && data.revision_int != null) graphRevision = data.revision_int;
        return { response, data, created: false };
      }
    }
    if (!graphInstanceId) {
      graphInstanceId = (window.crypto && crypto.randomUUID)
        ? crypto.randomUUID()
        : 'g' + Date.now().toString(36) + Math.random().toString(36).slice(2, 10);
      graph.instance_id = graphInstanceId;
    }
    const response = await fetch('/api/ai/graphs', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(graph)
    });
    const data = await response.json().catch(() => ({}));
    if (response.ok && data.revision_int != null) graphRevision = data.revision_int;
    return { response, data, created: true };
  }

  /** The quality rides in the address too (?q=), so a shared link opens in it. */
  function syncQualityUrl() {
    try {
      const url = new URL(location.href);
      if (renderQuality === 'normal') url.searchParams.delete('q');
      else url.searchParams.set('q', renderQuality);
      history.replaceState(null, '', url.pathname + url.search);
    } catch (error) { /* an address that cannot be parsed keeps what it had */ }
  }

  function setRenderQuality(mode) {
    const quality = window.AIRenderQuality ? window.AIRenderQuality.normalize(mode) : 'normal';
    renderQuality = quality;
    if (renderQualityToolbar) renderQualityToolbar.paint();
    if (renderQualityBadges) renderQualityBadges.refresh();
    if (nodeGroups && nodeGroups.refreshSizes) nodeGroups.refreshSizes();
    syncQualityUrl();
    return quality;
  }

  function adoptSavedId(data) {
    graphId = data.graph_id_string;
    history.replaceState(null, '', data.deep_link_string);
    syncQualityUrl();
    document.dispatchEvent(new CustomEvent('ai-graph-saved', {detail:{graphId}}));
  }

  /** A run needs a link to publish its progress to, so one is made up front. */
  async function ensureSaved() {
    try {
      const { response, data } = await persistGraph();
      if (response.ok) { adoptSavedId(data); return {ok: true}; }
      const detail = (data && data.detail) || {};
      // FastAPI answers a validation failure (422) with a list of errors.
      const first = Array.isArray(detail) && detail[0] ? detail[0] : null;
      const reason = first ? ('HTTP 422 ' + [].concat(first.loc || []).join('.') + ': ' + (first.msg || '')).slice(0, 200)
        : (detail.message_string || ('HTTP ' + response.status));
      return {ok: false, stale: detail.error_string === 'graph_stale' || response.status === 428, reason};
    } catch (error) {
      return {ok: false, stale: false, reason: String(error && error.message || error)};
    }
  }

  /**
   * Job supersession (owner, 2026-09-27): a node rendered again with other
   * settings while its previous job still waits in the farm queue — that job
   * is stood down (the slot goes back) and the new one takes its place. A job
   * already on a card finishes; its result is discarded as stale because the
   * node's signature moved on.
   */
  let supersededCount = 0;
  let supersedeToastTimer = null;
  const SUPERSEDE_REASON = 'replaced by newer settings';
  function supersedeTasks(taskIds, reason) {
    const ids = [...new Set((taskIds || []).filter(Boolean).map(String))];
    if (!ids.length) return;
    fetch('/api/ai/cancel', {method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({task_ids: ids, reason: reason || SUPERSEDE_REASON})})
      .then(response => response.ok ? response.json() : null)
      .then(data => {
        if (!data) return;
        supersededCount += Number(data.cancelled_int) || 0;
        clearTimeout(supersedeToastTimer);
        supersedeToastTimer = setTimeout(() => {
          if (supersededCount) toast('Replaced ' + supersededCount + ' queued job' + (supersededCount === 1 ? '' : 's') + ' with the new settings.');
          supersededCount = 0;
        }, 1500);
      }).catch(() => {});
  }

  /**
   * Farm task ids still open for these canvas nodes: single runs, runs
   * resumed after a reload and list shots (2026-09-29, for dropping the jobs
   * that depend on a changed node).
   */
  function inflightTasks(canvasIds) {
    const want = new Set((canvasIds || []).map(String));
    const ids = [];
    activeExecutions.forEach(execution => { if (want.has(execution.id) && execution.taskId) ids.push(execution.taskId); });
    want.forEach(id => {
      const record = runState.get(id);
      if (record && record.status === 'running' && record.task_id) ids.push(record.task_id);
    });
    if (window.AINodeLists && window.AINodeLists.inflightItemTasks) ids.push(...window.AINodeLists.inflightItemTasks([...want]));
    return [...new Set(ids)];
  }

  function canvasIdForStored(stored) {
    let hit = null;
    nodeMeta.forEach((item, key) => { if (hit == null && item && (item.storedId === String(stored) || String(key) === String(stored))) hit = String(key); });
    return hit;
  }

  function supersedeNode(idString, signature) {
    const stale = [];
    activeExecutions.forEach(execution => {
      if (execution.id === idString && execution.signature !== signature && execution.taskId) stale.push(execution.taskId);
    });
    const restored = restoredExecutions.get(idString);
    const record = runState.get(idString);
    if (restored && record && record.task_id && record.status === 'running') stale.push(record.task_id);
    supersedeTasks(stale);
  }

  function startIncrementalService(id, node, resolved, params, signature, epoch, keepDone, graphSnapshot) {
    const idString = String(id);
    const key = executionKey(epoch, idString, signature);
    supersedeNode(idString, signature);
    desiredSignatures.set(idString, signature);

    const restored = restoredExecutions.get(idString);
    if (restored && !restored.invalidated && restored.epoch === epoch) {
      // A task carried over from before the page opened may be gone (cancelled
      // on the farm, purged). Then this Render submits it afresh instead of
      // leaving everything downstream waiting (owner, 2026-09-27).
      return restored.promise.catch(error => {
        restored.invalidated = true;
        if (restoredExecutions.get(idString) === restored) restoredExecutions.delete(idString);
        toast('A render from before was gone (' + String(error.message || error).slice(0, 60) + ') — submitting it again.');
        return startIncrementalService(id, node, resolved, params, signature, epoch, keepDone, graphSnapshot);
      });
    }

    const active = activeExecutions.get(key);
    if (active) {
      nodeRunVersions.set(idString, active.version);
      return active.promise;
    }

    const priorRecord = runState.get(idString);
    if (priorRecord && priorRecord.status === 'failed') continuableResults.delete(idString);
    const continued = keepDone && continuableResults.get(idString);
    if (continued) {
      const element = nodeElement(idString);
      if (element && epoch === canvasEpoch) {
        const state = element.querySelector('.nstate');
        state.textContent = 'continued';
        state.className = 'nstate done';
        showResult(element.querySelector('.nout'), continued.type, continued.value, continued.outputs);
        if (continued.items && window.AINodeLists) window.AINodeLists.paint(idString);
      }
      return Promise.resolve(Object.assign({type:continued.type, value:continued.value, outputs:continued.outputs || null},
        continued.items ? {items: continued.items} : {}));
    }

    const requestBody = bodyFor(node.service, resolved, params);
    const completed = (completedExecutions.get(idString) || new Map()).get(signature);
    if (completed && reusableCompleted(node.service, requestBody)) {
      const element = nodeElement(idString);
      if (element && epoch === canvasEpoch) {
        const state = element.querySelector('.nstate');
        state.textContent = 'cached';
        state.className = 'nstate done';
        showResult(element.querySelector('.nout'), completed.type, completed.value, completed.outputs);
        if (completed.items && window.AINodeLists) requestAnimationFrame(() => window.AINodeLists.paint(idString));
        recordResult(idString, {status:'done', type:completed.type, value:completed.value,
          input_reference_url:completed.input_reference_url || (nodeCompare?.resolveReference(idString, graphSnapshot) || resolved.image || ''),
          task_id:completed.task_id || '', outputs:completed.outputs || undefined,
          items:completed.items || undefined}); // listsV4: a cached Scene split keeps its shots
      }
      return Promise.resolve(Object.assign({type: completed.type, value: completed.value, outputs: completed.outputs || null},
        completed.items ? {items: completed.items} : {}));
    }

    const version = (nodeRunVersions.get(idString) || 0) + 1;
    nodeRunVersions.set(idString, version);
    continuableResults.delete(idString);
    const execution = {id:idString, signature, epoch, version, taskId:'', seed: Number(params && params.seed) || 0,
      inputReference:nodeCompare?.resolveReference(idString, graphSnapshot) || resolved.image || ''};
    const promise = runServiceNode(idString, resolved, params, execution)
      .then(result => {
        if (epoch === canvasEpoch && reusableCompleted(node.service, requestBody)) {
          const bucket = completedExecutions.get(idString) || new Map();
          bucket.set(signature, {...result, task_id:execution.taskId || '', input_reference_url:execution.inputReference || ''});
          // Keep a few useful variants without allowing a long editing session
          // to grow memory forever.
          while (bucket.size > 8) bucket.delete(bucket.keys().next().value);
          completedExecutions.set(idString, bucket);
        }
        return result;
      })
      .finally(() => {
        activeExecutions.delete(key);
        refreshRunningControls();
      });
    execution.promise = promise;
    activeExecutions.set(key, execution);
    refreshRunningControls();
    return promise;
  }

  /** Add the current graph snapshot to the live queue. */
  let autoSkip = new Set();
  async function runGraph(keepDone) {
    // A Render a person asked for (not auto) lifts a stop and gives
    // auto-complete a fresh set of tries (2026-09-29).
    if (keepDone !== 'auto') { try { window.dispatchEvent(new CustomEvent('ai:render-pressed')); } catch (_) { /* old browser */ } }
    // Say up front when most of the graph will not run: an isolated branch or
    // bypassed nodes look like "Render did nothing" otherwise (2026-09-27).
    if (isolation) {
      const item = meta(isolation.target) || {};
      toast('Isolated on ' + (item.label || (serviceById(item.service) || {}).title || 'a node') +
        ': only its branch renders. Press I (or the banner) to run the whole graph.');
    }
    await prepareGraphSnapshot();
    const graph = graphFromCanvas();
    const epoch = canvasEpoch;
    const order = executionOrder(graph);
    if (order.length !== graph.nodes.length) {
      toast('The wiring loops back on itself, so there is no order to run it in.');
      return;
    }
    const inputValues = new Map();
    graph.nodes.filter(node => node.kind === KIND_INPUT).forEach(node => {
      const field = nodeElement(node.id)?.querySelector('[data-value]');
      inputValues.set(node.id, field ? field.value.trim() : '');
    });
    const token = {cancelled:false, id:++nextRunRequestId};
    // Autosave first (owner, 2026-09-28): the farm judges every job against
    // the STORED graph, so what renders must be what is saved. A tab whose
    // copy is stale does not render: it would queue jobs for a graph nobody
    // can see, and its save would fork a copy. Reload instead.
    const saved = await ensureSaved();
    if (!saved.ok) {
      if (saved.stale) {
        // Live sync (2026-09-29): pull the newer graph, merge this tab's
        // edits, save, then start this run again on the synced canvas (the
        // snapshot taken above belongs to the canvas that was just redrawn).
        const sync = window.AIAutoReload && window.AIAutoReload.sync;
        if (sync && !runGraph.retried) {
          toast('This graph was changed elsewhere — syncing, then rendering…');
          if (await sync('conflict', {force: true})) {
            runGraph.retried = true;
            try { return await runGraph(keepDone); } finally { runGraph.retried = false; }
          }
        }
        toast('This graph was changed elsewhere and could not be synced — reload the page.');
        return;
      }
      // Any other refusal (validation, store error, network) is a warning:
      // the canvas still renders; only a true stale-revision conflict stops it.
      toast('Rendering without saving — the graph could not be saved: ' + (saved.reason || 'save failed'));
    }
    runSession = TAB_SESSION + ':' + token.id;
    graph.nodes.filter(node => node.kind === KIND_SERVICE).forEach(node => {
      latestPlannedRequests.set(String(node.id), token.id);
    });
    runRequests.add(token);
    refreshRunningControls();
    // Nodes whose inputs are all ready run together: the two clips and the 3D
    // model come off the same picture and there is no reason to queue them.
    const byId = new Map(graph.nodes.map(node => [node.id, node]));
    try {
      const pending = new Map();
      const pendingOpen = new Set();
      for (const id of order) {
        const node = byId.get(id);
        const feeds = graph.links.filter(link => link.to === id);
        const start = (async () => {
          // A bypassed node is treated as absent: it never starts, and every
          // step that reads its output is reported as skipped rather than run.
          if ((node.params || {})._disabled) {
            if (epoch === canvasEpoch && meta(id)) markState(id, 'bypassed — not run', 'nstate');
            return {ok:false, bypassed:true};
          }
          // Auto-render leaves a failed node alone until it is changed.
          // Only a service node is ever left out of an auto run; an input
          // always answers, or the node that reads it cannot run.
          if (keepDone === 'auto' && autoSkip.has(String(id)) && node.kind === KIND_SERVICE) {
            // A skipped node that already has a result hands it on, so only
            // the changed nodes and what depends on them actually render.
            const prior = runState.get(String(id));
            if (prior && prior.status === 'done' && prior.value) {
              return {ok:true, result:Object.assign({type:prior.type, value:prior.value, outputs:prior.outputs || null},
                                                    prior.items ? {items:prior.items} : {})};
            }
            return {ok:false, skipped:true};
          }
          // Until its inputs arrive a node says what it is waiting for; the old
          // "changed — render to update" read as "left out of this run".
          if (node.kind === KIND_SERVICE && epoch === canvasEpoch && meta(id)) {
            const waitingOn = [...new Set(feeds.filter(link => pendingOpen.has(link.from)).map(link => {
              const from = byId.get(link.from) || {};
              return ((from.params || {})._label || (serviceById(from.service) || {}).title || from.service || link.from).slice(0, 40);
            }))];
            if (waitingOn.length) markState(id, 'in this run · waiting for ' + waitingOn.join(', '), 'nstate running');
          }
          const upstreamRecords = await Promise.all(feeds.map(link => pending.get(link.from)));
          const superseded = node.kind === KIND_SERVICE &&
            latestPlannedRequests.get(String(id)) !== token.id;
          if (superseded || epoch !== canvasEpoch || !meta(id)) {
            return {ok:false, superseded:true};
          }
          if (token.cancelled) {
            markState(id, 'cancelled before it started', 'nstate');
            return {ok:false, cancelled:true};
          }
          if (upstreamRecords.some(record => !record || !record.ok)) {
            const bypassed = upstreamRecords.some(record => record && record.bypassed);
            const missing = feeds.map((link, index) => {
              const record = upstreamRecords[index];
              if (record && record.ok) return '';
              const from = byId.get(link.from) || {};
              const name = ((from.params || {})._label) || from.service || from.entity_type || ('node ' + link.from);
              const why = !record ? 'not in the run'
                : record.bypassed ? 'bypassed'
                : record.cancelled ? 'cancelled'
                : record.superseded ? 'superseded by a newer run'
                : (record.error || 'failed');
              return link.input + ' ← ' + name + ': ' + String(why).slice(0, 120);
            }).filter(Boolean);
            const detail = missing.join('; ');
            if (epoch === canvasEpoch && meta(id)) {
              markState(id, (bypassed ? 'skipped — needs a bypassed node: ' : 'skipped — input did not arrive: ') + detail,
                bypassed ? 'nstate' : 'nstate failed');
            }
            return {ok:false, bypassed:bypassed, error:'upstream ' + detail};
          }
          if (node.kind === KIND_INPUT) {
            const value = inputValues.get(id) || '';
            if (!value) {
              // A file pasted or chosen by hand is not saved with the graph
              // (only an address is), so after a reload the box is empty.
              const why = node.entity_type === 'media'
                ? 'no picture or clip — paste a link or choose the file again (a pasted file is not saved with the graph)'
                : 'empty input';
              if (epoch === canvasEpoch && meta(id)) markState(id, why, 'nstate failed');
              return {ok:false, error:why};
            }
            if (node.entity_type === 'media' && !/^(https?:\/\/|data:(image|video)\/|blob:)/.test(value)) {
              if (epoch === canvasEpoch && meta(id)) markState(id, 'not a link or file — paste an image/video link', 'nstate failed');
              return {ok:false, error:'Media in holds no picture or clip link (' + value.slice(0, 30) + '…)'};
            }
            const type = node.entity_type === 'media'
              ? (looksLikeVideo(value) ? 'video' : 'image') : node.entity_type;
            return {ok:true, result:{type, value, media:node.entity_type === 'media'}};
          }
          if (window.AINodeLists) {
            const listed = await window.AINodeLists.maybeRun({id, node, feeds, upstreamRecords, pending, epoch, keepDone, graph});
            if (listed) {
              if (listed.ok) {
                if (!graph.results) graph.results = {};
                graph.results[id] = {status:'done', type:listed.result.type, value:listed.result.value};
              } else if (epoch === canvasEpoch && meta(id)) {
                markState(id, listed.error, 'nstate failed');
              }
              return listed;
            }
          }
          const resolved = {};
          const fan = {};
          for (let index = 0; index < feeds.length; index += 1) {
            const link = feeds[index];
            const upstream = upstreamRecords[index]?.result;
            if (!upstream) continue;
            if (Array.isArray(upstream.x9) && (!link.output || /url_string$|^value$/.test(link.output))) fan[link.input] = upstream.x9;
            let value = outputValue(upstream, link.output);
            if (typeof value === 'string' && isModelLink(value) && !upstream.media) {
              const entry = serviceById(node.service) || {};
              const socket = (entry.inputs || []).find(item => item.field === link.input) || {};
              if (socket.type !== 'model3d' && !(socket.also_accepts || []).includes('model3d')) {
                try { value = await renderedModelView(value); }
                catch (error) {
                  markState(id, '3D view: ' + error.message, 'nstate failed');
                  return {ok:false, error:error.message};
                }
              }
            }
            // Search · Civitai items are media like Media in: a picture socket
            // gets a clip's first frame (owner, 2026-09-28: Depth got an .mp4).
            if (upstream.media || (meta(link.from) || {}).service === 'civitai_search') {
              try {
                value = await adaptMediaValue(value, node.service, link.input);
              } catch (error) {
                markState(id, 'media input: ' + error.message, 'nstate failed');
                return {ok:false, error:error.message};
              }
            }
            resolved[link.input] = value;
          }
          const params = {...(node.params || {})};
          fixRandomSeed(node, params);
          await followInputSizeAtRun(node, resolved, params);
          await followInputFramesAtRun(node, resolved, params);
          if (params._x9 && X9_SERVICES.has(node.service)) {
            try {
              const result = await runX9(id, node, resolved, fan, params, epoch, keepDone);
              if (!graph.results) graph.results = {};
              graph.results[id] = {status:'done', type:result.type, value:result.value};
              return {ok:true, result};
            } catch (error) {
              return {ok:false, error:String(error.message || error)};
            }
          }
          const requestBody = bodyFor(node.service, resolved, params);
          const signature = stableJson({service:node.service, body:requestBody});
          try {
            const result = await startIncrementalService(
              id, node, resolved, params, signature, epoch, keepDone, graph);
            if (!graph.results) graph.results = {};
            graph.results[id] = {status:'done', type:result.type, value:result.value};
            return {ok:true, result};
          } catch (error) {
            return {ok:false, error:String(error.message || error)};
          }
        })();
        pending.set(id, start);
        pendingOpen.add(id);
        start.finally(() => pendingOpen.delete(id));
      }
      const settled = await Promise.all(pending.values());
      // Lists stream item by item; the run is over when every item is.
      await Promise.all(settled.map(record => record && record.whenDone).filter(Boolean));
      const serviceIds = order.filter(id => byId.get(id)?.kind === KIND_SERVICE);
      const produced = serviceIds.filter(id => settled[order.indexOf(id)]?.ok).length;
      const skipped = serviceIds.filter(id => settled[order.indexOf(id)]?.bypassed).length;
      const failed = serviceIds.length - produced - skipped;
      if (!settled.some(record => record?.superseded)) {
        const asked = serviceIds.length - skipped;
        const aside = skipped ? `; ${skipped} skipped as bypassed` : '';
        toast(!asked
          ? `Nothing to run — ${skipped} step${skipped === 1 ? ' is' : 's are'} bypassed.`
          : failed
            ? `${produced} of ${asked} steps finished; ${failed} did not${aside}.`
            : `All ${asked} steps finished${aside}.`);
      }
    } finally {
      runRequests.delete(token);
      refreshRunningControls();
    }
  }

  /**
   * Stop the composition without touching what the farm has already begun.
   *
   * Steps not yet submitted are dropped, and anything already queued on the
   * farm but not yet picked up is asked to stand down. A job that has started
   * rendering is deliberately left alone.
   */
  async function cancelRun() {
    // A person's stop: auto-complete leaves the graph alone until the next edit or Render.
    try { window.dispatchEvent(new CustomEvent('ai:stopped')); } catch (_) { /* old browser */ }
    runRequests.forEach(token => { token.cancelled = true; });
    toast('Cancelling — anything already rendering will finish.');
    const ids = [...activeExecutions.values()].map(execution => execution.taskId).filter(Boolean);
    runState.forEach(record => {
      if (record.status === 'running' && record.task_id) ids.push(record.task_id);
    });
    const uniqueIds = [...new Set(ids)];
    if (!uniqueIds.length) return;
    try {
      const response = await fetch('/api/ai/cancel', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ task_ids: uniqueIds })
      });
      const data = await response.json();
      if (response.ok) {
        toast(data.cancelled_int
          ? `${data.cancelled_int} queued job(s) stood down; ${data.running_int} already rendering and left to finish.`
          : `Nothing was still queued; ${data.running_int} already rendering and left to finish.`);
      }
    } catch (error) { /* the local stop already happened */ }
  }

  /** Administrator: wipe the whole farm queue after an explicit, typed confirmation. */
  async function resetFarm() {
    let preview;
    try {
      const response = await fetch('/api/ai/farm/reset?dry_run=1', {method: 'POST'});
      preview = await response.json();
      if (!response.ok) throw new Error(preview.detail || 'not allowed');
    } catch (error) { toast('Farm reset is not available: ' + error.message); return; }
    const list = object => Object.entries(object || {}).map(([k, v]) => '  ' + k + ': ' + v).join('\n') || '  none';
    const text = 'RESET THE WHOLE FARM\n\n' +
      'Queued: ' + preview.queued_int + '   Running: ' + preview.running_int + '\n\n' +
      'Running on boxes:\n' + list(preview.running_by_box_object) + '\n\n' +
      'Jobs by owner:\n' + list(preview.by_owner_object) + '\n\n' +
      'Every one of them (every graph, user and agent) is cancelled, and the ComfyUI queue on ' +
      (preview.boxes_array || []).join(', ') + ' is cleared. Results, caches and models stay.\n\n' +
      'Type RESET to confirm:';
    if ((window.prompt(text, '') || '').trim().toUpperCase() !== 'RESET') { toast('Farm reset cancelled.'); return; }
    try { window.dispatchEvent(new CustomEvent('ai:stopped')); } catch (_) { /* old browser */ }
    runRequests.forEach(token => { token.cancelled = true; });
    try {
      const response = await fetch('/api/ai/farm/reset', {method: 'POST'});
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail || 'the reset failed');
      const boxes = Object.values(data.boxes_object || {}).filter(value => value === 'cleared').length;
      toast('Farm reset: cancelled ' + data.cancelled_queued_int + ' queued, ' +
            data.cancelled_running_int + ' running on ' + boxes + ' boxes.');
    } catch (error) { toast('Farm reset failed: ' + error.message); }
  }

  /**
   * Throw away what these compositions have left on the site's disk.
   *
   * The farm nodes clean up after themselves; this is the server's own cache
   * of saved graphs and the pictures and clips they produced.
   */
  async function purgeCache() {
    try {
      const response = await fetch('/api/ai/request-cache', {method:'DELETE'});
      const data = await response.json();
      if (!response.ok) throw new Error('The request cache could not be cleared');
      completedExecutions.clear();
      continuableResults.clear();
      toast(`Cleared ${data.entries_removed_int} cached request(s). Render will compute fresh results.`);
    } catch (error) { toast(error.message); }
  }

  /* -------------------------------------------------------- load and save */

  /**
   * Put a stored run back on the canvas.
   *
   * A node that had finished shows what it produced. A node that was still
   * running when the link was made is picked up where it was left: the same
   * poller is started again from the stored task, so a link opened while a
   * clip renders fills in when the clip lands rather than staying frozen.
   */
  function restoreResults(results, mapping) {
    Object.keys(results || {}).forEach(originalId => {
      try { restoreOneResult(results, mapping, originalId); }
      catch (error) { console.error('Result of node ' + originalId + ' failed to restore', error); }
    });
  }

  /** A saved node that failed to draw: an error card where it stood. Saves keep the node. */
  function showBrokenNode(node, error) {
    const host = document.querySelector('#canvas .drawflow');
    if (!host) return;
    const card = document.createElement('div');
    card.className = 'nerror-card';
    card.style.cssText = 'position:absolute;left:' + (Number(node.x) || 0) + 'px;top:' + (Number(node.y) || 0) + 'px;width:260px;' +
      'padding:12px 14px;border-radius:12px;border:1px dashed #fb7185;background:rgba(60,12,24,.9);color:#fecdd3;font:12px/1.4 system-ui;z-index:2';
    const title = document.createElement('b');
    title.textContent = '⚠ ' + (node.service || node.entity_type || 'node') + ' #' + node.id + ' could not be drawn';
    const text = document.createElement('div');
    text.textContent = String(error && error.message || error).slice(0, 300) + ' — it is kept in the graph unchanged.';
    text.style.marginTop = '6px';
    card.append(title, text);
    host.appendChild(card);
  }

  function restoreOneResult(results, mapping, originalId) {
    {
      const record = results[originalId];
      const id = mapping.get(originalId);
      const element = id && nodeElement(id);
      if (!element) return;
      const state = element.querySelector('.nstate');
      const outBox = element.querySelector('.nout');
      runState.set(String(id), record);
      if (window.AINodeLists && Array.isArray(record.items) && record.items.length) {
        if (record.status === 'done') {
          continuableResults.set(String(id), {type:record.type, value:record.value, outputs:record.outputs || null,
            items:record.items, task_id:''});
          if (record.outputs) showResult(outBox, record.type, record.value, record.outputs);
        }
        window.AINodeLists.restore(id, record, state);
        return;
      }
      // An X9 set saved mid-render has no single task to resume (its nine
      // tasks ran in the tab that started them): keep the cells, say so.
      if (Array.isArray(record.x9) && record.x9.length && record.status === 'running') {
        record.status = record.x9.some(cell => cell.status === 'done') ? 'stale' : 'failed';
        record.error = record.status === 'failed' ? 'X' + record.x9.length + ' was interrupted — Render again' : '';
        // Cells caught mid-render ran in the tab that started them: they are
        // interrupted, not still turning (no endless rings after a reload).
        record.x9.forEach(cell => {
          if (cell && cell.status !== 'done') { cell.status = 'error'; cell.error = cell.error || 'interrupted — Render again'; delete cell.where; }
        });
      }
      if (Array.isArray(record.x9) && record.x9.length && record.status === 'failed') {
        state.textContent = record.error || 'X' + record.x9.length + ' was interrupted — Render again';
        state.className = 'nstate';
        requestAnimationFrame(() => paintX9(id));
        return;
      }
      if (Array.isArray(record.x9) && record.x9.length && ['done', 'stale'].includes(record.status)) {
        if (record.status === 'done') continuableResults.set(String(id), {type:record.type, value:record.value, outputs:null, task_id:''});
        state.textContent = record.status === 'stale' ? 'changed — render to update' : 'done · X' + record.x9.length + ' — click a cell to view / choose';
        state.className = record.status === 'stale' ? 'nstate' : 'nstate done';
        requestAnimationFrame(() => paintX9(id));
        return;
      }
      if (['done', 'stale'].includes(record.status) && record.value) {
        if (record.status === 'done') continuableResults.set(String(id), {type:record.type, value:record.value, outputs:record.outputs || null,
          task_id:record.task_id || ''});
        state.textContent = record.status === 'stale' ? 'changed — render to update' : 'done';
        state.className = record.status === 'stale' ? 'nstate' : 'nstate done';
        showResult(outBox, record.type, record.value, record.outputs);
        return;
      }
      if (record.status === 'failed') {
        state.textContent = record.error || 'failed';
        state.className = 'nstate failed';
        return;
      }
      if (record.status !== 'running') return;
      if (!record.value && !record.task_id) {
        state.textContent = 'interrupted — Render again';
        state.className = 'nstate';
        return;
      }
      const registration = {id:String(id), epoch:canvasEpoch, invalidated:false, promise:null};
      registration.promise = resumeNode(id, record, registration)
        .finally(() => {
          if (restoredExecutions.get(String(id)) === registration) {
            restoredExecutions.delete(String(id));
          }
          refreshRunningControls();
        });
      restoredExecutions.set(String(id), registration);
      refreshRunningControls();
      registration.promise.catch(() => {});
    }
  }

  async function resumeNode(id, record, registration) {
    const epoch = canvasEpoch;
    const stillHere = () => !registration.invalidated && epoch === canvasEpoch &&
      meta(id) && nodeElement(id);
    const node = meta(id);
    if (!node) return;
    let runner;
    const element = nodeElement(id);
    const state = element.querySelector('.nstate');
    const outBox = element.querySelector('.nout');
    state.textContent = 'still running on the farm…';
    state.className = 'nstate running';
    const task = window.AIEntities
      ? window.AIEntities.startTask(element.querySelector('.nprog, .task-prog'), node.service)
      : null;
    try {
      runner = runnerFor(node.service);
    } catch (error) {
      state.textContent = error.message;
      state.className = 'nstate failed';
      if (task) task.finish(false);
      recordResult(id, {status:'failed', type:'', value:'', error:error.message});
      throw error;
    }
    // The pollers only need what the submit returned, and that is exactly
    // what was stored, so the same code finishes the job.
    const accepted = { task_id_string: record.task_id };
    accepted[runner.field] = record.value || '';
    try {
      const reporter = taskStateReporter(state, task, accepted);
      const {value, outputs, items: resumedItems} = splitMulti(await runner.finish(accepted, runner, data => {
        if (stillHere()) reporter(data);
      }));
      if (!stillHere()) return;
      state.textContent = accepted.cache_hit_bool ? 'cached' : 'done';
      state.className = 'nstate done';
      if (task) task.finish(true);
      showResult(outBox, runnerType(runner, value), value, outputs);
      recordResult(id, Object.assign({ status: 'done', type: runnerType(runner, value), value: value,
                         input_reference_url:record.input_reference_url || '', history:record.history || [],
                         task_id: record.task_id || '' }, outputs ? {outputs} : {}, resumedItems ? {items: resumedItems} : {}));
      if (resumedItems && window.AINodeLists) window.AINodeLists.paint(id);
      return Object.assign({type:runnerType(runner, value), value}, outputs ? {outputs} : {}, resumedItems ? {items: resumedItems} : {});
    } catch (error) {
      if (!stillHere()) throw error;
      state.textContent = String(error.message || error);
      state.className = 'nstate failed';
      if (task) task.finish(false);
      recordResult(id, { status: 'failed', type: runnerType(runner, ''), value: '',
                         error: String(error.message || error) });
      throw error;
    }
  }

  function loadGraph(graph) {
    resetCanvasExecutionState();
    editor.clear();
    nodeMeta.clear();
    runState.clear();
    graphInstanceId = graph.instance_id || '';
    setRenderQuality(graph.render_quality || 'normal');
    comparisonAnchorId = '';
    document.getElementById('graph-name').value = graph.name || 'Untitled';
    const mapping = new Map();
    unplacedNodes = [];
    unplacedLinks = [];
    unplacedResults = {};
    document.querySelectorAll('#canvas .nerror-card').forEach(card => card.remove());
    const broken = [];
    (graph.nodes || []).forEach(node => {
      // One node that throws while it is drawn must not stop the rest of the
      // graph from opening (owner, 2026-09-28). It is kept exactly as saved
      // (unplacedNodes go back into every save) and shown as an error card.
      let id = null;
      const before = new Set(Object.keys((editor.drawflow.drawflow[editor.module] || {}).data || {}));
      try {
        id = node.kind === KIND_INPUT
          ? addInputNode(node.entity_type, node.x, node.y, node.value, node.params)
          : addServiceNode(node.service, node.x, node.y, node.params);
      } catch (error) {
        console.error('Node ' + node.id + ' (' + (node.service || node.entity_type) + ') failed to load', error);
        Object.keys((editor.drawflow.drawflow[editor.module] || {}).data || {})
          .filter(key => !before.has(key)).forEach(key => {
            try { editor.removeNodeId('node-' + key); } catch (_) { /* half-built */ }
            nodeMeta.delete(String(key));
          });
        id = null;
        broken.push({node, error});
      }
      if (id) {
        mapping.set(node.id, id);
        // Stored ids stay what they were: API patches, caches and results
        // are keyed by them (owner, 2026-09-27). Drawflow numbers only exist
        // inside this page.
        const item = meta(id);
        if (item) item.storedId = String(node.id);
      }
      else {
        unplacedNodes.push(JSON.parse(JSON.stringify(node)));
        if (graph.results && graph.results[node.id]) unplacedResults[node.id] = graph.results[node.id];
      }
    });
    loadMapping = mapping;
    broken.forEach(({node, error}) => showBrokenNode(node, error));
    if (unplacedNodes.length) {
      toast(unplacedNodes.length + ' node(s) of a type this page does not know are kept as they are — reload the page to see them.');
    }
    (graph.links || []).forEach(link => {
      const from = mapping.get(link.from);
      const to = mapping.get(link.to);
      if (!from || !to) {
        const kept = new Set(unplacedNodes.map(item => String(item.id)));
        if (kept.has(String(link.from)) || kept.has(String(link.to))) unplacedLinks.push(Object.assign({}, link));
        return;
      }
      const fromMeta = meta(from);
      const toMeta = meta(to);
      const outIndex = Math.max(0, fromMeta.outFields.indexOf(link.output));
      const inIndex = toMeta.inFields.indexOf(link.input);
      if (inIndex < 0) return;
      try { editor.addConnection(from, to, 'output_' + (outIndex + 1), 'input_' + (inIndex + 1)); }
      catch (error) { console.error('Link ' + link.from + ' -> ' + link.to + ' failed to load', error); }
    });
    comparisonAnchorId = String(mapping.get(graph.comparison_anchor_id) || '');
    isolation = null;
    if (graph.isolation && graph.isolation.target != null && mapping.get(String(graph.isolation.target)) != null) {
      const prior = {};
      Object.entries(graph.isolation.prior || {}).forEach(([old, was]) => {
        const now = mapping.get(String(old));
        if (now != null) prior[String(now)] = !!was;
      });
      isolation = {target: String(mapping.get(String(graph.isolation.target))), prior};
    }
    paintIsolation();
    // Safe mode keeps the saved results aside and writes them back untouched.
    safeSavedResults = SAFE_MODE ? Object.assign({}, graph.results || {}) : null;
    if (!SAFE_MODE) try { restoreResults(graph.results, mapping); }
    catch (error) { console.error('Restoring results failed', error); toast('Some saved results could not be shown: ' + error.message); }
    scheduleAutoFrames();
    setTimeout(scheduleAutoFrames, 4000);
    if (nodeGroups && nodeGroups.refreshSizes) {
      nodeGroups.refreshSizes();
      // Model pickers and system-prompt markers finish a beat later on some
      // nodes (Qwen-Image); settle sizes again once they have.
      [1500, 4000].forEach(delay => setTimeout(() => nodeGroups.refreshSizes(), delay));
    }
    refreshRunningControls();
    // A graph that opens half off-screen looks empty. The canvas has just been
    // replaced wholesale, so there is no pan of anyone's to preserve.
    scheduleFitView();
  }

  /**
   * Copy, with a fallback.
   *
   * `navigator.clipboard` needs the click still to count as a user gesture,
   * and awaiting a save first can spend that. When it refuses, a hidden
   * textarea and `execCommand` still work, and if even that fails the link is
   * put on screen so it can be copied by hand rather than silently lost.
   */
  function copyText(text) {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      return navigator.clipboard.writeText(text).then(() => true, () => legacyCopy(text));
    }
    return Promise.resolve(legacyCopy(text));
  }

  function legacyCopy(text) {
    const holder = document.createElement('textarea');
    holder.value = text;
    holder.setAttribute('readonly', '');
    holder.style.cssText = 'position:fixed;top:0;left:0;opacity:0';
    document.body.appendChild(holder);
    holder.select();
    let ok = false;
    try { ok = document.execCommand('copy'); } catch (error) { ok = false; }
    document.body.removeChild(holder);
    return ok;
  }

  async function saveGraph() {
    await prepareGraphSnapshot();
    // If the graph already has a link, the click copies it at once and the
    // save follows: the copy then happens while the gesture is still live.
    if (graphId) {
      const known = location.origin + '/nodes?g=' + graphId;
      const copied = await copyText(known);
      toast(copied ? 'Deep link copied: ' + known : 'Deep link: ' + known);
    }
    const { response, data } = await persistGraph();
    if (!response.ok) {
      const detail = data.detail || {};
      if (detail.error_string === 'graph_stale') {
        // Live sync (2026-09-29): merge this tab's edits into the newer graph
        // and save that, instead of asking for a reload.
        const sync = window.AIAutoReload && window.AIAutoReload.sync;
        if (sync) {
          toast('This graph was changed elsewhere — merging your edits…');
          toast(await sync('conflict', {force: true}) ? 'Merged with the latest version and saved.'
                                                      : 'Could not merge — reload the page.');
          return;
        }
      }
      if (detail.error_string === 'graph_stale' || response.status === 428) {
        if (window.confirm('This graph was changed in another tab or by an agent. Your tab holds an older copy and was not saved.\n\nReload now to get the latest version?')) location.reload();
        return;
      }
      toast(detail.message_string || 'The graph was not saved.');
      return;
    }
    const changed = graphId !== data.graph_id_string;
    adoptSavedId(data);
    const link = location.origin + data.deep_link_string;
    if (!changed) return;
    const copied = await copyText(link);
    toast(copied ? 'Deep link copied: ' + link : 'Deep link (copy it): ' + link);
  }

  async function duplicateGraph() {
    const button = document.getElementById('duplicate-graph');
    button.disabled = true;
    try {
      await prepareGraphSnapshot();
      const response = await fetch('/api/ai/graphs/duplicate', {method:'POST',
        headers:{'Content-Type':'application/json'}, body:JSON.stringify({currentGraph:graphFromCanvas()})});
      const data = await response.json();
      if (!response.ok || !data.graph_object) throw new Error(data.detail?.message_string || 'The graph copy was not saved');
      // The copy contains this exact canvas. Keep its live nodes and running
      // task subscriptions in place; only its independent identity changes.
      graphInstanceId = data.graph_object.instance_id || '';
      graphId = data.graph_id_string;
      history.replaceState(null, '', data.deep_link_string);
      document.dispatchEvent(new CustomEvent('ai-graph-saved', {detail:{graphId}}));
      toast('Independent graph copy created: ' + location.origin + data.deep_link_string);
    } catch (error) { toast(error.message); }
    finally { button.disabled = false; }
  }

  /* ------------------------------------------------------------- the shell */

  function toast(message) {
    const host = document.getElementById('toast');
    // Over an open gallery (a modal dialog) the toast must sit inside it to be seen.
    const top = [...document.querySelectorAll('dialog[open]')].pop();
    if (top && host.parentNode !== top) top.appendChild(host);
    else if (!top && host.parentNode !== document.body) document.body.appendChild(host);
    host.textContent = message;
    host.className = 'toast shown';
    clearTimeout(host._timer);
    host._timer = setTimeout(() => { host.className = 'toast'; }, 6000);
  }

  function escapeHtml(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  }
  function escapeAttr(value) {
    return escapeHtml(value).replace(/"/g, '&quot;');
  }

  const SOURCE_HELP = {
    media: 'Any picture or clip: a link (Civitai pages too), a file, or Ctrl+V. Picture sockets get a clip\'s first frame.',
    image: 'A picture to start from: paste, drop a file or give an address.',
    video: 'A clip to start from: drop a file or give an address.',
    text: 'Words to hand to a service as a prompt.',
    avatar: 'One of your saved characters, pinned to a version.'
  };

  /**
   * One glyph per tool, because the icon is now the whole button.
   *
   * The catalogue only says what a service produces, and four different tools
   * produce a picture; four identical buttons would be a worse palette than
   * the list this replaced. A service with no glyph here still gets the icon
   * of the thing it makes, so a new service appears without an edit.
   */
  const TOOL_ICONS = {
    upscale2x: '⏫', music: '🎵', 'input:media': '🏞️', 'input:image': '🏞️', 'input:video': '📹', 'input:text': '✏️', 'input:avatar': '👤',
    vision: '👁️', text: '📝', text_join: '🧩', image: '🖼️', video: '🎬', '3dmodel': '🧊',
    civitai_search: '🔎', video_frame: '⏮️', video_storyboard: '🎞️', video_control: '🏃', scene_split: '✂️', video_concat: '🔗', video_merge: '🧷', audio_from_source: '🔊',
    avatar_image: '🎭', avatar_video: '📽️', avatar_from_image: '🪪',
    upscale: '🔎', detail_enhance: '✨', face_fix: '🙂', upscale_video: '📺',
    qwen_image: '🖌️', camera_orbit_image: '🔄', camera_orbit_video: '🎥'
  };

  function toolIcon(key, fallbackType) {
    return TOOL_ICONS[key] || typeIcon(fallbackType);
  }

  /**
   * A compact strip of icons over the top-left of the canvas.
   *
   * Tools are the thing a person reaches for constantly; a column of named
   * cards took a quarter of the window to say what a row of icons says in two
   * lines. The name and the one-line description are still there, on hover and
   * in the accessible name, so nothing is lost but the space.
   */
  /**
   * The tool dock (owner, 2026-09-27): a fixed strip at the bottom of the page,
   * icon + name for every node, grouped by category, Media in first. Fixed
   * cell sizes, no wrapping, no scrolling. When a window is too narrow for all
   * groups, the dock shows category tabs and one group at a time.
   */
  const DOCK_GROUPS = [
    ['Inputs', ['input:media', 'input:text', 'input:avatar']],
    ['Vision / Text', ['vision', 'text']],
    ['Image', ['civitai_search', 'image', 'qwen_image', 'camera_orbit_image', 'upscale2x', 'upscale', 'detail_enhance', 'face_fix']],
    ['Video', ['video', 'video_frame', 'video_storyboard', 'scene_split', 'video_concat', 'video_merge', 'video_summary', 'audio_from_source', 'video_control', 'camera_orbit_video', 'upscale_video']],
    ['Avatars', ['avatar_ready', 'avatar_build', 'avatar_image', 'avatar_video']],
    ['Control maps', ['control_pose', 'control_depth', 'control_canny', 'control_normal']],
    ['Audio', ['music']],
    ['Utility', ['3dmodel', 'action:arrange', 'action:fit', 'action:assistant']]
  ];
  const DOCK_LABELS = {
    'input:media': 'Media in', 'input:text': 'Text in', 'input:avatar': 'Avatar',
    vision: 'Vision', text: 'Text', text_join: 'Join texts', image: 'Image', qwen_image: 'Qwen-Image', camera_orbit_image: 'Camera orbit', camera_orbit_video: 'Camera re-shoot', upscale2x: 'Upscale 2×',
    upscale: 'Upscale', detail_enhance: 'Detail', face_fix: 'Face fix', video: 'Video',
    civitai_search: 'Search · Civitai', video_frame: 'Extract Frames', video_storyboard: 'Storyboard', video_control: 'Motion transfer',
    scene_split: 'Scene split', video_concat: 'Concat shots', video_merge: 'Merge videos', video_summary: 'Summary', audio_from_source: 'Audio from source',
    upscale_video: 'Upscale video', avatar_build: 'Avatar builder', avatar_ready: 'Avatar (ready)', avatar_image: 'Avatar scene',
    avatar_video: 'Avatar video', avatar_from_image: 'Avatar from picture', control_pose: 'Pose', control_depth: 'Depth',
    control_canny: 'Canny', control_normal: 'Normal', music: 'Music', '3dmodel': '3D model',
    'action:arrange': 'Arrange', 'action:fit': 'Fit view', 'action:assistant': 'Assistant'
  };
  let dockTab = 0;

  function dockItem(key) {
    if (key.startsWith('input:')) {
      const type = key.slice(6);
      const title = DOCK_LABELS[key];
      return paletteButton(title, toolIcon(key, type), SOURCE_HELP[type] || '', {kind: 'input', type, title});
    }
    if (key === 'action:arrange') return actionButton('Arrange', '▦',
      'Lay the selected nodes out in columns by depth, or the whole graph when nothing is selected.',
      () => arrangeNodes(Array.from(nodeGroups?.selected || [])));
    if (key === 'action:fit') return actionButton('Fit view', '⤢',
      'Frame the whole composition: zoom and pan so every node is on screen.',
      () => { if (!document.querySelector('#canvas .drawflow-node')) toast('There is nothing on the canvas to frame yet.'); else fitView(); });
    if (key === 'action:assistant') return actionButton('Assistant', '💬',
      'Show or hide the graph assistant (describe a change in words).',
      () => document.body.classList.toggle('aga-shown'));
    const entry = serviceById(key);
    if (!entry) return null;
    const button = paletteButton(entry.title, toolIcon(entry.id, (entry.produces_array || [])[0]), entry.summary,
      {kind: 'service', service: entry.id, title: entry.title});
    if (entry.status !== 'live') {
      const why = entry.blocked_reason || 'Not wired up yet.';
      button.disabled = true;
      button.draggable = false;
      button.setAttribute('aria-label', entry.title + '. ' + why);
      const note = button.querySelector('.ttip i');
      if (note) note.textContent = why;
    }
    return button;
  }

  function buildPalette() {
    const host = document.getElementById('palette');
    if (!host) return;
    host.innerHTML = '';
    const placed = new Set();
    const groups = DOCK_GROUPS.map(([name, keys]) => [name, keys.slice()]);
    // A service the groups do not name yet still gets a place (Utility).
    (catalogue.services_array || []).forEach(entry => {
      if (!groups.some(([, keys]) => keys.includes(entry.id))) groups[groups.length - 1][1].unshift(entry.id);
    });
    const tabs = document.createElement('div');
    tabs.className = 'dock-tabs';
    // Tabs hold short names: a phone shows every category in one row.
    const SHORT = {'Vision / Text': 'V/T', 'Control maps': 'Maps', 'Avatars': 'Avatar', 'Utility': 'More'};
    const row = document.createElement('div');
    row.className = 'dock-row';
    groups.forEach(([name, keys], index) => {
      const group = document.createElement('div');
      group.className = 'dock-group';
      group.dataset.group = String(index);
      group.title = name;
      keys.forEach(key => {
        if (placed.has(key)) return;
        const item = dockItem(key);
        if (!item) return;
        placed.add(key);
        const label = document.createElement('span');
        label.className = 'tlabel';
        label.textContent = DOCK_LABELS[key] || (serviceById(key) || {}).title || key;
        item.appendChild(label);
        group.appendChild(item);
      });
      if (!group.children.length) return;
      row.appendChild(group);
      const tab = document.createElement('button');
      tab.type = 'button';
      tab.className = 'dock-tab';
      tab.textContent = window.innerWidth < 600 ? (SHORT[name] || name) : name;
      tab.title = name;
      tab.dataset.group = String(index);
      tab.addEventListener('click', () => { dockTab = index; layoutDock(); });
      tabs.appendChild(tab);
    });
    host.append(tabs, row);
    layoutDock();
  }

  /** All groups in one row if they fit, else tabs + the chosen group. */
  function layoutDock() {
    const host = document.getElementById('palette');
    if (!host) return;
    // The stage ends where the dock begins, whatever height the top bar wraps to.
    const shell = document.querySelector('.shell');
    if (shell) {
      const top = shell.getBoundingClientRect().top + window.scrollY;
      shell.style.height = Math.max(240, window.innerHeight - top - host.offsetHeight) + 'px';
    }
    const groups = [...host.querySelectorAll('.dock-group')];
    host.classList.remove('dock-tabbed');
    groups.forEach(group => { group.hidden = false; });
    const needed = groups.reduce((sum, group) => sum + group.scrollWidth + 14, 0);
    const tabbed = needed > host.clientWidth - 8;
    host.classList.toggle('dock-tabbed', tabbed);
    if (!tabbed) return;
    const visible = groups.some(group => group.dataset.group === String(dockTab)) ? String(dockTab) : groups[0].dataset.group;
    groups.forEach(group => { group.hidden = group.dataset.group !== visible; });
    host.querySelectorAll('.dock-tab').forEach(tab => tab.classList.toggle('on', tab.dataset.group === visible));
  }
  let dockResizeTimer = null;
  window.addEventListener('resize', () => { clearTimeout(dockResizeTimer); dockResizeTimer = setTimeout(layoutDock, 120); });

  /** Lay the graph out, then frame what the layout produced. */
  function arrangeNodes(ids) {
    if (!nodePipelines) return;
    nodePipelines.arrange(ids);
    scheduleFitView();
  }

  function toolButton(title, icon, help) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'titem';
    button.setAttribute('aria-label', help ? title + '. ' + help : title);
    button.innerHTML = `<span class="ticon" aria-hidden="true">${icon}</span>`
                     + `<span class="ttip"><b>${escapeHtml(title)}</b>`
                     + `<i>${escapeHtml(help || '')}</i></span>`;
    return button;
  }

  function paletteButton(title, icon, help, placement) {
    const button = toolButton(title, icon, help);
    if (nodePlacement) nodePlacement.bindPaletteButton(button, placement);
    // The drag image is taken from the button, and a tooltip open under the
    // cursor would be dragged along with it.
    button.addEventListener('dragstart', () => button.classList.add('dragging'));
    button.addEventListener('dragend', () => button.classList.remove('dragging'));
    return button;
  }

  function actionButton(title, icon, help, onClick) {
    const button = toolButton(title, icon, help);
    button.classList.add('taction');
    button.addEventListener('click', onClick);
    return button;
  }

  /**
   * Move a node and have the graph agree that it moved.
   *
   * `editor.getNodeFromId` hands back a deep copy, so writing a position into
   * it changes nothing that is saved or exported: the node would slide on
   * screen and snap back on reload. The live record is the one Drawflow keeps
   * per module, which is also what a group drag writes to.
   */
  function moveNodeTo(id, x, y) {
    const module = editor.drawflow.drawflow[editor.module];
    const data = module && module.data[id];
    const element = nodeElement(id);
    if (!data || !element) return;
    data.pos_x = x;
    data.pos_y = y;
    element.style.left = x + 'px';
    element.style.top = y + 'px';
    editor.updateConnectionNodes('node-' + id);
  }

  /**
   * Start the view clear of the tool strip.
   *
   * The strip floats over the top-left corner, which is exactly where a graph
   * that begins at the origin draws its first node. Panning the camera once,
   * at startup, costs nothing and stops the first thing a person sees from
   * being half-hidden; a graph already framed somewhere else is left alone.
   */
  /**
   * Where the camera has to sit for a whole graph to be on screen.
   *
   * Plain arithmetic over boxes in graph coordinates, so the framing can be
   * checked without a canvas. The tool strip floats over the top-left of the
   * stage, so the band it occupies is taken out of the picture rather than
   * drawn over; and nothing is ever magnified past its natural size, because a
   * two-node composition blown up to fill a monitor reads as a mistake rather
   * than as a fit.
   */
  function fitTransform(boxes, viewport) {
    const list = (boxes || []).filter(box =>
      Number.isFinite(Number(box.x)) && Number.isFinite(Number(box.y)));
    if (!list.length) return null;
    const options = viewport || {};
    const pad = Number(options.padding) > 0 ? Number(options.padding) : 40;
    const top = Math.max(0, Number(options.top) || 0);
    const minZoom = Number(options.minZoom) > 0 ? Number(options.minZoom) : 0.15;
    const maxZoom = Number(options.maxZoom) > 0 ? Number(options.maxZoom) : 1;
    const left = Math.min(...list.map(box => Number(box.x)));
    const upper = Math.min(...list.map(box => Number(box.y)));
    const right = Math.max(...list.map(box => Number(box.x) + (Number(box.width) || 0)));
    const lower = Math.max(...list.map(box => Number(box.y) + (Number(box.height) || 0)));
    const width = Math.max(1, right - left);
    const height = Math.max(1, lower - upper);
    const roomX = Math.max(1, (Number(options.width) || 0) - pad * 2);
    const roomY = Math.max(1, (Number(options.height) || 0) - top - pad * 2);
    const zoom = Math.min(maxZoom, Math.max(minZoom, Math.min(roomX / width, roomY / height)));
    return {
      zoom,
      x: pad + (roomX - width * zoom) / 2 - left * zoom,
      y: top + pad + (roomY - height * zoom) / 2 - upper * zoom
    };
  }

  /** Every node's box in graph coordinates, which is what `offset*` reports. */
  function nodeBoxes() {
    const module = editor && editor.drawflow.drawflow[editor.module];
    const data = (module && module.data) || {};
    return Object.keys(data).map(id => {
      const element = nodeElement(id);
      return {
        x: Number(data[id].pos_x) || 0,
        y: Number(data[id].pos_y) || 0,
        width: (element && element.offsetWidth) || 244,
        height: (element && element.offsetHeight) || 120
      };
    });
  }

  /** How much of the stage the floating tool strip is sitting on. */
  function toolStripHeight() {
    const tools = document.getElementById('palette');
    if (!tools) return 0;
    // Measured before the strip has finished wrapping, this comes back as one
    // icon per row — a 800px band that would push the graph off the bottom of
    // the screen. Two rows of icons is about 90px, so anything past a quarter
    // of the window is a measurement, not a toolbar.
    // The dock sits below the stage now, not over it.
    return tools && getComputedStyle(tools).position === 'fixed' ? 0 :
      Math.min(Math.round(tools.getBoundingClientRect().height) + 20, Math.round(window.innerHeight / 4) || 140);
  }

  /**
   * Put the whole graph on screen, clear of the tools.
   *
   * Only ever on demand or when the canvas is replaced wholesale; a view that
   * re-framed itself would fight whoever is panning it.
   */
  function fitView() {
    if (!editor) return false;
    const stage = document.getElementById('canvas');
    if (!stage) return false;
    const bounds = stage.getBoundingClientRect();
    // A tab that has never been painted has no layout: every rectangle comes
    // back as zero, and a camera computed from zeros frames nothing at all.
    // Opening a graph in a background tab did exactly that.
    if (bounds.width < 2 || bounds.height < 2) return false;
    const boxes = nodeBoxes();
    if (!boxes.length) { offsetViewBelowTools(); return true; }
    const view = fitTransform(boxes, {
      width: bounds.width, height: bounds.height, top: toolStripHeight(),
      padding: 36, minZoom: editor.zoom_min || 0.15, maxZoom: 1
    });
    if (!view) return false;
    editor.canvas_x = view.x;
    editor.canvas_y = view.y;
    editor.zoom = view.zoom;
    editor.zoom_last_value = view.zoom;
    editor.precanvas.style.transform =
      `translate(${view.x}px, ${view.y}px) scale(${view.zoom})`;
    applySocketScale(view.zoom);
    editor.dispatch('zoom', view.zoom);
    return true;
  }

  let fitViewFrame = 0;
  let fitViewTimer = null;
  let fitViewTries = 0;

  /**
   * A node's height is only known a frame after it is built, and a tab that is
   * not on screen never gets that frame — nor any layout to measure — so a
   * timer runs the same step, and keeps running it until there is something
   * to measure. Whichever gets there first cancels the other, and fitting
   * twice would in any case land in exactly the same place.
   */
  function attemptFitView() {
    clearTimeout(fitViewTimer);
    fitViewTimer = null;
    if (fitView() || fitViewTries++ > 20) return;
    fitViewTimer = setTimeout(attemptFitView, 150);
  }

  function scheduleFitView() {
    cancelAnimationFrame(fitViewFrame);
    clearTimeout(fitViewTimer);
    fitViewTries = 0;
    fitViewFrame = requestAnimationFrame(attemptFitView);
    fitViewTimer = setTimeout(attemptFitView, 140);
  }

  function offsetViewBelowTools() {
    const tools = document.getElementById('palette');
    if (!tools || !editor || editor.canvas_x || editor.canvas_y) return;
    if (getComputedStyle(tools).position === 'fixed') return;
    editor.canvas_x = 20;
    // Measured before the strip has finished wrapping, this comes back as one
    // icon per row — a 800px push that leaves the canvas looking empty on a
    // graph that is simply above the fold. Two rows of icons is about 90px, so
    // anything past a quarter of the window is a measurement, not a toolbar.
    const measured = Math.round(tools.getBoundingClientRect().height) + 26;
    editor.canvas_y = Math.min(measured, Math.round(window.innerHeight / 4) || 140);
    editor.precanvas.style.transform =
      `translate(${editor.canvas_x}px, ${editor.canvas_y}px) scale(${editor.zoom})`;
  }

  async function boot() {
    await loadCatalogue();
    editor = new Drawflow(document.getElementById('canvas'));
    editor.reroute = true;
    editor.start();
    if (window.AINodePlacement) nodePlacement = window.AINodePlacement.install({
      editor, canvas:document.getElementById('canvas'),
      createNode:(spec, x, y) => spec.kind === 'input'
        ? addInputNode(spec.type, x, y, spec.value || '')
        : addServiceNode(spec.service, x, y, null),
      getNodeElement:nodeElement,
      moveNode:moveNodeTo
    });
    if (window.AINodeDisplay) nodeDisplay = window.AINodeDisplay.install({editor,
      canvas:document.getElementById('canvas'), getMeta:meta, defaultMode:'medium',
      onModeChange:(id, mode) => { const value=meta(id); if(value) value.displayMode=mode; if(nodeCompare) nodeCompare.refresh(id); }});
    if (window.AINodeShare) window.AINodeShare.install({canvas:document.getElementById('canvas'), getMeta:meta, toast});
    if (window.AINodeSockets) window.AINodeSockets.install({editor, canvas:document.getElementById('canvas'),
      socketTypes, linkAllowed, entityTypes:catalogue.entity_types_array || []});
    installStatusLines(document.getElementById('canvas'));
    if (window.AIRenderQuality) {
      renderQualityToolbar = window.AIRenderQuality.installToolbar({
        host: document.getElementById('run'), get: () => renderQuality, set: setRenderQuality});
      renderQualityBadges = window.AIRenderQuality.installBadges({
        canvas: document.getElementById('canvas'), getMeta: meta, serviceById,
        getQuality: () => renderQuality});
    }
    if (window.AINodeLoraStack) window.AINodeLoraStack.install({canvas:document.getElementById('canvas'), getMeta:meta});
    installWheelZoom();
    if (!SAFE_MODE) installRecentGallery();
    installWireDelete();
    installMediaThrottle(document.getElementById('canvas'));
    if (window.AINodePipelines && window.AIEntities) nodePipelines = window.AINodePipelines.install({
      editor, getMeta:meta, addServiceNode, getNodeElement:nodeElement, moveNode:moveNodeTo,
      exportGraph:graphFromCanvas, imageOutput:imageOutputField, nodeLimit:200, toast,
      loadModels:service => window.AIEntities.loadModels(service),
      onNodesAdded:ids => { if (nodeGroups) nodeGroups.selectIds(ids); }});
    if (window.AINodeGroups) nodeGroups = window.AINodeGroups.install({editor,
      canvas:document.getElementById('canvas'), getMeta:meta, addInputNode,
      addServiceNode, exportGraph:graphFromCanvas, toast, nodeLimit:200,
      getQuality:() => renderQuality, serviceById, invalidate:id => invalidateNodeAndDownstream(id),
      onNodesRemoved:forgetNodes,
      nodeFunctions:id => nodePipelines ? nodePipelines.functionsFor(id) : [],
      onArrange:ids => arrangeNodes(ids),
      onToggleBypass:toggleBypass,
      onEditSystemPrompt:ids => openSystemPromptEditor(ids),
      systemPromptTargets,
      onSetComparisonAnchor:id => nodeCompare && nodeCompare.setAnchor(id)});
    // Ctrl+V / drop on the canvas (owner, 2026-09-27): copied nodes paste as
    // nodes (ai-node-groups handles those first); a picture, clip or media
    // link becomes a new Media in node at the pointer — or fills the selected
    // Media in node. Several files stack at the pointer.
    let lastPointer = null;
    document.getElementById('canvas').addEventListener('mousemove', event => { lastPointer = [event.clientX, event.clientY]; }, {passive: true});
    const graphPointAt = (clientX, clientY) => {
      if (nodePlacement && nodePlacement.pointAt && clientX != null) return nodePlacement.pointAt(clientX, clientY);
      const rect = document.getElementById('canvas').getBoundingClientRect();
      const scale = Number(editor.zoom) || 1;
      return {x: (rect.width / 2 - editor.canvas_x) / scale, y: (rect.height / 2 - editor.canvas_y) / scale};
    };
    const MEDIA_LINK = /^(https?:\/\/\S+|data:(image|video)\/[^,]+,)/i;
    function mediaNodesAt(point, files, links) {
      let made = 0;
      files.forEach((file, index) => {
        const id = addInputNode('media', point.x + index * 30, point.y + index * 60, '');
        const element = id && nodeElement(id);
        if (element && element._acceptImage) { element._acceptImage(file); made += 1; }
      });
      links.forEach((link, index) => {
        const offset = files.length + index;
        const id = addInputNode('media', point.x + offset * 30, point.y + offset * 60, link);
        if (id) { made += 1; invalidateNodeAndDownstream(id); }
      });
      if (made) toast(made === 1 ? 'Added a Media in node.' : 'Added ' + made + ' Media in nodes.');
      return made;
    }
    document.addEventListener('paste', event => {
      if (typingIn(event.target) || typingIn(document.activeElement) || document.querySelector('dialog[open]')) return;
      if (!document.getElementById('canvas')) return;
      const items = [...(event.clipboardData?.items || [])];
      const files = items.filter(value => value.kind === 'file').map(value => value.getAsFile())
        .filter(file => file && (/^(image|video)\//.test(file.type) || isModelFile(file)));
      const text = (event.clipboardData ? event.clipboardData.getData('text/plain') : '').trim();
      if (!files.length && /^AUTORIG_NODES_V1:/.test(text)) return;  // node paste is handled already
      const current = event.target.closest && event.target.closest('.drawflow-node');
      const target = current || document.querySelector('#canvas .drawflow-node.selected, #canvas .drawflow-node.multi-selected');
      if (target && target._acceptImage && (files.length === 1 || (!files.length && MEDIA_LINK.test(text)))) {
        event.preventDefault();
        if (files.length) target._acceptImage(files[0]); else target._acceptText(text);
        return;
      }
      if (files.length || MEDIA_LINK.test(text)) {
        event.preventDefault();
        const point = graphPointAt(lastPointer && lastPointer[0], lastPointer && lastPointer[1]);
        mediaNodesAt(point, files, files.length ? [] : [text]);
        return;
      }
      if (text) toast('Clipboard has text, not a picture/clip link.');
    });
    const canvasElement = document.getElementById('canvas');
    canvasElement.addEventListener('dragover', event => {
      const types = [...(event.dataTransfer && event.dataTransfer.types || [])];
      if (types.includes('application/x-autorig-node')) return;
      if (types.includes('Files') || types.includes('text/uri-list')) { event.preventDefault(); event.dataTransfer.dropEffect = 'copy'; }
    });
    canvasElement.addEventListener('drop', event => {
      if (event.defaultPrevented) return;
      const types = [...(event.dataTransfer && event.dataTransfer.types || [])];
      if (types.includes('application/x-autorig-node')) return;
      if (event.target.closest && event.target.closest('.drawflow-node')) return;  // a Media node takes its own drops
      const files = [...(event.dataTransfer.files || [])].filter(file => /^(image|video)\//.test(file.type) || isModelFile(file));
      const link = (event.dataTransfer.getData('text/uri-list') || event.dataTransfer.getData('text/plain') || '').split(String.fromCharCode(10))[0].trim();
      if (!files.length && !MEDIA_LINK.test(link)) return;
      event.preventDefault();
      mediaNodesAt(graphPointAt(event.clientX, event.clientY), files, files.length ? [] : [link]);
    });
    editor.on('connectionCreated', onConnectionCreated);
    editor.on('connectionCreated', scheduleAutoFrames);
    editor.on('connectionRemoved', scheduleAutoFrames);
    document.getElementById('canvas').addEventListener('change', event => {
      if (event.target && event.target.dataset && event.target.dataset.value !== undefined) scheduleAutoFrames();
    });
    document.getElementById('canvas').addEventListener('input', event => {
      const control = event.target;
      if (!control || !control.dataset || control.dataset.param !== 'frame_count' || control.dataset.silentUpdate === 'yes') return;
      const node = control.closest('.drawflow-node');
      const item = node && meta(node.id.replace(/^node-/, ''));
      if (item && item.framesAuto) { item.framesAuto = false; scheduleAutoFrames(); }
    });
    editor.on('connectionRemoved', connection => {
      if (connection && connection.input_id != null) {
        refreshReferenceSockets(connection.input_id);
        invalidateNodeAndDownstream(connection.input_id);
      }
    });
    editor.on('nodeRemoved', id => forgetNodes([id]));
    // LoRA stack "+" menu: filled on first open with the LoRAs this service
    // can load right now; picking one appends its tag to the stack field.
    document.getElementById('canvas').addEventListener('pointerdown', event => {
      const select = event.target.closest && event.target.closest('select.lstack-add');
      if (select && !select.dataset.filled) fillLoraStackMenu(select);
    }, true);
    document.getElementById('canvas').addEventListener('focusin', event => {
      const select = event.target.closest && event.target.closest('select.lstack-add');
      if (select && !select.dataset.filled) fillLoraStackMenu(select);
    });
    document.getElementById('canvas').addEventListener('change', event => {
      const select = event.target.closest && event.target.closest('select.lstack-add');
      if (!select || !select.value) return;
      const field = select.parentElement.querySelector('input[data-param]');
      if (field) {
        field.value = (field.value.trim() + ' ' + select.value).trim();
        field.dispatchEvent(new Event('input', { bubbles: true }));
        field.dispatchEvent(new Event('change', { bubbles: true }));
      }
      select.value = '';
    });
    // A range's number is only useful if it is shown next to the slider.
    document.getElementById('canvas').addEventListener('change', event => {
      if (programmaticParamEvent(event)) return;
      if (event.target.dataset && event.target.dataset.param) {
        event.target.dataset.touched = 'yes';
      }
      const node = event.target.closest && event.target.closest('.drawflow-node');
      if (node && (event.target.dataset?.param || event.target.dataset?.value !== undefined)) {
        invalidateNodeAndDownstream(node.id.replace(/^node-/, ''));
      }
    });
    document.getElementById('canvas').addEventListener('input', event => {
      const silent = programmaticParamEvent(event);
      if (!silent && event.target.dataset && event.target.dataset.param) {
        event.target.dataset.touched = 'yes';
      }
      const node = event.target.closest && event.target.closest('.drawflow-node');
      if (!silent && node && (event.target.dataset?.param || event.target.dataset?.value !== undefined)) {
        invalidateNodeAndDownstream(node.id.replace(/^node-/, ''));
      }
      if (event.target.type !== 'range') return;
      const readout = event.target.parentElement.querySelector('output');
      if (readout) updateSamplingReadout(event.target);
    });

    buildPalette();
    if (window.AISlider) window.AISlider.watch(document.getElementById('canvas'));
    document.addEventListener('click', event => {
      const dice = event.target.closest && event.target.closest('.nseed-rand');
      if (!dice) return;
      event.stopPropagation();
      const field = dice.parentElement.querySelector('[data-param="' + dice.dataset.seedFor + '"]');
      if (!field) return;
      const top = Math.min(Number(field.max) || 2147483647, 2147483647);
      field.value = String(Math.floor(Math.random() * top));
      field.dispatchEvent(new Event('input', {bubbles: true}));
      field.dispatchEvent(new Event('change', {bubbles: true}));
    }, true);
    // A dropdown that stays open after a click elsewhere reads as stuck.
    const compositions = document.getElementById('compositions');
    if (compositions) {
      document.addEventListener('mousedown', event => {
        if (compositions.open && !compositions.contains(event.target)) compositions.open = false;
      }, true);
    }
    // The strip says what the whole farm is doing, coloured by the kind of
    // work, which on this page matters more than on any single-service one:
    // a composition is waiting on several sorts of job at once.
    if (window.AIEntities) {
      window.AIEntities.mountFleet(document.getElementById('fleet'), 'image');
      startCapacityBadges();
    }
    document.getElementById('run').addEventListener('click', () => runGraph(false));
    document.getElementById('continue').addEventListener('click', () => runGraph(true));
    document.getElementById('save').addEventListener('click', saveGraph);
    document.getElementById('duplicate-graph').addEventListener('click', duplicateGraph);
    document.getElementById('cancel').addEventListener('click', cancelRun);
    const farmReset = document.getElementById('farm-reset');
    if (farmReset) {
      farmReset.addEventListener('click', resetFarm);
      fetch('/api/ai/queue/admin').then(r => r.json())
        .then(data => { farmReset.hidden = !(data && data.admin_bool); }).catch(() => {});
    }
    document.getElementById('purge').addEventListener('click', purgeCache);
    document.getElementById('clear').addEventListener('click', () => {
      resetCanvasExecutionState();
      editor.clear();
      nodeMeta.clear();
      runState.clear();
      graphId = null;
      graphInstanceId = ''; comparisonAnchorId = '';
      history.replaceState(null, '', '/nodes');
      syncQualityUrl();
    });
    setRunning(false);

    const templates = await fetch('/api/ai/graph/templates').then(r => r.json()).catch(() => ({}));
    const picker = document.getElementById('templates');
    (templates.templates_array || []).forEach(template => {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'tmpl';
      button.innerHTML = `<b>${escapeHtml(template.title)}</b><i>${escapeHtml(template.summary)}</i>`;
      button.addEventListener('click', () => {
        // A template starts a new document; saving it must not overwrite
        // the graph that was open before.
        graphId = null;
        history.replaceState(null, '', '/nodes');
        loadGraph(Object.assign({render_quality: NEW_GRAPH_QUALITY}, template.graph));
        const drop = document.getElementById('compositions');
        if (drop) drop.open = false;
      });
      picker.appendChild(button);
    });

    const wanted = new URLSearchParams(location.search).get('g');
    const wantedAvatar = new URLSearchParams(location.search).get('avatar');
    const wantedQuality = new URLSearchParams(location.search).get('q');
    if (wanted) {
      const data = await fetch('/api/ai/graphs/' + encodeURIComponent(wanted))
        .then(r => r.json()).catch(() => null);
      if (data && data.success_bool) {
        if (!data.template_bool) {
          graphId = data.graph_id_string;
          graphRevision = data.revision_int != null ? data.revision_int : null;
        }
        loadGraph(data.template_bool
          ? Object.assign({render_quality: NEW_GRAPH_QUALITY}, data.graph_object)
          : data.graph_object);
      } else {
        toast('That link does not open a graph any more.');
      }
    } else if (wantedAvatar) {
      resetCanvasExecutionState();
      editor.clear(); nodeMeta.clear(); runState.clear();
      setRenderQuality(NEW_GRAPH_QUALITY);
      document.getElementById('graph-name').value = 'Avatar production';
      addInputNode('avatar', 60, 100, wantedAvatar);
    } else if ((templates.templates_array || []).length) {
      loadGraph(Object.assign({render_quality: NEW_GRAPH_QUALITY}, templates.templates_array[0].graph));
    }
    if (wantedQuality) setRenderQuality(wantedQuality);
    scheduleFitView();
    if (window.AINodeCompare) nodeCompare = window.AINodeCompare.install({
      canvas:document.getElementById('canvas'), getMeta:meta, getGraph:graphFromCanvas,
      getResult:id => runState.get(String(id)), getAnchorId:() => comparisonAnchorId,
      setAnchorId:id => { comparisonAnchorId = String(id || ''); }, toast});
    if (window.AIGraphBridge) graphBridge = window.AIGraphBridge.create({
      editor, getGraph:graphFromCanvas, addServiceNode, addInputNode, applyParams, getMeta:meta,
      forgetNodes, invalidateNodeAndDownstream, nodeDisplay, applyRecommended, applyBypass,
      applySystemPrompt:setSystemPrompt,
      setGraphName:name => { document.getElementById('graph-name').value = name; }, toast});
    if (window.AIGraphAgent && graphBridge) graphAgent = window.AIGraphAgent.install({
      getGraph:graphFromCanvas, getCatalogue:() => catalogue,
      getSelectedIds:() => Array.from(nodeGroups?.selected || []),
      prepareGraph:prepareGraphSnapshot, applyGraph:graphBridge.applyGraph,
      saveGraph:async () => { await prepareGraphSnapshot(); await ensureSaved(); return graphId; }});
  }

  window.addEventListener('DOMContentLoaded', () => {
    boot().catch(error => toast('The editor could not start: ' + error.message));
  });
})();
