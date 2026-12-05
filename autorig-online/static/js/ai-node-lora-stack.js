/**
 * Several LoRAs on one Image / Video node, as a column of slots.
 *
 * Slot 1 is the node's original single-LoRA contract: the `lora` picker and
 * the `lora_strength` value, untouched, so a saved graph renders exactly as it
 * did. Slots 2..8 are written into the `loras` param as canonical
 * `<lora:NAME:WEIGHT>` tags, the format the backend already parses
 * (ai_lora_prompt.parse_stack; precedence prompt tag > stack > single lora).
 * A slot appears once the one above it holds a LoRA, like the numbered
 * reference sockets.
 *
 * Each slot: the LoRA picker (AIEntities.modelPicker — its family and
 * readiness rules, `ready_workers` vs the checkpoint's `runnable_workers`),
 * a compact weight, a remove icon, and its own readiness note. LoRAs of
 * another model family are not offered at all.
 *
 * The module only reads and writes the node's own controls; persistence and
 * the render signature stay with ai-nodes.js through the `[data-param]`
 * fields it already reads.
 */
(function (global) {
  'use strict';

  const MAX_SLOTS = 8;
  const MIN_WEIGHT = -2;
  const MAX_WEIGHT = 2;
  const DEFAULT_WEIGHT = 0.8;
  const TAG_RE = /<\s*(?:lora|lyco|locon)\s*:\s*([^<>:]+?)\s*(?::\s*([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*)?>/gi;

  function stem(file) {
    const base = String(file || '').replace(/\\/g, '/').split('/').pop();
    return base.includes('.') ? base.slice(0, base.lastIndexOf('.')) : base;
  }

  function clampWeight(value, fallback) {
    const number = Number(value);
    if (!Number.isFinite(number)) return fallback;
    return Math.max(MIN_WEIGHT, Math.min(MAX_WEIGHT, Math.round(number * 100) / 100));
  }

  /**
   * Read a stack string into slots, or null when it holds anything this UI
   * cannot show faithfully (split text-encoder/model weights, named weights,
   * stray text) — then the raw field stays as it was.
   */
  function parseTags(text) {
    const value = String(text || '');
    const items = [];
    const leftover = value.replace(TAG_RE, (match, name, weight) => {
      items.push({name: name.trim(), weight: weight === undefined ? 1 : Number(weight)});
      return ' ';
    });
    if (leftover.replace(/[\s,]+/g, '')) return null;
    return items;
  }

  function formatWeight(weight) {
    return String(Math.round(Number(weight) * 100) / 100);
  }

  function toTags(items) {
    return items.filter(item => item && item.file)
      .map(item => '<lora:' + stem(item.file) + ':' + formatWeight(item.weight) + '>')
      .join(' ');
  }

  function norm(value) { return String(value || '').trim().replace(/\s+/g, ' ').toLowerCase(); }

  /** The catalogue file a tag name means (file, stem, title or alias). */
  function resolveFile(name, loras) {
    const wanted = norm(name);
    const exact = (loras || []).find(entry => norm(entry.file) === wanted);
    if (exact) return exact.file;
    const match = (loras || []).filter(entry =>
      [entry.file, stem(entry.file), entry.title].concat(entry.aliases || []).map(norm).includes(wanted));
    return match.length === 1 ? match[0].file : '';
  }

  /** Why this LoRA cannot render on this checkpoint yet ('' when it can). */
  function readiness(entry, checkpoint) {
    if (!entry) return '';
    if (entry.usable === false) return entry.unusable_reason || 'not on any render computer yet';
    const runners = checkpoint && Array.isArray(checkpoint.runnable_workers) ? checkpoint.runnable_workers : null;
    const ready = Array.isArray(entry.ready_workers) ? entry.ready_workers : null;
    if (runners && ready && !ready.some(box => runners.includes(box))) {
      return 'waiting for the render computers to download it';
    }
    return '';
  }

  const SDXL_FAMILIES = ['pony', 'sdxl', 'illustrious', 'noobai'];

  function familiesMatch(left, right) {
    if (!left || !right || left === right) return true;
    return SDXL_FAMILIES.includes(left) && SDXL_FAMILIES.includes(right);
  }

  /**
   * Whether a LoRA loads onto a checkpoint: the rule the backend applies
   * (ai_model_defaults.compatible), read from AIEntities when present so the
   * picker and the slots agree; the checkpoint's declared
   * `compatible_lora_families` / `default_for_families` (LTX-2.5 takes ltx23)
   * extend plain family equality.
   */
  function loraFits(checkpoint, entry) {
    const shared = global.AIEntities && global.AIEntities.loraFitsCheckpoint;
    if (shared) return shared(checkpoint, entry);
    if (!checkpoint || !entry || familiesMatch(checkpoint.family, entry.family)) return true;
    const accepts = checkpoint.compatible_lora_families || checkpoint.default_for_families || [];
    return accepts.map(String).includes(String(entry.family));
  }

  /** The Civitai model a LoRA version belongs to (from its page URL). */
  function civitaiModel(entry) {
    const match = /\/models\/(\d+)/.exec(String((entry && entry.page) || ''));
    return match ? match[1] : '';
  }

  /** The checkpoint a node will actually run: its own choice, else the service default. */
  function effectiveCheckpoint(catalogue, service, file) {
    const list = (catalogue && catalogue.checkpoints_array) || [];
    if (file) return list.find(item => item.file === file || (item.legacy_files || []).includes(file)) || null;
    return list.find(item => (item.default_for_services || []).includes(service) || item.default === true) || null;
  }

  /** Why a LoRA cannot go with this checkpoint ('' when it can). */
  function familyMismatch(entry, checkpoint) {
    if (!entry || !checkpoint || loraFits(checkpoint, entry)) return '';
    return 'not compatible with ' + (checkpoint.title || checkpoint.base || checkpoint.family) + ' — removed from render';
  }

  /** Another version of the same Civitai model made for this checkpoint's family. */
  function familySwap(entry, checkpoint, loras, service) {
    const model = civitaiModel(entry);
    if (!model || !checkpoint) return null;
    return (loras || []).find(other => other.file !== entry.file && civitaiModel(other) === model &&
      loraFits(checkpoint, other) && other.family &&
      (!service || !other.services || other.services.includes(service)) && other.usable !== false) || null;
  }

  const catalogues = new Map();

  /**
   * Drop, from a request about to be sent, every LoRA that does not fit the
   * node's checkpoint, so the render runs with the ones that do instead of
   * failing with a 400. Returns the files it dropped. A stack string this
   * module cannot read is left for the server to judge.
   */
  function filterBody(service, body) {
    const catalogue = catalogues.get(service);
    if (!body || !catalogue) return [];
    const checkpoint = effectiveCheckpoint(catalogue, service, body.checkpoint);
    if (!checkpoint) return [];
    const list = catalogue.loras_array || [];
    const dropped = [];
    if (body.lora) {
      const entry = list.find(item => item.file === body.lora);
      if (familyMismatch(entry, checkpoint)) {
        dropped.push(body.lora);
        delete body.lora; delete body.lora_strength;
      }
    }
    if (typeof body.loras === 'string' && body.loras.trim()) {
      const items = parseTags(body.loras);
      if (items) {
        const kept = items.filter(item => {
          const file = resolveFile(item.name, list);
          const entry = list.find(value => value.file === file);
          if (familyMismatch(entry, checkpoint)) { dropped.push(file); return false; }
          return true;
        });
        if (kept.length !== items.length) {
          const text = kept.map(item => '<lora:' + item.name + ':' + formatWeight(item.weight) + '>').join(' ');
          if (text) body.loras = text; else delete body.loras;
        }
      }
    }
    return dropped;
  }

  /** Re-issue value writes made by code (applyParams, the graph agent) as a hook. */
  function watchValue(input, onSet) {
    const proto = Object.getPrototypeOf(input);
    const descriptor = Object.getOwnPropertyDescriptor(proto, 'value') ||
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value');
    if (!descriptor || input._lstackWatched) return;
    input._lstackWatched = true;
    Object.defineProperty(input, 'value', {
      configurable: true,
      get() { return descriptor.get.call(this); },
      set(next) { descriptor.set.call(this, next); onSet(next); }
    });
  }

  function install(options) {
    options = options || {};
    const canvas = options.canvas;
    const getMeta = options.getMeta || (() => null);
    const entities = () => global.AIEntities;
    if (!canvas) return null;

    function nodeId(element) { return String(element.id || '').replace(/^node-/, ''); }

    function enhance(element) {
      if (!element || element._lstack) return;
      const field = element.querySelector('input[data-param="loras"]');
      const firstSlot = element.querySelector('.mpick-slot[data-model-param="lora"]');
      const firstHidden = element.querySelector('input[data-param="lora"]');
      if (!field || !firstSlot || !firstHidden || !entities() || !entities().modelPicker) return;
      const service = (getMeta(nodeId(element)) || {}).service;
      if (!service) return;
      const row = field.closest('.nparam');
      const firstRow = firstSlot.closest('.nparam');
      const strength = element.querySelector('input[data-param="lora_strength"]');
      const strengthRow = strength && strength.closest('.nparam');
      const state = {
        element, service, field, row, firstSlot, firstHidden, strength,
        slots: [], catalogue: null, raw: false, writing: false
      };
      element._lstack = state;

      // Slot 1 lives in the original `lora` row; its weight is a proxy for
      // `lora_strength` (0 keeps meaning "the workflow's own strength").
      firstRow.classList.add('lstack-first');
      const firstBox = document.createElement('span');
      firstBox.className = 'lslot lslot-1';
      firstSlot.parentNode.insertBefore(firstBox, firstSlot);
      firstBox.appendChild(firstSlot);
      const firstWeight = weightInput(0, 2, strength ? strength.value : 0, 'Weight · 0 = workflow default');
      firstBox.appendChild(firstWeight);
      const firstRemove = removeButton();
      firstBox.appendChild(firstRemove);
      const firstNote = document.createElement('small');
      firstNote.className = 'lslot-note';
      firstRow.appendChild(firstNote);
      if (strengthRow) strengthRow.classList.add('lstack-hidden');
      firstWeight.addEventListener('change', () => {
        if (!strength) return;
        strength.value = String(clampWeight(firstWeight.value, 0) < 0 ? 0 : clampWeight(firstWeight.value, 0));
        firstWeight.value = strength.value;
        strength.dispatchEvent(new Event('input', {bubbles: true}));
        strength.dispatchEvent(new Event('change', {bubbles: true}));
      });
      if (strength) watchValue(strength, next => { if (document.activeElement !== firstWeight) firstWeight.value = next; });
      firstRemove.addEventListener('click', event => {
        event.preventDefault(); event.stopPropagation();
        const picker = firstSlot._picker;
        if (picker) picker.value = '';
        firstHidden.value = '';
        firstHidden.dispatchEvent(new Event('change', {bubbles: true}));
        // The stack moves up: slot 2 becomes the single LoRA, so removing the
        // first never silently drops the rest.
        const next = state.slots.find(slot => slot.file);
        if (next) {
          if (picker) picker.value = next.file;
          firstHidden.value = next.file;
          firstHidden.dispatchEvent(new Event('change', {bubbles: true}));
          if (strength) {
            strength.value = String(Math.max(0, clampWeight(next.weight, DEFAULT_WEIGHT)));
            strength.dispatchEvent(new Event('change', {bubbles: true}));
          }
          next.file = '';
          writeStack(state);
        }
        render(state);
      });
      watchValue(firstHidden, () => render(state));
      firstSlot.addEventListener('click', () => setTimeout(() => filterPanel(firstSlot), 0), true);
      firstSlot.addEventListener('mpick-filter', () => filterPanel(firstSlot));

      // The stack row: the raw tag field and its "+" menu stay in the DOM
      // (they are what gets saved) but the slots replace them on screen.
      row.classList.add('lstack-row');
      const list = document.createElement('div');
      list.className = 'lstack-list';
      row.appendChild(list);
      state.list = list;
      watchValue(field, () => { if (!state.writing) { readField(state); render(state); } });

      entities().loadModels(service).then(data => {
        state.catalogue = data || {};
        catalogues.set(service, state.catalogue);
        readField(state);
        render(state);
      }).catch(() => { state.catalogue = {}; readField(state); render(state); });
    }

    function weightInput(min, max, value, title) {
      const input = document.createElement('input');
      // A slider (ai-node-slider.js enhances it): -1..2, step 0.05, default 1.
      input.type = 'range';
      input.className = 'lslot-weight';
      input.min = String(Math.min(Number(min), -1)); input.max = String(Math.max(Number(max), 2)); input.step = '0.05';
      input.setAttribute('value', '1');
      input.value = String(value);
      input.title = title;
      input.setAttribute('aria-label', title);
      return input;
    }

    function removeButton() {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'lslot-remove';
      button.textContent = '×';
      button.title = 'Remove this LoRA';
      button.setAttribute('aria-label', 'Remove this LoRA');
      return button;
    }

    function swapButton() {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'lslot-swap';
      button.textContent = '⇄';
      button.hidden = true;
      return button;
    }

    /** Incompatible → ⛔ note (+ swap when another version fits); else readiness. */
    function markSlot(state, box, note, entry, checkpoint, onSwap) {
      let swap = box.querySelector('.lslot-swap');
      if (!swap) {
        swap = swapButton();
        box.insertBefore(swap, box.querySelector('.lslot-remove'));
        swap.addEventListener('click', event => {
          event.preventDefault(); event.stopPropagation();
          if (swap._target) swap._onSwap(swap._target);
        });
      }
      const mismatch = familyMismatch(entry, checkpoint);
      const alternative = mismatch ? familySwap(entry, checkpoint, loras(state), state.service) : null;
      swap._target = alternative ? alternative.file : '';
      swap._onSwap = onSwap;
      swap.hidden = !alternative;
      if (alternative) {
        swap.title = 'Use the ' + (alternative.base || alternative.family) + ' version: ' +
          (alternative.title || alternative.file) + (alternative.version ? ' · ' + alternative.version : '');
        swap.setAttribute('aria-label', swap.title);
      }
      box.classList.toggle('lslot-bad', !!mismatch);
      note.classList.toggle('lslot-note-bad', !!mismatch);
      if (mismatch) {
        note.textContent = mismatch;
        note.title = (entry.title || entry.file) + ' is for ' + (entry.base || entry.family) + ': ' + mismatch + '.';
        note.hidden = false;
        return;
      }
      setNote(note, readiness(entry, checkpoint));
    }

    function loras(state) { return (state.catalogue && state.catalogue.loras_array) || []; }

    function checkpointEntry(state) {
      const value = (state.element.querySelector('[data-param="checkpoint"]') || {}).value || '';
      return effectiveCheckpoint(state.catalogue, state.service, value);
    }

    function readField(state) {
      const items = parseTags(state.field.value);
      state.raw = items === null;
      state.slots.forEach(slot => slot.box.remove());
      state.slots = [];
      if (state.raw) return;
      items.slice(0, MAX_SLOTS - 1).forEach(item => {
        state.slots.push(makeSlot(state, resolveFile(item.name, loras(state)) || item.name, item.weight));
      });
    }

    function writeStack(state) {
      state.writing = true;
      state.field.value = toTags(state.slots.map(slot => ({file: slot.file, weight: slot.weight})));
      state.writing = false;
      state.field.dispatchEvent(new Event('input', {bubbles: true}));
      state.field.dispatchEvent(new Event('change', {bubbles: true}));
    }

    function recommendedWeight(state, file) {
      const entry = loras(state).find(item => item.file === file);
      const value = entry && entry.recommended && Number(entry.recommended.strength);
      return Number.isFinite(value) && value !== 0 ? clampWeight(value, DEFAULT_WEIGHT) : DEFAULT_WEIGHT;
    }

    function makeSlot(state, file, weight) {
      const slot = {file: file || '', weight: clampWeight(weight, DEFAULT_WEIGHT)};
      const box = document.createElement('div');
      box.className = 'lslot';
      const host = document.createElement('span');
      host.className = 'lslot-pick';
      const weightBox = weightInput(MIN_WEIGHT, MAX_WEIGHT, slot.weight, 'Weight (−2…2)');
      const remove = removeButton();
      const note = document.createElement('small');
      note.className = 'lslot-note';
      box.append(host, weightBox, remove, note);
      slot.box = box; slot.note = note; slot.host = host; slot.weightBox = weightBox;
      slot.picker = entities().modelPicker(host, state.service, 'loras', {
        value: slot.file,
        onChange: value => {
          const fresh = !slot.file && value;
          slot.file = value || '';
          if (fresh) { slot.weight = recommendedWeight(state, value); weightBox.value = String(slot.weight); }
          if (!slot.file) { state.slots.splice(state.slots.indexOf(slot), 1); box.remove(); }
          writeStack(state);
          render(state);
        }
      });
      host.addEventListener('click', () => setTimeout(() => filterPanel(host), 0), true);
      host.addEventListener('mpick-filter', () => filterPanel(host));
      weightBox.addEventListener('change', () => {
        slot.weight = clampWeight(weightBox.value, slot.weight);
        weightBox.value = String(slot.weight);
        if (slot.file) writeStack(state);
      });
      remove.addEventListener('click', event => {
        event.preventDefault(); event.stopPropagation();
        const index = state.slots.indexOf(slot);
        if (index >= 0) state.slots.splice(index, 1);
        box.remove();
        if (slot.file) writeStack(state);
        render(state);
      });
      return slot;
    }

    /** LoRAs of another family are not offered; ones already stacked neither. */
    function filterPanel(host) {
      const element = host.closest('.drawflow-node');
      const state = element && element._lstack;
      const panel = host.querySelector('.mpick-panel');
      if (!state || !panel || panel.hidden) return;
      const checkpoint = checkpointEntry(state);
      const taken = new Set([state.firstHidden.value].concat(state.slots.map(slot => slot.file)).filter(Boolean));
      const own = host.querySelector('.mpick-item.chosen');
      panel.querySelectorAll('.mpick-item[data-model-file]').forEach(item => {
        const file = item.dataset.modelFile;
        if (!file) return;
        const entry = loras(state).find(value => value.file === file);
        // Another family is never listed, not even the one a slot still holds
        // (that slot shows its own ⛔ mark); a LoRA already stacked is listed
        // only in its own slot.
        const foreign = entry && checkpoint && !loraFits(checkpoint, entry) && panel.dataset.showAll !== '1';
        const duplicate = taken.has(file) && item !== own;
        item.hidden = !!(foreign || duplicate);
      });
    }

    function render(state) {
      if (!state || !state.list) return;
      const firstFile = state.firstHidden.value;
      const checkpoint = checkpointEntry(state);
      const firstEntry = loras(state).find(item => item.file === firstFile);
      const firstNote = state.element.querySelector('.lstack-first .lslot-note');
      const firstBox = state.element.querySelector('.lslot-1');
      if (firstNote && firstBox) markSlot(state, firstBox, firstNote, firstEntry, checkpoint, file => {
        const picker = state.firstSlot._picker;
        if (picker) picker.value = file;
        state.firstHidden.value = file;
        state.firstHidden.dispatchEvent(new Event('change', {bubbles: true}));
        render(state);
      });
      const firstRemove = state.element.querySelector('.lslot-1 .lslot-remove');
      if (firstRemove) firstRemove.hidden = !firstFile;
      const firstWeight = state.element.querySelector('.lslot-1 .lslot-weight');
      if (firstWeight) firstWeight.hidden = !firstFile;

      state.row.classList.toggle('lstack-raw', state.raw);
      if (state.raw) return;
      // Every filled slot, then one empty slot when the one above is filled.
      const filled = state.slots.filter(slot => slot.file);
      // Keep one empty slot alive rather than remounting a picker each time.
      let spare = state.slots.find(slot => !slot.file && slot.box.isConnected) || null;
      state.slots.filter(slot => !slot.file && slot !== spare).forEach(slot => slot.box.remove());
      const wantEmpty = !!firstFile && filled.length < MAX_SLOTS - 1;
      if (!wantEmpty && spare) { spare.box.remove(); spare = null; }
      if (wantEmpty && !spare) spare = makeSlot(state, '', DEFAULT_WEIGHT);
      state.slots = spare ? filled.concat([spare]) : filled;
      state.slots.forEach(slot => {
        state.list.appendChild(slot.box);
        const entry = loras(state).find(item => item.file === slot.file);
        if (slot.file) markSlot(state, slot.box, slot.note, entry, checkpoint, file => {
          slot.file = file;
          if (slot.picker) slot.picker.value = file;
          writeStack(state);
          render(state);
        });
        else { setNote(slot.note, ''); slot.box.classList.remove('lslot-bad'); slot.note.classList.remove('lslot-note-bad');
               const swap = slot.box.querySelector('.lslot-swap'); if (swap) swap.hidden = true; }
        slot.box.querySelector('.lslot-remove').hidden = !slot.file;
        slot.weightBox.hidden = !slot.file;
      });
      state.row.classList.toggle('lstack-empty', !state.slots.length);
      paintTriggers(state);
    }

    /* ------------------------------------------------ trigger words
       Owner rules 2026-09-28 / 2026-09-29: every selected LoRA's primary
       trigger leads the prompt the server renders (the backend puts it there
       after the prompt edit, so the API and the editor agree); it shows here
       as a fixed chip. The LoRAs' other trained words are chips that toggle
       phrases into the node's `lora_trigger_text` param, which the server puts
       word for word right after the automatic trigger - never into the typed
       prompt, which is an instruction for the LLM when a prompt is wired in.
       ✎ shows the raw field for phrases of one's own. A LoRA at weight 0 or of
       another family adds nothing. */
    function primaryTrigger(entry) {
      return String(((entry && entry.triggers) || [])[0] || '').trim();
    }

    /** How the server compares triggers: case, punctuation and spacing ignored. */
    function triggerKey(text) {
      return String(text || '').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
    }

    function holdsPhrase(haystack, needle) {
      return !!needle && (' ' + haystack + ' ').includes(' ' + needle + ' ');
    }

    function splitTriggerText(text) {
      return String(text || '').split(/[\r\n|]+/).map(part => part.trim()).filter(Boolean);
    }

    /** The server's join: after a sentence trigger a space, after a token ", ". */
    function joinTriggers(pieces, text) {
      let out = '';
      pieces.concat(text ? [text] : []).forEach(piece => {
        if (!piece) return;
        if (!out) out = piece;
        else out += (/[.!?。…]\s*$/.test(out) ? ' ' : ', ') + piece;
      });
      return out;
    }

    let triggerStyled = false;
    function styleTriggerChips() {
      if (triggerStyled) return;
      triggerStyled = true;
      const style = document.createElement('style');
      style.textContent =
        '.ltrig-chip.ltrig-auto { background: rgba(16,185,129,.16); border-color: rgba(52,211,153,.5); color: #a7f3d0; cursor: default; }' +
        '.ltrig-chip.ltrig-on { background: rgba(99,102,241,.55); border-color: rgba(199,210,254,.85); color: #fff; }' +
        '.ltrig-chip.ltrig-edit { opacity: .75; }';
      document.head.appendChild(style);
    }

    function activeLoras(state) {
      const checkpoint = checkpointEntry(state);
      const out = [];
      const add = (file, weight) => {
        if (!file) return;
        const entry = loras(state).find(item => item.file === file);
        if (!entry || (checkpoint && familyMismatch(entry, checkpoint))) return;
        if (weight !== null && Number(weight) === 0) return;
        if (!out.includes(entry)) out.push(entry);
      };
      // Slot 1's weight 0 means "the workflow's own strength", so it counts.
      add(state.firstHidden.value, null);
      state.slots.forEach(slot => add(slot.file, slot.weight));
      return out;
    }

    function paintTriggers(state) {
      const prompt = state.element.querySelector('[data-param="prompt"]');
      if (!prompt) return;
      styleTriggerChips();
      const row = prompt.closest('.nparam') || prompt.parentNode;
      const field = state.element.querySelector('[data-param="lora_trigger_text"]');
      const fieldRow = field && (field.closest('.nparam') || field.parentNode);
      let box = state.element.querySelector('.ltrig');
      if (!box) {
        box = document.createElement('div');
        box.className = 'ltrig';
        row.insertAdjacentElement('afterend', box);
        prompt.addEventListener('input', () => paintTriggers(state));
        box.addEventListener('mousedown', event => event.stopPropagation());
        if (field) {
          field.addEventListener('input', () => paintTriggers(state));
          // A saved graph (applyParams) or the graph agent writes the value by code.
          watchValue(field, () => paintTriggers(state));
        }
      }
      if (fieldRow) fieldRow.classList.toggle('lstack-hidden', !state.triggerFieldShown);
      const entries = activeLoras(state);
      const text = String(prompt.value || '').trim();
      const held = triggerKey(text);
      const lead = [];
      const leadKeys = [];
      entries.forEach(entry => {
        const word = primaryTrigger(entry);
        const key = triggerKey(word);
        if (word && !holdsPhrase(held, key) && !leadKeys.some(other => holdsPhrase(other, key))) {
          lead.push(word);
          leadKeys.push(key);
        }
      });
      const offered = [];
      entries.forEach(entry => (entry.trained_words || []).forEach(word => {
        word = String(word || '').trim();
        if (!word || word === primaryTrigger(entry) || /[\[\]{}<>:]/.test(word) || /^see |description/i.test(word)) return;
        if (offered.some(item => triggerKey(item) === triggerKey(word))) return;
        offered.push(word);
      }));
      box.hidden = !entries.length;
      box.innerHTML = '';
      if (!entries.length) return;
      if (field) {
        // The node's own phrases: every chosen one is a chip, shown chosen.
        const chosen = splitTriggerText(field.value);
        const chosenKeys = chosen.map(triggerKey);
        chosen.forEach(word => {
          if (!offered.some(item => triggerKey(item) === triggerKey(word))) offered.push(word);
        });
        const extras = [];
        const extraKeys = [];
        chosen.forEach((word, index) => {
          const key = chosenKeys[index];
          if (holdsPhrase(held, key) || leadKeys.concat(extraKeys).some(other => holdsPhrase(other, key))) return;
          extras.push(word);
          extraKeys.push(key);
        });
        const sent = document.createElement('div');
        sent.className = 'ltrig-sent';
        sent.textContent = 'sent: ' + joinTriggers(lead.concat(extras), text || '‹incoming prompt›');
        sent.title = 'The trigger of each selected LoRA, then the chosen phrases, go word for word in front of ' +
          'the prompt when it renders (after the prompt edit and translation).';
        // Once a run has shown the real sent prompt, this guess would compete with it.
        sent.hidden = !!state.element.querySelector('.nsent');
        box.appendChild(sent);
        const chips = document.createElement('div');
        chips.className = 'ltrig-chips';
        entries.forEach(entry => {
          const word = primaryTrigger(entry);
          if (!word) return;
          const chip = document.createElement('span');
          chip.className = 'ltrig-chip ltrig-auto';
          chip.textContent = '✓ ' + word;
          chip.title = 'Automatic trigger of ' + (entry.title || entry.file) + ': it leads every prompt this LoRA renders' +
            (holdsPhrase(held, triggerKey(word)) ? ' (the prompt already holds it, so it is not added twice)' : '');
          chips.appendChild(chip);
        });
        offered.slice(0, 12).forEach(word => {
          const on = chosenKeys.includes(triggerKey(word));
          const chip = document.createElement('button');
          chip.type = 'button';
          chip.className = 'ltrig-chip' + (on ? ' ltrig-on' : '');
          chip.textContent = (on ? '✓ ' : '+ ') + word;
          chip.title = on ? 'Chosen: goes word for word right after the automatic trigger. Click to remove it.'
            : 'Put "' + word + '" word for word right after the automatic trigger';
          chip.setAttribute('aria-pressed', on ? 'true' : 'false');
          chip.addEventListener('click', event => {
            event.preventDefault(); event.stopPropagation();
            const key = triggerKey(word);
            const current = splitTriggerText(field.value);
            const next = current.some(item => triggerKey(item) === key)
              ? current.filter(item => triggerKey(item) !== key) : current.concat([word]);
            field.value = next.join(' | ');
            field.dispatchEvent(new Event('input', {bubbles: true}));
            field.dispatchEvent(new Event('change', {bubbles: true}));
            paintTriggers(state);
          });
          chips.appendChild(chip);
        });
        const edit = document.createElement('button');
        edit.type = 'button';
        edit.className = 'ltrig-chip ltrig-edit';
        edit.textContent = '✎';
        edit.title = state.triggerFieldShown ? 'Hide the trigger phrase field'
          : 'Type trigger phrases of your own, separated by |';
        edit.addEventListener('click', event => {
          event.preventDefault(); event.stopPropagation();
          state.triggerFieldShown = !state.triggerFieldShown;
          paintTriggers(state);
        });
        chips.appendChild(edit);
        box.appendChild(chips);
        return;
      }
      // A node without the `lora_trigger_text` field: the former behaviour.
      const folded = text.toLowerCase();
      const extras = offered.filter(word => !folded.includes(word.toLowerCase()));
      const sent = document.createElement('div');
      sent.className = 'ltrig-sent';
      sent.textContent = 'sent: ' + joinTriggers(lead, text || '‹incoming prompt›');
      sent.title = lead.length ? 'Trigger words of the selected LoRAs are put in front of the prompt when it renders.'
        : 'The prompt already holds the trigger words of the selected LoRAs.';
      box.appendChild(sent);
      if (extras.length) {
        const chips = document.createElement('div');
        chips.className = 'ltrig-chips';
        extras.slice(0, 8).forEach(word => {
          const chip = document.createElement('button');
          chip.type = 'button';
          chip.className = 'ltrig-chip';
          chip.textContent = '+ ' + word;
          chip.title = 'Append "' + word + '" to the prompt';
          chip.addEventListener('click', event => {
            event.preventDefault(); event.stopPropagation();
            const current = String(prompt.value || '').trim();
            prompt.value = current ? current.replace(/[,\s]*$/, '') + ', ' + word : word;
            prompt.dispatchEvent(new Event('input', {bubbles: true}));
            prompt.dispatchEvent(new Event('change', {bubbles: true}));
          });
          chips.appendChild(chip);
        });
        box.appendChild(chips);
      }
    }

    function setNote(note, text) {
      note.textContent = text ? '⏳ ' + text : '';
      note.title = text || '';
      note.hidden = !text;
    }

    function enhanceAll() {
      canvas.querySelectorAll('.drawflow-node[id^="node-"]').forEach(enhance);
    }

    let queued = false;
    function schedule() {
      if (queued) return;
      queued = true;
      setTimeout(() => { queued = false; enhanceAll(); }, 30);
    }
    new MutationObserver(records => {
      for (const record of records) {
        for (const added of record.addedNodes) {
          if (added.nodeType === 1 && (added.matches('.drawflow-node') || added.querySelector && added.querySelector('.drawflow-node'))) {
            schedule(); return;
          }
        }
      }
    }).observe(canvas, {childList: true, subtree: true});
    // A checkpoint change changes which LoRAs fit and where they are ready.
    canvas.addEventListener('change', event => {
      const control = event.target;
      if (!control || !control.dataset || control.dataset.param !== 'checkpoint') return;
      const element = control.closest('.drawflow-node');
      if (element && element._lstack) render(element._lstack);
    });
    schedule();
    if (entities() && entities().loadModels) {
      ['image', 'video'].forEach(service => entities().loadModels(service)
        .then(data => { if (data && !catalogues.has(service)) catalogues.set(service, data); })
        .catch(() => {}));
    }

    return {refresh: enhanceAll};
  }

  global.AINodeLoraStack = Object.freeze({
    install, parseTags, toTags, resolveFile, readiness, familiesMatch, loraFits, stem, clampWeight,
    filterBody, familyMismatch, familySwap, civitaiModel, effectiveCheckpoint,
    _setCatalogue: (service, data) => catalogues.set(service, data),
    MAX_SLOTS, MIN_WEIGHT, MAX_WEIGHT, DEFAULT_WEIGHT
  });
})(typeof window !== 'undefined' ? window : globalThis);
