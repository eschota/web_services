// Real Scene's dope sheet. The scene owns playback and values; this view owns
// only the viewport, transient drag previews and the key selection.
const glyphs = {
  timeline: '<path d="M3 4v16M8 6h12M8 12h8M8 18h12"/><path d="m15 3 3 3-3 3-3-3z" fill="currentColor"/>',
  begin: '<path d="M5 5v14"/><path d="M19 5 8 12l11 7Z" fill="currentColor" stroke="none"/>',
  prev: '<path d="M7 6v12M17 6l-7 6 7 6Z"/>',
  next: '<path d="M17 6v12M7 6l7 6-7 6Z"/>',
  end: '<path d="M19 5v14"/><path d="m5 5 11 7-11 7Z" fill="currentColor" stroke="none"/>',
  play: '<path d="M6 4.5a.9.9 0 0 1 1.4-.8l12 7.5a1 1 0 0 1 0 1.6l-12 7.5a.9.9 0 0 1-1.4-.8Z" fill="currentColor" stroke="none"/>',
  pause: '<path d="M6 5h4v14H6zm8 0h4v14h-4z" fill="currentColor" stroke="none"/>',
  loop: '<path d="m15 3 3 3-3 3M5 12V9a3 3 0 0 1 3-3h10m-9 15-3-3 3-3m10-3v3a3 3 0 0 1-3 3H6"/>',
  auto: '<circle cx="12" cy="12" r="8.5"/><circle cx="12" cy="12" r="4" fill="currentColor" stroke="none"/>',
  add: '<path d="m10 3 9 9-9 9-9-9zM18 3v6m-3-3h6"/>',
  remove: '<path d="m10 3 9 9-9 9-9-9zM15 6h7"/>',
  key: '<path d="m12 4 8 8-8 8-8-8z"/>',
  camera: '<rect x="2.5" y="6" width="13" height="12" rx="2"/><path d="m15.5 10 6-3v10l-6-3z"/>',
  motion: '<circle cx="13" cy="4.5" r="2"/><path d="m3 8 5 2 4-2 4 3 5-2M12 8l-2 6-5 6m5-6 5 1 2 6"/>',
  pose: '<circle cx="12" cy="4.5" r="2"/><path d="M3 8h18M12 8v6l-5 7m5-7 5 7"/>',
  lens: '<circle cx="12" cy="12" r="9"/><path d="m8 3 5 8m7-4H9M4 9l6 10m8 1-5-9M4 17h11M20 15l-6-10"/>',
  model: '<path d="M3 7 12 2l9 5v10l-9 5-9-5zM3 7l9 5 9-5m-9 5v10"/>',
  lights: '<circle cx="12" cy="12" r="4"/><path d="M12 2v3m0 14v3M2 12h3m14 0h3M5 5l2 2m10 10 2 2M5 19l2-2M17 7l2-2"/>',
  curve: '<path d="M3 19C15 19 8 5 21 5"/><circle cx="3" cy="19" r="1.5"/><circle cx="21" cy="5" r="1.5"/>',
  fit: '<path d="M4 5v14M20 5v14M8 12h8m-5-3-3 3 3 3m2-6 3 3-3 3"/>',
  zoom: '<circle cx="10.5" cy="10.5" r="6.5"/><path d="m16 16 5 5m-13-11h5m-2.5-2.5v5"/>',
  chevron: '<path d="m6 9 6 6 6-6"/>',
  clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>'
};

function icon(name) {
  return '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + glyphs[name] + '</svg>';
}

function button(name, glyph, label, text = '') {
  return '<button type="button" class="tl-button tl-' + name + '" data-action="' + name + '" aria-label="' + label + '" title="' + label + '">' +
    icon(glyph) + (text ? '<span>' + text + '</span>' : '') + '</button>';
}

function node(className, parent, tag = 'div') {
  const element = document.createElement(tag);
  element.className = className;
  parent.append(element);
  return element;
}

function trackKind(track) {
  const value = String(track.kind || '') + ' ' + track.name;
  if (/lens|focal|fov/i.test(value)) return 'lens';
  if (/camera|shot/i.test(value)) return 'camera';
  if (/motion|anim|clip|action/i.test(value)) return 'motion';
  if (/pose|character|bone|rig/i.test(value)) return 'pose';
  if (/light|sun|lamp/i.test(value)) return 'lights';
  return 'model';
}

const clamp = (value, min, max) => Math.min(Math.max(value, min), max);
const keyId = (track, frame) => JSON.stringify([track, frame]);
const toKey = ([id, frame]) => ({ id, frame });

function clipLabel(key) {
  const clip = key.value?.clip;
  if (!clip || typeof clip !== 'string') return '';
  const plain = clip.split(/[\\/]/).pop().replace(/\.(glb|gltf|fbx|bvh)$/i, '').replace(/[_-]+/g, ' ');
  if (plain.length > 50) return 'Motion';
  return plain[0]?.toUpperCase() + plain.slice(1);
}

function clock(frame, fps) {
  const elapsed = Math.floor(frame / fps);
  const values = [Math.floor(elapsed / 3600), Math.floor(elapsed / 60) % 60, elapsed % 60, Math.floor(frame % fps)];
  return values.map(n => String(n).padStart(2, '0')).join(':');
}

export function createTimeline(element, callbacks) {
  const root = node('rs-tl', element);
  const controller = new AbortController();
  const on = (target, event, handler, options = {}) => target.addEventListener(event, handler, {
    ...options, signal: controller.signal
  });
  const $ = selector => root.querySelector(selector);
  root.tabIndex = 0;
  root.setAttribute('role', 'region');
  root.setAttribute('aria-label', 'Animation timeline');
  root.innerHTML = [
    '<div class="tl-resize" title="Drag to resize timeline" role="separator" aria-orientation="horizontal"></div>',
    '<div class="tl-toolbar">',
      '<div class="tl-transport">',
        button('begin', 'begin', 'Go to start (Home)'),
        button('prev', 'prev', 'Previous frame (Left arrow)'),
        button('play', 'play', 'Play (Space)'),
        button('next', 'next', 'Next frame (Right arrow)'),
        button('end', 'end', 'Go to end (End)'),
        button('loop', 'loop', 'Loop playback'),
      '</div>',
      '<div class="tl-time">',
        '<div class="tl-numbers"><input class="tl-current" type="number" aria-label="Current frame" title="Current frame"><span>/</span>',
          '<input class="tl-last" type="number" aria-label="Last frame" title="Last frame"></div>',
        '<label class="tl-fps"><select aria-label="Playback frame rate" title="Playback frame rate">' +
          [12, 15, 24, 25, 30, 48, 50, 60, 90, 120].map(n => '<option value="' + n + '">' + n + ' fps</option>').join('') +
        '</select>' + icon('chevron') + '</label>',
      '</div>',
      '<div class="tl-key-controls">',
        button('auto', 'auto', 'Toggle Auto Key', 'Auto Key'),
        button('add', 'add', 'Add or update key at this frame (K)'),
        button('remove', 'remove', 'Delete selected keys (Delete)'),
        '<label class="tl-curve">' + icon('curve') + '<select aria-label="Key interpolation" title="Interpolation of selected keys">',
          '<option value="smooth">Smooth</option><option value="linear">Linear</option><option value="step">Step</option>',
        '</select>' + icon('chevron') + '</label>',
      '</div>',
      '<div class="tl-zoom-tools">' + icon('zoom') + '<input class="tl-zoom" type="range" min="0" max="100" value="0" aria-label="Timeline zoom" title="Zoom timeline (Ctrl + wheel)">' +
        button('fit', 'fit', 'Fit all frames') + '</div>',
    '</div>',
    '<div class="tl-ruler-shell">',
      '<div class="tl-column">' + icon('timeline') + '<span>Timeline</span></div>',
      '<div class="tl-ruler" aria-label="Frame ruler"><div class="tl-ticks"></div><div class="tl-cursor-label"></div></div>',
    '</div>',
    '<div class="tl-body"><div class="tl-lanes"></div></div>',
    '<div class="tl-overlay"><div class="tl-cursor"></div><div class="tl-marquee" hidden></div></div>',
    '<div class="tl-footer"><span class="tl-status"></span><div class="tl-overview"><div class="tl-overview-window"><i data-handle="left"></i><i data-handle="right"></i></div><b></b></div></div>',
  ].join('');

  const ruler = $('.tl-ruler');
  const body = $('.tl-body');
  const lanes = $('.tl-lanes');
  const range = $('.tl-overview');
  const zoom = $('.tl-zoom');
  const current = $('.tl-current');
  const last = $('.tl-last');
  const fps = $('.tl-fps select');
  const curve = $('.tl-curve select');
  const cursor = $('.tl-cursor');
  const cursorLabel = $('.tl-cursor-label');
  const marquee = $('.tl-marquee');
  const menu = node('tl-context', root);
  menu.setAttribute('role', 'menu');
  menu.hidden = true;
  const selection = new Set();
  const keyNodes = new Map();
  const rows = new Map();
  let state = { start: 1, end: 450, frame: 1, fps: 30, tracks: [] };
  let signature = '';
  let span = 449;
  let left = 1;
  let drag = null;
  let lastTap = null;
  let batch = false;
  let frozenView = false;
  let lastPlayState = null;
  const pad = 14;
  const width = () => Math.max(1, ruler.clientWidth - 2 * pad);
  const total = () => Math.max(1, state.end - state.start);
  const secondsPerGrid = () => Math.max(1, Math.round(state.fps));
  const minSpan = () => Math.min(10, total());
  const xAt = frame => pad + (frame - left) * width() / span;
  const frameAt = clientX => clamp(Math.round(left + (clientX - ruler.getBoundingClientRect().left - pad) * span / width()), state.start, state.end);
  const selectedTrack = () => state.tracks.find(t => t.id === state.selectedTrack) || state.tracks[0];
  const selectedKeys = () => Array.from(selection, value => toKey(JSON.parse(value)));
  const keyAt = (id, frame) => state.tracks.find(t => t.id === id)?.keys?.find(k => k.frame === frame);
  const selectionOrCursor = () => {
    if (selection.size) return selectedKeys();
    const track = selectedTrack();
    const frame = Math.round(state.frame);
    return track && keyAt(track.id, frame) ? [{ id: track.id, frame }] : [];
  };
  const findRow = target => target.closest('.tl-row')?._tlTrack;

  function refreshToolbar() {
    const buttons = ['auto', 'loop'];
    for (const name of buttons) {
      const enabled = !!(name === 'auto' ? state.autoKey : state.loop);
      $('.tl-' + name).setAttribute('aria-pressed', String(enabled));
    }
    if (lastPlayState !== !!state.playing) {
      const play = $('.tl-play');
      lastPlayState = !!state.playing;
      play.innerHTML = icon(lastPlayState ? 'pause' : 'play');
      play.title = lastPlayState ? 'Pause (Space)' : 'Play (Space)';
      play.setAttribute('aria-label', play.title);
    }
    current.min = state.start;
    current.max = state.end;
    last.min = state.start + 1;
    if (document.activeElement !== current) current.value = Math.round(state.frame);
    if (document.activeElement !== last) last.value = state.end;
    if (fps.value !== String(state.fps)) {
      if (!Array.from(fps.options).some(o => o.value === String(state.fps))) {
        fps.add(new Option(state.fps + ' fps', String(state.fps)));
      }
      fps.value = state.fps;
    }
    const keys = selectionOrCursor();
    const key = keys[0] && keyAt(keys[0].id, keys[0].frame);
    $('.tl-add').disabled = !selectedTrack();
    $('.tl-remove').disabled = !keys.length;
    curve.disabled = !keys.some(k => rows.get(k.id)?.dataset.kind !== 'motion');
    curve.value = key?.interpolation || 'smooth';
    if (curve.selectedIndex === -1) curve.value = 'smooth';
    $('.tl-status').textContent = selection.size ?
      selection.size + (selection.size === 1 ? ' key selected' : ' keys selected') :
      clock(Math.max(0, Math.round(state.frame) - state.start), state.fps);
  }

  function paintSelection() {
    for (const [id, row] of rows) {
      row.classList.toggle('is-active', id === selectedTrack()?.id);
      const toggle = row.querySelector('.tl-row-key');
      const exists = !!keyAt(id, Math.round(state.frame));
      toggle.classList.toggle('has-key', exists);
      toggle.title = (exists ? 'Remove key' : 'Insert key') + ' at frame ' + Math.round(state.frame);
    }
    for (const [id, key] of keyNodes) {
      key.classList.toggle('is-selected', selection.has(id));
      key.classList.toggle('is-current', key._tlKey.frame === Math.round(state.frame));
    }
    refreshToolbar();
  }

  function drawTicks() {
    const length = width();
    const minStep = 51 * span / length;
    const fps = secondsPerGrid();
    const base = 10 ** Math.floor(Math.log10(Math.max(minStep, 1)));
    const steps = [1, 2, 5, 10, 15, 20, 25, fps, fps * 2, fps * 3, fps * 5, fps * 10,
      base, base * 2, base * 5, base * 10].sort((a, b) => a - b);
    const step = steps.find(n => n >= minStep && (minStep <= fps / 2 || n % fps === 0)) ||
      steps.find(n => n >= minStep) || Math.ceil(minStep);
    const minor = step % 5 === 0 ? step / 5 : step % 3 === 0 ? step / 3 : step % 2 === 0 ? step / 2 : 1;
    const ticks = document.createDocumentFragment();
    const first = Math.max(state.start, Math.ceil(left / minor) * minor);
    function addTick(frame, large) {
      const tick = node('tl-tick' + (large ? ' major' : ''), ticks);
      tick.style.left = xAt(frame) + 'px';
      if (large) tick.textContent = String(Math.round(frame));
    }
    const showEnd = left + span >= state.end - .001;
    if (left <= state.start) addTick(state.start, true);
    for (let f = first; f <= Math.min(state.end, left + span) + .001; f += minor) {
      if (f === state.start || f === state.end) continue;
      const major = Math.abs(f / step - Math.round(f / step)) < .0001;
      if (major && left <= state.start && xAt(f) - xAt(state.start) < 32) continue;
      if (major && showEnd && xAt(state.end) - xAt(f) < 32) continue;
      addTick(f, major);
    }
    if (showEnd) addTick(state.end, true);
    $('.tl-ticks').replaceChildren(ticks);
    root.style.setProperty('--tl-step', length * step / span + 'px');
    root.style.setProperty('--tl-grid-x', xAt(Math.floor(left / step) * step) + 'px');
  }

  function moveCursor() {
    const frame = Math.round(state.frame);
    const px = Math.round(xAt(frame));
    const outside = frame < left - .5 || frame > left + span + .5;
    cursor.hidden = cursorLabel.hidden = outside;
    cursor.style.left = px + 'px';
    cursorLabel.style.left = px + 'px';
    cursorLabel.textContent = frame;
    cursorLabel.style.setProperty('--tl-shift', clamp(px, 17, Math.max(17, ruler.clientWidth - 17)) - px + 'px');
    $('.tl-overview b').style.left = 100 * (frame - state.start) / total() + '%';
  }

  function drawWindow() {
    if (!ruler.clientWidth) return;
    span = clamp(span, minSpan(), total());
    left = clamp(left, state.start, Math.max(state.start, state.end - span));
    const rangeWindow = $('.tl-overview-window');
    rangeWindow.style.left = 100 * (left - state.start) / total() + '%';
    rangeWindow.style.width = 100 * span / total() + '%';
    const maxZoom = Math.log(total() / minSpan());
    zoom.value = maxZoom ? Math.round(Math.log(total() / span) * 100 / maxZoom) : 0;
    zoom.disabled = !maxZoom;
    drawTicks();
    for (const key of keyNodes.values()) {
      const frame = key._tlKey.frame;
      key.style.left = xAt(frame) + 'px';
      key.hidden = frame < left - .5 || frame > left + span + .5;
    }
    for (const row of rows.values()) {
      for (const bar of row.querySelectorAll('.tl-span')) {
        const from = Math.max(0, xAt(bar._from));
        const to = Math.min(ruler.clientWidth, xAt(bar._to));
        bar.style.left = from + 'px';
        bar.style.width = Math.max(1, to - from) + 'px';
        bar.hidden = to <= from;
        bar.classList.toggle('is-short', to - from < 65);
      }
    }
    moveCursor();
  }

  function drawTracks() {
    const savedScroll = body.scrollTop;
    rows.clear();
    keyNodes.clear();
    const next = document.createDocumentFragment();
    for (const track of state.tracks) {
      const kind = trackKind(track);
      const row = node('tl-row tl-kind-' + kind, next);
      row._tlTrack = track.id;
      row.dataset.kind = kind;
      rows.set(track.id, row);
      const label = node('tl-track-name', row, 'button');
      label.type = 'button';
      label.innerHTML = icon(kind);
      const text = node('tl-track-text', label, 'span');
      text.textContent = track.name;
      label.title = track.name;
      const add = node('tl-row-key', row, 'button');
      add.type = 'button';
      add.innerHTML = icon('key');
      add.setAttribute('aria-label', 'Toggle key for ' + track.name);
      const lane = node('tl-lane', row);
      const keys = track.keys || [];
      if (kind === 'motion') {
        for (const [i, key] of keys.entries()) {
          const bar = node('tl-span tl-clip', lane);
          bar._from = key.frame;
          bar._to = keys[i + 1]?.frame ?? state.end;
          node('tl-clip-name', bar, 'span').textContent = clipLabel(key);
        }
      } else if (keys.length >= 2) {
        const bar = node('tl-span', lane);
        const frames = keys.map(key => key.frame);
        bar._from = Math.min(...frames);
        bar._to = Math.max(...frames);
      }
      for (const key of keys) {
        const symbol = node('tl-marker', lane, 'button');
        symbol.type = 'button';
        symbol._tlKey = { id: track.id, frame: key.frame };
        symbol.title = track.name + ' · Frame ' + key.frame + ' · ' + (key.interpolation || 'smooth');
        symbol.setAttribute('aria-label', symbol.title);
        symbol.dataset.mode = key.interpolation || 'smooth';
        keyNodes.set(keyId(track.id, key.frame), symbol);
      }
    }
    if (!state.tracks.length) {
      node('tl-empty', next).textContent = 'Select a camera or object to animate';
    }
    lanes.replaceChildren(next);
    body.scrollTop = savedScroll;
    for (const id of selection) if (!keyNodes.has(id)) selection.delete(id);
    measure();
  }

  function measure() {
    root.style.setProperty('--tl-row-height', clamp(Math.floor(body.clientHeight / 4), 25, 32) + 'px');
    root.style.setProperty('--tl-scrollbar', (body.offsetWidth - body.clientWidth) + 'px');
    drawWindow();
  }

  function update(next) {
    const old = state;
    state = { ...state, ...next };
    if (batch) return;
    if (old.start !== state.start || old.end !== state.end || !signature) {
      const wasFit = span >= old.end - old.start;
      if (wasFit || !signature) {
        left = state.start;
        span = total();
      } else {
        span = Math.min(span, total());
        left = clamp(left, state.start, state.end - span);
      }
    }
    if (!drag && old.selectedTrack !== state.selectedTrack && selection.size &&
        !selectedKeys().some(k => k.id === state.selectedTrack)) selection.clear();
    const nextSignature = JSON.stringify([state.start, state.end, state.fps,
      state.tracks.map(t => [t.id, t.name, t.kind, (t.keys || []).map(k => [k.frame, k.interpolation, k.value?.clip])])]);
    if (signature !== nextSignature) {
      signature = nextSignature;
      drawTracks();
    }
    if (old.selectedTrack !== state.selectedTrack && !drag) {
      const active = rows.get(state.selectedTrack);
      if (active) {
        const y = active.getBoundingClientRect().top - body.getBoundingClientRect().top;
        if (y < 0) body.scrollTop += y;
        else if (y + active.offsetHeight > body.clientHeight) body.scrollTop += y + active.offsetHeight - body.clientHeight;
      }
    }
    const currentFrame = Math.round(state.frame);
    if (state.playing && !drag && !frozenView && span < total() && (currentFrame > left + span || currentFrame < left)) {
      left = currentFrame;
      drawWindow();
    }
    if (!state.playing) frozenView = false;
    moveCursor();
    paintSelection();
  }

  function restoreAfterBatch(action) {
    batch = true;
    try {
      action();
    } finally {
      batch = false;
      update(state);
    }
  }

  function setSelection(keys) {
    selection.clear();
    for (const key of keys) selection.add(keyId(key.id, key.frame));
    paintSelection();
  }

  function addKey(id, frame) {
    if (id === undefined) return;
    callbacks.addKey(id, frame);
    if (keyAt(id, frame)) setSelection([{ id, frame }]);
  }

  function removeKeys() {
    const keys = selectionOrCursor();
    selection.clear();
    restoreAfterBatch(() => {
      for (const key of keys) callbacks.deleteKey(key.id, key.frame);
    });
  }

  function validMove(keys, delta, duplicate) {
    if (!delta) return false;
    const moving = new Set(keys.map(k => keyId(k.id, k.frame)));
    return keys.every(key => {
      const frame = key.frame + delta;
      if (frame < state.start || frame > state.end) return false;
      return !keyAt(key.id, frame) || (!duplicate && moving.has(keyId(key.id, frame)));
    });
  }

  function moveKeys(keys, delta, duplicate) {
    if (!validMove(keys, delta, duplicate)) return;
    const sorted = [...keys].sort((a, b) => delta > 0 ? b.frame - a.frame : a.frame - b.frame);
    restoreAfterBatch(() => {
      for (const { id, frame } of sorted) callbacks.moveKey(id, frame, frame + delta, duplicate);
    });
    setSelection(keys.map(k => ({ id: k.id, frame: k.frame + delta })));
    callbacks.seek(keys[0].frame + delta);
  }

  function duplicateKeys() {
    const keys = selectionOrCursor();
    if (!keys.length) return;
    const selectedFrames = keys.map(key => key.frame);
    const lastFrame = Math.max(...selectedFrames);
    let offset = lastFrame - Math.min(...selectedFrames) + 1;
    while (lastFrame + offset <= state.end && !validMove(keys, offset, true)) offset++;
    if (lastFrame + offset <= state.end) moveKeys(keys, offset, true);
    else {
      offset = -(lastFrame - Math.min(...selectedFrames) + 1);
      while (Math.min(...selectedFrames) + offset >= state.start && !validMove(keys, offset, true)) offset--;
      if (Math.min(...selectedFrames) + offset >= state.start) moveKeys(keys, offset, true);
    }
  }

  function jumpToKey(direction) {
    const track = selectedTrack();
    if (!track?.keys?.length) return;
    const frames = track.keys.map(k => k.frame).filter(frame => (frame - state.frame) * direction > 0);
    if (!frames.length) return;
    const frame = direction === 1 ? Math.min(...frames) : Math.max(...frames);
    if (frame < left || frame > left + span) {
      left = frame - span / 2;
      drawWindow();
    }
    callbacks.seek(frame);
    setSelection([{ id: track.id, frame }]);
  }

  function interpolateKeys(mode) {
    const keys = selectionOrCursor();
    restoreAfterBatch(() => {
      for (const key of keys) {
        if (rows.get(key.id)?.dataset.kind !== 'motion') callbacks.setInterpolation(key.id, key.frame, mode);
      }
    });
  }

  function seek(frame) {
    selection.clear();
    callbacks.seek(clamp(frame, state.start, state.end));
    paintSelection();
  }

  function zoomAt(newSpan, pivot) {
    const next = clamp(newSpan, minSpan(), total());
    left += (pivot - left) * (1 - next / span);
    span = next;
    frozenView = true;
    drawWindow();
  }

  const actions = {
    begin: () => seek(state.start),
    prev: () => seek(Math.round(state.frame) - 1),
    play: () => callbacks.togglePlay(),
    next: () => seek(Math.round(state.frame) + 1),
    end: () => seek(state.end),
    loop: () => callbacks.toggleLoop(),
    auto: () => callbacks.toggleAutoKey(),
    add: () => addKey(selectedTrack()?.id, Math.round(state.frame)),
    remove: removeKeys,
    fit: () => zoomAt(total(), state.start)
  };

  on(root, 'click', event => {
    const action = event.target.closest('[data-action]')?.dataset.action;
    if (action) return actions[action]();
    const id = findRow(event.target);
    if (id === undefined) return;
    if (event.target.closest('.tl-row-key')) {
      selection.clear();
      callbacks.selectTrack(id);
      const frame = Math.round(state.frame);
      if (keyAt(id, frame)) callbacks.deleteKey(id, frame);
      else addKey(id, frame);
    } else if (event.target.closest('.tl-track-name')) {
      setSelection([]);
      callbacks.selectTrack(id);
    } else if (event.detail === 0 && event.target.closest('.tl-marker')) {
      const key = event.target.closest('.tl-marker')._tlKey;
      callbacks.selectTrack(id);
      callbacks.seek(key.frame);
      setSelection([key]);
    }
  });

  on(current, 'change', () => {
    const next = current.valueAsNumber;
    if (Number.isFinite(next)) seek(Math.round(next));
    current.value = Math.round(state.frame);
  });
  on(last, 'change', () => {
    const next = last.valueAsNumber;
    if (Number.isFinite(next)) callbacks.setEnd(Math.max(state.start + 1, Math.round(next)));
    last.value = state.end;
  });
  on(fps, 'change', () => callbacks.setFps(Number(fps.value)));
  on(curve, 'change', () => interpolateKeys(curve.value));
  on(zoom, 'input', () => {
    const factor = Math.pow(total() / minSpan(), Number(zoom.value) / 100);
    zoomAt(total() / factor, clamp(state.frame, left, left + span));
  });

  function startDrag(event, type, extra = {}) {
    event.preventDefault();
    root.focus({ preventScroll: true });
    root.setPointerCapture(event.pointerId);
    drag = { type, pointerId: event.pointerId, startX: event.clientX, startY: event.clientY, ...extra };
    root.dataset.drag = type;
  }

  function showMenu(event) {
    const id = findRow(event.target);
    if (id === undefined || !event.target.closest('.tl-lane')) return;
    event.preventDefault();
    event.stopPropagation();
    const marker = event.target.closest('.tl-marker');
    const frame = marker ? marker._tlKey.frame : frameAt(event.clientX);
    const key = keyAt(id, frame);
    if (key && !selection.has(keyId(id, frame))) setSelection([{ id, frame }]);
    else if (!key) setSelection([]);
    callbacks.selectTrack(id);
    callbacks.seek(frame);
    menu.replaceChildren();
    const item = (text, fn, shortcut = '') => {
      const button = node('tl-menu-item', menu, 'button');
      button.type = 'button';
      button.setAttribute('role', 'menuitem');
      button.textContent = text;
      if (shortcut) node('tl-menu-shortcut', button, 'span').textContent = shortcut;
      button.onclick = () => {
        menu.hidden = true;
        root.focus({ preventScroll: true });
        fn();
      };
    };
    item(key ? 'Update key' : 'Add key', () => addKey(id, frame), 'K');
    if (key) {
      item('Duplicate', duplicateKeys, 'Ctrl D');
      item('Delete', removeKeys, 'Del');
      if (rows.get(id)?.dataset.kind !== 'motion') {
        node('tl-menu-rule', menu);
        for (const mode of ['smooth', 'linear', 'step']) {
          const active = (key.interpolation || 'smooth') === mode;
          item(mode[0].toUpperCase() + mode.slice(1), () => interpolateKeys(mode), active ? '✓' : '');
        }
      }
    }
    menu.hidden = false;
    const area = root.getBoundingClientRect();
    menu.style.left = clamp(event.clientX - area.left, 4, Math.max(4, area.width - menu.offsetWidth - 5)) + 'px';
    menu.style.top = clamp(event.clientY - area.top, 4, Math.max(4, area.height - menu.offsetHeight - 5)) + 'px';
    menu.querySelector('button').focus({ preventScroll: true });
  }
  on(root, 'contextmenu', showMenu);
  on(document, 'pointerdown', event => {
    if (!menu.hidden && !menu.contains(event.target)) menu.hidden = true;
  }, { capture: true });
  on(root, 'focusout', event => {
    if (!root.contains(event.relatedTarget)) menu.hidden = true;
  });

  on(root, 'pointerdown', event => {
    if (drag || event.button > 1 || !event.isPrimary) return;
    if (event.target.closest('.tl-resize')) {
      startDrag(event, 'resize', { height: element.clientHeight });
      return;
    }
    const handle = event.target.closest('[data-handle]')?.dataset.handle;
    if (event.target.closest('.tl-overview')) {
      if (!event.target.closest('.tl-overview-window')) {
        left = state.start + (event.clientX - range.getBoundingClientRect().left) / range.clientWidth * total() - span / 2;
        drawWindow();
      }
      startDrag(event, 'overview', { left, span, handle });
      return;
    }
    if (!event.target.closest('.tl-lane, .tl-ruler')) return;
    if (event.button === 1 || event.altKey && !event.target.closest('.tl-marker')) {
      startDrag(event, 'pan', { left });
      return;
    }
    const id = findRow(event.target);
    const marker = event.target.closest('.tl-marker');
    if (marker) {
      const key = marker._tlKey;
      const signature = keyId(key.id, key.frame);
      if (event.shiftKey && selection.has(signature)) {
        selection.delete(signature);
        paintSelection();
        return;
      }
      if (!event.shiftKey && !selection.has(signature)) selection.clear();
      selection.add(signature);
      startDrag(event, 'keys', {
        keys: selectedKeys(), delta: 0, duplicate: event.ctrlKey || event.metaKey || event.altKey,
        selected: key, preserve: event.shiftKey
      });
      callbacks.selectTrack(id);
      callbacks.seek(key.frame);
      paintSelection();
      return;
    }
    if (id !== undefined && (event.shiftKey || event.ctrlKey || event.metaKey)) {
      startDrag(event, 'box', { previous: Array.from(selection) });
      return;
    }
    startDrag(event, 'scrub', { id });
    if (id !== undefined) callbacks.selectTrack(id);
    seek(frameAt(event.clientX));
  });

  on(root, 'pointermove', event => {
    if (!drag || drag.pointerId !== event.pointerId) return;
    const dx = event.clientX - drag.startX;
    if (drag.type === 'resize') {
      const height = clamp(drag.height + drag.startY - event.clientY, 130, Math.max(130, innerHeight * .66));
      document.documentElement.style.setProperty('--timeline-height', height + 'px');
      element.dispatchEvent(new CustomEvent('timeline-resize', { detail: { height }, bubbles: true }));
    } else if (drag.type === 'scrub') {
      const frame = frameAt(event.clientX);
      if (frame !== Math.round(state.frame)) seek(frame);
    } else if (drag.type === 'pan') {
      left = drag.left - dx * span / width();
      frozenView = true;
      drawWindow();
    } else if (drag.type === 'overview') {
      const delta = dx * total() / range.clientWidth;
      if (drag.handle === 'left') {
        left = clamp(drag.left + delta, state.start, drag.left + drag.span - minSpan());
        span = drag.left + drag.span - left;
      } else if (drag.handle === 'right') {
        span = clamp(drag.span + delta, minSpan(), state.end - drag.left);
      } else {
        left = drag.left + delta;
      }
      frozenView = true;
      drawWindow();
    } else if (drag.type === 'keys') {
      const keyFrames = drag.keys.map(key => key.frame);
      const delta = clamp(Math.round(dx * span / width()),
        state.start - Math.min(...keyFrames), state.end - Math.max(...keyFrames));
      if (drag.delta === delta) return;
      drag.delta = delta;
      const valid = !delta || validMove(drag.keys, delta, drag.duplicate);
      for (const key of drag.keys) {
        const mark = keyNodes.get(keyId(key.id, key.frame));
        if (!mark) continue;
        mark.style.left = xAt(key.frame + delta) + 'px';
        mark.classList.toggle('is-invalid', !valid);
      }
      $('.tl-status').textContent = valid ? (drag.duplicate ? 'Copy' : 'Move') + ' to ' + (drag.selected.frame + delta) : 'Frame occupied';
    } else if (drag.type === 'box') {
      const rect = $('.tl-overlay').getBoundingClientRect();
      const x0 = Math.min(drag.startX, event.clientX);
      const x1 = Math.max(drag.startX, event.clientX);
      const y0 = Math.min(drag.startY, event.clientY);
      const y1 = Math.max(drag.startY, event.clientY);
      marquee.hidden = false;
      Object.assign(marquee.style, {
        left: x0 - rect.left + 'px', top: y0 - rect.top + 'px', width: x1 - x0 + 'px', height: y1 - y0 + 'px'
      });
      selection.clear();
      for (const k of drag.previous) selection.add(k);
      for (const [id, mark] of keyNodes) {
        const box = mark.getBoundingClientRect();
        const x = box.left + box.width / 2;
        const y = box.top + box.height / 2;
        if (!mark.hidden && x >= x0 && x <= x1 && y >= y0 && y <= y1) selection.add(id);
      }
      paintSelection();
    }
  });

  function stopDrag(event) {
    if (!drag || (event.pointerId !== undefined && event.pointerId !== drag.pointerId)) return;
    const lastDrag = drag;
    drag = null;
    delete root.dataset.drag;
    marquee.hidden = true;
    if (root.hasPointerCapture(lastDrag.pointerId)) root.releasePointerCapture(lastDrag.pointerId);
    for (const mark of keyNodes.values()) mark.classList.remove('is-invalid');
    if (lastDrag.type === 'keys' && event.type === 'pointerup') {
      if (lastDrag.delta) moveKeys(lastDrag.keys, lastDrag.delta, lastDrag.duplicate);
      else if (!lastDrag.preserve) setSelection([lastDrag.selected]);
    }
    if (lastDrag.type === 'scrub' && lastDrag.id !== undefined && event.type === 'pointerup' &&
        Math.hypot(event.clientX - lastDrag.startX, event.clientY - lastDrag.startY) < 4) {
      const tap = { id: lastDrag.id, frame: frameAt(event.clientX), time: performance.now() };
      if (lastTap && lastTap.id === tap.id && lastTap.frame === tap.frame && tap.time - lastTap.time < 380) {
        addKey(tap.id, tap.frame);
        lastTap = null;
      } else {
        lastTap = tap;
      }
    } else {
      lastTap = null;
    }
    drawWindow();
    paintSelection();
  }
  on(root, 'pointerup', stopDrag);
  on(root, 'pointercancel', stopDrag);
  on(root, 'lostpointercapture', stopDrag);

  on(root, 'wheel', event => {
    if (!event.target.closest('.tl-lane, .tl-ruler, .tl-overview')) return;
    if (event.ctrlKey || event.metaKey || event.target.closest('.tl-ruler')) {
      event.preventDefault();
      zoomAt(span * Math.exp(event.deltaY * .002), frameAt(event.clientX));
    } else if (event.shiftKey || Math.abs(event.deltaX) > Math.abs(event.deltaY)) {
      event.preventDefault();
      left += (event.deltaX || event.deltaY) * span / width();
      drawWindow();
    }
  }, { passive: false });

  on(root, 'keydown', event => {
    if (!menu.hidden) {
      if (event.key === 'Escape') {
        menu.hidden = true;
        root.focus({ preventScroll: true });
      } else if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
        const items = Array.from(menu.querySelectorAll('button'));
        const index = items.indexOf(document.activeElement) + (event.key === 'ArrowDown' ? 1 : -1);
        items[(index + items.length) % items.length].focus();
        event.preventDefault();
      }
      event.stopPropagation();
      return;
    }
    if (event.target.closest('input, select')) {
      if (event.key === 'Enter') event.target.blur();
      event.stopPropagation();
      return;
    }
    if (event.key === 'Escape') {
      stopDrag(event);
      setSelection([]);
      event.stopPropagation();
      return;
    }
    const code = event.key.toLowerCase();
    const shortcut = { home: 'begin', end: 'end', arrowleft: 'prev', arrowright: 'next', ' ': 'play', k: 'add', delete: 'remove', backspace: 'remove' };
    if ((code === 'arrowleft' || code === 'arrowright') && event.shiftKey) {
      event.preventDefault();
      event.stopPropagation();
      jumpToKey(code === 'arrowleft' ? -1 : 1);
    } else if (code === 'd' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      event.stopPropagation();
      duplicateKeys();
    } else if (Object.hasOwn(shortcut, code) && !event.metaKey && !event.ctrlKey) {
      event.preventDefault();
      event.stopPropagation();
      actions[shortcut[code]]();
    }
  });

  const observer = new ResizeObserver(measure);
  observer.observe(root);
  observer.observe(body);
  update(state);
  return {
    update,
    dispose() {
      controller.abort();
      observer.disconnect();
      drag = null;
      root.remove();
    },
  };
}
