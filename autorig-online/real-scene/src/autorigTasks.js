import { assertSelfContainedGlb, sha256Hex } from './autorig/viewer-v3-contract.js';

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const maxBytes = 128 * 1024 * 1024;
const taskHosts = new Set(['autorig.online', 'www.autorig.online']);

function taskId(value) {
  const raw = value.trim();
  if (uuid.test(raw)) return raw.toLowerCase();
  let url;
  try {
    url = new URL(raw, location.origin);
  } catch {
    return null;
  }
  if (url.origin !== location.origin && !(url.protocol === 'https:' && taskHosts.has(url.host))) return null;
  const parts = url.pathname.split('/').filter(Boolean);
  let id;
  if (parts.length === 1 && ['task', 'viewer'].includes(parts[0])) id = url.searchParams.get('id');
  else if (parts[0] === 'viewer' && parts.length === 2) id = parts[1];
  else if (parts.at(-1) === 'viewer') id = parts.at(-2);
  return id && uuid.test(id) ? id.toLowerCase() : null;
}

function request(path, signal, method = 'GET') {
  return fetch(path, { method, signal, cache: 'no-store', credentials: 'same-origin', mode: 'same-origin' });
}

async function loadTask(id, signal) {
  // The manifest and legacy-viewer routes each enforce task visibility on
  // the AutoRig server. Opening the V3 task state endpoint can trigger a rerig.
  const root = '/api/v3/task/' + id;
  const response = await request(root + '/manifest', signal);
  if ([401, 403, 404].includes(response.status)) {
    throw new Error('Task unavailable. Check the ID and sign in to the AutoRig account that owns it.');
  }
  if (!response.ok) throw new Error('AutoRig could not open this task (HTTP ' + response.status + ').');
  const manifest = await response.json().catch(() => null);
  if (manifest?.task_id !== id) throw new Error('Open Real Scene on AutoRig to access your existing tasks.');
  const candidates = [];
  for (const [kind, label] of [['deformation_clip', 'Animation preview'], ['skinned_model', 'Skinned character']]) {
    const artifact = manifest.artifacts?.find(item => item.type === kind);
    if (!artifact || !artifact.name || !artifact.url) continue;
    const path = root + '/artifact/' + encodeURIComponent(artifact.name);
    if (new URL(artifact.url, location.origin).href !== new URL(path, location.origin).href) continue;
    candidates.push({ path, label, key: kind, hash: artifact.sha256, size: artifact.bytes });
  }

  const files = '/api/task-viewer/' + id + '/files/task/';
  const [rig, source, card] = await Promise.allSettled([
    request(files + 'rig/rigged.glb', signal, 'HEAD'),
    request(files + 'proj/model.glb', signal, 'HEAD'),
    request(files + 'card/card.json', signal).then(res => res.ok ? res.json() : null),
  ]);
  signal.throwIfAborted();
  if (rig.value?.ok) {
    candidates.push({ path: files + 'rig/rigged.glb', key: 'rigged', label: 'Viewer rig',
      size: Number(rig.value.headers.get('content-length')) });
  }
  if (source.value?.ok) {
    candidates.push({ path: files + 'proj/model.glb', key: 'prepared', label: 'Prepared model',
      size: Number(source.value.headers.get('content-length')) });
  }
  const name = String(card.value?.name || 'AutoRig ' + id.slice(0, 8)).trim();
  return { name, candidates };
}

async function readModel(artifact, title, signal) {
  const response = await request(artifact.path, signal);
  if (!response.ok) throw new Error('This GLB is unavailable. Refresh the task and choose a ready model.');
  if (Number(response.headers.get('content-length')) > maxBytes) {
    throw new Error('This model exceeds the 128 MB viewer limit. Import the downloaded GLB from your computer.');
  }
  const buffer = await response.arrayBuffer();
  if (artifact.hash && await sha256Hex(buffer) !== artifact.hash.toLowerCase()) {
    throw new Error('The model changed on AutoRig. Refresh the task before importing.');
  }
  const gltf = assertSelfContainedGlb(buffer);
  if (!gltf.meshes?.length) throw new Error('This file contains motion only. Choose a skinned character or viewer rig.');
  const slug = title.replace(/[<>:"/\\|?*]+/g, '-').trim().slice(0, 95) || 'AutoRig';
  return new File([buffer], slug + '-' + artifact.key + '.glb', { type: 'model/gltf-binary' });
}

const markup = `
  <style>
    .rs-autorig-task {width:min(475px,calc(100vw - 30px));margin:auto;border:1px solid #44454d;
      box-shadow:0 18px 62px #0009;border-radius:12px;background:var(--panel,#1c1d21);
      color:var(--text,#ececef);padding:20px;font-size:13px;overflow:auto}
    .rs-autorig-task::backdrop{background:#08090d99}
    .rs-autorig-task [hidden] {display:none!important}
    .rs-autorig-task h2 {margin:0;font-size:17px;font-weight:600;letter-spacing:-.25px}
    .rs-autorig-task .ar-top,.rs-autorig-task .ar-row,.rs-autorig-task .ar-actions,
      .rs-autorig-task .ar-links{display:flex;align-items:center;gap:8px}
    .rs-autorig-task .ar-top{justify-content:space-between;margin-bottom:15px}
    .rs-autorig-task .ar-x{font-size:21px;line-height:1;color:#b5b6bc}
    .rs-autorig-task label{display:block;color:#bcbfc8;margin:0 0 7px}
    .rs-autorig-task input,.rs-autorig-task select{width:100%;height:35px;padding:5px 9px}
    .rs-autorig-task button:not(.ar-x){min-height:35px;padding:6px 13px}
    .rs-autorig-task .ar-status{font-size:12px;color:#a9acb8;line-height:1.45;margin:12px 0 0;overflow-wrap:anywhere}
    .rs-autorig-task .ar-status[data-error=true]{color:#f5a599}
    .rs-autorig-task .ar-actions{justify-content:flex-end;border-top:1px solid var(--edge,#34363c);padding-top:15px;margin-top:17px}
    .rs-autorig-task .ar-links{flex-wrap:wrap;font-size:12px;gap:13px;margin-top:16px}
    .rs-autorig-task a{color:#ffc48e;display:flex;gap:4px;align-items:center}
    .rs-autorig-task a:hover{color:#ffd2a6;background:none;text-decoration:underline}
    .rs-autorig-task .ar-name{font-weight:600;overflow-wrap:anywhere;margin:17px 0 8px}
  </style>
  <div class="ar-top"><h2 id="rs-ar-title">Import from AutoRig</h2>
    <button class="square ar-x" type="button" aria-label="Close">×</button></div>
  <form>
    <label for="rs-ar-ref">Task link or ID</label>
    <div class="ar-row"><input id="rs-ar-ref" autocomplete="off" spellcheck="false" placeholder="https://autorig.online/task?id=…" required>
      <button type="submit" class="soft">Find task</button></div>
  </form>
  <div class="ar-status" role="status" aria-live="polite"></div>
  <div class="ar-result" hidden>
    <div class="ar-name"></div>
    <label for="rs-ar-file">Model file</label>
    <select id="rs-ar-file"></select>
  </div>
  <div class="ar-links" hidden>
    <a target="_blank" rel="noopener noreferrer">Open task ↗</a>
    <a target="_blank" rel="noopener noreferrer">Classic viewer ↗</a>
    <a target="_blank" rel="noopener noreferrer">V3 viewer ↗</a>
  </div>
  <div class="ar-actions"><button class="ar-cancel soft" type="button">Cancel</button>
    <button class="ar-import primary" type="button" disabled>Import character</button></div>`;

export function showAutoRigTasks({ onImport }) {
  const previous = document.querySelector('dialog.rs-autorig-task');
  if (previous?.open) return previous;
  const dialog = document.createElement('dialog');
  dialog.className = 'rs-autorig-task';
  dialog.setAttribute('aria-labelledby', 'rs-ar-title');
  dialog.innerHTML = markup;
  document.body.append(dialog);
  const find = selector => dialog.querySelector(selector);
  const input = find('input');
  const submit = find('[type=submit]');
  const choice = find('select');
  const result = find('.ar-result');
  const links = find('.ar-links');
  const status = find('.ar-status');
  const add = find('.ar-import');
  const cancel = find('.ar-cancel');
  const close = find('.ar-x');
  let pending;
  let task;
  let importing = false;

  function message(text, error = false) {
    status.textContent = text;
    status.dataset.error = String(error);
    status.hidden = !text;
  }
  function clear() {
    pending?.abort();
    submit.disabled = false;
    task = null;
    result.hidden = links.hidden = add.disabled = true;
    message('');
  }
  function showLinks(id) {
    const prefix = taskHosts.has(location.hostname) ? '' : 'https://autorig.online';
    const routes = ['/task?id=' + id, '/task?id=' + id + '&classic=1', '/viewer/' + id];
    [...links.querySelectorAll('a')].forEach((link, i) => { link.href = prefix + routes[i]; });
    links.hidden = false;
  }
  input.addEventListener('input', clear);
  find('form').addEventListener('submit', async event => {
    event.preventDefault();
    if (importing) return;
    clear();
    const id = taskId(input.value);
    if (!id) return message('Paste an AutoRig task URL or its complete UUID.', true);
    showLinks(id);
    pending = new AbortController();
    const { signal } = pending;
    submit.disabled = true;
    message('Looking for available models…');
    try {
      const found = await loadTask(id, signal);
      if (signal.aborted) return;
      task = found;
      if (!found.candidates.length) return message('No ready GLB yet. Check the task in AutoRig or refresh later.');
      find('.ar-name').textContent = found.name;
      choice.replaceChildren();
      for (const item of found.candidates) {
        const size = item.size > 0 ? ' · ' + (item.size / 1048576).toFixed(1) + ' MB' : '';
        const option = new Option(item.label + ' · GLB' + size, item.key);
        option.disabled = item.size > maxBytes;
        choice.append(option);
      }
      const available = found.candidates.find(item => !(item.size > maxBytes));
      if (available) choice.value = available.key;
      result.hidden = false;
      add.disabled = !available;
      message(available ? '' : 'These files exceed the 128 MB AutoRig viewer limit. Import a local GLB instead.');
    } catch (error) {
      if (!signal.aborted) message(error.message, true);
    } finally {
      if (!signal.aborted) submit.disabled = false;
    }
  });
  add.addEventListener('click', async () => {
    const artifact = task?.candidates.find(item => item.key === choice.value);
    if (!artifact || importing) return;
    pending = new AbortController();
    const { signal } = pending;
    submit.disabled = add.disabled = choice.disabled = input.disabled = true;
    importing = true;
    try {
      message('Verifying the GLB…');
      const file = await readModel(artifact, task.name, signal);
      if (signal.aborted || !dialog.open) return;
      cancel.disabled = close.disabled = true;
      message('Adding the character…');
      await onImport(file);
      dialog.close();
    } catch (error) {
      if (!signal.aborted) message(error.message, true);
    } finally {
      importing = false;
      cancel.disabled = close.disabled = submit.disabled = add.disabled = choice.disabled = input.disabled = false;
    }
  });
  for (const button of [cancel, close]) button.addEventListener('click', () => dialog.close());
  dialog.addEventListener('cancel', event => { if (cancel.disabled) event.preventDefault(); });
  dialog.addEventListener('close', () => { pending?.abort(); dialog.remove(); }, { once: true });
  dialog.addEventListener('keydown', event => event.stopPropagation());
  message('');
  dialog.showModal();
  input.focus();
  return dialog;
}
