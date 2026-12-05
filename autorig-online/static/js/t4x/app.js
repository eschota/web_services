// AutoRig task page (2026-11-10): one screen - the model, its state, its clips, its downloads.
// Server contract (unchanged): GET /api/task/<id>/v3-view, /downloads-v3 (+ custom export, unlock), /auth/me,
// POST /api/task/create, /api/generate/from-image, /api/task/<id>/purchase-intent, window.autorigFunnel.
import { createViewer } from './viewer.js';

const $ = (id) => document.getElementById(id);
const params = new URLSearchParams(location.search);
const taskId = String(params.get('id') || '').trim().toLowerCase();
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const RUN = /^[0-9a-f]{20}$/;
const PREVIEW = /task4\.html$/.test(location.pathname);
const taskHref = (id) => (PREVIEW ? `${location.pathname}?id=${encodeURIComponent(id)}` : `/task?id=${encodeURIComponent(id)}`);

// The page language is the server's decision (profile, /ru/ url ...; English by default), never the browser's alone
const SRV_LANG = String((window.__AUTORIG_LANG__ && window.__AUTORIG_LANG__.lang) || '').toLowerCase();
const RU = /^\/ru(\/|$)/.test(location.pathname) || SRV_LANG === 'ru';
const T = {
  queued: ['In queue', 'В очереди'], ahead: ['{n} ahead', 'впереди {n}'], next: ['next', 'следующая'],
  loading: ['Loading model', 'Загрузка модели'], ready: ['Rig ready', 'Риг готов'], failed: ['Processing failed', 'Не удалось обработать'],
  missing: ['Task not found', 'Задача не найдена'], rerig: ['Improving the rig', 'Улучшаем риг'], picture: ['Generating the 3D model from the picture', 'Генерация 3D-модели по картинке'],
  s_intake: ['Intake', 'Приём'], s_normalization: ['Normalizing', 'Нормализация'], s_dispatch: ['Queuing', 'Постановка в очередь'],
  s_queued: ['In queue', 'В очереди'], s_starting: ['Starting', 'Запуск'], s_source: ['Reading the model', 'Чтение модели'],
  s_analysis: ['Analysing: category and parts', 'Анализ: категория и части'], s_rig: ['Rigging: bones and weights', 'Риг: кости и веса'],
  s_retarget: ['Animations', 'Анимации'], s_qa: ['Quality check', 'Проверка качества'], s_publish: ['Publishing', 'Публикация'],
  s_generation: ['Generating the model', 'Генерация модели'], s_running: ['Processing', 'Обработка'],
  l_studio: ['Studio', 'Студия'], l_game: ['Game', 'Игра'], l_toon: ['Toon', 'Тун'], l_flat: ['Flat', 'Без света'], l_night: ['Night', 'Ночь'],
  m_pbr: ['Textured', 'Текстуры'], m_clay: ['Clay', 'Глина'], m_weights: ['Weights', 'Веса'], m_bones: ['Bones', 'Кости'],
  replay: ['Replay the rig build', 'Повторить сборку рига'], reset: ['Reset view', 'Сбросить вид'],
  b_new: ['New', 'Новая'], b_share: ['Share', 'Ссылка'], b_download: ['Download', 'Скачать'], signin: ['Sign in', 'Войти'],
  copied: ['Link copied', 'Ссылка скопирована'], uploading: ['Uploading…', 'Загрузка…'],
  pick: ['Pick a 3D model (GLB, FBX, OBJ, ZIP) or a picture', 'Выберите 3D-модель (GLB, FBX, OBJ, ZIP) или картинку'],
  dl_title: ['Download', 'Скачать'], dl_classic: ['Open the download page', 'Открыть страницу скачивания'], dl_notready: ['The rig is not ready yet.', 'Риг ещё не готов.'],
  dl_anim: ['With animations', 'С анимациями'], dl_mixamo: ['Mixamo bone names', 'Имена костей Mixamo'],
  dl_tex: ['Textures inside the file', 'Текстуры внутри файла'],
  dl_tex_hint: ['FBX and BLEND carry the textures inside the file. Untick to get a ZIP: the file plus a “textures” folder. GLB always has them inside.', 'FBX и BLEND содержат текстуры внутри файла. Снимите галочку, чтобы получить ZIP: файл и папку «textures» рядом. В GLB текстуры всегда внутри.'],
  dl_signin: ['Sign in to download', 'Войдите, чтобы скачать'], dl_signin_go: ['Sign in with Google', 'Войти через Google'],
  dl_notowner: ['Only the owner of this task can download it. Upload your own model — it takes a few minutes.', 'Скачать может только владелец задачи. Загрузите свою модель — это несколько минут.'],
  dl_sub: ['Unlimited downloads', 'Безлимитные скачивания'], dl_month: ['/ month', '/ месяц'],
  dl_pack: ['{n} tasks', '{n} задач'], dl_unlock: ['Unlock this task · {n} credits', 'Открыть эту задачу · {n} кредитов'],
  dl_wait: ['Waiting for the payment… the download starts by itself.', 'Ждём оплату… скачивание начнётся само.'],
  dl_queued: ['In the export queue', 'В очереди экспорта'], dl_running: ['Exporting', 'Экспорт'], dl_ready: ['Done', 'Готово'],
  dl_failed: ['Export failed. Try again.', 'Экспорт не удался. Повторите.'], dl_offline: ['Exporters are busy, this can take a few minutes.', 'Экспортёры заняты, это может занять несколько минут.'],
  dl_free: ['Viewing is free. Downloads need a plan.', 'Просмотр бесплатный. Для скачивания нужен тариф.'],
  stats: ['{v} verts · {t} tris · {b} bones', '{v} вершин · {t} треуг. · {b} костей'],
  b_private: ['Make private', 'Сделать приватной'], b_public: ['Private · make public', 'Приватная · сделать публичной'], b_delete: ['Delete the model', 'Удалить модель'],
  own_title: ['Private mode and deleting', 'Приватность и удаление'],
  own_sub: ['Private mode and deleting models are available with the subscription.', 'Приватный режим и удаление моделей доступны только по подписке.'],
  own_public: ['Without it a model stays public: it is shown in the gallery and opens by its link.', 'Без подписки модель остаётся публичной: она видна в галерее и открывается по ссылке.'],
  own_plan: ['Subscription', 'Подписка'], own_wait: ['Waiting for the payment… then the button works.', 'Ждём оплату… после неё кнопка заработает.'],
  now_private: ['Private: only you can see it', 'Приватная: видите только вы'], now_public: ['Public: in the gallery', 'Публичная: видна в галерее'],
  del_ask: ['Delete this model for good? Its files, pages and previews are erased.', 'Удалить модель навсегда? Файлы, страницы и превью будут стёрты.'],
  del_yes: ['Delete for good', 'Удалить навсегда'], del_no: ['Cancel', 'Отмена'], del_undo: ['Undo', 'Вернуть'],
  del_wait: ['Deleting… {n}', 'Удаляем… {n}'], del_busy: ['The model is still being processed.', 'Модель ещё обрабатывается.'],
  lib_title: ['Animation library', 'Библиотека анимаций'], lib_btn: ['Library', 'Библиотека'],
  lib_search: ['Search: walk, dance, punch…', 'Поиск: ходьба, танец, удар…'], lib_empty: ['Nothing found', 'Ничего не найдено'],
  lib_hint: ['Click a clip: it plays on your model at once.', 'Нажмите на клип — он сразу проиграется на вашей модели.'],
  lib_count: ['{n} clips', 'Клипов: {n}'], lib_head: ['Head tilt', 'Наклон головы'], lib_elbows: ['Elbows', 'Локти'],
  lib_speed: ['Speed', 'Скорость'], lib_mirror: ['Mirror', 'Зеркало'], lib_reset: ['Reset', 'Сбросить'],
  lib_add: ['Add to the model', 'Добавить в модель'], lib_added: ['Added: it is now in the downloads', 'Добавлено: клип попадёт в скачивание'],
  lib_owner: ['Only the owner of the task can add clips to the model.', 'Добавлять клипы в модель может только владелец задачи.'],
  lib_inplace: ['In place', 'На месте'], lib_keys: ['↑ ↓ ← → step through the clips', '↑ ↓ ← → — листать клипы'],
  lib_prev: ['Previous clip', 'Предыдущий клип'], lib_next: ['Next clip', 'Следующий клип'],
  lib_err: ['Could not load the clip, try again', 'Не удалось загрузить клип, повторите'],
  save_err: ['Could not save, try again', 'Не удалось сохранить, повторите'],
};
const tr = (k, vars) => {
  let s = (T[k] || [k, k])[RU ? 1 : 0];
  if (vars) for (const [a, b] of Object.entries(vars)) s = s.replace(`{${a}}`, b);
  return s;
};
document.querySelectorAll('[data-t]').forEach((el) => { el.textContent = tr(el.dataset.t); });
document.querySelectorAll('[data-t-title]').forEach((el) => { el.title = tr(el.dataset.tTitle); el.setAttribute('aria-label', el.title); });

const funnel = (ev, data) => { try { window.autorigFunnel && window.autorigFunnel.track(ev, { task_id: taskId, ...data }); } catch (e) { /* ignore */ } };
async function api(path, init) {
  const opt = { credentials: 'same-origin', cache: 'no-store', headers: { Accept: 'application/json' }, ...(init || {}) };
  if (opt.body && typeof opt.body === 'string') opt.headers['Content-Type'] = 'application/json';
  try {
    const r = await fetch(path, opt);
    let body = null;
    try { body = await r.json(); } catch (e) { /* not json */ }
    return { ok: r.ok, status: r.status, body };
  } catch (e) { return { ok: false, status: 0, body: null }; }
}
let toastTimer = 0;
function toast(text, ms = 2600) {
  const el = $('t4-toast');
  el.textContent = text; el.hidden = !text;
  clearTimeout(toastTimer);
  if (text && ms) toastTimer = setTimeout(() => { el.hidden = true; }, ms);
}
const fmtN = (n) => (n >= 1e6 ? `${(n / 1e6).toFixed(2)}M` : n >= 1e3 ? `${Math.round(n / 1e3)}k` : String(n));

// ------------------------------------------------------------------ viewer
const viewer = createViewer($('t4-view'));
window.__t4viewer = viewer;                              // for support and lab checks from the console
let loadingKey = '', modelKey = '', modelBusy = false, lastState = null, manifest = null;

viewer.on('model', (info) => {
  $('t4-stats').textContent = tr('stats', { v: fmtN(info.verts), t: fmtN(info.tris), b: String(info.bones) });
  const box = $('t4-clips');
  box.innerHTML = '';
  if (info.rigged && info.clips.length) {
    const pp = document.createElement('button');
    pp.className = 't4-chipbtn t4-pp'; pp.id = 't4-pp'; pp.textContent = '❚❚'; pp.title = 'Space';
    pp.onclick = () => viewer.togglePause();
    box.appendChild(pp);
    for (const c of info.clips) {
      const b = document.createElement('button');
      b.className = 't4-chipbtn'; b.dataset.clip = c.name; b.textContent = c.name.replace(/_/g, ' ');
      b.onclick = () => { viewer.skip(); viewer.playClip(c.name); };
      box.appendChild(b);
    }
    if (libRun()) {                                       // the animation library (2026-11-19)
      const lb = document.createElement('button');
      lb.className = 't4-chipbtn t4-libbtn'; lb.id = 't4-lib'; lb.textContent = `＋ ${tr('lib_btn')}`;
      lb.onclick = () => { viewer.skip(); openDrawer('lib'); };
      box.appendChild(lb);
    }
  }
  $('t4-dock').hidden = false;
  $('t4-modes').classList.toggle('norig', !info.rigged || !info.bones);
});
viewer.on('clip', ({ name, paused }) => {
  document.querySelectorAll('#t4-clips [data-clip]').forEach((b) => b.classList.toggle('on', b.dataset.clip === name));
  const pp = $('t4-pp');
  if (pp) pp.textContent = paused ? '▶' : '❚❚';
});
$('t4-view').addEventListener('pointerdown', () => viewer.skip());

function setMode(mode) {
  viewer.setMode(mode);
  document.querySelectorAll('#t4-modes [data-mode]').forEach((b) => b.classList.toggle('on', b.dataset.mode === mode));
}
document.querySelectorAll('#t4-modes [data-mode]').forEach((b) => { b.onclick = () => setMode(b.dataset.mode); });
// Looks (owner 2026-11-16): one click = a shader + a light; kept per browser, ?look=<name> opens the page in one
function setLook(name, keep) {
  if (!viewer.setLook(name)) return;
  document.querySelectorAll('#t4-looks [data-look]').forEach((b) => b.classList.toggle('on', b.dataset.look === name));
  if (keep) try { localStorage.setItem('t4_look', name); } catch (e) { /* private mode */ }
}
document.querySelectorAll('#t4-looks [data-look]').forEach((b) => { b.onclick = () => setLook(b.dataset.look, true); });
{
  let look0 = new URLSearchParams(location.search).get('look') || '';
  if (!look0) try { look0 = localStorage.getItem('t4_look') || ''; } catch (e) { /* private mode */ }
  setLook(viewer.looks.includes(look0) ? look0 : 'studio', false);
}
let bonesOn = false;
$('t4-bones').onclick = () => { bonesOn = !bonesOn; viewer.setBones(bonesOn); $('t4-bones').classList.toggle('on', bonesOn); };
$('t4-replay').onclick = () => viewer.replay();
$('t4-reset').onclick = () => viewer.resetView();

function modelOf(v, stamp) {
  if (!v) return null;
  const p = v.params || {};
  const bust = stamp ? `&rr=${encodeURIComponent(stamp)}` : '';
  if (v.kind === 'mt-run' && RUN.test(String(p.run || ''))) {
    return v.rigged
      ? { url: `/api/mt/files/${p.run}/rig/rigged.glb${bust ? `?${bust.slice(1)}` : ''}`, rigged: true, key: `${p.run}:rig:${v.revision || ''}:${stamp || ''}`, rig: `/api/mt/files/${p.run}/rig/rig.json${bust ? `?${bust.slice(1)}` : ''}` }
      : { url: `/api/mt/files/${p.run}/proj/model.glb`, rigged: false, key: `${p.run}:src` };
  }
  if (v.kind === 'legacy') return { url: `/api/task-viewer/${taskId}/files/task/rig/rigged.glb`, rigged: true, key: `legacy:${v.revision || ''}` };
  return null;
}
async function showModel(v, finished, stamp) {
  const m = modelOf(v, stamp);
  const pic = $('t4-picture');
  if (v && v.kind === 'picture' && v.params && /^(https?:\/\/|\/)/.test(String(v.params.picture || ''))) {
    if (pic.dataset.src !== v.params.picture) { pic.dataset.src = v.params.picture; pic.src = v.params.cutout || v.params.picture; }
    pic.hidden = false;
  } else if (m) pic.hidden = true;
  if (!m || m.key === modelKey || modelBusy) return;
  modelBusy = true;
  const seenKey = `t4seen:${m.key}`;
  let seen = false;
  try { seen = sessionStorage.getItem(seenKey) === '1'; } catch (e) { /* private mode */ }
  const reduce = window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches;
  const wasSource = modelKey.endsWith(':src');
  const intro = !m.rigged ? 'none' : (seen || reduce) ? 'none' : (wasSource ? 'full' : 'fast');
  const bar = $('t4-load');
  try {
    if (!viewer.hasModel) { bar.hidden = false; bar.firstElementChild.style.width = '4%'; }
    if (m.rig) {                                          // the rig says where the character faces: the camera stands in front
      const doc = await Promise.race([api(m.rig), new Promise((res) => setTimeout(() => res(null), 2500))]);
      const fa = doc && (doc.forward_axis || (doc.body && doc.body.forward_axis));   // rig.json keeps it at the top level
      if (fa) viewer.setFront(String(fa));
    }
    loadingKey = m.key;
    await viewer.load(m.url, { rigged: m.rigged, intro, onProgress: (f) => {
      bar.firstElementChild.style.width = `${Math.round(4 + f * 96)}%`;
      if (finished) setStatus('work', tr('loading'), `${Math.round(f * 100)}%`, null);
    } });
    if (finished && lastState) { lastStatus = ''; render(lastState); }
    modelKey = m.key;
    try { if (m.rigged) sessionStorage.setItem(seenKey, '1'); } catch (e) { /* private mode */ }
  } catch (e) {
    if (finished && m.rigged) console.warn('model load failed', e);
  } finally { bar.hidden = true; modelBusy = false; }
}

// ------------------------------------------------------------------ state
let timer = 0, fails = 0, lastStatus = '';
function setStatus(kind, title, sub, pct) {
  const el = $('t4-status');
  el.hidden = !title;
  el.dataset.kind = kind;
  $('t4-st-title').textContent = title || '';
  $('t4-st-sub').textContent = sub || '';
  const bar = $('t4-st-bar');
  bar.hidden = pct == null;
  if (pct != null) bar.firstElementChild.style.width = `${Math.max(2, Math.min(100, Math.round(pct * 100)))}%`;
}
function stageText(s) {
  const k = `s_${s.stage_key || ''}`;
  return T[k] ? tr(k) : tr('s_running');
}
function render(s) {
  lastState = s;
  if (typeof s.is_public === 'boolean' && s.is_public !== isPublic) { isPublic = s.is_public; syncOwner(); }
  const status = String(s.status || '');
  const finished = status === 'done' || status === 'needs_review';
  if (!document.getElementById('task-seo-heading') && s.title) $('t4-name').textContent = s.title;
  if (status === 'created') setStatus('work', tr('queued'), s.queue && s.queue.ahead > 0 ? tr('ahead', { n: String(s.queue.ahead) }) : tr('next'), 0.02);
  else if (status === 'processing') {
    const eta = Number(s.eta_s) > 0 ? ` · ~${Math.ceil(Number(s.eta_s) / 60)} min` : '';
    setStatus('work', stageText(s), `${Math.round(Number(s.progress || 0) * 100)}%${eta}`, Number(s.progress || 0));
  } else if (status === 'error') setStatus('fail', tr('failed'), '', null);
  else if (finished) {                                   // done or needs_review: the customer sees a ready rig either way
    setStatus('ok', tr('ready'), '', null); setTimeout(() => { if ($('t4-status').dataset.kind === 'ok') $('t4-status').hidden = true; }, 4000); }
  if (s.viewer && s.viewer.kind === 'picture' && !finished && status !== 'error') setStatus('work', tr('picture'), `${Math.round(Number(s.progress || 0) * 100)}%`, Number(s.progress || 0));
  // the rig is rebuilt with today's pipeline when its version is behind (re-rig on open): say so, then show the new rig
  const rr = (s.rig_version && s.rig_version.rerig) || {};
  const rerigBusy = finished && (rr.state === 'queued' || rr.state === 'running');
  if (rerigBusy) setStatus('work', tr('rerig'), rr.state === 'queued' ? tr('queued') : '', null);
  showModel(s.viewer, finished, rr.state === 'done' ? String(rr.finished_at || rr.version || '') : '');
  if (finished && lastStatus !== status) loadManifest();
  lastStatus = status;
  return (status === 'created' || status === 'processing') ? 2500 : (status === 'error' ? 0 : (rerigBusy ? 6000 : 45000));
}
async function poll() {
  clearTimeout(timer);
  const r = await api(`/api/task/${encodeURIComponent(taskId)}/v3-view`);
  if (r.status === 404) { setStatus('fail', tr('missing'), '', null); return; }
  let next = 0;
  if (r.ok && r.body) { fails = 0; next = render(r.body); } else { fails += 1; next = Math.min(60000, 2000 * 2 ** Math.min(fails, 5)); }
  if (next > 0) timer = setTimeout(poll, next);
}

// ------------------------------------------------------------------ downloads
const TARGETS = [
  { id: 'unity', name: 'Unity', ext: 'FBX' }, { id: 'unreal', name: 'Unreal Engine', ext: 'FBX' },
  { id: 'blender', name: 'Blender', ext: 'BLEND' }, { id: 'glb', name: 'glTF', ext: 'GLB' },
];
let drawerOpen = false, drawerMode = 'dl', pending = null, job = null, payWatch = 0, paywallSeen = false;
let isPublic = true, ownAction = '', delTimer = 0;       // the owner's panel: private mode and delete (below)
const intentSent = new Set();
function el(tag, props, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) { if (k === 'class') n.className = v; else if (k.startsWith('on')) n[k] = v; else if (v != null && v !== false) n.setAttribute(k, v === true ? '' : v); }
  for (const kid of kids) if (kid != null) n.append(kid);
  return n;
}
async function loadManifest() {
  if (!UUID.test(taskId)) return null;
  const r = await api(`/api/task/${encodeURIComponent(taskId)}/downloads-v3`);
  if (r.ok && r.body) {
    manifest = r.body;
    const cat = manifest.category || {};
    if (cat.what && !document.getElementById('task-seo-heading') && !(lastState && lastState.title)) $('t4-name').textContent = cat.what;
    const chip = $('t4-cat');
    chip.hidden = !cat.category || cat.category === 'unknown';
    chip.textContent = cat.category || '';
    syncOwner();
    if (drawerOpen) renderDrawer();
  }
  return manifest;
}
function openDrawer(mode) {
  drawerOpen = true;
  drawerMode = mode === 'own' ? 'own' : mode === 'lib' ? 'lib' : 'dl';
  $('t4-drawer-title').textContent = tr(drawerMode === 'own' ? 'own_title' : drawerMode === 'lib' ? 'lib_title' : 'dl_title');
  $('t4-drawer').hidden = false;
  document.body.classList.add('t4-drawer-open');
  document.body.classList.toggle('t4-lib-open', drawerMode === 'lib');
  renderDrawer();
  loadManifest();
}
function closeDrawer() { drawerOpen = false; $('t4-drawer').hidden = true; document.body.classList.remove('t4-drawer-open', 't4-lib-open'); }
function notifyIntent(target, locked) {
  const k = `${target}:${locked}`;
  if (intentSent.has(k)) return;
  intentSent.add(k);
  api(`/api/task/${encodeURIComponent(taskId)}/purchase-intent`, { method: 'POST', body: JSON.stringify({ source: `t4 ${target}${locked ? ' · paywall' : ' · download'}` }) });
}
function watchPayment() {
  clearInterval(payWatch);
  const check = async () => {
    const m = await loadManifest();
    const a = (m && m.access) || {};
    if (drawerMode === 'own' ? (a.subscription_active || a.admin) : a.allowed) {
      clearInterval(payWatch); payWatch = 0;
      funnel('purchase', { value: Number(m.plan && m.plan.price_usd) || 20, currency: 'USD', props: { plan: 'unlimited_monthly' } });
      renderDrawer();
      if (drawerMode !== 'own' && pending) startExport(pending);
    }
  };
  payWatch = setInterval(check, 5000);
  addEventListener('focus', check, { once: true });
}
function paywall(access, plan) {
  const box = el('div', { class: 't4-pay' });
  if (!paywallSeen) { paywallSeen = true; funnel('paywall_view', { once: access.reason || 'paywall', props: { reason: access.reason || '' } }); }
  if (access.reason === 'signin_required') {
    box.append(el('p', {}, tr('dl_signin')),
      el('a', { class: 't4-btn primary wide', href: plan.login_url, onclick: () => funnel('sign_up_prompt', {}) }, tr('dl_signin_go')));
    return box;
  }
  if (access.reason === 'not_owner') {
    box.append(el('p', {}, tr('dl_notowner')), el('button', { class: 't4-btn primary wide', onclick: () => $('t4-file').click() }, `⬆ ${tr('b_new')}`));
    return box;
  }
  const wait = el('p', { class: 't4-wait', hidden: true }, tr('dl_wait'));
  const price = `$${Number(plan.price_usd).toFixed(plan.price_usd % 1 ? 2 : 0)}`;
  const sub = el('a', { class: 't4-btn primary wide t4-plan', href: plan.checkout_url, target: '_blank', rel: 'noopener',
    onclick: () => { wait.hidden = false; funnel('checkout_start', { props: { plan: 'unlimited_monthly' } }); watchPayment(); } },
    el('b', {}, tr('dl_sub')),
    el('span', {}, plan.offer && plan.offer.active ? el('s', {}, `$${Number(plan.list_price_usd).toFixed(0)}`) : null, ` ${price} ${tr('dl_month')}`));
  box.append(el('p', {}, tr('dl_free')), sub);
  if (plan.pack) {
    box.append(el('a', { class: 't4-btn wide t4-plan', href: plan.pack.checkout_url, target: '_blank', rel: 'noopener',
      onclick: () => { wait.hidden = false; funnel('checkout_start', { props: { plan: 'task_pack' } }); watchPayment(); } },
      el('b', {}, tr('dl_pack', { n: String(plan.pack.tasks) })), el('span', {}, `$${Number(plan.pack.price_usd).toFixed(0)}`)));
  }
  if (access.can_unlock) {
    box.append(el('button', { class: 't4-btn wide', onclick: async (e) => {
      e.currentTarget.disabled = true;
      const r = await api(`/api/task/${encodeURIComponent(taskId)}/unlock-v3`, { method: 'POST', body: '{}' });
      if (r.ok && r.body && r.body.access && r.body.access.allowed) {
        funnel('purchase', { value: 0, currency: 'USD', props: { plan: 'task_unlock' } });
        manifest = r.body; renderDrawer(); if (pending) startExport(pending);
      } else e.currentTarget.disabled = false;
    } }, tr('dl_unlock', { n: String(access.unlock_cost || 10) })));
  }
  box.append(wait);
  return box;
}
// Owner 2026-11-17: the task's owner gets two buttons, «private» and «delete». Both are part of the subscription: without
// one a click opens this panel with the explanation and the plan. PATCH / DELETE /api/my/tasks/<id>, POST …/restore.
function ownerOf() {
  const a = (manifest && manifest.access) || {};
  return { owner: !!(a.owner || a.admin), paid: !!(a.subscription_active || a.admin), signedIn: !!a.signed_in };
}
function syncOwner() {
  const lock = $('t4-private'), del = $('t4-delete');
  const show = ownerOf().owner && UUID.test(taskId);
  lock.hidden = del.hidden = !show;
  document.body.classList.toggle('t4-own-bar', show);
  lock.classList.toggle('on', !isPublic);
  lock.title = tr(isPublic ? 'b_private' : 'b_public');
  lock.setAttribute('aria-label', lock.title);
  lock.setAttribute('aria-pressed', isPublic ? 'false' : 'true');
}
function openOwn(action) { ownAction = action; openDrawer('own'); }
async function togglePrivate() {
  if (isPublic && !ownerOf().paid) { openOwn('private'); return; }
  const r = await api(`/api/my/tasks/${encodeURIComponent(taskId)}`, { method: 'PATCH', body: JSON.stringify({ is_public: !isPublic }) });
  if (r.ok && r.body) { isPublic = r.body.is_public !== false; syncOwner(); toast(tr(isPublic ? 'now_public' : 'now_private')); }
  else if (r.status === 402) openOwn('private');
  else toast(tr('save_err'), 4000);
}
async function doDelete(e) {
  const btn = e.currentTarget;
  btn.disabled = true;
  const base = `/api/my/tasks/${encodeURIComponent(taskId)}`;
  const r = await api(base, { method: 'DELETE' });
  if (!r.ok) {
    const code = r.body && r.body.detail && r.body.detail.error_string;
    if (r.status === 402) { await loadManifest(); renderDrawer(); return; }   // the subscription ended meanwhile
    toast(tr(code === 'task_busy' ? 'del_busy' : 'save_err'), 4000);
    btn.disabled = false;
    return;
  }
  let left = Number(r.body && r.body.undo_seconds) || 10;
  const text = el('p', { class: 't4-muted' });
  const undo = el('button', { class: 't4-btn wide', onclick: async () => {
    clearInterval(delTimer); delTimer = 0;
    const u = await api(`${base}/restore`, { method: 'POST' });
    if (u.ok && u.body) { isPublic = u.body.is_public !== false; syncOwner(); }
    closeDrawer();
  } }, tr('del_undo'));
  const body = $('t4-drawer-body');
  body.innerHTML = '';
  body.append(text, undo);
  const tick = () => {
    text.textContent = tr('del_wait', { n: String(Math.max(0, left)) });
    if (left-- <= 0) { clearInterval(delTimer); location.href = '/my'; }
  };
  delTimer = setInterval(tick, 1000);
  tick();
}
function renderOwn(body) {
  const o = ownerOf(), plan = manifest.plan || {};
  if (o.paid && ownAction === 'private') { closeDrawer(); togglePrivate(); return; }   // paid a moment ago: finish the click
  if (o.paid) {                                           // delete: one confirmation, then the server's undo window
    body.append(el('p', { class: 't4-muted' }, tr('del_ask')),
      el('div', { class: 't4-own' }, el('button', { class: 't4-btn wide danger', onclick: doDelete }, tr('del_yes')),
        el('button', { class: 't4-btn wide', onclick: closeDrawer }, tr('del_no'))));
    return;
  }
  funnel('paywall_view', { once: 'privacy', props: { reason: `privacy_${ownAction}` } });
  const box = el('div', { class: 't4-own' }, el('p', {}, tr('own_sub')), el('p', { class: 't4-muted' }, tr('own_public')));
  if (!o.signedIn) {
    box.append(el('a', { class: 't4-btn primary wide', href: `/auth/login?next=${encodeURIComponent(location.pathname + location.search)}`,
      onclick: () => funnel('sign_up_prompt', {}) }, tr('dl_signin_go')));
  } else if (plan.checkout_url) {
    const wait = el('p', { class: 't4-wait', hidden: true }, tr('own_wait'));
    const price = `$${Number(plan.price_usd).toFixed(plan.price_usd % 1 ? 2 : 0)}`;
    box.append(el('a', { class: 't4-btn primary wide t4-plan', href: String(plan.checkout_url).replace('source=task_download', 'source=task_privacy'), target: '_blank', rel: 'noopener',
      onclick: () => { wait.hidden = false; funnel('checkout_start', { props: { plan: 'unlimited_monthly', reason: `privacy_${ownAction}` } }); watchPayment(); } },
      el('b', {}, tr('own_plan')), el('span', {}, `${price} ${tr('dl_month')}`)), wait);
  }
  body.append(box);
}
function renderDrawer() {
  const body = $('t4-drawer-body');
  if (delTimer) return;                                   // the delete countdown owns the panel
  body.innerHTML = '';
  if (!manifest) { body.append(el('p', { class: 't4-muted' }, '…')); return; }
  if (drawerMode === 'own') { renderOwn(body); return; }
  if (drawerMode === 'lib') { renderLib(body); return; }
  if (!manifest.available && manifest.legacy_url) {       // a task of the old pipeline: its files are on the classic page
    body.append(el('a', { class: 't4-btn primary wide', href: manifest.legacy_url, onclick: () => funnel('download_click', { props: { target: 'classic' } }) }, tr('dl_classic')));
    return;
  }
  if (!manifest.available) { body.append(el('p', { class: 't4-muted' }, tr('dl_notready'))); return; }
  const access = manifest.access || {}, opts = manifest.options || {};
  const grid = el('div', { class: 't4-targets' });
  for (const t of TARGETS) {
    if (opts.targets && !opts.targets.includes(t.id)) continue;
    grid.append(el('button', { class: `t4-target${access.allowed ? '' : ' locked'}`, 'data-target': t.id, onclick: () => chooseTarget(t.id) },
      el('b', {}, t.name), el('span', {}, t.ext)));
  }
  body.append(grid);
  const row = el('div', { class: 't4-opts' });
  if (opts.clips) row.append(el('label', {}, el('input', { type: 'checkbox', id: 't4-o-anim', checked: true }), ` ${tr('dl_anim')}`));
  if (opts.mixamo) row.append(el('label', {}, el('input', { type: 'checkbox', id: 't4-o-mixamo' }), ` ${tr('dl_mixamo')}`));
  if (opts.textures && opts.textures.includes('separate')) row.append(el('label', { title: tr('dl_tex_hint') }, el('input', { type: 'checkbox', id: 't4-o-tex', checked: true }), ` ${tr('dl_tex')}`));
  if (row.childNodes.length) body.append(row);
  if (opts.textures && opts.textures.includes('separate')) body.append(el('p', { class: 't4-muted t4-hint' }, tr('dl_tex_hint')));
  body.append(el('div', { class: 't4-job', id: 't4-job', hidden: true }, el('span', { id: 't4-job-text' }), el('i', {}, el('i', { id: 't4-job-fill' }))));
  if (!access.allowed) body.append(paywall(access, manifest.plan || {}));
  else if (manifest.exporter && !manifest.exporter.online) body.append(el('p', { class: 't4-muted' }, tr('dl_offline')));
  if (job) showJob(job.view);
}
// ------------------------------------------------------------------ animation library (2026-11-19)
// Server: GET /api/mt/runs/<run>/animpick?q&tag&lang (the clips this rig can play), .../<clip>/preview.json?k&<options>
// (the clip retargeted onto this rig, built on request), GET / POST /api/mt/runs/<run>/clips (the owner adds a clip).
const lib = { run: '', q: '', tag: '', doc: null, clip: null, busy: 0, canEdit: null, timer: 0,
  loading: '', opts: { head_pitch_deg: 0, elbows_deg: 0, speed: 1, mirror: false, in_place: true } };
const LIB_DEF = { head_pitch_deg: 0, elbows_deg: 0, speed: 1, mirror: false, in_place: true };
function libRun() { const k = String(loadingKey || modelKey || ''), r = k.split(':')[0]; return RUN.test(r) && /:rig:/.test(k) ? r : ''; }
function libQuery() {
  const o = lib.opts, p = [];
  if (o.head_pitch_deg) p.push(`head_pitch_deg=${o.head_pitch_deg}`);
  if (o.elbows_deg) p.push(`elbows_deg=${o.elbows_deg}`);
  if (o.speed !== 1) p.push(`speed=${o.speed}`);
  if (o.mirror) p.push('mirror=1');
  if (o.in_place === false) p.push('in_place=0');
  return p.join('&');
}
async function libLoad() {
  const run = libRun();
  if (!run) return;
  if (lib.run !== run) { lib.run = run; lib.doc = null; lib.clip = null; lib.canEdit = null; }
  const my = ++lib.busy;
  const qs = `lang=${RU ? 'ru' : 'en'}&limit=1000&q=${encodeURIComponent(lib.q)}&tag=${encodeURIComponent(lib.tag)}`;
  const r = await api(`/api/mt/runs/${run}/animpick?${qs}`);
  if (my !== lib.busy) return;
  if (r.ok && r.body) { lib.doc = r.body; if (drawerOpen && drawerMode === 'lib') renderLibList(); }
  if (lib.canEdit === null) {
    const c = await api(`/api/mt/runs/${run}/clips`);
    lib.canEdit = !!(c.ok && c.body && c.body.can_edit);
    if (drawerOpen && drawerMode === 'lib') renderLibTools();
  }
}
async function libPlay(item) {
  if (!item) return;
  lib.clip = item; lib.loading = item.id;
  libMark(); renderLibTools();
  const q = libQuery();
  const url = `/api/mt/runs/${lib.run}/${item.preview}${q ? `&${q}` : ''}`;
  const my = ++lib.busy;
  const r = await fetch(url, { credentials: 'same-origin' }).then(async (x) => ({ ok: x.ok, status: x.status, body: await x.json().catch(() => null) })).catch(() => ({ ok: false, status: 0, body: null }));
  if (my !== lib.busy) return;
  lib.loading = ''; libMark();
  if (r.status === 409) { await libLoad(); const again = lib.doc && lib.doc.items.find((x) => x.id === item.id); if (again && again.preview !== item.preview) libPlay(again); return; }
  if (!r.ok || !r.body) { toast(tr('lib_err')); return; }
  viewer.previewClip(r.body);
}
function libMark() {
  const box = $('t4-lib-list');
  if (!box) return;
  for (const b of box.children) {
    const on = !!lib.clip && b.dataset.id === lib.clip.id;
    b.classList.toggle('on', on); b.classList.toggle('loading', on && lib.loading === lib.clip.id);
    if (on) b.scrollIntoView({ block: 'nearest' });
  }
}
function libStep(d) {
  const items = (lib.doc && lib.doc.items) || [];
  if (!items.length) return;
  const i = lib.clip ? items.findIndex((x) => x.id === lib.clip.id) : -1;
  const j = i < 0 ? 0 : Math.max(0, Math.min(items.length - 1, i + d));
  if (j !== i) libPlay(items[j]);
}
addEventListener('keydown', (e) => {
  if (!drawerOpen || drawerMode !== 'lib' || e.metaKey || e.ctrlKey || e.altKey) return;
  const t = e.target || {}, tag = (t.tagName || '').toLowerCase(), search = tag === 'input' && t.type === 'search';
  if ((tag === 'input' && !search) || tag === 'textarea') return;
  const d = { ArrowDown: 2, ArrowUp: -2, ArrowRight: 1, ArrowLeft: -1 }[e.key];
  if (d && !(search && Math.abs(d) === 1)) { e.preventDefault(); libStep(d); }
  else if (e.key === 'Enter' && search) { e.preventDefault(); const it = lib.doc && lib.doc.items[0]; if (it) libPlay(it); }
});
function renderLibList() {
  const box = $('t4-lib-list');
  if (!box) return;
  box.innerHTML = '';
  const d = lib.doc;
  const tags = $('t4-lib-tags');
  if (tags && d) {
    tags.innerHTML = '';
    for (const t of d.tags || []) {
      if (!t.count) continue;
      const on = (lib.tag || 'all') === t.id;
      tags.append(el('button', { class: `t4-tag${on ? ' on' : ''}`, type: 'button', onclick: () => { lib.tag = t.id === 'all' ? '' : t.id; libLoad(); } }, `${t.label} ${t.count}`));
    }
    if (lib.q || lib.tag) tags.append(el('span', { class: 't4-libcount' }, tr('lib_count').replace('{n}', d.total)));
  }
  if (!d) { box.append(el('p', { class: 't4-muted' }, '…')); return; }
  if (!d.items.length) { box.append(el('p', { class: 't4-muted' }, tr('lib_empty'))); return; }
  for (const it of d.items) {
    const on = lib.clip && lib.clip.id === it.id;
    const b = el('button', { class: `t4-libitem${on ? ' on' : ''}`, type: 'button', title: it.label || it.name, onclick: () => libPlay(it) },
      el('b', {}, it.label || it.name), el('span', {}, `${Number(it.duration).toFixed(1)}s`));
    b.dataset.id = it.id;
    box.append(b);
  }
}
function libSlider(key, label, min, max, step, fmt) {
  const out = el('span', {}, fmt(lib.opts[key]));
  const input = el('input', { type: 'range', min: String(min), max: String(max), step: String(step), value: String(lib.opts[key]) });
  input.oninput = () => {
    lib.opts[key] = Number(input.value); out.textContent = fmt(lib.opts[key]);
    clearTimeout(lib.timer);
    lib.timer = setTimeout(() => libPlay(lib.clip), 220);
  };
  input.ondblclick = () => { input.value = String(LIB_DEF[key]); input.oninput(); };
  return el('label', { class: 't4-slider' }, el('i', {}, label), input, out);
}
function renderLibTools() {
  const box = $('t4-lib-tools');
  if (!box) return;
  box.innerHTML = '';
  if (!lib.clip) { box.append(el('p', { class: 't4-muted' }, tr('lib_hint')), el('p', { class: 't4-muted t4-keys' }, tr('lib_keys'))); return; }
  const deg = (x) => `${x > 0 ? '+' : ''}${x}°`;
  box.append(el('div', { class: 't4-libhead' },
    el('button', { class: 't4-nav', type: 'button', title: tr('lib_prev'), 'aria-label': tr('lib_prev'), onclick: () => libStep(-1) }, '‹'),
    el('b', { class: 't4-libname', title: lib.clip.label || lib.clip.name }, lib.clip.label || lib.clip.name),
    el('span', { class: 't4-libdur' }, `${Number(lib.clip.duration).toFixed(1)}s`),
    el('button', { class: 't4-nav', type: 'button', title: tr('lib_next'), 'aria-label': tr('lib_next'), onclick: () => libStep(1) }, '›')));
  if (lib.doc && lib.doc.category === 'humanoid') {
    box.append(libSlider('head_pitch_deg', tr('lib_head'), -30, 30, 1, deg), libSlider('elbows_deg', tr('lib_elbows'), -30, 30, 1, deg));
  }
  box.append(libSlider('speed', tr('lib_speed'), 0.5, 2, 0.05, (x) => `×${x.toFixed(2)}`));
  const mir = el('input', { type: 'checkbox', checked: lib.opts.mirror });
  mir.onchange = () => { lib.opts.mirror = mir.checked; libPlay(lib.clip); };
  const inp = el('input', { type: 'checkbox', checked: lib.opts.in_place !== false });
  inp.onchange = () => { lib.opts.in_place = inp.checked; libPlay(lib.clip); };
  const reset = el('button', { class: 't4-btn', type: 'button', onclick: () => { lib.opts = { ...LIB_DEF }; renderLibTools(); libPlay(lib.clip); } }, tr('lib_reset'));
  box.append(el('div', { class: 't4-opts' }, el('label', {}, mir, ` ${tr('lib_mirror')}`), el('label', {}, inp, ` ${tr('lib_inplace')}`), reset));
  if (lib.canEdit) {
    box.append(el('button', { class: 't4-btn primary wide', type: 'button', onclick: async (e) => {
      const btn = e.currentTarget; btn.disabled = true;
      const o = {};
      for (const [k, v] of Object.entries(lib.opts)) if (v !== LIB_DEF[k]) o[k] = v;
      const r = await api(`/api/mt/runs/${lib.run}/clips`, { method: 'POST', body: JSON.stringify({ add: [lib.clip.id], options: o }) });
      btn.disabled = false;
      toast(r.ok ? tr('lib_added') : ((r.body && r.body.detail && (r.body.detail.message_string || r.body.detail.error_string)) || tr('save_err')));
      if (r.ok) poll();
    } }, tr('lib_add')));
  } else if (lib.canEdit === false) box.append(el('p', { class: 't4-muted t4-hint' }, tr('lib_owner')));
}
function renderLib(body) {
  const search = el('input', { class: 't4-search', type: 'search', placeholder: tr('lib_search'), value: lib.q, autocomplete: 'off' });
  let st = 0;
  search.oninput = () => { lib.q = search.value.trim(); clearTimeout(st); st = setTimeout(libLoad, 180); };
  body.append(search, el('div', { class: 't4-tags', id: 't4-lib-tags' }), el('div', { class: 't4-liblist', id: 't4-lib-list' }), el('div', { class: 't4-libtools', id: 't4-lib-tools' }));
  renderLibList(); renderLibTools();
  if (!lib.doc || lib.run !== libRun()) libLoad();
  setTimeout(() => search.focus(), 30);
}
function showJob(view) {
  const box = $('t4-job');
  if (!box) return;
  box.hidden = false;
  const failed = view.state === 'failed';
  box.classList.toggle('failed', failed);
  const pct = Math.round(Math.max(0, Math.min(1, Number(view.progress || 0))) * 100);
  $('t4-job-fill').style.width = `${failed || view.state === 'ready' ? 100 : Math.max(3, pct)}%`;
  $('t4-job-text').textContent = failed ? tr('dl_failed') : view.state === 'ready' ? tr('dl_ready') : view.state === 'queued' ? tr('dl_queued') : `${tr('dl_running')} ${pct}%`;
}
function chooseTarget(target) {
  if (!manifest) return;
  const anim = $('t4-o-anim'), mix = $('t4-o-mixamo'), tex = $('t4-o-tex');
  const req = { target, clips: anim && !anim.checked ? [] : 'all', mesh: true, mixamo: !!(mix && mix.checked), textures: tex && !tex.checked ? 'separate' : 'embedded' };
  const locked = !(manifest.access && manifest.access.allowed);
  notifyIntent(target, locked);
  funnel('download_click', { props: { target, ...(locked ? { locked: true } : {}) } });
  if (locked) {
    pending = req;
    const pay = document.querySelector('.t4-pay');
    if (pay) { pay.classList.remove('pulse'); void pay.offsetWidth; pay.classList.add('pulse'); pay.scrollIntoView({ block: 'nearest', behavior: 'smooth' }); }
    return;
  }
  startExport(req);
}
async function startExport(req) {
  pending = null;
  if (job) clearTimeout(job.timer);
  job = { req, view: { state: 'queued', progress: 0.02 }, timer: 0 };
  showJob(job.view);
  const base = `/api/task/${encodeURIComponent(taskId)}`;
  let fmt = null;
  const mine = job;
  const step = async (first) => {
    if (job !== mine) return;
    const r = first ? await api(`${base}/downloads-v3-custom`, { method: 'POST', body: JSON.stringify(req) })
      : await api(`${base}/downloads-v3/${encodeURIComponent(fmt)}`);
    if (job !== mine) return;
    if (r.status === 401 || r.status === 402 || r.status === 403) { job = null; pending = req; await loadManifest(); renderDrawer(); return; }
    if (!r.ok || !r.body) {
      mine.errors = (mine.errors || 0) + 1;
      if (first || mine.errors > 5) { mine.view = { state: 'failed' }; showJob(mine.view); return; }
      mine.timer = setTimeout(() => step(false), 3000);
      return;
    }
    mine.errors = 0;
    fmt = r.body.format || fmt;
    mine.view = r.body;
    showJob(r.body);
    if (r.body.state === 'ready' && r.body.url) {
      const a = el('a', { href: r.body.url, download: '', hidden: true });
      document.body.appendChild(a); a.click(); setTimeout(() => a.remove(), 1000);
      return;
    }
    if (r.body.state === 'failed') return;
    mine.timer = setTimeout(() => step(false), 1500);
  };
  step(true);
}
$('t4-dl').onclick = () => (drawerOpen && drawerMode === 'dl' ? closeDrawer() : openDrawer('dl'));
$('t4-drawer-close').onclick = closeDrawer;
$('t4-private').onclick = () => togglePrivate();
$('t4-delete').onclick = () => (drawerOpen && drawerMode === 'own' && ownAction === 'delete' ? closeDrawer() : openOwn('delete'));

// ------------------------------------------------------------------ upload, share, account
const MODEL_EXT = ['glb', 'gltf', 'fbx', 'obj', 'zip'], IMAGE_EXT = ['png', 'jpg', 'jpeg', 'webp'];
let uploading = false;
async function upload(files) {
  if (uploading || !files.length) return;
  const ext = (f) => String(f.name || '').split('.').pop().toLowerCase();
  const model = files.find((f) => MODEL_EXT.includes(ext(f)));
  const image = files.find((f) => IMAGE_EXT.includes(ext(f)));
  if (!model && !image) { toast(tr('pick'), 4000); return; }
  uploading = true;
  toast(tr('uploading'), 0);
  funnel('upload_start', {});
  try {
    const body = new FormData();
    let url = '/api/generate/from-image';
    if (model) { body.append('source', 'upload'); body.append('file', model); body.append('type', 't_pose'); body.append('pipeline', 'v3'); url = '/api/task/create'; }
    else body.append('file', image);
    const resp = await fetch(url, { method: 'POST', body, credentials: 'same-origin' });
    const data = await resp.json().catch(() => ({}));
    if (resp.status === 401) { location.href = '/auth/login'; return; }
    if (resp.status === 402) { location.href = '/buy-credits'; return; }
    if (!resp.ok || !data.task_id) throw new Error((data && data.detail && (data.detail.message_string || (typeof data.detail === 'string' && data.detail))) || `HTTP ${resp.status}`);
    funnel('task_created', { task_id: data.task_id });
    location.href = taskHref(data.task_id);
  } catch (e) { toast(String((e && e.message) || e), 6000); funnel('task_create_failed', {}); } finally { uploading = false; }
}
$('t4-new').onclick = () => $('t4-file').click();
$('t4-file').onchange = () => { const f = Array.from($('t4-file').files || []); $('t4-file').value = ''; upload(f); };
const stage = $('t4-stage');
stage.addEventListener('dragover', (e) => { e.preventDefault(); stage.classList.add('drop'); });
stage.addEventListener('dragleave', () => stage.classList.remove('drop'));
stage.addEventListener('drop', (e) => { e.preventDefault(); stage.classList.remove('drop'); upload(Array.from((e.dataTransfer && e.dataTransfer.files) || [])); });
$('t4-share').onclick = async () => {
  const url = `${location.origin}/task?id=${encodeURIComponent(taskId)}`;
  try { await navigator.clipboard.writeText(url); toast(tr('copied')); } catch (e) { prompt('', url); }
};
api('/auth/me').then((r) => {
  const u = r.body && r.body.authenticated && r.body.user;
  const a = $('t4-user');
  if (u) {
    a.href = '/dashboard'; a.textContent = '';
    if (u.picture) a.append(el('img', { src: u.picture, alt: '', referrerpolicy: 'no-referrer' })); else a.textContent = String(u.name || u.email || '?').slice(0, 1).toUpperCase();
    a.classList.add('in'); a.title = u.name || '';
  } else { a.href = `/auth/login?next=${encodeURIComponent(location.pathname + location.search)}`; a.textContent = tr('signin'); }
});

addEventListener('keydown', (e) => {
  const tag = (e.target && e.target.tagName || '').toLowerCase();
  if (tag === 'input' || tag === 'textarea' || e.metaKey || e.ctrlKey || e.altKey) return;
  if (e.key === ' ') { e.preventDefault(); viewer.skip(); viewer.togglePause(); }
  else if (e.key === '1') setMode('pbr'); else if (e.key === '2') setMode('clay'); else if (e.key === '3') setMode('weights');
  else if (e.key === 'b' || e.key === 'B') $('t4-bones').click();
  else if (e.key === 'd' || e.key === 'D') $('t4-dl').click();
  else if (e.key === 'r' || e.key === 'R') viewer.resetView();
  else if (e.key === 'Escape') closeDrawer();
});

const labGlb = String(params.get('glb') || '');
if (/^\/static\/lab\/[\w.-]+\.glb$/.test(labGlb)) {      // a lab build for review: /task?glb=/static/lab/<name>.glb
  $('t4-name').textContent = labGlb.split('/').pop();
  viewer.load(labGlb, { rigged: true, intro: 'none' }).catch((e) => setStatus('fail', String(e.message || e), '', null));
} else if (!UUID.test(taskId)) setStatus('fail', tr('missing'), '', null);
else {
  poll();
  loadManifest().then(() => { if (params.get('dl') === '1') openDrawer('dl'); });
}
