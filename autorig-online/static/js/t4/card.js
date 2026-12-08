// AutoRig task card (owner 2026-12-03): the agent's card of the task in the top-right panel - category, facing and
// transform, mesh composition, source rig - each with its own way to talk to the agent, and a chat under the card.
// Server: GET /api/mt/task-card/<task>, POST /api/mt/task-agent/<task>, /api/mt/runs/<run>/viewer/session (+ /chat).
const params = new URLSearchParams(location.search);
const taskId = String(params.get('id') || '').trim().toLowerCase();
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const SRV = String((window.__AUTORIG_LANG__ && window.__AUTORIG_LANG__.lang) || '').toLowerCase();
const URL_LANG = (/^\/([a-z]{2})(\/|$)/.exec(location.pathname) || [])[1] || '';
const LANG = URL_LANG || SRV || '';
const RU = LANG === 'ru';
const L = {                                              // [en, ru]; other languages come from the agent (card.agent.ui)
  title: ['Task card', 'Карточка задачи'], hide: ['Hide', 'Скрыть'], show: ['Task card', 'Карточка'],
  category: ['Category', 'Категория'], facing: ['Facing and transform', 'Направление и трансформ'],
  mesh: ['Mesh composition', 'Состав меша'], rig: ['Source rig', 'Риг в исходном файле'],
  writing: ['The agent is reading the model…', 'Агент изучает модель…'], facts_only: ['Agent text is not available now — facts only.', 'Текст агента сейчас недоступен — только факты.'],
  pending: ['The card appears when the model is read.', 'Карточка появится, когда модель будет прочитана.'],
  why: ['Evidence', 'На чём основано'], acts: ['What you can do:', 'Что можно сделать:'], ask: ['Ask the agent', 'Спросить агента'],
  wrong_cat: ['Wrong category', 'Категория неверная'], wrong_front: ['Front is wrong', 'Перёд определён неверно'],
  parts: ['Show parts', 'Показать части'], check_rig: ['Check the rig', 'Проверить риг'], keep_rig: ['Use my rig', 'Использовать мой риг'],
  front: ['front', 'перёд'], up: ['up', 'верх'], height: ['height', 'рост'], turned: ['turned', 'повёрнута'], not_turned: ['not turned', 'без поворота'],
  meshes: ['Meshes', 'Меши'], prims: ['Sub-meshes', 'Сабмеши'], verts: ['Vertices', 'Вершины'], tris: ['Triangles', 'Треугольники'], mats: ['Materials', 'Материалы'],
  has_rig: ['has a skeleton', 'есть скелет'], no_rig: ['no skeleton', 'скелета нет'], joints: ['Bones', 'Кости'], clips: ['Clips', 'Клипы'],
  rigged_anew: ['rigged anew by AutoRig', 'риг построен AutoRig заново'], used_for: ['used as a hint for', 'использован как подсказка для'],
  layers: ['Objects and materials', 'Объекты и материалы'], objects: ['Objects', 'Объекты'], materials: ['Materials', 'Материалы'],
  show_objects: ['Show objects', 'Показать объекты'], show_materials: ['Show materials', 'Показать материалы'], layer_off: ['Back to the model', 'Вернуть модель'], obj_hide: ['Hide the object', 'Скрыть объект'], obj_show: ['Show the object', 'Показать объект'],
  by_agent: ['named by the agent', 'названо агентом'], by_file: ['from the file and the analyser', 'из файла и анализатора'],
  motion: ['Cloth and hair animation', 'Анимация тканей и волос'], m_none: ['rigid', 'жёстко'], m_cloth: ['cloth', 'ткань'], m_hair: ['hair', 'волосы'],
  m_now: ['Moving now', 'Сейчас двигается'], m_nothing: ['nothing moves on its own yet', 'пока ничего не двигается само'], m_refused: ['Refused by the quality check', 'Отклонено проверкой качества'],
  m_chains: ['Bone chains in your file', 'Цепочки костей в вашем файле'], m_apply: ['Apply and bake into clips', 'Применить и запечь в клипы'], m_reset: ['Defaults', 'По умолчанию'],
  m_job: ['Building the motion layers…', 'Строю слои движения…'], m_done: ['Done — reload to see the new rig', 'Готово — обновите, чтобы увидеть новый риг'], m_reload: ['Reload the model', 'Обновить модель'],
  m_owner: ['Only the owner of the task can bake this into the clips.', 'Запечь в клипы может только владелец задачи.'],
  m_live: ['Live physics in the viewer', 'Физика в реальном времени'], m_live_note: ['The sliders act at once; «Apply» bakes these values into the downloadable clips.', 'Ползунки действуют сразу; «Применить» запекает эти значения в клипы для скачивания.'], m_failed: ['The job did not start.', 'Задание не запустилось.'],
  cloth_stiffness: ['Cloth stiffness', 'Жёсткость ткани'], cloth_damping: ['Cloth damping', 'Затухание ткани'], cloth_gravity: ['Cloth gravity', 'Гравитация ткани'],
  hair_stiffness: ['Hair stiffness', 'Жёсткость волос'], hair_damping: ['Hair damping', 'Затухание волос'], hair_gravity: ['Hair gravity', 'Гравитация волос'],
  face: ['Face rig', 'Лицевой риг'], f_yes: ['face can be rigged', 'лицо можно заригать'], f_no: ['face cannot be rigged', 'лицо заригать нельзя'], f_unknown: ['face not assessed', 'лицо не оценено'],
  f_done: ['face rig applied', 'лицевой риг применён'], f_body: ['Today the face rig is built for head and bust models; on a whole body it is not available yet.', 'Сейчас лицевой риг строится для моделей головы и бюста; для модели в полный рост он пока недоступен.'],
  f_build: ['Build the face rig', 'Построить лицевой риг'], f_again: ['Build again', 'Построить заново'], f_show: ['Show the face rig', 'Показать лицевой риг'], f_back: ['Back to the body', 'Вернуться к телу'],
  f_building: ['Building the face rig of the head (about a minute)…', 'Строю лицевой риг головы (около минуты)…'], f_failed: ['The face rig was not built', 'Лицевой риг не построен'], f_loading: ['Loading the head…', 'Загружаю голову…'],
  f_ready: ['The head has its own rig beside the body rig: eyes, lids, mouth, {0} expressions, {1} bones, clips: {2}.', 'У головы свой риг рядом с ригом тела: глаза, веки, рот, {0} выражений, {1} костей, клипы: {2}.'],
  f_can: ['The head can get its own face rig beside the body rig (eyes, lids, mouth, expressions).', 'Голове можно построить свой лицевой риг рядом с ригом тела (глаза, веки, рот, эмоции).'], f_owner: ['Only the owner of the task can start it.', 'Запустить может только владелец задачи.'],
  q_motion: ['Explain which parts of my model should move as cloth or hair and why.', 'Объясни, какие части моей модели должны двигаться как ткань или волосы и почему.'],
  q_face: ['I want a face rig (eyes, lids, mouth, expressions) for this model. What is needed?', 'Хочу лицевой риг (глаза, веки, рот, эмоции) для этой модели. Что для этого нужно?'],
  chat_ph: ['Message to the agent…', 'Сообщение агенту…'], send: ['Send', 'Отправить'], thinking: ['The agent is thinking…', 'Агент думает…'],
  limit: ['Too many messages — try a bit later.', 'Слишком много сообщений — попробуйте чуть позже.'], offline: ['The agent is not answering now.', 'Агент сейчас не отвечает.'],
  q_cat: ['Explain why this model got the category "{v}" and what would change with another one.', 'Объясни, почему модель получила категорию «{v}» и что изменится при другой.'],
  q_cat_wrong: ['The category "{v}" is wrong for my model. It is: ', 'Категория «{v}» неверна для моей модели. Это: '],
  q_front: ['Explain how the front ({v}) of my model was decided.', 'Объясни, как был определён перёд моей модели ({v}).'],
  q_front_wrong: ['The front of my model is wrong: the face looks towards ', 'Перёд модели определён неверно: лицо смотрит в сторону '],
  q_mesh: ['List the parts of my model and say which ones could be rigged separately (clothes, accessories).', 'Перечисли части моей модели и скажи, какие можно ригать отдельно (одежда, аксессуары).'],
  q_parts: ['Show the parts of my model.', 'Покажи части моей модели.'],
  q_rig: ['Check my rig: limbs, pose, joints.', 'Проверь мой риг: конечности, поза, суставы.'],
  q_keep: ['My file already has a skeleton ({v} bones). Can you use my own rig instead of a new one?', 'В моём файле уже есть скелет ({v} костей). Можно использовать мой риг вместо нового?'],
};
const PALETTE = ['#e6194b', '#3cb44b', '#4363d8', '#f58231', '#ffe119', '#911eb4', '#42d4f4', '#f032e6', '#bfef45', '#fabed4', '#469990', '#dcbeff',
  '#9a6324', '#fffac8', '#800000', '#aaffc3', '#808000', '#ffd8b1', '#000075', '#a9a9a9'];
const colorOf = (i) => PALETTE[i % PALETTE.length];
const ICON = {
  ask: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M5 5h14v10H10l-5 4z"/></svg>',
  go: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M5 12h13M13 6l6 6-6 6"/></svg>',
  fix: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 20l4-1 11-11-3-3L5 16z"/></svg>',
  eye: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M2 12s3.6-6.5 10-6.5S22 12 22 12s-3.6 6.5-10 6.5S2 12 2 12z"/><circle cx="12" cy="12" r="2.8"/></svg>',
  eyeoff: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M2 12s3.6-6.5 10-6.5S22 12 22 12s-3.6 6.5-10 6.5S2 12 2 12z"/><path d="M4 4l16 16"/></svg>',
};
let UI = {};
const t = (k, v) => String(UI[k] || (L[k] ? L[k][RU ? 1 : 0] : k)).replace('{v}', v == null ? '' : v);
const $ = (id) => document.getElementById(id);
function el(tag, props, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) { if (k === 'class') n.className = v; else if (k.startsWith('on')) n[k] = v; else if (v != null && v !== false) n.setAttribute(k, v === true ? '' : v); }
  for (const kid of kids) if (kid != null && kid !== false) n.append(kid);
  return n;
}
async function api(path, init, token) {
  const opt = { credentials: 'same-origin', cache: 'no-store', headers: { Accept: 'application/json' }, ...(init || {}) };
  if (opt.body) opt.headers['Content-Type'] = 'application/json';
  if (token) opt.headers.Authorization = `Bearer ${token}`;
  try { const r = await fetch(path, opt); let body = null; try { body = await r.json(); } catch (e) { /* not json */ } return { ok: r.ok, status: r.status, body }; }
  catch (e) { return { ok: false, status: 0, body: null }; }
}
const CSS = `
@media (min-width:900px){
#t4-modes:not(.t4-looks){position:fixed;left:8px;top:50%;transform:translateY(-50%);z-index:21;flex-direction:column;align-items:stretch;max-height:calc(100vh - 190px);overflow-x:visible;overflow-y:auto;max-width:none}
#t4-modes .t4-chs,#t4-looks .t4-chs{display:grid;grid-template-columns:repeat(3,1fr);gap:2px;width:0;min-width:100%}
#t4-modes .t4-chs:empty,#t4-looks .t4-chs:empty{display:none}
#t4-modes .t4-chs .t4-ch,#t4-looks .t4-chs .t4-ch{min-width:0;padding:0;height:30px}
#t4-looks{position:fixed;right:8px;top:50%;transform:translateY(-50%);z-index:21;flex-direction:column;align-items:stretch;max-height:calc(100vh - 190px);overflow-x:visible;overflow-y:auto;max-width:none}
html.t4-card-open #t4-looks{right:calc(min(360px, 100vw - 24px) + 20px)}
#t4-modes .t4-chipbtn,#t4-looks .t4-chipbtn{justify-content:center;flex:none;padding:0 9px;height:30px}
#t4-modes,#t4-looks{gap:2px;padding:4px;min-width:96px;box-sizing:border-box}
#t4-looks>i,#t4-looks>.t4-sep,#t4-modes>i{width:auto;height:1px;margin:2px 4px}
}
.t4-card-btn{white-space:nowrap}
.t4-card{position:fixed;top:calc(var(--bar) + 6px);right:12px;z-index:27;width:min(360px,calc(100vw - 24px));max-height:calc(100vh - var(--bar) - 130px);
 display:flex;flex-direction:column;background:var(--panel);border:1px solid var(--line);border-radius:var(--r);backdrop-filter:blur(14px);
 -webkit-backdrop-filter:blur(14px);box-shadow:0 14px 40px rgba(0,0,0,.45);font-size:13px;overflow:hidden}
.t4-card>header{display:flex;align-items:center;gap:8px;padding:10px 12px 8px;border-bottom:1px solid var(--line)}
.t4-card>header b{font-size:14px;flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.t4-card>header button{background:none;border:0;color:var(--dim);cursor:pointer;font:inherit;padding:2px 6px;border-radius:6px}
.t4-card>header button:hover{color:var(--txt);background:rgba(255,255,255,.07)}
.t4-card-body{overflow:auto;padding:4px 12px 8px;flex:1;min-height:0}
.t4-card-sum{color:var(--txt);margin:8px 0 2px;line-height:1.45}
.t4-card-sec{padding:9px 0;border-bottom:1px solid var(--line)}
.t4-card-sec:last-child{border-bottom:0}
.t4-card-sec h4{margin:0 0 5px;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:var(--dim);font-weight:600;display:flex;align-items:center;gap:6px}
.t4-card-sec h4 i{width:7px;height:7px;border-radius:50%;background:var(--acc);flex:none}
.t4-card-sec h4 i.warn{background:var(--warn)}
.t4-card-sec h4.fold{cursor:pointer;user-select:none}
.t4-card-sec h4.fold:hover{color:var(--txt)}
.t4-card-sec h4.fold::after{content:'';margin-left:auto;width:6px;height:6px;border-right:1.6px solid currentColor;border-bottom:1.6px solid currentColor;transform:rotate(45deg);transition:transform .15s;flex:none;margin-right:4px}
.t4-card-sec.shut h4.fold::after{transform:rotate(-45deg)}
.t4-card-sec.shut>:not(h4):not(.t4-card-hint){display:none}
.t4-card-sec.shut h4{margin-bottom:0}
.t4-card-hint{display:none;margin:4px 0 0;font-size:12px;color:var(--dim);cursor:pointer}
.t4-card-hint.warn{color:var(--warn)}
.t4-card-sec.shut>.t4-card-hint{display:block}
.t4-card-chips{display:flex;flex-wrap:wrap;gap:5px;margin:0 0 6px}
.t4-card-chips span{padding:2px 8px;border-radius:999px;background:rgba(255,255,255,.07);border:1px solid var(--line);white-space:nowrap;max-width:100%;overflow:hidden;text-overflow:ellipsis}
.t4-card-chips span.k{color:var(--acc);border-color:color-mix(in srgb,var(--acc) 40%,transparent)}
.t4-card-chips span.w{color:var(--warn);border-color:color-mix(in srgb,var(--warn) 40%,transparent)}
.t4-card-txt{margin:0 0 6px;line-height:1.45;color:var(--txt)}
.t4-card-txt.dim{color:var(--dim)}
.t4-card details{margin:0 0 6px;color:var(--dim)}
.t4-card summary{cursor:pointer;font-size:12px}
.t4-card details div{margin-top:4px;font-size:12px;line-height:1.4;word-break:break-word}
.t4-card-acts{display:flex;flex-wrap:wrap;gap:6px;margin-top:2px}
.t4-card-acts button{display:inline-flex;align-items:center;gap:6px;min-height:30px;padding:5px 11px 5px 9px;border-radius:8px;font:inherit;font-size:12.5px;font-weight:600;
 cursor:pointer;color:var(--txt);background:rgba(255,255,255,.10);border:1px solid rgba(255,255,255,.28);box-shadow:0 1px 0 rgba(255,255,255,.08) inset,0 2px 6px rgba(0,0,0,.35);
 transition:background .12s,border-color .12s,transform .06s}
.t4-card-acts button svg{width:14px;height:14px;stroke-width:2;opacity:.9}
.t4-card-acts button:hover{background:rgba(255,255,255,.18);border-color:rgba(255,255,255,.5)}
.t4-card-acts button:active{transform:translateY(1px)}
.t4-card-acts button:focus-visible{outline:2px solid var(--acc);outline-offset:2px}
.t4-card-acts button.go{background:var(--acc);border-color:var(--acc);color:var(--acc-ink)}
.t4-card-acts button.go:hover{filter:brightness(1.08)}
.t4-card-tune{margin:8px 0;border:1px solid rgba(255,255,255,.14);border-radius:8px;padding:6px 8px}.t4-card-tune summary{cursor:pointer;font-weight:600;font-size:12px;padding:2px 0}.t4-card-tune .t4-card-sl span{flex:1 1 55%;font-size:11px}
.t4-card-acts button.fix{background:color-mix(in srgb,var(--warn) 16%,transparent);border-color:color-mix(in srgb,var(--warn) 70%,transparent);color:var(--warn)}
.t4-card-acts button.fix:hover{background:color-mix(in srgb,var(--warn) 28%,transparent)}
.t4-card-acts-h{font-size:11px;color:var(--dim);margin:6px 0 4px}
.t4-card-list{display:grid;grid-template-columns:1fr 1fr;gap:3px 10px;margin:2px 0 8px}
.t4-card-list div{display:flex;align-items:center;gap:6px;min-width:0;font-size:12px}
.t4-card-list i{width:11px;height:11px;border-radius:3px;flex:none;border:1px solid rgba(255,255,255,.25)}
.t4-card-list span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.t4-card-list em{font-style:normal;color:var(--dim);margin-left:auto;padding-left:4px}
.t4-card-list div.obj{cursor:default;border-radius:5px;padding:1px 2px 1px 3px;margin:-1px -2px -1px -3px}
.t4-card-list div.obj:hover{background:rgba(124,247,212,.13)}
.t4-card-list div.obj.off span,.t4-card-list div.obj.off em,.t4-card-list div.obj.off i{opacity:.4}
.t4-card-list div.obj.off span{text-decoration:line-through}
.t4-card-list button.eye{flex:none;width:20px;height:18px;padding:0;border:0;border-radius:4px;background:none;color:var(--dim);cursor:pointer;display:grid;place-items:center}
.t4-card-list button.eye:hover{color:var(--txt);background:rgba(255,255,255,.1)}
.t4-card-list button.eye svg{width:14px;height:14px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.t4-card-list div.obj.off button.eye{color:#ffb86b}
.t4-card-sub{font-size:11px;color:var(--dim);margin:6px 0 3px;text-transform:uppercase;letter-spacing:.05em}
.t4-card-row{display:flex;align-items:center;gap:8px;margin:0 0 5px;font-size:12.5px}
.t4-card-row i{width:11px;height:11px;border-radius:3px;flex:none}
.t4-card-row span{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.t4-card-row select{background:rgba(0,0,0,.35);color:var(--txt);border:1px solid rgba(255,255,255,.28);border-radius:7px;padding:3px 6px;font:inherit;font-size:12px;cursor:pointer}
.t4-card-row select:disabled{opacity:.6;cursor:default}
.t4-card-sl{display:grid;grid-template-columns:1fr 92px 34px;align-items:center;gap:8px;margin:0 0 4px;font-size:12px}
.t4-card-sl input{width:100%;accent-color:var(--acc);cursor:pointer}
.t4-card-sl b{font-weight:600;text-align:right;font-variant-numeric:tabular-nums}
.t4-card-note{font-size:12px;color:var(--dim);margin:0 0 6px;line-height:1.4}
.t4-card-note.warn{color:var(--warn)}
.t4-card-note.ok{color:var(--acc)}
.t4-card-chat{border-top:1px solid var(--line);padding:8px 10px 10px;display:flex;flex-direction:column;gap:6px;flex:none;max-height:46%}
.t4-card-log{overflow:auto;display:flex;flex-direction:column;gap:6px;max-height:190px}
.t4-card-log:empty{display:none}
.t4-card-msg{padding:6px 9px;border-radius:10px;line-height:1.4;white-space:pre-wrap;word-break:break-word;max-width:92%}
.t4-card-msg.user{align-self:flex-end;background:color-mix(in srgb,var(--acc) 18%,transparent)}
.t4-card-msg.agent{align-self:flex-start;background:rgba(255,255,255,.07)}
.t4-card-msg.note{align-self:center;color:var(--dim);font-size:12px;background:none;padding:0}
.t4-card-msg a{color:var(--acc)}
.t4-card-form{display:flex;gap:6px;align-items:flex-end}
.t4-card-form textarea{flex:1;min-height:34px;max-height:110px;resize:none;background:rgba(0,0,0,.28);border:1px solid var(--line);border-radius:9px;color:var(--txt);font:inherit;padding:7px 9px;outline:none}
.t4-card-form textarea:focus{border-color:var(--acc)}
.t4-card-form button{height:34px;padding:0 12px;border-radius:9px;border:0;background:var(--acc);color:var(--acc-ink);font:inherit;font-weight:600;cursor:pointer}
.t4-card-form button:disabled{opacity:.5;cursor:default}
.t4-card-msg img,.t4-card-msg video{display:block;max-width:100%;max-height:260px;border-radius:8px;margin-top:6px;background:#000}
.t4-card-msg .t4-card-media{display:block;margin-top:4px;font-size:12px}
@media (max-width:760px){.t4-card{left:8px;right:8px;width:auto;max-height:60vh}}
`;
const KEY = `t4card:${taskId}`;
const state = { open: false, card: null, run: null, sess: null, cursor: 0, busy: false, seen: new Set(), poll: 0, cardPoll: 0,
  layers: null, layerOn: null, saved: new Map(), mat: null, plan: null, opts: null, job: 0 };
const mem = { get(k) { try { return JSON.parse(localStorage.getItem(k) || 'null'); } catch (e) { return null; } }, set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); } catch (e) { /* private mode */ } } };
const num = (n) => (n >= 1e6 ? `${(n / 1e6).toFixed(1)}M` : n >= 1e4 ? `${Math.round(n / 1e3)}k` : String(n || 0));

// Every section folds; one with nothing in it yet (no cloth layer, no face rig, no source skeleton) starts folded with
// one line saying why, and unfolds to its controls (owner 2026-12-03). The visitor's own choice holds for the visit.
const folds = {};
function fold(sec, key, empty, hint, warn) {
  const h = sec.querySelector('h4'); if (!h) return sec;
  h.classList.add('fold');
  const hn = el('p', { class: 't4-card-hint' + (warn ? ' warn' : '') }, hint || '');
  h.after(hn);
  sec.classList.toggle('shut', folds[key] != null ? folds[key] : !!empty);
  const flip = () => { const v = !sec.classList.contains('shut'); sec.classList.toggle('shut', v); folds[key] = v; };
  h.onclick = flip; hn.onclick = flip;
  return sec;
}
function section(key, ok, chips, text, why, acts) {
  return el('div', { class: 't4-card-sec', 'data-entity': key },
    el('h4', null, el('i', { class: ok === false ? 'warn' : '' }), t(key)),
    chips.length ? el('div', { class: 't4-card-chips' }, ...chips.map(([s, c]) => el('span', { class: c || '', title: s }, s))) : null,
    text ? el('p', { class: 't4-card-txt' }, text) : null,
    why && why.length ? el('details', null, el('summary', null, t('why')), ...why.filter(Boolean).map((w) => el('div', null, w))) : null,
    el('div', { class: 't4-card-acts-h' }, t('acts')),
    el('div', { class: 't4-card-acts' }, ...acts.map(([label, msg, send, kind]) => {
      const btn = el('button', { type: 'button', class: kind || '', onclick: () => compose(msg, send), title: msg });
      btn.innerHTML = ICON[kind === 'fix' ? 'fix' : kind === 'go' ? 'go' : 'ask'];
      btn.append(label);
      return btn;
    })));
}
// ------------------------------------------------------------------ live cloth and hair (owner 2026-12-03)
// The rig carries its motion layers as bone chains (Sec* bones) with capsules of the body (rig.json secondary.layers[]
// .runtime). Here the chains are solved every frame instead of playing their baked tracks: inertia, gravity, a pull to
// the rest shape (stiffness), links between neighbouring chains of a cloth tube, collisions with the capsules.
// Live tuning (owner 2026-12-03: «вынеси это в настройки, чтобы я мог вживую настроить»): every constraint of the solver
// has a switch or a strength; the values live in this browser (localStorage) and can be copied out as JSON.
// owner's tuned values, 2026-12-03 (chat): the defaults for every model
const TUNE_DEF = { iters: 12, cap: 1, cap_scale: 0.71, cap_soft: 0.17, mid: 0, col: 0, keep: 0.25, link: 0.85, max_turn: 20, tip_free: 0.74, vmax: 0.94, hair_cap_scale: 0.61, smooth: 0.42, inelastic: 0.18, cone: 40, arms: 0, side: 0, inertia: 1 };
const PARAM_DEF = { hair_stiffness: 0.07, hair_damping: 0.09, hair_gravity: 0.32, cloth_gravity: 0.56, cloth_stiffness: 0.86, cloth_damping: 1 };
// a task's own value wins only when it was set for that task (differs from the server's default)
function paramOf(k, d, fallback) { if (d && d.value != null && d.default != null && Number(d.value) !== Number(d.default)) return Number(d.value); return PARAM_DEF[k] != null ? PARAM_DEF[k] : (d && d.value != null ? Number(d.value) : d && d.default != null ? Number(d.default) : fallback); }
const TUNE_SPEC = [   // key, min, max, step, [en, ru]
  ['inertia', 0, 1, 0.01, ['Inertia: 0 = follows the body rigidly, 1 = free in the world', 'Инерция: 0 = жёстко за телом, 1 = свободно в мире']],
  ['max_turn', 1, 90, 1, ['Max bone turn per frame, deg (90 = no limit)', 'Макс. поворот кости за кадр, ° (90 = без лимита)']],
  ['cone', 5, 120, 1, ['Max bend of a joint from rest, deg', 'Макс. изгиб сустава от позы покоя, °']],
  ['inelastic', 0, 1, 0.01, ['Constraints add no speed (1 = none)', 'Ограничения не разгоняют (1 = совсем)']],
  ['smooth', 0, 0.95, 0.01, ['Rotation smoothing', 'Сглаживание поворотов']],
  ['iters', 1, 12, 1, ['Solver passes', 'Проходов решателя']],
  ['cap', 0, 1, 1, ['Body collisions (0 / 1)', 'Столкновения с телом (0 / 1)']],
  ['cap_scale', 0.5, 1.8, 0.01, ['Cloth: limb radius ×', 'Ткань: радиус конечностей ×']],
  ['hair_cap_scale', 0.5, 1.8, 0.01, ['Hair: body radius ×', 'Волосы: радиус тела ×']],
  ['cap_soft', 0.05, 1, 0.01, ['Collision hardness', 'Жёсткость столкновений']],
  ['arms', 0, 1, 1, ['Arms and hands collide too (0 / 1)', 'Столкновения с руками и кистями (0 / 1)']],
  ['side', 0, 1, 1, ['Leave a limb on the side of the last frame (0 / 1)', 'Выход из капсулы со стороны прошлого кадра (0 / 1)']],
  ['mid', 0, 1, 1, ['Collide between bones (0 / 1)', 'Столкновения между костями (0 / 1)']],
  ['col', 0, 1, 1, ['Collide between chains (0 / 1)', 'Столкновения между цепочками (0 / 1)']],
  ['keep', 0, 1.2, 0.01, ['Skirt keeps its radius (0 = off)', 'Юбка держит радиус (0 = выкл)']],
  ['link', 0, 1, 0.01, ['Links between chains', 'Связи между цепочками']],
  ['tip_free', 0, 0.9, 0.01, ['Tips looser than roots', 'Кончики свободнее корней']],
  ['vmax', 0.05, 1.5, 0.01, ['Speed limit', 'Лимит скорости']],
];
const TUNE = (() => { try { return { ...TUNE_DEF, ...(JSON.parse(localStorage.getItem('t4-sim-tune') || '{}')) }; } catch (e) { return { ...TUNE_DEF }; } })();
window.__t4tune = TUNE; window.__t4tuneDef = TUNE_DEF;   // for probes and support from the console
function tuneSave() { try { localStorage.setItem('t4-sim-tune', JSON.stringify(TUNE)); } catch (e) {} }
function tunePanel() {
  const box = el('details', { class: 't4-card-tune' }, el('summary', null, RU ? 'Тонкая настройка симуляции (вживую)' : 'Simulation tuning (live)'));
  const rows = [];
  for (const [k, mn, mx, st, lab] of TUNE_SPEC) {
    const val = el('b', null, String(TUNE[k]));
    const inp = el('input', { type: 'range', min: mn, max: mx, step: st, value: TUNE[k], oninput: (e) => { TUNE[k] = Number(e.target.value); val.textContent = String(TUNE[k]); tuneSave(); } });
    rows.push([k, inp, val]);
    box.append(el('div', { class: 't4-card-sl' }, el('span', null, lab[RU ? 1 : 0]), inp, val));
  }
  const mk = (label, fn) => el('button', { type: 'button', onclick: fn }, label);
  const copy = mk(RU ? 'Скопировать значения' : 'Copy the values', async () => {
    const all = JSON.stringify({ ...TUNE, ...Object.fromEntries(Object.entries(state.opts || {})) });
    try { await navigator.clipboard.writeText(all); copy.textContent = RU ? 'Скопировано' : 'Copied'; } catch (e) { prompt('', all); }
  });
  box.append(el('div', { class: 't4-card-acts' }, copy, mk(RU ? 'Сбросить' : 'Reset', () => { Object.assign(TUNE, TUNE_DEF); tuneSave(); for (const [k, inp, val] of rows) { inp.value = TUNE[k]; val.textContent = String(TUNE[k]); } })));
  box.append(el('p', { class: 't4-card-note' }, RU ? 'Значения действуют сразу и хранятся в этом браузере. «Скопировать» — отправьте их разработчику, они станут значениями по умолчанию.' : 'The values act at once and stay in this browser. Copy them to the developer to make them the defaults.'));
  return box;
}
window.__t4card = { taskId, RU, api, get card() { return state.card; }, get layerOn() { return state.layerOn; }, get faceShown() { return !!state.faceShown; } };   // for js/t4/rigedit.js (the bone edit mode)
import('./rigedit.js?v=20261208a').catch((e) => console.warn('t4 rigedit', e));
import('./faceon.js?v=20261203b').catch((e) => console.warn('t4 faceon', e));
const sim = { on: true, ready: false, layers: [], last: 0, wrapped: false, run: null };
function simParam(kind, name, fallback) {
  const k = `${kind === 'cloth' ? 'cloth' : 'hair'}_${name}`;
  if (state.opts && state.opts[k] != null) return state.opts[k];
  const P = ((state.card || {}).secondary || {}).params || {};
  return paramOf(k, P[k], fallback);
}
async function simInit() {
  const v = window.__t4viewer, I = v && v.internals, c = state.card;
  if (!I || !c || !c.run_id || !I.meshes || !I.meshes.length) return;
  if (sim.run === c.run_id + ':' + ((c.secondary || {}).layers || []).length && sim.ready) return;
  sim.ready = false; sim.layers = [];
  const r = await api(`/api/mt/files/${c.run_id}/rig/rig.json`);
  const layers = (((r.body || {}).secondary || {}).layers || []).filter((l) => l.runtime && (l.runtime.chains || []).length);
  if (!layers.length) { sim.run = c.run_id + ':0'; return; }
  const T = I.THREE, bones = new Map(), inv = new Map();
  for (const m of I.meshes) if (m.isSkinnedMesh && m.skeleton) m.skeleton.bones.forEach((b, i) => { if (!bones.has(b.name)) { bones.set(b.name, b); inv.set(b.name, m.skeleton.boneInverses[i]); } });
  const restLocal = (b) => {                                 // the bone's rest transform under its parent, from the bind pose
    const bi = inv.get(b.name), pi = b.parent && inv.get(b.parent.name);
    if (!bi) return null;
    const mtx = bi.clone().invert();
    if (pi) mtx.premultiply(pi);
    const pos = new T.Vector3(), q = new T.Quaternion(), sc = new T.Vector3();
    mtx.decompose(pos, q, sc);
    return { m: new T.Matrix4().compose(pos, q, new T.Vector3(1, 1, 1)), pos, q };
  };
  const capOf = new Map();                                   // the widest capsule of each bone over all layers: a cloth layer's own list lost the thighs
  for (const l of layers) for (const col of l.runtime.colliders || []) { const o = capOf.get(col.bone); if (!o || Number(col.radius) > Number(o.radius)) capOf.set(col.bone, col); }
  for (const [n, col] of [...capOf]) {                       // one side missing or thin: mirror the other side's radius
    const tw = n.startsWith('Left') ? 'Right' + n.slice(4) : n.startsWith('Right') ? 'Left' + n.slice(5) : null, o = tw && capOf.get(tw);
    if (o && Number(o.radius) < 0.7 * Number(col.radius)) capOf.set(tw, { ...o, radius: col.radius });
  }
  const bindPos = (name) => { const bi = inv.get(name); return bi ? new T.Vector3().setFromMatrixPosition(bi.clone().invert()) : null; };
  const segDist = (pt, a, b) => { const ab = new T.Vector3().subVectors(b, a), u = Math.min(Math.max(new T.Vector3().subVectors(pt, a).dot(ab) / (ab.lengthSq() || 1e-12), 0), 1); return pt.distanceTo(a.clone().addScaledVector(ab, u)); };
  for (const l of layers) {
    const rt = l.runtime, chains = [];
    for (const names of rt.chains) {
      const bs = names.map((n) => bones.get(n) || bones.get(n.replace(/[.:]/g, '')));
      if (bs.some((b) => !b)) continue;
      const rest = bs.map(restLocal);
      if (rest.some((x) => !x) || !bs[0].parent) continue;
      // a terminal «End» bone a few millimetres long turns its parent by tens of degrees for any small push: bones
      // after the last full-length segment are not simulated, they keep their rest pose under the chain
      const seg = rest.map((x, j) => (j ? x.pos.length() : 0)), full = seg.slice(1).sort((a, b) => a - b)[Math.floor((seg.length - 1) / 2)] || 0;
      let n = bs.length; while (n > 2 && seg[n - 1] < 0.45 * full) n--;
      const tail = bs.slice(n).map((b, i) => ({ b, r: rest[n + i] }));
      bs.length = n; rest.length = n;
      chains.push({ tail, bones: bs, rest, anchor: bs[0].parent, p: bs.map(() => new T.Vector3()), prev: bs.map(() => new T.Vector3()), t: bs.map(() => new T.Vector3()), init: false });
    }
    if (!chains.length) continue;
    const caps = [];
    const cloth = rt.kind === 'cloth';
    for (const col of capOf.values()) {
      const b = bones.get(col.bone), bi = inv.get(col.bone);
      if (!b || !bi || chains.some((ch) => ch.anchor === b && !/Hips|Spine/.test(col.bone) && !cloth)) continue;
      const h = new T.Vector3(...col.head), t = new T.Vector3(...col.tail);
      caps.push({ bone: b, a: h.clone().applyMatrix4(bi), b: t.clone().applyMatrix4(bi), r: (Number(col.radius) || 0) / 0.85 * (cloth ? 1.12 : 1.0), h, t, arm: /Arm|Hand/.test(col.bone) || (cloth && /Shoulder/.test(col.bone)) });   // the rig's capsules are 0.85 of the limb
    }
    // a particle is never pushed further from a limb than it sits in the bind pose (a waistband lies on the hips)
    for (const ch of chains) {
      const bp = ch.bones.map((b) => bindPos(b.name));
      ch.cr = bp.map((p) => caps.map((c) => (p ? Math.min(c.r, (cloth ? 1.12 : 0.96) * segDist(p, c.h, c.t)) : c.r)));
      ch.bp = bp;
    }
    let axis = null;                                         // a cloth tube never collapses inside its own bind shape: its axis and rest radii
    if (cloth && chains.length >= 6 && chains.every((ch) => ch.anchor === chains[0].anchor)) {
      const ai = inv.get(chains[0].anchor.name);
      if (ai) {
        const top = new T.Vector3(), bot = new T.Vector3();
        for (const ch of chains) { top.add(ch.bp[0]); bot.add(ch.bp[ch.bp.length - 1]); }
        top.multiplyScalar(1 / chains.length); bot.multiplyScalar(1 / chains.length);
        const dir = new T.Vector3().subVectors(bot, top).normalize();
        for (const ch of chains) ch.rr = ch.bp.map((p) => { const d = new T.Vector3().subVectors(p, top); return d.addScaledVector(dir, -d.dot(dir)).length(); });
        axis = { a: top.clone().applyMatrix4(ai), b: bot.clone().applyMatrix4(ai) };
      }
    }
    sim.layers.push({ axis, kind: rt.kind === 'cloth' ? 'cloth' : 'hair', chains, caps, g: Number(rt.gravity_units_s2) || 5.6, link: Number(rt.link) || 0.5,
      tube: rt.kind === 'cloth' && chains.length >= 6 });
  }
  sim.run = c.run_id + ':' + ((c.secondary || {}).layers || []).length;
  sim.ready = sim.layers.length > 0;
  if (sim.ready && !sim.wrapped) {                          // once per drawn frame, before the renderer reads the bones
    const R = I.renderer, draw = R.render.bind(R);
    R.render = (scene, camera) => { try { if (sim.on && sim.ready && scene && scene.isScene) simStep(scene); } catch (e) { sim.ready = false; console.warn('t4 cloth', e); } return draw(scene, camera); };
    sim.wrapped = true;
  }
}
function simPose() {                                           // the last solved pose again (no time has passed)
  for (const L of sim.layers) for (const ch of L.chains) {
    if (!ch.q) continue;
    for (const x of ch.tail) { x.b.position.copy(x.r.pos); x.b.quaternion.copy(x.r.q); }
    for (let j = 0; j < ch.bones.length; j++) { const b = ch.bones[j]; b.position.copy(ch.rest[j].pos); b.quaternion.copy(ch.q[j] || ch.rest[j].q); }
  }
}
function simStep(scene) {
  const now = performance.now();
  // The pose is written into the bones on EVERY render: the mixer rewrites the baked tracks before each one, and a
  // skipped call showed the baked pose for that frame (owner 2026-12-03: flicks bound to the frame rate, on a fast
  // display every few frames). Only the integration is skipped when almost no time has passed.
  if (now - sim.last < 1.2) { simPose(); return; }
  const dt = Math.min(Math.max((now - sim.last) / 1000, 1 / 1000), 1 / 30);
  const jump = now - sim.last > 400;                         // a tab that slept, a clip change after a pause
  sim.last = now;
  const I = window.__t4viewer.internals, T = I.THREE;
  const W = simStep.W || (simStep.W = []), tmp = simStep.tmp || (simStep.tmp = { m: new T.Matrix4(), v: new T.Vector3(), v2: new T.Vector3(), q: new T.Quaternion(), q2: new T.Quaternion(), s: new T.Vector3(), a: new T.Vector3(), b: new T.Vector3() });
  scene.updateMatrixWorld();                                 // this frame's pose: the renderer updates the matrices only after this step
  for (const L of sim.layers) {
    if (!L.chains[0].bones[0].parent || !scene.getObjectById(L.chains[0].bones[0].id)) continue;   // another model is on screen
    const stiff = Math.min(Math.max(simParam(L.kind, 'stiffness', L.kind === 'cloth' ? 0.4 : 0.18), 0), 1);
    const damp = Math.min(Math.max(simParam(L.kind, 'damping', 0.12), 0), 1);
    const grav = simParam(L.kind, 'gravity', 1);
    const scale = tmp.v.setFromMatrixColumn(L.chains[0].anchor.matrixWorld, 0).length() || 1;
    const pull = 1 - Math.pow(1 - stiff * 0.85, dt * 30), keep = Math.pow(1 - Math.min(damp, 0.98), dt * 60);
    const gy = -L.g * grav * scale * dt * dt;
    const caps = L.caps.map((c) => ({ arm: c.arm, a: c.a.clone().applyMatrix4(c.bone.matrixWorld), b: c.b.clone().applyMatrix4(c.bone.matrixWorld), r: c.r * scale * (L.kind === 'cloth' ? TUNE.cap_scale : TUNE.hair_cap_scale) }));
    // 1. the rest shape carried rigidly by the anchor: the targets
    for (const ch of L.chains) {
      tmp.m.copy(ch.anchor.matrixWorld);
      for (let j = 0; j < ch.bones.length; j++) { tmp.m.multiply(ch.rest[j].m); ch.t[j].setFromMatrixPosition(tmp.m); }
      if (!ch.init || jump) { for (let j = 0; j < ch.p.length; j++) { ch.p[j].copy(ch.t[j]); ch.prev[j].copy(ch.t[j]); } ch.init = true; }
      ch.len = ch.len || ch.t.map((t, j) => (j ? t.distanceTo(ch.t[j - 1]) / scale : 0));
      // the particles are carried with the body by (1 - inertia) of its motion since the last frame: fully free in the
      // world, hair cannot keep up with a running head and flaps +-25 degrees six times a second (measured)
      if (ch.Mp && !jump && TUNE.inertia < 1) {
        const D = (simStep.D || (simStep.D = new T.Matrix4())).copy(ch.Mp).invert().premultiply(ch.anchor.matrixWorld), k = 1 - TUNE.inertia;
        for (let j = 1; j < ch.p.length; j++) { ch.p[j].lerp(tmp.v.copy(ch.p[j]).applyMatrix4(D), k); ch.prev[j].lerp(tmp.v.copy(ch.prev[j]).applyMatrix4(D), k); }
      }
      (ch.Mp || (ch.Mp = new T.Matrix4())).copy(ch.anchor.matrixWorld);
      // 2. inertia, gravity, the pull to the rest shape (the root follows the body)
      ch.p[0].copy(ch.t[0]); ch.prev[0].copy(ch.t[0]);
      for (let j = 1; j < ch.p.length; j++) {
        const p = ch.p[j], pr = ch.prev[j];
        tmp.v.subVectors(p, pr).multiplyScalar(keep);
        if (tmp.v.length() > TUNE.vmax * 0.06 * scale) tmp.v.setLength(TUNE.vmax * 0.06 * scale);
        pr.copy(p); p.add(tmp.v); p.y += gy;
        p.lerp(ch.t[j], pull * (1 - TUNE.tip_free * j / ch.p.length));   // the tips swing more than the roots
      }
    }
    // 3. constraints: segment lengths, links across a cloth tube, the body's capsules
    const O = { ...TUNE, ...(window.__simopt || {}) };
    for (const ch of L.chains) { const c0 = ch.c0 || (ch.c0 = ch.p.map((p) => p.clone())); for (let j = 0; j < ch.p.length; j++) c0[j].copy(ch.p[j]); }   // before the constraints
    for (let it = 0; it < Math.max(1, Math.round(O.iters)); it++) {
      for (const ch of L.chains) for (let j = 1; j < ch.p.length; j++) {
        tmp.v.subVectors(ch.p[j], ch.p[j - 1]); const d = tmp.v.length() || 1e-9;
        ch.p[j].addScaledVector(tmp.v, (ch.len[j] * scale - d) / d);
      }
      if (O.link > 0 && L.kind === 'cloth' && L.chains.length > 1) {
        const n = L.chains.length;
        for (let c = 0; c < (L.tube ? n : n - 1); c++) {
          const A = L.chains[c], B = L.chains[(c + 1) % n];
          for (let j = 1; j < Math.min(A.p.length, B.p.length); j++) {
            const want = A.t[j].distanceTo(B.t[j]);
            tmp.v.subVectors(B.p[j], A.p[j]); const d = tmp.v.length() || 1e-9, k = 0.5 * O.link * (d - want) / d;
            if (Math.abs(d - want) < 0.02 * want) continue;
            A.p[j].addScaledVector(tmp.v, k); B.p[j].addScaledVector(tmp.v, -k);
          }
        }
      }
      const OUT = simStep.OUT || (simStep.OUT = new T.Vector3()), REF = simStep.REF || (simStep.REF = new T.Vector3()), RM = simStep.RM || (simStep.RM = new T.Vector3());
      const out = (pt, c, r, ref) => {                      // how far pt must move to leave capsule c of radius r (into tmp.v), or 0
        tmp.a.subVectors(c.b, c.a); const l2 = tmp.a.lengthSq() || 1e-12;
        const u = Math.min(Math.max(tmp.b.subVectors(pt, c.a).dot(tmp.a) / l2, 0), 1);
        tmp.b.copy(c.a).addScaledVector(tmp.a, u);
        tmp.v.subVectors(pt, tmp.b); const d = tmp.v.length();
        if (d >= r) return 0;
        if (ref && O.side) {                                // the particle leaves on the side it was on a frame ago: the capsule's
          const ur = Math.min(Math.max(OUT.subVectors(ref, c.a).dot(tmp.a) / l2, 0), 1);   // own radial flips when the particle
          OUT.subVectors(ref, REF.copy(c.a).addScaledVector(tmp.a, ur));                    // crosses the limb's axis (a saw)
          const el = OUT.length();
          if (el > 1e-9 && (d < 1e-9 || OUT.dot(tmp.v) < 0.2 * el * d)) {
            tmp.v.copy(tmp.b).addScaledVector(OUT, r / el).sub(pt); return 1;
          }
        }
        if (d < 1e-9) return 0;
        tmp.v.multiplyScalar((r - d) / d); return 1;
      };
      for (const ch of L.chains) for (let j = 1; j < ch.p.length; j++) for (let ci = 0; ci < caps.length; ci++) {
        const c = caps[ci], r = ch.cr[j][ci] * scale;
        if (c.arm && !O.arms) continue;                     // a hand outside a skirt pushes it in, «keep the radius» pushes it out: a saw every frame
        if (O.cap && out(ch.p[j], c, r, ch.prev[j])) ch.p[j].addScaledVector(tmp.v, O.cap_soft);
        if (O.cap && O.mid && L.kind === 'cloth') {                           // the cloth between two bones: the middle of the segment
          tmp.s.addVectors(ch.p[j], ch.p[j - 1]).multiplyScalar(0.5);
          if (out(tmp.s, c, 0.5 * (r + ch.cr[j - 1][ci] * scale), RM.addVectors(ch.prev[j], ch.prev[j - 1]).multiplyScalar(0.5))) { ch.p[j].addScaledVector(tmp.v, j > 1 ? 1 : 2); if (j > 1) ch.p[j - 1].add(tmp.v); }
        }
      }
      if (L.axis && O.keep > 0) {                                         // the tube keeps at least 0.9 of its bind radius around its axis
        const A0 = tmp.s.copy(L.axis.a).applyMatrix4(L.chains[0].anchor.matrixWorld), dir = tmp.a.copy(L.axis.b).applyMatrix4(L.chains[0].anchor.matrixWorld).sub(A0).normalize();
        for (const ch of L.chains) for (let j = 1; j < ch.p.length; j++) {
          tmp.v.subVectors(ch.p[j], A0); tmp.v.addScaledVector(dir, -tmp.v.dot(dir));
          const d = tmp.v.length(), want = O.keep * ch.rr[j] * scale;
          if (d < want && d > 1e-9) ch.p[j].addScaledVector(tmp.v, (want - d) / d);
        }
      }
      if (O.cap && O.col && L.kind === 'cloth' && L.chains.length > 1) {      // and between two neighbouring columns
        const n = L.chains.length;
        for (let cI = 0; cI < (L.tube ? n : n - 1); cI++) {
          const A = L.chains[cI], B = L.chains[(cI + 1) % n];
          for (let j = 1; j < Math.min(A.p.length, B.p.length); j++) for (let ci = 0; ci < caps.length; ci++) {
            if (caps[ci].arm && !O.arms) continue;
            tmp.s.addVectors(A.p[j], B.p[j]).multiplyScalar(0.5);
            if (out(tmp.s, caps[ci], 0.5 * (A.cr[j][ci] + B.cr[j][ci]) * scale, RM.addVectors(A.prev[j], B.prev[j]).multiplyScalar(0.5))) { A.p[j].add(tmp.v); B.p[j].add(tmp.v); }
          }
        }
      }
    }
    // what the constraints moved is a correction of the position, not a velocity: without this every push comes back
    // as a swing the next frame and a resting hem trembles (Waving1: tips at the turn limit 44 times in 6 s)
    if (O.inelastic > 0) for (const ch of L.chains) for (let j = 1; j < ch.p.length; j++) ch.prev[j].addScaledVector(tmp.v.subVectors(ch.p[j], ch.c0[j]), O.inelastic);
    for (const ch of L.chains) if (ch.p.some((p) => !(Number.isFinite(p.x) && Number.isFinite(p.y) && Number.isFinite(p.z)))) { for (let j = 0; j < ch.p.length; j++) { ch.p[j].copy(ch.t[j]); ch.prev[j].copy(ch.t[j]); } }   // never hand the renderer a broken bone
    const O2 = { ...TUNE, ...(window.__simopt || {}) };
    // paused or in the T-pose the viewer draws only when something changes: while the cloth still moves, ask for the
    // next frame (owner 2026-12-03: «пока не двигаешь камеру - волосы типа не работают»)
    let still = true;
    for (const ch of L.chains) { for (let j = 1; j < ch.p.length; j++) if (ch.p[j].distanceToSquared(ch.prev[j]) > 1e-8 * scale * scale) { still = false; break; } if (!still) break; }
    if (!still) I.redraw();
    // 4. the bones aim at their particles (world -> local), root first; translations stay at rest
    for (const ch of L.chains) {
      for (const x of ch.tail) { x.b.position.copy(x.r.pos); x.b.quaternion.copy(x.r.q); }
      tmp.m.copy(ch.anchor.matrixWorld);
      for (let j = 0; j < ch.bones.length; j++) {
        const b = ch.bones[j];
        b.position.copy(ch.rest[j].pos); b.quaternion.copy(ch.rest[j].q);
        const world = (W[j] || (W[j] = new T.Matrix4())).multiplyMatrices(j ? W[j - 1] : tmp.m, ch.rest[j].m);
        if (j + 1 < ch.bones.length) {
          tmp.a.setFromMatrixPosition(world);
          tmp.b.setFromMatrixPosition(tmp.m.identity().multiplyMatrices(world, ch.rest[j + 1].m)).sub(tmp.a).normalize();   // where the child is at rest
          tmp.v.subVectors(ch.p[j + 1], O2.aim_fk ? tmp.a : ch.p[j]).normalize();                                                           // where its particle is
          if (tmp.b.lengthSq() > 0.5 && tmp.v.lengthSq() > 0.5) {
            const bend = tmp.b.angleTo(tmp.v), cone = TUNE.cone * 0.0174533;   // a joint bends at most `cone` from its rest: the last link of a
            if (bend > cone) {                                              // chain no longer whips round when a thigh passes (100 deg in 10 frames)
              tmp.s.crossVectors(tmp.b, tmp.v);
              if (tmp.s.lengthSq() > 1e-12) tmp.v.copy(tmp.b).applyAxisAngle(tmp.s.normalize(), cone);
            }
            tmp.q.setFromUnitVectors(tmp.b, tmp.v);                                    // world-space turn of this bone
            world.decompose(tmp.v2, tmp.q2, tmp.s);
            tmp.q2.premultiply(tmp.q);
            world.compose(tmp.v2, tmp.q2, tmp.s);
            (j ? W[j - 1] : ch.anchor.matrixWorld).decompose(tmp.v2, tmp.q, tmp.s);     // parent's world rotation
            b.quaternion.copy(tmp.q.invert().multiply(tmp.q2)).normalize();
            const last = (ch.q || (ch.q = []))[j];
            if (last && !jump) {                                  // a bone never turns faster than max_turn per frame
              const ang = last.angleTo(b.quaternion) * 57.29578, lim = TUNE.max_turn * Math.max(dt * 60, 0.5);
              let f = 1 - TUNE.smooth; if (TUNE.max_turn < 90 && ang > lim) f = Math.min(f, lim / ang);
              if (f < 1) b.quaternion.copy(tmp.q.copy(last).slerp(b.quaternion, f));
              last.copy(b.quaternion);
            } else ch.q[j] = b.quaternion.clone();
          }
          tmp.m.copy(ch.anchor.matrixWorld);
        }
      }
    }
  }
}
// ------------------------------------------------------------------ bone tip (owner 2026-12-03: «при наведении на узел
// кости выводился её индекс»): with the bones shown, the node under the pointer names itself - index in the skin, name,
// and how far it turns per frame (now / the largest of the last 3 s), so a jerking bone can be reported exactly.
const tip = { el: null, bones: null, key: '', hit: null, last: null, hist: [], x: 0, y: 0, raf: 0 };
function tipBones() {
  const I = window.__t4viewer && window.__t4viewer.internals, ms = (I && I.meshes) || [];
  const key = ms.map((m) => m.uuid).join();
  if (tip.key === key && tip.bones) return tip.bones;
  const seen = new Map();
  for (const m of ms) if (m.isSkinnedMesh && m.skeleton) m.skeleton.bones.forEach((b, i) => { if (!seen.has(b)) seen.set(b, i); });
  tip.key = key; tip.bones = [...seen].map(([b, i]) => ({ b, i }));
  return tip.bones;
}
function tipInit() {
  const v = window.__t4viewer, I = v && v.internals;
  if (tip.el || !I || !I.renderer) return;
  const cv = I.renderer.domElement, T = I.THREE, p = new T.Vector3(), q = new T.Quaternion();
  tip.el = el('div', { style: 'position:fixed;z-index:60;pointer-events:none;display:none;background:rgba(12,14,20,.94);color:#e8ecf4;border:1px solid rgba(124,247,212,.55);border-radius:8px;padding:6px 9px;font:12px/1.35 ui-monospace,Menlo,Consolas,monospace;white-space:pre;box-shadow:0 6px 22px rgba(0,0,0,.5)' });
  document.body.append(tip.el);
  const on = () => { const b = document.getElementById('t4-bones'); return !!(b && b.classList.contains('on')); };
  const find = () => {
    if (!on() || document.querySelector('.t4-re-ov:not([style*="none"])')) return null;   // the bone edit mode draws its own labels
    const r = cv.getBoundingClientRect(); let best = null, bd = 14 * 14;
    for (const e of tipBones()) {
      p.setFromMatrixPosition(e.b.matrixWorld).project(I.camera);
      if (p.z < -1 || p.z > 1) continue;
      const dx = r.left + (p.x * 0.5 + 0.5) * r.width - tip.x, dy = r.top + (-p.y * 0.5 + 0.5) * r.height - tip.y, d = dx * dx + dy * dy;
      if (d < bd || (best && Math.abs(d - bd) < 9 && p.z < best.z)) { bd = d; best = { ...e, z: p.z }; }
    }
    return best;
  };
  const loop = () => {
    tip.raf = requestAnimationFrame(loop);
    const h = find();
    if (!h) { tip.el.style.display = 'none'; tip.hit = null; return; }
    if (!tip.hit || tip.hit.b !== h.b) { tip.hit = h; tip.last = h.b.quaternion.clone(); tip.hist = []; }
    const ang = tip.last.angleTo(h.b.quaternion) * 57.29578, now = performance.now();
    tip.last.copy(h.b.quaternion); tip.hist.push([now, ang]);
    while (tip.hist.length && now - tip.hist[0][0] > 3000) tip.hist.shift();
    const mx = Math.max(...tip.hist.map((x) => x[1]));
    const m = /^Sec([A-Za-z]+)_.*?_(\d+)_(\d+|End)$/.exec(h.b.name);
    tip.el.textContent = `#${h.i}  ${h.b.name}` + (m ? `\n${RU ? 'цепочка' : 'chain'} ${Number(m[2])}, ${RU ? 'звено' : 'link'} ${m[3]}` : '') + (h.b.parent && h.b.parent.isBone ? `\n${RU ? 'родитель' : 'parent'}: ${h.b.parent.name}` : '')
      + `\n${RU ? 'поворот за кадр' : 'turn per frame'}: ${ang.toFixed(1)}°   ${RU ? 'макс за 3 с' : 'max of 3 s'}: ${mx.toFixed(1)}°\n${RU ? 'клик — скопировать' : 'click to copy'}`;
    tip.el.style.display = 'block';
    tip.el.style.left = `${Math.min(tip.x + 16, innerWidth - 300)}px`; tip.el.style.top = `${Math.min(tip.y + 16, innerHeight - 110)}px`;
    tip.el.style.borderColor = mx > 25 ? '#ff6b6b' : 'rgba(124,247,212,.55)';
  };
  cv.addEventListener('pointermove', (e) => { tip.x = e.clientX; tip.y = e.clientY; if (!tip.raf) loop(); });
  cv.addEventListener('pointerleave', () => { cancelAnimationFrame(tip.raf); tip.raf = 0; tip.el.style.display = 'none'; tip.hit = null; });
  cv.addEventListener('click', () => { if (tip.hit && tip.el.style.display !== 'none') { try { navigator.clipboard.writeText(tip.el.textContent.split('\n').slice(0, -1).join(' | ')); } catch (e) {} } });
}
// ------------------------------------------------------------------ the two layers: objects and materials
function b64(str) { const bin = atob(str), a = new Uint8Array(bin.length); for (let i = 0; i < bin.length; i++) a[i] = bin.charCodeAt(i); return a; }
async function loadLayers() {
  if (state.layers) return state.layers;
  const r = await api(`/api/mt/task-card/${taskId}/layers?lang=${encodeURIComponent(LANG)}`);
  if (!r.ok || !r.body) return null;
  for (const k of ['objects', 'materials']) r.body[k].bytes = b64(r.body[k].ids);
  state.layers = r.body;
  return state.layers;
}
function layerOff() {
  if (!state.layerOn) return;
  for (const [m, keep] of state.saved) {
    if (keep.color) m.geometry.setAttribute('color', keep.color); else m.geometry.deleteAttribute('color');
    m.material = keep.material;
  }
  state.saved.clear(); state.layerOn = null;
  const v = window.__t4viewer; if (v && v.internals) v.internals.redraw();
  syncLayerButtons();
}
async function layerOn(kind) {
  const v = window.__t4viewer, I = v && v.internals;
  const data = await loadLayers();
  if (!I || !data || !I.meshes || !I.meshes.length) return;
  layerOff();
  if (iso.hover != null) { iso.hover = null; await isoApply(); }
  v.setMode('pbr');                                      // leave the weights view: its colours live in the same attribute
  document.querySelectorAll('#t4-modes [data-mode]').forEach((b) => b.classList.remove('on'));
  const T = I.THREE, ids = data[kind].bytes, prims = data.prims;
  const cols = data[kind].entries.map((e, i) => new T.Color(colorOf(i)).convertSRGBToLinear());
  const grey = new T.Color(0x808890).convertSRGBToLinear();
  if (!state.mat) state.mat = new T.MeshStandardMaterial({ vertexColors: true, roughness: 0.9, metalness: 0 });
  const offs = []; let o = 0; for (const c of prims) { offs.push(o); o += c; }
  const used = new Set();
  for (const m of I.meshes) {
    const g = m.geometry, pos = g.attributes.position, n = pos.count;
    let best = -1;                                       // the file's primitive this mesh is: its vertices are the prefix
    for (let i = 0; i < prims.length; i++) if (!used.has(i) && prims[i] <= n && (best < 0 || prims[i] > prims[best])) best = i;
    const arr = new Float32Array(n * 3);
    const ok = best >= 0 && n - prims[best] <= Math.max(64, 0.05 * n);
    if (ok) used.add(best);
    const k = ok ? prims[best] : 0, base = ok ? offs[best] : 0;
    const key = (i) => `${Math.round(pos.getX(i) * 1e5)},${Math.round(pos.getY(i) * 1e5)},${Math.round(pos.getZ(i) * 1e5)}`;
    let twin = null;
    if (ok && n > k) { twin = new Map(); for (let i = 0; i < k; i++) twin.set(key(i), i); }   // seam copies sit after the prefix
    for (let i = 0; i < n; i++) {
      let c = grey;
      if (ok) { const j = i < k ? i : twin.get(key(i)); if (j != null) c = cols[ids[base + j]] || grey; }
      arr[i * 3] = c.r; arr[i * 3 + 1] = c.g; arr[i * 3 + 2] = c.b;
    }
    state.saved.set(m, { color: g.attributes.color || null, material: m.material });
    g.setAttribute('color', new T.BufferAttribute(arr, 3));
    m.material = state.mat;
  }
  state.layerOn = kind;
  I.redraw();
  syncLayerButtons();
}
function syncLayerButtons() {
  document.querySelectorAll('[data-t4layer]').forEach((b) => b.classList.toggle('on', b.dataset.t4layer === state.layerOn));
}
function toggleLayer(kind) { if (state.layerOn === kind) layerOff(); else layerOn(kind); }
function dockButtons() {
  const dock = document.getElementById('t4-modes');
  if (!dock || dock.querySelector('[data-t4layer]')) return;
  const after = dock.querySelector('[data-mode="weights"]');
  for (const kind of ['materials', 'objects']) {
    const b = el('button', { class: 't4-chipbtn rig', type: 'button', 'data-t4layer': kind, onclick: () => toggleLayer(kind) }, t(kind));
    if (after && after.nextSibling) dock.insertBefore(b, after.nextSibling); else dock.append(b);
  }
  dock.addEventListener('click', (e) => { if (state.layerOn && e.target.closest('[data-mode]')) layerOff(); }, true);
}
// ------------------------------------------------------------------ objects list: isolate on hover, hide / unhide
// Owner 2026-12-05: «OnMouseOver - по объекту - должен делать все остальные объекты полупрозрачными, с фаллоф шейдером,
// чтобы можно было по списку объектов смотреть какой объект как выглядит отдельно от других, а так же напротив каждого
// сделай кнопку-тоггл - hide/unhide.»
// An object is a set of vertices (the layer's id per vertex), not a mesh, so a triangle goes to the object most of its
// corners belong to and the mesh's index is rebuilt: [the hovered object | the other visible ones], hidden ones left
// out. While a row is hovered the mesh draws two groups: its own material (whatever view mode is on) and the falloff
// ghost. Nothing else is touched: attributes, skinning, the mode materials and the layers stay as they are.
const iso = { hover: null, hidden: new Set(), recs: new WeakMap(), ghost: null, ver: 1000 };
function isoGhost(T) {
  if (iso.ghost) return iso.ghost;
  const C = T.ShaderChunk, inc = (n) => (C[n] ? `#include <${n}>\n` : '');
  iso.ghost = new T.ShaderMaterial({
    name: 't4-iso-ghost', transparent: true, depthWrite: false, side: T.DoubleSide, toneMapped: false,
    uniforms: { uColor: { value: new T.Color(0xbfe9ff) }, uMin: { value: 0.03 }, uMax: { value: 0.7 }, uPow: { value: 2.2 } },
    vertexShader: `#include <common>\n${inc('morphtarget_pars_vertex')}#include <skinning_pars_vertex>\n#include <logdepthbuf_pars_vertex>
varying vec3 vIsoN; varying vec3 vIsoV;
void main() {
#include <beginnormal_vertex>\n${inc('morphinstance_vertex')}${inc('morphnormal_vertex')}#include <skinbase_vertex>\n#include <skinnormal_vertex>\n#include <defaultnormal_vertex>
#include <begin_vertex>\n${inc('morphtarget_vertex')}#include <skinning_vertex>\n#include <project_vertex>\n#include <logdepthbuf_vertex>
  vIsoN = transformedNormal; vIsoV = -mvPosition.xyz;
}`,
    fragmentShader: `#include <common>\n#include <logdepthbuf_pars_fragment>
uniform vec3 uColor; uniform float uMin; uniform float uMax; uniform float uPow;
varying vec3 vIsoN; varying vec3 vIsoV;
void main() {
#include <logdepthbuf_fragment>
  float f = 1.0 - abs(dot(normalize(vIsoN), normalize(vIsoV)));   // 0 facing the camera, 1 at the silhouette
  gl_FragColor = vec4(uColor, mix(uMin, uMax, pow(f, uPow)));
#include <colorspace_fragment>
}`,
  });
  return iso.ghost;
}
// the object id of every triangle of every mesh; the vertex mapping is the one layerOn() uses
function isoRecs(I, data) {
  const ids = data.objects.bytes, prims = data.prims;
  const offs = []; let o = 0; for (const c of prims) { offs.push(o); o += c; }
  const used = new Set(), out = [];
  for (const m of I.meshes) {
    const g = m.geometry, pos = g.attributes.position, n = pos.count;
    let best = -1;
    for (let i = 0; i < prims.length; i++) if (!used.has(i) && prims[i] <= n && (best < 0 || prims[i] > prims[best])) best = i;
    const ok = best >= 0 && n - prims[best] <= Math.max(64, 0.05 * n);
    if (ok) used.add(best);
    let rec = iso.recs.get(m);
    if (!rec || rec.geo !== g) {
      const k = ok ? prims[best] : 0, base = ok ? offs[best] : 0;
      const key = (i) => `${Math.round(pos.getX(i) * 1e5)},${Math.round(pos.getY(i) * 1e5)},${Math.round(pos.getZ(i) * 1e5)}`;
      const vid = new Int16Array(n).fill(-1);
      let twin = null;
      if (ok && n > k) { twin = new Map(); for (let i = 0; i < k; i++) twin.set(key(i), i); }
      if (ok) for (let i = 0; i < n; i++) { const j = i < k ? i : twin.get(key(i)); if (j != null) vid[i] = ids[base + j]; }
      const idx = g.index, src = idx ? idx.array : null, nt = Math.floor((idx ? idx.count : n) / 3);
      const tri = new Int16Array(nt);
      for (let f = 0; f < nt; f++) {
        const a = vid[src ? src[f * 3] : f * 3], b = vid[src ? src[f * 3 + 1] : f * 3 + 1], c = vid[src ? src[f * 3 + 2] : f * 3 + 2];
        tri[f] = b === c ? b : a;
      }
      rec = { geo: g, index: idx, groups: g.groups.slice(), tri, sig: '', cur: idx };
      iso.recs.set(m, rec);
    }
    out.push([m, rec]);
  }
  return out;
}
function isoSetIndex(g, attr) { if (attr) attr.version = ++iso.ver; g.setIndex(attr); }   // the version keeps the wireframe copy fresh
async function isoApply() {
  const v = window.__t4viewer, I = v && v.internals;
  if (!I || !I.meshes || !I.meshes.length) return;
  const idle = () => iso.hover == null && !iso.hidden.size;
  if (idle() && !I.meshes.some((m) => iso.recs.has(m))) return;
  const data = await loadLayers();
  if (!data || !data.objects || !data.prims) return;
  const T = I.THREE, hover = iso.hover, sig = `${hover}|${[...iso.hidden].sort().join(',')}`;
  for (const [m, rec] of isoRecs(I, data)) {
    const g = m.geometry, mine = Array.isArray(m.material) && m.material.t4iso;
    if (Array.isArray(m.material) && !mine) continue;                    // a mesh with its own material groups is left alone
    if (rec.sig !== sig || g.index !== rec.cur) {
      if (idle()) { isoSetIndex(g, rec.index); rec.cur = rec.index; }
      else {
        const src = rec.index ? rec.index.array : null, nt = rec.tri.length, n = g.attributes.position.count;
        const arr = new (n > 65535 ? Uint32Array : Uint16Array)(nt * 3);
        let w = 0; rec.solid = 0;
        for (let pass = 0; pass < 2; pass++) {
          for (let f = 0; f < nt; f++) {
            const id = rec.tri[f];
            if (iso.hidden.has(id) || ((hover == null || id === hover) !== (pass === 0))) continue;
            for (let c = 0; c < 3; c++) arr[w++] = src ? src[f * 3 + c] : f * 3 + c;
          }
          if (pass === 0) rec.solid = w;
        }
        rec.cur = new T.BufferAttribute(arr.subarray(0, w), 1);
        isoSetIndex(g, rec.cur);
      }
      rec.sig = sig;
    }
    const base = mine ? m.material[0] : m.material;
    g.clearGroups();
    if (hover == null) {
      for (const gr of rec.groups) g.addGroup(gr.start, gr.count, gr.materialIndex);
      if (mine) { m.material = base; m.castShadow = rec.shadow; }
    } else {
      const total = rec.cur ? rec.cur.count : 0;
      if (rec.solid) g.addGroup(0, rec.solid, 0);
      if (total > rec.solid) g.addGroup(rec.solid, total - rec.solid, 1);
      if (!mine) { rec.shadow = m.castShadow; m.material = Object.assign([base, isoGhost(T)], { t4iso: true }); }
      m.castShadow = rec.shadow && rec.solid > 0;                        // a mesh that is all ghost drops no shadow
    }
  }
  if (I.invalidatePick) I.invalidatePick();
  I.redraw();
}
function isoHover(id) { if (iso.hover === id) return; iso.hover = id; isoApply(); }
function isoToggle(id) { if (iso.hidden.has(id)) iso.hidden.delete(id); else iso.hidden.add(id); isoApply(); }
function legend(rows, objects) {
  const total = rows.reduce((a, r) => a + (r.vertices || 0), 0) || 1;
  if (objects && (iso.hover != null || iso.hidden.size)) { iso.hover = null; isoApply(); }   // rows are rebuilt: no mouseleave comes; a reloaded model gets the hidden set again
  return el('div', { class: 't4-card-list' }, ...rows.slice(0, 24).map((r, i) => {
    const sw = el('i'); sw.style.background = colorOf(i);
    const row = el('div', { title: r.name }, sw, el('span', null, r.name), el('em', null, `${Math.max(1, Math.round(100 * r.vertices / total))}%`));
    if (!objects) return row;
    const eye = el('button', { type: 'button', class: 'eye' });
    const sync = () => { const off = iso.hidden.has(i); row.classList.toggle('off', off); eye.innerHTML = off ? ICON.eyeoff : ICON.eye; const tip = t(off ? 'obj_show' : 'obj_hide'); eye.title = tip; eye.setAttribute('aria-label', tip); eye.setAttribute('aria-pressed', off ? 'true' : 'false'); };
    eye.onclick = (e) => { e.stopPropagation(); isoToggle(i); sync(); };
    row.classList.add('obj'); row.dataset.t4obj = i;
    row.onmouseenter = () => isoHover(i); row.onmouseleave = () => isoHover(null);
    row.append(eye); sync();
    return row;
  }));
}
// ------------------------------------------------------------------ cloth and hair: the plan, the parameters, the job
async function applyMotion() {
  const c = state.card; if (!c) return;
  const parts = (state.plan || []).filter((p) => p.motion !== 'none').map((p) => ({ name: p.name, motion: p.motion, regions: p.regions }));
  const note = document.getElementById('t4-card-mnote');
  if (note) { note.className = 't4-card-note'; note.textContent = t('m_job'); }
  const r = await api(`/api/mt/task-card/${taskId}/secondary`, { method: 'POST', body: JSON.stringify({ parts, options: state.opts || {} }) });
  if (!r.ok) { if (note) { note.className = 't4-card-note warn'; note.textContent = r.status === 403 ? t('m_owner') : t('m_failed'); } return; }
  state.job = Date.now();
  clearTimeout(state.cardPoll); state.cardPoll = setTimeout(loadCard, 4000);
}
function motionSection(c, a) {
  const sec = c.secondary || {};
  const kids = [];
  if (a.motion) kids.push(el('p', { class: 't4-card-txt' }, a.motion));
  const all = (c.layers || {}).objects || [];
  const objs = all.map((o, i) => ({ ...o, color: colorOf(i) })).filter((o) => o.kind !== 'body' || o.motion !== 'none');
  const planned = (o) => {
    for (const p of (sec.plan || {}).parts || []) {
      const src = o.source || [];                         // most of the object must belong to the planned part
      const hits = src.filter((sr) => (p.meshes || []).includes(sr.mesh) || (p.regions || []).some((r) => r.mesh === sr.mesh && (r.label || null) === (sr.label || null))).length;
      if (hits && hits * 2 > src.length) return p.behaviour === 'chain' ? 'hair' : 'cloth';
    }
    return 'none';
  };
  if (!state.plan || state.planFor !== c.run_id + ':' + ((sec.plan || {}).at || 0) + ':' + objs.length) {
    state.plan = objs.map((o) => ({ name: o.name, regions: o.regions, color: o.color,
      motion: sec.plan ? planned(o) : (o.motion || 'none') }));
    state.planFor = c.run_id + ':' + ((sec.plan || {}).at || 0) + ':' + objs.length;
    state.opts = {};
  }
  const rows = state.plan.filter((p) => p.motion !== 'none' || /skirt|dress|cape|cloak|coat|hair|scarf|юбк|плащ|волос|плать|шарф|накид/i.test(p.name)).slice(0, 10);
  for (const p of rows) {
    const sw = el('i'); sw.style.background = p.color;
    const sel = el('select', { disabled: !c.can_edit, onchange: (e) => { p.motion = e.target.value; } },
      ...['none', 'cloth', 'hair'].map((m) => el('option', { value: m, selected: p.motion === m }, t('m_' + m))));
    kids.push(el('div', { class: 't4-card-row' }, sw, el('span', { title: p.name }, p.name), sel));
  }
  const now = (sec.layers || []).map((l) => `${l.name || l.kind}${l.bones ? ` · ${t('joints')}: ${l.bones}` : ''}`);
  kids.push(el('p', { class: 't4-card-note' + (now.length ? ' ok' : '') }, `${t('m_now')}: ${now.length ? now.join(', ') : t('m_nothing')}`));
  const rej = Object.entries(sec.rejected || {});
  if (rej.length) kids.push(el('p', { class: 't4-card-note warn' }, `${t('m_refused')}: ${rej.map(([k, v]) => `${k} (${v})`).join('; ')}`));
  if ((sec.source_chains || []).length) kids.push(el('p', { class: 't4-card-note' }, `${t('m_chains')}: ${sec.source_chains.map((g) => `${g.group} — ${g.bones}`).join(', ')}`));
  const P = sec.params || {};
  if (!P.error) {
    const live = el('input', { type: 'checkbox', onchange: (e) => { sim.on = e.target.checked; sim.last = 0; } });
    live.checked = sim.on;
    kids.push(el('label', { class: 't4-card-row', style: 'cursor:pointer' }, live, el('span', null, t('m_live'))));
    kids.push(el('p', { class: 't4-card-note' }, t('m_live_note')));
    for (const k of ['cloth_stiffness', 'cloth_damping', 'cloth_gravity', 'hair_stiffness', 'hair_damping', 'hair_gravity']) {
      const d = P[k]; if (!d) continue;
      const cur = state.opts[k] != null ? state.opts[k] : paramOf(k, d, 0);
      const val = el('b', null, cur.toFixed(2));
      const inp = el('input', { type: 'range', min: d.min != null ? d.min : 0, max: k.endsWith('gravity') ? Math.min(Number(d.max || 3), 3) : (d.max != null ? d.max : 1), step: '0.01', value: cur,
        oninput: (e) => { state.opts[k] = Number(e.target.value); val.textContent = Number(e.target.value).toFixed(2); } });
      kids.push(el('div', { class: 't4-card-sl' }, el('span', null, t(k)), inp, val));
    }
    kids.push(tunePanel());
  }
  const job = sec.job || {};
  const running = state.job && (job.state === 'queued' || job.state === 'running' || job.state === 'waiting' || (Date.now() - state.job < 8000));
  const finished = state.job && !running && (Date.now() - state.job > 8000);
  kids.push(el('p', { class: 't4-card-note' + (finished ? ' ok' : ''), id: 't4-card-mnote' }, running ? t('m_job') : finished ? t('m_done') : (c.can_edit ? '' : t('m_owner'))));
  const acts = el('div', { class: 't4-card-acts' });
  const mk = (label, kind, fn, icon) => { const b = el('button', { type: 'button', class: kind, onclick: fn }); b.innerHTML = ICON[icon]; b.append(label); return b; };
  if (c.can_edit) acts.append(mk(t('m_apply'), 'go', applyMotion, 'go'));
  if (finished) acts.append(mk(t('m_reload'), 'go', () => location.reload(), 'go'));
  acts.append(mk(t('ask'), '', () => compose(t('q_motion'), true), 'ask'));
  if (running) { clearTimeout(state.cardPoll); state.cardPoll = setTimeout(loadCard, 4000); }
  const er = sec.error || null, bad = !now.length && (er || rej.length);
  let hint = now.length ? now.join(', ') : '';
  if (!now.length) {
    if (running) hint = t('m_job');
    else if (er && er.memory) hint = RU ? `Не построена: сборке не хватило памяти${er.peak_rss_mb ? ` (${(er.peak_rss_mb / 1024).toFixed(1)} ГБ)` : ''} — модель слишком тяжёлая. Разверните, чтобы посмотреть.` : `Not built: the build ran out of memory${er.peak_rss_mb ? ` (${(er.peak_rss_mb / 1024).toFixed(1)} GB)` : ''} — the model is too heavy. Unfold for details.`;
    else if (er) hint = RU ? 'Не построена: сборка завершилась ошибкой. Разверните, чтобы посмотреть.' : 'Not built: the build failed. Unfold for details.';
    else if (rej.length) hint = RU ? 'Не включена: отклонена проверкой качества. Разверните, чтобы посмотреть.' : 'Off: refused by the quality check. Unfold for details.';
    else hint = RU ? 'Нет: отдельных волос или ткани не найдено. Разверните, чтобы назначить части.' : 'None: no separate hair or cloth found. Unfold to assign parts.';
  }
  if (er && !now.length) kids.unshift(el('p', { class: 't4-card-note warn' }, (RU ? 'Последняя сборка не удалась: ' : 'The last build failed: ') + (er.memory ? (RU ? `не хватило памяти${er.peak_rss_mb ? ` (пик ${er.peak_rss_mb} МБ при лимите 5 ГБ)` : ''}. Модель слишком тяжёлая для слоя ткани и волос; поможет ретопология или более лёгкая версия модели.` : `out of memory${er.peak_rss_mb ? ` (peak ${er.peak_rss_mb} MB, cap 5 GB)` : ''}. The model is too heavy for the cloth and hair layer; retopology or a lighter model helps.`) : er.why)));
  const out = el('div', { class: 't4-card-sec', 'data-entity': 'motion' }, el('h4', null, el('i', { class: bad ? 'warn' : '' }), t('motion')), ...kids,
    el('div', { class: 't4-card-acts-h' }, t('acts')), acts);
  return fold(out, 'motion', !now.length && !running, hint, bad);
}
function render() {
  const body = $('t4-card-body');
  if (!body) return;
  const c = state.card;
  body.textContent = '';
  if (!c || !c.run_id) { body.append(el('p', { class: 't4-card-txt dim' }, t('pending'))); return; }
  const a = c.agent || {};
  UI = a.ui || {};
  if (a.summary) body.append(el('p', { class: 't4-card-sum' }, a.summary));
  else body.append(el('p', { class: 't4-card-txt dim' }, c.state === 'writing' ? t('writing') : t('facts_only')));
  const cat = c.category || {}, f = c.facing || {}, m = c.mesh || {}, r = c.source_rig || {};
  const catKnown = [cat.category, cat.subcategory].filter(Boolean).join(' / ') || cat.body_plan || '';
  // 2026-12-03: while the category is not decided the buttons do not ask about «—» (a visitor asked exactly that)
  const catName = catKnown || (RU ? 'определяется…' : 'being decided…');
  body.append(section('category', true,
    [[catName, 'k'], cat.what ? [cat.what] : null, cat.body_plan && cat.body_plan !== cat.category ? [cat.body_plan] : null, cat.variant ? [cat.variant] : null,
      cat.bones ? [`${t('joints')}: ${cat.bones}`] : null].filter(Boolean),
    a.category, [cat.source ? `source: ${cat.source}` : null, cat.body_plan_source ? `body plan: ${cat.body_plan_source}` : null,
      cat.vision_said && cat.vision_said.body ? `Vision: ${cat.vision_said.what || ''} · ${cat.vision_said.body}` : (cat.vision ? `Vision: ${cat.vision}` : null),
      cat.detector_why, (cat.vision_models || []).join(' · ') || null, cat.words ? `words: ${cat.words}` : null],
    catKnown ? [[t('ask'), t('q_cat', catName), true], [t('wrong_cat'), t('q_cat_wrong', catName), false, 'fix']]
      : [[t('ask'), RU ? 'Какая категория у этой модели и по чему ты её определяешь?' : 'What category does this model get, and what do you decide it by?', true]]));
  fold(body.lastElementChild, 'category', false, catName);
  body.append(section('facing', a.facing_agrees !== false,
    [f.forward_axis ? [`${t('front')} ${f.forward_axis}`, 'k'] : null, f.up ? [`${t('up')} ${f.up}`] : null,
      f.height_m ? [`${t('height')} ${Number(f.height_m).toFixed(2)} m`] : null, [f.turn_applied ? t('turned') : t('not_turned'), f.turn_applied ? 'w' : ''],
      f.pose ? [`${f.pose}-pose`] : null].filter(Boolean),
    a.facing, [f.front_why, f.front_source ? `front by: ${f.front_source}` : null, f.up_why ? `up: ${f.up_why}` : null,
      f.extents ? `size x·y·z: ${f.extents.map((x) => Number(x).toFixed(2)).join(' · ')}` : null, f.frame],
    [[t('ask'), t('q_front', f.forward_axis || '?'), true], [t('wrong_front'), t('q_front_wrong'), false, 'fix']]));
  fold(body.lastElementChild, 'facing', false, f.forward_axis ? `${t('front')} ${f.forward_axis}` : '');
  body.append(section('mesh', true,
    [[`${t('meshes')}: ${m.meshes || 0}`, 'k'], [`${t('prims')}: ${m.primitives || 0}`], [`${t('verts')}: ${num(m.vertices)}`], [`${t('tris')}: ${num(m.triangles)}`],
      [`${t('mats')}: ${(m.materials || []).length}`]],
    a.mesh, [...(m.list || []).slice(0, 10).map((x) => `${x.name}: ${num(x.vertices)} v · ${x.primitives} sub · ${(x.materials || []).join(', ')}`),
      (m.parts_labels || []).length ? `parts: ${m.parts_labels.join(', ')}` : null],
    [[t('ask'), t('q_mesh'), true], [t('parts'), t('q_parts'), true, 'go']]));
  fold(body.lastElementChild, 'mesh', false, `${t('tris')}: ${num(m.triangles)}`);
  body.append(section('rig', !r.present,
    r.present ? [[t('has_rig'), 'w'], [`${t('joints')}: ${r.joints}`], r.naming ? [r.naming] : null, (r.clips || []).length ? [`${t('clips')}: ${r.clips.length}`] : null, [t('rigged_anew')]].filter(Boolean)
      : [[t('no_rig'), 'k'], [t('rigged_anew')]],
    a.source_rig, r.present ? [(r.joint_names || []).slice(0, 16).join(', '), (r.used_for || []).length ? `${t('used_for')}: ${r.used_for.join(', ')}` : null] : [],
    r.present ? [[t('keep_rig'), t('q_keep', r.joints), true, 'go'], [t('check_rig'), t('q_rig'), true, 'go']] : [[t('check_rig'), t('q_rig'), true, 'go']]));
  fold(body.lastElementChild, 'rig', !r.present, r.present ? `${t('joints')}: ${r.joints}` : `${t('no_rig')} · ${t('rigged_anew')}`);
  const lay = c.layers || {};
  if ((lay.objects || []).length || (lay.materials || []).length) {
    const mkb = (kind, label) => { const bt = el('button', { type: 'button', class: 'go', 'data-t4layer': kind, onclick: () => toggleLayer(kind) }); bt.innerHTML = ICON.go; bt.append(label); return bt; };
    const agentNamed = (lay.objects || []).some((o) => o.by === 'agent');
    body.append(el('div', { class: 't4-card-sec', 'data-entity': 'layers' }, el('h4', null, el('i'), t('layers')),
      el('p', { class: 't4-card-note' }, agentNamed ? t('by_agent') : t('by_file')),
      el('div', { class: 't4-card-sub' }, `${t('objects')}: ${(lay.objects || []).length}`), legend(lay.objects || [], true),
      el('div', { class: 't4-card-sub' }, `${t('materials')}: ${(lay.materials || []).length}`), legend(lay.materials || []),
      el('div', { class: 't4-card-acts-h' }, t('acts')),
      el('div', { class: 't4-card-acts' }, mkb('objects', t('show_objects')), mkb('materials', t('show_materials')))));
    fold(body.lastElementChild, 'layers', false, `${t('objects')}: ${(lay.objects || []).length} · ${t('materials')}: ${(lay.materials || []).length}`);
    syncLayerButtons();
  }
  if (c.secondary && c.secondary.supported) { body.append(motionSection(c, a)); if ((c.secondary.layers || []).length) simInit(); }
  const fc = c.face || {};
  if (fc.humanoid || fc.is_face_rig) {
    const fr = a.face_riggable;
    body.append(section('face', fr !== false,
      [[fc.is_face_rig ? t('f_done') : fr === true ? t('f_yes') : fr === false ? t('f_no') : t('f_unknown'), fr === true || fc.is_face_rig ? 'k' : fr === false ? 'w' : '']],
      [a.face, fc.is_face_rig ? null : faceNote(fc)].filter(Boolean).join(' '), [], [[t('ask'), t('q_face'), true]]));
    if (!fc.is_face_rig) body.lastElementChild.append(faceActs(c, fc));
    const fb = fc.body || {}, fHas = fc.is_face_rig || fb.state === 'ready' || fb.state === 'queued' || fb.state === 'building';
    fold(body.lastElementChild, 'face', !fHas, fHas ? t('f_done') : fb.state === 'failed' ? (RU ? 'Не построен: сборка не удалась. Разверните, чтобы повторить.' : 'Not built: the build failed. Unfold to try again.') : fb.eligible ? (RU ? 'Не построен. Разверните, чтобы построить.' : 'Not built. Unfold to build it.') : (RU ? 'Не построен для этой модели.' : 'Not built for this model.'), fb.state === 'failed');
  }
  if (a.advice) body.append(el('p', { class: 't4-card-txt dim' }, a.advice));
  for (const [k, id] of [['title', 't4-card-title'], ['chat_ph', 't4-card-in'], ['send', 't4-card-send']]) {
    const n = $(id); if (!n) continue;
    if (k === 'chat_ph') n.placeholder = t(k); else n.textContent = t(k);
  }
}
function faceNote(fc) {
  const b = fc.body || {};
  if (b.state === 'ready' && b.onbody && b.onbody.ready) return RU ? `Лицо заригано прямо на теле: ${b.targets || 0} выражений, глаза и веки на костях. Клипы лица — в панели «Лицо» над клипами тела, они играют вместе с анимацией тела.` : `The face is rigged on the body: ${b.targets || 0} expressions, eyes and lids on bones. The face clips are in the «Face» panel above the body clips and play together with the body animation.`;
  if (b.state === 'ready' && b.onbody && b.onbody.error) return (RU ? 'Лицевой риг построен отдельной головой, но на тело не лёг: ' : 'The face rig is built as a separate head, but did not fit the body: ') + b.onbody.error;
  if (b.state === 'ready') return t('f_ready').replace('{0}', b.targets || 0).replace('{1}', b.bones || 0).replace('{2}', (b.clips || []).join(', '));
  if (b.state === 'queued' || b.state === 'building') return t('f_building');
  if (b.state === 'failed') return `${t('f_failed')}: ${b.error || ''}`;
  return b.eligible ? t('f_can') : (b.why || t('f_body'));
}
function faceActs(c, fc) {
  const b = fc.body || {}, box = el('div', { class: 't4-card-acts' });
  const mk = (label, fn) => { const bt = el('button', { type: 'button', class: 'go', onclick: fn }); bt.innerHTML = ICON.go; bt.append(label); return bt; };
  const start = async (force) => {
    box.replaceChildren(el('p', { class: 't4-card-note' }, t('f_building')));
    const r = await api(`/api/mt/task-card/${taskId}/face`, { method: 'POST', body: JSON.stringify({ force: !!force }) });
    if (!r.ok) box.replaceChildren(el('p', { class: 't4-card-note' }, `${t('f_failed')}: ${(r.body && r.body.detail) || r.status}`));
    clearTimeout(state.cardPoll); state.cardPoll = setTimeout(loadCard, 5000);
  };
  if (b.state === 'ready') {
    if (state.faceShown) box.append(mk(t('f_back'), () => location.reload()));
    else box.append(mk(t('f_show'), async (ev) => {
      const v = window.__t4viewer; if (!v) return;
      ev.currentTarget.disabled = true; ev.currentTarget.lastChild.textContent = t('f_loading');
      layerOff(); sim.on = false;
      try { await v.load(`/api/mt/task-card/${taskId}/face.glb`, { rigged: true, intro: 'none' }); state.faceShown = true; } catch (e) { console.warn('t4 face', e); }
      render();
    }));
    if (c.can_edit && !state.faceShown) box.append(mk(t('f_again'), () => start(true)));
  } else if (b.state === 'queued' || b.state === 'building') {
    clearTimeout(state.cardPoll); state.cardPoll = setTimeout(loadCard, 6000);
  } else if (b.eligible) {
    if (c.can_edit) box.append(mk(b.state === 'failed' ? t('f_again') : t('f_build'), () => start(b.state === 'failed')));
    else box.append(el('p', { class: 't4-card-note' }, t('f_owner')));
  }
  return box;
}
async function loadCard() {
  clearTimeout(state.cardPoll);
  if (!UUID.test(taskId)) return;
  const r = await api(`/api/mt/task-card/${taskId}?lang=${encodeURIComponent(LANG)}`);
  if (r.body && (r.ok || r.status === 202)) { state.card = r.body; render(); }
  const st = r.body && r.body.state;
  if (state.open && (r.status === 202 || st === 'writing' || st === 'pending')) state.cardPoll = setTimeout(loadCard, r.status === 202 ? 8000 : 3000);
}
// ------------------------------------------------------------------ the agent chat (the session is cached per task)
function say(role, text, media) {
  const log = $('t4-card-log');
  const n = el('div', { class: `t4-card-msg ${role}` });
  for (const part of String(text || '').split(/(https?:\/\/[^\s)]+)/g)) n.append(/^https?:\/\//.test(part) ? el('a', { href: part, target: '_blank', rel: 'noopener' }, part) : part);
  for (const m of Array.isArray(media) ? media.slice(0, 6) : []) {          // the agent's renders and pictures (2026-12-05)
    const url = typeof m === 'string' ? m : m && m.url;
    if (!url || !/^(https:\/\/autorig\.online\/|\/)/.test(String(url))) continue;
    const kind = String((m && m.type) || '').toLowerCase() || (/\.(mp4|webm)(\?|$)/i.test(url) ? 'video' : /\.(png|jpe?g|webp|gif)(\?|$)/i.test(url) ? 'image' : 'file');
    const title = String((m && m.title) || '').slice(0, 80);
    if (kind === 'video') n.append(el('video', { src: url, controls: true, muted: true, playsinline: true, preload: 'metadata' }));
    else if (kind === 'image') n.append(el('a', { href: url, target: '_blank', rel: 'noopener' }, el('img', { src: url, alt: title, loading: 'lazy' })));
    else n.append(el('a', { class: 't4-card-media', href: url, target: '_blank', rel: 'noopener' }, title || url.split('/').pop()));
  }
  log.append(n); log.scrollTop = log.scrollHeight;
  return n;
}
async function session(fresh) {
  if (state.sess && !fresh) return state.sess;
  const saved = !fresh && mem.get(KEY);
  if (saved && saved.run && saved.session_id && saved.token) { state.sess = saved; state.cursor = 0; return saved; }
  const a = await api(`/api/mt/task-agent/${taskId}`, { method: 'POST', body: JSON.stringify({ ui_lang: LANG }) });
  const run = a.body && a.body.run_id;
  if (!run) return null;
  const s = await api(`/api/mt/runs/${run}/viewer/session`, { method: 'POST', body: JSON.stringify({ lang: LANG, ui_lang: LANG, browser: (navigator.languages || []).slice(0, 8) }) });
  if (!s.ok || !s.body || !s.body.token) return null;
  state.sess = { run, session_id: s.body.session_id, token: s.body.token };
  state.cursor = Number(s.body.cursor || 0);
  mem.set(KEY, state.sess);
  return state.sess;
}
async function pump() {
  clearTimeout(state.poll);
  const s = state.sess;
  if (!s) return;
  const r = await api(`/api/mt/runs/${s.run}/viewer/session/${s.session_id}?cursor=${state.cursor}`, null, s.token);
  if (r.status === 401 || r.status === 403 || r.status === 404) { state.sess = null; mem.set(KEY, null); setBusy(false); return; }
  if (r.ok && r.body) {
    for (const m of r.body.messages || []) {
      if (state.seen.has(m.id)) continue;
      state.seen.add(m.id);
      if (m.role === 'agent' && (m.text || (m.media && m.media.length))) say('agent', m.text, m.media);
      else if (m.role === 'user' && m.text && !m.client_message_id) say('user', m.text);
    }
    await bridge(r.body.actions || []);
    state.cursor = Math.max(state.cursor, Number(r.body.cursor || 0));
    const thinking = (r.body.agent || {}).status === 'thinking';
    setBusy(thinking);
    // 2026-12-05: the agent's viewer actions wait for the page's answer (8 s): poll while it works, and while the chat
    // is open (a render or a late reply arrives without a new message from the person)
    if (thinking) state.poll = setTimeout(pump, 1200);
    else if (state.open && !document.hidden) state.poll = setTimeout(pump, 5000);
  } else if (state.busy || state.open) state.poll = setTimeout(pump, 4000);
}
// ------------------------------------------------------------------ viewer bridge (owner 2026-12-05)
// The agent's `viewer` / `show` tools queue actions in the session; the page applies each once with the page's own
// controls and answers with an ack (ok / why / what the viewer shows now). An action the page cannot do is answered
// honestly at once, so the agent never waits 8 s for nothing and never claims a change that did not happen.
const CH_VIEW = { full: null, '0': null, none: null, albedo: 'alb', '1': 'alb', normals: 'nrm', normal: 'nrm', metallic: 'met',
  roughness: 'rgh', emission: 'emi', emissive: 'emi', ao: 'ao' };
const NOT_HERE = "the task page's viewer has no such control (weather, time of day, stage scenes, post effects and material edits are not on this page; the bone editor is: BeginRigEdit opens it, RigEditState reports it, RerigMyBones runs its re-rig); say so plainly, do not claim it changed";
const bootAt = Date.now() / 1000;
function viewNow() {
  const v = window.__t4viewer;
  if (!v || !v.hasModel) return { loaded: false };
  const on = document.querySelector('#t4-clips [data-clip].on');
  const modeB = document.querySelector('#t4-modes [data-mode].on');
  const bonesB = $('t4-bones');
  return { loaded: true, page: 'task', clip: on ? on.dataset.clip : null, paused: !!(v.internals && v.internals.paused),
    clips: (v.clips || []).map((c) => c.name).slice(0, 30), bones: !!(bonesB && bonesB.classList.contains('on')),
    wire: !!v.wire, mode: modeB ? modeB.dataset.mode : 'pbr', channel: v.channelView || 'full', layer: state.layerOn || null,
    look: v.look, tpose: !!v.rest, rig_edit: rigEditNow() };
}
// the bone editor (js/t4/rigedit.js): what is edited on this page now - the agent reads it with every ack
function rigEditNow() { try { return window.__t4rigedit ? window.__t4rigedit.state() : null; } catch (e) { return null; } }
const norm = (x) => String(x || '').toLowerCase().replace(/[\s_.-]+/g, ' ').trim();
async function applyAction(a) {
  const v = window.__t4viewer;
  if (!v || !v.hasModel) return { ok: false, why: 'the model is still loading on the page; try again in a few seconds' };
  const m = String(a.method || '');
  let val = a.value;
  if (typeof val === 'string' && /^\s*\{/.test(val)) { try { val = JSON.parse(val); } catch (e) { /* a plain string */ } }
  const s = norm(val);
  const bonesB = $('t4-bones'), bonesOn = () => !!(bonesB && bonesB.classList.contains('on'));
  // Weights is a toggle button (app.js setMode): 'pbr' = weights off
  const mode = (name) => { const w = document.querySelector('#t4-modes [data-mode="weights"]'); if (w && w.classList.contains('on') !== (name === 'weights')) w.click(); };
  switch (m) {
    case 'PlayClip': {
      const clips = v.clips || [];
      if (!clips.length) return { ok: false, why: 'this rig has no animation clips yet' };
      const c = clips.find((x) => norm(x.name) === s) || clips.find((x) => norm(x.name).includes(s) || (s && s.includes(norm(x.name))));
      if (!c) return { ok: false, why: `no clip "${String(a.value).slice(0, 60)}" on this rig; its clips: ${clips.map((x) => x.name).slice(0, 25).join(', ')}` };
      const b = [...document.querySelectorAll('#t4-clips [data-clip]')].find((x) => x.dataset.clip === c.name);
      if (b) b.click(); else { v.skip(); v.playClip(c.name); }
      if (v.internals && v.internals.paused) v.togglePause();
      return { ok: true };
    }
    case 'ClipPlay': {
      const pause = s === '0' || s === 'false' || s === 'pause';
      if (!!(v.internals && v.internals.paused) !== pause) v.togglePause();
      return { ok: true };
    }
    case 'ShowLayer': {
      if (s === 'bones' || s === 'rig') { if (!bonesOn()) bonesB.click(); return { ok: bonesOn() }; }
      if (s === 'model') { layerOff(); if (bonesOn()) bonesB.click(); if (v.wire) v.setWire(false); mode('pbr'); v.setChannelView(null); return { ok: true }; }
      if (s === 'materials' || s === 'parts' || s === 'objects') {
        const kind = s === 'materials' ? 'materials' : 'objects';
        await layerOn(kind);
        return state.layerOn === kind ? { ok: true } : { ok: false, why: `the ${s} layer is not ready for this model yet` };
      }
      if (s === 'weights') { mode('weights'); return { ok: true }; }
      if (s === 'wire' || s === 'wireframe') { if (!v.wire) v.setWire(true); return { ok: true }; }
      return { ok: false, why: `the layer "${String(a.value).slice(0, 40)}" is not on this page (it has: model, bones, materials, parts, weights, wireframe)` };
    }
    case 'SetChannel': {
      if (s === 'material ids') { await layerOn('materials'); return { ok: state.layerOn === 'materials' }; }
      if (s === 'object ids' || s === 'body parts') { await layerOn('objects'); return { ok: state.layerOn === 'objects' }; }
      if (!(s in CH_VIEW)) return { ok: false, why: `the channel "${String(a.value).slice(0, 40)}" is not on this page (it has: full, albedo, normals, metallic, roughness, emission, ao)` };
      layerOff(); mode('pbr'); v.setChannelView(CH_VIEW[s]);
      return { ok: true };
    }
    case 'SetCamera': {
      if (!val || typeof val !== 'object') return { ok: false, why: 'SetCamera needs {yaw, pitch, lens} in degrees / mm' };
      const I = v.internals, cam = I.camera, tg = I.controls.target, d2r = Math.PI / 180;
      const off = cam.position.clone().sub(tg), r = off.length() || 1;
      let yaw = Math.atan2(off.x, off.z), pitch = Math.asin(Math.max(-1, Math.min(1, off.y / r)));
      if (Number.isFinite(+val.yaw)) yaw = +val.yaw * d2r;
      if (Number.isFinite(+val.pitch)) pitch = Math.max(-85, Math.min(85, +val.pitch)) * d2r;
      cam.position.set(tg.x + r * Math.cos(pitch) * Math.sin(yaw), tg.y + r * Math.sin(pitch), tg.z + r * Math.cos(pitch) * Math.cos(yaw));
      if (Number.isFinite(+val.lens) && cam.isPerspectiveCamera) { cam.fov = 2 * Math.atan(12 / Math.max(10, Math.min(300, +val.lens))) / d2r; cam.updateProjectionMatrix(); }
      cam.lookAt(tg); I.controls.update(); I.redraw();
      return { ok: true };
    }
    case 'BeginRigEdit': {                                    // the agent opens the bone editor: the stick-figure button's own action
      const E = window.__t4rigedit;
      if (!E) return { ok: false, why: 'the bone editor is not loaded on this page yet' };
      return await E.open();
    }
    case 'RigEditState':                                      // nothing changes: the ack carries rig_edit (viewNow)
      return window.__t4rigedit ? { ok: true } : { ok: false, why: 'the bone editor is not loaded on this page yet' };
    case 'RerigMyBones': {                                    // the same code as the «ReRig with my bones» button
      const E = window.__t4rigedit;
      if (!E) return { ok: false, why: 'the bone editor is not loaded on this page yet' };
      const r = await E.rerig();
      if (!r || !r.ok) return { ok: false, why: (r && r.why) || 'the re-rig did not start' };
      return { ok: true, why: `started with ${r.count} moved joint${r.count === 1 ? '' : 's'}: ${r.bones.slice(0, 14).join(', ')}${r.bones.length > 14 ? ', …' : ''}; the weights are being rebuilt, the page reloads the model when they are ready` };
    }
    default:
      return { ok: false, why: NOT_HERE };
  }
}
async function bridge(actions) {
  const s = state.sess;
  if (!s || !actions.length) return;
  state.acted = state.acted || new Set();
  for (const a of actions) {
    const id = String(a.id || '');
    if (!id || state.acted.has(id)) continue;
    state.acted.add(id);
    // a page opened later must not replay old actions: only those queued around now are applied
    if (Number(a.at || 0) < bootAt - 20 && !state.bridgeLive) continue;
    let res;
    try { res = await applyAction(a); } catch (e) { res = { ok: false, why: `the page failed to apply it: ${String(e && e.message || e).slice(0, 120)}` }; }
    await new Promise((ok) => setTimeout(ok, 250));          // the frame after the change
    const now = viewNow();
    api(`/api/mt/runs/${s.run}/viewer/session/${s.session_id}/state`, { method: 'POST', body: JSON.stringify({ state: now,
      ack: { id, ok: !!res.ok, confirmed: !!res.ok, why: res.why || '', method: String(a.method || '').slice(0, 40), observed: now } }) }, s.token);
  }
  state.bridgeLive = true;
}
function setBusy(b) {
  state.busy = b;
  const btn = $('t4-card-send'), note = $('t4-card-think');
  if (btn) btn.disabled = b;
  if (note) note.hidden = !b;
}
async function send(text) {
  text = String(text || '').trim().slice(0, 800);
  if (!text || state.busy) return;
  say('user', text);
  setBusy(true);
  let s = await session(false);
  const body = () => JSON.stringify({ text, lang: LANG, client_message_id: `c${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}` });
  let r = s ? await api(`/api/mt/runs/${s.run}/viewer/session/${s.session_id}/chat`, { method: 'POST', body: body() }, s.token) : { status: 0 };
  if (r.status === 401 || r.status === 403 || r.status === 404) {            // the cached session expired: a new one, once
    s = await session(true);
    r = s ? await api(`/api/mt/runs/${s.run}/viewer/session/${s.session_id}/chat`, { method: 'POST', body: body() }, s.token) : { status: 0 };
  }
  if (r.status === 429) { say('note', t('limit')); setBusy(false); return; }
  if (!r.ok) { say('note', t('offline')); setBusy(false); return; }
  if (r.body && r.body.message) state.seen.add(r.body.message.id);
  state.poll = setTimeout(pump, 1200);
}
function compose(msg, now) {
  setOpen(true);
  const box = $('t4-card-in');
  if (now) { send(msg); return; }
  box.value = msg; box.focus(); box.setSelectionRange(msg.length, msg.length);
}
function setOpen(open) {
  state.open = open; document.documentElement.classList.toggle('t4-card-open', !!open);
  $('t4-card').hidden = !open;
  mem.set('t4card:open', open ? 1 : 0);
  if (open) { loadCard(); if (state.sess || mem.get(KEY)) session(false).then(() => pump()); }
}
function init() {
  if (!UUID.test(taskId) || !document.querySelector('.t4-stage') || $('t4-card')) return;
  document.head.append(el('style', null, CSS));
  const btn = el('button', { class: 't4-btn t4-card-btn', id: 't4-card-btn', type: 'button', title: t('title') });
  btn.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="4" width="16" height="16" rx="3"/><path d="M8 9h8M8 13h8M8 17h5"/></svg>';
  btn.append(el('span', null, t('show')));
  btn.onclick = () => setOpen(!state.open);
  const agentBtn = $('t4-agent');
  (agentBtn && agentBtn.parentNode ? agentBtn.parentNode : document.querySelector('.t4-actions')).insertBefore(btn, agentBtn || null);
  const input = el('textarea', { id: 't4-card-in', rows: '1', maxlength: '800', placeholder: t('chat_ph') });
  input.onkeydown = (e) => { if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); const v = input.value; input.value = ''; send(v); } };
  const sendBtn = el('button', { id: 't4-card-send', type: 'button', onclick: () => { const v = input.value; input.value = ''; send(v); } }, t('send'));
  const card = el('aside', { class: 't4-card', id: 't4-card', hidden: true, 'aria-label': t('title') },
    el('header', null, el('b', { id: 't4-card-title' }, t('title')), el('button', { type: 'button', onclick: () => setOpen(false), 'aria-label': t('hide') }, '×')),
    el('div', { class: 't4-card-body', id: 't4-card-body' }),
    el('div', { class: 't4-card-chat' }, el('div', { class: 't4-card-log', id: 't4-card-log' }),
      el('div', { class: 't4-card-msg note', id: 't4-card-think', hidden: true }, t('thinking')),
      el('div', { class: 't4-card-form' }, input, sendBtn)));
  document.querySelector('.t4-stage').append(card);
  const drawer = $('t4-drawer');                         // the download drawer takes the same corner: the card steps aside
  if (drawer) new MutationObserver(() => { card.style.visibility = drawer.hidden ? '' : 'hidden'; }).observe(drawer, { attributes: true, attributeFilter: ['hidden'] });
  const waitDock = setInterval(() => { const v = window.__t4viewer; if (v && v.hasModel && document.getElementById('t4-modes')) { dockButtons(); simInit(); tipInit(); clearInterval(waitDock); } }, 1500);
  const pref = mem.get('t4card:open');
  setOpen(pref == null ? window.innerWidth > 1100 : !!pref);
  if (!state.open) loadCard();                             // the motion layers run their live physics with the card closed too
}
if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
