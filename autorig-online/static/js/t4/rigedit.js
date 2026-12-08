// Task page · bone edit mode and the camera box (owner 2026-12-03).
//   * the T-pose button is the entrance to editing the bones: the camera turns orthographic, the bones are shown, every
//     body joint gets a handle (a ring that lights up under the pointer, fills when selected, turns orange when changed);
//   * two modes above the clip bar; the T-pose button opens «Bone positions» (owner 2026-12-05: «нажатие на T-pos …
//     должно включать не ретаргетинг анимации - а редактор костей»):
//       joints    - drag a handle to where the joint belongs in the T-pose (the mesh stays); once a joint differs from
//                   what AutoRig made, «ReRig with my bones» sends the joints to the server (a new rig version);
//       retarget  - drag a handle (its parent bone turns), turn the selected bone with the ring or type the angles: the
//                   correction is added to EVERY clip in real time and saved in the task by itself;
//   * Ctrl+Z / Ctrl+Shift+Z (Ctrl+Y) undo and redo, Esc drops the selection, Delete resets the selected bone;
//   * a compact camera box in the top right corner: perspective / orthographic and the standard views.
// Loaded by card.js; talks to the viewer through window.__t4viewer and to the card through window.__t4card.
const C = () => window.__t4card || {};
const V = () => window.__t4viewer;
const RU = () => !!C().RU;
const T_ = (en, ru) => (RU() ? ru : en);
const st = { on: false, mode: 'joints', sel: null, hover: null, panel: null, cam: null, orthoWas: false, bonesWas: null, wrapped: false, drag: null,
  off: new Map(),          // retarget: bone name -> { off: Quaternion (in the parent's frame), base, out }
  moved: new Map(),        // joints: bone name -> { from (world), pos0, kids }
  hist: [], hi: -1, saveT: 0, loaded: false, toModel: null, note: '', handles: new Map(), raf: 0,
  mirror: false, mirrorUser: false, sym: false, plane: null, restWp: new Map() };   // mirror mode (owner 2026-12-05)

function el(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) { if (k === 'style') e.style.cssText = v; else if (k.startsWith('on')) e[k] = v; else if (v != null) e.setAttribute(k, v); }
  for (const k of kids.flat()) if (k != null) e.append(k);
  return e;
}
const svg = (tag, attrs) => { const e = document.createElementNS('http://www.w3.org/2000/svg', tag); for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v); return e; };
function bones() {
  const I = V().internals, seen = new Map();
  for (const m of I.meshes || []) if (m.isSkinnedMesh && m.skeleton) for (const b of m.skeleton.bones) if (!seen.has(b.name)) seen.set(b.name, b);
  return seen;
}
const editable = (b) => b && !/^Sec|End$/.test(b.name);
const depth = (b) => { let d = 0; for (let x = b; x && x.isBone; x = x.parent) d++; return d; };
function screenOf(b) {
  const I = V().internals, T = I.THREE, cv = I.renderer.domElement.getBoundingClientRect();
  const p = (b.isVector3 ? b.clone() : new T.Vector3().setFromMatrixPosition(b.matrixWorld)).project(I.camera);
  return { x: cv.left + (p.x * 0.5 + 0.5) * cv.width, y: cv.top + (-p.y * 0.5 + 0.5) * cv.height, z: p.z };
}
function worldAt(x, y, z) {
  const I = V().internals, T = I.THREE, cv = I.renderer.domElement.getBoundingClientRect();
  return new T.Vector3(((x - cv.left) / cv.width) * 2 - 1, -(((y - cv.top) / cv.height) * 2 - 1), z).unproject(I.camera);
}
function nodeAt(x, y, r = 15) {
  let best = null, bd = r * r;
  for (const b of bones().values()) {
    if (!editable(b)) continue;
    const s = screenOf(b), d = (s.x - x) ** 2 + (s.y - y) ** 2;
    if (s.z > -1 && s.z < 1 && d < bd) { bd = d; best = b; }
  }
  return best;
}

// ---------------------------------------------------------------- the camera: orthographic look and the views
function ortho(on) {
  const I = V().internals, cam = I.camera, o = I.controls;
  if (on && !st.cam) {
    const d = cam.position.clone().sub(o.target), k = Math.tan((cam.fov * Math.PI) / 360) / Math.tan((2.2 * Math.PI) / 360);
    st.cam = { fov: cam.fov, near: cam.near, far: cam.far, k, maxD: o.maxDistance, minD: o.minDistance };
    o.maxDistance = Infinity; o.minDistance = (o.minDistance || 0) * k;
    cam.position.copy(o.target).add(d.multiplyScalar(k)); cam.fov = 2.2; cam.near = Math.max(cam.near, d.length() * 0.2); cam.far = Math.max(cam.far, d.length() * 4);
    cam.updateProjectionMatrix(); o.update();
  } else if (!on && st.cam) {
    const d = cam.position.clone().sub(o.target);
    cam.position.copy(o.target).add(d.multiplyScalar(1 / st.cam.k)); cam.fov = st.cam.fov; cam.near = st.cam.near; cam.far = st.cam.far;
    o.maxDistance = st.cam.maxD; o.minDistance = st.cam.minD;
    cam.updateProjectionMatrix(); o.update(); st.cam = null;
  }
  I.redraw(); syncCam();
}
function view(name) {
  const I = V().internals, T = I.THREE, cam = I.camera, o = I.controls, d = cam.position.distanceTo(o.target);
  const dir = { front: [0, 0, 1], back: [0, 0, -1], left: [1, 0, 0], right: [-1, 0, 0], top: [0, 1, 0.0001] }[name];
  if (!dir) return;
  cam.position.copy(o.target).add(new T.Vector3(...dir).normalize().multiplyScalar(d)); cam.lookAt(o.target); o.update(); I.redraw();
}
function camBox() {
  if (st.camBox) return;
  const b = (label, title, fn, id) => el('button', { type: 'button', title, onclick: fn, ...(id ? { id } : {}) }, label);
  st.camBox = el('div', { class: 't4-cam' },
    b(T_('Persp', 'Персп'), T_('Perspective camera', 'Перспективная камера'), () => ortho(false), 't4-cam-p'),
    b(T_('Ortho', 'Орто'), T_('Orthographic camera', 'Ортографическая камера'), () => ortho(true), 't4-cam-o'),
    el('i'),
    b(T_('F', 'Сп'), T_('Front view', 'Вид спереди'), () => view('front')), b(T_('B', 'Сз'), T_('Back view', 'Вид сзади'), () => view('back')),
    b(T_('L', 'Л'), T_('Left side', 'Вид слева'), () => view('left')), b(T_('R', 'П'), T_('Right side', 'Вид справа'), () => view('right')),
    b(T_('T', 'Св'), T_('Top view', 'Вид сверху'), () => view('top')));
  document.body.append(st.camBox); syncCam();
}
function syncCam() {
  const p = document.getElementById('t4-cam-p'), o = document.getElementById('t4-cam-o');
  if (p) p.classList.toggle('on', !st.cam);
  if (o) o.classList.toggle('on', !!st.cam);
}

// ---------------------------------------------------------------- mirror mode
// Owner 2026-12-05: «по умолчанию при переходе в режим редактирования костей и ретаргетинга анимаций - должен быть
// активирован режим симметрии движения суставов, если модель симметрична, так же должна быть кнопка интерфейса
// статусная, которая показывает включен ли mirror режим сейчас с возможностью его отключить». A Left / Right joint that
// is moved or turned takes its mate along, mirrored across the body's mid-plane (read from the skeleton in the T-pose).
function mateOf(b) {
  const n = b && b.name;
  const m = !n ? null : /Left/.test(n) ? n.replace('Left', 'Right') : /Right/.test(n) ? n.replace('Right', 'Left') : null;
  return m ? bones().get(m) || null : null;
}
function mirrorPoint(p) { const { n, c } = st.plane; return p.clone().sub(n.clone().multiplyScalar(2 * p.clone().sub(c).dot(n))); }
function mirrorQuat(q) {                                      // the same turn as the mirror shows it
  const T = V().internals.THREE, n = st.plane.n, v = new T.Vector3(q.x, q.y, q.z);
  v.sub(n.clone().multiplyScalar(2 * v.dot(n))).multiplyScalar(-1);
  return new T.Quaternion(v.x, v.y, v.z, q.w);
}
function captureRest() {                                      // in the T-pose: the mid-plane, is the skeleton symmetric,
  const T = V().internals.THREE, bs = bones();                // every bone's parent frame at rest
  for (const [name, o] of st.off) { const b = bs.get(name); if (b && o.out && b.quaternion.equals(o.out)) { b.quaternion.copy(o.base); o.out = null; } }
  for (const b of bs.values()) if (!b.parent || !b.parent.isBone) b.updateMatrixWorld(true);
  const pos = (b) => new T.Vector3().setFromMatrixPosition(b.matrixWorld);
  const pairs = [], n = new T.Vector3(), c = new T.Vector3();
  for (const [name, b] of bs) { if (!/Left/.test(name) || !editable(b)) continue; const m = bs.get(name.replace('Left', 'Right')); if (m) pairs.push([b, m]); }
  for (const [l, r] of pairs) { const a = pos(l), d = pos(r); n.add(a.clone().sub(d)); c.add(a).add(d); }
  st.plane = null; st.sym = false; st.restWp.clear();
  if (!pairs.length || n.lengthSq() < 1e-12) return;
  st.plane = { n: n.normalize(), c: c.multiplyScalar(0.5 / pairs.length) };
  let lo = Infinity, hi = -Infinity;
  for (const b of bs.values()) { const y = pos(b).y; lo = Math.min(lo, y); hi = Math.max(hi, y); }
  const H = Math.max(hi - lo, 1e-6);
  const bad = pairs.filter(([l, r]) => pos(l).distanceTo(mirrorPoint(pos(r))) > 0.03 * H).length;
  st.sym = bad <= 0.1 * pairs.length;                         // a symmetric model: its pairs mirror within 3 % of the height
  for (const b of bs.values()) st.restWp.set(b.name, b.parent ? b.parent.getWorldQuaternion(new T.Quaternion()) : new T.Quaternion());
}
function syncMate(b) {                                        // retarget: the mate takes the mirrored correction
  if (!st.mirror || !st.plane || !b) return;
  const m = mateOf(b);
  if (!m || !editable(m)) return;
  const o = st.off.get(b.name);
  if (!o || Math.abs(o.off.w) > 0.999995) { if (st.off.has(m.name)) clearOffset(m.name); return; }
  const Wp = st.restWp.get(b.name), Wm = st.restWp.get(m.name);
  if (!Wp || !Wm) return;
  const world = Wp.clone().multiply(o.off).multiply(Wp.clone().invert());
  const om = offsetOf(m);
  om.off.copy(Wm.clone().invert().multiply(mirrorQuat(world)).multiply(Wm)).normalize();
  writeBone(m, om);
}
function clearBoth(b) { clearOffset(b.name); if (st.mirror) { const m = mateOf(b); if (m) clearOffset(m.name); } }

// ---------------------------------------------------------------- retarget: corrections added to every clip
function applyOffsets() {
  if (!st.off.size) return;
  const bs = bones();
  if (st.on && st.mode === 'joints') {                        // joints are placed on the plain rest pose
    for (const [name, o] of st.off) { const b = bs.get(name); if (b && o.out && b.quaternion.equals(o.out)) { b.quaternion.copy(o.base); o.out = null; } }
    return;
  }
  for (const [name, o] of st.off) {
    const b = bs.get(name); if (!b) continue;
    if (!o.out || !b.quaternion.equals(o.out)) o.base.copy(b.quaternion);       // the mixer (or the rest pose) wrote a new value
    b.quaternion.copy(o.off).multiply(o.base);
    o.out = (o.out || b.quaternion.clone()).copy(b.quaternion);
  }
}
function offsetOf(b) {
  const T = V().internals.THREE;
  let o = st.off.get(b.name);
  if (!o) { o = { off: new T.Quaternion(), base: b.quaternion.clone(), out: null }; st.off.set(b.name, o); }
  return o;
}
function writeBone(b, o) {
  const T = V().internals.THREE;
  b.quaternion.copy(o.off).multiply(o.base); o.out = (o.out || new T.Quaternion()).copy(b.quaternion); b.updateMatrixWorld(true); V().internals.redraw();
}
function turnWorld(b, R) {                                    // turn bone b by the world rotation R
  const T = V().internals.THREE, o = offsetOf(b);
  const Wp = b.parent ? b.parent.getWorldQuaternion(new T.Quaternion()) : new T.Quaternion();
  o.off.premultiply(Wp.clone().invert().multiply(R).multiply(Wp)).normalize();
  writeBone(b, o); saveSoon();
}
function clearOffset(name) {
  const o = st.off.get(name), b = bones().get(name);
  if (o && b) { b.quaternion.copy(o.base); b.updateMatrixWorld(true); }
  st.off.delete(name); V().internals.redraw();
}
function offsetsDoc() {
  const out = {};
  for (const [n, o] of st.off) if (Math.abs(o.off.w) < 0.99999) out[n] = [o.off.x, o.off.y, o.off.z, o.off.w].map((x) => Math.round(x * 1e5) / 1e5);
  return out;
}
function setOffsets(doc) {
  const T = V().internals.THREE, bs = bones();
  for (const n of [...st.off.keys()]) clearOffset(n);
  for (const [n, q] of Object.entries(doc || {})) {
    const b = bs.get(n); if (!b || !Array.isArray(q) || q.length !== 4) continue;
    const o = { off: new T.Quaternion(q[0], q[1], q[2], q[3]).normalize(), base: b.quaternion.clone(), out: null };
    st.off.set(n, o); writeBone(b, o);
  }
}
function saveSoon() {
  clearTimeout(st.saveT);
  st.saveT = setTimeout(async () => {
    const doc = offsetsDoc();
    try { localStorage.setItem(`t4-rt-${C().taskId}`, JSON.stringify(doc)); } catch (e) { /* private mode */ }
    const r = await C().api(`/api/mt/task-card/${C().taskId}/retarget`, { method: 'POST', body: JSON.stringify({ offsets: doc }) });
    say(r.ok ? T_('✓ saved in the task', '✓ сохранено в задаче') : T_('not saved on the server (kept in this browser)', 'на сервере не сохранено (осталось в этом браузере)'));
  }, 700);
}
function loadOffsets() {
  if (st.loaded || !V() || !V().hasModel) return;
  st.loaded = true;
  let doc = ((C().card || {}).retarget || {}).offsets || null;
  if (!doc) { try { doc = JSON.parse(localStorage.getItem(`t4-rt-${C().taskId}`) || 'null'); } catch (e) { /* none */ } }
  wrap();
  if (doc && Object.keys(doc).length) setOffsets(doc);
}
function wrap() {
  if (st.wrapped || !V()) return;
  const R = V().internals.renderer, draw = R.render.bind(R);
  R.render = (scene, camera) => { try { if (scene && scene.isScene) applyOffsets(); } catch (e) { console.warn('t4 retarget', e); } return draw(scene, camera); };
  st.wrapped = true;
}

// ---------------------------------------------------------------- joints: where a joint sits in the T-pose
function keepMesh() {                                         // what every bone does to the mesh now (to be kept)
  const keep = [];
  for (const m of V().internals.meshes || []) if (m.isSkinnedMesh && m.skeleton) m.skeleton.bones.forEach((bn, i) => keep.push([m.skeleton, i, bn, bn.matrixWorld.clone().multiply(m.skeleton.boneInverses[i])]));
  return () => { for (const [sk, i, bn, K] of keep) sk.boneInverses[i].copy(bn.matrixWorld).invert().multiply(K); };
}
function moveJoint(b, target) {
  const T = V().internals.THREE;
  if (!b.parent) return;
  if (!st.moved.has(b.name)) st.moved.set(b.name, { from: new T.Vector3().setFromMatrixPosition(b.matrixWorld), pos0: b.position.clone(), kids: b.children.filter((c) => c.isBone).map((c) => [c, c.position.clone()]) });
  const fix = keepMesh();
  const kids = b.children.filter((c) => c.isBone).map((c) => [c, new T.Vector3().setFromMatrixPosition(c.matrixWorld)]);
  b.position.copy(b.parent.worldToLocal(target.clone())); b.updateMatrixWorld(true);
  for (const [c, w] of kids) c.position.copy(b.worldToLocal(w.clone()));
  b.updateMatrixWorld(true); fix(); V().internals.redraw();
}
function restoreJoints() {
  const bs = bones();
  if (!st.moved.size) return;
  const fix = keepMesh();
  for (const [n, r] of st.moved) { const b = bs.get(n); if (!b) continue; b.position.copy(r.pos0); for (const [c, p] of r.kids) if (!st.moved.has(c.name)) c.position.copy(p); }
  for (const r of st.moved.values()) for (const [c] of r.kids) if (st.moved.has(c.name)) c.position.copy(st.moved.get(c.name).pos0);
  for (const b of bs.values()) if (!b.parent || !b.parent.isBone) b.updateMatrixWorld(true);
  fix(); st.moved.clear(); V().internals.redraw();
}
function movedDoc() {
  const T = V().internals.THREE, bs = bones(), out = {};
  for (const n of st.moved.keys()) { const b = bs.get(n); if (b) out[n] = new T.Vector3().setFromMatrixPosition(b.matrixWorld).toArray(); }
  return out;
}
function setMoved(doc) {
  const T = V().internals.THREE, bs = bones();
  restoreJoints();
  if (!V().rest) return;
  for (const [n, w] of Object.entries(doc || {}).sort((a, b) => depth(bs.get(a[0])) - depth(bs.get(b[0])))) { const b = bs.get(n); if (b) moveJoint(b, new T.Vector3(...w)); }
}
async function modelFrame() {                                 // world (viewer) -> the model's own frame (rig.json joints)
  if (st.toModel) return st.toModel;
  const c = C().card || {}, T = V().internals.THREE, bs = bones();
  const r = await C().api(`/api/mt/files/${c.run_id}/rig/rig.json`);
  const heads = new Map(((r.body || {}).bones || []).filter((b) => b.head).map((b) => [b.name, new T.Vector3(...b.head)]));
  const probe = [...bs.values()].filter((b) => heads.has(b.name) && !st.moved.has(b.name)).slice(0, 12);
  let best = null, be = Infinity, x = bs.get('Hips') || probe[0];
  for (; x; x = x.parent) {                                   // the ancestor whose frame is the model's
    const inv = x.matrixWorld.clone().invert(); let e = 0;
    for (const b of probe) e += new T.Vector3().setFromMatrixPosition(b.matrixWorld).applyMatrix4(inv).distanceTo(heads.get(b.name));
    if (e < be) { be = e; best = inv; }
  }
  const ys = [...heads.values()].map((v) => v.y), H = Math.max(...ys) - Math.min(...ys) || 1;
  st.toModel = best && be / Math.max(probe.length, 1) < 0.02 * H ? best : null;
  return st.toModel;
}
async function rerig(posted) {                                // posted: the agent's bridge hears how the POST went; the button passes its click event
  const tell = (x) => { if (typeof posted === 'function') { try { posted(x); } catch (e) { /* the bridge's own problem */ } } };
  const M = await modelFrame(), T = V().internals.THREE, bs = bones();
  if (!M) { say(T_('Could not match the viewer to the rig frame.', 'Не удалось сопоставить вьювер с системой координат рига.')); tell({ ok: false, why: 'the page could not match the viewer to the rig frame; nothing was sent' }); return; }
  const moves = {};
  for (const n of st.moved.keys()) { const b = bs.get(n); if (b) moves[n] = new T.Vector3().setFromMatrixPosition(b.matrixWorld).applyMatrix4(M).toArray().map((v) => Math.round(v * 1e5) / 1e5); }
  st.busy = true; say(T_('Rebuilding the rig with your joints…', 'Пересобираю риг с вашими суставами…')); syncPanel();
  const r = await C().api(`/api/mt/task-card/${C().taskId}/joints`, { method: 'POST', body: JSON.stringify({ moves }) });
  if (!r.ok) { st.busy = false; say(`${T_('ReRig failed', 'Ре-риг не удался')}: ${(r.body && r.body.detail) || r.status}`); syncPanel(); tell({ ok: false, why: `the server refused the re-rig (${r.status}): ${String((r.body && r.body.detail) || '').slice(0, 160)}` }); return; }
  tell({ ok: true, bones: Object.keys(moves), count: Object.keys(moves).length, state: (r.body || {}).state || '' });
  // owner 2026-12-05: «должен произойти полноценный рескиннинг с вручную выбранными позициями костей» - the joints are
  // moved at once, the weights are rebuilt on the server (about half a minute); the page waits and says so
  let doc = r.body || {}; const t0 = Date.now();
  while (doc.state === 'reskinning' && Date.now() - t0 < 420000) {
    const sec = Math.round((Date.now() - t0) / 1000);
    say(`${T_('Rebuilding the weights for your joints…', 'Пересчитываю веса под ваши суставы…')} ${Math.floor(sec / 60)}:${String(sec % 60).padStart(2, '0')}`);
    await new Promise((ok) => setTimeout(ok, 2000));
    const g = await C().api(`/api/mt/task-card/${C().taskId}/joints`);
    if (g.ok && g.body && g.body.state) doc = g.body;
  }
  st.busy = false;
  const failed = doc.reskin && doc.reskin.failed;
  st.moved.clear();
  say(failed ? T_('The joints are moved; the weights could not be rebuilt and stay as they were. Reloading…', 'Суставы перенесены; веса пересчитать не удалось, они остались прежними. Перезагружаю…')
    : T_('✓ ReRig is ready: joints and weights — reloading the model…', '✓ Ре-риг готов: суставы и веса — перезагружаю модель…'));
  setTimeout(() => location.reload(), failed ? 2500 : 900);
}

// ---------------------------------------------------------------- undo / redo
function snap() { return { off: offsetsDoc(), moved: st.mode === 'joints' ? movedDoc() : {} }; }
function commit() {
  const s = snap(), last = st.hist[st.hi];
  if (last && JSON.stringify(last) === JSON.stringify(s)) return;
  st.hist.length = st.hi + 1; st.hist.push(s); if (st.hist.length > 100) st.hist.shift();
  st.hi = st.hist.length - 1;
}
function travel(dir) {
  const i = st.hi + dir;
  if (i < 0 || i >= st.hist.length) return;
  st.hi = i; const s = st.hist[i];
  setOffsets(s.off); saveSoon();
  if (st.mode === 'joints') setMoved(s.moved);
  syncPanel();
}

// ---------------------------------------------------------------- the panel, the handles, the ring
const CSS = `
.t4-re{position:fixed;z-index:40;left:50%;transform:translateX(-50%);background:rgba(16,19,27,.95);border:1px solid rgba(124,247,212,.45);border-radius:12px;padding:7px 10px;color:#e8ecf4;font:12.5px/1.3 system-ui,sans-serif;display:flex;flex-direction:column;gap:5px;max-width:min(760px,94vw);box-shadow:0 10px 30px rgba(0,0,0,.45)}
.t4-re-row{display:flex;gap:7px;align-items:center;flex-wrap:wrap}
.t4-re label.m{display:flex;gap:6px;align-items:center;padding:4px 9px;border-radius:9px;border:1px solid rgba(255,255,255,.16);cursor:pointer;user-select:none;font-weight:600}
.t4-re label.m.on{background:rgba(124,247,212,.16);border-color:#7cf7d4}
.t4-re label.m input{display:none}
.t4-re button{font:inherit;color:#0b0e14;background:#7cf7d4;border:0;border-radius:8px;padding:5px 10px;font-weight:650;cursor:pointer}
.t4-re button.sec{background:transparent;color:#e8ecf4;border:1px solid rgba(255,255,255,.22);font-weight:500}
.t4-re button.ic{padding:4px 8px;min-width:30px}
.t4-re button.mir.on{background:rgba(124,247,212,.16);border-color:#7cf7d4;color:#7cf7d4;font-weight:650}
.t4-re button:disabled{opacity:.4;cursor:default}
.t4-re small{opacity:.75}.t4-re .sp{flex:1}
.t4-re .ang{display:inline-flex;align-items:center;gap:3px;font-weight:600}
.t4-re .ang input{width:54px;height:26px;border-radius:7px;border:1px solid rgba(255,255,255,.2);background:rgba(255,255,255,.06);color:#e8ecf4;font:inherit;text-align:right;padding:0 4px}
.t4-re kbd{border:1px solid rgba(255,255,255,.25);border-radius:5px;padding:0 4px;font:11px ui-monospace,monospace;opacity:.85}
.t4-re-ring{position:fixed;z-index:39;pointer-events:none;border:2px dashed #7cf7d4;border-radius:50%;width:92px;height:92px;margin:-46px 0 0 -46px;box-shadow:0 0 0 1px rgba(0,0,0,.5)}
.t4-re-ring i{position:absolute;right:-9px;top:50%;width:16px;height:16px;margin-top:-8px;border-radius:50%;background:#7cf7d4;border:2px solid #0b0e14;pointer-events:auto;cursor:grab}
.t4-re-ov{position:fixed;inset:0;z-index:38;pointer-events:none;width:100vw;height:100vh}
.t4-re-ov circle{fill:rgba(12,14,20,.35);stroke:#fff;stroke-width:1.6}
.t4-re-ov circle.ch{stroke:#ffb347;stroke-width:2.4}
.t4-re-ov circle.hv{stroke:#7cf7d4;stroke-width:3;fill:rgba(124,247,212,.25)}
.t4-re-ov circle.sel{fill:#7cf7d4;stroke:#0b0e14;stroke-width:2}
.t4-re-ov line{stroke:#ffb347;stroke-width:1.6;stroke-dasharray:4 3}
.t4-re-ov circle.gh{fill:none;stroke:#ffb347;stroke-width:1.4;stroke-dasharray:2 2}
.t4-re-ov text{fill:#e8ecf4;font:600 12px system-ui,sans-serif;paint-order:stroke;stroke:#0b0e14;stroke-width:3px}
.t4-re-ov path{fill:#7cf7d4;stroke:#0b0e14;stroke-width:1}
.t4-cam{position:fixed;z-index:26;top:calc(var(--bar, 56px) + 8px);right:12px;display:flex;gap:2px;align-items:center;background:rgba(16,19,27,.9);border:1px solid rgba(255,255,255,.14);border-radius:10px;padding:3px}
html.t4-card-open .t4-cam{right:calc(min(360px, 100vw - 24px) + 22px)}
.t4-cam button{font:600 11.5px system-ui,sans-serif;color:#aeb6c6;background:transparent;border:0;border-radius:7px;height:26px;min-width:26px;padding:0 7px;cursor:pointer}
.t4-cam button:hover{color:#fff;background:rgba(255,255,255,.08)}.t4-cam button.on{background:#7cf7d4;color:#0b0e14}
.t4-cam i{width:1px;height:16px;background:rgba(255,255,255,.18);margin:0 3px}
@media (max-width:760px){.t4-cam{display:none}}
`;
function say(text) { st.note = text; const n = document.getElementById('t4-re-note'); if (n) n.textContent = text; }
function panel() {
  if (st.panel) return st.panel;
  st.panel = el('div', { class: 't4-re', style: 'display:none' });
  st.ring = el('div', { class: 't4-re-ring', style: 'display:none' }, el('i', { title: T_('Drag to turn the bone', 'Тяните, чтобы повернуть кость') }));
  st.ov = svg('svg', { class: 't4-re-ov' }); st.ov.style.display = 'none';
  document.body.append(st.ov, st.panel, st.ring);
  st.ring.firstChild.addEventListener('pointerdown', (e) => {
    if (!st.sel) return;
    e.preventDefault(); e.stopPropagation();
    const c = screenOf(st.sel); st.drag = { kind: 'ring', a: Math.atan2(e.clientY - c.y, e.clientX - c.x), changed: false };
  });
  return st.panel;
}
function place() {
  if (!st.panel || !st.on) return;
  const tp = document.getElementById('t4-tpose'), bar = tp && (tp.closest('.t4-clips') || tp.parentElement), r = bar ? bar.getBoundingClientRect() : { top: innerHeight - 120 };
  st.panel.style.bottom = `${Math.max(innerHeight - r.top + 8, 10)}px`;
}
function drawHandles() {                                      // every frame while the mode is on
  st.raf = st.on ? requestAnimationFrame(drawHandles) : 0;
  if (!st.on) return;
  const bs = bones(), seen = new Set();
  for (const b of bs.values()) {
    if (!editable(b)) continue;
    const s = screenOf(b); seen.add(b.name);
    let h = st.handles.get(b.name);
    if (!h) { h = { c: svg('circle', { r: 7 }) }; st.ov.append(h.c); st.handles.set(b.name, h); }
    const isSel = st.sel === b, isHv = st.hover === b;
    const isCh = st.mode === 'joints' ? st.moved.has(b.name) : (st.off.has(b.name) && Math.abs(st.off.get(b.name).off.w) < 0.99999);
    h.c.setAttribute('cx', s.x); h.c.setAttribute('cy', s.y); h.c.setAttribute('r', isSel ? 8 : isHv ? 10 : 6.5);
    h.c.setAttribute('class', isSel ? 'sel' : isHv ? 'hv' : isCh ? 'ch' : '');
    h.c.style.display = s.z > -1 && s.z < 1 ? '' : 'none';
    const mv = st.mode === 'joints' && st.moved.get(b.name);
    if (mv) {
      if (!h.l) { h.l = svg('line', {}); h.g = svg('circle', { r: 5, class: 'gh' }); st.ov.prepend(h.l, h.g); }
      const f = screenOf(mv.from);
      h.l.setAttribute('x1', f.x); h.l.setAttribute('y1', f.y); h.l.setAttribute('x2', s.x); h.l.setAttribute('y2', s.y);
      h.g.setAttribute('cx', f.x); h.g.setAttribute('cy', f.y);
    } else if (h.l) { h.l.remove(); h.g.remove(); h.l = h.g = null; }
  }
  for (const [n, h] of st.handles) if (!seen.has(n)) { h.c.remove(); if (h.l) { h.l.remove(); h.g.remove(); } st.handles.delete(n); }
  // the label of the handle under the pointer and the move arrows of the selected joint
  if (!st.label) { st.label = svg('text', {}); st.arrows = svg('path', { d: 'M0-21l5 7h-10zM0 21l5-7h-10zM-21 0l7-5v10zM21 0l-7-5v10z' }); st.ov.append(st.arrows, st.label); }
  const lb = st.hover || st.sel;
  if (lb) { const s = screenOf(lb); st.label.textContent = lb.name; st.label.setAttribute('x', s.x + 14); st.label.setAttribute('y', s.y - 12); st.label.style.display = ''; } else st.label.style.display = 'none';
  if (st.sel && st.mode === 'joints') { const s = screenOf(st.sel); st.arrows.setAttribute('transform', `translate(${s.x},${s.y})`); st.arrows.style.display = ''; } else st.arrows.style.display = 'none';
  if (st.sel && st.mode === 'retarget') { const c = screenOf(st.sel); st.ring.style.display = 'block'; st.ring.style.left = `${c.x}px`; st.ring.style.top = `${c.y}px`; } else st.ring.style.display = 'none';
}
function syncPanel() {
  if (!st.on) return;
  const p = panel(), I = V().internals, T = I.THREE;
  const mode = (id, label) => { const r = el('input', { type: 'radio', name: 't4-re-mode' }); r.checked = st.mode === id; r.onchange = () => setMode(id); return el('label', { class: 'm' + (st.mode === id ? ' on' : '') }, r, label); };
  const undo = el('button', { class: 'sec ic', type: 'button', title: 'Ctrl+Z', onclick: () => travel(-1) }, '↶'); undo.disabled = st.hi <= 0;
  const redo = el('button', { class: 'sec ic', type: 'button', title: 'Ctrl+Shift+Z', onclick: () => travel(1) }, '↷'); redo.disabled = st.hi >= st.hist.length - 1;
  const mir = el('button', { class: 'sec mir' + (st.mirror ? ' on' : ''), type: 'button', id: 't4-re-mirror', 'aria-pressed': st.mirror ? 'true' : 'false',
    title: T_('Mirror: a left or right joint takes its mate along, mirrored. Click to switch.', 'Зеркало: левый или правый сустав ведёт за собой парный, зеркально. Клик переключает.'),
    onclick: () => { st.mirror = !st.mirror; st.mirrorUser = true; syncPanel(); } },
  `⇋ ${T_('Mirror', 'Зеркало')}: ${st.mirror ? T_('on', 'вкл') : T_('off', 'выкл')}`);
  mir.disabled = !st.plane;
  const rows = [el('div', { class: 't4-re-row' },
    mode('joints', T_('Bone positions', 'Положение костей')), mode('retarget', T_('Animation retarget', 'Ретаргетинг анимации')),
    el('span', { class: 'sp' }), mir, undo, redo, el('button', { class: 'sec', type: 'button', onclick: () => exit(true) }, T_('Exit', 'Выйти')))];
  const row = el('div', { class: 't4-re-row' });
  if (st.mode === 'joints') {
    const n = st.moved.size;
    if (!n) row.append(el('small', null, T_('Drag a ring to where the joint belongs. The mesh stays in place.', 'Потяните кружок туда, где должен быть сустав. Сетка остаётся на месте.')));
    else {
      const go = el('button', { type: 'button', onclick: rerig }, T_('ReRig with my bones', 'Ре-риг по моим костям')); go.disabled = !!st.busy;
      row.append(el('small', null, `${T_('Moved', 'Сдвинуто')}: ${n}`), go,
        el('button', { class: 'sec', type: 'button', onclick: () => { restoreJoints(); commit(); syncPanel(); } }, T_('Undo all moves', 'Отменить все сдвиги')));
    }
  } else {
    const b = st.sel, o = b ? st.off.get(b.name) : null;
    if (!b) row.append(el('small', null, T_('Click a ring to select a bone; drag a ring and its parent turns. Clips play with the correction.', 'Кликните кружок — выберете кость; потяните кружок — повернётся её родитель. Клипы играют уже с поправкой.')));
    else {
      const e = new T.Euler().setFromQuaternion(o ? o.off : new T.Quaternion(), 'XYZ');
      row.append(el('b', null, b.name));
      ['x', 'y', 'z'].forEach((ax) => {
        const inp = el('input', { type: 'number', min: -180, max: 180, step: 1, value: Math.round((e[ax] * 180) / Math.PI) });
        inp.oninput = () => {
          const oo = offsetOf(b), cur = new T.Euler().setFromQuaternion(oo.off, 'XYZ'); cur[ax] = ((Number(inp.value) || 0) * Math.PI) / 180;
          oo.off.setFromEuler(cur); writeBone(b, oo); syncMate(b); saveSoon(); clearTimeout(st.numT); st.numT = setTimeout(commit, 500);
        };
        row.append(el('span', { class: 'ang' }, ax.toUpperCase(), inp, '°'));
      });
      row.append(el('button', { class: 'sec', type: 'button', onclick: () => { clearBoth(b); saveSoon(); commit(); syncPanel(); } }, T_('Reset bone', 'Сбросить кость')));
    }
    const names = Object.keys(offsetsDoc());
    if (names.length) row.append(el('button', { class: 'sec', type: 'button', title: names.join(', '), onclick: () => { setOffsets({}); saveSoon(); commit(); syncPanel(); } }, `${T_('Reset all', 'Сбросить все')} (${names.length})`));
  }
  rows.push(row);
  rows.push(el('div', { class: 't4-re-row' }, el('small', null, el('kbd', null, 'Ctrl+Z'), ' ', T_('undo', 'отмена'), ' · ', el('kbd', null, 'Ctrl+Shift+Z'), ' ', T_('redo', 'повтор'), ' · ', el('kbd', null, 'Esc'), ' ', T_('deselect', 'снять выбор'),
    st.mode === 'retarget' ? [' · ', el('kbd', null, 'Del'), ' ', T_('reset bone', 'сбросить кость')] : []), el('span', { class: 'sp' }), el('small', { id: 't4-re-note' }, st.note || '')));
  p.replaceChildren(...rows); p.style.display = 'flex'; place();
}
function setMode(m) {
  if (m === st.mode) return;
  if (m === 'retarget') restoreJoints();
  if (m === 'joints' && !V().rest) V().setRest(true);         // joints are edited on the rest pose
  st.mode = m; st.sel = null; st.hist = []; st.hi = -1; commit(); syncPanel();
}

// ---------------------------------------------------------------- pointer and keys
function down(e) {
  if (!st.on || e.button !== 0 || !e.target || e.target !== V().internals.renderer.domElement) return;
  const b = nodeAt(e.clientX, e.clientY);
  if (!b) { if (st.sel) { st.sel = null; syncPanel(); } return; }
  e.stopPropagation(); e.preventDefault();                    // the orbit controls stay still while a joint is held
  st.drag = { kind: 'node', b, z: screenOf(b).z, x0: e.clientX, y0: e.clientY, moved: false, changed: false };
  if (st.sel !== b) { st.sel = b; syncPanel(); }
  V().internals.renderer.domElement.style.cursor = 'grabbing';
}
function move(e) {
  if (!st.on) return;
  const d = st.drag, I = V().internals, T = I.THREE, cv = I.renderer.domElement;
  if (!d) {
    const h = e.target === cv ? nodeAt(e.clientX, e.clientY) : null;
    if (h !== st.hover) { st.hover = h; cv.style.cursor = h ? 'grab' : ''; }
    return;
  }
  if (d.kind === 'ring') {
    const c = screenOf(st.sel), a = Math.atan2(e.clientY - c.y, e.clientX - c.x), dir = new T.Vector3();
    I.camera.getWorldDirection(dir);
    turnWorld(st.sel, new T.Quaternion().setFromAxisAngle(dir, a - d.a)); syncMate(st.sel); d.a = a; d.changed = true; return;
  }
  if (!d.moved && Math.hypot(e.clientX - d.x0, e.clientY - d.y0) < 4) return;
  d.moved = true;
  const target = worldAt(e.clientX, e.clientY, d.z);
  if (st.mode === 'joints') {
    if (V().rest) {
      moveJoint(d.b, target); d.changed = true;
      if (st.mirror && st.plane) { const m = mateOf(d.b); if (m && editable(m)) moveJoint(m, mirrorPoint(target)); }
    }
  }
  else {
    const P = d.b.parent;
    if (!P || !P.isBone || !editable(P)) return;
    const pw = new T.Vector3().setFromMatrixPosition(P.matrixWorld), a = new T.Vector3().setFromMatrixPosition(d.b.matrixWorld).sub(pw).normalize(), b2 = target.sub(pw).normalize();
    if (a.lengthSq() < 0.5 || b2.lengthSq() < 0.5) return;
    turnWorld(P, new T.Quaternion().setFromUnitVectors(a, b2)); syncMate(P); d.changed = true;
  }
}
function up() {
  const d = st.drag; st.drag = null;
  if (!st.on || !d) return;
  V().internals.renderer.domElement.style.cursor = st.hover ? 'grab' : '';
  if (d.changed) { commit(); syncPanel(); }
}
function key(e) {
  if (!st.on) return;
  const typing = /^(INPUT|TEXTAREA|SELECT)$/.test((e.target && e.target.tagName) || '');
  const z = /^[zZяЯ]$/.test(e.key), y = /^[yYнН]$/.test(e.key);
  if ((e.ctrlKey || e.metaKey) && (z || y) && !(typing && e.target.type !== 'number')) { e.preventDefault(); e.stopPropagation(); travel(y || e.shiftKey ? 1 : -1); return; }
  if (typing) return;
  if (e.key === 'Escape') { if (st.sel) { e.stopPropagation(); st.sel = null; syncPanel(); } return; }
  if ((e.key === 'Delete' || e.key === 'Backspace') && st.sel && st.mode === 'retarget') { e.preventDefault(); e.stopPropagation(); clearBoth(st.sel); saveSoon(); commit(); syncPanel(); }
}

// ---------------------------------------------------------------- in and out
function enter() {
  if (st.on || !V() || !V().hasModel) return;
  st.on = true; wrap(); panel();
  try { captureRest(); } catch (e) { console.warn('t4 mirror', e); st.plane = null; }
  if (!st.mirrorUser) st.mirror = !!(st.plane && st.sym);     // on by default when the model is symmetric
  const bb = document.getElementById('t4-bones');
  st.bonesWas = !!(bb && bb.classList.contains('on'));
  if (bb && !st.bonesWas) bb.click();
  st.orthoWas = !!st.cam; ortho(true);
  st.ov.style.display = ''; st.hist = []; st.hi = -1; commit(); syncPanel();
  if (!st.raf) drawHandles();
}
function exit(leaveRest) {
  if (!st.on) return;
  restoreJoints();
  st.on = false; st.sel = null; st.hover = null; st.drag = null;
  st.panel.style.display = 'none'; st.ring.style.display = 'none'; st.ov.style.display = 'none';
  V().internals.renderer.domElement.style.cursor = '';
  if (!st.orthoWas) ortho(false);
  const bb = document.getElementById('t4-bones');
  if (bb && st.bonesWas === false && bb.classList.contains('on')) bb.click();
  if (leaveRest && V().rest) { const tp = document.getElementById('t4-tpose'); if (tp) { st.silent = true; tp.click(); st.silent = false; } }
}
// ---------------------------------------------------------------- the session agent's bridge (2026-12-08)
// card.js applies the agent's viewer actions with these three; each is the page's own control, nothing else:
//   open()  - the stick-figure (T-pose) button, then «Bone positions»   (action BeginRigEdit)
//   state() - what is edited on the page now; every acknowledgement carries it as rig_edit   (RigEditState)
//   rerig() - the «ReRig with my bones» button's own function; resolves when the server answered the POST (RerigMyBones)
const HOW = 'a ring sits on every joint; the user drags a ring to where the joint belongs, then «ReRig with my bones» appears in the bar next to «Moved: N» (or the user asks the agent to re-rig)';
function agentState() {
  const names = [...st.moved.keys()];
  let corr = null;
  try { corr = 0; for (const o of st.off.values()) if (o && o.off && Math.abs(o.off.w) < 0.99999) corr++; } catch (e) { corr = null; }
  return { open: !!st.on, mode: st.on ? st.mode : null, moved_count: names.length, moved: names.slice(0, 40), retarget_corrections: corr, busy: !!st.busy };
}
function agentOpen() {
  const v = V(), tp = document.getElementById('t4-tpose');
  if (!v || !v.hasModel || !tp) return Promise.resolve({ ok: false, why: 'this model has no rig with clips on the page yet: there is no bone editor to open' });
  if (st.busy) return Promise.resolve({ ok: false, why: 'a re-rig with the moved joints is running on this page; the editor opens again when the model has reloaded' });
  if (st.on && st.mode === 'joints' && v.rest) return Promise.resolve({ ok: true, why: `the bone editor was already open in «Bone positions»: ${HOW}` });
  if (!v.rest) tp.click();                                    // the button's own click: rest pose on, the editor enters
  return new Promise((done) => setTimeout(() => {
    try { if (!st.on) enter(); if (st.on) setMode('joints'); } catch (e) { console.warn('t4 rigedit open', e); }
    done(st.on && st.mode === 'joints' ? { ok: true, why: `the bone editor is open in «Bone positions»: ${HOW}` }
      : { ok: false, why: 'the bone editor did not open on this page' });
  }, 80));
}
function agentRerig() {
  if (st.busy) return Promise.resolve({ ok: false, why: 'a re-rig with the moved joints is already running on this page' });
  if (!st.on) return Promise.resolve({ ok: false, why: 'the bone editor is closed: nothing is moved. Open it (BeginRigEdit), the user drags a ring on a joint, then asks again or presses «ReRig with my bones»' });
  if (st.mode !== 'joints') return Promise.resolve({ ok: false, why: 'the editor is in «Animation retarget»: those corrections save by themselves and change the clips, not the rig; joints are moved in «Bone positions»' });
  if (!st.moved.size) return Promise.resolve({ ok: false, why: 'no joint is moved in the editor: the user drags a ring on a joint in «Bone positions» first' });
  return new Promise((done) => {
    let fin = false;
    const t = setTimeout(() => { if (!fin) { fin = true; done({ ok: false, why: 'the server did not answer the re-rig request within 25 s; it may still be running' }); } }, 25000);
    rerig((x) => { if (fin) return; fin = true; clearTimeout(t); done(x); });
  });
}
window.__t4rigedit = { state: agentState, open: agentOpen, rerig: agentRerig };
function init() {
  document.head.append(el('style', null, CSS));
  const tick = setInterval(() => {
    const v = V(), tp = document.getElementById('t4-tpose');
    if (!v || !v.hasModel || !tp || !C().taskId) return;
    clearInterval(tick);
    camBox();
    tp.addEventListener('click', () => { if (st.silent) return; setTimeout(() => { if (V().rest) { enter(); if (st.on) setMode('joints'); } else if (st.on && (st.mode === 'joints' || !st.playing)) exit(false); }, 0); });
    window.addEventListener('pointerdown', down, true);
    window.addEventListener('pointermove', move, true);
    window.addEventListener('pointerup', up, true);
    window.addEventListener('keydown', key, true);
    window.addEventListener('resize', place);
    setInterval(() => {                                       // a clip started from the bar: the bones stay editable in retarget
      if (!st.on) return;
      st.playing = !V().rest;
      if (st.playing && st.mode === 'joints') { restoreJoints(); st.mode = 'retarget'; st.hist = []; st.hi = -1; commit(); syncPanel(); }
      place();
    }, 300);
    const wait = setInterval(() => { if (C().card) { clearInterval(wait); loadOffsets(); } }, 800);
  }, 700);
}
init();
