// AutoRig task viewer · the face rig ON the body (owner 2026-12-03: the face is rigged and animated on the whole
// character, nothing is cut off; the face clips have their own panel and play together with the body's clips).
//
// The server makes a patch (mt/face_onbody.py -> <run>/face/onbody.glb): the face skin with its expression targets,
// the eyeballs, sockets and mouth, skinned to the body's joints BY NAME plus six face bones. Here the patch is put on
// the loaded body: its meshes are bound to the body's own bones, the face bones become children of the body's Head,
// the body triangles the patch replaces are taken out of the body's index, and a second mixer plays the face clips.
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js';

const C = () => window.__t4card;
const V = () => window.__t4viewer;
const RU = () => !!(C() && C().RU);
const st = { on: false, loading: false, key: '', meshes: [], hidden: [], bones: [], mixer: null, clips: [], action: null, clip: '',
  wrapped: false, last: 0, raf: 0, bar: null, shown: true, root: null };
const mem = { get(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }, set(k, v) { try { localStorage.setItem(k, v); } catch (e) { /* private mode */ } } };

function bodyMeshes() { const I = V() && V().internals; return I ? I.meshes.filter((m) => m.isSkinnedMesh && !m.userData.t4faceon) : []; }
function bodyMaterial(name) {
  for (const m of bodyMeshes()) {
    const orig = m.userData.t4mats || (Array.isArray(m.material) ? m.material : [m.material]);
    for (let i = 0; i < orig.length; i++) if (orig[i] && orig[i].name === name) return { mesh: m, i };
  }
  return null;
}
// the body mesh a `hide` entry speaks of: the same vertex and triangle counts (names differ between loaders)
function meshOf(h, taken) {
  for (const m of bodyMeshes()) {
    const g = m.geometry;
    if (taken.has(m) || !g.index) continue;
    const idx = g.userData.t4faceFull || g.index;
    if (g.attributes.position.count === h.vertices && idx.count === h.triangles * 3) return m;
  }
  return null;
}
function bits(b64) { const s = atob(b64), a = new Uint8Array(s.length); for (let i = 0; i < s.length; i++) a[i] = s.charCodeAt(i); return a; }

function detach() {
  const I = V() && V().internals;
  for (const h of st.hidden) { const g = h.mesh.geometry; if (g.userData.t4faceFull) { g.setIndex(g.userData.t4faceFull); delete g.userData.t4faceFull; } }
  for (const m of st.meshes) { if (m.parent) m.parent.remove(m); if (I) { const k = I.meshes.indexOf(m); if (k >= 0) I.meshes.splice(k, 1); } }
  for (const b of st.bones) if (b.parent) b.parent.remove(b);
  if (st.mixer) st.mixer.stopAllAction();
  Object.assign(st, { on: false, meshes: [], hidden: [], bones: [], mixer: null, clips: [], action: null, root: null });
  if (st.bar) st.bar.hidden = true;
}

async function attach(url, key) {
  const v = V(), I = v && v.internals;
  if (!I || st.loading || !bodyMeshes().length) return false;
  st.loading = true;
  try {
    const T = I.THREE;
    const gltf = await new GLTFLoader().loadAsync(url);
    const info = ((gltf.parser.json.extras || {}).faceon) || {};
    const body = bodyMeshes();
    if (!body.length) return false;
    const ref = body[0], bsk = ref.skeleton;
    const byName = new Map();
    for (const m of body) m.skeleton.bones.forEach((b, i) => { if (!byName.has(b.name)) byName.set(b.name, { bone: b, inv: m.skeleton.boneInverses[i] }); });
    const head = byName.get(info.head || 'Head');
    if (!head) throw new Error('the body has no Head bone');
    // every body triangle the patch replaces must be found, or the patch is not for this file
    const taken = new Set(), hidden = [];
    for (const h of info.hide || []) {
      const m = meshOf(h, taken);
      if (!m) throw new Error(`no body mesh of ${h.vertices} vertices / ${h.triangles} triangles (the rig changed since the face was built)`);
      taken.add(m); hidden.push({ mesh: m, drop: bits(h.drop), n: h.triangles });
    }
    const headBind = head.inv.clone().invert();              // the Head bone's bind matrix in the mesh's bind space
    const faceBones = new Map(), restQ = new Map();
    const patch = [];
    gltf.scene.updateMatrixWorld(true);
    gltf.scene.traverse((o) => { if (o.isSkinnedMesh) patch.push(o); });
    if (!patch.length) throw new Error('the patch has no mesh');
    for (const pm of patch) {
      const bones = [], invs = [];
      pm.skeleton.bones.forEach((pb, i) => {
        const hit = byName.get(pb.name);
        if (hit && !(info.face_bones || []).includes(pb.name)) { bones.push(hit.bone); invs.push(hit.inv.clone()); return; }
        let fbn = faceBones.get(pb.name);
        if (!fbn) {
          const M = pm.skeleton.boneInverses[i].clone().invert();      // the face bone's bind matrix, mesh space
          const local = headBind.clone().invert().multiply(M);
          fbn = new T.Bone(); fbn.name = pb.name;
          local.decompose(fbn.position, fbn.quaternion, fbn.scale);
          head.bone.add(fbn);
          faceBones.set(pb.name, fbn); restQ.set(pb.name, fbn.quaternion.clone());
          st.bones.push(fbn);
        }
        bones.push(fbn); invs.push(pm.skeleton.boneInverses[i].clone());
      });
      const want = pm.material && pm.material.userData && pm.material.userData.faceon_body_material ? pm.material.name : null;
      const mesh = new T.SkinnedMesh(pm.geometry, pm.material);
      mesh.name = pm.name || 'FaceOn';
      mesh.morphTargetInfluences = pm.morphTargetInfluences ? pm.morphTargetInfluences.slice() : undefined;
      mesh.morphTargetDictionary = pm.morphTargetDictionary;
      mesh.userData.t4faceon = true; mesh.userData.t4faceMat = want; mesh.userData.t4faceOwn = pm.material;
      mesh.castShadow = true; mesh.receiveShadow = true; mesh.frustumCulled = false;
      ref.parent.add(mesh);
      mesh.position.copy(ref.position); mesh.quaternion.copy(ref.quaternion); mesh.scale.copy(ref.scale);
      mesh.updateMatrixWorld(true);
      mesh.bind(new T.Skeleton(bones, invs), ref.bindMatrix);
      st.meshes.push(mesh);
    }
    // clips: the eye and lid turns are about the face frame's axes, on top of the bone's rest turn under the Head
    let root = ref; while (root.parent && !root.parent.isScene) root = root.parent;
    st.root = root;
    st.clips = (gltf.animations || []).map((clip) => {
      const tracks = [];
      for (const tr of clip.tracks) {
        const dot = tr.name.lastIndexOf('.'), node = tr.name.slice(0, dot), prop = tr.name.slice(dot + 1);
        if (prop === 'quaternion' && restQ.has(node)) {
          const q0 = restQ.get(node), q = new T.Quaternion(), vals = new Float32Array(tr.values.length);
          for (let i = 0; i < tr.values.length; i += 4) { q.fromArray(tr.values, i).premultiply(q0); q.toArray(vals, i); }
          tracks.push(new T.QuaternionKeyframeTrack(`${faceBones.get(node).uuid}.quaternion`, tr.times, vals));
        } else if (prop === 'morphTargetInfluences') {
          for (const m of st.meshes) if (m.morphTargetInfluences && m.morphTargetInfluences.length * tr.times.length === tr.values.length) tracks.push(new T.NumberKeyframeTrack(`${m.uuid}.morphTargetInfluences`, tr.times, tr.values));
        }
      }
      // one track per mesh is enough: the loader repeats the weights track for every primitive
      const seen = new Set(), uniq = tracks.filter((t) => (seen.has(t.name) ? false : (seen.add(t.name), true)));
      return new T.AnimationClip(clip.name, clip.duration, uniq);
    }).filter((c) => c.tracks.length);
    st.mixer = new T.AnimationMixer(root);
    st.hidden = hidden;
    st.on = true; st.key = key; st.shown = null;
    wrap(); sync(); bar();
    const want = mem.get('t4-face-clip');
    play(want != null && (want === '' || st.clips.some((c) => c.name === want)) ? want : (st.clips.some((c) => c.name === 'Idle') ? 'Idle' : ''));
    I.redraw();
    return true;
  } catch (e) {
    console.warn('t4 face on body', e);
    detach();
    return false;
  } finally { st.loading = false; }
}

// The patch is shown in the normal view. In the weight, object and material views the body is drawn whole again (those
// views colour the body's own vertices).
function plain() {
  const b = bodyMeshes()[0];
  if (!b) return false;
  if (b.geometry.userData.t4weights) return false;
  if (C() && C().layerOn) return false;
  return true;
}
function sync() {
  if (!st.on) return;
  const show = plain();
  if (show !== st.shown) {
    st.shown = show;
    for (const h of st.hidden) {
      const g = h.mesh.geometry;
      if (show && !g.userData.t4faceFull) {
        const full = g.index, a = full.array, keep = new a.constructor(a.length);
        let k = 0;
        for (let t = 0; t < h.n; t++) if (!((h.drop[t >> 3] >> (t & 7)) & 1)) { keep[k++] = a[3 * t]; keep[k++] = a[3 * t + 1]; keep[k++] = a[3 * t + 2]; }
        g.userData.t4faceFull = full;
        g.setIndex(new full.constructor(keep.slice(0, k), 1));
      } else if (!show && g.userData.t4faceFull) { g.setIndex(g.userData.t4faceFull); delete g.userData.t4faceFull; }
    }
    for (const m of st.meshes) m.visible = show;
    try { V().internals.invalidatePick(); } catch (e) { /* older viewer */ }
  }
  if (!show) return;
  for (const m of st.meshes) {                               // the body's material of the moment (looks, clay, texture size)
    if (!m.userData.t4faceMat) continue;
    const hit = bodyMaterial(m.userData.t4faceMat);
    if (!hit) continue;
    const cur = hit.mesh.material;
    const mat = Array.isArray(cur) ? cur[hit.i] : cur;
    if (mat && m.material !== mat) m.material = mat;
  }
}
function wrap() {
  if (st.wrapped) return;
  const R = V().internals.renderer, draw = R.render.bind(R);
  R.render = (scene, camera) => {
    try {
      if (st.on && scene && scene.isScene) {
        if (!st.meshes[0] || !st.meshes[0].parent || !bodyMeshes().length) detach();      // another model was loaded
        else {
          sync();
          const now = performance.now(), dt = st.last ? Math.min((now - st.last) / 1000, 0.1) : 0;
          st.last = now;
          if (st.mixer && st.action) st.mixer.update(dt);
        }
      }
    } catch (e) { console.warn('t4 face on body', e); }
    return draw(scene, camera);
  };
  st.wrapped = true;
  const tick = () => {                                       // the face plays while the body stands still or is paused
    st.raf = requestAnimationFrame(tick);
    if (st.on && st.action && st.shown && !document.hidden) { try { V().internals.redraw(); } catch (e) { /* no model */ } }
  };
  tick();
}
function play(name) {
  if (!st.mixer) return;
  if (st.action) { st.action.stop(); st.action = null; }
  for (const m of st.meshes) if (m.morphTargetInfluences) m.morphTargetInfluences.fill(0);
  st.mixer.stopAllAction();
  st.clip = name || '';
  const clip = st.clips.find((c) => c.name === name);
  if (clip) { st.action = st.mixer.clipAction(clip); st.action.reset().play(); st.last = 0; }
  else for (const b of st.bones) { /* rest */ }
  mem.set('t4-face-clip', st.clip);
  if (st.bar) st.bar.querySelectorAll('[data-fclip]').forEach((b) => b.classList.toggle('on', b.dataset.fclip === st.clip));
  try { V().internals.redraw(); } catch (e) { /* no model */ }
}
const NAMES = { Idle: 'Покой', Blink: 'Моргание', 'Look Around': 'Взгляд по сторонам', Talk: 'Речь', Smile: 'Улыбка', Surprise: 'Удивление', Angry: 'Злость' };
function bar() {
  const clips = document.getElementById('t4-clips');
  if (!clips) return;
  if (!st.bar) {
    const css = document.createElement('style');
    css.textContent = '.t4-fclips{margin-bottom:6px}.t4-fclips>span{align-self:center;padding:0 8px 0 6px;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:var(--dim);font-weight:600;flex:none}';
    document.head.append(css);
    st.bar = document.createElement('div');
    st.bar.className = 't4-clips t4-fclips'; st.bar.id = 't4-fclips';
    clips.parentNode.insertBefore(st.bar, clips);
  }
  st.bar.textContent = '';
  const lab = document.createElement('span'); lab.textContent = RU() ? 'Лицо' : 'Face';
  st.bar.append(lab);
  const mk = (name, label) => { const b = document.createElement('button'); b.type = 'button'; b.className = 't4-chipbtn'; b.dataset.fclip = name; b.textContent = label; b.onclick = () => play(name); st.bar.append(b); };
  mk('', RU() ? 'Нет' : 'None');
  for (const c of st.clips) mk(c.name, RU() ? (NAMES[c.name] || c.name) : c.name);
  st.bar.hidden = false;
}

// The card says when a patch is ready (face.body.onbody); it is put on once per model and patch.
function check() {
  const c = C() && C().card, v = V();
  if (!c || !v || !v.hasModel || st.loading) return;
  const ob = (((c.face || {}).body || {}).onbody) || null;
  if (C().faceShown) { if (st.on) detach(); return; }       // the separate head is on screen
  if (!ob || !ob.ready) { if (st.on) detach(); return; }
  // 2026-12-03: shown only where the agent saw a face that can be rigged and the face skin is dense enough; on a
  // creature without a human face and on a low-poly head the patch damaged the picture (583a4506, a46813bf)
  const sure = ((c.agent || {}).face_riggable === true) && Number(ob.replaced_triangles || 0) >= 3000;
  if (!sure && !window.__t4faceonForce) { if (st.on) detach(); return; }
  const key = `${c.run_id}:${ob.at || ''}:${bodyMeshes().map((m) => m.uuid).join(',')}`;
  if (st.on && st.key === key) return;
  if (st.failed === key) return;
  if (st.on) detach();
  attach(window.__t4faceonUrl || `/api/mt/task-card/${C().taskId}/face-on.glb?v=${encodeURIComponent(ob.at || '')}`, key).then((ok) => { if (!ok) st.failed = key; });
}
setInterval(check, 1500);
// for checks: hold the face clip at a moment (seconds); seek(null) lets it run again
function seek(t) { if (!st.action) return; if (t == null) { st.action.paused = false; return; } st.action.paused = true; st.action.time = t; st.mixer.update(0); try { V().internals.redraw(); } catch (e) { /* no model */ } }
window.__t4faceon = { get state() { return { on: st.on, clip: st.clip, clips: st.clips.map((c) => c.name), meshes: st.meshes.length, hidden: st.hidden.length, bones: st.bones.map((b) => b.name), shown: st.shown, failed: st.failed || null }; }, play, detach, check, seek };
