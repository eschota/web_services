// AutoRig car viewer: a rigged car drives on the Real Cars physics port (rcphys.js).
//   car.html?glb=<url of a rigged GLB>&front=+z      (no glb: a stand-in car, to try the engine)
// The page finds the four wheels of the rig (bones or nodes named wheel / tire, else the four lowest round parts),
// measures the car, builds a vehicle setup from that geometry and drives it: a demo run first (launch, slalom, brake,
// ramp, roll-over bank), the player takes over with the first key press.
import * as THREE from 'three';
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js';
import * as RC from './rcphys.js';

const params = new URLSearchParams(location.search);
const RU = (navigator.language || '').toLowerCase().startsWith('ru') || params.get('lang') === 'ru';
const T = (en, ru) => (RU ? ru : en);
const $ = (id) => document.getElementById(id);

// ------------------------------------------------------------------------------------------------ scene
const renderer = new THREE.WebGLRenderer({ antialias: true, canvas: $('view') });
renderer.setPixelRatio(Math.min(devicePixelRatio, 2));
renderer.shadowMap.enabled = true;
renderer.shadowMap.type = THREE.PCFSoftShadowMap;
renderer.toneMapping = THREE.ACESFilmicToneMapping;
const scene = new THREE.Scene();
scene.background = new THREE.Color(0x10141c);
scene.fog = new THREE.Fog(0x10141c, 90, 320);
const camera = new THREE.PerspectiveCamera(50, 1, 0.1, 800);
scene.add(new THREE.HemisphereLight(0xcfe0ff, 0x1a1c22, 1.1));
const sun = new THREE.DirectionalLight(0xffffff, 2.2);
sun.position.set(18, 30, -12);
sun.castShadow = true;
sun.shadow.mapSize.set(2048, 2048);
Object.assign(sun.shadow.camera, { left: -14, right: 14, top: 14, bottom: -14, near: 1, far: 90 });
sun.shadow.bias = -0.0004;
scene.add(sun, sun.target);

function gridTexture() {                                     // one tile = 10 m: 1 m lines, a bright 10 m frame, 5 m cross
  const c = document.createElement('canvas'); c.width = c.height = 512;
  const g = c.getContext('2d');
  g.fillStyle = '#1d232d'; g.fillRect(0, 0, 512, 512);
  g.fillStyle = '#222935'; g.fillRect(0, 0, 256, 256); g.fillRect(256, 256, 256, 256);   // a faint 5 m checker
  g.strokeStyle = '#39424f'; g.lineWidth = 1.5;                                             // every metre
  for (let i = 0; i <= 512; i += 51.2) { g.beginPath(); g.moveTo(i, 0); g.lineTo(i, 512); g.moveTo(0, i); g.lineTo(512, i); g.stroke(); }
  g.strokeStyle = '#5d6b80'; g.lineWidth = 3;                                               // every 5 m
  g.beginPath(); g.moveTo(256, 0); g.lineTo(256, 512); g.moveTo(0, 256); g.lineTo(512, 256); g.stroke();
  g.strokeStyle = '#8fa2bd'; g.lineWidth = 5; g.strokeRect(0, 0, 512, 512);                 // every 10 m
  const t = new THREE.CanvasTexture(c); t.wrapS = t.wrapT = THREE.RepeatWrapping; t.repeat.set(200, 200); t.anisotropy = 16;
  t.colorSpace = THREE.SRGBColorSpace;
  return t;
}
const groundMat = new THREE.MeshStandardMaterial({ map: gridTexture(), roughness: 0.95 });
const ground = new THREE.Mesh(new THREE.PlaneGeometry(2000, 2000), groundMat);   // one tile = 10 m, minor lines 2.5 m
ground.rotation.x = -Math.PI / 2; ground.receiveShadow = true; scene.add(ground);
{                                                            // the straight: lane lines and distance marks
  const white = new THREE.MeshBasicMaterial({ color: 0xe9eef5 }), amber = new THREE.MeshBasicMaterial({ color: 0xffc857 });
  const strip = (x, z, w, l, m) => { const q = new THREE.Mesh(new THREE.PlaneGeometry(w, l), m); q.rotation.x = -Math.PI / 2; q.position.set(x, 0.012, z); scene.add(q); };
  for (let z = -20; z < 420; z += 6) strip(0, z + 1.5, 0.16, 3, white);                    // dashes: 3 m on, 3 m off
  for (const x of [-3.6, 3.6]) strip(x, 200, 0.16, 440, white);                             // lane edges
  for (let z = 0; z <= 400; z += 50) {
    strip(0, z, 7.2, 0.35, amber);
    const c = document.createElement('canvas'); c.width = 256; c.height = 128;
    const g = c.getContext('2d'); g.fillStyle = '#ffc857'; g.font = 'bold 96px system-ui, sans-serif'; g.textAlign = 'center'; g.textBaseline = 'middle';
    g.fillText(`${z}`, 128, 70);
    const tx = new THREE.CanvasTexture(c); tx.colorSpace = THREE.SRGBColorSpace;
    const lab = new THREE.Mesh(new THREE.PlaneGeometry(3, 1.5), new THREE.MeshBasicMaterial({ map: tx, transparent: true }));
    lab.rotation.x = -Math.PI / 2; lab.rotation.z = Math.PI; lab.position.set(-5.4, 0.014, z); scene.add(lab);
  }
}
// the demo ground of the engine, as meshes (the same numbers as RC.demoGround)
const propMat = new THREE.MeshStandardMaterial({ color: 0x3b4558, roughness: 0.9, side: THREE.DoubleSide, flatShading: true });
function prism(poly, axis, from, to) {                     // a 2D profile [[a, y], ...] extruded along x or z
  const at = (a, y, t) => (axis === 'x' ? [t, y, a] : [a, y, t]);   // 'x': the profile lies in (z, y); 'z': in (x, y)
  const pos = [];
  const tri = (p, q, r) => pos.push(...p, ...q, ...r);
  for (let k = 1; k < poly.length - 1; k++) {                       // the two caps (both windings: the material is double-sided)
    tri(at(poly[0][0], poly[0][1], from), at(poly[k][0], poly[k][1], from), at(poly[k + 1][0], poly[k + 1][1], from));
    tri(at(poly[0][0], poly[0][1], to), at(poly[k][0], poly[k][1], to), at(poly[k + 1][0], poly[k + 1][1], to));
  }
  for (let k = 0; k < poly.length; k++) {                           // the sides
    const a = poly[k], b = poly[(k + 1) % poly.length];
    const a0 = at(a[0], a[1], from), a1 = at(a[0], a[1], to), b0 = at(b[0], b[1], from), b1 = at(b[0], b[1], to);
    tri(a0, b0, b1); tri(a0, b1, a1);
  }
  const geo = new THREE.BufferGeometry();
  geo.setAttribute('position', new THREE.Float32BufferAttribute(pos, 3));
  geo.computeVertexNormals();
  const m = new THREE.Mesh(geo, propMat); m.castShadow = m.receiveShadow = true;
  scene.add(m); return m;
}
prism([[40, 0], [52, 1.6], [52, 0]], 'x', -64, -56);                               // kicker ramp: z 40..52, x -24..-16
prism([[10, 0], [14, 1.5], [18, 1.5], [22, 0]], 'z', -30, 30);                    // roll-over bank

// ------------------------------------------------------------------------------------------------ the car model
const car = { root: new THREE.Group(), wheels: [], body: null, geo: null };
scene.add(car.root);

function standIn() {                                       // a plain car of boxes and cylinders (no GLB given)
  const g = new THREE.Group();
  const paint = new THREE.MeshStandardMaterial({ color: 0xe0b020, roughness: 0.45, metalness: 0.3 });
  const dark = new THREE.MeshStandardMaterial({ color: 0x15171c, roughness: 0.8 });
  const body = new THREE.Mesh(new THREE.BoxGeometry(1.8, 0.62, 4.3), paint); body.position.y = 0.72;
  const cabin = new THREE.Mesh(new THREE.BoxGeometry(1.56, 0.5, 2.1), new THREE.MeshStandardMaterial({ color: 0x1c2733, roughness: 0.2, metalness: 0.6 }));
  cabin.position.set(0, 1.27, -0.25);
  g.add(body, cabin);
  const wheels = [];
  for (const [name, x, z] of [['Wheel_FL', 0.8, 1.31], ['Wheel_FR', -0.8, 1.31], ['Wheel_RL', 0.8, -1.31], ['Wheel_RR', -0.8, -1.31]]) {
    const w = new THREE.Group(); w.name = name; w.position.set(x, 0.325, z);
    const tyre = new THREE.Mesh(new THREE.CylinderGeometry(0.325, 0.325, 0.22, 28), dark); tyre.rotation.z = Math.PI / 2;
    const rim = new THREE.Mesh(new THREE.BoxGeometry(0.24, 0.42, 0.08), new THREE.MeshStandardMaterial({ color: 0xb8bcc4, metalness: 0.8, roughness: 0.3 }));
    w.add(tyre, rim); g.add(w); wheels.push(w);
  }
  g.traverse((o) => { if (o.isMesh) o.castShadow = true; });
  return g;
}

// The box of a model as it stands: a skinned mesh is measured with its skin applied (its raw geometry is in bind space,
// which may be turned against the skeleton - the pickup's and the SUV's boxes came out a quarter turn off).
function modelBox(root) {
  const box = new THREE.Box3(), b = new THREE.Box3();
  root.updateMatrixWorld(true);                            // (a skinned mesh renews its bind inverse only here)
  root.traverse((o) => {
    if (!o.isMesh || !o.geometry) return;
    if (o.isSkinnedMesh) { o.skeleton.update(); o.computeBoundingBox(); b.copy(o.boundingBox); }
    else { if (!o.geometry.boundingBox) o.geometry.computeBoundingBox(); b.copy(o.geometry.boundingBox); }
    box.union(b.applyMatrix4(o.matrixWorld));
  });
  return box;
}
const FRONTS = { '+z': 0, '-z': Math.PI, '+x': -Math.PI / 2, '-x': Math.PI / 2 };
// Wheels of a rig: named nodes first; the corner comes from the position, never from the name.
function findWheels(model) {
  const named = [];
  model.updateWorldMatrix(true, true);
  model.traverse((o) => { if (/wheel|tire|tyre/i.test(o.name) && !/steer|_end$|arch|well|house|brake|caliper/i.test(o.name)) named.push(o); });
  // a rig's wheels are its wheel BONES: a skinned wheel mesh of the same name must stay where it is (moving a skinned
  // mesh moves its skin a second time - the pickup f5e41f6b lost its wheels that way)
  const bones = named.filter((o) => o.isBone);
  if (bones.length >= 4) named.splice(0, named.length, ...bones);
  // keep the outermost node of every named chain (a wheel bone under a wheel group counts once)
  const tops = named.filter((o) => { for (let p = o.parent; p; p = p.parent) if (named.includes(p)) return false; return true; });
  const P = tops.map((o) => ({ o, p: o.getWorldPosition(new THREE.Vector3()) }));
  if (P.length < 4) return null;
  const cx = P.reduce((s, a) => s + a.p.x, 0) / P.length, cz = P.reduce((s, a) => s + a.p.z, 0) / P.length;
  const pick = (sx, sz) => P.filter((a) => Math.sign(a.p.x - cx) === sx && Math.sign(a.p.z - cz) === sz)
    .sort((a, b) => Math.abs(b.p.x - cx) + Math.abs(b.p.z - cz) - Math.abs(a.p.x - cx) - Math.abs(a.p.z - cz))[0];
  const c = { FL: pick(1, 1), FR: pick(-1, 1), RL: pick(1, -1), RR: pick(-1, -1) };
  return c.FL && c.FR && c.RL && c.RR ? c : null;
}

async function loadCar() {
  let url = params.get('glb');
  let model, rig = null;
  const run = params.get('run');
  if (run && /^[0-9a-f]{12,40}$/.test(run)) {              // an AutoRig vehicle rig: the GLB and the rig's own record
    url = `/api/mt/files/${run}/rig/rigged.glb`;
    rig = await fetch(`/api/mt/files/${run}/rig/rig.json`).then((r) => (r.ok ? r.json() : null)).catch(() => null);
  }
  car.rig = rig;
  if (url) {
    const gltf = await new GLTFLoader().loadAsync(url);
    model = gltf.scene;
    model.traverse((o) => { if (o.isMesh) { o.castShadow = true; o.frustumCulled = false; } });
  } else model = standIn();
  // canonical frame: front to +Z, metres, standing on y = 0, centred between the axles
  const holder = new THREE.Group();
  holder.add(model);
  const veh = (rig && rig.vehicle) || {};
  holder.rotation.y = FRONTS[params.get('front') || veh.forward_axis || (rig && rig.forward_axis) || '+z'] ?? 0;
  holder.updateWorldMatrix(true, true);
  let box = modelBox(holder);
  // real size: the rig's own height when it has one, else a car wheel is about 0.34 m in radius, else 1.5 m tall
  const rw = (veh.wheels || []).map((w) => Number(w.radius)).filter((r) => r > 0);
  const meanR = rw.length ? rw.reduce((a, b) => a + b, 0) / rw.length : 0;
  const hUnits = box.max.y - box.min.y;
  // (a wheel alone misjudges cars with big or small wheels, a wheelbase alone misjudges short and long cars: the mean)
  const wz = (veh.wheels || []).map((w) => (w.center || [0, 0, 0]));
  const fwdAxis = /x/.test(veh.forward_axis || (rig && rig.forward_axis) || '+z') ? 0 : 2;
  const wbUnits = wz.length >= 4 ? Math.max(...wz.map((c) => c[fwdAxis])) - Math.min(...wz.map((c) => c[fwdAxis])) : 0;
  const byWheel = meanR ? 0.34 / meanR : 0, byBase = wbUnits > 0 ? 2.65 / wbUnits : 0;
  const scale = Number(params.get('scale')) || (rig && rig.height_m ? rig.height_m / hUnits
    : byWheel && byBase ? (byWheel + byBase) / 2 : byWheel || byBase || (hUnits > 4 || hUnits < 0.6 ? 1.5 / hUnits : 1));
  holder.scale.setScalar(scale);
  holder.updateWorldMatrix(true, true);
  car.scale = scale;
  const found = findWheels(holder);
  if (!found) throw new Error(T('four wheels were not found in this rig', 'в этом риге не найдены четыре колеса'));
  box = modelBox(holder);
  const wp = {};
  for (const k of ['FL', 'FR', 'RL', 'RR']) wp[k] = found[k].p.clone();
  const mid = new THREE.Vector3((wp.FL.x + wp.FR.x + wp.RL.x + wp.RR.x) / 4, box.min.y, (wp.FL.z + wp.FR.z + wp.RL.z + wp.RR.z) / 4);
  holder.position.sub(mid);                                // root = on the ground between the axles
  holder.updateWorldMatrix(true, true);
  box = modelBox(holder);
  const geo = { name: params.get('name') || 'car', wheels: {}, body: { min: box.min.toArray(), max: box.max.toArray() },
    drivenAxles: params.get('drive') || 'Rear' };
  car.wheels = [];
  for (const k of ['FL', 'FR', 'RL', 'RR']) {
    const o = found[k].o, p = o.getWorldPosition(new THREE.Vector3());
    const rr = (veh.wheels || []).find((w) => String(w.node || '').toLowerCase() === o.name.toLowerCase());
    const r = rr && rr.radius > 0 ? rr.radius * scale : Math.max(0.12, p.y);   // the rig's fitted radius, else the centre height
    // a wheel fused into the body is often fitted too far inboard: a wheel stands near the side of the car
    const half = (box.max.x - box.min.x) / 2, wW = rr && rr.width > 0 ? Math.min(rr.width * scale, 0.9 * r) : 0.68 * r;
    const x = Math.abs(p.x) + 0.5 * wW < 0.8 * half ? Math.sign(p.x) * (0.95 * half - 0.5 * wW) : p.x;
    geo.wheels[k] = { x, y: p.y, z: p.z, r, w: wW };
    // the wheel leaves the rig's hierarchy and hangs on the scene: the engine gives it its world pose
    const pivot = new THREE.Group();
    scene.add(pivot);
    pivot.position.copy(p);
    pivot.attach(o);
    car.wheels.push({ pivot, rest: p.clone() });
  }
  car.root.add(holder);
  car.geo = geo;
  car.setup = RC.setupFromGeometry(geo);
  car.vehicle = new RC.Vehicle(car.setup, { ground: RC.demoGround });
  car.vehicle.reset([0, 0, 0]);
  document.title = `${(rig && rig.category_detail && rig.category_detail.what) || (veh.detect && veh.detect.evidence && veh.detect.evidence.vision_what) || 'car'} · AutoRig car drive`;
  $('name').textContent = `${Math.round(car.setup.Physics.MassKg)} kg · ${T('wheelbase', 'база')} ${car.setup.Physics.WheelbaseM.toFixed(2)} m · ${car.setup.DrivenAxles}`;
}

// ------------------------------------------------------------------------------------------------ input and the demo run
const keys = {};
let manual = false;
const MAP = { KeyW: 'forward', ArrowUp: 'forward', KeyS: 'back', ArrowDown: 'back', KeyA: 'left', ArrowLeft: 'left',
  KeyD: 'right', ArrowRight: 'right', Space: 'handbrake' };
addEventListener('keydown', (e) => {
  if (e.code === 'KeyR') { car.vehicle.reset([0, 0, 0]); demoT = 0; manual = false; note(''); return; }
  if (e.code === 'KeyF') { flip(); return; }
  if (!MAP[e.code]) return;
  e.preventDefault(); keys[MAP[e.code]] = true;
  if (!manual) { manual = true; note(T('You drive. R: start again, F: back on the wheels.', 'Управление у вас. R — сначала, F — поставить на колёса.')); }
});
addEventListener('keyup', (e) => { if (MAP[e.code]) keys[MAP[e.code]] = false; });
for (const b of document.querySelectorAll('[data-key]')) {     // touch buttons
  const k = b.dataset.key;
  const on = (e) => { e.preventDefault(); keys[k] = true; manual = true; }, off = (e) => { e.preventDefault(); keys[k] = false; };
  b.addEventListener('pointerdown', on); b.addEventListener('pointerup', off); b.addEventListener('pointerleave', off);
}
function flip() {                                           // back on the wheels where it lies
  const v = car.vehicle, p = v.rootPosition, f = [2 * (v.q[0] * v.q[2] + v.q[3] * v.q[1]), 0, 1 - 2 * (v.q[0] * v.q[0] + v.q[1] * v.q[1])];
  v.reset([p[0], RC.demoGround(p[0], p[2]).y + 0.3, p[2]], Math.atan2(f[0], f[2]));
}
let demoT = 0;
const DEMO = [                                              // [until s, label, command(vehicle, t)]
  [1.0, ['Standing on the springs', 'Стоит на подвеске'], () => ({ throttle: 0, brake: 0.3, steer: 0 })],
  [4.6, ['Full throttle', 'Разгон в пол'], () => ({ throttle: 1, brake: 0, steer: 0 })],
  // the slalom of a demo never tips the car: it is driven at about 50 km/h and the steering backs off as the body leans
  [9.5, ['Slalom', 'Змейка'], (v, t) => ({ throttle: v.tele.speedKmh < 48 ? 0.4 : 0, brake: v.tele.speedKmh > 56 ? 0.35 : 0,
    // (a narrow, tall car gets a gentler slalom: amplitude by track / (2 x centre-of-mass height))
    steer: 0.42 * THREE.MathUtils.clamp(v.P.FrontTrackM / (2 * v.P.CenterOfMassM.y) / 1.35, 0.3, 1) * Math.sin((t - 4.6) * 2.2)
      * THREE.MathUtils.clamp((v.tele.upDot - 0.9) / 0.08, 0, 1) })],
  [12.5, ['Full braking, ABS', 'Торможение в пол, АБС'], () => ({ throttle: 0, brake: 1, steer: 0 })],
  [13.2, ['', ''], (v) => ({ throttle: 0, brake: 1, steer: 0, reset: [-60, 0, 8] })],
  [18.6, ['Ramp jump', 'Прыжок с трамплина'], (v) => ({ throttle: v.rootPosition[2] < 38 ? 0.85 : 0.1, brake: 0, steer: THREE.MathUtils.clamp((v.rootPosition[0] + 60) * 0.2, -0.3, 0.3) })],
  [21.0, ['Landing, braking', 'Приземление, торможение'], () => ({ throttle: 0, brake: 0.8, steer: 0 })],
  [21.1, ['', ''], () => ({ throttle: 0, brake: 0, steer: 0, reset: [5, 0, 0], side: 28 })],
  [27.5, ['Sideways into the bank: roll-over', 'Боком в откос: переворот'], () => ({ throttle: 0, brake: 0, steer: 0 })],
];
function demo(dt) {
  const v = car.vehicle;
  demoT += dt;
  if (demoT > DEMO[DEMO.length - 1][0] + 1.5) { demoT = 0; v.reset([0, 0, 0]); }
  let prev = 0;
  for (const [until, label, fn] of DEMO) {
    if (demoT <= until) {
      const c = fn(v, demoT);
      if (c.reset && demoT - dt <= prev) { v.reset(c.reset); if (c.side) v.v = [c.side, 0, 0]; }
      v.set({ throttle: c.throttle, brake: c.brake, steer: c.steer, handbrake: 0, reverse: false });
      note(label[RU ? 1 : 0] ? `${T('Demo', 'Демо')}: ${label[RU ? 1 : 0]}  ·  ${T('press W A S D to drive', 'нажмите W A S D — управление ваше')}` : '');
      return;
    }
    prev = until;
  }
}
function note(text) { if ($('note').textContent !== text) $('note').textContent = text; }

// ------------------------------------------------------------------------------------------------ frame loop
const qv = new THREE.Quaternion(), qs = new THREE.Quaternion(), qr = new THREE.Quaternion(), ax = new THREE.Vector3();
const camPos = new THREE.Vector3(6, 3, -9), camLook = new THREE.Vector3();
function place() {
  const v = car.vehicle, p = v.rootPosition;
  car.root.position.set(p[0], p[1], p[2]);
  car.root.quaternion.set(v.q[0], v.q[1], v.q[2], v.q[3]);
  for (let i = 0; i < 4; i++) {
    const w = car.wheels[i], pose = v.wheelPose(i);
    w.pivot.position.set(pose.centre[0], pose.centre[1], pose.centre[2]);
    qv.set(v.q[0], v.q[1], v.q[2], v.q[3]);
    qs.setFromAxisAngle(ax.set(0, 1, 0), -pose.steer);     // + steer turns right = a negative turn about +Y here
    qr.setFromAxisAngle(ax.set(1, 0, 0), pose.spin);       // rolling forward (+Z) = a positive turn about +X (left)
    w.pivot.quaternion.copy(qv).multiply(qs).multiply(qr);
  }
}
function hud() {
  const t = car.vehicle.tele;
  $('speed').textContent = Math.abs(Math.round(t.speedKmh || 0));
  $('gear').textContent = t.gear < 0 ? 'R' : t.gear === 0 ? 'N' : String(t.gear);
  $('rpm').style.width = `${Math.min(100, (t.rpm || 0) / 70)}%`;
  $('rpm').classList.toggle('red', t.rpm > 6400);
  $('abs').classList.toggle('on', t.abs > 0.05); $('tcs').classList.toggle('on', t.tcs > 0.05); $('esc').classList.toggle('on', t.esc > 1);
  $('air').classList.toggle('on', t.grounded === 0); $('roof').classList.toggle('on', t.upDot < 0.3);
}
let last = performance.now();
function frame(now) {
  const dt = Math.min(0.05, (now - last) / 1000); last = now;
  const w = innerWidth, h = innerHeight;
  if (renderer.domElement.width !== Math.floor(w * renderer.getPixelRatio()) || renderer.domElement.height !== Math.floor(h * renderer.getPixelRatio())) {
    renderer.setSize(w, h, false); camera.aspect = w / h; camera.updateProjectionMatrix();
  }
  if (car.vehicle) {
    if (manual) RC.arcade(car.vehicle, keys); else demo(dt);
    car.vehicle.step(dt);
    place(); hud();
    const v = car.vehicle, p = v.rootPosition, L = car.setup.Physics.WheelbaseM;
    const f = RC && [2 * (v.q[0] * v.q[2] + v.q[3] * v.q[1]), 0, 1 - 2 * (v.q[0] * v.q[0] + v.q[1] * v.q[1])];
    const fl = Math.hypot(f[0], f[2]) || 1;
    const want = new THREE.Vector3(p[0] - f[0] / fl * L * 2.6 + 1.2, p[1] + L * 0.95, p[2] - f[2] / fl * L * 2.6);
    camPos.lerp(want, 1 - Math.exp(-dt * 3.2));
    camLook.lerp(new THREE.Vector3(p[0], p[1] + L * 0.3, p[2]), 1 - Math.exp(-dt * 8));
    camera.position.copy(camPos); camera.lookAt(camLook);
    sun.position.set(p[0] + 18, 30, p[2] - 12); sun.target.position.set(p[0], 0, p[2]);
  }
  renderer.render(scene, camera);
  requestAnimationFrame(frame);
}
loadCar().then(() => { $('load').hidden = true; window.__car = car; requestAnimationFrame(frame); })
  .catch((e) => { $('load').textContent = `${T('Could not start', 'Не удалось запустить')}: ${e.message}`; console.error(e); });
