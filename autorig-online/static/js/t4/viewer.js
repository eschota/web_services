// AutoRig task viewer (2026-11-10): three.js, PBR (IBL studio environment, ACES tone mapping, soft shadows).
// Owner 2026-11-29: «ВЬЮВЕР ДОЛЖЕН ПОКАЗЫВАТЬ ТОЛЬКО ОРИГИНАЛ, НИКАКИХ ОБЛЕГЧЕННЫХ КОПИЙ БЫТЬ НЕ ДОЛЖНО … это рабочий
// инструмент … работаем только с тем что загружает пользователь». The page loads the run's own GLB with its authored
// textures; nothing here asks for a reduced copy. Smaller textures exist only as the size switch the person clicks.
// One GLB in, everything else is computed here: the voxel build effect, the skeleton overlay, the weight colours.
import * as THREE from 'three';
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js';
import { OrbitControls } from 'three/addons/controls/OrbitControls.js';
import { RoomEnvironment } from 'three/addons/environments/RoomEnvironment.js';
import { MeshoptDecoder } from 'three/addons/libs/meshopt_decoder.module.js';
import { toCreasedNormals } from 'three/addons/utils/BufferGeometryUtils.js';

const INTERNAL_CLIPS = new Set(['rig_check']);
const VOXEL_RES = 46;            // cells along the model's longest side
const MAX_SAMPLES = 260000;      // vertices looked at when voxelizing
const CREASE = 40 * Math.PI / 180;   // a file without normals: edges softer than this are smoothed

const boneColor = (i, out = new THREE.Color()) => out.setHSL((i * 0.61803398875 + 0.07) % 1, 0.78, 0.52);
const ease = (t) => (t <= 0 ? 0 : t >= 1 ? 1 : t * t * (3 - 2 * t));

function discTexture(inner, outer) {
  const c = document.createElement('canvas');
  c.width = c.height = 128;
  const g = c.getContext('2d');
  const grad = g.createRadialGradient(64, 64, 0, 64, 64, 64);
  grad.addColorStop(0, inner);
  grad.addColorStop(1, outer);
  g.fillStyle = grad;
  g.fillRect(0, 0, 128, 128);
  const t = new THREE.CanvasTexture(c);
  t.colorSpace = THREE.SRGBColorSpace;
  return t;
}

function dotTexture() {
  const c = document.createElement('canvas');
  c.width = c.height = 64;
  const g = c.getContext('2d');
  g.beginPath(); g.arc(32, 32, 26, 0, Math.PI * 2); g.fillStyle = '#fff'; g.fill();
  g.lineWidth = 6; g.strokeStyle = 'rgba(0,0,0,.55)'; g.stroke();
  return new THREE.CanvasTexture(c);
}

async function fetchBuffer(url, onProgress, signal) {
  const res = await fetch(url, { credentials: 'same-origin', signal });
  if (!res.ok) throw Object.assign(new Error(`HTTP ${res.status}`), { status: res.status });
  const total = Number(res.headers.get('content-length')) || 0;
  if (!res.body || !total) return res.arrayBuffer();
  const reader = res.body.getReader();
  const out = new Uint8Array(total);
  let got = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (got + value.length > out.length) {           // a compressed transfer: the length was the wire size
      const rest = await new Response(new ReadableStream({
        start(ctl) { ctl.enqueue(value); },
        async pull(ctl) { const r = await reader.read(); if (r.done) ctl.close(); else ctl.enqueue(r.value); },
      })).arrayBuffer();
      const all = new Uint8Array(got + rest.byteLength);
      all.set(out.subarray(0, got)); all.set(new Uint8Array(rest), got);
      return all.buffer;
    }
    out.set(value, got);
    got += value.length;
    if (onProgress) onProgress(got / total, got, total);
  }
  return got === total ? out.buffer : out.buffer.slice(0, got);
}

// World position of a vertex as it is drawn: a skinned mesh is placed by its bones, not by its node (a model the
// pipeline stood upright carries the turn in a root node above the armature).
function worldPos(mesh, i, out) {
  if (mesh.isSkinnedMesh) mesh.getVertexPosition(i, out);
  else out.fromBufferAttribute(mesh.geometry.attributes.position, i);
  return out.applyMatrix4(mesh.matrixWorld);
}

function modelBox(meshes, box) {
  const v = new THREE.Vector3();
  box.makeEmpty();
  for (const m of meshes) {
    const n = m.geometry.attributes.position.count;
    const stride = Math.max(1, Math.ceil(n / 20000));
    for (let i = 0; i < n; i += stride) box.expandByPoint(worldPos(m, i, v));
  }
  return box;
}

// The box of the model's bulk: the 0.4 % of sampled vertices furthest out on each side of each axis do not count
// (a torn skin throws single vertices hundreds of heights away; a frame fitted to them shows nothing).
function modelBoxTrim(meshes, box) {
  const v = new THREE.Vector3(), xs = [], ys = [], zs = [];
  for (const m of meshes) {
    const n = m.geometry.attributes.position.count;
    const stride = Math.max(1, Math.ceil(n / 20000));
    for (let i = 0; i < n; i += stride) { worldPos(m, i, v); if (Number.isFinite(v.x + v.y + v.z)) { xs.push(v.x); ys.push(v.y); zs.push(v.z); } }
  }
  box.makeEmpty();
  if (!xs.length) return box;
  const cut = (a) => { a.sort((p, q) => p - q); const k = Math.floor(a.length * 0.004); return [a[k], a[a.length - 1 - k]]; };
  const [x0, x1] = cut(xs), [y0, y1] = cut(ys), [z0, z1] = cut(zs);
  box.min.set(x0, y0, z0); box.max.set(x1, y1, z1);
  return box.expandByVector(box.getSize(v).multiplyScalar(0.02));
}

// Surface voxels of the model in world space: cell centres, height 0..1 and the strongest bone of each cell.
function voxelize(meshes, box) {
  const size = box.getSize(new THREE.Vector3());
  const cell = Math.max(size.x, size.y, size.z, 1e-6) / VOXEL_RES;
  const nx = Math.max(1, Math.ceil(size.x / cell)), ny = Math.max(1, Math.ceil(size.y / cell)), nz = Math.max(1, Math.ceil(size.z / cell));
  const grid = new Int32Array(nx * ny * nz).fill(-1);
  const pos = [], bone = [], best = [];
  const v = new THREE.Vector3(), a = new THREE.Vector3(), b = new THREE.Vector3(), c = new THREE.Vector3();
  const put = (p, j, w) => {
    const ix = Math.min(nx - 1, Math.max(0, Math.floor((p.x - box.min.x) / cell)));
    const iy = Math.min(ny - 1, Math.max(0, Math.floor((p.y - box.min.y) / cell)));
    const iz = Math.min(nz - 1, Math.max(0, Math.floor((p.z - box.min.z) / cell)));
    const k = ix + nx * (iy + ny * iz);
    let id = grid[k];
    if (id < 0) {
      id = grid[k] = bone.length;
      pos.push(box.min.x + (ix + 0.5) * cell, box.min.y + (iy + 0.5) * cell, box.min.z + (iz + 0.5) * cell);
      bone.push(j); best.push(w);
    } else if (w > best[id]) { best[id] = w; bone[id] = j; }
  };
  let total = 0;
  for (const m of meshes) total += m.geometry.attributes.position.count;
  const stride = Math.max(1, Math.ceil(total / MAX_SAMPLES));
  let boneBase = 0;
  for (const m of meshes) {
    const g = m.geometry, P = g.attributes.position, J = g.attributes.skinIndex, W = g.attributes.skinWeight;
    const top = (i) => {
      if (!J || !W) return [-1, 0];
      let bj = 0, bw = -1;
      for (let k = 0; k < 4; k++) { const w = W.getComponent(i, k); if (w > bw) { bw = w; bj = J.getComponent(i, k); } }
      return [boneBase + bj, bw];
    };
    for (let i = 0; i < P.count; i += stride) {
      worldPos(m, i, v);
      const [j, w] = top(i);
      put(v, j, w);
    }
    // a low-poly model has triangles wider than a cell: fill them
    const idx = g.index;
    const tris = idx ? idx.count / 3 : P.count / 3;
    if (tris <= 60000) {
      for (let t = 0; t < tris; t++) {
        const i0 = idx ? idx.getX(t * 3) : t * 3, i1 = idx ? idx.getX(t * 3 + 1) : t * 3 + 1, i2 = idx ? idx.getX(t * 3 + 2) : t * 3 + 2;
        worldPos(m, i0, a); worldPos(m, i1, b); worldPos(m, i2, c);
        const n = Math.min(24, Math.ceil(Math.max(a.distanceTo(b), b.distanceTo(c), c.distanceTo(a)) / (cell * 0.7)));
        if (n < 2) continue;
        const [j, w] = top(i0);
        for (let p = 0; p <= n; p++) for (let q = 0; q <= n - p; q++) {
          const u = p / n, s = q / n, r = 1 - u - s;
          v.set(a.x * r + b.x * u + c.x * s, a.y * r + b.y * u + c.y * s, a.z * r + b.z * u + c.z * s);
          put(v, j, w * 0.5);
        }
      }
    }
    if (m.isSkinnedMesh) boneBase += 0;             // every mesh of a rig shares one skeleton
  }
  return { cell, pos: new Float32Array(pos), bone: Int32Array.from(bone), minY: box.min.y, height: Math.max(size.y, 1e-6) };
}

export function createViewer(host) {
  const renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, powerPreference: 'high-performance' });
  renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
  renderer.outputColorSpace = THREE.SRGBColorSpace;
  renderer.toneMapping = THREE.ACESFilmicToneMapping;
  renderer.toneMappingExposure = 1.0;
  renderer.shadowMap.enabled = true;
  renderer.shadowMap.type = THREE.PCFSoftShadowMap;
  renderer.localClippingEnabled = true;
  host.appendChild(renderer.domElement);

  const scene = new THREE.Scene();
  const pmrem = new THREE.PMREMGenerator(renderer);
  scene.environment = pmrem.fromScene(new RoomEnvironment(), 0.035).texture;
  scene.environmentIntensity = 0.85;
  pmrem.dispose();

  const camera = new THREE.PerspectiveCamera(32, 1, 0.01, 2000);
  const controls = new OrbitControls(camera, renderer.domElement);
  controls.enableDamping = true;
  controls.dampingFactor = 0.08;
  controls.autoRotateSpeed = 0.9;
  controls.zoomToCursor = true;

  const key = new THREE.DirectionalLight(0xfff2e2, 2.4);
  key.castShadow = true;
  key.shadow.mapSize.set(2048, 2048);
  key.shadow.bias = -0.0002;
  key.shadow.normalBias = 0.02;
  key.shadow.radius = 6;
  const rim = new THREE.DirectionalLight(0x8fb8ff, 1.1);
  const fill = new THREE.HemisphereLight(0xdfe8ff, 0x1a1c22, 0.35);
  scene.add(key, key.target, rim, fill);

  const ground = new THREE.Mesh(new THREE.CircleGeometry(1, 72), new THREE.ShadowMaterial({ opacity: 0.42 }));
  ground.rotation.x = -Math.PI / 2;
  ground.receiveShadow = true;
  const halo = new THREE.Mesh(new THREE.CircleGeometry(1, 72), new THREE.MeshBasicMaterial({
    map: discTexture('rgba(150,190,255,.16)', 'rgba(150,190,255,0)'), transparent: true, depthWrite: false, toneMapped: false,
  }));
  halo.rotation.x = -Math.PI / 2;
  scene.add(ground, halo);

  const loader = new GLTFLoader();
  loader.setMeshoptDecoder(MeshoptDecoder);

  const clip = new THREE.Plane(new THREE.Vector3(0, -1, 0), 1e9);
  const clay = new THREE.MeshStandardMaterial({ color: 0xb8bcc6, roughness: 0.62, metalness: 0.0 });
  const weightsMat = new THREE.MeshStandardMaterial({ vertexColors: true, roughness: 0.75, metalness: 0.0 });
  const dots = dotTexture();

  // ---------------------------------------------------------------- looks (2026-11-16): one click = a shader + a light
  // Every material of the model gets one chunk before its output; the uniforms are shared, so a look changes without
  // a recompile. uT4Mix blends the PBR result with the texture's own colour under a half-Lambert of the key light
  // (uT4Amb = how little the light matters, uT4Steps = two bands); the rim is a Fresnel term biased to a screen
  // direction (above-left), added last.
  const lookU = {
    uT4Mix: { value: 0 }, uT4Amb: { value: 0 }, uT4Steps: { value: 0 }, uT4Spec: { value: 1 }, uT4Self: { value: 0 },
    uT4Rim: { value: 0.3 }, uT4RimPow: { value: 3 }, uT4RimBias: { value: 0.45 }, uT4RimCol: { value: new THREE.Color(0xcfe0ff) },
    uT4RimDir: { value: new THREE.Vector3(-0.55, 0.75, 0.35).normalize() }, uT4KeyDir: { value: new THREE.Vector3(0.4, 0.8, 0.45).normalize() },
    // channel weights (owner 2026-11-29: «свитч каналов шейдера … 0, 0.1, 0.25, 0.5, 0.75, 1.5, 1») and the exposure
    uT4ChAlb: { value: 1 }, uT4ChMet: { value: 1 }, uT4ChRgh: { value: 1 }, uT4ChNrm: { value: 1 }, uT4ChEmi: { value: 1 },
    uT4ChAo: { value: 0 }, uT4Exp: { value: 1 }, uT4View: { value: 0 },
  };
  const LOOKS = {
    studio: { mix: 0, amb: 0, steps: 0, spec: 1, self: 0, rim: 0.3, rimPow: 3.0, rimBias: 0.45, rimCol: 0xcfe0ff, key: 2.4, keyCol: 0xfff2e2, back: 1.1, fill: 0.35, env: 0.85, tone: true, shadow: 0.42, bg: null },
    // 2026-11-16, the customer on the five looks: «между 3 и 4» - between Toon and Flat: the texture's own colour, a fifth
    // of it left to the light, the shadow's edge half soft, a light rim
    game: { mix: 1, amb: 0.8, steps: 0.5, spec: 0, self: 0, rim: 0.32, rimPow: 3.0, rimBias: 0.7, rimCol: 0xffffff, key: 2.4, keyCol: 0xfff2e2, back: 1.1, fill: 0.35, env: 0.85, tone: false, shadow: 0.36, bg: null },
    toon: { mix: 1, amb: 0.58, steps: 1, spec: 0, self: 0, rim: 0.6, rimPow: 3.6, rimBias: 0.65, rimCol: 0xffffff, key: 2.4, keyCol: 0xfff2e2, back: 1.1, fill: 0.35, env: 0.85, tone: false, shadow: 0.42, bg: null },
    flat: { mix: 1, amb: 1, steps: 0, spec: 0, self: 0, rim: 0, rimPow: 3, rimBias: 0, rimCol: 0xffffff, key: 2.4, keyCol: 0xfff2e2, back: 1.1, fill: 0.35, env: 0.85, tone: false, shadow: 0.3, bg: null },
    night: { mix: 0, amb: 0, steps: 0, spec: 0.6, self: 0.2, rim: 0.85, rimPow: 2.6, rimBias: 0.7, rimCol: 0x7fb0ff, key: 0.45, keyCol: 0x9db7ff, back: 1.4, fill: 0.05, env: 0.1, tone: true, shadow: 0.25, bg: 0x05070c },
  };
  const LOOK_DECL = 'uniform float uT4Mix, uT4Amb, uT4Steps, uT4Spec, uT4Self, uT4Rim, uT4RimPow, uT4RimBias;\nuniform vec3 uT4RimCol, uT4RimDir, uT4KeyDir;\n'
    + 'uniform float uT4ChAlb, uT4ChMet, uT4ChRgh, uT4ChNrm, uT4ChEmi, uT4ChAo, uT4Exp, uT4View;\nvarying float vT4Ao;\n';
  const LOOK_CHUNK = `
  {
    vec3 t4n = normalize( normal );
    vec3 t4v = normalize( vViewPosition );
    outgoingLight -= ( reflectedLight.directSpecular + reflectedLight.indirectSpecular ) * ( 1.0 - uT4Spec );
    float t4nl = dot( t4n, uT4KeyDir ) * 0.5 + 0.5;
    float t4band = mix( t4nl, smoothstep( 0.47, 0.53, t4nl ), uT4Steps );
    vec3 t4own = diffuseColor.rgb * ( uT4Amb + ( 1.0 - uT4Amb ) * t4band ) * t4aoF;
    outgoingLight = mix( outgoingLight, t4own, uT4Mix ) + diffuseColor.rgb * uT4Self;
    float t4f = pow( 1.0 - clamp( dot( t4n, t4v ), 0.0, 1.0 ), uT4RimPow );
    float t4d = mix( 1.0, clamp( dot( t4n, uT4RimDir ) * 0.5 + 0.5, 0.0, 1.0 ), uT4RimBias );
    outgoingLight += uT4RimCol * ( uT4Rim * t4f * t4d );
    outgoingLight *= uT4Exp;
    // the painter's channel view: one channel of the textures as an image editor shows it, no light
    if ( uT4View > 0.5 ) {
      outgoingLight = uT4View < 1.5 ? t4vAlb : uT4View < 2.5 ? pow( vec3( t4vMet ), vec3( 2.2 ) ) : uT4View < 3.5 ? pow( vec3( t4vRgh ), vec3( 2.2 ) )
        : uT4View < 4.5 ? pow( t4vNrm, vec3( 2.2 ) ) : uT4View < 5.5 ? t4vEmi : pow( vec3( t4vAo ), vec3( 2.2 ) );
    }
  }
`;
  // The weight of each texture channel in the shader: 0 = the channel is out (the albedo turns to clay grey, the normal
  // map is flat, the roughness is a neutral 0.6, the metal is off), above 1 = stronger than authored.
  const CH_PATCH = [
    ['#include <map_fragment>', '#include <map_fragment>\n\tvec3 t4vAlb = diffuseColor.rgb;\n\tdiffuseColor.rgb = max( vec3( 0.0 ), mix( vec3( 0.62 ), diffuseColor.rgb, uT4ChAlb ) );'],
    ['#include <roughnessmap_fragment>', '#include <roughnessmap_fragment>\n\tfloat t4vRgh = roughnessFactor;\n\troughnessFactor = clamp( mix( 0.6, roughnessFactor, uT4ChRgh ), 0.04, 1.0 );'],
    ['#include <metalnessmap_fragment>', '#include <metalnessmap_fragment>\n\tfloat t4vMet = metalnessFactor;\n\tmetalnessFactor = clamp( metalnessFactor * uT4ChMet, 0.0, 1.0 );'],
    ['#include <normal_fragment_maps>', 'vec3 t4n0 = normal;\n\t#include <normal_fragment_maps>\n#ifdef USE_NORMALMAP_TANGENTSPACE\n\tvec3 t4vNrm = texture2D( normalMap, vNormalMapUv ).xyz;\n#else\n\tvec3 t4vNrm = vec3( 0.5, 0.5, 1.0 );\n#endif\n\tnormal = normalize( mix( t4n0, normal, uT4ChNrm ) );'],
    ['#include <emissivemap_fragment>', '#include <emissivemap_fragment>\n\tvec3 t4vEmi = totalEmissiveRadiance;\n\ttotalEmissiveRadiance *= uT4ChEmi;'],
    // the AO baked here per vertex (the file's own aoMap goes through three's aoMapIntensity)
    ['#include <aomap_fragment>', '#include <aomap_fragment>\n#ifdef USE_AOMAP\n\tfloat t4vAo = texture2D( aoMap, vAoMapUv ).r;\n#else\n\tfloat t4vAo = vT4Ao;\n#endif\n\tfloat t4aoF = clamp( 1.0 + uT4ChAo * ( vT4Ao - 1.0 ), 0.0, 1.0 );\n\treflectedLight.indirectDiffuse *= t4aoF;\n\treflectedLight.indirectSpecular *= t4aoF;\n\treflectedLight.directDiffuse *= mix( 1.0, t4aoF, 0.6 );'],
  ];
  function lookPatch(m) {
    if (!m || !m.isMeshStandardMaterial || m.userData.t4look) return;
    m.userData.t4look = true;
    const prev = m.onBeforeCompile;
    m.onBeforeCompile = (sh, r) => {
      if (prev) prev(sh, r);
      Object.assign(sh.uniforms, lookU);
      let fs = sh.fragmentShader.replace('#include <opaque_fragment>', `${LOOK_CHUNK}\n#include <opaque_fragment>`);
      for (const [a, b] of CH_PATCH) fs = fs.replace(a, b);
      sh.fragmentShader = LOOK_DECL + fs;
      sh.vertexShader = 'attribute float t4ao;\nvarying float vT4Ao;\n' + sh.vertexShader.replace('#include <begin_vertex>', '#include <begin_vertex>\n\tvT4Ao = t4ao;');
    };
    m.customProgramCacheKey = () => 't4look3';
    m.needsUpdate = true;
  }
  function lookTick() {                                   // the key light's direction in the camera's frame
    lookU.uT4KeyDir.value.copy(key.position).sub(key.target.position).normalize().transformDirection(camera.matrixWorldInverse);
  }
  function setLook(name) {
    const L = LOOKS[name];
    if (!L) return false;
    st.look = name;
    lookU.uT4Mix.value = L.mix; lookU.uT4Amb.value = L.amb; lookU.uT4Steps.value = L.steps; lookU.uT4Spec.value = L.spec;
    lookU.uT4Self.value = L.self; lookU.uT4Rim.value = L.rim; lookU.uT4RimPow.value = L.rimPow; lookU.uT4RimBias.value = L.rimBias;
    lookU.uT4RimCol.value.set(L.rimCol);
    key.color.set(L.keyCol);
    renderer.toneMapping = L.tone && !st.view ? THREE.ACESFilmicToneMapping : THREE.NoToneMapping;
    st.lookBg = L.bg == null ? null : new THREE.Color(L.bg);
    if (!st.capture) scene.background = st.lookBg;
    applyLights();
    return true;
  }
  // The painter's channel view (owner 2026-11-30: «выбрать какой канал отображается, чтобы … рисовать прямо на
  // нормалмапе и или металлике»): the model shows one texture channel raw, unlit; null = the shaded model again.
  const VIEW_ID = { alb: 1, met: 2, rgh: 3, nrm: 4, emi: 5, ao: 6 };
  function setChannelView(name) {
    st.view = VIEW_ID[name] ? name : null;
    lookU.uT4View.value = st.view ? VIEW_ID[st.view] : 0;
    renderer.toneMapping = LOOKS[st.look].tone && !st.view ? THREE.ACESFilmicToneMapping : THREE.NoToneMapping;
    st.dirty = true;
  }
  // Light parameters (owner 2026-11-29: «так же надо сделать для панели освещения, чтобы можно было играть параметрами»):
  // multipliers over the look's own values; rot turns the key light around the model, in degrees.
  function applyLights() {
    const L = LOOKS[st.look] || LOOKS.studio, p = st.lights;
    key.intensity = L.key * p.key;
    rim.intensity = L.back * p.rim;
    lookU.uT4Rim.value = L.rim * p.rim;
    fill.intensity = L.fill * p.fill;
    scene.environmentIntensity = L.env * p.fill;
    ground.material.opacity = Math.min(1, L.shadow * p.shadow);
    key.castShadow = p.shadow > 0;
    lookU.uT4Exp.value = p.exp;
    placeKey();
    st.dirty = true;
  }
  function placeKey() {
    const r = st.radius, empty = st.box.isEmpty();
    const c = empty ? new THREE.Vector3() : st.box.getCenter(new THREE.Vector3());
    const off = new THREE.Vector3(r * 1.6, 0, r * 1.8).applyAxisAngle(new THREE.Vector3(0, 1, 0), (st.lights.rot * Math.PI) / 180);
    key.position.set(c.x + off.x, (empty ? 0 : st.box.max.y) + r * 2.2, c.z + off.z);
    key.target.position.copy(c);
  }
  const LIGHT_KEYS = ['key', 'fill', 'rim', 'shadow', 'exp', 'rot'];
  function setLight(name, value) {
    if (!LIGHT_KEYS.includes(name)) return false;
    const v = Number(value);
    if (!Number.isFinite(v)) return false;
    st.lights[name] = name === 'rot' ? ((v % 360) + 360) % 360 : Math.max(0, Math.min(4, v));
    applyLights();
    return true;
  }

  // the painter's picking state (the targets are made on first use; declared here because resize() runs at once)
  const pick = { uv: null, id: null, w: 0, h: 0, dirty: true, buf: new Uint8Array(4), mats: [] };
  const st = {
    token: 0, abort: null, root: null, meshes: [], bones: [], mixer: null, clips: [], action: null, clipName: null,
    paused: false, mode: 'pbr', showBones: false, front: '+z', box: new THREE.Box3(), radius: 1, userMoved: false,
    vox: null, skel: null, fx: null, dirty: true, rigged: false, listeners: {}, look: 'studio', lookBg: null,
    lights: { key: 1, fill: 1, rim: 1, shadow: 1, exp: 1, rot: 0 },
    ch: { alb: 1, met: 1, rgh: 1, nrm: 1, emi: 1, ao: 1 },
    tex: { list: [], native: 0, size: 0, sizes: [], channels: {}, shader: 'none', aoMap: false }, aoBaked: false, aoJob: 0,
  };
  controls.addEventListener('start', () => { st.userMoved = true; controls.autoRotate = false; });
  controls.addEventListener('change', () => { st.dirty = true; pick.dirty = true; });
  const emit = (name, data) => { const f = st.listeners[name]; if (f) try { f(data); } catch (e) { console.error(e); } };

  function resize() {
    if (st.capture) return;
    const w = Math.max(1, host.clientWidth), h = Math.max(1, host.clientHeight);
    renderer.setSize(w, h, false);
    camera.aspect = w / h;
    camera.updateProjectionMatrix();
    st.dirty = true; pick.dirty = true;
  }
  new ResizeObserver(resize).observe(host);
  resize();

  function disposeTree(obj) {
    obj.traverse((o) => {
      if (o.geometry) o.geometry.dispose();
      const mats = o.userData.t4mats || (Array.isArray(o.material) ? o.material : o.material ? [o.material] : []);
      for (const m of mats) {
        if (!m || m === clay || m === weightsMat) continue;
        for (const k of Object.keys(m)) { const v = m[k]; if (v && v.isTexture) v.dispose(); }
        m.dispose();
      }
    });
  }

  function clearModel() {
    stopFx(true);
    if (st.mixer) { st.mixer.stopAllAction(); st.mixer = null; }
    for (const e of st.tex.list) { for (const t of Object.values(e.cache)) t.dispose(); e.orig.dispose(); }
    st.tex = { list: [], native: 0, size: 0, sizes: [], channels: {}, shader: 'none', aoMap: false };
    st.aoBaked = false; st.aoJob += 1;
    if (st.root) { scene.remove(st.root); disposeTree(st.root); st.root = null; }
    if (st.skel) { scene.remove(st.skel.lines, st.skel.points); st.skel.lines.geometry.dispose(); st.skel.points.geometry.dispose(); st.skel = null; }
    if (st.vox) { scene.remove(st.vox.mesh); st.vox.mesh.geometry.dispose(); st.vox.mesh.material.dispose(); st.vox = null; }
    st.meshes = []; st.bones = []; st.clips = []; st.action = null; st.clipName = null;
    st.wireObjs = null;
    pick.mats = []; pick.dirty = true;
  }

  function fit(force) {
    const size = st.box.getSize(new THREE.Vector3());
    const center = st.box.getCenter(new THREE.Vector3());
    st.radius = Math.max(size.length() / 2, 1e-4);
    const r = st.radius;
    ground.position.set(center.x, st.box.min.y, center.z);
    ground.scale.setScalar(r * 2.4);
    halo.position.set(center.x, st.box.min.y + r * 0.002, center.z);
    halo.scale.setScalar(r * 2.0);
    placeKey();
    const sc = key.shadow.camera;
    sc.left = sc.bottom = -r * 1.4; sc.right = sc.top = r * 1.4; sc.near = r * 0.1; sc.far = r * 8;
    sc.updateProjectionMatrix();
    rim.position.set(center.x - r * 2, center.y + r * 1.2, center.z - r * 2.4);
    if (!st.userMoved || force) {
      const fov = (camera.fov * Math.PI) / 180;
      const fitH = (size.y / 2) / Math.tan(fov / 2);
      const fitW = (Math.max(size.x, size.z) / 2) / Math.tan(fov / 2) / Math.max(camera.aspect, 0.4);
      const dist = Math.max(fitH, fitW) * 1.28 + Math.max(size.x, size.z) / 2;
      const yaw = { '+z': 0, '-z': Math.PI, '+x': Math.PI / 2, '-x': -Math.PI / 2 }[st.front] || 0;   // face the model's front
      let dir = new THREE.Vector3(0.52, 0.22, 1).applyAxisAngle(new THREE.Vector3(0, 1, 0), yaw).normalize();
      let dist0 = dist;
      if (st.face) {                                      // a head: close on the face, nearly from the front
        dir = new THREE.Vector3(0.22, 0.04, 1).normalize();
        dist0 = Math.max((2.6 * st.face.ipd) / Math.tan(fov / 2), (2.1 * st.face.ipd) / Math.tan(fov / 2) / Math.max(camera.aspect, 0.4));
        center.copy(st.face.center);
      }
      controls.target.copy(center);
      camera.position.copy(center).addScaledVector(dir, dist0);
      camera.near = dist / 200; camera.far = dist * 40;
      camera.updateProjectionMatrix();
      controls.minDistance = r * 0.15; controls.maxDistance = dist * 6;
      controls.update();
    }
  }

  // ---------------------------------------------------------------- materials
  function eachMesh(fn) { for (const m of st.meshes) fn(m); }
  function ensureWeightColors() {
    const col = new THREE.Color();
    eachMesh((m) => {
      const g = m.geometry;
      if (g.attributes.color && g.userData.t4weights) return;
      const J = g.attributes.skinIndex, W = g.attributes.skinWeight, n = g.attributes.position.count;
      const arr = new Float32Array(n * 3);
      const lut = [];
      for (let i = 0; i < n; i++) {
        let r = 0.5, gr = 0.5, b = 0.5;
        if (J && W) {
          r = gr = b = 0;
          for (let k = 0; k < 4; k++) {
            const w = W.getComponent(i, k);
            if (w <= 0) continue;
            const j = J.getComponent(i, k);
            const c = lut[j] || (lut[j] = boneColor(j, new THREE.Color()).convertSRGBToLinear());
            r += c.r * w; gr += c.g * w; b += c.b * w;
          }
        }
        arr[i * 3] = r; arr[i * 3 + 1] = gr; arr[i * 3 + 2] = b;
      }
      g.userData.t4orig = g.attributes.color || null;
      g.setAttribute('color', new THREE.BufferAttribute(arr, 3));
      g.userData.t4weights = true;
      void col;
    });
  }
  function applyMode() {
    if (st.mode === 'weights') ensureWeightColors();
    eachMesh((m) => {
      const orig = m.userData.t4mats;
      if (st.mode === 'pbr') {
        if (m.geometry.userData.t4weights) {
          if (m.geometry.userData.t4orig) m.geometry.setAttribute('color', m.geometry.userData.t4orig); else m.geometry.deleteAttribute('color');
          m.geometry.userData.t4weights = false;
        }
        m.material = orig.length === 1 ? orig[0] : orig;
      } else m.material = st.mode === 'clay' ? clay : weightsMat;
    });
    st.dirty = true;
  }
  function setClip(planes) {
    const set = (mat) => { if (mat) { mat.clippingPlanes = planes; mat.clipShadows = !!planes; mat.needsUpdate = true; } };
    eachMesh((m) => m.userData.t4mats.forEach(set));
    set(clay); set(weightsMat);
  }

  // ---------------------------------------------------------------- textures, shader channels, AO (owner 2026-11-29)
  // «слева от Текстуры - иконка размера текстур 1к 2к 4к 8к 16к … клик по иконке размера текстур так же переключал
  // размеры текстур отображаемых во вьювере … клик по каналу сначала отключает его, следующий клик делает вес текстуры в
  // шейдере 0.1 0.25 0.5 0.75 1.5 1 … если есть канал АО … при клике - чтобы АО запекался быстро на клиенте».
  const TEX_SLOTS = [['alb', 'map'], ['nrm', 'normalMap'], ['rgh', 'roughnessMap'], ['met', 'metalnessMap'], ['emi', 'emissiveMap'], ['ao', 'aoMap']];
  const pow2 = (px) => 2 ** Math.round(Math.log2(Math.max(1, px)));
  // Does this image really carry the channel? It is read at 96 x 96: the channel's bytes must differ by more than a few
  // steps (roughness = G, metal = B, AO = R of the packed texture; a normal map must leave the flat 128,128,255; an
  // emissive map must leave black).
  const TEX_BYTES = { rgh: [1], met: [2], ao: [0], alb: [0, 1, 2], nrm: [0, 1, 2], emi: [0, 1, 2] };
  const texProbe = new Map();
  function texCarries(t, ch) {
    let px = texProbe.get(t);
    if (px === undefined) {
      px = null;
      try {
        const cv = document.createElement('canvas');
        cv.width = cv.height = 96;
        const g = cv.getContext('2d', { willReadFrequently: true });
        g.imageSmoothingEnabled = true; g.imageSmoothingQuality = 'high';
        g.drawImage(t.image, 0, 0, 96, 96);
        px = g.getImageData(0, 0, 96, 96).data;
      } catch (e) { px = null; }                           // an image that cannot be read counts as a real channel
      texProbe.set(t, px);
    }
    if (!px) return true;
    for (const c of TEX_BYTES[ch]) {
      const hist = new Uint32Array(256);
      for (let i = c; i < px.length; i += 4) hist[px[i]] += 1;
      const cut = Math.floor((px.length / 4) * 0.002);      // a few stray texels on each side are compression noise
      let lo = 0, hi = 255, acc = 0;
      while (lo < 255 && (acc += hist[lo]) <= cut) lo += 1;
      acc = 0;
      while (hi > 0 && (acc += hist[hi]) <= cut) hi -= 1;
      if (ch === 'emi') { if (hi > 12) return true; continue; }
      if (hi - lo > 12) return true;                        // under a dozen steps it is JPEG noise around one value
    }
    return false;
  }
  // Owner 2026-11-30 (the whale e23022db): «при освещении есть косячные треугольники, которые отсутствуют в режиме
  // flat». 183 of its 51 981 triangles are wound against the file's own vertex normals. A two-sided material turns the
  // normal of a back-facing triangle around, so each of them was lit from the inside: a dark or bright shard, and only
  // where there is light. The winding of such a triangle is put in line with its normals, in memory only (the file and
  // the downloads are not touched). A mesh wound the other way as a whole (a mirrored one) is left as it is.
  function fixWinding(geo) {
    const p = geo.attributes.position, n = geo.attributes.normal, ix = geo.index;
    if (!p || !n || !ix) return 0;
    const T = ix.count / 3, a = ix.array, flip = [];
    for (let t = 0; t < T; t++) {
      const i0 = a[3 * t], i1 = a[3 * t + 1], i2 = a[3 * t + 2];
      const ax = p.getX(i0), ay = p.getY(i0), az = p.getZ(i0);
      const e1x = p.getX(i1) - ax, e1y = p.getY(i1) - ay, e1z = p.getZ(i1) - az;
      const e2x = p.getX(i2) - ax, e2y = p.getY(i2) - ay, e2z = p.getZ(i2) - az;
      const fx = e1y * e2z - e1z * e2y, fy = e1z * e2x - e1x * e2z, fz = e1x * e2y - e1y * e2x;
      const fl = Math.hypot(fx, fy, fz);
      if (fl < 1e-12) continue;                             // a degenerate triangle has no side
      const sx = n.getX(i0) + n.getX(i1) + n.getX(i2), sy = n.getY(i0) + n.getY(i1) + n.getY(i2), sz = n.getZ(i0) + n.getZ(i1) + n.getZ(i2);
      const sl = Math.hypot(sx, sy, sz);
      if (sl < 1e-6) continue;
      if ((fx * sx + fy * sy + fz * sz) / fl / sl < -0.1) flip.push(t);
    }
    if (!flip.length || flip.length > T * 0.2) return 0;
    for (const t of flip) { const k = a[3 * t + 1]; a[3 * t + 1] = a[3 * t + 2]; a[3 * t + 2] = k; }
    ix.needsUpdate = true;
    return flip.length;
  }
  function scanTextures() {
    const byTex = new Map(), channels = {};
    let std = 0, basic = 0, vcol = false;
    eachMesh((mesh) => {
      if (mesh.geometry.attributes.color) vcol = true;
      for (const m of mesh.userData.t4mats) {
        if (!m) continue;
        if (m.isMeshStandardMaterial) std += 1; else basic += 1;
        for (const [ch, key] of TEX_SLOTS) {
          const t = m[key];
          if (!t || !t.image) continue;
          const w = Number(t.image.width) || 0, h = Number(t.image.height) || 0;
          if (w < 4 || h < 4) continue;                    // a constant packed as a pixel is not a texture channel
          const real = texCarries(t, ch);                  // one flat value over the whole image carries nothing
          let e = byTex.get(t);
          if (!e) { e = { orig: t, w, h, cache: {}, uses: [] }; byTex.set(t, e); }
          e.uses.push([m, key]);
          const c = channels[ch] || (channels[ch] = { count: 0, w: 0, h: 0, blank: true });
          if (real) c.blank = false;
          if (!c.seen) c.seen = new Set();
          if (!c.seen.has(t)) { c.seen.add(t); c.count += 1; if (w * h > c.w * c.h) { c.w = w; c.h = h; } }
        }
      }
    });
    for (const c of Object.values(channels)) delete c.seen;
    texProbe.clear();
    const list = [...byTex.values()];
    const native = list.reduce((a, e) => Math.max(a, pow2(Math.max(e.w, e.h))), 0);
    const sizes = [];
    for (let px = native; px >= 256 && sizes.length < 8; px /= 2) sizes.push(px);   // 16K .. 256
    const n = (channels.alb ? 1 : 0) + (channels.nrm ? 1 : 0) + (channels.rgh || channels.met ? 1 : 0);
    const shader = !std && basic ? 'unlit' : n === 3 ? 'full_pbr' : n === 2 ? 'pbr' : channels.alb ? 'albedo'
      : n === 1 ? 'pbr' : vcol ? 'vertex' : 'flat';
    st.tex = { list, native, size: native, sizes, channels, shader, aoMap: !!(channels.ao && !channels.ao.blank), textures: list.length };
  }
  function scaledTexture(e, px) {
    const k = String(px);
    if (e.cache[k]) return e.cache[k];
    const f = px / Math.max(e.w, e.h);
    const cv = document.createElement('canvas');
    cv.width = Math.max(1, Math.round(e.w * f)); cv.height = Math.max(1, Math.round(e.h * f));
    const g = cv.getContext('2d');
    g.imageSmoothingEnabled = true; g.imageSmoothingQuality = 'high';
    g.drawImage(e.orig.image, 0, 0, cv.width, cv.height);
    const t = e.orig.clone();
    t.source = new THREE.Source(cv);
    t.needsUpdate = true;
    e.cache[k] = t;
    return t;
  }
  function setTexSize(px) {
    const T = st.tex;
    if (!T.list.length) return false;
    px = Number(px) || T.native;
    if (!T.sizes.includes(px)) px = T.native;
    for (const e of T.list) {
      let t = e.orig;
      if (px < pow2(Math.max(e.w, e.h))) { try { t = scaledTexture(e, px); } catch (err) { t = e.orig; } }
      for (const [m, key] of e.uses) m[key] = t;
    }
    T.size = px;
    st.dirty = true;
    return true;
  }
  const CH_UNIFORM = { alb: 'uT4ChAlb', met: 'uT4ChMet', rgh: 'uT4ChRgh', nrm: 'uT4ChNrm', emi: 'uT4ChEmi' };
  function applyChannels() {
    for (const [k, u] of Object.entries(CH_UNIFORM)) lookU[u].value = st.ch[k];
    lookU.uT4ChAo.value = st.aoBaked ? st.ch.ao : 0;       // the vertex AO baked here
    eachMesh((mesh) => { for (const m of mesh.userData.t4mats) if (m && m.aoMap) { if (m.userData.t4ao0 == null) m.userData.t4ao0 = m.aoMapIntensity; m.aoMapIntensity = m.userData.t4ao0 * st.ch.ao; } });
    st.dirty = true;
  }
  function setChannel(name, w) {
    if (!(name in st.ch)) return false;
    const v = Number(w);
    if (!Number.isFinite(v)) return false;
    st.ch[name] = Math.max(0, Math.min(2, v));
    applyChannels();
    return true;
  }
  // Ambient occlusion baked per vertex on the client: the surface goes into an occupancy grid (bind pose), every vertex
  // marches a dozen rays of its hemisphere through it. Time-sliced, so the page stays alive; about a second for 300k
  // vertices.
  const AO_GRID = 88, AO_DIRS = (() => {
    const d = [];
    for (let i = 0; i < 12; i++) {                         // a fixed spiral over the upper hemisphere, z >= 0.3
      const z = 0.3 + 0.68 * ((i + 0.5) / 12), r = Math.sqrt(1 - z * z), a = i * 2.39996323;
      d.push([Math.cos(a) * r, Math.sin(a) * r, z]);
    }
    return d;
  })();
  async function bakeAO(onProgress) {
    if (!st.meshes.length) return false;
    if (st.aoBaked) return true;
    const job = ++st.aoJob;
    const parts = [];
    const box = new THREE.Box3(), v = new THREE.Vector3(), nm = new THREE.Matrix3();
    let total = 0;
    for (const mesh of st.meshes) {
      const g = mesh.geometry, P = g.attributes.position, N = g.attributes.normal;
      if (!P || !N) continue;
      const M = mesh.isSkinnedMesh ? mesh.bindMatrix : mesh.matrixWorld;   // bind space: one frame for the whole rig
      nm.getNormalMatrix(M);
      const n = P.count, pos = new Float32Array(n * 3), nor = new Float32Array(n * 3);
      for (let i = 0; i < n; i++) {
        v.fromBufferAttribute(P, i).applyMatrix4(M);
        pos[i * 3] = v.x; pos[i * 3 + 1] = v.y; pos[i * 3 + 2] = v.z;
        if (Number.isFinite(v.x + v.y + v.z)) box.expandByPoint(v);
        v.fromBufferAttribute(N, i).applyMatrix3(nm).normalize();
        nor[i * 3] = v.x; nor[i * 3 + 1] = v.y; nor[i * 3 + 2] = v.z;
      }
      parts.push({ mesh, pos, nor, n });
      total += n;
    }
    if (!total || box.isEmpty()) return false;
    const size = box.getSize(new THREE.Vector3());
    const cell = Math.max(size.x, size.y, size.z, 1e-6) / AO_GRID;
    const ox = box.min.x - cell * 2, oy = box.min.y - cell * 2, oz = box.min.z - cell * 2;
    const nx = Math.ceil(size.x / cell) + 4, ny = Math.ceil(size.y / cell) + 4, nz = Math.ceil(size.z / cell) + 4;
    const grid = new Uint8Array(nx * ny * nz);
    const mark = (x, y, z) => {
      const ix = Math.floor((x - ox) / cell), iy = Math.floor((y - oy) / cell), iz = Math.floor((z - oz) / cell);
      if (ix >= 0 && iy >= 0 && iz >= 0 && ix < nx && iy < ny && iz < nz) grid[ix + nx * (iy + ny * iz)] = 1;
    };
    let tris = 0;
    for (const part of parts) { const idx = part.mesh.geometry.index; tris += (idx ? idx.count : part.n) / 3; }
    const fill = tris <= 400000;                            // triangles wider than a cell are filled, unless there are too many
    for (const part of parts) {
      const { pos, n } = part;
      for (let i = 0; i < n; i++) mark(pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2]);
      if (!fill) continue;
      const idx = part.mesh.geometry.index, tn = (idx ? idx.count : n) / 3;
      for (let t = 0; t < tn; t++) {
        const a = (idx ? idx.getX(t * 3) : t * 3) * 3, b = (idx ? idx.getX(t * 3 + 1) : t * 3 + 1) * 3, c = (idx ? idx.getX(t * 3 + 2) : t * 3 + 2) * 3;
        const e1 = Math.hypot(pos[b] - pos[a], pos[b + 1] - pos[a + 1], pos[b + 2] - pos[a + 2]);
        const e2 = Math.hypot(pos[c] - pos[a], pos[c + 1] - pos[a + 1], pos[c + 2] - pos[a + 2]);
        const e3 = Math.hypot(pos[c] - pos[b], pos[c + 1] - pos[b + 1], pos[c + 2] - pos[b + 2]);
        const k = Math.min(32, Math.ceil(Math.max(e1, e2, e3) / (cell * 0.7)));
        if (k < 2) continue;
        for (let p = 0; p <= k; p++) for (let q = 0; q <= k - p; q++) {
          const u = p / k, w = q / k, r = 1 - u - w;
          mark(pos[a] * r + pos[b] * u + pos[c] * w, pos[a + 1] * r + pos[b + 1] * u + pos[c + 1] * w, pos[a + 2] * r + pos[b + 2] * u + pos[c + 2] * w);
        }
      }
    }
    if (job !== st.aoJob) return false;
    await new Promise((res) => setTimeout(res, 0));
    const dirs = total > 1200000 ? AO_DIRS.filter((_, i) => i % 2 === 0) : AO_DIRS;
    const STEPS = 9, step = cell * 1.1;
    let done = 0, sliceT = performance.now();
    for (const part of parts) {
      const { pos, nor, n } = part;
      const out = new Uint8Array(n);
      for (let i = 0; i < n; i++) {
        const nxv = nor[i * 3], nyv = nor[i * 3 + 1], nzv = nor[i * 3 + 2];
        // a tangent frame around the normal
        let tx, ty, tz;
        if (Math.abs(nxv) < 0.8) { tx = 0; ty = -nzv; tz = nyv; } else { tx = nzv; ty = 0; tz = -nxv; }
        const tl = Math.hypot(tx, ty, tz) || 1; tx /= tl; ty /= tl; tz /= tl;
        const bx = nyv * tz - nzv * ty, by = nzv * tx - nxv * tz, bz = nxv * ty - nyv * tx;
        const sx = pos[i * 3] + nxv * cell * 1.7, sy = pos[i * 3 + 1] + nyv * cell * 1.7, sz = pos[i * 3 + 2] + nzv * cell * 1.7;
        let occ = 0;
        for (let d = 0; d < dirs.length; d++) {
          const D = dirs[d];
          const dx = tx * D[0] + bx * D[1] + nxv * D[2], dy = ty * D[0] + by * D[1] + nyv * D[2], dz = tz * D[0] + bz * D[1] + nzv * D[2];
          for (let k = 1; k <= STEPS; k++) {
            const ix = Math.floor((sx + dx * step * k - ox) / cell), iy = Math.floor((sy + dy * step * k - oy) / cell), iz = Math.floor((sz + dz * step * k - oz) / cell);
            if (ix < 0 || iy < 0 || iz < 0 || ix >= nx || iy >= ny || iz >= nz) break;
            if (grid[ix + nx * (iy + ny * iz)]) { occ += 1 - (k - 1) / STEPS; break; }
          }
        }
        const a = 1 - Math.min(1, (occ / dirs.length) * 1.45);
        out[i] = Math.round(255 * (0.12 + 0.88 * a * a * (3 - 2 * a) * 0.5 + 0.88 * a * 0.5));
        if ((++done & 16383) === 0 && performance.now() - sliceT > 14) {
          if (onProgress) onProgress(done / total);
          await new Promise((res) => setTimeout(res, 0));
          if (job !== st.aoJob) return false;
          sliceT = performance.now();
        }
      }
      part.out = out;
    }
    if (job !== st.aoJob) return false;
    for (const part of parts) part.mesh.geometry.setAttribute('t4ao', new THREE.BufferAttribute(part.out, 1, true));
    st.aoBaked = true;
    applyChannels();
    if (onProgress) onProgress(1);
    return true;
  }


  // ---------------------------------------------------------------- topology (owner 2026-11-29)
  // «тип её топологии (квад, триангулированная или нерегулярная - автоматически чтобы определялось)». A GLB holds
  // triangles only, so a quad mesh is recognised by its pairs: two triangles that share their longest edge (the quad's
  // diagonal), each with a near-right angle opposite to it. Otherwise the valence tells a regular triangle mesh (most
  // vertices have 5-7 edges) from an irregular one (a scan, a decimated or generated surface). Vertices are welded by
  // position, so UV seams do not count. Up to maxTris triangles are looked at.
  function topology(maxTris = 300000) {
    let left = maxTris, tris = 0, paired = 0, verts = 0, regular = 0;
    const a3 = new THREE.Vector3(), b3 = new THREE.Vector3(), c3 = new THREE.Vector3();
    for (const mesh of st.meshes) {
      if (left <= 0) break;
      const g = mesh.geometry, P = g.attributes.position, idx = g.index;
      if (!P) continue;
      const tn = Math.min(left, Math.floor((idx ? idx.count : P.count) / 3));
      if (tn < 1) continue;
      left -= tn;
      g.computeBoundingBox();
      const size = g.boundingBox.getSize(new THREE.Vector3());
      const q = 1 / (Math.max(size.x, size.y, size.z, 1e-9) * 2e-5);
      const weld = new Map(), wid = (i) => {
        const k = `${Math.round(P.getX(i) * q)},${Math.round(P.getY(i) * q)},${Math.round(P.getZ(i) * q)}`;
        let w = weld.get(k);
        if (w === undefined) { w = weld.size; weld.set(k, w); }
        return w;
      };
      const tv = new Int32Array(tn * 3), longKey = new Float64Array(tn), right = new Uint8Array(tn);
      const edges = new Map();                              // key -> [first triangle, second triangle | -1, count]
      const K = 4194304;
      const ekey = (u, v) => (u < v ? u * K + v : v * K + u);
      for (let t = 0; t < tn; t++) {
        const i0 = idx ? idx.getX(t * 3) : t * 3, i1 = idx ? idx.getX(t * 3 + 1) : t * 3 + 1, i2 = idx ? idx.getX(t * 3 + 2) : t * 3 + 2;
        const w0 = wid(i0), w1 = wid(i1), w2 = wid(i2);
        tv[t * 3] = w0; tv[t * 3 + 1] = w1; tv[t * 3 + 2] = w2;
        longKey[t] = -1;
        if (w0 === w1 || w1 === w2 || w0 === w2 || weld.size >= K) continue;   // a degenerate triangle
        a3.fromBufferAttribute(P, i0); b3.fromBufferAttribute(P, i1); c3.fromBufferAttribute(P, i2);
        const l01 = a3.distanceToSquared(b3), l12 = b3.distanceToSquared(c3), l20 = c3.distanceToSquared(a3);
        let lk, opp;                                        // the longest edge and the cosine of the angle facing it
        if (l01 >= l12 && l01 >= l20) { lk = ekey(w0, w1); opp = (l12 + l20 - l01) / (2 * Math.sqrt(l12 * l20) || 1); }
        else if (l12 >= l20) { lk = ekey(w1, w2); opp = (l01 + l20 - l12) / (2 * Math.sqrt(l01 * l20) || 1); }
        else { lk = ekey(w2, w0); opp = (l01 + l12 - l20) / (2 * Math.sqrt(l01 * l12) || 1); }
        longKey[t] = lk;
        right[t] = opp < 0.42 && opp > -0.47 ? 1 : 0;       // 65 .. 118 degrees
        for (const k of [ekey(w0, w1), ekey(w1, w2), ekey(w2, w0)]) {
          const e = edges.get(k);
          if (!e) edges.set(k, [t, -1, 1]); else { if (e[1] < 0) e[1] = t; e[2] += 1; }
        }
        tris += 1;
      }
      for (let t = 0; t < tn; t++) {
        if (longKey[t] < 0 || !right[t]) continue;
        const e = edges.get(longKey[t]);
        if (!e || e[2] !== 2) continue;
        const o = e[0] === t ? e[1] : e[0];
        if (o >= 0 && longKey[o] === longKey[t] && right[o]) paired += 1;
      }
      const val = new Uint16Array(weld.size);
      for (const k of edges.keys()) { const u = Math.floor(k / K), v = k - u * K; if (val[u] < 65535) val[u] += 1; if (val[v] < 65535) val[v] += 1; }
      for (let i = 0; i < val.length; i++) { if (!val[i]) continue; verts += 1; if (val[i] >= 5 && val[i] <= 7) regular += 1; }
    }
    if (!tris) return { kind: 'none', quad: 0, regular: 0, sampled: 0 };
    const quad = paired / tris, reg = verts ? regular / verts : 0;
    return { kind: quad >= 0.6 ? 'quad' : reg >= 0.72 ? 'tri' : 'irregular', quad: Math.round(quad * 100) / 100, regular: Math.round(reg * 100) / 100, sampled: tris };
  }


  // ---------------------------------------------------------------- topology (owner 2026-11-29)
  // «тип её топологии (квад, триангулированная или нерегулярная - автоматически чтобы определялось)». A GLB holds
  // triangles only, so a quad mesh is recognised by its pairs: two triangles that share their longest edge (the quad's
  // diagonal), each with a near-right angle opposite to it. Otherwise the valence tells a regular triangle mesh (most
  // vertices have 5-7 edges) from an irregular one (a scan, a decimated or generated surface). Vertices are welded by
  // position, so UV seams do not count. Up to maxTris triangles are looked at.
  function topology(maxTris = 300000) {
    let left = maxTris, tris = 0, paired = 0, verts = 0, regular = 0;
    const a3 = new THREE.Vector3(), b3 = new THREE.Vector3(), c3 = new THREE.Vector3();
    for (const mesh of st.meshes) {
      if (left <= 0) break;
      const g = mesh.geometry, P = g.attributes.position, idx = g.index;
      if (!P) continue;
      const tn = Math.min(left, Math.floor((idx ? idx.count : P.count) / 3));
      if (tn < 1) continue;
      left -= tn;
      g.computeBoundingBox();
      const size = g.boundingBox.getSize(new THREE.Vector3());
      const q = 1 / (Math.max(size.x, size.y, size.z, 1e-9) * 2e-5);
      const weld = new Map(), wid = (i) => {
        const k = `${Math.round(P.getX(i) * q)},${Math.round(P.getY(i) * q)},${Math.round(P.getZ(i) * q)}`;
        let w = weld.get(k);
        if (w === undefined) { w = weld.size; weld.set(k, w); }
        return w;
      };
      const tv = new Int32Array(tn * 3), longKey = new Float64Array(tn), right = new Uint8Array(tn);
      const edges = new Map();                              // key -> [first triangle, second triangle | -1, count]
      const K = 4194304;
      const ekey = (u, v) => (u < v ? u * K + v : v * K + u);
      for (let t = 0; t < tn; t++) {
        const i0 = idx ? idx.getX(t * 3) : t * 3, i1 = idx ? idx.getX(t * 3 + 1) : t * 3 + 1, i2 = idx ? idx.getX(t * 3 + 2) : t * 3 + 2;
        const w0 = wid(i0), w1 = wid(i1), w2 = wid(i2);
        tv[t * 3] = w0; tv[t * 3 + 1] = w1; tv[t * 3 + 2] = w2;
        longKey[t] = -1;
        if (w0 === w1 || w1 === w2 || w0 === w2 || weld.size >= K) continue;   // a degenerate triangle
        a3.fromBufferAttribute(P, i0); b3.fromBufferAttribute(P, i1); c3.fromBufferAttribute(P, i2);
        const l01 = a3.distanceToSquared(b3), l12 = b3.distanceToSquared(c3), l20 = c3.distanceToSquared(a3);
        let lk, opp;                                        // the longest edge and the cosine of the angle facing it
        if (l01 >= l12 && l01 >= l20) { lk = ekey(w0, w1); opp = (l12 + l20 - l01) / (2 * Math.sqrt(l12 * l20) || 1); }
        else if (l12 >= l20) { lk = ekey(w1, w2); opp = (l01 + l20 - l12) / (2 * Math.sqrt(l01 * l20) || 1); }
        else { lk = ekey(w2, w0); opp = (l01 + l12 - l20) / (2 * Math.sqrt(l01 * l12) || 1); }
        longKey[t] = lk;
        right[t] = opp < 0.42 && opp > -0.47 ? 1 : 0;       // 65 .. 118 degrees
        for (const k of [ekey(w0, w1), ekey(w1, w2), ekey(w2, w0)]) {
          const e = edges.get(k);
          if (!e) edges.set(k, [t, -1, 1]); else { if (e[1] < 0) e[1] = t; e[2] += 1; }
        }
        tris += 1;
      }
      for (let t = 0; t < tn; t++) {
        if (longKey[t] < 0 || !right[t]) continue;
        const e = edges.get(longKey[t]);
        if (!e || e[2] !== 2) continue;
        const o = e[0] === t ? e[1] : e[0];
        if (o >= 0 && longKey[o] === longKey[t] && right[o]) paired += 1;
      }
      const val = new Uint16Array(weld.size);
      for (const k of edges.keys()) { const u = Math.floor(k / K), v = k - u * K; if (val[u] < 65535) val[u] += 1; if (val[v] < 65535) val[v] += 1; }
      for (let i = 0; i < val.length; i++) { if (!val[i]) continue; verts += 1; if (val[i] >= 5 && val[i] <= 7) regular += 1; }
    }
    if (!tris) return { kind: 'none', quad: 0, regular: 0, sampled: 0 };
    const quad = paired / tris, reg = verts ? regular / verts : 0;
    return { kind: quad >= 0.6 ? 'quad' : reg >= 0.72 ? 'tri' : 'irregular', quad: Math.round(quad * 100) / 100, regular: Math.round(reg * 100) / 100, sampled: tris };
  }


  // ---------------------------------------------------------------- topology (owner 2026-11-29)
  // «тип её топологии (квад, триангулированная или нерегулярная - автоматически чтобы определялось)». A GLB holds
  // triangles only, so a quad mesh is recognised by its pairs: two triangles that share their longest edge (the quad's
  // diagonal), each with a near-right angle opposite to it. Otherwise the valence tells a regular triangle mesh (most
  // vertices have 5-7 edges) from an irregular one (a scan, a decimated or generated surface). Vertices are welded by
  // position, so UV seams do not count. Up to maxTris triangles are looked at.
  function topology(maxTris = 300000) {
    let left = maxTris, tris = 0, paired = 0, verts = 0, regular = 0;
    const a3 = new THREE.Vector3(), b3 = new THREE.Vector3(), c3 = new THREE.Vector3();
    for (const mesh of st.meshes) {
      if (left <= 0) break;
      const g = mesh.geometry, P = g.attributes.position, idx = g.index;
      if (!P) continue;
      const tn = Math.min(left, Math.floor((idx ? idx.count : P.count) / 3));
      if (tn < 1) continue;
      left -= tn;
      g.computeBoundingBox();
      const size = g.boundingBox.getSize(new THREE.Vector3());
      const q = 1 / (Math.max(size.x, size.y, size.z, 1e-9) * 2e-5);
      const weld = new Map(), wid = (i) => {
        const k = `${Math.round(P.getX(i) * q)},${Math.round(P.getY(i) * q)},${Math.round(P.getZ(i) * q)}`;
        let w = weld.get(k);
        if (w === undefined) { w = weld.size; weld.set(k, w); }
        return w;
      };
      const tv = new Int32Array(tn * 3), longKey = new Float64Array(tn), right = new Uint8Array(tn);
      const edges = new Map();                              // key -> [first triangle, second triangle | -1, count]
      const K = 4194304;
      const ekey = (u, v) => (u < v ? u * K + v : v * K + u);
      for (let t = 0; t < tn; t++) {
        const i0 = idx ? idx.getX(t * 3) : t * 3, i1 = idx ? idx.getX(t * 3 + 1) : t * 3 + 1, i2 = idx ? idx.getX(t * 3 + 2) : t * 3 + 2;
        const w0 = wid(i0), w1 = wid(i1), w2 = wid(i2);
        tv[t * 3] = w0; tv[t * 3 + 1] = w1; tv[t * 3 + 2] = w2;
        longKey[t] = -1;
        if (w0 === w1 || w1 === w2 || w0 === w2 || weld.size >= K) continue;   // a degenerate triangle
        a3.fromBufferAttribute(P, i0); b3.fromBufferAttribute(P, i1); c3.fromBufferAttribute(P, i2);
        const l01 = a3.distanceToSquared(b3), l12 = b3.distanceToSquared(c3), l20 = c3.distanceToSquared(a3);
        let lk, opp;                                        // the longest edge and the cosine of the angle facing it
        if (l01 >= l12 && l01 >= l20) { lk = ekey(w0, w1); opp = (l12 + l20 - l01) / (2 * Math.sqrt(l12 * l20) || 1); }
        else if (l12 >= l20) { lk = ekey(w1, w2); opp = (l01 + l20 - l12) / (2 * Math.sqrt(l01 * l20) || 1); }
        else { lk = ekey(w2, w0); opp = (l01 + l12 - l20) / (2 * Math.sqrt(l01 * l12) || 1); }
        longKey[t] = lk;
        right[t] = opp < 0.42 && opp > -0.47 ? 1 : 0;       // 65 .. 118 degrees
        for (const k of [ekey(w0, w1), ekey(w1, w2), ekey(w2, w0)]) {
          const e = edges.get(k);
          if (!e) edges.set(k, [t, -1, 1]); else { if (e[1] < 0) e[1] = t; e[2] += 1; }
        }
        tris += 1;
      }
      for (let t = 0; t < tn; t++) {
        if (longKey[t] < 0 || !right[t]) continue;
        const e = edges.get(longKey[t]);
        if (!e || e[2] !== 2) continue;
        const o = e[0] === t ? e[1] : e[0];
        if (o >= 0 && longKey[o] === longKey[t] && right[o]) paired += 1;
      }
      const val = new Uint16Array(weld.size);
      for (const k of edges.keys()) { const u = Math.floor(k / K), v = k - u * K; if (val[u] < 65535) val[u] += 1; if (val[v] < 65535) val[v] += 1; }
      for (let i = 0; i < val.length; i++) { if (!val[i]) continue; verts += 1; if (val[i] >= 5 && val[i] <= 7) regular += 1; }
    }
    if (!tris) return { kind: 'none', quad: 0, regular: 0, sampled: 0 };
    const quad = paired / tris, reg = verts ? regular / verts : 0;
    return { kind: quad >= 0.6 ? 'quad' : reg >= 0.72 ? 'tri' : 'irregular', quad: Math.round(quad * 100) / 100, regular: Math.round(reg * 100) / 100, sampled: tris };
  }

  // ---------------------------------------------------------------- picking for the texture painter (owner 2026-11-30)
  // «новая панель Texture Painter … рисовать на всех каналах … так же предусмотри ctrl+z, и пипетку». The painter must
  // know which texel is under the cursor, on a skinned model, at once. The model is drawn twice into off-screen targets
  // of the canvas size: its UV packed 16 bit per axis into RGBA, and the index of its material. A click then is one
  // pixel read. The targets are redrawn only after the camera, the pose or the size changed.
  const PICK_VERT = `
#include <common>
#include <skinning_pars_vertex>
varying vec2 vT4Uv;
void main() {
  vT4Uv = uv;
  #include <skinbase_vertex>
  #include <begin_vertex>
  #include <skinning_vertex>
  #include <project_vertex>
}`;
  const pickUvMat = new THREE.ShaderMaterial({ vertexShader: PICK_VERT, blending: THREE.NoBlending, side: THREE.DoubleSide, fragmentShader: `
varying vec2 vT4Uv;
void main() {
  vec2 q = clamp( floor( fract( vT4Uv ) * 65535.0 + 0.5 ), 1.0, 65535.0 );
  gl_FragColor = vec4( floor( q.x / 256.0 ), mod( q.x, 256.0 ), floor( q.y / 256.0 ), mod( q.y, 256.0 ) ) / 255.0;
}` });
  const pickIdMat = new THREE.ShaderMaterial({ vertexShader: PICK_VERT, blending: THREE.NoBlending, side: THREE.DoubleSide, uniforms: { uId: { value: 0 } }, fragmentShader: `
uniform float uId;
void main() { gl_FragColor = vec4( uId, 0.0, 0.0, 1.0 ); }` });
  function renderPick() {
    const w = renderer.domElement.width, h = renderer.domElement.height;
    if (!pick.uv || pick.w !== w || pick.h !== h) {
      if (pick.uv) { pick.uv.dispose(); pick.id.dispose(); }
      const opt = { minFilter: THREE.NearestFilter, magFilter: THREE.NearestFilter, depthBuffer: true, generateMipmaps: false };
      pick.uv = new THREE.WebGLRenderTarget(w, h, opt); pick.id = new THREE.WebGLRenderTarget(w, h, opt);
      pick.w = w; pick.h = h;
    }
    const mask = camera.layers.mask, over = scene.overrideMaterial, bg = scene.background, target = renderer.getRenderTarget();
    const clearCol = renderer.getClearColor(new THREE.Color()), clearA = renderer.getClearAlpha(), shadows = renderer.shadowMap.autoUpdate;
    scene.updateMatrixWorld();
    camera.layers.set(1); scene.background = null; renderer.shadowMap.autoUpdate = false;
    renderer.setClearColor(0x000000, 0);
    for (const [rt, mat] of [[pick.uv, pickUvMat], [pick.id, pickIdMat]]) {
      scene.overrideMaterial = mat;
      renderer.setRenderTarget(rt);
      renderer.clear();
      renderer.render(scene, camera);
    }
    scene.overrideMaterial = over; scene.background = bg; camera.layers.mask = mask; renderer.shadowMap.autoUpdate = shadows;
    renderer.setRenderTarget(target); renderer.setClearColor(clearCol, clearA);
    pick.dirty = false;
  }
  // x, y: CSS pixels inside the canvas -> { u, v, mat } (v = 0 is the first row of the image) or null
  function pickAt(x, y) {
    if (!st.root) return null;
    if (pick.dirty) renderPick();
    const k = pick.w / Math.max(1, renderer.domElement.clientWidth);
    const px = Math.floor(x * k), py = pick.h - 1 - Math.floor(y * k);
    if (px < 0 || py < 0 || px >= pick.w || py >= pick.h) return null;
    const b = pick.buf;
    renderer.readRenderTargetPixels(pick.uv, px, py, 1, 1, b);
    if (!(b[0] | b[1] | b[2] | b[3])) return null;
    const u = (b[0] * 256 + b[1]) / 65535, v = (b[2] * 256 + b[3]) / 65535;
    renderer.readRenderTargetPixels(pick.id, px, py, 1, 1, b);
    const mat = pick.mats[b[0] - 1];
    return mat ? { u, v, mat } : null;
  }

  // A rectangle of the picking targets at once (the painter's stamp reads the surface under the whole brush).
  // x, y, w, h: CSS pixels inside the canvas. Returns the raw texels, rows bottom-up as WebGL reads them: the texel of
  // column i, row j (top-down) starts at ((h - 1 - j) * w + i) * 4; x0, y0, w, h are in target pixels, k = target/CSS.
  function pickRect(x, y, w, h) {
    if (!st.root) return null;
    if (pick.dirty) renderPick();
    const k = pick.w / Math.max(1, renderer.domElement.clientWidth);
    const x0 = Math.max(0, Math.floor(x * k)), y0 = Math.max(0, Math.floor(y * k));
    const x1 = Math.min(pick.w, Math.ceil((x + w) * k)), y1 = Math.min(pick.h, Math.ceil((y + h) * k));
    const bw = x1 - x0, bh = y1 - y0;
    if (bw < 1 || bh < 1) return null;
    const uv = new Uint8Array(bw * bh * 4), id = new Uint8Array(bw * bh * 4);
    renderer.readRenderTargetPixels(pick.uv, x0, pick.h - y1, bw, bh, uv);
    renderer.readRenderTargetPixels(pick.id, x0, pick.h - y1, bw, bh, id);
    return { x0, y0, w: bw, h: bh, k, uv, id, mats: pick.mats.slice() };
  }

  // ---------------------------------------------------------------- wireframe over the model (owner 2026-11-30)
  // Every mesh gets a twin on the same geometry and skeleton, drawn as lines over the shaded surface, so the wire
  // follows the animation. A GLB holds triangles, so the wire shows triangles (a quad's diagonal included).
  const wireMat = new THREE.MeshBasicMaterial({ wireframe: true, color: 0x06110d, transparent: true, opacity: 0.3, toneMapped: false, depthWrite: false,
    polygonOffset: true, polygonOffsetFactor: -1, polygonOffsetUnits: -1 });
  function setWire(on) {
    st.wire = !!on;
    if (st.wire && !st.wireObjs && st.root) {
      st.wireObjs = [];
      for (const mesh of st.meshes) {
        const w = mesh.isSkinnedMesh ? new THREE.SkinnedMesh(mesh.geometry, wireMat) : new THREE.Mesh(mesh.geometry, wireMat);
        if (mesh.isSkinnedMesh) { w.bind(mesh.skeleton, mesh.bindMatrix); w.frustumCulled = false; }
        w.position.copy(mesh.position); w.quaternion.copy(mesh.quaternion); w.scale.copy(mesh.scale);
        w.renderOrder = 4; w.castShadow = false; w.receiveShadow = false; w.userData.t4wire = true;
        (mesh.parent || st.root).add(w);
        st.wireObjs.push(w);
      }
    }
    for (const w of st.wireObjs || []) w.visible = st.wire;
    st.dirty = true;
  }

  // ---------------------------------------------------------------- skeleton overlay
  function buildSkeleton() {
    const bones = st.bones;
    if (!bones.length) return;
    const index = new Map(bones.map((b, i) => [b, i]));
    const seg = [], depth = new Array(bones.length).fill(0);
    bones.forEach((b, i) => {
      const p = index.get(b.parent);
      if (p !== undefined) { seg.push([p, i]); }
    });
    const dof = (i) => { let d = 0, b = bones[i]; while (b.parent && index.has(b.parent)) { d++; b = b.parent; } return d; };
    bones.forEach((_, i) => { depth[i] = dof(i); });
    const maxDepth = Math.max(1, ...depth);
    const lg = new THREE.BufferGeometry();
    lg.setAttribute('position', new THREE.BufferAttribute(new Float32Array(seg.length * 6), 3));
    const lc = new Float32Array(seg.length * 6), c = new THREE.Color();
    seg.forEach(([, ch], s) => { boneColor(ch, c); lc.set([1, 1, 1, c.r, c.g, c.b], s * 6); });
    lg.setAttribute('color', new THREE.BufferAttribute(lc, 3));
    const lines = new THREE.LineSegments(lg, new THREE.LineBasicMaterial({ vertexColors: true, depthTest: false, transparent: true, opacity: 0.95, toneMapped: false }));
    const pg = new THREE.BufferGeometry();
    pg.setAttribute('position', new THREE.BufferAttribute(new Float32Array(bones.length * 3), 3));
    const pc = new Float32Array(bones.length * 3);
    bones.forEach((_, i) => { boneColor(i, c); pc.set([c.r, c.g, c.b], i * 3); });
    pg.setAttribute('color', new THREE.BufferAttribute(pc, 3));
    const points = new THREE.Points(pg, new THREE.PointsMaterial({ size: 9, sizeAttenuation: false, map: dots, alphaTest: 0.4, vertexColors: true, depthTest: false, transparent: true, toneMapped: false }));
    lines.renderOrder = 20; points.renderOrder = 21;
    lines.frustumCulled = points.frustumCulled = false;
    lines.visible = points.visible = false;
    scene.add(lines, points);
    st.skel = { lines, points, seg, depth, maxDepth, grow: 1 };
  }
  const _a = new THREE.Vector3(), _b = new THREE.Vector3();
  function updateSkeleton() {
    const sk = st.skel;
    if (!sk || !sk.lines.visible) return;
    const lp = sk.lines.geometry.attributes.position, pp = sk.points.geometry.attributes.position;
    const g = sk.grow * (sk.maxDepth + 1);
    const wp = st.bones.map((b) => new THREE.Vector3().setFromMatrixPosition(b.matrixWorld));
    sk.seg.forEach(([p, ch], s) => {
      const t = ease(g - sk.depth[ch] + 0.0);
      _a.copy(wp[p]); _b.copy(wp[p]).lerp(wp[ch], t);
      lp.setXYZ(s * 2, _a.x, _a.y, _a.z); lp.setXYZ(s * 2 + 1, _b.x, _b.y, _b.z);
    });
    st.bones.forEach((_, i) => {
      const shown = g - sk.depth[i] >= 0.98;
      const q = shown ? wp[i] : (wp[0] || wp[i]);
      pp.setXYZ(i, q.x, q.y, shown ? q.z : q.z);
    });
    lp.needsUpdate = pp.needsUpdate = true;
  }
  function setBonesVisible(on) {
    if (!st.skel) return;
    st.skel.lines.visible = st.skel.points.visible = !!on;
    st.dirty = true;
  }

  // ---------------------------------------------------------------- voxels
  function buildVoxels() {
    const data = voxelize(st.meshes, st.box);
    const n = data.bone.length;
    if (!n) return;
    const geo = new THREE.BoxGeometry(data.cell * 0.9, data.cell * 0.9, data.cell * 0.9);
    const aH = new Float32Array(n);
    for (let i = 0; i < n; i++) aH[i] = Math.min(1, Math.max(0, (data.pos[i * 3 + 1] - data.minY) / data.height + (Math.random() - 0.5) * 0.03));
    geo.setAttribute('aH', new THREE.InstancedBufferAttribute(aH, 1));
    const uniforms = { uIn: { value: 0 }, uOut: { value: 0 }, uScan: { value: 0 }, uBand: { value: 0 }, uGlow: { value: 0.25 } };
    const mat = new THREE.MeshStandardMaterial({ color: 0x8a8a8a, roughness: 0.55, metalness: 0.0, envMapIntensity: 0.6 });
    mat.onBeforeCompile = (sh) => {
      Object.assign(sh.uniforms, uniforms);
      sh.vertexShader = `attribute float aH;\nuniform float uIn;\nuniform float uOut;\nuniform float uScan;\nuniform float uBand;\n${sh.vertexShader}`
        .replace('#include <begin_vertex>', `float t4a = smoothstep(aH * 0.8, aH * 0.8 + 0.2, uIn) * (1.0 - smoothstep(aH * 0.8, aH * 0.8 + 0.2, uOut));
        float t4b = exp(-pow((aH - uScan) * 6.0, 2.0));
        vec3 transformed = position * mix(t4a * (1.0 + 0.35 * t4b), t4b * 1.2, uBand);`);
      sh.fragmentShader = `uniform float uGlow;\n${sh.fragmentShader}`
        .replace('#include <emissivemap_fragment>', '#include <emissivemap_fragment>\n#ifdef USE_COLOR\n totalEmissiveRadiance += vColor.rgb * uGlow;\n#endif');
    };
    const mesh = new THREE.InstancedMesh(geo, mat, n);
    const m4 = new THREE.Matrix4(), c = new THREE.Color();
    for (let i = 0; i < n; i++) {
      m4.makeTranslation(data.pos[i * 3], data.pos[i * 3 + 1], data.pos[i * 3 + 2]);
      mesh.setMatrixAt(i, m4);
      mesh.setColorAt(i, c.set(0x7fd8ff));
    }
    mesh.frustumCulled = false;
    mesh.visible = false;
    scene.add(mesh);
    st.vox = { mesh, data, uniforms, aH };
  }
  function voxColors(kind) {
    const vx = st.vox;
    if (!vx) return;
    const c = new THREE.Color();
    for (let i = 0; i < vx.data.bone.length; i++) {
      if (kind === 'bones' && vx.data.bone[i] >= 0) boneColor(vx.data.bone[i], c);
      else c.setHSL(0.44 + vx.aH[i] * 0.12, 0.85, 0.5);
      vx.mesh.setColorAt(i, c);
    }
    vx.mesh.instanceColor.needsUpdate = true;
  }

  // ---------------------------------------------------------------- the build effect
  function stopFx(silent) {
    const fx = st.fx;
    st.fx = null;
    if (st.vox) st.vox.mesh.visible = false;
    if (st.root) setClip(null);
    clip.constant = 1e9;
    if (st.skel) { st.skel.grow = 1; setBonesVisible(st.showBones); }
    if (fx && fx.kind === 'build' && !silent) { startDefaultClip(); emit('build', { done: true }); }
    st.dirty = true;
  }
  function startScan() {            // the model is still being rigged: a voxel wave runs over it
    if (!st.vox) return;
    voxColors('scan');
    const u = st.vox.uniforms;
    u.uBand.value = 1; u.uIn.value = 1; u.uOut.value = 0; u.uGlow.value = 0.45;
    st.vox.mesh.visible = true;
    st.fx = { kind: 'scan', t: 0 };
  }
  function startBuild(fast) {       // voxels by bone -> the skeleton grows -> the voxels melt into the mesh
    if (!st.vox) { startDefaultClip(); return; }
    voxColors(st.bones.length ? 'bones' : 'scan');
    const u = st.vox.uniforms;
    u.uBand.value = 0; u.uIn.value = fast ? 0.35 : 0; u.uOut.value = 0; u.uGlow.value = 0.1;
    st.vox.mesh.visible = true;
    clip.constant = st.box.min.y - st.radius;     // the mesh is hidden under the plane
    setClip([clip]);
    if (st.skel) { st.skel.grow = 0; setBonesVisible(true); }
    st.fx = { kind: 'build', t: 0, tin: fast ? 0.55 : 1.3, tsk: st.skel ? (fast ? 0.75 : 1.2) : 0.1, tout: fast ? 1.0 : 1.5 };
    emit('build', { done: false });
  }
  function tickFx(dt) {
    const fx = st.fx;
    if (!fx) return;
    fx.t += dt;
    const u = st.vox.uniforms;
    if (fx.kind === 'scan') {
      u.uScan.value = 0.5 - 0.62 * Math.cos(fx.t * 1.25);
      return;
    }
    const a = fx.t / fx.tin, b = (fx.t - fx.tin) / fx.tsk, c = (fx.t - fx.tin - fx.tsk) / fx.tout;
    u.uIn.value = Math.max(u.uIn.value, Math.min(1, a) * 1.02);
    u.uScan.value = Math.min(1.3, a * 1.2);
    if (st.skel) st.skel.grow = Math.min(1, Math.max(0, b));
    if (c > 0) {
      const p = ease(Math.min(1, c));
      u.uOut.value = p * 1.02;
      clip.constant = st.box.min.y + (st.box.max.y - st.box.min.y) * Math.min(1.05, (p - 0.08) / 0.8);
    }
    if (c >= 1) stopFx(false);
  }

  // ---------------------------------------------------------------- animation
  function playClip(name) {
    if (!st.mixer) return;
    const clipObj = st.clips.find((c) => c.name === name);
    if (!clipObj) return;
    st.rest = false;
    const next = st.mixer.clipAction(clipObj);
    next.reset().setEffectiveWeight(1).play();
    if (st.action && st.action !== next) st.action.crossFadeTo(next, 0.25, false);
    st.action = next; st.clipName = name; st.paused = false; st.mixer.timeScale = 1;
    emit('clip', { name, paused: false });
  }
  // library preview (2026-11-19): a clip of the picker played on this rig without a reload
  function boneByName(name) {
    const safe = THREE.PropertyBinding.sanitizeNodeName(name);
    return st.bones.find((b) => (b.userData && b.userData.name) === name || b.name === name || b.name === safe);
  }
  function previewClip(doc) {
    if (!st.root || !doc || !doc.times || !doc.rot) return null;
    const times = Float32Array.from(doc.times), tracks = [];
    for (const [bn, vals] of Object.entries(doc.rot)) {
      const b = boneByName(bn);
      if (b && vals.length === times.length * 4) tracks.push(new THREE.QuaternionKeyframeTrack(`${b.uuid}.quaternion`, times, Float32Array.from(vals)));
    }
    for (const [bn, vals] of Object.entries(doc.pos || {})) {
      const b = boneByName(bn);
      if (b && vals.length === times.length * 3) tracks.push(new THREE.VectorKeyframeTrack(`${b.uuid}.position`, times, Float32Array.from(vals)));
    }
    if (!tracks.length) return null;
    const name = String(doc.name || doc.id);
    const clip = new THREE.AnimationClip(name, Number(doc.duration) || -1, tracks);
    if (!st.mixer) st.mixer = new THREE.AnimationMixer(st.root);
    const i = st.clips.findIndex((c) => c.name === name);
    let at = 0;
    if (i >= 0) {
      if (st.action && st.action.getClip() === st.clips[i]) { at = st.action.time; st.action.stop(); st.action = null; }
      st.mixer.uncacheClip(st.clips[i]);
      st.clips[i] = clip;
    } else st.clips.push(clip);
    stopFx(false);
    playClip(name);
    if (at > 0 && st.action && at < clip.duration) st.action.time = at;
    st.dirty = true;
    return name;
  }
  // The rest pose (owner 2026-11-29, the «Т-поза» button): every node goes back to the transform the file gave it, the
  // clips stop. A clip started afterwards leaves it.
  function applyRest() {
    if (!st.root) return;
    if (st.mixer) st.mixer.stopAllAction();
    st.action = null;
    st.root.traverse((o) => {
      const r = o.userData.t4rest;
      if (r) { o.position.copy(r.p); o.quaternion.copy(r.q); o.scale.copy(r.s); }
    });
    st.root.updateMatrixWorld(true);
    st.dirty = true;
    emit('clip', { name: null, paused: st.paused, rest: true });
  }
  function setRest(on) {
    st.rest = !!on;
    if (st.fx && st.fx.kind === 'build') return;            // the build effect ends in startDefaultClip, which honours it
    if (st.rest) applyRest();
    else if (st.root && !st.action) { const back = st.clipName; st.clipName = null; if (back && st.clips.some((c) => c.name === back)) playClip(back); else startDefaultClip(); }
  }
  function startDefaultClip() {
    if (st.rest) { applyRest(); return; }
    if (!st.clips.length || st.action) return;
    const pick = st.clips.find((c) => /idle/i.test(c.name)) || st.clips.find((c) => /walk/i.test(c.name)) || st.clips[0];
    playClip(pick.name);
  }
  function setPaused(p) {
    st.paused = !!p;
    if (st.mixer) st.mixer.timeScale = st.paused ? 0 : 1;
    emit('clip', { name: st.clipName, paused: st.paused });
  }

  // ---------------------------------------------------------------- loading
  function setModel(gltf, { rigged, intro }) {
    clearModel();
    const root = gltf.scene;
    st.root = root; st.rigged = !!rigged;
    scene.add(root);
    const maxAniso = Math.min(8, renderer.capabilities.getMaxAnisotropy());
    const bones = new Set();
    let verts = 0, tris = 0;
    root.traverse((o) => {
      if (!o.isMesh) return;
      st.meshes.push(o);
      o.castShadow = true; o.receiveShadow = true;
      if (o.isSkinnedMesh) { o.frustumCulled = false; o.skeleton.bones.forEach((b) => bones.add(b)); }
      const mats = Array.isArray(o.material) ? o.material : [o.material];
      o.userData.t4mats = mats;
      o.layers.enable(1);                                   // the painter's picking pass draws layer 1 only
      for (const m of mats) if (m && !pick.mats.includes(m)) pick.mats.push(m);
      o.onBeforeRender = (r, sc, cam, geo, material, group) => {
        if (material !== pickIdMat) return;
        const m = mats[group ? group.materialIndex : 0] || mats[0];
        pickIdMat.uniforms.uId.value = (pick.mats.indexOf(m) + 1) / 255;
        pickIdMat.uniformsNeedUpdate = true;
      };
      for (const m of mats) lookPatch(m);
      for (const m of mats) for (const k of ['map', 'normalMap', 'roughnessMap', 'metalnessMap', 'emissiveMap', 'aoMap']) if (m[k]) m[k].anisotropy = maxAniso;
      for (const m of mats) {                               // a texture the file only points at (a path on the author's
        const as = gltf.parser.associations.get(m);         // disk) never loads: show the shape in neutral grey, not black
        const def = as && as.materials != null ? (gltf.parser.json.materials || [])[as.materials] : null;
        const wants = !!(def && def.pbrMetallicRoughness && def.pbrMetallicRoughness.baseColorTexture);
        let missing = wants && (!m.map || !m.map.image);
        if (wants && !missing && m.map.image.width <= 2 && m.map.image.height <= 2) {   // the viewer copy puts a black
          try {                                                                         // pixel where an image was missing
            const cv = document.createElement('canvas'); cv.width = cv.height = 1;
            const cx = cv.getContext('2d'); cx.drawImage(m.map.image, 0, 0, 1, 1);
            const px = cx.getImageData(0, 0, 1, 1).data;
            missing = px[0] + px[1] + px[2] < 12;
          } catch (e) { missing = false; }
        }
        if (missing) { m.map = null; m.color.setScalar(0.72); if (m.metalness > 0.3) m.metalness = 0.1; m.needsUpdate = true; }
      }
      verts += o.geometry.attributes.position.count;
      tris += (o.geometry.index ? o.geometry.index.count : o.geometry.attributes.position.count) / 3;
      o.geometry.userData.t4needAo = true;
      if (!o.geometry.attributes.normal) {
        // The file has no normals (2026-11-16, the cow 4f11df96: an FBX without smoothing data; owner: «у каждого
        // полигона видны треугольники»): the loader then shades every face flat. Normals are built here - smooth
        // across every edge softer than CREASE, hard edges stay hard - by position, so a UV seam does not show.
        const n = (o.geometry.index ? o.geometry.index.count : o.geometry.attributes.position.count) / 3;
        try {
          o.geometry.computeBoundingBox();
          const size = o.geometry.boundingBox.getSize(new THREE.Vector3()).length();
          if (n <= 400000 && size > 0.05) { const g2 = toCreasedNormals(o.geometry, CREASE); if (g2 !== o.geometry) { o.geometry.dispose(); o.geometry = g2; } }
          else o.geometry.computeVertexNormals();
        } catch (e) { try { o.geometry.computeVertexNormals(); } catch (e2) { /* flat stays */ } }
        if (o.geometry.attributes.normal) for (const m of mats) if (m.flatShading) { m.flatShading = false; m.needsUpdate = true; }
      } else fixWinding(o.geometry);
    });
    for (const o of st.meshes) {                           // the vertex AO channel: white until it is baked
      const n = o.geometry.attributes.position.count;
      o.geometry.setAttribute('t4ao', new THREE.BufferAttribute(new Uint8Array(n).fill(255), 1, true));
    }
    scanTextures();
    if (st.texWant) setTexSize(st.texWant);
    applyChannels();
    root.traverse((o) => { o.userData.t4rest = { p: o.position.clone(), q: o.quaternion.clone(), s: o.scale.clone() }; });
    st.bones = [...bones];
    root.updateMatrixWorld(true);
    for (const m of st.meshes) if (m.isSkinnedMesh) m.skeleton.update();
    modelBox(st.meshes, st.box);
    if (st.box.isEmpty()) st.box.set(new THREE.Vector3(-1, 0, -1), new THREE.Vector3(1, 2, 1));
    st.face = null;                                       // a face rig (eye and lid bones): the camera frames the face
    const eyeL = root.getObjectByName('Eye_L'), eyeR = root.getObjectByName('Eye_R');
    if (eyeL && eyeR && root.getObjectByName('LidUp_L')) {
      const a = eyeL.getWorldPosition(new THREE.Vector3()), b = eyeR.getWorldPosition(new THREE.Vector3());
      const ipd = a.distanceTo(b);
      if (ipd > 1e-6) st.face = { center: a.add(b).multiplyScalar(0.5).add(new THREE.Vector3(0, -0.55 * ipd, 0)), ipd };
    }
    fit(false);
    st.clips = (gltf.animations || []).filter((c) => !INTERNAL_CLIPS.has(c.name));
    st.mixer = st.clips.length ? new THREE.AnimationMixer(root) : null;
    buildSkeleton();
    buildVoxels();
    applyMode();
    if (st.wire) setWire(true);
    const info = { rigged: !!rigged, verts, tris: Math.round(tris), bones: st.bones.length, clips: st.clips.map((c) => ({ name: c.name, duration: c.duration })), tex: texInfo() };
    emit('model', info);
    if (!rigged) startScan();
    else if (intro === 'none') { setBonesVisible(st.showBones); startDefaultClip(); }
    else if (st.face) { setBonesVisible(st.showBones); startDefaultClip(); }   // a face close-up: no voxel build
    else startBuild(intro === 'fast');
    controls.autoRotate = !rigged && !st.userMoved;
    st.dirty = true;
    return info;
  }

  function texInfo() {
    const T = st.tex;
    return { native: T.native, size: T.size, sizes: T.sizes.slice(), channels: JSON.parse(JSON.stringify(T.channels)), shader: T.shader,
      textures: T.textures || 0, aoMap: T.aoMap, aoBaked: st.aoBaked };
  }
  async function load(url, { rigged = true, intro = 'fast', onProgress } = {}) {
    const token = ++st.token;
    if (st.abort) st.abort.abort();
    st.abort = new AbortController();
    const buf = await fetchBuffer(url, onProgress, st.abort.signal);
    if (token !== st.token) return null;
    const gltf = await loader.parseAsync(buf, '');
    if (token !== st.token) { disposeTree(gltf.scene); return null; }
    return setModel(gltf, { rigged, intro });
  }

  // ---------------------------------------------------------------- loop
  const clock = new THREE.Clock();
  function frame() {
    requestAnimationFrame(frame);
    if (st.capture) return;                               // preview capture renders its own frames (shot)
    const dt = Math.min(clock.getDelta(), 0.1);
    const moving = !!st.fx || (st.mixer && st.action && !st.paused) || controls.autoRotate;
    if (st.mixer) st.mixer.update(dt);
    if (moving) pick.dirty = true;
    tickFx(dt);
    const changed = controls.update();
    if (!moving && !changed && !st.dirty) return;
    st.dirty = false;
    scene.updateMatrixWorld();
    updateSkeleton();
    lookTick();
    renderer.render(scene, camera);
  }
  requestAnimationFrame(frame);

  // ---------------------------------------------------------------- preview capture (/static/capture4.html)
  // One deterministic frame: the clip time and the camera orbit are set per call, so a slow GPU never drops a frame
  // and a clip of n loops closes on itself. Returns a JPEG data URL of w x h.
  let capOut = null;
  function shot({ time = 0, yaw = 0, pitch = 9, w = 1080, h = 1920, clip = null, quality = 0.9, label = '', labelScale = 1, labelTop = false, face = true } = {}) {
    if (!st.root) return null;
    if (!st.capture) {
      st.capture = true;
      if (st.fx) stopFx(true);
      controls.enabled = false;
      const c = document.createElement('canvas');
      c.width = 4; c.height = 256;
      const g = c.getContext('2d');
      const gr = g.createLinearGradient(0, 0, 0, 256);
      gr.addColorStop(0, '#39424f'); gr.addColorStop(0.55, '#1c212b'); gr.addColorStop(1, '#0b0d11');
      g.fillStyle = gr; g.fillRect(0, 0, 4, 256);
      const bg = new THREE.CanvasTexture(c);
      bg.colorSpace = THREE.SRGBColorSpace;
      scene.background = bg;
      capOut = document.createElement('canvas');
      st.root.traverse((o) => {                           // a white model without textures burns out: light clay
        for (const m of (Array.isArray(o.material) ? o.material : [o.material])) {
          if (m && m.isMeshStandardMaterial && !m.map && m.color && Math.min(m.color.r, m.color.g, m.color.b) > 0.85) {
            m.color.setScalar(0.6); m.roughness = Math.max(m.roughness, 0.62); m.metalness = Math.min(m.metalness, 0.1);
          }
        }
      });
    }
    if (renderer.domElement.width !== w || renderer.domElement.height !== h) {
      renderer.setPixelRatio(1);
      renderer.setSize(w, h, false);
    }
    camera.aspect = w / h;
    if (capOut.width !== w || capOut.height !== h) { capOut.width = w; capOut.height = h; }   // also when the canvas already had this size
    if (st.mixer && clip && clip !== st.clipName) {
      const c = st.clips.find((x) => x.name === clip);
      if (c) {
        st.mixer.stopAllAction();
        st.action = st.mixer.clipAction(c);
        st.action.reset().setEffectiveWeight(1).play();
        st.clipName = clip; st.paused = false; st.mixer.timeScale = 1;
      }
    }
    if (st.capClip !== st.clipName || !st.capBox) {       // frame the clip's own extent, not the rest pose's arm span
      st.capClip = st.clipName;
      const all = new THREE.Box3(), one = new THREE.Box3();
      const dur = st.mixer && st.action ? st.action.getClip().duration : 0;
      const n = dur > 0 ? 8 : 1;
      for (let k = 0; k < n; k++) {
        if (dur > 0) st.mixer.setTime((dur * k) / n);
        scene.updateMatrixWorld(true);
        for (const m of st.meshes) if (m.isSkinnedMesh && m.skeleton) m.skeleton.update();
        all.union(modelBoxTrim(st.meshes, one));
      }
      st.capBox = all.isEmpty() ? st.box.clone() : all;
    }
    if (st.mixer) st.mixer.setTime(time);
    const size = st.capBox.getSize(new THREE.Vector3()), center = st.capBox.getCenter(new THREE.Vector3());
    const fov = (camera.fov * Math.PI) / 180;
    const wide = Math.hypot(size.x, size.z);              // the model turns under the orbit: its diagonal must fit
    const fitH = ((size.y / 2) / Math.tan(fov / 2)) * 1.24;
    const fitW = ((wide / 2) / Math.tan(fov / 2) / camera.aspect) * 1.1;
    let dist = Math.max(fitH, fitW) + wide / 4;
    if (st.face && face) {                                // a face rig: the frame is the face, not the bust
      const f = st.face;
      center.copy(f.center);
      dist = Math.max((1.62 * f.ipd) / Math.tan(fov / 2), (1.4 * f.ipd) / Math.tan(fov / 2) / camera.aspect) * 1.06;
      if (face === 'eyes') {                              // review: the two eyes fill the frame
        center.y += 0.55 * f.ipd;
        dist = Math.max((0.5 * f.ipd) / Math.tan(fov / 2), (1.05 * f.ipd) / Math.tan(fov / 2) / camera.aspect);
      }
    }
    const front = { '+z': 0, '-z': Math.PI, '+x': Math.PI / 2, '-x': -Math.PI / 2 }[st.front] || 0;
    const a = front + (yaw * Math.PI) / 180, p = (pitch * Math.PI) / 180;
    camera.position.set(center.x + Math.sin(a) * Math.cos(p) * dist, center.y + Math.sin(p) * dist,
      center.z + Math.cos(a) * Math.cos(p) * dist);
    camera.near = dist / 200; camera.far = dist * 40;
    camera.updateProjectionMatrix();
    camera.lookAt(center);
    scene.updateMatrixWorld();
    updateSkeleton();
    lookTick();
    renderer.render(scene, camera);
    const g = capOut.getContext('2d');
    g.drawImage(renderer.domElement, 0, 0, w, h);
    if (label) {                                          // labelTop: a review clip names the animation at the top
      const px = Math.round(h * 0.019 * (labelScale || 1));
      g.font = `600 ${px}px system-ui, -apple-system, "Segoe UI", sans-serif`;
      g.textAlign = 'center';
      g.fillStyle = labelTop ? 'rgba(255,255,255,.88)' : 'rgba(255,255,255,.5)';
      g.fillText(label, w / 2, labelTop ? Math.round(h * 0.03) + px : h - Math.round(h * 0.03));
    }
    return capOut.toDataURL('image/jpeg', quality);
  }

  return {
    load,
    shot,
    get clips() { return st.clips.map((c) => ({ name: c.name, duration: c.duration })); },
    on(name, fn) { st.listeners[name] = fn; },
    playClip,
    previewClip,
    togglePause() { setPaused(!st.paused); },
    setRest,
    get rest() { return !!st.rest; },
    setWire,
    get wire() { return !!st.wire; },
    // for the texture painter (paint.js): the renderer, the texture entries and the picker
    get internals() {
      return { THREE, renderer, camera, controls, pickAt, pickRect, get meshes() { return st.meshes; }, get tex() { return st.tex; }, get mats() { return pick.mats; },
        get paused() { return st.paused; }, redraw() { st.dirty = true; }, invalidatePick() { pick.dirty = true; } };
    },
    setMode(mode) { if (['pbr', 'clay', 'weights'].includes(mode)) { st.mode = mode; applyMode(); } },
    setLook,
    setChannelView,
    get channelView() { return st.view || null; },
    setLight,
    get lights() { return { ...st.lights }; },
    setChannel,
    get channels() { return { ...st.ch }; },
    get tex() { return texInfo(); },
    setTexSize(px) { st.texWant = Number(px) || 0; return setTexSize(px); },
    bakeAO,
    topology,
    get look() { return st.look; },
    get looks() { return Object.keys(LOOKS); },
    setBones(on) { st.showBones = !!on; if (!st.fx || st.fx.kind !== 'build') setBonesVisible(st.showBones); },
    replay() { if (st.root && st.rigged) { stopFx(true); if (st.action) { st.action.stop(); st.action = null; st.mixer.stopAllAction(); } startBuild(false); } },
    skip() { if (st.fx && st.fx.kind === 'build') stopFx(false); },
    resetView() { st.userMoved = false; fit(true); st.dirty = true; },
    setFront(axis) { if (['+z', '-z', '+x', '-x'].includes(axis) && axis !== st.front) { st.front = axis; if (st.root && !st.userMoved) fit(true); st.dirty = true; } },
    get building() { return !!(st.fx && st.fx.kind === 'build'); },
    get debug() {
      const live = modelBox(st.meshes, new THREE.Box3());
      const r = (v) => [v.x, v.y, v.z].map((x) => Math.round(x * 1000) / 1000);
      return { rest: [r(st.box.min), r(st.box.max)], live: [r(live.min), r(live.max)], cam: r(camera.position), target: r(controls.target), front: st.front,
        roots: st.root ? st.root.children.map((c) => [c.name, r(c.position), c.quaternion.toArray().map((x) => Math.round(x * 1000) / 1000)]) : [] };
    },
    get hasModel() { return !!st.root; },
    get isFace() { return !!st.face; },
  };
}
