import {
  BufferAttribute, DataTexture, DataUtils, HalfFloatType, LinearFilter,
  LinearSRGBColorSpace, Mesh, RGBAFormat,
} from 'three';
import { active, lightState, localGeometry, recordsFor, signature, snapshot } from './baker/snapshot.js';
import { decode, encode } from './baker/codec.js';

function guard(signal) {
  if (signal?.aborted) throw new DOMException('Light bake cancelled.', 'AbortError');
}

async function trace(input, signal, progress) {
  guard(signal);
  if (typeof Worker === 'undefined') {
    const { traceAtlas } = await import('./baker/trace.js');
    return traceAtlas(input, (fraction, label) => { guard(signal); progress(fraction, label); });
  }
  const worker = new Worker(new URL('./baker/worker.js', import.meta.url), { type: 'module' });
  let abort;
  try {
    return await new Promise((resolve, reject) => {
      abort = () => reject(new DOMException('Light bake cancelled.', 'AbortError'));
      signal?.addEventListener('abort', abort, { once: true });
      worker.onerror = event => reject(new Error(event.message || 'Lightmap worker failed to start.'));
      worker.onmessage = ({ data }) => {
        if (data.error) reject(new Error(data.error));
        else if (data.result) resolve(data.result);
        else progress(data.fraction, data.label);
      };
      const buffers = input.draws.flatMap(draw => Object.values(draw).filter(ArrayBuffer.isView).map(v => v.buffer));
      worker.postMessage(input, buffers);
    });
  } finally {
    signal?.removeEventListener('abort', abort);
    worker.terminate();
  }
}

function makeMap(bytes, side, range) {
  if (bytes.length !== side * side * 4) throw new Error('Invalid lightmap dimensions.');
  const values = new Uint16Array(bytes.length);
  for (let i = 0; i < bytes.length; i += 4) {
    const multiplier = range * bytes[i + 3] / (255 * 255);
    for (let c = 0; c < 3; c++) values[i + c] = DataUtils.toHalfFloat(bytes[i + c] * multiplier);
    values[i + 3] = 0x3c00;
  }
  const map = new DataTexture(values, side, side, RGBAFormat, HalfFloatType);
  map.name = 'Real Scene • irradiance';
  map.channel = 1;
  map.colorSpace = LinearSRGBColorSpace;
  map.magFilter = map.minFilter = LinearFilter;
  map.generateMipmaps = false;
  map.needsUpdate = true;
  return map;
}

function restore(mesh) {
  const state = active.get(mesh);
  if (!state) return;
  if (state.replacement) {
    mesh.remove(state.replacement);
    mesh.material.dispose();
    mesh.castShadow = state.castShadow;
  }
  state.bakedGeometry.dispose();
  for (const mat of state.bakedMaterials) mat.dispose();
  if (--state.atlas.users === 0) state.atlas.map.dispose();
  mesh.geometry = state.geometry;
  mesh.material = state.material;
  active.delete(mesh);
}

export function clearLightmaps(roots) {
  const targets = new Set();
  for (const root of roots) root.traverse(mesh => { if (active.has(mesh)) targets.add(mesh); });
  for (const mesh of targets) restore(mesh);
}

function replace(record, atlas, uv, strength) {
  const { node, materials } = record;
  const bakedGeometry = localGeometry(record);
  bakedGeometry.setAttribute('uv1', new BufferAttribute(uv, 2, true));
  const bakedMaterials = materials.map(material => {
    const next = material.clone();
    if ('lightMap' in next) {
      next.lightMap = atlas.map;
      next.lightMapIntensity = strength;
    }
    if (atlas.direct && (next.isMeshStandardMaterial || next.isMeshPhongMaterial || next.isMeshLambertMaterial)) {
      // Direct diffuse is already present in this atlas. Keep realtime glints
      // and reflections, while dynamic characters continue using the live rig.
      const originalCompile = material.onBeforeCompile;
      const key = material.customProgramCacheKey();
      next.customProgramCacheKey = () => key + ':real-scene-baked-direct';
      next.onBeforeCompile = (shader, renderer) => {
        originalCompile.call(next, shader, renderer);
        shader.fragmentShader = shader.fragmentShader.replace(
          '#include <lights_fragment_end>',
          '#include <lights_fragment_end>\nreflectedLight.directDiffuse = vec3(0.0);',
        );
      };
    }
    if (node.isInstancedMesh && node.instanceColor) next.vertexColors = true;
    next.needsUpdate = true;
    return next;
  });
  const material = Array.isArray(node.material) ? bakedMaterials : bakedMaterials[0];
  const state = {
    geometry: node.geometry, material: node.material, castShadow: node.castShadow,
    bakedGeometry, bakedMaterials, atlas,
  };
  if (node.isInstancedMesh) {
    // Instances share one vertex stream, but each instance needs distinct UV2.
    // Keep the authored GPU instances intact so Clear is lossless.
    const replacement = new Mesh(bakedGeometry, material);
    replacement.userData.skipBake = true;
    replacement.userData.bakerProxy = true;
    replacement.name = node.name + ' · baked';
    replacement.castShadow = node.castShadow;
    replacement.receiveShadow = node.receiveShadow;
    replacement.layers.mask = node.layers.mask;
    state.replacement = replacement;
    node.material = materials[0].clone();
    node.material.visible = false;
    node.castShadow = false;
    node.add(replacement);
  } else {
    node.geometry = bakedGeometry;
    node.material = material;
  }
  active.set(node, state);
  atlas.users++;
}

export async function applyLightmaps(roots, data, { signal } = {}) {
  if (!data) { clearLightmaps(roots); return; }
  if (data.version !== 1 || !Array.isArray(data.uvs)) throw new Error('Unknown lightmap format.');
  const records = recordsFor(roots);
  if (!records.length || signature(records) !== data.signature || records.length !== data.uvs.length) {
    throw new Error('Static geometry changed. Bake lighting again.');
  }
  const bytes = await decode(data.rgbm);
  const coordinates = await Promise.all(data.uvs.map(async (payload, i) => {
    const bytes = await decode(payload);
    if (bytes.byteLength !== records[i].count * records[i].instances * 4) throw new Error('UV2 size mismatch.');
    return new Uint16Array(bytes.buffer, bytes.byteOffset, bytes.byteLength / 2);
  }));
  guard(signal);
  const atlas = { map: makeMap(bytes, data.resolution, data.range), users: 0, direct: data.direct };
  clearLightmaps(roots);
  try {
    for (let i = 0; i < records.length; i++) replace(records[i], atlas, coordinates[i], data.intensity ?? 1);
  } catch (error) {
    clearLightmaps(roots);
    if (!atlas.users) atlas.map.dispose();
    throw error;
  }
  return atlas.map;
}

export async function bakeLightmaps({
  scene, roots, lights, resolution = 512, samples = 8, bounces = 1, direct = false,
  intensity = 1, aoDistance = 5, signal, onProgress = () => {},
}) {
  guard(signal);
  if (!Array.isArray(roots) || !roots.length) throw new Error('Select at least one static object.');
  if (!lights?.length) {
    lights = [];
    scene?.traverseVisible(obj => { if (obj.isLight) lights.push(obj); });
  }
  const records = recordsFor(roots);
  if (!records.length) throw new Error('No visible static surfaces to bake.');
  const geometrySignature = signature(records);
  const options = {
    draws: [], lights: lightState(lights), direct: Boolean(direct), bounces: bounces ? 1 : 0,
    resolution: Math.max(64, Math.min(2048, Math.round(Number(resolution) || 512))),
    samples: Math.max(1, Math.min(64, Math.round(Number(samples) || 8))),
    aoDistance: Math.max(.01, Number(aoDistance) || 5),
  };
  const averages = new Map();
  const groups = new Map();
  roots.forEach((root, i) => root.traverse(node => groups.set(node, i)));
  let last = performance.now();
  onProgress(0, 'Reading static surfaces');
  for (const record of records) {
    guard(signal);
    options.draws.push(snapshot(record, groups.get(record.node), averages));
    if (performance.now() - last > 20) {
      onProgress(.075 * options.draws.length / records.length, 'Reading static surfaces');
      await new Promise(resolve => setTimeout(resolve, 0));
      last = performance.now();
    }
  }
  const result = await trace(options, signal, onProgress);
  guard(signal);
  onProgress(.96, 'Compressing lightmap');
  const data = {
    version: 1, signature: geometrySignature, resolution: result.side, range: result.range,
    samples: options.samples, bounces: options.bounces, direct: options.direct,
    intensity: Math.max(0, Number(intensity)), charts: result.chartCount, covered: result.covered,
    texelsPerMetre: result.texelsPerMetre,
    rgbm: await encode(result.rgba),
    uvs: await Promise.all(result.uvs.map(encode)),
  };
  guard(signal);
  await applyLightmaps(roots, data, { signal });
  onProgress(1, 'Lightmap ready');
  return data;
}

export { exportUnityScene, importUnityScene } from './baker/unity.js';
