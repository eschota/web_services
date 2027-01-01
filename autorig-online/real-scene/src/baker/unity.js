import {
  BufferGeometry, Color, DataTexture, DataUtils, DoubleSide, Float32BufferAttribute,
  AmbientLight, DirectionalLight, Group, HalfFloatType, HemisphereLight, LinearFilter,
  LinearSRGBColorSpace, Mesh, MeshStandardMaterial, PointLight, RepeatWrapping,
  RGBAFormat, SRGBColorSpace, SpotLight, TextureLoader,
} from 'three';
import { base64, decode, from64 } from './codec.js';
import { lightState, localGeometry, recordsFor, signature } from './snapshot.js';

function encodedAttribute(attribute, size) {
  if (!attribute) return '';
  const result = new Float32Array(attribute.count * size);
  for (let i = 0; i < attribute.count; i++) {
    result[i * size] = attribute.getX(i);
    result[i * size + 1] = attribute.getY(i);
    if (size > 2) result[i * size + 2] = attribute.getZ(i);
  }
  return base64(result);
}

function textureIndex(texture, index, images) {
  if (!texture?.image || typeof document === 'undefined') return -1;
  if (index.has(texture)) return index.get(texture);
  const { width, height } = texture.image;
  if (!width || !height || texture.isDataTexture) return -1;
  const canvas = document.createElement('canvas');
  canvas.width = width;
  canvas.height = height;
  const ctx = canvas.getContext('2d');
  if (!texture.flipY) {
    ctx.translate(0, height);
    ctx.scale(1, -1);
  }
  try {
    ctx.drawImage(texture.image, 0, 0, width, height);
    const data = canvas.toDataURL('image/png').split(',')[1];
    images.push({ name: texture.name || 'Map', data });
    index.set(texture, images.length - 1);
    return images.length - 1;
  } catch {
    throw new Error('A texture cannot be read. Import it into the local workspace before exporting.');
  }
}

function exportExistingMap(texture, intensity) {
  const { width, height, data } = texture.image;
  if (width !== height) throw new Error('Unity interchange currently requires square lightmaps.');
  if (data) {
    const rgba = new Uint8Array(width * height * 4);
    const range = 32;
    for (let i = 0; i < rgba.length; i += 4) {
      const get = j => texture.type === HalfFloatType ? DataUtils.fromHalfFloat(data[j]) :
        data instanceof Uint8Array ? data[j] / 255 : data[j];
      const multiplier = Math.max(1, Math.min(255, Math.ceil(Math.max(get(i), get(i + 1), get(i + 2)) * 255 / range)));
      rgba[i + 3] = multiplier;
      for (let j = 0; j < 3; j++) rgba[i + j] = Math.min(255, Math.round(255 * 255 * get(i + j) / (multiplier * range)));
    }
    return { size: width, range, intensity, rgbm: base64(rgba) };
  }
  const canvas = document.createElement('canvas');
  canvas.width = width;
  canvas.height = height;
  const ctx = canvas.getContext('2d', { willReadFrequently: true });
  if (texture.flipY) { ctx.translate(0, height); ctx.scale(1, -1); }
  ctx.drawImage(texture.image, 0, 0);
  const rgba = ctx.getImageData(0, 0, width, height).data;
  const table = Uint8Array.from({ length: 256 }, (_, i) =>
    Math.round(255 * (texture.colorSpace === SRGBColorSpace ? new Color(i / 255, 0, 0).convertSRGBToLinear().r : i / 255)));
  for (let i = 0; i < rgba.length; i += 4) {
    for (let j = 0; j < 3; j++) rgba[i + j] = table[rgba[i + j]];
    rgba[i + 3] = 255;
  }
  return { size: width, range: 1, intensity, rgbm: base64(rgba) };
}

// Portable subset: world-space triangle streams and linear material factors.
// Texture streams reference one shared image table instead of duplicating maps.
export async function exportUnityScene({ roots, lights = [], bake, name = 'Real Scene' }) {
  const records = recordsFor(roots, { includeUnbaked: true });
  if (!records.length) throw new Error('No static scene meshes to export.');
  const bakedRecords = recordsFor(roots);
  if (bake && signature(bakedRecords) !== bake.signature) throw new Error('Static geometry changed. Bake again before exporting.');
  const bakedIndex = new Map(bakedRecords.map((record, index) => [record.node, index]));
  const images = [], materials = [], meshes = [];
  const textureIds = new Map(), materialIds = new Map();
  const lightmaps = [], lightmapIds = new Map();
  if (bake) lightmaps.push({
    size: bake.resolution, range: bake.range, intensity: bake.intensity, rgbm: base64(await decode(bake.rgbm)),
  });
  function getMaterial(m) {
    if (materialIds.has(m)) return materialIds.get(m);
    const base = m.color ?? new Color(1, 1, 1);
    const emit = m.emissive?.clone().multiplyScalar(m.emissiveIntensity ?? 1) ?? new Color(0);
    const map = t => textureIndex(t, textureIds, images);
    const tiling = m.map ?? m.normalMap ?? m.roughnessMap;
    const id = materials.length;
    materials.push({
      name: m.name || 'PBR ' + id, base: base.toArray(), emission: emit.toArray(),
      metal: m.metalness ?? 0, rough: m.roughness ?? 1, opacity: m.opacity ?? 1,
      cut: m.alphaTest ?? 0, twoSided: m.side === DoubleSide,
      albedo: map(m.map), normal: map(m.normalMap), metallic: map(m.metalnessMap),
      roughness: map(m.roughnessMap), occlusion: map(m.aoMap), glow: map(m.emissiveMap),
      repeat: tiling?.repeat.toArray() ?? [1, 1], offset: tiling?.offset.toArray() ?? [0, 0],
    });
    materialIds.set(m, id);
    return id;
  }
  for (let i = 0; i < records.length; i++) {
    const record = records[i];
    const g = localGeometry(record).applyMatrix4(record.node.matrixWorld);
    const attrs = g.attributes;
    const groups = record.materials.length > 1 && g.groups.length ? g.groups :
      [{ start: 0, count: attrs.position.count, materialIndex: 0 }];
    let uv2 = encodedAttribute(attrs.uv1, 2);
    let lightmap = -1;
    if (bake && bakedIndex.has(record.node)) {
      lightmap = 0;
      const data = await decode(bake.uvs[bakedIndex.get(record.node)]);
      const packed = new Uint16Array(data.buffer, data.byteOffset, data.byteLength / 2);
      uv2 = base64(Float32Array.from(packed, v => v / 65535));
    } else if (uv2 && record.materials[0].lightMap) {
      const { lightMap, lightMapIntensity } = record.materials[0];
      const key = lightMap.uuid + '/' + lightMapIntensity;
      if (!lightmapIds.has(key)) {
        lightmapIds.set(key, lightmaps.length);
        lightmaps.push(exportExistingMap(lightMap, lightMapIntensity));
      }
      lightmap = lightmapIds.get(key);
    }
    meshes.push({
      name: record.node.name || 'Mesh ' + i, position: encodedAttribute(attrs.position, 3),
      normal: encodedAttribute(attrs.normal, 3), uv: encodedAttribute(attrs.uv, 2), uv2,
      groups: groups.map(group => ({
        start: group.start, count: group.count,
        material: getMaterial(record.materials[group.materialIndex] ?? record.materials[0]),
      })),
      lightmap,
    });
    g.dispose();
  }
  // Suppress realtime sources already represented in the diffuse atlas.
  const scene = { format: 'RealScene/1', name, meshes, images, materials, lightmaps,
    lights: bake?.direct ? [] : lightState(lights) };
  return new Blob([JSON.stringify(scene)], { type: 'application/json' });
}

function floatAttribute(value, size) {
  const bytes = from64(value);
  if (bytes.length % (size * 4)) throw new Error('Invalid Real Scene attribute.');
  const decoded = new Float32Array(bytes.buffer);
  if (!decoded.every(Number.isFinite)) throw new Error('Non-finite mesh attribute in Real Scene exchange.');
  return new Float32BufferAttribute(decoded, size);
}

function validate(source) {
  const check = (ok, problem) => { if (!ok) throw new Error('Invalid Real Scene ' + problem + '.'); };
  const vector = (a, length) => Array.isArray(a) && a.length === length && a.every(Number.isFinite);
  check(source?.format === 'RealScene/1' && Array.isArray(source.meshes) && source.meshes.length &&
    source.meshes.length <= 100000, 'mesh list');
  for (const field of ['images', 'materials', 'lights', 'lightmaps']) check(Array.isArray(source[field]), field);
  for (const light of source.lightmaps) {
    check(Number.isInteger(light.size) && light.size >= 1 && light.size <= 8192 &&
      typeof light.rgbm === 'string' && light.rgbm.length === 4 * Math.ceil(light.size * light.size * 4 / 3) &&
      Number.isFinite(light.range) && light.range > 0 && Number.isFinite(light.intensity), 'lightmap');
  }
  for (const item of source.images) {
    check(typeof item.data === 'string' && item.data.startsWith('iVBORw0KGgo') && item.data.length < 128 * 1024 ** 2,
      'PNG texture');
    const bytes = from64(item.data.slice(0, 32));
    const view = new DataView(bytes.buffer);
    check(bytes.length >= 24 && view.getUint32(16) <= 8192 && view.getUint32(20) <= 8192, 'texture dimensions');
  }
  for (const mat of source.materials) {
    check(vector(mat.base, 3) && vector(mat.emission, 3) && vector(mat.repeat, 2) && vector(mat.offset, 2) &&
      [mat.metal, mat.rough, mat.opacity, mat.cut].every(Number.isFinite), 'PBR material');
  }
  for (const light of source.lights) {
    check(vector(light.rgb, 3) && ['ambient', 'directional', 'point', 'spot', 'hemisphere'].includes(light.kind), 'light');
    if (light.kind === 'hemisphere') check(vector(light.ground, 3), 'hemisphere color');
    if (['point', 'directional', 'spot'].includes(light.kind)) check(vector(light.position, 3), 'light position');
    if (['directional', 'spot'].includes(light.kind)) check(vector(light.direction, 3), 'light direction');
  }
  for (const mesh of source.meshes) {
    const n = mesh.position?.length / 16;
    check(typeof mesh.position === 'string' && Number.isInteger(n) && n > 0 && n <= 15000000 && n % 3 === 0,
      'triangle positions');
    check(Number.isInteger(mesh.lightmap) && mesh.lightmap >= -1 && mesh.lightmap < source.lightmaps.length, 'atlas index');
    check(!mesh.normal || mesh.normal.length === mesh.position.length, 'normals');
    for (const key of ['uv', 'uv2']) check(!mesh[key] || mesh[key].length === 4 * Math.ceil(n * 8 / 3), key);
    check(mesh.lightmap < 0 || mesh.uv2, 'lightmap UVs');
    check(Array.isArray(mesh.groups) && mesh.groups.length, 'submeshes');
    for (const group of mesh.groups) {
      check(Number.isInteger(group.start) && group.start >= 0 && group.start % 3 === 0 &&
        Number.isInteger(group.count) && group.count > 0 && group.count % 3 === 0 && group.start + group.count <= n &&
        Number.isInteger(group.material) && source.materials[group.material], 'submesh range');
    }
  }
}

export async function importUnityScene(input) {
  const source = typeof input === 'string' ? JSON.parse(input) : input instanceof Blob ? JSON.parse(await input.text()) : input;
  validate(source);
  const root = new Group();
  root.name = source.name || 'Unity scene';
  const maps = await Promise.all(source.images.map(async image => {
    const t = await new TextureLoader().loadAsync('data:image/png;base64,' + image.data);
    t.wrapS = t.wrapT = RepeatWrapping;
    return t;
  }));
  const lightmaps = source.lightmaps.map(light => {
    const rgba = from64(light.rgbm);
    if (rgba.length !== light.size * light.size * 4) throw new Error('Lightmap length mismatch.');
    const raw = new Uint16Array(rgba.length);
    for (let i = 0; i < rgba.length; i += 4) {
      const multiplier = light.range * rgba[i + 3] / (255 * 255);
      for (let j = 0; j < 3; j++) raw[i + j] = DataUtils.toHalfFloat(rgba[i + j] * multiplier);
      raw[i + 3] = 0x3c00;
    }
    const map = new DataTexture(raw, light.size, light.size, RGBAFormat, HalfFloatType);
    map.channel = 1;
    map.colorSpace = LinearSRGBColorSpace;
    map.magFilter = map.minFilter = LinearFilter;
    map.needsUpdate = true;
    return map;
  });
  const materialCache = new Map();
  function material(index, lm) {
    const key = index + ':' + lm;
    if (materialCache.has(key)) return materialCache.get(key);
    const src = source.materials[index];
    const m = new MeshStandardMaterial({
      name: src.name, color: new Color().fromArray(src.base), metalness: src.metal,
      roughness: src.rough, opacity: src.opacity, transparent: src.opacity < 1,
      alphaTest: src.cut, emissive: new Color().fromArray(src.emission),
    });
    if (src.twoSided) m.side = DoubleSide;
    for (const [type, slot] of Object.entries({
      albedo: 'map', normal: 'normalMap', metallic: 'metalnessMap',
      roughness: 'roughnessMap', occlusion: 'aoMap', glow: 'emissiveMap',
    })) {
      if (!maps[src[type]]) continue;
      const map = maps[src[type]].clone();
      if (slot === 'map' || slot === 'emissiveMap') map.colorSpace = SRGBColorSpace;
      map.repeat.fromArray(src.repeat);
      map.offset.fromArray(src.offset);
      map.needsUpdate = true;
      m[slot] = map;
    }
    if (lm >= 0) {
      m.lightMap = lightmaps[lm];
      m.lightMapIntensity = source.lightmaps[lm].intensity;
    }
    materialCache.set(key, m);
    return m;
  }
  for (const src of source.meshes) {
    const g = new BufferGeometry();
    g.setAttribute('position', floatAttribute(src.position, 3));
    if (src.normal) g.setAttribute('normal', floatAttribute(src.normal, 3));
    else g.computeVertexNormals();
    if (src.uv) g.setAttribute('uv', floatAttribute(src.uv, 2));
    if (src.uv2) g.setAttribute('uv1', floatAttribute(src.uv2, 2));
    const materials = src.groups.map((group, i) => {
      g.addGroup(group.start, group.count, i);
      return material(group.material, src.lightmap);
    });
    const mesh = new Mesh(g, materials.length === 1 ? materials[0] : materials);
    mesh.name = src.name;
    mesh.receiveShadow = mesh.castShadow = true;
    if (src.lightmap >= 0 && g.attributes.uv1) {
      mesh.userData.lightmapAtlas = true;
      mesh.userData.lightmapPage = src.lightmap;
    }
    root.add(mesh);
  }
  root.userData.unityLights = source.lights ?? [];
  for (const light of root.userData.unityLights) {
    const color = new Color().fromArray(light.rgb);
    let obj;
    if (light.kind === 'directional') obj = new DirectionalLight(color, 1);
    if (light.kind === 'ambient') obj = new AmbientLight(color, 1);
    if (light.kind === 'hemisphere') obj = new HemisphereLight(color, new Color().fromArray(light.ground), 1);
    if (light.kind === 'point') obj = new PointLight(color, 1, light.distance, light.decay);
    if (light.kind === 'spot') {
      const angle = Math.acos(light.outer);
      obj = new SpotLight(color, 1, light.distance, angle, 1 - Math.acos(light.inner) / angle, light.decay);
    }
    if (!obj) continue;
    if (light.position?.length === 3) obj.position.fromArray(light.position);
    if (obj.target) {
      obj.target.position.copy(obj.position).sub(obj.target.position.clone().fromArray(light.direction));
      root.add(obj.target);
    }
    root.add(obj);
  }
  return root;
}
