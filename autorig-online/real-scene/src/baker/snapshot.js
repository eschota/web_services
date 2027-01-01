import { Color, Float32BufferAttribute, Matrix3, Matrix4, Vector3 } from 'three';
import { mergeGeometries } from 'three/addons/utils/BufferGeometryUtils.js';

export const active = new WeakMap();

export function recordsFor(roots, { includeUnbaked = false } = {}) {
  const found = [];
  const visited = new Set();
  for (const root of roots) {
    root.updateWorldMatrix(true, true);
    root.traverseVisible(node => {
      if (visited.has(node) || !node.isMesh || node.isSkinnedMesh || node.userData.bakerProxy) return;
      if (!includeUnbaked && node.userData.skipBake) return;
      const original = active.get(node) || node;
      const geometry = original.geometry;
      if (!geometry?.getAttribute('position') || (node.isInstancedMesh && node.count === 0)) return;
      if (geometry.morphAttributes.position?.length) return;
      const materials = [].concat(original.material);
      if (!materials.some(m => m?.visible && (includeUnbaked || ('lightMap' in m && !(m.transparent && m.opacity < .45))))) return;
      visited.add(node);
      const count = geometry.index?.count ?? geometry.attributes.position.count;
      if (count < 3 || count % 3 !== 0) return;
      found.push({ node, geometry, materials, count, instances: node.isInstancedMesh ? node.count : 1 });
    });
  }
  return found;
}

// Identifiers must survive GLTFLoader generating fresh UUIDs on each scene load.
export function signature(records) {
  let hash = 2166136261;
  const feed = n => { hash = Math.imul(hash ^ n, 16777619); };
  for (const { node, geometry, count, instances } of records) {
    feed(count);
    feed(instances);
    const pos = geometry.attributes.position;
    for (const c of node.name) feed(c.charCodeAt(0));
    for (const v of node.matrixWorld.elements) feed(Math.round(v * 1e5));
    for (let i = 0; i < pos.count; i++) {
      feed(Math.round(pos.getX(i) * 1e5));
      feed(Math.round(pos.getY(i) * 1e5));
      feed(Math.round(pos.getZ(i) * 1e5));
    }
    if (geometry.index) for (let i = 0; i < count; i++) feed(geometry.index.getX(i));
    if (node.isInstancedMesh) for (const value of node.instanceMatrix.array) feed(Math.round(value * 1e5));
  }
  return (hash >>> 0).toString(16);
}

export function localGeometry(record) {
  const { node, geometry, instances } = record;
  const flat = geometry.index ? geometry.toNonIndexed() : geometry.clone();
  if (!flat.attributes.normal) flat.computeVertexNormals();
  if (!node.isInstancedMesh) return flat;
  const transform = new Matrix4(), tint = new Color();
  const copies = [];
  for (let i = 0; i < instances; i++) {
    node.getMatrixAt(i, transform);
    const copy = flat.clone().applyMatrix4(transform);
    if (node.instanceColor) {
      node.getColorAt(i, tint);
      const colors = copy.attributes.color;
      if (colors) {
        for (let j = 0; j < colors.count; j++) {
          colors.setXYZ(j, tint.r * colors.getX(j), tint.g * colors.getY(j), tint.b * colors.getZ(j));
        }
      } else {
        const color = new Float32Array(copy.attributes.position.count * 3);
        for (let j = 0; j < color.length; j += 3) tint.toArray(color, j);
        copy.setAttribute('color', new Float32BufferAttribute(color, 3));
      }
    }
    copies.push(copy);
  }
  const merged = mergeGeometries(copies, false);
  if (!merged) throw new Error('Unable to expand static instances for this lightmap.');
  for (let i = 0; i < instances; i++) {
    for (const group of flat.groups) merged.addGroup(i * record.count + group.start, group.count, group.materialIndex);
  }
  flat.dispose();
  copies.forEach(copy => copy.dispose());
  return merged;
}

function averageMap(map, cache) {
  if (map && !cache.has(map)) {
    const average = new Color(1, 1, 1);
    if (typeof document !== 'undefined' && map.image?.width && !map.isDataTexture) {
      try {
        const canvas = document.createElement('canvas');
        canvas.width = canvas.height = 8;
        const ctx = canvas.getContext('2d', { willReadFrequently: true });
        ctx.drawImage(map.image, 0, 0, 8, 8);
        const pixels = ctx.getImageData(0, 0, 8, 8).data;
        average.setRGB(0, 0, 0);
        for (let i = 0; i < pixels.length; i += 4) {
          average.r += pixels[i] / (255 * 64);
          average.g += pixels[i + 1] / (255 * 64);
          average.b += pixels[i + 2] / (255 * 64);
        }
        if (map.colorSpace === 'srgb') average.convertSRGBToLinear();
      } catch { /* Cross-origin materials retain their authored base tint. */ }
    }
    cache.set(map, average);
  }
  return cache.get(map);
}

function baseColor(material, cache) {
  const color = material.color?.clone() ?? new Color(.65, .65, .65);
  if (material.map) color.multiply(averageMap(material.map, cache));
  const metal = (material.metalness ?? 0) * (material.metalnessMap ? averageMap(material.metalnessMap, cache).b : 1);
  return color.multiplyScalar(1 - Math.min(1, Math.max(0, metal)));
}

function cornerIndices(record, part) {
  const { geometry, count } = record;
  const start = part * geometry.attributes.position.count;
  if (geometry.index) {
    const result = new Uint32Array(count);
    for (let i = 0; i < count; i++) result[i] = start + geometry.index.getX(i);
    return result;
  }
  // Non-indexed FBX and OBJ corners have no identity. Weld only for adjacency,
  // leaving the source's normals, hard edges and UV0 seams untouched.
  const pos = geometry.attributes.position;
  const ids = new Uint32Array(count), lookup = new Map();
  for (let i = 0; i < count; i++) {
    const key = [pos.getX(i), pos.getY(i), pos.getZ(i)].map(x => Math.round(x * 1e5)).join(',');
    if (!lookup.has(key)) lookup.set(key, lookup.size + start);
    ids[i] = lookup.get(key);
  }
  return ids;
}

export function snapshot(record, rootIndex, mapAverages) {
  const { node, count, instances, materials } = record;
  const flat = localGeometry(record);
  const n = count * instances;
  const points = new Float32Array(3 * n);
  const normals = new Float32Array(3 * n);
  const albedo = new Float32Array(n);
  const emission = new Float32Array(n);
  const normalMatrix = new Matrix3().getNormalMatrix(node.matrixWorld);
  const ids = new Uint32Array(n);
  const p = new Vector3(), a = new Vector3(), b = new Vector3();
  const authored = node.userData.lightmapAtlas && flat.attributes.uv1 && !node.isInstancedMesh;
  const sourceUV = authored ? new Float32Array(n * 2) : null;
  const uv1 = flat.attributes.uv1;
  let surfaceArea = 0;
  for (let i = 0; i < n; i++) {
    p.fromBufferAttribute(flat.attributes.position, i).applyMatrix4(node.matrixWorld).toArray(points, i * 3);
    if (i % 3 === 2) {
      a.fromArray(points, (i - 2) * 3).sub(p);
      b.fromArray(points, (i - 1) * 3).sub(p);
      surfaceArea += a.cross(b).length() * .5;
    }
    p.fromBufferAttribute(flat.attributes.normal, i).applyNormalMatrix(normalMatrix).toArray(normals, i * 3);
    if (sourceUV) {
      sourceUV[2 * i] = uv1.getX(i);
      sourceUV[2 * i + 1] = uv1.getY(i);
    }
  }
  if (!Number.isFinite(surfaceArea) || surfaceArea <= 0) throw new Error('Degenerate or unscaled static surface: ' + node.name);
  if (!sourceUV) {
    for (let i = 0; i < instances; i++) ids.set(cornerIndices(record, i), i * count);
  }
  const groups = materials.length > 1 && flat.groups.length ? flat.groups : [{ start: 0, count: n, materialIndex: 0 }];
  for (const group of groups) {
    const mat = materials[group.materialIndex] ?? materials[0];
    const diffuse = baseColor(mat, mapAverages);
    const light = mat.emissive?.clone().multiplyScalar(mat.emissiveIntensity ?? 1) ?? new Color(0);
    for (let i = group.start; i < Math.min(n, group.start + group.count); i += 3) {
      diffuse.toArray(albedo, i);
      light.toArray(emission, i);
    }
  }
  flat.dispose();
  return { points, normals, ids, albedo, emission, sourceUV, surfaceArea, page: rootIndex + '/' + (node.userData.lightmapPage ?? 0) };
}

export function lightState(lights) {
  const states = [];
  for (const light of lights) {
    if (!light?.visible || !light.intensity || light.userData.noBake) continue;
    const rgb = light.color.clone().multiplyScalar(light.intensity).toArray();
    if (light.isAmbientLight) { states.push({ kind: 'ambient', rgb }); continue; }
    if (light.isHemisphereLight) {
      const ground = light.groundColor.clone().multiplyScalar(light.intensity).toArray();
      states.push({ kind: 'hemisphere', rgb, ground });
      continue;
    }
    if (!(light.isDirectionalLight || light.isPointLight || light.isSpotLight)) continue;
    const position = light.getWorldPosition(new Vector3());
    const aim = light.target?.getWorldPosition(new Vector3()) ?? new Vector3();
    const direction = position.clone().sub(aim).normalize().toArray();
    const kind = light.isDirectionalLight ? 'directional' : light.isSpotLight ? 'spot' : 'point';
    states.push({
      kind, rgb, position: position.toArray(), direction,
      decay: light.decay ?? 2, distance: light.distance ?? 0,
      outer: Math.cos(light.angle ?? 0), inner: Math.cos((light.angle ?? 0) * (1 - (light.penumbra ?? 0))),
    });
  }
  return states;
}
