import { BufferAttribute, BufferGeometry, DoubleSide, Ray, Vector3 } from 'three';
import { MeshBVH } from 'three-mesh-bvh';
import { buildAtlas } from './atlas.js';

const TAU = 2 * Math.PI;
const SKY = new Vector3(0.12, 0.14, 0.18);
const X = new Vector3(1, 0, 0), Y = new Vector3(0, 1, 0);

function rasterize(draws, side) {
  const triangle = new Int32Array(side * side).fill(-1);
  const weights = new Float32Array(side * side * 2);
  let offset = 0;
  for (const draw of draws) {
    const uv = draw.uv;
    for (let t = 0; t < uv.length / 6; t++) {
      const i = t * 6;
      const ax = uv[i] * side / 65535 - .5, ay = uv[i + 1] * side / 65535 - .5;
      const bx = uv[i + 2] * side / 65535 - .5, by = uv[i + 3] * side / 65535 - .5;
      const cx = uv[i + 4] * side / 65535 - .5, cy = uv[i + 5] * side / 65535 - .5;
      const area = (bx - ax) * (cy - ay) - (by - ay) * (cx - ax);
      if (Math.abs(area) < 1e-9) continue;
      const minX = Math.max(0, Math.floor(Math.min(ax, bx, cx)));
      const minY = Math.max(0, Math.floor(Math.min(ay, by, cy)));
      const maxX = Math.min(side - 1, Math.ceil(Math.max(ax, bx, cx)));
      const maxY = Math.min(side - 1, Math.ceil(Math.max(ay, by, cy)));
      const tolerance = Math.min(.1, side / 32768 / Math.sqrt(Math.abs(area)));
      for (let y = minY; y <= maxY; y++) {
        for (let x = minX; x <= maxX; x++) {
          const u = ((x - ax) * (cy - ay) - (y - ay) * (cx - ax)) / area;
          const v = ((bx - ax) * (y - ay) - (by - ay) * (x - ax)) / area;
          if (u < -tolerance || v < -tolerance || u + v > 1 + tolerance) continue;
          const texel = y * side + x;
          triangle[texel] = t + offset;
          weights[texel * 2] = u;
          weights[texel * 2 + 1] = v;
        }
      }
    }
    offset += uv.length / 6;
  }
  return { triangle, weights };
}

function dilate(rgba, triangle, side, radius) {
  const covered = new Uint8Array(side * side);
  for (let i = 0; i < triangle.length; i++) covered[i] = Number(triangle[i] >= 0);
  for (let step = 0; step < radius; step++) {
    const before = covered.slice();
    for (let i = 0; i < before.length; i++) {
      if (before[i]) continue;
      const x = i % side;
      const neighbor = (x > 0 && before[i - 1]) ? i - 1 : (x + 1 < side && before[i + 1]) ? i + 1 :
        before[i - side] ? i - side : before[i + side] ? i + side : -1;
      if (neighbor < 0) continue;
      covered[i] = 1;
      rgba.copyWithin(4 * i, 4 * neighbor, 4 * neighbor + 4);
    }
  }
}

function joined(draws, key) {
  const length = draws.reduce((n, draw) => n + draw[key].length, 0);
  const array = new Float32Array(length);
  let offset = 0;
  for (const draw of draws) {
    array.set(draw[key], offset);
    offset += draw[key].length;
    delete draw[key];
  }
  return array;
}

function interpolate(target, values, i, u, v) {
  const w = 1 - u - v;
  target.set(
    values[i] * w + values[i + 3] * u + values[i + 6] * v,
    values[i + 1] * w + values[i + 4] * u + values[i + 7] * v,
    values[i + 2] * w + values[i + 5] * u + values[i + 8] * v,
  );
}

function writeRGBM(rgb, rgba, index, range) {
  const channel = Math.max(1, Math.min(255, Math.ceil(255 * Math.max(rgb.x, rgb.y, rgb.z) / range)));
  const scale = 255 * 255 / (channel * range);
  rgba[index] = Math.min(255, Math.round(Math.max(0, rgb.x) * scale));
  rgba[index + 1] = Math.min(255, Math.round(Math.max(0, rgb.y) * scale));
  rgba[index + 2] = Math.min(255, Math.round(Math.max(0, rgb.z) * scale));
  rgba[index + 3] = channel;
}

function prepareLights(input) {
  const ambient = new Vector3(), sky = new Vector3(), ground = new Vector3();
  const sources = [];
  for (const light of input) {
    const energy = new Vector3().fromArray(light.rgb);
    if (light.kind === 'ambient') ambient.add(energy);
    else if (light.kind === 'hemisphere') {
      sky.add(energy);
      ground.add(new Vector3().fromArray(light.ground));
    } else {
      sources.push({
        ...light, energy,
        position: new Vector3().fromArray(light.position),
        direction: new Vector3().fromArray(light.direction),
      });
    }
  }
  if (sky.lengthSq() + ambient.lengthSq() < .00001) {
    sky.copy(SKY);
    ground.copy(SKY).multiplyScalar(.35);
  }
  return { ambient, sky, ground, sources };
}

// Trace incident irradiance, the unit consumed by Three's Lambertian lightMap
// input. A cosine-weighted secondary ray samples diffuse reflected radiance.
function integrator(tree, reflected, emissive, options) {
  const { direct, bounces, samples, lights, aoDistance } = options;
  const { ambient, sky, ground, sources } = prepareLights(lights);
  const epsilon = Math.max(.00005, Math.min(.003, tree.geometry.boundingBox.getSize(new Vector3()).length() * .000008));
  const shadowRay = new Ray(), sampleRay = new Ray();
  const tangent = new Vector3(), bitangent = new Vector3(), hitNormal = new Vector3();
  const bounce = new Vector3(), environment = new Vector3(), tint = new Vector3();
  const worldOrigin = new Vector3();

  function directLight(origin, normal, result) {
    shadowRay.origin.copy(origin).addScaledVector(normal, epsilon);
    for (const light of sources) {
      let limit = Infinity, attenuation = 1;
      if (light.kind === 'directional') {
        shadowRay.direction.copy(light.direction);
      } else {
        shadowRay.direction.subVectors(light.position, origin);
        limit = shadowRay.direction.length();
        if (limit < epsilon || (light.distance > 0 && limit >= light.distance)) continue;
        shadowRay.direction.multiplyScalar(1 / limit);
        attenuation = 1 / Math.max(.01, limit ** light.decay);
        if (light.distance > 0) attenuation *= (1 - (limit / light.distance) ** 4) ** 2;
        if (light.kind === 'spot') {
          const alignment = shadowRay.direction.dot(light.direction);
          if (alignment < light.outer) continue;
          const t = Math.min(1, (alignment - light.outer) / Math.max(.00001, light.inner - light.outer));
          attenuation *= t * t * (3 - 2 * t);
        }
      }
      const dot = normal.dot(shadowRay.direction);
      if (dot <= 0 || attenuation * light.energy.lengthSq() < .000001) continue;
      if (tree.raycastFirst(shadowRay, DoubleSide, epsilon * .5, limit - epsilon)) continue;
      result.addScaledVector(light.energy, dot * attenuation);
    }
  }

  return function illuminate(origin, normal, pixel, result) {
    result.set(0, 0, 0);
    if (direct) directLight(origin, normal, result);
    tangent.crossVectors(Math.abs(normal.y) > .96 ? X : Y, normal).normalize();
    bitangent.crossVectors(normal, tangent);
    sampleRay.origin.copy(origin).addScaledVector(normal, epsilon);
    const turn = (Math.imul(pixel + 1, 0x9e3779b1) >>> 0) / 4294967296;
    const seed = turn * TAU;
    for (let s = 0; s < samples; s++) {
      const t = (s + .5) / samples;
      const radius = Math.sqrt(t);
      const angle = seed + s * 2.399963229728653;
      sampleRay.direction.copy(normal).multiplyScalar(Math.sqrt(1 - t))
        .addScaledVector(tangent, Math.cos(angle) * radius)
        .addScaledVector(bitangent, Math.sin(angle) * radius);
      const hit = tree.raycastFirst(sampleRay, DoubleSide, epsilon * .5, bounces ? Infinity : aoDistance);
      environment.copy(ground).lerp(sky, .5 + .5 * sampleRay.direction.y).add(ambient);
      if (!hit) {
        result.addScaledVector(environment, 1 / samples);
        continue;
      }
      if (!bounces) continue;
      const offset = hit.faceIndex * 3;
      hitNormal.copy(hit.face.normal);
      if (hitNormal.dot(sampleRay.direction) > 0) hitNormal.negate();
      worldOrigin.copy(hit.point);
      bounce.set(0, 0, 0);
      directLight(worldOrigin, hitNormal, bounce);
      bounce.addScaledVector(environment, .32);
      tint.fromArray(reflected, offset);
      bounce.multiply(tint).addScaledVector(tint.fromArray(emissive, offset), Math.PI);
      result.addScaledVector(bounce, 1 / samples);
    }
  };
}

export async function traceAtlas(options, progress = () => {}) {
  const { draws, resolution } = options;
  progress(.08, 'Unwrapping UV2');
  const layout = buildAtlas(draws, resolution);
  const { side, gutter } = layout;
  progress(.15, 'Rasterizing lightmap charts');
  const { weights, triangle } = rasterize(draws, side);
  const points = joined(draws, 'points');
  const normals = joined(draws, 'normals');
  const reflectance = joined(draws, 'albedo');
  const emission = joined(draws, 'emission');
  progress(.21, 'Building acceleration structure');
  const geometry = new BufferGeometry();
  geometry.setAttribute('position', new BufferAttribute(points, 3));
  geometry.computeBoundingBox();
  const tree = new MeshBVH(geometry, { indirect: true, maxLeafSize: 6 });
  const illuminate = integrator(tree, reflectance, emission, options);
  const point = new Vector3(), normal = new Vector3(), color = new Vector3();
  const rgba = new Uint8Array(side * side * 4);
  const range = 32;
  let covered = 0, last = performance.now();
  for (let i = 0; i < triangle.length; i++) {
    const t = triangle[i];
    if (t < 0) continue;
    covered++;
    const u = weights[2 * i], v = weights[2 * i + 1];
    interpolate(point, points, t * 9, u, v);
    interpolate(normal, normals, t * 9, u, v);
    if (!normal.lengthSq()) continue;
    illuminate(point, normal.normalize(), i, color);
    writeRGBM(color, rgba, i * 4, range);
    if ((covered & 511) === 0 && performance.now() - last > 80) {
      progress(.25 + .68 * i / triangle.length, 'Tracing diffuse light');
      await new Promise(resolve => setTimeout(resolve, 0));
      last = performance.now();
    }
  }
  if (!covered) throw new Error('No static surface was rasterized. Check degenerate triangles and UV2.');
  progress(.94, 'Dilating chart borders');
  dilate(rgba, triangle, side, gutter);
  geometry.dispose();
  return { ...layout, range, covered, rgba, uvs: draws.map(draw => draw.uv) };
}
