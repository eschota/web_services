/** Bake the original Sura skinned meshes to an offline Blender point cache. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import { endianness } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import * as T from 'three';
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js';
import { createActor } from '../src/autorig.js';
import {
  createKick, kickHeld, kickMotionFrame, KICK_HOLD_START, KICK_HOLD_END, KICK_IMPACT_FRAME,
} from '../src/kick.js';

const project = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const output = path.join(project, '.work/orbit/actor');
const input = path.join(project, 'public/sura/sura.glb');
const fps = 30;
const frameCount = 450;
const materials = new Set([
  'Sura_Head', 'Sura_Body_Front', 'Sura_Body_Back', 'Sura_Eye_L', 'Sura_Eye_R',
  'Eyelashes', 'Hair', 'Hair_Scalp', 'Hair_Clip',
]);
const basis = new T.Matrix4().set(
  1, 0, 0, 0,
  0, 0, -1, .22,
  0, 1, 0, 0,
  0, 0, 0, 1,
);
const sha = data => createHash('sha256').update(data).digest('hex');
const filePath = rel => path.join(output, rel);
const bytesOf = array => Buffer.from(array.buffer, array.byteOffset, array.byteLength);

globalThis.self = globalThis;
globalThis.ProgressEvent ??= class {
  constructor(type, options) { this.type = type; Object.assign(this, options); }
};
// Only these two local motion libraries are read by createActor/createKick.
globalThis.fetch = async url => {
  assert.ok(['/scene/autorig/motions.glb', '/scene/motion/flying-kick.glb'].includes(url), String(url));
  return new Response(fs.readFileSync(path.join(project, 'public', url.slice('/scene/'.length))));
};

async function geometryOnly(glb, doc, jsonEnd) {
  const stripped = structuredClone(doc);
  stripped.materials = doc.materials.map(({ name }) => ({ name }));
  delete stripped.images;
  delete stripped.textures;
  delete stripped.extensions;
  const json = Buffer.from(JSON.stringify(stripped));
  const padded = Buffer.concat([json, Buffer.alloc(-json.length & 3, 32)]);
  const data = Buffer.concat([glb.subarray(0, 20), padded, glb.subarray(jsonEnd)]);
  data.writeUInt32LE(data.length, 8);
  data.writeUInt32LE(padded.length, 12);
  const parsed = await new GLTFLoader().parseAsync(
    data.buffer.slice(data.byteOffset, data.byteOffset + data.length), '',
  );
  return parsed.scene;
}

function boneSample(bones) {
  const frame = {};
  const rotation = new T.Quaternion(), position = new T.Vector3(), scale = new T.Vector3();
  for (const bone of bones) {
    const matrix = basis.clone().multiply(bone.matrixWorld);
    matrix.decompose(position, rotation, scale);
    assert.ok(matrix.elements.every(Number.isFinite), bone.name);
    frame[bone.name] = {
      p: position.toArray(), q: [rotation.w, rotation.x, rotation.y, rotation.z],
      matrix: matrix.transpose().toArray(),
    };
  }
  return frame;
}

function registerMesh(mesh, doc) {
  const material = mesh.material.name;
  const materialIndex = doc.materials.findIndex(item => item.name === material);
  assert.ok(materialIndex >= 0, material);
  const { position, uv } = mesh.geometry.attributes;
  const index = mesh.geometry.index;
  assert.ok(index && index.count % 3 === 0 && (!uv || uv.count === position.count), mesh.name);
  if (!uv) assert.ok(!doc.materials[materialIndex].pbrMetallicRoughness?.baseColorTexture, material);
  const entry = {
    name: mesh.name, material, materialIndex, materialProperties: doc.materials[materialIndex],
    vertexCount: position.count, triangleCount: index.count / 3,
    uv: material + '/uv.f32', indices: material + '/indices.u32',
    bind: material + '/bind.f32', frames: material + '/frames.bin',
  };
  fs.mkdirSync(filePath(material), { recursive: true });
  const uvs = new Float32Array(position.count * 2);
  const bind = new Float32Array(position.count * 3);
  const xyz = new T.Vector3();
  for (let i = 0; i < position.count; i++) {
    if (uv) {
      uvs[i * 2] = uv.getX(i);
      uvs[i * 2 + 1] = uv.getY(i);
    }
    xyz.fromBufferAttribute(position, i).applyMatrix4(mesh.matrixWorld).applyMatrix4(basis).toArray(bind, i * 3);
  }
  fs.writeFileSync(filePath(entry.uv), bytesOf(uvs));
  fs.writeFileSync(filePath(entry.bind), bytesOf(bind));
  fs.writeFileSync(filePath(entry.indices), bytesOf(Uint32Array.from(index.array)));

  let uniforms = null;
  if (material === 'Hair') {
    const shader = { vertexShader: '#include <skinning_vertex>', fragmentShader: '', uniforms: {} };
    mesh.material.onBeforeCompile(shader);
    uniforms = shader.uniforms;
    assert.ok(uniforms.rsSway && uniforms.rsWind, 'Expected viewer secondary motion on Sura hair');
  }
  return {
    mesh, entry, uniforms, positions: new Float32Array(bind.length),
    fd: fs.openSync(filePath(entry.frames) + '.part', 'w'),
  };
}

function bakeMesh(part, frame) {
  const { mesh, uniforms, positions } = part;
  const origin = mesh.geometry.attributes.position;
  const point = new T.Vector3();
  const world = basis.clone().multiply(mesh.matrixWorld);
  const fade = 1 - T.MathUtils.smootherstep(frame, KICK_HOLD_START - 10, KICK_HOLD_START)
    + T.MathUtils.smootherstep(frame, KICK_HOLD_END, KICK_HOLD_END + 6);
  let minimum = Infinity;
  for (let i = 0; i < origin.count; i++) {
    mesh.getVertexPosition(i, point);
    if (uniforms) {
      // Match the viewer's post-skinning guide displacement. Only the inertial
      // term fades at the entry and exit of the frozen camera orbit.
      const y = origin.getY(i), invHeight = uniforms.rsInvHeight.value;
      const weight = T.MathUtils.smoothstep((uniforms.rsYTop.value - y) * invHeight, .1, 1);
      const phase = (origin.getX(i) * 12.1 + origin.getZ(i) * 7.9 + y * 2.1) * invHeight;
      const wave = Math.sin(uniforms.rsTime.value * 2.7 + phase) * uniforms.rsWind.value;
      const amount = uniforms.rsUnit.value * uniforms.rsStrength.value * weight * weight;
      const sway = uniforms.rsSway.value;
      point.x += amount * (sway.x * fade + .7 * wave);
      point.y += amount * (sway.y * fade + .05 * wave);
      point.z += amount * (sway.z * fade + .35 * wave);
    }
    point.applyMatrix4(world).toArray(positions, i * 3);
    minimum = Math.min(minimum, point.z);
  }
  assert.ok(Number.isFinite(minimum), mesh.name);
  const bytes = bytesOf(positions);
  assert.equal(fs.writeSync(part.fd, bytes), bytes.byteLength);
  return minimum;
}

async function main() {
  assert.equal(endianness(), 'LE');
  fs.mkdirSync(output, { recursive: true });
  const glb = fs.readFileSync(input);
  const end = glb.readUInt32LE(12) + 20;
  const doc = JSON.parse(glb.subarray(20, end));
  const root = await geometryOnly(glb, doc, end);
  const actor = await createActor(root);
  const kick = await createKick(root, actor);
  root.updateMatrixWorld(true);
  const parts = [];
  root.traverse(mesh => {
    if (mesh.isSkinnedMesh && materials.has(mesh.material.name)) parts.push(registerMesh(mesh, doc));
  });
  assert.deepEqual(new Set(parts.map(item => item.entry.material)), materials);
  assert.equal(parts.length, materials.size);
  const bones = {
    bind: boneSample(actor.bones), frames: [],
    parents: Object.fromEntries(actor.bones.map(b => [b.name, b.parent?.isBone ? b.parent.name : null])),
  };
  const textures = doc.textures.map((texture, index) => {
    const image = doc.images[texture.source];
    const view = doc.bufferViews[image.bufferView];
    return {
      index, source: texture.source, name: image.name, mimeType: image.mimeType,
      byteOffset: end + 8 + (view.byteOffset || 0), byteLength: view.byteLength,
    };
  });
  const manifest = {
    fps, frameCount, storedFrames: 0, frameMap: [], bones: 'bones.json',
    meshes: parts.map(part => part.entry), textures,
  };
  const motionPath = path.join(project, 'src/kick.js');
  const sourceHash = sha(fs.readFileSync(motionPath));
  const report = { source: sha(glb), motion: sourceHash, selectedFrames: {} };
  const probes = new Set([1, 139, 150, 175, 176, 177, 250, 324, 325, 326, 353, 450]);
  let previousTime = 0;
  let heldPose, minimum;
  try {
    for (let f = 1; f <= frameCount; f++) {
      const held = kickHeld(f);
      if (!held || f === KICK_HOLD_START) {
        kick.evaluate(held ? KICK_IMPACT_FRAME : f);
        const time = held ? 5.7 : (kickMotionFrame(f) - 1) / fps;
        actor.updateDynamics(held ? 0 : time - previousTime, time);
        previousTime = time;
        root.updateMatrixWorld(true);
        minimum = Math.min(...parts.map(part => bakeMesh(part, f)));
        heldPose = boneSample(actor.bones);
        manifest.storedFrames++;
      }
      manifest.frameMap.push(manifest.storedFrames - 1);
      bones.frames.push(heldPose);
      if (probes.has(f)) {
        report.selectedFrames[f] = { hips: heldPose.Hips.p, ground: minimum, sample: manifest.storedFrames - 1 };
      }
    }
  } finally {
    for (const part of parts) fs.closeSync(part.fd);
    actor.dispose();
  }
  assert.equal(manifest.storedFrames, 303);
  assert.equal(new Set(manifest.frameMap.slice(176, 324)).size, 1);
  assert.equal(sha(fs.readFileSync(motionPath)), sourceHash, 'Motion module changed while exporting');
  for (const { entry } of parts) {
    const file = filePath(entry.frames);
    assert.equal(fs.statSync(file + '.part').size, entry.vertexCount * 12 * manifest.storedFrames);
    fs.renameSync(file + '.part', file);
  }
  for (const [filename, data] of Object.entries({'bones.json': bones, 'validation.json': report, 'manifest.json': manifest})) {
    fs.writeFileSync(filePath(filename) + '.part', JSON.stringify(data));
    fs.renameSync(filePath(filename) + '.part', filePath(filename));
  }
  console.log(JSON.stringify(report));
  console.log('Exported', manifest.meshes.length, 'parts with', manifest.storedFrames, 'unique samples.');
}

await main();
