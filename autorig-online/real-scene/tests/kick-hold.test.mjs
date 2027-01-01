import test from 'node:test'
import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import { Group, Vector3 } from 'three'
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js'
import { createActor } from '../src/autorig.js'
import {
  createKick, kickPosition, kickClock, KICK_HOLD_START, KICK_HOLD_END
} from '../src/kick.js'

const publicRoot = new URL('../public/', import.meta.url)
const feet = ['LeftFoot', 'RightFoot', 'LeftToeBase', 'RightToeBase']
const landmarks = {
  hips: ['Hips'], face: ['Head', 'LeftEye', 'RightEye'],
  boots: feet, hands: ['LeftHand', 'RightHand'],
}

async function loadRig() {
  // Inspect the shipped skeleton, bind matrices, geometry and skin weights in
  // memory. A Node run has no image decoder, so skip material texture slots.
  const file = await readFile(new URL('sura/sura.glb', publicRoot))
  const end = 20 + file.readUInt32LE(12)
  const doc = JSON.parse(file.subarray(20, end))
  doc.materials = doc.materials.map(({ name }) => ({ name }))
  delete doc.images
  delete doc.textures
  delete doc.extensions
  const json = Buffer.from(JSON.stringify(doc))
  const padded = Buffer.concat([json, Buffer.alloc(-json.length & 3, 32)])
  const bytes = Buffer.concat([file.subarray(0, 20), padded, file.subarray(end)])
  bytes.writeUInt32LE(bytes.length, 8)
  bytes.writeUInt32LE(padded.length, 12)
  const gltf = await new GLTFLoader().parseAsync(
    bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.length), '')
  return gltf.scene
}

function dynamicsUniforms(root) {
  const list = []
  root.traverse(mesh => {
    if (!mesh.isMesh || !mesh.material?.customProgramCacheKey?.().includes('real-scene-secondary')) return
    const shader = { uniforms: {}, vertexShader: '#include <skinning_vertex>', fragmentShader: '' }
    mesh.material.onBeforeCompile(shader)
    list.push({ name: mesh.material.name, uniforms: shader.uniforms })
  })
  return list
}

test('the entire 360-degree orbit holds the apex with zero input and output velocity', () => {
  assert.equal(KICK_HOLD_START, 177)
  assert.equal(KICK_HOLD_END, 324)
  const reference = kickPosition(250)
  const clock = kickClock(250)
  for (let frame = 177; frame <= 324; frame += .25) {
    assert.deepEqual(kickPosition(frame), reference)
    assert.equal(kickClock(frame).tracks, 250)
    assert.equal(kickClock(frame).effects, clock.effects)
    assert.equal(kickClock(frame).frozen, true)
  }
  for (const [frame, expectedZ] of [[1, -4.6], [150, -.6248127636819395], [330, .519562623378043], [450, 1.8]]) {
    assert.ok(Math.abs(kickPosition(frame).z - expectedZ) < 1e-10)
    assert.equal(kickClock(frame).tracks, frame)
  }
  const epsilon = .0001
  for (const [a, b] of [[177 - epsilon, 177], [324, 324 + epsilon]]) {
    assert.ok(kickPosition(a).distanceTo(kickPosition(b)) / epsilon < .00001)
  }
  assert.equal(kickClock(118, 30, 2).local, 177)
  assert.equal(kickClock(118, 30, 2).frozen, true)
  assert.equal(kickClock(118, 30, 2).tracks, kickClock(191, 30, 2).tracks)
  assert.equal(kickClock(118, 30, 2).effects, kickClock(191, 30, 2).effects)
  assert.equal(kickClock(192, 30, 2).frozen, false)
})

test('Sura skin, face and accessory anchors remain in world space during sequential and shuffled seeks', async t => {
  t.mock.method(globalThis, 'fetch', async url => {
    const path = String(url).replace(/^\/scene\//, '')
    assert.ok(['autorig/motions.glb', 'motion/flying-kick.glb'].includes(path))
    return new Response(await readFile(new URL(path, publicRoot)))
  })
  const root = await loadRig()
  const pivot = new Group()
  pivot.position.set(0, -.878, 9.4)
  pivot.add(root)
  const actor = await createActor(root)
  t.after(() => actor.dispose())
  const action = await createKick(root, actor)
  assert.equal(actor.bones.length, 58)
  const layers = dynamicsUniforms(root)
  assert.ok(layers.some(s => s.name === 'Hair'))
  assert.ok(layers.some(s => s.name === 'OfficeBlouse'))
  const pose = frame => {
    action.evaluate(frame)
    const clock = kickClock(frame)
    actor.updateDynamics(clock.frozen ? 0 : 1 / 30, (clock.effects - 1) / 30)
    root.updateWorldMatrix(true, true)
    return new Map(actor.bones.map(node => [node.name, node.matrixWorld.clone()]))
  }
  const sequence = Array.from({length: 148}, (_, i) => 177 + i)
  // 41 and 148 are coprime. Every held frame occurs once in this shuffled set.
  const shuffled = sequence.map((_, i) => sequence[(41 * i + 59) % sequence.length])
  const reference = pose(250)
  const maxDrift = { allBones: 0, hips: 0, face: 0, boots: 0, hands: 0 }
  const heldSeconds = (kickClock(250).effects - 1) / 30
  let checks = 0
  const verify = frame => {
    const actual = pose(frame)
    for (const [name, matrix] of actual) {
      const a = new Vector3().setFromMatrixPosition(matrix)
      const b = new Vector3().setFromMatrixPosition(reference.get(name))
      const drift = a.distanceTo(b) * 1000
      maxDrift.allBones = Math.max(maxDrift.allBones, drift)
      for (const [region, names] of Object.entries(landmarks)) {
        if (names.includes(name)) maxDrift[region] = Math.max(maxDrift[region], drift)
      }
      assert.deepEqual(matrix.elements, reference.get(name).elements, name + ' changed at ' + frame)
    }
    for (const { uniforms } of layers) {
      assert.equal(uniforms.rsTime.value, heldSeconds)
      assert.equal(uniforms.rsStrength.value, 1)
      assert.equal(uniforms.rsSway.value.lengthSq(), 0)
    }
    checks++
  }
  for (const frame of sequence) verify(frame)
  for (const frame of shuffled) {
    pose(frame % 2 === 0 ? 135 : 338)
    verify(frame)
  }
  const takeoff = pose(150)
  const recovery = pose(330)
  assert.notDeepEqual(takeoff.get('Hips').elements, reference.get('Hips').elements)
  assert.notDeepEqual(recovery.get('LeftFoot').elements, reference.get('LeftFoot').elements)
  for (const names of Object.values(landmarks)) for (const name of names) assert.ok(reference.has(name))
  assert.equal(checks, 296)
  assert.equal(maxDrift.allBones, 0)
  t.diagnostic(JSON.stringify({ samples: checks, bones: actor.bones.length, maxWorldDriftMm: maxDrift, effects: layers.length }))
})
