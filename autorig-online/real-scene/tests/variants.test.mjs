import assert from 'node:assert/strict'
import { after, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { Group, Mesh, MeshStandardMaterial, Texture } from 'three'
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js'
import { createServer } from 'vite'

const root = fileURLToPath(new URL('../', import.meta.url))
const vite = await createServer({
  configFile: false, root, logLevel: 'error', appType: 'custom',
  server: { middlewareMode: true, watch: null, hmr: false },
  optimizeDeps: { noDiscovery: true, include: [] }
})
after(() => vite.close())
const { createVariants } = await vite.ssrLoadModule('/src/variants.js')

function part(name, extras = {}) {
  const node = new Mesh(undefined, new MeshStandardMaterial({ map: new Texture() }))
  node.name = name
  node.userData = extras
  return node
}

test('nested and flat extras preserve source maps and support multi-part items', () => {
  const root = new Group()
  const set = new Group()
  set.name = 'Plumage'
  set.userData.realScene = { slot: 'Wings', variant: 'Feathers', active: true }
  const a = part('Left'), b = part('Right')
  set.add(a, b)
  const alternate = part('Fins', { realSceneSlot: 'Wings', realSceneVariant: 'Fins', realSceneActive: false })
  const base = part('Body')
  root.add(set, alternate, base)
  const map = a.material.map
  const project = {}
  const controller = createVariants(root, project)
  assert.deepEqual(controller.hit(a), { slot: 'Wings', item: 'Feathers' })
  assert.deepEqual(controller.meshes('Wings', 'Feathers'), [a, b])
  assert.equal(controller.hit(base), null)
  assert.equal(alternate.visible, false)
  assert.equal(controller.cycle('Wings', 'Feathers', 1), 'Fins')
  assert.deepEqual([a.visible, b.visible, alternate.visible], [false, false, true])
  assert.equal(controller.cycle('Wings', 'Fins', -1), 'Feathers')
  controller.select('Wings', ['Fins', 'Feathers'])
  assert.deepEqual([a.visible, b.visible, alternate.visible], [true, true, true])
  const saved = JSON.parse(JSON.stringify(project))
  controller.select('Wings', [])
  assert.deepEqual([a.visible, b.visible, alternate.visible], [false, false, false])
  controller.sync(saved)
  assert.deepEqual([a.visible, b.visible, alternate.visible], [true, true, true])
  controller.reset('Wings')
  assert.deepEqual([a.visible, b.visible, alternate.visible], [true, true, false])
  assert.equal(a.material.map, map)
  controller.dispose()
  assert.equal(alternate.visible, true)
  assert.equal(a.material.map, map)
})

test('name suggestions require confirmation and manual assignment works on arbitrary anatomy', () => {
  const root = new Group()
  const hair = [part('Hair_A'), part('Hair_B')]
  const unknown = part('Lower sensor 7')
  const visible = part('Other')
  const hidden = part('Hidden')
  hidden.visible = false
  root.add(...hair, unknown, visible, hidden)
  const obj = {}
  const variants = createVariants(root, obj)
  assert.deepEqual(variants.slots, [])
  assert.deepEqual(variants.suggestions, ['Hair'])
  assert.equal(variants.hit(hair[1]), null)
  assert.deepEqual(root.children.map(n => n.visible), [true, true, true, true, false])
  assert.equal(obj.variants, undefined)
  variants.accept('Hair')
  assert.deepEqual(hair.map(n => n.visible), [true, false])
  variants.assign([unknown], 'Alien', 'Sensors')
  variants.assign([hidden], 'Alien', 'Antenna')
  assert.deepEqual(variants.slots.find(row => row.slot === 'Alien').active, ['Sensors', 'Antenna'])
  assert.equal(hidden.visible, true)
  variants.select('Alien', ['Sensors'])
  const replacement = root.clone()
  const restored = createVariants(replacement, JSON.parse(JSON.stringify(obj)))
  assert.deepEqual(restored.hit(replacement.children[2]), { slot: 'Alien', item: 'Sensors' })
  assert.equal(restored.hit(replacement.children[3]), null)
  variants.assign([hidden], '', '')
  assert.equal(variants.hit(hidden), null)
  variants.reset()
  assert.deepEqual(variants.slots, [])
  assert.deepEqual(root.children.map(n => n.visible), [true, true, true, true, false])
  assert.equal(obj.variants, undefined)
  variants.dispose()
  restored.dispose()
})

test('ignore native wardrobe, socket children and arbitrary Blender duplicate suffixes', () => {
  const root = new Group()
  root.add(part('Mesh.001'), part('Mesh.002'), part('Hair_A', {suraHair: 'bob'}))
  const attached = new Group()
  attached.userData.sceneAttachment = true
  attached.add(part('Hair_B', {realScene: {slot: 'Hair', variant: 'B', active: false}}))
  root.add(attached)
  const variants = createVariants(root, {})
  assert.deepEqual(variants.slots, [])
  assert.deepEqual(variants.suggestions, [])
  assert.equal(variants.hit(attached.children[0]), null)
  assert.equal(attached.children[0].visible, true)
  assert.equal(variants.cycle('unknown', 'invalid', 1), null)
  variants.dispose()
})

test('actual GLB extras restore a multi-select across an independent import', async () => {
  const document = {
    asset: { version: '2.0' },
    buffers: [{ byteLength: 36 }],
    bufferViews: [{ buffer: 0, byteLength: 36 }],
    accessors: [{ bufferView: 0, componentType: 5126, type: 'VEC3', count: 3, min: [0, 0, 0], max: [1, 1, 0] }],
    meshes: [{ primitives: [{ attributes: { POSITION: 0 } }] }],
    nodes: [
      { name: 'A', mesh: 0, extras: { realScene: { slot: 'Ears', variant: 'Small', active: false } } },
      { name: 'B', mesh: 0, extras: { realSceneSlot: 'Ears', realSceneVariant: 'Long', realSceneActive: true } },
      { name: 'C', mesh: 0, extras: { realSceneSlot: 'Ears', realSceneVariant: 'Tufts', realSceneActive: true } }
    ],
    scenes: [{ nodes: [0, 1, 2] }], scene: 0
  }
  const source = Buffer.from(JSON.stringify(document))
  const size = Math.ceil(source.length / 4) * 4
  const glb = Buffer.alloc(12 + 8 + size + 8 + 36)
  glb.write('glTF')
  glb.writeUInt32LE(2, 4)
  glb.writeUInt32LE(glb.length, 8)
  glb.writeUInt32LE(size, 12)
  glb.write('JSON', 16)
  glb.fill(32, 20, 20 + size)
  source.copy(glb, 20)
  glb.writeUInt32LE(36, 20 + size)
  glb.writeUInt32LE(0x004e4942, 24 + size)
  glb.set(new Uint8Array(new Float32Array([0, 0, 0, 1, 0, 0, 0, 1, 0]).buffer), 28 + size)
  const loader = new GLTFLoader()
  const obj = {}
  const { scene } = await loader.parseAsync(glb.buffer, '')
  const variants = createVariants(scene, obj)
  assert.deepEqual(variants.slots[0].active, ['Long', 'Tufts'])
  assert.equal(variants.cycle('Ears', 'Long', 1), 'Small')
  assert.deepEqual(variants.slots[0].active, ['Tufts', 'Small'])
  const other = await loader.parseAsync(glb.buffer, '')
  const restored = createVariants(other.scene, JSON.parse(JSON.stringify(obj)))
  assert.deepEqual(other.scene.children.map(node => node.visible), [true, false, true])
  assert.deepEqual(restored.hit(other.scene.children[2]), { slot: 'Ears', item: 'Tufts' })
  restored.dispose()
  variants.dispose()
})
