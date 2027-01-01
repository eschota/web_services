import {
  Box3, BoxGeometry, CylinderGeometry, Group, MathUtils, Matrix4, Mesh,
  MeshStandardMaterial, Quaternion, SphereGeometry, TorusGeometry, Vector3
} from 'three'
import {
  createElement, Box, Check, ChevronDown, ChevronUp, Copy, Eye, EyeOff, FolderOpen,
  Layers, Link2, Lock, Pencil, Plus, RotateCcw, Trash2, Unlock, Upload, X
} from 'lucide'
import { loadModel, uploadFiles } from './assets.js'
import { boneKey } from './autorig/retarget.js'
import { esc } from './ui.js'
import './sockets.css'

const anatomy = [
  ['Right hand', 'righthand', 'handr', 'rhand', 'rightpaw', 'rightfrontpaw', 'pawfrontr'],
  ['Left hand', 'lefthand', 'handl', 'lhand', 'leftpaw', 'leftfrontpaw', 'pawfrontl'],
  ['Head', 'head', 'head1', 'skull', 'cranium'],
  ['Neck', 'neck', 'neck1', 'neck2'],
  ['Chest', 'spine2', 'spine1', 'chest', 'upperchest', 'thorax'],
  ['Back', 'spine', 'back', 'ribcage', 'body'],
  ['Hips', 'hips', 'pelvis', 'cog'],
  ['Left shoulder', 'leftshoulder', 'leftarm'],
  ['Right shoulder', 'rightshoulder', 'rightarm'],
  ['Left foot', 'leftfoot', 'lefthindpaw', 'leftankle', 'lefthoof'],
  ['Right foot', 'rightfoot', 'righthindpaw', 'rightankle', 'righthoof'],
  ['Jaw', 'jaw', 'lowerjaw', 'mouth', 'muzzle', 'snout'],
  ['Tail', 'tail', 'tail1', 'tailbase'],
  ['Left wing', 'leftwing', 'leftwing1', 'wingl'],
  ['Right wing', 'rightwing', 'rightwing1', 'wingr'],
]
const presets = new Map([
  ['candle', 'Candle'], ['book', 'Prayer book'], ['halo', 'Halo'], ['staff', 'Staff'], ['cross', 'Cross pendant']
])
const glyphs = { Box, Check, ChevronDown, ChevronUp, Copy, Eye, EyeOff, FolderOpen, Layers,
  Link2, Lock, Pencil, Plus, RotateCcw, Trash2, Unlock, Upload, X }
const unit = new Vector3(1, 1, 1)
const identity = () => ({ position: [0, 0, 0], rotation: [0, 0, 0], scale: [1, 1, 1] })
const id = () => MathUtils.generateUUID()
const choice = (value, label, current) =>
  `<option value="${esc(value)}" ${value === current ? 'selected' : ''}>${esc(label)}</option>`
const glyph = name => `<i data-rs-glyph="${name}"></i>`
const button = (action, image, label, text = '', attrs = '') =>
  `<button type="button" data-socket-action="${action}" title="${esc(label)}" aria-label="${esc(label)}" ${attrs}>${glyph(image)}${esc(text)}</button>`

function rigTargets(root, sura) {
  const rootTarget = { id: 'root', kind: 'Root', name: 'Character root', node: root }
  const bones = [], locators = []
  function visit(parent, address) {
    parent.children.forEach((node, index) => {
      if (node.userData.sceneAttachment || node.userData.editorOnly) return
      const path = address ? address + '.' + index : String(index)
      if (node.isBone || (!node.isMesh && !node.isLight && !node.isCamera && !node.isLine &&
          !node.isPoints && !node.isSprite && (node.name || node.type === 'Object3D'))) {
        const list = node.isBone ? bones : locators
        const kind = node.isBone ? 'Bones' : 'Locators'
        list.push({ id: 'node:' + path, kind, node, name: node.name || 'Empty ' + path, key: boneKey(node.name) })
      }
      visit(node, path)
    })
  }
  visit(root, '')
  const byKey = new Map()
  for (const target of [...bones, ...locators]) {
    if (target.key && !byKey.has(target.key)) byKey.set(target.key, target)
  }
  const slots = []
  if (sura) {
    for (const [id, name, key] of [
      ['hairStyle', 'Hair', 'head'], ['top', 'Top', 'spine2'],
      ['bottom', 'Bottom', 'hips'], ['accessory', 'Hair accessories', 'head']
    ]) {
      const target = byKey.get(key) || rootTarget
      slots.push({ id, name, node: target.node, target: target.id, kind: 'Sura' })
    }
  }
  for (const [name, ...keys] of anatomy) {
    const target = keys.map(key => byKey.get(key)).find(Boolean)
    if (target) slots.push({ id: 'slot:' + keys[0], name, node: target.node, target: target.id, kind: 'Anatomy' })
  }
  const counts = new Map()
  for (const target of [...bones, ...locators]) counts.set(target.name, (counts.get(target.name) || 0) + 1)
  for (const target of [...bones, ...locators]) {
    if (counts.get(target.name) > 1) target.name += ' · ' + target.id.slice(5)
  }
  return [rootTarget, ...slots, ...bones, ...locators]
}

function builtIn(name) {
  const prop = new Group()
  prop.name = presets.get(name)
  const gold = new MeshStandardMaterial({color: 0xeabd61, metalness: .83, roughness: .24})
  function part(geometry, material, x = 0, y = 0, z = 0) {
    const mesh = new Mesh(geometry, material)
    mesh.position.set(x, y, z)
    mesh.castShadow = mesh.receiveShadow = true
    prop.add(mesh)
    return mesh
  }
  function plate(w, h, d, material, x, y, z) {
    return part(new BoxGeometry(w, h, d), material, x, y, z)
  }
  if (name === 'book') {
    const cover = new MeshStandardMaterial({color: 0x451c20, roughness: .63})
    const pages = new MeshStandardMaterial({color: 0xf3e7c7, roughness: .88})
    plate(.132, .185, .025, pages, .002, 0, 0)
    for (const z of [-.014, .014]) plate(.143, .195, .004, cover, 0, 0, z)
    plate(.009, .195, .030, cover, -.067, 0, 0)
    plate(.009, .082, .001, gold, 0, 0, .0167)
    plate(.046, .008, .001, gold, 0, .015, .0167)
    for (const y of [-.084, .084]) plate(.121, .0015, .002, gold, 0, y, .016)
  } else if (name === 'halo') {
    part(new TorusGeometry(.155, .005, 12, 64), gold).rotation.x = Math.PI / 2
  } else if (name === 'staff') {
    const wood = new MeshStandardMaterial({color: 0x633622, roughness: .52})
    part(new CylinderGeometry(.011, .014, 1.49, 18), wood, 0, -.26)
    part(new TorusGeometry(.05, .009, 10, 36), gold, 0, .52)
    for (const y of [-.995, .47]) part(new CylinderGeometry(.015, .015, .042, 18), gold, 0, y)
  } else if (name === 'cross') {
    plate(.01, .085, .006, gold, 0, -.042, 0)
    plate(.055, .009, .006, gold, 0, -.023, 0)
    part(new TorusGeometry(.006, .002, 8, 18), gold, 0, .003)
  } else if (name === 'candle') {
    const wax = new MeshStandardMaterial({color: 0xffefd1, roughness: .68})
    const light = new MeshStandardMaterial({color: 0xffcf75, emissive: 0xff8c25, emissiveIntensity: 3})
    part(new CylinderGeometry(.014, .015, .145, 24), wax, 0, .054)
    part(new CylinderGeometry(.029, .024, .012, 32), gold, 0, -.017)
    part(new SphereGeometry(.007, 12, 9), light, 0, .142).scale.y = 2.1
  } else throw new Error('Unknown attachment preset.')
  return prop
}

function release(root) {
  root.removeFromParent()
  const resources = new Set()
  root.traverse(node => {
    if (node.geometry) resources.add(node.geometry)
    if (node.skeleton) resources.add(node.skeleton)
    for (const material of [node.material].flat()) {
      if (!material) continue
      resources.add(material)
      for (const value of Object.values(material)) if (value?.isTexture) resources.add(value)
    }
  })
  for (const resource of resources) resource.dispose()
}

function setTransform(node, data) {
  node.position.fromArray(data.position)
  node.rotation.set(...data.rotation.map(MathUtils.degToRad), 'XYZ')
  node.scale.fromArray(data.scale)
  node.visible = data.visible !== false
}

function attachmentKey(data) {
  return data.builtin ? 'builtin:' + data.builtin : 'asset:' + data.asset?.url
}

async function makeAttachment(data) {
  const payload = data.builtin ? builtIn(data.builtin) : await loadModel(data.asset.url, data.asset.name)
  const root = new Group()
  root.name = data.name
  root.add(payload)
  if (data.asset) {
    const bounds = new Box3().setFromObject(payload)
    if (!bounds.isEmpty()) {
      const size = bounds.getSize(new Vector3())
      const longest = Math.max(size.x, size.y, size.z)
      if (Number.isFinite(longest) && longest > 0) {
        root.userData.fitScale = .20 / longest
        root.userData.fitCenter = bounds.getCenter(new Vector3()).multiplyScalar(-1)
      }
    }
  }
  return root
}

// Parenting an FBX prop directly to a bone inherits the skeleton's unit
// conversion and possibly non-uniform scale. Cancel those in the socket's
// local matrix so that its world axes are orthonormal, in metres.
function alignAnchor(anchor, position, rotation, scale, rigid) {
  const parent = anchor.parent
  parent.updateWorldMatrix(true, false)
  const world = parent.matrixWorld
  if (!world.determinant()) {
    anchor.visible = false
    return
  }
  anchor.visible = true
  world.decompose(position, rotation, scale)
  rigid.compose(position, rotation.normalize(), unit)
  anchor.matrix.copy(world).invert().multiply(rigid)
  anchor.updateMatrixWorld(true)
}

function vectorFields(property, label, values, step) {
  const inputs = values.map((value, index) =>
    `<label class="axis axis-${index}"><span>${'XYZ'[index]}</span><input type="number"
      aria-label="Attachment ${label} ${'XYZ'[index]}" step="${step}" data-offset="${property}"
      data-axis="${index}" value="${Number(Number(value).toFixed(5))}"></label>`
  ).join('')
  return `<div class="rs-socket-caption">${label}</div><div class="vec">${inputs}</div>`
}

export async function createSockets(group, obj) {
  const targets = rigTargets(group, group.userData.suraProfile === true || (obj.kind === 'character' && !obj.asset))
  const byId = new Map(targets.map(descriptor => [descriptor.id, descriptor]))
  const anchors = new Map()
  const live = new Map()
  const position = new Vector3(), rotation = new Quaternion(), scale = new Vector3(), rigid = new Matrix4()
  let owner = obj, element, callbacks = {}, events
  let disposed = false, generation = 0, busy = false, uniform = true
  let selected = (obj.sockets || []).find(socket => socket.attachments?.length)?.id
    || targets.find(target => target.kind === 'Sura' || target.kind === 'Anatomy')?.id || 'root'
  let selectedLayer = '', mode = '', library = [], message = ''

  const sockets = () => owner.sockets || []
  const currentSocket = () => sockets().find(socket => socket.id === selected)
  const currentLayers = () => currentSocket()?.attachments || []
  const currentLayer = () => currentLayers().find(layer => layer.id === selectedLayer)
  const descriptors = () => [
    ...sockets().filter(socket => socket.custom).map(socket => ({
      id: socket.id, name: socket.name, target: socket.target, kind: 'Custom', node: byId.get(socket.target)?.node
    })),
    ...targets
  ]

  function update() {
    if (disposed) return
    for (const anchor of anchors.values()) alignAnchor(anchor, position, rotation, scale, rigid)
  }

  function report(error) {
    message = error?.message || String(error)
    callbacks.onError?.(error instanceof Error ? error : new Error(message))
    draw()
  }

  function installLayer(node, layer, socket, order) {
    const parent = byId.get(socket.target || socket.id)?.node
    if (!parent) throw new Error('Missing socket target: ' + socket.name)
    let anchor = anchors.get(socket.id)
    if (!anchor) {
      anchor = new Group()
      anchor.name = 'Socket · ' + socket.name
      anchor.userData.sceneAttachment = true
      anchor.userData.socketId = socket.id
      anchor.matrixAutoUpdate = false
      anchors.set(socket.id, anchor)
    }
    if (anchor.parent !== parent) parent.add(anchor)
    if (node.parent !== anchor) anchor.add(node)
    node.name = layer.name
    node.traverse(part => {
      part.userData.sceneAttachment = layer.id
      part.userData.socketId = socket.id
      if (part.isMesh) part.renderOrder = order
    })
    const payload = node.children[0]
    if (layer.centered && node.userData.fitCenter) payload.position.copy(node.userData.fitCenter)
    else if (layer.asset) payload.position.set(0, 0, 0)
    setTransform(node, layer)
    live.set(layer.id, { node, key: attachmentKey(layer) })
  }

  async function sync(nextObj = owner) {
    if (disposed) return
    if (owner !== nextObj) {
      mode = ''
      message = ''
    }
    owner = nextObj
    const token = ++generation
    const keep = new Set(), occupied = new Set(), jobs = []
    for (const socket of sockets()) {
      for (const [index, data] of socket.attachments.entries()) {
        keep.add(data.id)
        occupied.add(socket.id)
        const current = live.get(data.id)
        if (current && current.key === attachmentKey(data)) {
          installLayer(current.node, data, socket, index)
          continue
        }
        if (current) {
          release(current.node)
          live.delete(data.id)
        }
        jobs.push({ socket, data, index })
      }
    }
    for (const [key, item] of live) {
      if (!keep.has(key)) {
        release(item.node)
        live.delete(key)
      }
    }
    for (const [key, anchor] of anchors) {
      if (!occupied.has(key)) {
        anchor.removeFromParent()
        anchors.delete(key)
      }
    }
    for (const { socket, data, index } of jobs) {
      const node = await makeAttachment(data)
      if (disposed || token !== generation) {
        release(node)
        return
      }
      installLayer(node, data, socket, index)
    }
    for (const socket of sockets()) {
      const anchor = anchors.get(socket.id)
      if (!anchor) continue
      anchor.name = 'Socket · ' + socket.name
      const order = new Map(socket.attachments.map((layer, i) => [layer.id, i]))
      anchor.children.sort((a, b) => order.get(a.userData.sceneAttachment) - order.get(b.userData.sceneAttachment))
    }
    if (!descriptors().some(item => item.id === selected)) selected = 'root'
    if (!currentLayer()) selectedLayer = currentLayers()[0]?.id || ''
    update()
    draw()
  }

  async function change(mutator) {
    if (disposed) return
    callbacks.beforeChange?.()
    mutator()
    message = ''
    mode = ''
    await sync()
    if (!disposed) callbacks.onChange?.()
  }

  async function attach(socketId, sources) {
    if (disposed) return
    const descriptor = descriptors().find(item => item.id === socketId)
    if (!descriptor?.node) throw new Error('Choose a joint or locator to attach a model.')
    const records = Array.isArray(sources) ? sources : [sources]
    const ready = []
    const token = generation
    try {
      for (const source of records) {
        const preset = typeof source === 'string'
        const data = {
          id: id(), name: preset ? presets.get(source) : source.name.replace(/\.(?:realscene\.)?[^.]+$/i, ''),
          ...(preset ? { builtin: source } : { asset: source }), visible: true, ...identity()
        }
        const node = await makeAttachment(data)
        ready.push({ node, data })
        if (disposed || token !== generation) return
        if (source === 'halo') data.position[1] = .23
        if (source === 'cross') data.position[2] = .095
        const layerIndex = (sockets().find(s => s.id === socketId)?.attachments.length || 0) + ready.length - 1
        data.position[2] += layerIndex * .025
        if (node.userData.fitScale) {
          data.scale = Array(3).fill(node.userData.fitScale)
          data.centered = true
        }
      }
      if (!ready.length) return
      await change(() => {
        selected = socketId
        let socket = currentSocket()
        if (!socket) {
          socket = { id: socketId, target: descriptor.target || descriptor.id, name: descriptor.name, attachments: [] }
          owner.sockets ??= []
          owner.sockets.push(socket)
        }
        for (const { node, data } of ready) {
          installLayer(node, data, socket, socket.attachments.length)
          socket.attachments.push(data)
          selectedLayer = data.id
        }
      })
      return ready.map(entry => entry.data)
    } finally {
      for (const item of ready) if (!live.has(item.data.id)) release(item.node)
    }
  }

  async function create(name, target) {
    const node = byId.get(target)
    const title = String(name || '').trim().slice(0, 80)
    if (!node || !title) throw new Error('Provide a name and a target for the socket.')
    const socket = { id: 'custom:' + id(), name: title, custom: true, target: node.target || node.id, attachments: [] }
    await change(() => {
      owner.sockets ??= []
      owner.sockets.push(socket)
      selected = socket.id
      selectedLayer = ''
    })
    return socket
  }

  function selectAttachment(target) {
    for (let node = target; node && node !== group; node = node.parent) {
      if (live.has(node.userData.sceneAttachment)) {
        selected = node.userData.socketId
        selectedLayer = node.userData.sceneAttachment
        mode = ''
        draw()
        return true
      }
    }
    return false
  }

  function selectSocket(id) {
    if (disposed || !descriptors().some(item => item.id === id)) return false
    selected = id
    selectedLayer = currentLayers()[0]?.id || ''
    mode = ''
    message = ''
    draw()
    return true
  }

  function targetOptions(list, value) {
    const counts = new Map(sockets().map(socket => [socket.id, socket.attachments.length]))
    const groups = new Map()
    for (const item of list) {
      const options = groups.get(item.kind) || []
      const count = counts.get(item.id)
      options.push(choice(item.id, item.name + (count ? ' · ' + count : ''), value))
      groups.set(item.kind, options)
    }
    return Array.from(groups, ([name, options]) => `<optgroup label="${name}">${options.join('')}</optgroup>`).join('')
  }

  function draw() {
    if (disposed || !element) return
    const active = currentSocket()
    const layers = currentLayers()
    const selectedItem = currentLayer()
    const total = sockets().reduce((count, slot) => count + slot.attachments.length, 0)
    const custom = mode === 'add' || (mode === 'rename' && active?.custom)
    const target = active?.target || byId.get(selected)?.target || selected
    const items = layers.map((item, i) => `
      <div class="rs-layer${item.id === selectedLayer ? ' current' : ''}" data-item="${esc(item.id)}">
        <button data-socket-action="select" class="rs-layer-name" type="button" title="${esc(item.name)}">
          ${glyph('Box')}<span class="ellipsis">${esc(item.name)}</span>
        </button>
        ${button('visibility', item.visible === false ? 'EyeOff' : 'Eye', item.visible === false ? 'Show attached model' : 'Hide attached model')}
        ${button('up', 'ChevronUp', 'Move up in stack', '', i === 0 ? 'disabled' : '')}
        ${button('down', 'ChevronDown', 'Move down in stack', '', i === layers.length-1 ? 'disabled' : '')}
      </div>`).join('')
    const editor = selectedItem ? `
      <div class="rs-socket-bar rs-layer-tools">
        <input aria-label="Attached model name" data-layer-name maxlength="100" value="${esc(selectedItem.name)}">
        ${button('reset', 'RotateCcw', 'Reset attachment transform')}
        ${button('duplicate', 'Copy', 'Duplicate attachment')}
        ${button('remove', 'Trash2', 'Remove attachment')}
      </div>
      ${vectorFields('position', 'Offset · m', selectedItem.position, .01)}
      ${vectorFields('rotation', 'Rotation · °', selectedItem.rotation, 1)}
      <div class="rs-socket-bar rs-scale-bar">${button('uniform', uniform ? 'Lock' : 'Unlock', uniform ? 'Unlock axes' : 'Lock scale axes')}</div>
      ${vectorFields('scale', 'Scale', selectedItem.scale, .01)}
      ${selectedItem.asset ? `<div class="rs-socket-bar rs-size-bar">${button('fit', 'Box', 'Center and fit to 20 cm', 'Fit 20 cm')}${button('native', 'RotateCcw', 'Use original pivot and units', 'Original size')}</div>` : ''}
    ` : ''
    let expanded = ''
    if (custom) expanded = `
      <form class="rs-socket-form">
        <input aria-label="Socket name" maxlength="80" required placeholder="Socket name" value="${esc(mode === 'rename' ? active.name : '')}">
        <div class="rs-socket-bar">
          <select aria-label="Socket target">${targetOptions(targets.filter(t => !t.target), target)}</select>
          <button type="submit" aria-label="Save socket" title="Save socket">${glyph('Check')}</button>${button('cancel', 'X', 'Cancel')}
        </div>
      </form>`
    if (mode === 'preset') expanded = `<div class="rs-socket-presets">${Array.from(presets, ([key, label]) =>
      button('preset:' + key, 'Box', 'Attach ' + label, label)).join('')}</div>`
    if (mode === 'library') expanded = library.length
      ? `<div class="rs-socket-library">${library.map((file, i) => button('library:' + i, 'Box', 'Attach ' + file.name, file.name)).join('')}</div>`
      : '<div class="rs-socket-message">Import a model to add it to the library.</div>'
    element.innerHTML = `<section class="section rs-sockets">
      <div class="section-head">${glyph('Link2')} Sockets ${total ? `<small>${total}</small>` : ''}
      <span class="spacer"></span>
      ${active?.custom ? button('rename', 'Pencil', 'Edit custom socket') + button('deleteSocket', 'Trash2', 'Delete empty socket', '', layers.length ? 'disabled' : '') : ''}
      ${button('add', 'Plus', 'Create custom socket')}</div>
      <div class="rs-socket-bar"><select aria-label="Attachment socket" data-socket-select>${targetOptions(descriptors(), selected)}</select></div>
      ${callbacks.nativeContent?.(selected) || ''}
      <div class="rs-socket-bar rs-attach-tools">
        ${button('upload', 'Upload', 'Import model files', busy ? 'Loading…' : 'Attach model', busy ? 'disabled' : '')}
        ${button('library', 'FolderOpen', 'Attach from library')}
        ${button('preset', 'Layers', 'Built-in props')}
        <input type="file" hidden multiple data-socket-files accept=".glb,.gltf,.fbx,.vrm,.obj,.stl,.dae,.ply,.3ds,.usdz,.json,.bin,.mtl,.png,.jpg,.jpeg,.webp,.tga,.bmp,.ktx2,.dds,.hdr,.exr">
      </div>
      ${expanded}${message ? `<div class="rs-socket-message" role="alert">${esc(message)}</div>` : ''}
      ${items ? `<div class="rs-layer-stack">${items}</div>` : ''}
      ${editor}
    </section>`
    for (const icon of element.querySelectorAll('[data-rs-glyph]')) icon.replaceWith(createElement(glyphs[icon.dataset.rsGlyph]))
    callbacks.afterDraw?.()
    if (custom) element.querySelector('form input')?.focus()
  }

  async function click(action, layerId) {
    if (busy) return
    if (layerId) selectedLayer = layerId
    const layers = currentLayers()
    const item = currentLayer()
    const index = layers.indexOf(item)
    message = ''
    if (action === 'upload') {
      element.querySelector('[data-socket-files]').click()
      return
    }
    if (action === 'library' && mode !== 'library') {
      const response = await fetch('/scene/api/assets')
      if (!response.ok) throw new Error('Could not open the model library.')
      library = (await response.json()).filter(asset => /\.(?:glb|gltf|vrm|fbx|obj|stl|dae|ply|3ds|usdz|realscene\.json)$/i.test(asset.name))
    }
    if (['add', 'rename', 'library', 'preset'].includes(action)) {
      mode = mode === action ? '' : action
    } else if (action.startsWith('preset:')) {
      await attach(selected, action.slice(7))
    } else if (action.startsWith('library:')) {
      await attach(selected, library[Number(action.slice(8))])
    } else if (action === 'deleteSocket' && currentSocket()?.custom && !layers.length) {
      await change(() => { owner.sockets = sockets().filter(s => s.id !== selected) })
    } else if (action === 'duplicate' && item) {
      const clone = structuredClone(item)
      clone.id = id()
      clone.name += ' copy'
      clone.position[2] += .025
      await change(() => { layers.splice(index + 1, 0, clone); selectedLayer = clone.id })
    } else if (action === 'remove' && item) {
      await change(() => {
        layers.splice(index, 1)
        if (!layers.length && !currentSocket().custom) owner.sockets = sockets().filter(slot => slot.id !== selected)
        selectedLayer = layers[Math.min(index, layers.length - 1)]?.id || ''
      })
    } else if ((action === 'up' || action === 'down') && item) {
      const next = index + (action === 'up' ? -1 : 1)
      if (next >= 0 && next < layers.length) await change(() => layers.splice(next, 0, ...layers.splice(index, 1)))
    } else if (action === 'visibility' && item) {
      await change(() => { item.visible = item.visible === false })
    } else if (action === 'uniform') {
      uniform = !uniform
    } else if (['fit', 'native', 'reset'].includes(action) && item) {
      await change(() => {
        if (action === 'reset') Object.assign(item, identity())
        item.centered = !!item.asset && action !== 'native'
        item.scale = Array(3).fill(item.centered ? live.get(item.id).node.userData.fitScale || 1 : 1)
      })
    } else mode = ''
    draw()
  }

  async function changed(input) {
    if (input.hasAttribute('data-socket-select')) {
      selectSocket(input.value)
    } else if (input.hasAttribute('data-socket-files')) {
      if (!input.files.length) return
      const files = Array.from(input.files)
      const target = selected
      const token = generation
      busy = true
      draw()
      try {
        const records = await uploadFiles(files)
        if (!disposed && generation === token) await attach(target, records)
      } finally {
        busy = false
        draw()
      }
    } else if (input.hasAttribute('data-layer-name') && currentLayer()) {
      const next = input.value.trim()
      if (next && next !== currentLayer().name) await change(() => { currentLayer().name = next })
      else draw()
    } else if (input.dataset.offset && currentLayer()) {
      const item = currentLayer(), field = input.dataset.offset, axis = +input.dataset.axis
      const value = input.valueAsNumber
      if (!Number.isFinite(value) || Math.abs(value) > 1e6 || (field === 'scale' && Math.abs(value) < 1e-7)) {
        draw()
        return
      }
      await change(() => {
        if (field === 'scale' && uniform) {
          const ratio = value / item.scale[axis]
          item.scale = item.scale.map(component => component * ratio)
        } else item[field][axis] = value
      })
    }
  }

  function mount(container, handlers = {}) {
    events?.abort()
    element = container
    callbacks = handlers
    if (!element || disposed) return
    events = new AbortController()
    const options = { signal: events.signal }
    element.addEventListener('click', event => {
      const target = event.target.closest('[data-socket-action]')
      if (!target) return
      event.preventDefault()
      click(target.dataset.socketAction, target.closest('[data-item]')?.dataset.item).catch(report)
    }, options)
    element.addEventListener('change', event => {
      event.stopPropagation()
      changed(event.target).catch(report)
    }, options)
    element.addEventListener('submit', event => {
      event.preventDefault()
      const name = event.target.querySelector('input').value.trim()
      const target = event.target.querySelector('select').value
      if (!name) return
      if (mode === 'rename') {
        change(() => Object.assign(currentSocket(), { name, target })).catch(report)
      } else create(name, target).catch(report)
    }, options)
    draw()
  }

  function dispose() {
    disposed = true
    generation++
    events?.abort()
    for (const { node } of live.values()) release(node)
    for (const anchor of anchors.values()) anchor.removeFromParent()
    live.clear()
    anchors.clear()
    element = null
    callbacks = {}
  }

  try {
    await sync()
  } catch (error) {
    dispose()
    throw error
  }
  return {
    sync, dispose, mount, update, attach, create, selectAttachment, selectSocket,
    get selectedSocket() { return selected },
    get descriptors() {
      return descriptors().map(({ node, ...entry }) => ({ ...entry, nodeName: node?.name || '' }))
    }
  }
}
