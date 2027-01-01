import { ArrowUp, Box, Gem, Layers, Pin, Plus, Scissors, Shirt, X, createElement } from 'lucide'
import { layersFor, wardrobe, wardrobeSlots } from './inspector.js'
import { suraItem, suraMeshes, suraSlot } from './sura.js'
import { esc, notify } from './ui.js'
import './garment-hover.css'

const tabs = {
  top: ['Tops', Shirt], bottom: ['Bottoms', null],
  hairStyle: ['Hairstyles', Scissors], accessory: ['Accessories', Gem]
}
const trousers = '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linejoin="round"><path d="M6 3h12l2 18h-6l-2-10-2 10H4L6 3ZM6 7h12M12 3v4"/></svg>'
const glyph = icon => icon ? createElement(icon).outerHTML : trousers
const control = (action, icon, label, pressed) =>
  '<button type="button" data-outfit-action="' + esc(action) + '" title="' + esc(label) +
  '" aria-label="' + esc(label) + '"' + (pressed === undefined ? '' : ' aria-pressed="' + pressed + '"') +
  '>' + glyph(icon) + '</button>'

function targetFromHit(hit, stage) {
  if (!hit?.mesh) return null
  const runtime = stage.findRuntime(hit.id)
  if (!runtime) return null
  const tag = hit.mesh.userData
  if (typeof tag.sceneAttachment === 'string') {
    return { id: hit.id, runtime, kind: 'attachment', slot: tag.socketId, item: tag.sceneAttachment }
  }
  if (runtime.sura) {
    const garment = suraItem(runtime.source, hit.mesh)
    const slot = garment?.slot || suraSlot(hit.mesh, hit.point, runtime.source) || 'top'
    return { id: hit.id, runtime, kind: 'native', slot, item: garment?.item }
  }
  const variant = runtime.variants?.hit(hit.mesh)
  return variant ? { ...variant, kind: 'variant', id: hit.id, runtime } : null
}

function outlinedMeshes(target) {
  if (!target?.item) return []
  const { kind, runtime, slot, item } = target
  if (kind === 'native') return suraMeshes(runtime.source, slot, item)
  if (kind === 'variant') return runtime.variants.meshes(slot, item)
  const nodes = []
  runtime.source.traverseVisible(node => {
    if (node.isMesh && node.userData.sceneAttachment === item) nodes.push(node)
  })
  return nodes
}

function swatchButtons(actor, slot) {
  const source = document.createElement('template')
  source.innerHTML = wardrobe(actor, slot)
  const choices = document.createDocumentFragment()
  const active = layersFor(actor, slot)
  for (const button of source.content.querySelectorAll('button[data-do]')) {
    const item = button.dataset.do.split(':').at(-1)
    if (item === 'remove') continue
    const name = button.getAttribute('aria-label')
    const selected = active.includes(item)
    const swatch = document.createElement('div')
    swatch.className = 'rs-outfit-swatch'
    swatch.dataset.item = item
    button.removeAttribute('data-do')
    button.dataset.outfitAction = 'wear'
    button.type = 'button'
    button.className = 'rs-outfit-image'
    button.title = name
    button.setAttribute('aria-pressed', String(selected))
    const fallback = button.querySelector('span')
    if (fallback) fallback.innerHTML = glyph(tabs[slot][1])
    swatch.append(button)
    if (selected) {
      swatch.insertAdjacentHTML('beforeend', control('remove', X, 'Remove ' + name))
      if (active.length > 1 && item !== active.at(-1)) {
        swatch.insertAdjacentHTML('beforeend', control('raise', ArrowUp, 'Bring ' + name + ' to front'))
      }
    }
    choices.append(swatch)
  }
  return choices
}

export function installGarmentHover(canvas, { stage, state, object, checkpoint, refresh, styleChange, openSocket }) {
  const viewport = canvas.closest('#viewport') || canvas.parentElement
  const panel = document.createElement('div')
  panel.className = 'rs-outfit'
  panel.setAttribute('role', 'region')
  panel.setAttribute('aria-label', 'Outfit')
  panel.hidden = true
  viewport.append(panel)
  const listeners = new AbortController()
  const listen = (node, event, fn, options = {}) =>
    node.addEventListener(event, fn, { ...options, signal: listeners.signal })
  let currentId = null, slot = 'top', pinned = false, selectedOpen = false
  let pointer = null, raf = 0, hideTimer = 0, changeTimer = 0, suggested = ''
  let overPanel = false, focus = null, stamp = '', dismissed = null
  let lastSelected = state.selected

  function enabled() {
    return !stage.busy && !state.loading && !state.exporting && !state.baking && !state.playing &&
      stage.pass === 'beauty' && !document.querySelector('dialog[open]')
  }
  function eligible(id) {
    const item = id && object(id)
    const runtime = item && stage.findRuntime(id)
    return !!(item?.visible && (runtime?.sura || runtime?.sockets || runtime?.variants))
  }
  function updateToolbar() {
    const el = document.querySelector('[data-outfit-toggle]')
    if (!el) return
    el.disabled = !eligible(state.selected) && panel.hidden
    el.classList.toggle('active', !panel.hidden)
    el.setAttribute('aria-pressed', String(!panel.hidden))
  }
  function button() {
    return '<button type="button" class="square' + (panel.hidden ? '' : ' active') +
      '" title="Outfit" aria-label="Outfit" aria-pressed="' + !panel.hidden + '" data-outfit-toggle' +
      (!eligible(state.selected) && panel.hidden ? ' disabled' : '') + '>' + glyph(Shirt) + '</button>'
  }
  function cancelTimers() {
    clearTimeout(changeTimer)
    clearTimeout(hideTimer)
    changeTimer = hideTimer = 0
    suggested = ''
  }
  function outline(target) {
    if (!target && !focus) return
    if (focus?.id === target?.id && focus?.runtime === target?.runtime && focus?.kind === target?.kind &&
        focus?.slot === target?.slot && focus?.item === target?.item) return
    focus = target
    stage.outline(outlinedMeshes(target))
  }
  function clear() {
    if (raf) cancelAnimationFrame(raf)
    pointer = null
    raf = 0
    cancelTimers()
    outline(null)
    overPanel = pinned = selectedOpen = false
    currentId = null
    panel.hidden = true
    stamp = ''
    updateToolbar()
  }
  function closeByUser() {
    dismissed = currentId
    clear()
  }
  function deferHide() {
    clearTimeout(changeTimer)
    suggested = ''
    if (pinned || selectedOpen || overPanel || panel.hidden || hideTimer) return
    hideTimer = setTimeout(() => {
      hideTimer = 0
      if (!pinned && !selectedOpen && !overPanel && !panel.matches(':focus-within')) clear()
    }, 850)
  }
  function update() {
    if (lastSelected !== state.selected) {
      lastSelected = state.selected
      if (!pinned && enabled() && eligible(lastSelected) && stage.findRuntime(lastSelected)?.sura) {
        show(lastSelected)
        return
      }
      if (!pinned && selectedOpen && currentId !== lastSelected) clear()
    }
    updateToolbar()
    if (panel.hidden) return
    const actor = object(currentId)
    const runtime = stage.findRuntime(currentId)
    if (!enabled() || !actor?.visible || !runtime?.sura) {
      clear()
      return
    }
    const attachments = actor.sockets?.find(entry => entry.id === slot)?.attachments || []
    const layers = layersFor(actor, slot)
    const version = JSON.stringify([currentId, actor.name, slot, pinned, !!state.stack, layers,
      attachments.map(entry => [entry.id, entry.name, entry.visible])])
    if (stamp === version) return
    stamp = version
    const options = wardrobeSlots.map(name => control('slot:' + name, tabs[name][1], tabs[name][0], name === slot)).join('')
    panel.innerHTML = '<div class="rs-outfit-line">' +
      '<div class="rs-outfit-tabs" role="group" aria-label="Outfit categories">' + options + '</div>' +
      '<div class="rs-outfit-divider"></div><div class="rs-outfit-items"></div>' +
      '<div class="rs-outfit-end">' + control('add', Plus, 'Attach a model to ' + tabs[slot][0]) +
      control('stack', Layers, 'Stack items', !!state.stack) + '</div>' +
      '<div class="rs-outfit-end">' + control('pin', Pin, pinned ? 'Unpin outfit' : 'Pin outfit', pinned) +
      control('close', X, 'Close outfit') + '</div></div>'
    panel.setAttribute('aria-label', 'Outfit · ' + actor.name + ' · ' + tabs[slot][0])
    panel.querySelector('.rs-outfit-items').append(swatchButtons(actor, slot))
    if (attachments.length) {
      const rows = attachments.map(layer =>
        '<div class="rs-outfit-extra" data-item="' + esc(layer.id) + '">' +
        '<button type="button" data-outfit-action="editAttachment" title="' + esc(layer.name) + '">' +
        glyph(Box) + '<span class="ellipsis">' + esc(layer.name) + '</span></button>' +
        control('detach', X, 'Remove ' + layer.name) + '</div>').join('')
      panel.insertAdjacentHTML('beforeend', '<div class="rs-outfit-extras">' + rows + '</div>')
    }
    updateToolbar()
  }
  function openNative(id, nextSlot) {
    cancelTimers()
    currentId = id
    slot = wardrobeSlots.includes(nextSlot) ? nextSlot : 'top'
    panel.hidden = false
    update()
  }
  function show(id, nextSlot) {
    if (!eligible(id) || !enabled()) {
      clear()
      return
    }
    const runtime = stage.findRuntime(id)
    if (!runtime.sura) {
      clear()
      openSocket?.(id, nextSlot || runtime.sockets?.selectedSocket)
      return
    }
    dismissed = null
    selectedOpen = true
    outline(null)
    openNative(id, nextSlot || runtime.sockets?.selectedSocket)
  }
  function follow(event) {
    if (overPanel || !enabled() || state.tool !== 'select') return
    const next = targetFromHit(stage.pick(event, true, true), stage)
    if (!next || !object(next.id)?.visible) {
      dismissed = null
      outline(null)
      deferHide()
      return
    }
    if (pinned && next.id !== currentId) return
    outline(next)
    if (!next.runtime.sura || dismissed === next.id) {
      deferHide()
      return
    }
    clearTimeout(hideTimer)
    hideTimer = 0
    if (pinned) return
    const nextSlot = wardrobeSlots.includes(next.slot) ? next.slot : 'top'
    if (panel.hidden || next.id !== currentId) {
      selectedOpen = false
      openNative(next.id, nextSlot)
    } else if (slot !== nextSlot) {
      // Crossing a second garment on the way to the dock should not switch
      // tabs immediately. A short dwell distinguishes a new hover from transit.
      if (suggested === nextSlot) return
      clearTimeout(changeTimer)
      suggested = nextSlot
      changeTimer = setTimeout(() => {
        if (!overPanel && !pinned && next.id === currentId && enabled()) openNative(next.id, nextSlot)
      }, 190)
    } else {
      clearTimeout(changeTimer)
      suggested = ''
    }
  }
  function move(event) {
    if (!enabled() || event.buttons || event.pointerType === 'touch' || state.tool !== 'select') {
      outline(null)
      deferHide()
      return
    }
    pointer = event
    if (!raf) raf = requestAnimationFrame(() => {
      raf = 0
      if (pointer) follow(pointer)
    })
  }
  function upload(id, target) {
    const input = document.createElement('input')
    input.type = 'file'
    input.multiple = true
    input.accept = '.glb,.gltf,.fbx,.vrm,.obj,.stl,.dae,.ply,.3ds,.usdz,.json,.bin,.mtl,.png,.jpg,.jpeg,.webp,.tga,.bmp,.ktx2,.dds,.hdr,.exr'
    input.addEventListener('change', async () => {
      if (!input.files.length || listeners.signal.aborted || !eligible(id)) return
      try {
        await openSocket?.(id, target, Array.from(input.files))
        update()
      } catch (error) {
        notify(error.message)
      }
    }, { once: true, signal: listeners.signal })
    input.click()
  }
  async function action(event) {
    event.stopPropagation()
    const target = event.target.closest('[data-outfit-action]')
    if (!target || !currentId || !enabled()) return
    const id = currentId
    const actor = object(id)
    const runtime = stage.findRuntime(id)
    if (!runtime?.sura || !actor?.visible) return clear()
    const command = target.dataset.outfitAction
    const item = target.closest('[data-item]')?.dataset.item
    cancelTimers()
    outline(null)
    if (command === 'close') return closeByUser()
    if (command === 'pin') pinned = !pinned
    if (command === 'stack') {
      state.stack = !state.stack
      refresh?.(actor)
    }
    if (command.startsWith('slot:')) {
      slot = command.slice(5)
      runtime.sockets?.selectSocket(slot)
    }
    if (command === 'add') return upload(id, slot)
    if (command === 'editAttachment') {
      runtime.sockets?.selectSocket(slot)
      await openSocket?.(id, slot)
    }
    if (command === 'detach') {
      const socket = actor.sockets?.find(entry => entry.id === slot)
      const index = socket?.attachments.findIndex(layer => layer.id === item) ?? -1
      if (index < 0) return
      checkpoint?.()
      socket.attachments.splice(index, 1)
      await runtime.sockets.sync(actor)
      stage.evaluate({ keepView: true })
      refresh?.(actor)
    }
    if (command === 'wear' || command === 'remove' || command === 'raise') {
      if (command !== 'wear' && !layersFor(actor, slot).includes(item)) return
      await styleChange(id, slot, item, !!state.stack || event.shiftKey || command === 'raise', command === 'raise')
    }
    update()
  }
  function toolbarClick(event) {
    if (!event.target.closest?.('[data-outfit-toggle]')) return
    event.stopImmediatePropagation()
    event.preventDefault()
    if (panel.hidden) show(state.selected)
    else closeByUser()
  }
  function preview(event) {
    const target = event.target.closest('[data-item]')
    if (!target || !currentId || !enabled()) {
      outline(null)
      return
    }
    const runtime = stage.findRuntime(currentId)
    if (!runtime) return
    const kind = target.classList.contains('rs-outfit-extra') ? 'attachment' : 'native'
    outline({ runtime, kind, id: currentId, slot, item: target.dataset.item })
  }

  listen(canvas, 'pointermove', move)
  listen(canvas, 'pointerleave', () => {
    pointer = null
    outline(null)
    deferHide()
  })
  listen(canvas, 'pointercancel', () => { pointer = null; outline(null); deferHide() })
  listen(canvas, 'pointerdown', () => { pointer = null; outline(null) })
  listen(panel, 'pointerenter', () => {
    overPanel = true
    pointer = null
    cancelTimers()
  })
  listen(panel, 'pointerleave', () => {
    overPanel = false
    outline(null)
    deferHide()
  })
  for (const event of ['pointerdown', 'pointerup', 'dblclick']) listen(panel, event, e => e.stopPropagation())
  listen(panel, 'pointerover', preview)
  listen(panel, 'focusin', preview)
  listen(panel, 'focusout', deferHide)
  listen(panel, 'click', event => action(event).catch(error => notify(error.message)))
  listen(document, 'click', toolbarClick, { capture: true })
  listen(window, 'blur', () => { outline(null); deferHide() })
  listen(window, 'keydown', event => { if (event.key === 'Escape' && !panel.hidden) closeByUser() })
  return {
    clear, show, update, button,
    dispose() {
      clear()
      listeners.abort()
      panel.remove()
    }
  }
}
