import './viewport-lens.css'
import { sample } from './project.js'

const presets = [14, 24, 35, 50, 85, 135, 200, 400]
const limit = value => Math.max(8, Math.min(600, Math.round(value * 100) / 100))
const glyph = path => `<svg aria-hidden="true" viewBox="0 0 20 20" width="16" height="16" stroke="currentColor" stroke-width="1.65" fill="none" stroke-linecap="round" stroke-linejoin="round"><path d="${path}"/></svg>`
const diamond = glyph('M10 2.6 17.4 10 10 17.4 2.6 10Z')
const keyButton = '<button type="button" class="rsl-key" aria-label="Add focal length key">' + diamond + '</button>'
const popupContent = `
  <div class="rsl-title">
    <strong>Focal length</strong>
    <span class="rsl-auto" hidden>Auto Key</span>
    <button type="button" class="rsl-close" title="Close (Esc)" aria-label="Close lens controls">${glyph('M5 5 15 15M5 15 15 5')}</button>
  </div>
  <div class="rsl-values">
    <input type="range" min="8" max="600" step="0.1" aria-label="Focal length slider">
    <label class="rsl-exact"><input type="number" min="8" max="600" step="0.1" inputmode="decimal" aria-label="Focal length in millimeters"><span>mm</span></label>
  </div>
  <div class="rsl-presets">${presets.map(mm => `<button type="button" data-mm="${mm}" title="${mm} mm">${mm}</button>`).join('')}</div>
  <div class="rsl-navigation">
    <span class="rsl-frame"></span>
    <button type="button" class="rsl-prev" aria-label="Previous focal length key">${glyph('M4.5 4V16 M14.5 4.5 8 10 14.5 15.5')}</button>
    ${keyButton}
    <button type="button" class="rsl-next" aria-label="Next focal length key">${glyph('M15.5 4V16 M5.5 4.5 12 10 5.5 15.5')}</button>
  </div>`

export function createViewportLens({ getDoc, stage, state, changeLens, toggleKey, seek }) {
  const viewport = document.querySelector('#viewport')
  const panel = document.createElement('div')
  panel.className = 'rs-lens-panel'
  panel.id = 'rs-lens-controls'
  panel.setAttribute('role', 'dialog')
  panel.setAttribute('aria-label', 'Active camera focal length')
  panel.innerHTML = popupContent
  panel.hidden = true
  viewport.append(panel)
  const exact = panel.querySelector('[type=number]')
  const slider = panel.querySelector('[type=range]')
  const frameLabel = panel.querySelector('.rsl-frame')
  const previous = panel.querySelector('.rsl-prev')
  const next = panel.querySelector('.rsl-next')
  const key = panel.querySelector('.rsl-key')
  const auto = panel.querySelector('.rsl-auto')
  const presetButtons = [...panel.querySelectorAll('[data-mm]')]
  const lifetime = new AbortController()
  const events = { signal: lifetime.signal }
  let hud, trigger, hudKey, readout, cameraId
  let lens = 24, prevFrame, nextFrame, drag
  let sliding = false, editing = false, disposed = false
  const unavailable = () => !!(state.loading || state.exporting)

  function positionPopup() {
    if (panel.hidden || !hud?.isConnected) return
    const parent = viewport.getBoundingClientRect()
    const anchor = hud.getBoundingClientRect()
    const left = Math.min(anchor.left - parent.left, parent.width - panel.offsetWidth - 8)
    panel.style.left = Math.max(8, left) + 'px'
    panel.style.top = Math.max(6, Math.min(anchor.bottom - parent.top + 8, parent.height - panel.offsetHeight - 6)) + 'px'
  }

  function hide(focus = false) {
    if (panel.hidden) return
    editing = false
    panel.hidden = true
    trigger?.setAttribute('aria-expanded', 'false')
    if (focus) trigger?.focus({ preventScroll: true })
  }

  function open() {
    if (unavailable() || !cameraId) return
    if (!panel.hidden) return hide(true)
    panel.hidden = false
    update()
    positionPopup()
    exact.focus({ preventScroll: true })
    exact.select()
  }

  function change(value, start, finish) {
    if (!Number.isFinite(value) || unavailable()) return
    lens = limit(value)
    changeLens(lens, { start, finish })
    update()
  }

  function commitNumber() {
    if (!editing) return
    editing = false
    const raw = exact.valueAsNumber
    if (Number.isFinite(raw) && limit(raw) !== limit(lens)) change(raw, true, true)
    exact.value = String(lens)
  }

  function finishSlider() {
    if (!sliding) return
    sliding = false
    change(slider.valueAsNumber, false, true)
  }

  function markKey() {
    if (unavailable() || !cameraId) return
    toggleKey()
    update()
  }

  function scrubStart(event) {
    if (!event.isPrimary || event.button !== 0 || unavailable()) return
    event.stopPropagation()
    commitNumber()
    drag = {
      pointer: event.pointerId, x: event.clientX, initial: lens,
      active: false, value: lens, owner: cameraId,
    }
    trigger.setPointerCapture(event.pointerId)
  }

  function scrubMove(event) {
    if (event.pointerId !== drag?.pointer) return
    event.stopPropagation()
    const dx = event.clientX - drag.x
    if (!drag.active && Math.abs(dx) < 3) return
    event.preventDefault()
    // Proportional response keeps a wide-angle shot easy to trim without
    // requiring excessive travel to pull a telephoto lens.
    const value = limit(drag.initial * 2 ** (dx / (event.shiftKey ? 640 : 112)))
    if (value === drag.value) return
    const first = !drag.active
    drag.active = true
    drag.value = value
    change(value, first, false)
  }

  function scrubEnd(event) {
    if (event.pointerId !== drag?.pointer) return
    event.stopPropagation()
    const gesture = drag
    drag = null
    if (trigger.hasPointerCapture?.(event.pointerId)) trigger.releasePointerCapture(event.pointerId)
    if (gesture.owner !== cameraId) return
    if (gesture.active) change(gesture.value, false, true)
    else if (event.type === 'pointerup') open()
  }

  function shortcut(event) {
    event.stopPropagation()
    if (event.key === 'Escape') {
      event.preventDefault()
      editing = false
      exact.value = String(lens)
      hide(true)
      return
    }
    if (event.target === exact && event.key === 'Enter') {
      event.preventDefault()
      commitNumber()
      hide(true)
      return
    }
    if (event.target !== trigger) return
    if (event.key.toLowerCase() === 'k' && !event.ctrlKey && !event.metaKey) {
      event.preventDefault()
      markKey()
      return
    }
    const steps = { ArrowRight: 1, ArrowUp: 1, ArrowLeft: -1, ArrowDown: -1, PageUp: 10, PageDown: -10 }
    if (steps[event.key]) {
      event.preventDefault()
      change(lens + steps[event.key] * (event.shiftKey ? .1 : 1), true, true)
    }
  }

  function isolate(element) {
    for (const type of ['click', 'pointerdown', 'pointermove', 'pointerup', 'pointercancel', 'mousedown', 'mouseup',
      'touchstart', 'touchmove', 'touchend', 'dblclick', 'wheel', 'contextmenu', 'keyup']) {
      element.addEventListener(type, event => event.stopPropagation())
    }
    element.addEventListener('keydown', shortcut)
  }

  function attach(node) {
    readout = node
    hud = document.createElement('span')
    hud.className = 'rs-lens-hud'
    hud.innerHTML = '<button type="button" class="rsl-trigger" aria-haspopup="dialog" aria-controls="rs-lens-controls">' +
      glyph('M5 7.5 10 12.5 15 7.5') + '</button>' + keyButton
    trigger = hud.querySelector('.rsl-trigger')
    hudKey = hud.querySelector('.rsl-key')
    readout.replaceWith(hud)
    trigger.prepend(readout)
    trigger.title = 'Focal length · Drag to adjust · Shift for precision'
    trigger.addEventListener('pointerdown', scrubStart)
    // Pointer taps are resolved on release so a drag never opens the editor.
    trigger.addEventListener('click', event => { if (!event.detail) open() })
    hudKey.addEventListener('click', markKey)
    isolate(hud)
  }

  function update() {
    if (disposed) return
    const node = viewport.querySelector('#lensReadout')
    if (!node) return
    if (readout !== node || !hud?.isConnected) attach(node)
    const doc = getDoc()
    const cam = doc?.objects?.find(obj => obj.id === doc.activeCamera)
    if (cameraId !== cam?.id || unavailable()) {
      editing = false
      sliding = false
      drag = null
      hide()
    }
    cameraId = cam?.id
    hud.hidden = !cam
    if (!cam) return
    const live = stage.camera?.getFocalLength?.()
    const value = Number.isFinite(live) ? live : sample(cam, 'lens', doc.frame)
    if (Number.isFinite(value)) lens = limit(value)
    const keys = cam.tracks?.lens || []
    const keyed = keys.some(item => item.frame === doc.frame)
    prevFrame = keys.findLast(item => item.frame < doc.frame)?.frame
    nextFrame = keys.find(item => item.frame > doc.frame)?.frame
    const text = Number(lens.toFixed(1)) + ' mm'
    if (readout.textContent !== text) readout.textContent = text
    trigger.setAttribute('aria-label', 'Focal length, ' + text)
    trigger.setAttribute('aria-expanded', String(!panel.hidden))
    trigger.disabled = unavailable()
    hud.classList.toggle('rsl-scrub', !!drag?.active)
    hud.classList.toggle('rsl-auto-on', !!state.autoKey)
    auto.hidden = !state.autoKey
    for (const button of [key, hudKey]) {
      button.disabled = unavailable()
      button.title = keyed ? 'Remove focal length key at frame ' + doc.frame
        : 'Key the current focal length (' + text + ') at frame ' + doc.frame
      button.setAttribute('aria-label', button.title)
      button.setAttribute('aria-pressed', String(keyed))
    }
    if (panel.hidden) return
    if (!editing) exact.value = String(lens)
    if (!sliding) slider.value = String(lens)
    frameLabel.textContent = 'Frame ' + doc.frame
    previous.disabled = prevFrame == null
    next.disabled = nextFrame == null
    previous.title = 'Previous lens key' + (prevFrame == null ? '' : ' · ' + prevFrame)
    next.title = 'Next lens key' + (nextFrame == null ? '' : ' · ' + nextFrame)
    for (const button of presetButtons) {
      button.setAttribute('aria-pressed', String(Number(button.dataset.mm) === lens))
    }
    positionPopup()
  }

  isolate(panel)
  exact.addEventListener('input', () => { editing = true })
  exact.addEventListener('change', commitNumber)
  exact.addEventListener('blur', commitNumber)
  slider.addEventListener('input', () => {
    const start = !sliding
    sliding = true
    change(slider.valueAsNumber, start, false)
  })
  for (const event of ['change', 'blur', 'pointercancel']) slider.addEventListener(event, finishSlider)
  for (const button of presetButtons) {
    button.addEventListener('click', () => change(Number(button.dataset.mm), true, true))
  }
  previous.addEventListener('click', () => { if (prevFrame != null) seek(prevFrame); update() })
  next.addEventListener('click', () => { if (nextFrame != null) seek(nextFrame); update() })
  key.addEventListener('click', markKey)
  panel.querySelector('.rsl-close').addEventListener('click', () => hide(true))
  document.addEventListener('pointerdown', event => {
    if (panel.hidden || panel.contains(event.target) || hud?.contains(event.target)) return
    commitNumber()
    hide()
  }, { capture: true, ...events })
  document.addEventListener('focusin', event => {
    if (!panel.hidden && !panel.contains(event.target) && !hud?.contains(event.target)) hide()
  }, events)
  window.addEventListener('pointermove', scrubMove, { capture: true, passive: false, ...events })
  window.addEventListener('pointerup', scrubEnd, { capture: true, ...events })
  window.addEventListener('pointercancel', scrubEnd, { capture: true, ...events })
  window.addEventListener('blur', () => {
    if (drag?.active) change(drag.value, false, true)
    drag = null
    finishSlider()
  }, events)
  const resize = new ResizeObserver(positionPopup)
  resize.observe(viewport)
  update()
  return {
    update,
    dispose() {
      disposed = true
      lifetime.abort()
      resize.disconnect()
      panel.remove()
      if (hud?.isConnected) hud.replaceWith(readout)
    },
  }
}
