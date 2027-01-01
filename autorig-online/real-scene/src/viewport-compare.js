import {
  ArrowLeftRight, ArrowUpDown, Check, Columns2, Images, Layers2,
  RotateCcw, Rows2, ScanLine, X, createElement,
} from 'lucide'
import './viewport-compare.css'

const modes = [
  ['off', '3D only', ScanLine],
  ['ai', 'AI only', Images],
  ['vertical', 'Vertical wipe', Columns2],
  ['horizontal', 'Horizontal wipe', Rows2],
  ['overlay', 'Overlay', Layers2],
]
const clamp = (value, low, high) => Math.min(high, Math.max(low, value))
const isWipe = mode => mode === 'vertical' || mode === 'horizontal'

function icon(glyph) {
  const svg = createElement(glyph)
  svg.setAttribute('aria-hidden', 'true')
  return svg
}

function el(parent, tag, name, text) {
  const element = document.createElement(tag)
  element.className = name
  if (text) element.textContent = text
  parent.append(element)
  return element
}

function option(parent, value, title, glyph, radio = false) {
  const item = el(parent, 'button', 'rs-ab-option')
  item.type = 'button'
  item.dataset.abMode = value
  item.setAttribute('role', radio ? 'menuitemradio' : 'menuitem')
  item.append(icon(glyph), document.createTextNode(title))
  if (radio) item.append(icon(Check))
  return item
}

export function createViewportCompare({viewport, getDoc, stage, state}) {
  const gate = viewport.querySelector('.rs-film-gate')
  if (!gate) throw new Error('Create the Real Scene camera gate before the comparison overlay')
  const controller = new AbortController()
  const on = (node, type, fn, options = {}) => node.addEventListener(type, fn, {...options, signal: controller.signal})
  const layer = el(gate, 'div', 'rs-ab-layer')
  layer.hidden = true
  const image = el(layer, 'img', 'rs-ab-image')
  image.alt = ''
  image.draggable = false
  const divider = el(layer, 'div', 'rs-ab-divider')
  const handle = el(divider, 'div', 'rs-ab-handle')
  handle.tabIndex = 0
  handle.setAttribute('role', 'slider')
  handle.setAttribute('aria-label', 'Compare 3D and AI')
  handle.setAttribute('aria-valuemin', '0')
  handle.setAttribute('aria-valuemax', '100')
  handle.title = 'Drag to compare · Arrow keys to adjust · Double-click to center'
  const first = el(layer, 'span', 'rs-ab-label rs-ab-first')
  const second = el(layer, 'span', 'rs-ab-label rs-ab-second')

  const menu = el(document.body, 'div', 'rs-ab-popup')
  menu.id = 'rs-ab-options'
  menu.hidden = true
  menu.setAttribute('role', 'menu')
  menu.setAttribute('aria-label', 'Compare viewport and AI keyframe')
  const header = el(menu, 'div', 'rs-ab-header')
  el(header, 'strong', '', 'Compare')
  const frameLabel = el(header, 'span', 'rs-ab-frame')
  const closeButton = el(header, 'button', 'rs-ab-close')
  closeButton.type = 'button'
  closeButton.setAttribute('aria-label', 'Close comparison menu')
  closeButton.append(icon(X))
  const choices = modes.map(([id, name, glyph]) => option(menu, id, name, glyph, true))
  const percentRow = el(menu, 'label', 'rs-ab-value')
  const valueLabel = el(percentRow, 'span', '')
  const range = el(percentRow, 'input', '')
  range.type = 'range'
  range.min = '0'
  range.max = '100'
  range.step = '1'
  const value = el(percentRow, 'output', '')
  const swap = option(menu, 'swap', 'Swap sides', ArrowLeftRight)
  const reset = option(menu, 'reset', 'Reset comparison', RotateCcw)
  const shortcut = el(choices[0], 'kbd', '', 'B')
  shortcut.title = 'B toggles comparison'
  const note = el(menu, 'div', 'rs-ab-note', 'No AI image at this frame')

  let mode = 'vertical', priorMode = 'vertical', split = .5, swapped = false
  let documentId, url = '', ready = false, failed = false, dragging = null
  let raf = 0, destroyed = false, lastToken = '', observedBusy = false
  const toggle = () => document.getElementById('ab-toggle')
  const storageKey = () => 'real-scene.ab.' + documentId

  function restore(id) {
    documentId = id
    let saved
    try { saved = JSON.parse(sessionStorage.getItem(storageKey()) || 'null') } catch {}
    const valid = name => modes.some(([key]) => key === name)
    mode = valid(saved?.mode) ? saved.mode : 'vertical'
    priorMode = valid(saved?.priorMode) && saved.priorMode !== 'off' ? saved.priorMode : 'vertical'
    split = Number.isFinite(saved?.split) ? clamp(saved.split, 0, 1) : .5
    swapped = saved?.swapped === true
    lastToken = ''
  }

  function save() {
    try { sessionStorage.setItem(storageKey(), JSON.stringify({mode, priorMode, split, swapped})) } catch {}
  }

  function blocked() {
    return !!(state.playing || state.exporting || state.loading || state.activeMotion || stage.busy ||
      (stage.pass && stage.pass !== 'beauty') || stage.poseOnly?.() || gate.hidden)
  }

  function refreshButton() {
    const current = toggle()
    if (!current) return
    current.classList.toggle('active', !!url && ready && mode !== 'off' && !observedBusy)
    current.setAttribute('aria-expanded', String(!menu.hidden))
    current.classList.toggle('rs-ab-available', !!url && ready)
  }

  function positionMenu() {
    if (menu.hidden) return
    const anchor = toggle()
    if (!anchor) return dismiss()
    const box = anchor.getBoundingClientRect()
    const x = clamp(box.right - menu.offsetWidth, 7, Math.max(7, innerWidth - menu.offsetWidth - 7))
    const y = box.bottom + menu.offsetHeight + 12 < innerHeight
      ? box.bottom + 6 : Math.max(7, box.top - menu.offsetHeight - 6)
    menu.style.left = x + 'px'
    menu.style.top = y + 'px'
  }

  function dismiss() {
    menu.hidden = true
    refreshButton()
  }

  function finishDrag() {
    if (dragging == null) return
    const id = dragging
    dragging = null
    if (handle.hasPointerCapture(id)) handle.releasePointerCapture(id)
    layer.classList.remove('rs-ab-drag')
    save()
  }

  function paintSplit() {
    const percent = split * 100
    layer.style.setProperty('--ab-position', percent + '%')
    const integer = String(Math.round(percent))
    range.value = integer
    value.textContent = integer + '%'
    handle.setAttribute('aria-valuenow', integer)
    handle.setAttribute('aria-valuetext', integer + '% ' + (swapped ? 'AI' : '3D'))
    first.hidden = !isWipe(mode) || split < .105
    second.hidden = !isWipe(mode) || split > .895
    if (mode === 'overlay') image.style.opacity = String(swapped ? 1 - split : split)
    else image.style.opacity = '1'
  }

  function paint() {
    observedBusy = blocked()
    layer.hidden = !ready || !url || mode === 'off' || observedBusy
    if (layer.hidden) finishDrag()
    layer.dataset.mode = mode
    layer.classList.toggle('rs-ab-swapped', swapped)
    divider.hidden = !isWipe(mode)
    first.textContent = swapped ? 'AI' : '3D'
    second.textContent = swapped ? '3D' : 'AI'
    const horizontal = mode === 'horizontal'
    handle.replaceChildren(icon(horizontal ? ArrowUpDown : ArrowLeftRight))
    handle.setAttribute('aria-orientation', horizontal ? 'vertical' : 'horizontal')
    const percentage = mode === 'overlay' ? (swapped ? '3D opacity' : 'AI opacity') : 'Split'
    percentRow.hidden = !isWipe(mode) && mode !== 'overlay'
    valueLabel.textContent = percentage
    range.setAttribute('aria-label', percentage)
    swap.disabled = mode === 'off' || mode === 'ai'
    for (const item of choices) item.setAttribute('aria-checked', String(item.dataset.abMode === mode))
    note.hidden = !!url && ready && !observedBusy
    note.textContent = failed ? 'AI image unavailable' : observedBusy ? 'Comparison paused'
      : url ? 'Loading AI image…' : 'No AI image at this frame'
    frameLabel.textContent = 'Frame ' + Math.round(getDoc()?.frame || 1)
    paintSplit()
    refreshButton()
    positionMenu()
  }

  function command(key) {
    if (key === 'reset') {
      mode = priorMode = 'vertical'
      split = .5
      swapped = false
    } else if (key === 'swap') {
      swapped = !swapped
    } else {
      mode = key
      if (mode !== 'off') priorMode = mode
      dismiss()
    }
    save()
    paint()
  }

  function update() {
    if (destroyed) return
    const doc = getDoc()
    if (doc?.id !== documentId) restore(doc?.id)
    const at = Math.round(doc?.frame || 1)
    const key = doc?.aiKeys?.find(item => item.frame === at && item.state === 'completed' && item.url)
    const next = key?.url || ''
    const token = at + '|' + next
    if (token === lastToken && observedBusy === blocked()) {
      refreshButton()
      return
    }
    lastToken = token
    if (next !== url) {
      url = next
      ready = failed = false
      if (url) image.src = url
      else image.removeAttribute('src')
    }
    paint()
    followInteraction()
  }

  // Orbit and transform drags can begin between editor timeline updates.
  // Check the transient state only while an actual comparison is on screen.
  function followInteraction() {
    if (destroyed || raf || !url || mode === 'off') return
    raf = requestAnimationFrame(() => {
      raf = 0
      if (observedBusy !== blocked()) paint()
      followInteraction()
    })
  }

  function move(event) {
    const box = gate.getBoundingClientRect()
    if (!box.width || !box.height) return
    split = clamp(mode === 'horizontal'
      ? (event.clientY - box.top) / box.height
      : (event.clientX - box.left) / box.width, 0, 1)
    paintSplit()
  }

  on(image, 'load', () => {
    if (!url || !image.naturalWidth || image.currentSrc !== new URL(url, document.baseURI).href) return
    ready = true
    failed = false
    paint()
  })
  on(image, 'error', () => {
    if (url) {
      ready = false
      failed = true
      paint()
    }
  })
  on(handle, 'pointerdown', event => {
    if (event.button !== 0 || dragging != null) return
    event.preventDefault()
    event.stopPropagation()
    dragging = event.pointerId
    handle.setPointerCapture(dragging)
    handle.focus({preventScroll: true})
    layer.classList.add('rs-ab-drag')
  })
  on(handle, 'pointermove', event => {
    if (dragging !== event.pointerId) return
    event.stopPropagation()
    move(event)
  })
  for (const event of ['pointerup', 'pointercancel', 'lostpointercapture']) {
    on(handle, event, e => { if (e.pointerId === dragging) finishDrag() })
  }
  on(handle, 'dblclick', () => { split = .5; paintSplit(); save() })
  on(handle, 'keydown', event => {
    if (!['ArrowUp','ArrowLeft','ArrowDown','ArrowRight','Home','End'].includes(event.key)) return
    event.preventDefault()
    event.stopPropagation()
    const inc = event.key === 'ArrowLeft' || event.key === 'ArrowUp' ? -1 : 1
    if (event.key === 'Home') split = 0
    else if (event.key === 'End') split = 1
    else split = clamp(split + inc * (event.shiftKey ? .1 : .01), 0, 1)
    paintSplit()
    save()
  })
  on(range, 'input', () => { split = Number(range.value) / 100; paintSplit(); save() })
  on(closeButton, 'click', dismiss)
  on(menu, 'click', event => {
    const item = event.target.closest('[data-ab-mode]')
    if (item && !item.disabled) {
      command(item.dataset.abMode)
      followInteraction()
    }
  })
  on(menu, 'keydown', event => {
    if (event.key === 'Escape') {
      event.preventDefault()
      event.stopPropagation()
      dismiss()
      toggle()?.focus()
    } else if (event.target !== range && (event.key === 'ArrowDown' || event.key === 'ArrowUp')) {
      event.preventDefault()
      event.stopPropagation()
      const options = [...menu.querySelectorAll('.rs-ab-option:not(:disabled)')]
      const n = options.indexOf(document.activeElement) + (event.key === 'ArrowDown' ? 1 : -1)
      options[(n + options.length) % options.length].focus()
    }
  })
  on(document, 'pointerdown', e => {
    if (!menu.hidden && !menu.contains(e.target) && !e.target.closest('#ab-toggle')) dismiss()
  }, {capture: true})
  on(document, 'click', event => {
    if (!event.target.closest('#ab-toggle')) return
    if (!menu.hidden) return dismiss()
    menu.hidden = false
    paint()
    choices.find(item => item.dataset.abMode === mode)?.focus({preventScroll: true})
  })
  on(document, 'keydown', event => {
    if (event.key === 'Escape' && !menu.hidden) {
      event.preventDefault()
      event.stopImmediatePropagation()
      dismiss()
      toggle()?.focus()
      return
    }
    if (event.repeat || event.altKey || event.ctrlKey || event.metaKey || event.key.toLowerCase() !== 'b' ||
        event.target.closest('input,textarea,select,[contenteditable],dialog') || document.querySelector('dialog[open]')) return
    event.preventDefault()
    event.stopImmediatePropagation()
    command(mode === 'off' ? priorMode : 'off')
    followInteraction()
  }, {capture: true})
  on(window, 'resize', positionMenu)
  const monitor = new ResizeObserver(positionMenu)
  monitor.observe(viewport)
  update()
  return {
    update,
    showVariant(){if(mode==='off')command('ai');update()},
    button() {
      const current = ready && mode !== 'off' && !observedBusy
      return '<button type="button" class="square rs-ab-toggle' + (current ? ' active' : '') +
        '" id="ab-toggle" title="Compare 3D and AI (B)" aria-label="Compare 3D and AI" aria-haspopup="menu" ' +
        'aria-controls="rs-ab-options" aria-expanded="' + !menu.hidden + '">' + icon(Columns2).outerHTML + '</button>'
    },
    dispose() {
      destroyed = true
      finishDrag()
      cancelAnimationFrame(raf)
      controller.abort()
      monitor.disconnect()
      image.removeAttribute('src')
      layer.remove()
      menu.remove()
    },
  }
}
