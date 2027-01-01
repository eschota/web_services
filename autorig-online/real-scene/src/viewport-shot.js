import {inputOptions,blurSteps} from './frame-inputs.js'
import { ChevronDown, ChevronUp, Settings2, SlidersHorizontal, X, createElement } from 'lucide'
import { contextViews, contextAt, resolveContext } from './object-context.js'
import './viewport-shot.css'

const names = new Map(contextViews)
const blurs = blurSteps
const clamp = (value, low, high) => Math.min(high, Math.max(low, value))
const frameOf = doc => Math.round(doc.frame)
const keyOf = (doc, frame) => doc.aiKeys?.find(k => k.frame === frame)

function node(parent, tag, cls, text = '') {
  const child = document.createElement(tag)
  child.className = cls
  if (text) child.textContent = text
  parent.append(child)
  return child
}

function glyph(shape) {
  const svg = createElement(shape)
  svg.setAttribute('aria-hidden', 'true')
  return svg
}

function action(parent, cls, label, shape) {
  const control = node(parent, 'button', cls)
  control.type = 'button'
  control.title = label
  control.setAttribute('aria-label', label)
  control.append(glyph(shape))
  return control
}

function checkbox(parent, text, label, name) {
  const field = node(parent, 'label', 'rsvs-check')
  const input = node(field, 'input', '')
  input.type = 'checkbox'
  input.dataset.input = name
  input.setAttribute('aria-label', label)
  field.title = label
  if (text) node(field, 'span', '', text)
  return input
}

function inputsFor(value) {
  const rgb = value?.rgb === true
  return {
    ...value,
    rgb,
    blur: blurs.includes(value?.blur) ? value.blur : 0,
    depth: !rgb || value?.depth !== false,
    depthStrength: Number.isFinite(value?.depthStrength) ? clamp(value.depthStrength, 0, 1) : .8,
    scene: value?.scene !== false,
    replaceBackground: value?.replaceBackground !== false,
    objects: structuredClone(value?.objects || {}),
  }
}

function photoInfo(photo, object) {
  const angle = names.get(photo.view) || photo.view
  return [object.name, angle, photo.name || photo.asset?.name].filter(Boolean).join(' · ')
}

function thumbnail(parent, photo, title) {
  const img = node(parent, 'img', 'rsvs-photo')
  img.alt = ''
  img.title = title
  img.draggable = false
  img.decoding = 'async'
  img.src = photo.asset.url
  img.addEventListener('error', () => { img.hidden = true }, {once:true})
}

function activeObjects(doc, frame) {
  // An absent selection inherits the object's held reference. Explicit Auto
  // evaluates the camera direction even when that reference is pinned to Face.
  const source = {...doc, aiKeys: [], aiInputDrafts: {}}
  const inherited = new Map(resolveContext(source, frame).objects.map(o => [o.id, o]))
  const autoDoc = {
    ...source,
    objects: source.objects.map(obj => obj.context
      ? {...obj, context:{...obj.context, choice:'auto', keys:[]}}
      : obj),
  }
  const automatic = new Map(resolveContext(autoDoc, frame).objects.map(o => [o.id, o]))
  const rows = []
  for (const obj of doc.objects) {
    if (obj.visible === false || obj.hidden === true || obj.kind === 'camera' || !obj.context) continue
    const {prompt} = contextAt(obj, frame)
    const photos = (obj.context.photos || []).filter(p =>
      p.enabled !== false && !p.hidden && p.visible !== false && p.id && p.asset?.id && p.asset.url && names.has(p.view))
    if (photos.length || prompt) {
      const base = inherited.get(obj.id)
      const angle = automatic.get(obj.id)
      rows.push({
        id:obj.id, name:obj.name, photos, prompt,
        auto:angle?.photos.map(p => p.id) || [],
        inherited:base?.photos.map(p => p.id) || [],
        baseChoice:base?.activeChoice ?? 'auto',
      })
    }
  }
  return rows
}

function chosenPhotos(object, options) {
  if (options.photos === false) return []
  const ids = Array.isArray(options.selection) ? options.selection
    : options.selection === 'auto' ? object.auto : object.inherited
  return ids.map(id => object.photos.find(photo => photo.id === id)).filter(Boolean).slice(0, 12)
}

function describeJob(key, now) {
  const state = key?.state
  const farm = key?.farm || {}
  const worker = String(farm.worker || '').trim()
  // Some workers report zero until they deliver the finished image.
  const progress = Number.isFinite(farm.progress) && farm.progress > 0 ? clamp(farm.progress, 0, 1) : null
  const percent = progress === null ? '' : Math.round(progress * 100) + '%'
  const position = Number(farm.position)
  const total = Number(farm.total)
  let value = null, text = '', remaining = 0
  if (state === 'scheduled') {
    const elapsed = Number.isFinite(key.updatedAt) ? Math.max(0, now - key.updatedAt) : 2500
    remaining = Math.max(0, 2500 - elapsed)
    text = remaining ? 'Cooldown ' + (Math.ceil(remaining / 100) / 10).toFixed(1) + 's' : 'Scheduled'
    value = 1 - remaining / 2500
  } else if (state === 'capturing') text = 'Capturing'
  else if (state === 'pending') {
    const queue = position > 0 ? ' #' + position + (total > 0 ? ' / ' + total : '') : ''
    text = 'Queued' + queue
  } else if (state === 'rendering') {
    text = ['Rendering', worker, percent].filter(Boolean).join(' · ')
    value = progress
  } else if (state === 'completed') text = 'Ready'
  else if (state === 'cancelled') text = 'Cancelled'
  else if (state === 'error') text = 'Error'
  const detail = [text, farm.stage, state !== 'rendering' && worker, key?.error].filter(Boolean).join(' · ')
  return {state, text, detail, value, remaining}
}

export function createViewportShot({viewport, getDoc, state, seek, updateShot, openKeySettings}) {
  const listeners = new AbortController()
  const on = (target, type, handler, options = {}) => target.addEventListener(type, handler, {...options, signal:listeners.signal})
  const shell = node(viewport, 'div', 'rs-viewport-shot')
  const pop = node(shell, 'section', 'rsvs-pop')
  pop.hidden = true
  pop.id = 'rs-keyframe-inputs'
  pop.setAttribute('aria-label', 'Frame inputs')
  const heading = node(pop, 'div', 'rsvs-heading')
  const title = node(heading, 'strong', '')
  const settings = action(heading, 'rsvs-settings', 'Advanced keyframe settings', Settings2)
  settings.hidden = !openKeySettings
  const close = action(heading, 'rsvs-close', 'Collapse keyframe inputs', X)
  const body = node(pop, 'div', 'rsvs-body')
  const thumbnails = node(body, 'div', 'rsvs-thumbs')
  const prompt = node(body, 'textarea', 'rsvs-prompt')
  prompt.setAttribute('aria-label', 'Keyframe prompt')
  prompt.maxLength = 4000
  prompt.rows = 3
  prompt.placeholder = 'Describe this frame…'
  const guide = node(body, 'div', 'rsvs-guide')
  const rgb = checkbox(guide, 'RGB 3D', 'RGB 3D', 'rgb')
  const blurLabel = node(guide, 'label', 'rsvs-blur', 'Blur RGB')
  const blur = node(blurLabel, 'select', '')
  blur.setAttribute('aria-label', 'Blur RGB')
  for (const amount of blurs) blur.add(new Option(amount + ' px', String(amount)))
  const depth = checkbox(guide, 'Depth', 'Depth', 'depth')
  const strengthLabel = node(guide, 'label', 'rsvs-strength', 'Strength')
  const strength = node(strengthLabel, 'input', '')
  strength.type = 'number'
  strength.setAttribute('aria-label', 'Depth strength')
  strength.min = 0
  strength.max = 1
  strength.step = .05
  const scenePrompt = checkbox(guide, 'Scene prompt', 'Scene prompt', 'scene')
  const replaceBackground = checkbox(guide, 'Replace background', 'Replace background', 'background')
  replaceBackground.parentElement.title = 'Rebuild the whole set from the scene prompt. Keep the visible cast, props and depth.'
  const objects = node(body, 'div', 'rsvs-objects')
  const error = node(pop, 'div', 'rsvs-error')
  error.setAttribute('role', 'status')
  const dock = node(shell, 'div', 'rsvs-dock')
  const status = node(dock, 'div', 'rsvs-live')
  status.hidden = true
  const dot = node(status, 'span', 'rsvs-dot')
  dot.setAttribute('aria-hidden', 'true')
  const stageLabel = node(status, 'span', 'rsvs-job-text')
  stageLabel.setAttribute('role', 'status')
  const track = node(status, 'div', 'rsvs-job-track')
  const fill = node(track, 'div', 'rsvs-job-fill')
  const controls = node(dock, 'div', 'rsvs-main-line')
  const toggle = action(controls, 'rsvs-toggle', 'Keyframe inputs', SlidersHorizontal)
  toggle.setAttribute('aria-controls', pop.id)
  node(toggle, 'span', 'rsvs-toggle-name', 'Keyframe inputs')
  const number = node(toggle, 'span', 'rsvs-frame')
  const expandIcon = node(toggle, 'span', 'rsvs-expand')
  const quick = node(controls, 'input', 'rsvs-quick')
  quick.type = 'text'
  quick.maxLength = 4000
  quick.autocomplete = 'off'
  quick.setAttribute('aria-label', 'Quick frame prompt')
  quick.placeholder = 'Frame prompt…'
  const contextLabel = node(controls, 'span', 'rsvs-context-label')
  const quarter = node(controls, 'span', 'rsvs-quarter', '¼')
  quarter.title = 'Draft · 448 × 256 px'
  quarter.setAttribute('aria-label', quarter.title)

  let open = false, disposed = false, sceneId, frame
  let inputs = inputsFor()
  let subjects = []
  let signature = '', renderedInputs = '', guideThumb = '', depthThumb = ''
  let pending, timer, jobTimer, placement = 0
  const disabled = () => !!(state.playing || state.exporting || state.loading)

  function paintJob() {
    clearTimeout(jobTimer)
    const doc = getDoc()
    if (disposed || !doc || doc.id !== sceneId || frameOf(doc) !== frame || disabled()) return
    const info = describeJob(keyOf(doc, frame), Date.now())
    const wasHidden = status.hidden
    status.hidden = !info.text
    if (wasHidden !== status.hidden) requestLayout()
    if (status.hidden) return
    status.dataset.job = info.state
    status.title = info.detail
    if (stageLabel.textContent !== info.text) stageLabel.textContent = info.text
    track.hidden = !['scheduled','capturing','pending','rendering'].includes(info.state)
    track.classList.toggle('rsvs-unmeasured', info.value === null)
    fill.style.transform = info.value === null ? '' : `scaleX(${info.value})`
    if (info.remaining > 0) jobTimer = setTimeout(paintJob, Math.min(100, info.remaining))
  }

  function describeSelection() {
    const details = []
    let first = ''
    for (const item of subjects) {
      const options = inputs.objects[item.id] || {}
      for (const photo of chosenPhotos(item, options)) {
        if (!first) first = names.get(photo.view) || photo.view
        details.push(photoInfo(photo, item))
      }
    }
    const next = first + (details.length > 1 ? ' +' + (details.length - 1) : '')
    if (contextLabel.textContent !== next) contextLabel.textContent = next
    contextLabel.title = details.join('\n')
    contextLabel.hidden = !details.length
  }

  function flush() {
    clearTimeout(timer)
    if (!pending) return
    const change = pending
    pending = undefined
    if (disposed || getDoc()?.id !== change.id) return
    const fail = err => {
      if (!disposed && frame === change.frame && sceneId === change.id) {
        error.textContent = err?.message || String(err)
      }
    }
    try {
      Promise.resolve(updateShot(change.frame, change.patch)).catch(fail)
    } catch (err) { fail(err) }
  }

  function schedule(patch) {
    if (disabled() || disposed) return
    error.textContent = ''
    if (!pending) pending = {id:sceneId, frame, patch:{}}
    Object.assign(pending.patch, patch)
    clearTimeout(timer)
    timer = setTimeout(flush, 350)
  }

  function changeInputs() {
    schedule({inputs:structuredClone(inputs)})
    describeSelection()
    reflect()
  }

  function setOpen(value, focus = false) {
    if (!value) flush()
    open = value
    renderedInputs = ''
    shell.classList.toggle('rsvs-open', open)
    pop.hidden = !open
    quick.hidden = open
    toggle.setAttribute('aria-expanded', String(open))
    expandIcon.replaceChildren(glyph(open ? ChevronDown : ChevronUp))
    update()
    layout()
    if (focus) (open ? prompt : toggle).focus({preventScroll:true})
  }

  function drawObjects() {
    const y = body.scrollTop
    objects.replaceChildren()
    for (const object of subjects) {
      const block = node(objects, 'div', 'rsvs-subject')
      block.dataset.subject = object.id
      const tools = node(block, 'div', 'rsvs-object-head')
      const label = node(tools, 'strong', '', object.name)
      label.title = object.name
      const text = checkbox(tools, 'Text', object.name + ' description', 'text')
      text.disabled = !object.prompt
      text.parentElement.title = object.prompt || 'No object description'
      const photos = checkbox(tools, 'Photos', object.name + ' photos', 'photos')
      photos.disabled = !object.photos.length
      if (!object.photos.length) continue
      const choices = node(block, 'div', 'rsvs-choices')
      checkbox(choices, 'Auto by view', object.name + ' · Auto by view', 'auto')
      node(choices, 'span', 'rsvs-source')
      const grid = node(block, 'div', 'rsvs-photo-list')
      for (const photo of object.photos) {
        const tip = photoInfo(photo, object)
        const check = checkbox(grid, '', tip, 'photo')
        check.dataset.photo = photo.id
        const holder = check.parentElement
        thumbnail(holder, photo, tip)
        node(holder, 'span', '', names.get(photo.view) || photo.view)
      }
    }
    body.scrollTop = y
  }

  function reflect() {
    if (!open) return
    const stamp = JSON.stringify(inputs)
    if (renderedInputs === stamp) return
    renderedInputs = stamp
    rgb.checked = inputs.rgb
    guide.classList.toggle('rsvs-depth-only', !inputs.rgb)
    blur.value = String(inputs.blur)
    blur.disabled = blurLabel.hidden = !inputs.rgb
    depth.disabled = !inputs.rgb
    depth.parentElement.title = inputs.rgb ? 'Depth' : 'Depth is required when RGB 3D is off'
    depth.checked = inputs.depth
    strength.disabled = !inputs.depth
    if (document.activeElement !== strength) strength.value = String(inputs.depthStrength)
    scenePrompt.checked = inputs.scene
    replaceBackground.disabled = replaceBackground.parentElement.hidden = !inputs.rgb
    replaceBackground.checked = inputs.replaceBackground
    thumbnails.replaceChildren()
    function guideCell(label, title, src) {
      const cell = node(thumbnails, 'span', 'rsvs-thumb rsvs-rgb')
      cell.title = title + ' · frame ' + frame
      if (src) thumbnail(cell, {asset:{url:src}}, cell.title)
      node(cell, 'span', '', label)
    }
    if (inputs.rgb) guideCell('1 · RGB', 'Camera, set and pose', guideThumb)
    if (inputs.depth) guideCell((inputs.rgb ? '2' : '1') + ' · Z', 'Depth · ' + inputs.depthStrength, depthThumb)
    const port = inputs.rgb && inputs.depth ? 3 : 2
    for (const [i, object] of subjects.entries()) {
      const row = objects.children[i]
      const selected = inputs.objects[object.id] || {}
      const list = chosenPhotos(object, selected)
      const source = row.querySelector('.rsvs-source')
      if (source) {
        const kind = selected.photos === false ? 'Off' : Array.isArray(selected.selection)
          ? 'Manual' : selected.selection === 'auto' ? 'Auto' : 'Object'
        const caption = list.map(p => names.get(p.view) || p.view).join(' + ')
        source.dataset.source = kind
        source.textContent = [kind, caption].filter(Boolean).join(' · ')
        source.title = list.map(p => photoInfo(p, object)).join('\n') || 'No photos selected'
      }
      for (const check of row.querySelectorAll('input')) {
        switch (check.dataset.input) {
          case 'text':
            check.checked = !!object.prompt && selected.text !== false
            break
          case 'photos':
            check.checked = !!object.photos.length && selected.photos !== false
            break
          case 'auto':
            check.disabled = selected.photos === false
            check.checked = selected.selection === 'auto' ||
              (selected.selection == null && object.baseChoice === 'auto')
            break
          case 'photo':
            check.checked = list.some(p => p.id === check.dataset.photo)
            check.disabled = selected.photos === false || (!check.checked && list.length >= 12)
            break
        }
      }
      for (const photo of list) {
        const tip = photoInfo(photo, object)
        const cell = node(thumbnails, 'span', 'rsvs-thumb')
        cell.title = 'Image '+port+' · Appearance · '+tip
        thumbnail(cell, photo, tip)
        node(cell, 'span', '', port+' · '+(names.get(photo.view) || photo.view))
      }
    }
    thumbnails.hidden = !thumbnails.childElementCount
  }

  function update() {
    const doc = getDoc()
    if (disposed || !doc) return
    const wasHidden = shell.hidden
    shell.hidden = disabled()
    if (state.exporting || state.loading) return
    const at = frameOf(doc)
    const changed = sceneId !== doc.id || frame !== at
    if (changed) {
      if (sceneId === doc.id) flush()
      else {
        clearTimeout(timer)
        pending = undefined
      }
      sceneId = doc.id
      frame = at
      signature = ''
      renderedInputs = ''
      error.textContent = ''
    }
    if (shell.hidden) return
    const key = keyOf(doc, at)
    const value = pending?.patch.prompt ?? key?.prompt ?? ''
    if (changed || document.activeElement !== quick) quick.value = value
    if (changed || document.activeElement !== prompt) prompt.value = value
    number.textContent = String(at)
    quick.title = value || 'Frame ' + at + ' prompt'
    toggle.classList.toggle('rsvs-has-key', !!key)
    paintJob()
    const {guideStrengths,...defaults}=inputOptions(doc,at)
    const saved = key?.inputs ?? doc.aiInputDrafts?.[at]
    inputs = inputsFor(pending?.patch.inputs ?? {...defaults, rgb: defaults.rgb ?? saved?.rgb})
    const next = activeObjects(doc, at)
    subjects = next
    describeSelection()
    if (!open) {
      if (wasHidden) requestLayout()
      return
    }
    title.textContent = 'Frame ' + at
    settings.disabled = !value.trim()
    scenePrompt.parentElement.title = doc.scenePrompt || 'Scene prompt'
    if (guideThumb !== (key?.guideThumb || '') || depthThumb !== (key?.depthThumb || '')) {
      depthThumb = key?.depthThumb || ''
      guideThumb = key?.guideThumb || ''
      renderedInputs = ''
    }
    const sig = JSON.stringify(next.map(o => [o.id, o.name, o.prompt, o.auto, o.inherited, o.baseChoice,
      o.photos.map(p => [p.id, p.view, p.name, p.asset.url])]))
    if (signature !== sig) {
      signature = sig
      renderedInputs = ''
      drawObjects()
    }
    reflect()
    requestLayout()
  }

  function layout() {
    if (disposed || shell.hidden) return
    const area = viewport.getBoundingClientRect()
    if (!area.width || !area.height) return
    const leftPanel = document.querySelector('#left.open')?.getBoundingClientRect()
    const rightPanel = document.querySelector('#right.open')?.getBoundingClientRect()
    let left = Math.max(10, (leftPanel?.right || 0) - area.left + 8)
    const right = Math.min(area.width - 10, (rightPanel?.left ?? area.right) - area.left - 8)
    const fullWidth = right - left
    const outfit = viewport.querySelector('.rs-outfit:not([hidden])')?.getBoundingClientRect()
    const handle = viewport.querySelector('.rs-ab-layer:not([hidden]) .rs-ab-handle')?.getBoundingClientRect()
    const hud = viewport.querySelector('#viewportLabel')?.getBoundingClientRect()
    let width = Math.min(334, fullWidth)
    let bottom = 12
    if (outfit?.width && outfit.left < area.left + left + width + 8 && outfit.right > area.left + left) {
      const available = outfit.left - area.left - left - 9
      if (available >= (open ? 222 : 190)) width = Math.min(width, available)
      else bottom = Math.max(bottom, area.bottom - outfit.top + 8)
    }
    const room = area.height - bottom - 10
    let maxHeight = Math.min(414, room)
    if (hud?.width && hud.right > area.left + left) {
      maxHeight = Math.min(maxHeight, area.bottom - bottom - hud.bottom - 8)
    }
    if (handle?.width && handle.left < area.left + left + width + 6 && handle.right > area.left + left &&
        handle.bottom > area.bottom - bottom - (open ? maxHeight : status.hidden ? 40 : 64) && handle.top < area.bottom - bottom) {
      const below = area.bottom - bottom - handle.bottom - 7
      const beside = handle.left - area.left - left - 7
      if (beside >= 215) width = Math.min(width, beside)
      else if (below > 155) maxHeight = Math.min(maxHeight, below)
      else if (right - handle.right + area.left >= 226) {
        left = handle.right - area.left + 8
        width = Math.min(width, right - left)
      }
      else if (below > 86) maxHeight = Math.min(maxHeight, below)
      else if (handle.top > area.top + 94) {
        bottom = Math.max(bottom, area.bottom - handle.top + 7)
        maxHeight = Math.min(maxHeight, area.height - bottom - (hud?.height || 0) - 30)
      }
    }
    shell.style.left = left + 'px'
    shell.style.bottom = bottom + 'px'
    shell.style.width = Math.max(44, width) + 'px'
    shell.style.maxHeight = Math.max(36, maxHeight) + 'px'
    shell.classList.toggle('rsvs-icon-only', width < 190)
    shell.classList.toggle('rsvs-narrow', width < 274)
  }

  function requestLayout() {
    if (placement || disposed) return
    placement = requestAnimationFrame(() => {
      placement = 0
      layout()
    })
  }

  function editPrompt(event) {
    const value = event.target.value
    if (event.target === prompt) quick.value = value
    else prompt.value = value
    settings.disabled = !value.trim()
    schedule({prompt:value})
  }
  for (const field of [quick, prompt]) {
    on(field, 'focus', () => { if (state.playing) seek(frame) })
    on(field, 'input', editPrompt)
    on(field, 'blur', flush)
    on(field, 'keydown', e => {
      if (e.key === 'Enter' && !e.isComposing && (field === quick || e.ctrlKey || e.metaKey)) {
        e.preventDefault()
        flush()
        field.blur()
      }
    })
  }
  on(strength, 'input', () => {
    if (!Number.isFinite(strength.valueAsNumber)) return
    inputs.depthStrength = clamp(strength.valueAsNumber, 0, 1)
    changeInputs()
  })
  on(guide, 'change', e => {
    if (e.target === rgb) {
      inputs.rgb = rgb.checked
      if (!inputs.rgb) inputs.depth = true
    }
    if (e.target === depth) inputs.depth = !inputs.rgb || depth.checked
    if (e.target === blur && inputs.rgb) inputs.blur = Number(blur.value)
    if (e.target === scenePrompt) inputs.scene = scenePrompt.checked
    if (e.target === replaceBackground && inputs.rgb) inputs.replaceBackground = replaceBackground.checked
    if (e.target === strength) {
      const next = Number.isFinite(strength.valueAsNumber) ? clamp(strength.valueAsNumber, 0, 1) : .8
      const same = next === inputs.depthStrength
      inputs.depthStrength = next
      strength.value = String(inputs.depthStrength)
      if (same) return
    }
    changeInputs()
  })
  on(objects, 'change', e => {
    const check = e.target
    const row = check.closest('[data-subject]')
    const object = subjects.find(item => item.id === row?.dataset.subject)
    if (!object) return
    const options = {text:true, photos:true, ...inputs.objects[object.id]}
    if (check.dataset.input === 'auto') options.selection = check.checked ? 'auto' : [...object.auto]
    else if (check.dataset.input === 'photo') {
      const selection = new Set(chosenPhotos(object, options).map(p => p.id))
      if (check.checked) selection.add(check.dataset.photo)
      else selection.delete(check.dataset.photo)
      options.selection = [...selection]
    } else if (check.dataset.input === 'text' || check.dataset.input === 'photos') {
      options[check.dataset.input] = check.checked
    } else return
    inputs.objects[object.id] = options
    changeInputs()
  })
  on(toggle, 'click', () => setOpen(!open, true))
  on(close, 'click', () => setOpen(false, true))
  on(settings, 'click', () => {
    flush()
    if (keyOf(getDoc(), frame)?.prompt?.trim()) openKeySettings?.(frame)
  })
  on(shell, 'keydown', e => {
    if (e.key === 'Escape') {
      e.preventDefault()
      setOpen(false, true)
    }
    e.stopPropagation()
  })
  on(shell, 'pointerdown', e => e.stopPropagation())
  on(shell, 'wheel', e => e.stopPropagation(), {passive:true})
  on(document, 'pointerdown', e => {
    if (open && !shell.contains(e.target) && !e.target.closest('dialog')) setOpen(false)
  }, {capture:true})
  const resize = new ResizeObserver(requestLayout)
  resize.observe(viewport)
  const mutations = new MutationObserver(changes => {
    for (const change of changes) {
      if (shell.contains(change.target)) continue
      if (change.type === 'childList' || change.target.matches('.rs-outfit,.rs-ab-layer,.rs-ab-divider,.rs-film-gate,#left,#right')) {
        requestLayout()
        break
      }
    }
  })
  mutations.observe(viewport, {childList:true, subtree:true, attributes:true, attributeFilter:['hidden','class','style']})
  for (const selector of ['#left','#right']) {
    const side = document.querySelector(selector)
    if (side) mutations.observe(side, {attributes:true, attributeFilter:['class']})
  }
  setOpen(false)
  return {
    update,
    dispose() {
      if (disposed) return
      flush()
      disposed = true
      listeners.abort()
      clearTimeout(jobTimer)
      resize.disconnect()
      mutations.disconnect()
      cancelAnimationFrame(placement)
      shell.remove()
    },
  }
}
