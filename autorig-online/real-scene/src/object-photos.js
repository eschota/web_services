import {
  Check, ChevronDown, Diamond, Eye, EyeOff, Image as ImageIcon, Images,
  Maximize2, Minus, Plus, ScanLine, Trash2, Upload, X, createElement,
} from 'lucide'
import { contextViews, contextAt, ensureContext, setContextKey, removeContextKey } from './object-context.js'
import { uploadFile } from './assets.js'
import './object-photos.css'

const PHOTO_TYPE = 'application/x-real-scene-photo'
const ACCEPT = 'image/png,image/jpeg,image/webp,image/avif,image/bmp,image/gif'
const viewNames = new Map(contextViews)
const namedViews = new Map(contextViews.map(([id]) => [id.toLowerCase(), id]))
namedViews.set('avatar_800', 'face')
const empty = { version: 1, choice: 'auto', photos: [], keys: [], prompt: '' }

function make(parent, type, className, text = '') {
  const node = document.createElement(type)
  node.className = className
  if (text) node.textContent = text
  parent.append(node)
  return node
}

function glyph(parent, shape) {
  const svg = createElement(shape)
  svg.setAttribute('aria-hidden', 'true')
  parent.append(svg)
}

function button(parent, action, title, shape, text = '') {
  const el = make(parent, 'button', 'orp-button orp-' + action)
  el.type = 'button'
  el.dataset.photoAction = action
  el.title = title
  el.setAttribute('aria-label', title)
  if (shape) glyph(el, shape)
  if (text) make(el, 'span', 'orp-label', text)
  return el
}

function mark(button, active) {
  button.setAttribute('aria-pressed', String(active))
  return button
}

function filePicker(parent) {
  const input = make(parent, 'input', 'orp-file')
  input.type = 'file'
  input.accept = ACCEPT
  input.multiple = true
  input.hidden = true
  input.setAttribute('aria-label', 'Import reference photos')
  return input
}

function displayName(photo) {
  return photo.name || photo.asset?.name || viewNames.get(photo.view) || 'Photo'
}

function photoImage(parent, photo) {
  const img = make(parent, 'img', 'orp-image')
  img.alt = displayName(photo)
  img.decoding = 'async'
  img.draggable = false
  img.addEventListener('error', () => {
    img.hidden = true
    parent.title = 'Image unavailable · ' + displayName(photo)
    glyph(parent, ImageIcon)
  }, {once: true})
  if (photo.asset?.url) img.src = photo.asset.url
  return img
}

function viewSelector(parent, view) {
  const holder = make(parent, 'label', 'orp-view-select')
  const select = make(holder, 'select', '')
  select.setAttribute('aria-label', 'Reference angle')
  for (const [id, name] of contextViews) select.add(new Option(name, id))
  select.value = view
  glyph(holder, ChevronDown)
  return select
}

function relevantKey(context, frame) {
  let prior
  for (const key of context.keys || []) {
    if (key.frame <= frame && (!prior || key.frame > prior.frame)) prior = key
  }
  return prior
}

async function checkImage(file) {
  if (!file?.size || !/\.(png|jpe?g|webp|avif|bmp|gif)$/i.test(file.name)) {
    throw new Error('Select a PNG, JPEG, WebP, AVIF, BMP or GIF photo.')
  }
  const uri = URL.createObjectURL(file)
  try {
    const image = new window.Image()
    image.src = uri
    await image.decode()
    if (!image.naturalWidth || !image.naturalHeight) throw new Error()
  } catch {
    throw new Error('Could not read ' + file.name)
  } finally {
    URL.revokeObjectURL(uri)
  }
}

export function mountObjectPhotos(el, o, {frame, checkpoint, refresh}) {
  const controller = new AbortController()
  const on = (target, event, fn) => target.addEventListener(event, fn, {signal: controller.signal})
  let draft = null
  const subject = () => draft || o
  const now = () => draft ? draft.frame : Math.round(frame())
  const context = () => subject().context || empty
  const photos = () => context().photos || []
  const photoById = id => photos().find(p => p.id === id)
  const effective = () => contextAt(subject(), now())
  let view = photoById(effective().choice)?.view || photos()[0]?.view || 'front'
  let viewed = ''
  let saving = false
  let disposed = false
  let status = ''
  let previousSignature = ''
  let previousChoice
  let expanded = false

  const panel = make(el, 'section', 'orp-panel section')
  panel.setAttribute('aria-label', 'Object photo references')
  const compactInput = filePicker(panel)
  const compact = make(panel, 'div', 'orp-compact')
  const message = make(panel, 'div', 'orp-message')
  message.setAttribute('role', 'status')

  const dialog = make(document.body, 'dialog', 'orp-dialog')
  dialog.setAttribute('aria-label', 'Edit photo references for ' + o.name)
  const extendedInput = filePicker(dialog)
  const heading = make(dialog, 'div', 'orp-modal-heading')
  glyph(heading, Images)
  make(heading, 'strong', 'orp-heading', 'Photo references')
  make(heading, 'span', 'orp-object-name', o.name)
  const close = button(heading, 'close', 'Close photo editor', X)
  const workspace = make(dialog, 'div', 'orp-workspace')
  const angles = make(workspace, 'nav', 'orp-angles')
  angles.setAttribute('aria-label', 'Reference angles')
  const gallery = make(workspace, 'div', 'orp-gallery')
  const preview = make(gallery, 'div', 'orp-preview')
  const galleryControls = make(gallery, 'div', 'orp-gallery-controls')
  const reel = make(gallery, 'div', 'orp-reel')
  const sidebar = make(workspace, 'div', 'orp-sidebar')
  const metadata = make(sidebar, 'div', 'orp-meta')
  const direction = make(sidebar, 'label', 'orp-direction')
  const promptTitle = make(direction, 'span', 'orp-direction-title')
  const prompt = make(direction, 'textarea', 'orp-prompt')
  prompt.placeholder = 'Describe the object, its materials or important details…'
  prompt.maxLength = 6000
  prompt.rows = 5
  const singleRow=make(sidebar,'label','orp-single')
  const oneImage=make(singleRow,'input','')
  oneImage.type='checkbox'
  oneImage.setAttribute('aria-label','One original per shot')
  make(singleRow,'span','','One original per shot')
  singleRow.title='Choose one photograph for the current angle without making a reference sheet.'
  const keyControls = make(sidebar, 'div', 'orp-timing')
  const footer = make(dialog, 'div', 'orp-modal-footer')
  const modalMessage = make(footer, 'div', 'orp-message')
  modalMessage.setAttribute('role', 'status')
  const cancel = button(footer, 'close', 'Cancel changes', null, 'Cancel')
  const done = button(footer, 'apply', 'Apply photo references', Check, 'Apply')

  function showStatus(text, isError = false) {
    status = text
    for (const node of [message, modalMessage]) {
      node.textContent = text
      node.title = text
      node.classList.toggle('orp-invalid', isError)
    }
  }

  function mutate(operation) {
    if (disposed) return
    if (!draft) checkpoint()
    operation(ensureContext(subject()))
    previousSignature = ''
    update()
    if (!draft) refresh()
  }

  function assign(context, at, choice) {
    const key = relevantKey(context, at)
    if (key) setContextKey(subject(), at, choice, key.prompt)
    else context.choice = choice
  }

  function choose(id) {
    const selected = photoById(id)
    if (selected) {
      viewed = id
      view = selected.view
    }
    if (effective().choice === id && selected?.enabled !== false) {
      update(true)
      return
    }
    mutate(data => {
      if (selected) photoById(id).enabled = true
      assign(data, now(), id)
    })
  }

  function toggleKey() {
    const at = now()
    const present = context().keys?.some(k => k.frame === at)
    const value = effective()
    mutate(() => {
      if (present) removeContextKey(subject(), at)
      else setContextKey(subject(), at, value.choice, value.prompt)
    })
  }

  function showView(id, photoId = null) {
    if (!viewNames.has(id)) return
    view = id
    viewed = photoId || ''
    update(true)
  }

  function setPrompt() {
    if (!draft) return
    const data = ensureContext(draft)
    if (relevantKey(data, now())) setContextKey(draft, now(), effective().choice, prompt.value)
    else data.prompt = prompt.value
  }

  function applyEditor() {
    if (saving || !draft) return
    const result = draft.context
    if (JSON.stringify(result) !== JSON.stringify(o.context || empty)) {
      checkpoint()
      o.context = structuredClone(result)
      refresh()
    }
    if (dialog.open) dialog.close()
  }

  function eraseReferences(data, photoId) {
    if (data.choice === photoId) data.choice = 'auto'
    for (const key of data.keys) if (key.choice === photoId) key.choice = 'auto'
  }

  function openEditor() {
    if (!dialog.open) {
      draft = {context: structuredClone(context()), frame: now()}
      dialog.showModal()
    }
    update(true)
  }

  async function addFiles(raw, angle, at) {
    const files = Array.from(raw || [])
    if (!files.length || saving) return
    if (!viewNames.has(angle)) angle = view
    if (!Number.isInteger(at) || at < 1) at = now()
    saving = true
    const added = []
    const errors = []
    close.disabled = cancel.disabled = done.disabled = true
    update(true)
    try {
      for (const [index, file] of files.entries()) {
        if (disposed) return
        const step = 'Importing ' + (index + 1) + ' of ' + files.length
        showStatus(step)
        try {
          await checkImage(file)
          const asset = await uploadFile(file, (_, percent) => {
            if (!disposed) showStatus(step + ' · ' + percent + '%')
          })
          if (!asset?.id || !asset.url) throw new Error('The library did not return an image for ' + file.name)
          const stem = file.name.replace(/\.[^.]+$/, '').toLowerCase()
          const mapped = files.length > 1 ? namedViews.get(stem) || namedViews.get(stem.split(/[-_. ]/)[0]) : null
          added.push({id: crypto.randomUUID(), view: mapped || angle, asset, name: file.name, enabled: true})
        } catch (error) {
          errors.push(error?.message || 'Unable to load ' + file.name)
        }
      }
      if (disposed) return
      if (added.length) {
        const primary = added.find(photo => photo.view === angle) || added[0]
        view = primary.view
        viewed = primary.id
        const multiView = new Set(added.map(photo => photo.view)).size > 1
        mutate(data => {
          data.photos.push(...added)
          assign(data, at, multiView ? 'auto' : viewed)
        })
      }
      showStatus(errors.join(' · '), !!errors.length)
    } finally {
      saving = false
      close.disabled = cancel.disabled = done.disabled = false
      if (!disposed) update(true)
    }
  }

  function picker(browser, angle = view) {
    if (saving) return
    const input = browser ? extendedInput : compactInput
    input.dataset.view = angle
    input.dataset.frame = String(now())
    input.value = ''
    input.click()
  }

  function addTile(parent, title) {
    const node = button(parent, 'add', title, Plus)
    node.disabled = saving
    return node
  }

  function thumb(parent, photo, selected, browser) {
    const title = displayName(photo) + ' · ' + (viewNames.get(photo.view) || photo.view)
    const item = mark(button(parent, browser ? 'inspect' : 'choose', title), selected)
    item.dataset.photoId = photo.id
    item.draggable = true
    item.classList.toggle('orp-muted', photo.enabled === false)
    photoImage(item, photo)
    if (!browser) {
      const caption = {perspective: 'Persp.', threeQuarter: '¾'}[photo.view] || viewNames.get(photo.view)
      make(item, 'span', 'orp-thumb-label', caption)
    }
    if (photo.enabled === false) glyph(item, EyeOff)
    return item
  }

  function diamond(parent, present) {
    const summary = (present ? 'Remove reference key at frame ' : 'Key this reference at frame ') + now()
    return mark(button(parent, 'key', summary, Diamond), present)
  }

  function drawCompact(value, current, matches) {
    const scroll = compact.querySelector('.orp-strip')?.scrollLeft || 0
    compact.replaceChildren()
    const heading = make(compact, 'div', 'section-head')
    make(heading, 'span', 'orp-caption', 'Photo references')
    make(heading, 'span', 'orp-count', String(photos().length))
    make(heading, 'span', 'spacer')
    addTile(heading, 'Upload reference photos')
    diamond(heading, current)
    const row = make(compact, 'div', 'orp-selects')
    viewSelector(row, view)
    const option = make(row, 'select', 'orp-choice')
    option.setAttribute('aria-label', 'Active reference')
    option.add(new Option('Auto', 'auto'))
    option.add(new Option('None', 'none'))
    for (const photo of photos()) {
      const label = (viewNames.get(photo.view) || 'View') + ' · ' + displayName(photo)
      const item = new Option(label, photo.id)
      item.disabled = photo.enabled === false
      option.add(item)
    }
    option.value = value.choice
    option.title = option.selectedOptions[0]?.textContent || ''
    const strip = make(compact, 'div', 'orp-strip')
    strip.dataset.dropView = view
    const add = addTile(strip, 'Add ' + viewNames.get(view).toLowerCase() + ' photos')
    const ordered = [...matches]
    for (const [id] of contextViews) {
      if (id === view) continue
      const first = photos().find(photo => photo.view === id && photo.id === value.choice)
        || photos().find(photo => photo.view === id && photo.enabled !== false)
        || photos().find(photo => photo.view === id)
      if (first) ordered.push(first)
    }
    for (const photo of ordered) thumb(strip, photo, value.choice === photo.id, false)
    if (!ordered.length) {
      make(add, 'span', 'orp-label', 'Add photo')
      add.classList.add('orp-add-empty')
    }
    strip.scrollLeft = compact.dataset.angle === view ? scroll : 0
    compact.dataset.angle = view
    const bottom = make(compact, 'div', 'orp-bottom')
    button(bottom, 'edit', 'Edit all reference angles', Images, 'All views').disabled = saving
    const timing = make(bottom, 'span', 'orp-time', current ? 'Key · ' + now() : 'Frame ' + now())
    timing.classList.toggle('orp-keyed', current)
  }

  function drawEditor(value, current, matches) {
    oneImage.checked=!!context().singleReference
    const shown = matches.find(p => p.id === viewed) || matches.find(p => p.id === value.choice) || matches[0]
    viewed = shown?.id || ''
    const scroll = angles.scrollTop
    const left = reel.scrollLeft
    for (const node of [angles, preview, galleryControls, reel, metadata, keyControls]) node.replaceChildren()
    for (const [id, name] of contextViews) {
      const items = photos().filter(photo => photo.view === id)
      const tab = mark(button(angles, 'angle', name), id === view)
      tab.dataset.dropView = tab.dataset.view = id
      const image = make(tab, 'span', 'orp-cover')
      if (items.length) photoImage(image, items[0])
      else glyph(image, ImageIcon)
      make(tab, 'span', 'orp-angle-name', name)
      make(tab, 'span', 'orp-count', String(items.length))
    }
    angles.scrollTop = scroll
    gallery.dataset.dropView = view
    if (shown) {
      const focus = button(preview, 'zoom', 'Toggle full image preview')
      focus.classList.toggle('orp-zoomed', expanded)
      photoImage(focus, shown)
      glyph(focus, Maximize2)
    } else {
      const emptyView = button(preview, 'add', 'Choose reference photos', Upload, 'Drop photos or browse')
      emptyView.disabled = saving
    }
    make(galleryControls, 'strong', 'orp-view-name', viewNames.get(view))
    make(galleryControls, 'span', 'orp-count', String(matches.length))
    make(galleryControls, 'span', 'spacer')
    button(galleryControls, 'add', 'Upload photos to this angle', Plus, 'Add photos').disabled = saving
    for (const photo of matches) thumb(reel, photo, photo.id === viewed, true)
    addTile(reel, 'Add photos')
    reel.scrollLeft = left
    if (shown) {
      const title = make(metadata, 'strong', 'orp-meta-title', displayName(shown))
      title.title = title.textContent
      const controls = make(metadata, 'div', 'orp-media-actions')
      mark(button(controls, 'use', 'Use this photo', Check, value.choice === shown.id ? 'Selected' : 'Use photo'), value.choice === shown.id)
      button(controls, 'enable', shown.enabled === false ? 'Enable this photo' : 'Disable this photo',
        shown.enabled === false ? EyeOff : Eye)
      button(controls, 'delete', 'Remove photo from this object', Trash2)
      const location = make(metadata, 'div', 'orp-move')
      make(location, 'span', '', 'Angle')
      viewSelector(location, shown.view)
    }
    const strategy = make(metadata, 'div', 'orp-strategy')
    mark(button(strategy, 'auto', 'Choose by camera angle', ScanLine, 'Auto'), value.choice === 'auto')
    mark(button(strategy, 'none', 'Exclude photo references', Minus, 'None'), value.choice === 'none')
    promptTitle.textContent = relevantKey(context(), now()) ? 'Object prompt · frame ' + now() : 'Object prompt'
    if (document.activeElement !== prompt) prompt.value = value.prompt || ''
    diamond(keyControls, current)
    make(keyControls, 'span', 'orp-time', (current ? 'Key at frame ' : 'Key reference at ') + now())
    dialog.classList.toggle('orp-expanded', expanded && !!shown)
  }

  function update(force = false) {
    if (disposed) return
    const value = effective()
    const current = !!context().keys?.some(key => key.frame === now())
    if (previousChoice !== value.choice) {
      const active = photoById(value.choice)
      if (active) {
        view = active.view
        viewed = active.id
      }
      previousChoice = value.choice
    }
    const token = JSON.stringify([view, viewed, value, current, saving, dialog.open,
      photos().map(p => [p.id, p.view, p.asset?.url, p.name, p.enabled])])
    if (force || token !== previousSignature) {
      previousSignature = token
      const list = photos().filter(p => p.view === view)
      drawCompact(value, current, list)
      if (dialog.open) drawEditor(value, current, list)
    } else {
      const key = compact.querySelector('.orp-key')
      const at = now()
      const caption = (current ? 'Remove reference key at frame ' : 'Key this reference at frame ') + at
      key.title = caption
      key.setAttribute('aria-label', caption)
      compact.querySelector('.orp-time').textContent = current ? 'Key · ' + at : 'Frame ' + at
      if (dialog.open) {
        keyControls.querySelector('.orp-time').textContent = (current ? 'Key at frame ' : 'Key reference at ') + at
        promptTitle.textContent = relevantKey(context(), at) ? 'Object prompt · frame ' + at : 'Object prompt'
      }
    }
  }

  function clicked(event) {
    const button = event.target.closest('[data-photo-action]')
    if (!button || button.disabled || disposed) return
    event.stopPropagation()
    const action = button.dataset.photoAction
    const selected = photoById(viewed)
    if (action === 'add') picker(dialog.open)
    else if (action === 'choose') choose(button.dataset.photoId)
    else if (action === 'edit') openEditor()
    else if (action === 'close') dialog.close()
    else if (action === 'apply') applyEditor()
    else if (action === 'angle') showView(button.dataset.view)
    else if (action === 'key') toggleKey()
    else if (action === 'auto' || action === 'none') choose(action)
    else if (action === 'inspect') showView(view, button.dataset.photoId)
    else if (action === 'zoom') {
      expanded = !expanded
      dialog.classList.toggle('orp-expanded', expanded)
    } else if (action === 'use' && selected) choose(selected.id)
    else if (action === 'enable' && selected) {
      mutate(data => {
        const item = data.photos.find(p => p.id === selected.id)
        item.enabled = item.enabled === false
        if (!item.enabled) eraseReferences(data, item.id)
      })
    } else if (action === 'delete' && selected) {
      mutate(data => {
        eraseReferences(data, selected.id)
        data.photos = data.photos.filter(p => p.id !== selected.id)
      })
    }
  }

  function movePhoto(id, angle) {
    const photo = photoById(id)
    if (!photo || photo.view === angle || !viewNames.has(angle)) return
    view = angle
    viewed = id
    mutate(data => { data.photos.find(p => p.id === id).view = angle })
  }
  for (const host of [panel, dialog]) {
    on(host, 'click', clicked)
    on(host, 'change', e => {
      e.stopPropagation()
      const control = e.target
      if (control.matches('.orp-file')) {
        const at = Number(control.dataset.frame)
        const angle = control.dataset.view
        delete control.dataset.frame
        delete control.dataset.view
        addFiles(control.files, angle, at)
      }
      else if (control.matches('.orp-choice')) choose(control.value)
      else if (control.matches('.orp-view-select select')) {
        if (host === dialog) movePhoto(viewed, control.value)
        else showView(control.value)
      }
    })
    on(host, 'dragstart', e => {
      const tile = e.target.closest('[data-photo-id]')
      if (!tile || !e.dataTransfer) return
      e.dataTransfer.setData(PHOTO_TYPE, tile.dataset.photoId)
      e.dataTransfer.effectAllowed = 'move'
    })
    for (const event of ['dragover', 'dragleave', 'drop']) {
      on(host, event, e => {
        if (!e.dataTransfer) return
        e.preventDefault()
        e.stopPropagation()
        const zone = e.target.closest('[data-drop-view]') || host
        if (event === 'dragleave' && zone.contains(e.relatedTarget)) return
        for (const el of host.querySelectorAll('.orp-over')) el.classList.remove('orp-over')
        host.classList.remove('orp-over')
        if (event === 'dragover') {
          zone.classList.add('orp-over')
          e.dataTransfer.dropEffect = e.dataTransfer.types.includes(PHOTO_TYPE) ? 'move' : 'copy'
        }
        if (event === 'drop') {
          const id = e.dataTransfer.getData(PHOTO_TYPE)
          const angle = zone.dataset.dropView || view
          if (id) movePhoto(id, angle)
          else addFiles(e.dataTransfer.files, angle, now())
        }
      })
    }
  }
  on(oneImage,'change',()=>{if(draft)ensureContext(draft).singleReference=oneImage.checked})
  on(prompt, 'input', setPrompt)
  on(prompt, 'keydown', event => {
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) applyEditor()
  })
  on(dialog, 'cancel', e => {
    if (saving || expanded) e.preventDefault()
    if (expanded) {
      expanded = false
      dialog.classList.remove('orp-expanded')
    }
  })
  on(dialog, 'close', () => {
    draft = null
    expanded = false
    dialog.classList.remove('orp-expanded')
    if (status && !message.classList.contains('orp-invalid')) showStatus('')
    update(true)
  })
  update(true)
  return {
    update,
    dispose() {
      disposed = true
      controller.abort()
      if (dialog.open) dialog.close()
      panel.remove()
      dialog.remove()
    },
  }
}
