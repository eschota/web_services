import {approved,approvedTake} from './approvals.js'
import {
  ListX, Check, SlidersHorizontal, ChevronDown, ChevronLeft, ChevronRight, ChevronUp, CircleAlert, Film, Image, ImagePlus,
  Link2, LoaderCircle, Maximize2, Pause, Play, RefreshCw, Sparkles, Trash2, createElement,
} from 'lucide'
import './ai-timeline.css'

const clamp = (n, min, max) => Math.min(max, Math.max(min, n))
const working = item => /scheduled|capturing|queued|pending|wait|submit|process|running|render|loading|generating|retrying/i.test(item?.state || '')
const failed = item => !!item?.error || /fail|error|cancel/i.test(item?.state || '')
const complete = item => !!item?.url && !failed(item) && !working(item)
const interval = clip => clip.start + '–' + clip.end
const progress = item => {
  if (!item) return ''
  if (item.state === 'cancelled') return 'Cancelled'
  if (failed(item)) return 'Failed'
  if (working(item)) return /scheduled|queue|pending|wait/i.test(item.state) ? 'Queued' : 'Rendering'
  return item.url ? 'Ready' : 'Draft'
}

function element(parent, tag, className, text = '') {
  const el = document.createElement(tag)
  el.className = className
  if (text) el.textContent = text
  parent.append(el)
  return el
}

function icon(parent, glyph) {
  const image = createElement(glyph)
  image.setAttribute('aria-hidden', 'true')
  parent.append(image)
}

function label(button, text) {
  button.title = text
  button.setAttribute('aria-label', text)
}

function button(parent, className, glyph, text, caption) {
  const el = element(parent, 'button', 'rat-control ' + className)
  el.type = 'button'
  label(el, text)
  if (glyph) icon(el, glyph)
  if (caption) element(el, 'span', 'rat-caption', caption)
  return el
}

function syncLabel(node, value) {
  if (node.textContent !== value) node.textContent = value
}

export function createAITimeline({
  timeline, getDoc, seek, setPrompt, removeKey, moveKey, generateVideo, retry, preview, reviewKey, keySettings, onAutoVideo, onVideoMode, waitingCount, clearWaiting,
}) {
  const ruler = timeline.querySelector('.tl-ruler')
  const windowRange = timeline.querySelector('.tl-overview-window')
  if (!ruler || !windowRange) throw new Error('Create the animation timeline before its AI tracks')
  const controller = new AbortController()
  const on = (el, name, fn) => el.addEventListener(name, fn, {signal: controller.signal})
  const strip = element(timeline, 'section', 'rat-strip')
  strip.setAttribute('aria-label', 'AI keyframes')
  const monitor = element(timeline, 'section', 'rat-monitor')
  monitor.setAttribute('aria-label', 'Generated media preview')
  timeline.classList.add('rs-ai-enabled')

  const promptRail = element(strip, 'div', 'rat-rail rat-prompt-rail')
  const fold = button(promptRail, 'rat-fold', ChevronDown, 'Collapse AI tracks')
  fold.setAttribute('aria-expanded', 'true')
  icon(promptRail, Sparkles)
  element(promptRail, 'strong', 'rat-title', 'AI prompt')
  const frameNumber = element(promptRail, 'span', 'rat-number')
  const compose = element(strip, 'div', 'rat-compose')
  const input = element(compose, 'input', 'rat-input')
  input.type = 'text'
  input.placeholder = 'Describe the shot at this frame…'
  input.autocomplete = 'off'
  input.setAttribute('aria-label', 'AI prompt at current frame')
  const apply = button(compose, 'rat-apply', ImagePlus, 'Add an AI key at this frame', 'Add key')
  const settings=button(compose,'rat-key-settings',SlidersHorizontal,'Keyframe settings')
  const accept=button(compose,'rat-approve',Check,'Approve keyframe for video')
  const redo = button(compose, 'rat-retry', RefreshCw, 'Regenerate this image')
  const clearQueue=button(compose,'rat-clear-queue',ListX,'Clear this scene’s waiting images')
  const queueSize=element(clearQueue,'span','rat-queue-size')
  const remove = button(compose, 'rat-remove', Trash2, 'Delete this AI key')

  const keyRail = element(strip, 'div', 'rat-rail rat-key-rail')
  icon(keyRail, Image)
  element(keyRail, 'span', 'rat-title', 'AI keys')
  const prev = button(keyRail, 'rat-prev', ChevronLeft, 'Previous AI key')
  const next = button(keyRail, 'rat-next', ChevronRight, 'Next AI key')
  const keyLane = element(strip, 'div', 'rat-lane rat-keys')
  const videoRail = element(strip, 'div', 'rat-rail rat-video-rail')
  icon(videoRail, Film)
  element(videoRail, 'span', 'rat-title', 'AI video')
  const auto = button(videoRail, 'rat-auto', null, 'Generate video when adjacent images are ready', 'Auto')
  const approvals=element(videoRail,'span','rat-approved-count')
  const mode = element(videoRail, 'select', 'rat-mode')
  mode.setAttribute('aria-label', 'AI video model')
  mode.add(new Option('MiniMax H3', 'minimax'))
  mode.add(new Option('LTX', 'ltx'))
  const renderClip = button(videoRail, 'rat-render', Play, 'Generate the selected AI clip')
  const videoLane = element(strip, 'div', 'rat-lane rat-videos')
  const line = element(strip, 'div', 'rat-playhead')

  const top = element(monitor, 'div', 'rat-monitor-head')
  const kind = element(top, 'span', 'rat-monitor-kind', 'Preview')
  const status = element(top, 'span', 'rat-status')
  const expand = button(top, 'rat-expand', Maximize2, 'Full-screen preview')
  const viewport = element(monitor, 'div', 'rat-media')
  const image = element(viewport, 'img', 'rat-image')
  image.alt = 'AI keyframe preview'
  image.draggable = false
  const video = element(viewport, 'video', 'rat-video')
  video.playsInline = true
  video.preload = 'metadata'
  video.muted = true
  const placeholder = element(viewport, 'div', 'rat-placeholder')
  icon(placeholder, Image)
  const error = element(viewport, 'div', 'rat-error')
  error.hidden = true
  error.setAttribute('role', 'status')
  const controls = element(monitor, 'div', 'rat-controls')
  const play = button(controls, 'rat-play', Play, 'Play generated video')
  const scrub = element(controls, 'input', 'rat-scrub')
  scrub.type = 'range'
  scrub.min = 0
  scrub.max = 1
  scrub.step = 'any'
  scrub.value = 0
  scrub.setAttribute('aria-label', 'Preview position')
  const time = element(controls, 'span', 'rat-time')
  const sync = button(controls, 'rat-sync', Link2, 'Synchronize preview with scene frames', 'Sync')
  sync.setAttribute('aria-pressed', 'true')

  let disposed = false
  let sceneId, priorFrame, draft, inputTimer, imageTimer, playRequest
  let windowLeft = 1, span = 1, pixels = 1, barWidth = 1
  let signature = '', lastModePair = ''
  const preferred = new Map()
  let keys = [], clips = [], markers = [], bars = []
  let selectedVideo = null, selectedKey = null, sourceId = null
  let syncEnabled = true, emitting = false, currentVideo = null
  let previewStamp = '', previewToken = 0, notice = ''
  let actionError = '', foldState = false
  const frameAt = x => clamp(Math.round(windowLeft + (x - 14) * span / pixels), 1, getDoc().end)
  const xAt = f => 14 + (f - windowLeft) * pixels / span
  const frame = () => Math.round(getDoc().frame)
  const byFrame = f => keys.find(k => k.frame === f)
  const showError = message => {
    error.textContent = message
    error.title = message
    error.hidden = !message
  }
  function invoke(fn) {
    actionError = ''
    try {
      Promise.resolve(fn()).then(() => {
        if (!disposed) update()
      }).catch(handleError)
    } catch (err) { handleError(err) }
  }
  function handleError(err) {
    if (disposed) return
    actionError = err?.message || String(err)
    showError(actionError)
  }

  function commitPrompt() {
    clearTimeout(inputTimer)
    if (!draft) return
    const job = draft
    draft = null
    if (job.id !== getDoc()?.id) return
    const existing = getDoc().aiKeys?.find(k => k.frame === job.frame)
    const value = job.prompt.trim() ? job.prompt : ''
    if ((existing?.prompt || '') === value) return
    invoke(() => setPrompt(job.frame, value))
  }
  function changePrompt() {
    draft = {id: sceneId, frame: frame(), prompt: input.value}
    clearTimeout(inputTimer)
    if (!input.value.trim()) commitPrompt()
    else inputTimer = setTimeout(commitPrompt, 300)
  }

  function stopVideo() {
    video.pause()
    cancelAnimationFrame(playRequest)
    playRequest = null
  }

  function jump(f, clip = null, imageFrame = null) {
    commitPrompt()
    stopVideo()
    selectedVideo = clip ? interval(clip) : null
    selectedKey = imageFrame
    actionError = ''
    seek(f)
    update()
  }

  function intervalAt(f) {
    const endIndex = keys.findIndex(key => key.frame > f)
    if (keys.length < 2) return
    const index = endIndex < 0 ? keys.length - 2 : Math.max(0, endIndex - 1)
    return {start: keys[index].frame, end: keys[index + 1].frame}
  }

  function currentMode(clip) {
    const automatic = 'minimax'
    const mode = preferred.get(interval(clip)) || byFrame(clip.start)?.explicitVideoMode
    return ['ltx', 'minimax'].includes(mode) ? mode : automatic
  }

  function drawRows() {
    keyLane.replaceChildren()
    videoLane.replaceChildren()
    markers = []
    bars = []
    for (const key of keys) {
      const marker = button(keyLane, 'rat-key', null, [String(key.frame), key.prompt, key.error].filter(Boolean).join(' · '))
      marker.dataset.frame = key.frame
      marker.dataset.status = progress(key)
      marker.classList.toggle('rat-approved',approved(key))
      if (key.url || key.previousUrl || key.guideThumb) {
        const pic = element(marker, 'img', 'rat-key-thumb')
        pic.alt = ''
        pic.draggable = false
        pic.src = key.url || key.previousUrl || key.guideThumb
      } else {
        icon(marker, failed(key) ? CircleAlert : working(key) ? LoaderCircle : Image)
      }
      element(marker, 'span', 'rat-key-number', String(key.frame))
      markers.push({marker, key})
    }
    for (let i = 0; i + 1 < keys.length; i++) {
      const a = keys[i], b = keys[i + 1]
      if (clips.some(c => c.start === a.frame && c.end === b.frame)) continue
      const segment = {start: a.frame, end: b.frame}
      const action = button(videoLane, 'rat-segment', Film, 'Generate video · ' + interval(segment), 'Generate')
      action.dataset.generate = interval(segment)
      action.disabled = !approvedTake(getDoc()) || !complete(a) || !complete(b)
      if(action.disabled){
        label(action,'Awaiting keyframe approval · '+interval(segment))
        const caption=action.querySelector('.rat-caption')
        if(caption)caption.textContent='Review'
      }
      bars.push({bar: action, item: segment})
    }
    for (const clip of clips) {
      const state = progress(clip)
      const prompt = clip.prompt || byFrame(clip.start)?.prompt
      const action = button(videoLane, 'rat-clip', failed(clip) ? CircleAlert : complete(clip) ? Play : LoaderCircle,
        [interval(clip), state, prompt, clip.error].filter(Boolean).join(' · '),
        (clip.mode === 'minimax' ? 'MiniMax H3' : clip.mode ? 'LTX' : 'Video') + '  ·  ' + interval(clip))
      action.dataset.clip = interval(clip)
      action.dataset.status = state
      bars.push({bar: action, item: clip})
    }
    placeRows()
  }

  function placeRows() {
    if (disposed || foldState) return
    const doc = getDoc()
    if (!doc) return
    const all = Math.max(1, doc.end - 1)
    windowLeft = 1 + (parseFloat(windowRange.style.left) || 0) * all / 100
    span = Math.max(1, (parseFloat(windowRange.style.width) || 100) * all / 100)
    const shell = strip.getBoundingClientRect()
    const area = ruler.getBoundingClientRect()
    barWidth = Math.max(1, ruler.clientWidth)
    pixels = Math.max(1, barWidth - 28)
    strip.style.setProperty('--rat-rail', (area.left - shell.left) + 'px')
    strip.style.setProperty('--rat-right', Math.max(0, shell.right - area.right) + 'px')
    const grid = timeline.querySelector('.rs-tl')?.style
    for (const variable of ['--tl-grid-x', '--tl-step']) {
      strip.style.setProperty(variable, grid?.getPropertyValue(variable) || '0px')
    }
    markers.forEach(({marker, key}, i) => {
      const px = xAt(key.frame)
      marker.hidden = px < 0 || px > barWidth
      const prevX = i ? xAt(markers[i - 1].key.frame) : -Infinity
      const nextX = i + 1 < markers.length ? xAt(markers[i + 1].key.frame) : Infinity
      const width = clamp(Math.min(px - prevX, nextX - px) - 3, 12, 53)
      marker.style.width = width + 'px'
      marker.style.left = clamp(px - width * .5, 0, barWidth - width) + 'px'
      marker.classList.toggle('rat-narrow', width < 34)
    })
    for (const {bar, item} of bars) {
      const from = Math.max(0, xAt(item.start))
      const to = Math.min(barWidth, xAt(item.end))
      bar.hidden = to <= from
      bar.style.left = from + 'px'
      bar.style.width = Math.max(2, to - from - 2) + 'px'
      bar.classList.toggle('rat-narrow', to - from < 93)
    }
    moveCursor()
  }

  function moveCursor() {
    const now = frame()
    const x = Math.round(xAt(now))
    line.hidden = x < 0 || x > barWidth
    line.style.left = `calc(var(--rat-rail) + ${x}px)`
    for (const {marker, key} of markers) marker.classList.toggle('rat-current', key.frame === now)
    for (const {bar, item} of bars) bar.classList.toggle('rat-current', item.start <= now && now < item.end)
  }

  function videoFraction() {
    return video.duration > 0 ? clamp(video.currentTime / video.duration, 0, 1) : 0
  }
  function refreshPlayer() {
    const active = currentVideo
    if (!active) return
    const normalized = videoFraction()
    scrub.value = normalized
    const f = Math.round(active.start + normalized * (active.end - active.start))
    syncLabel(time, String(f))
    if (syncEnabled && !video.paused && frame() !== f) {
      emitting = true
      try { seek(f) } finally { emitting = false }
    }
    if (!video.paused) playRequest = requestAnimationFrame(refreshPlayer)
  }
  function alignPlayer() {
    if (!currentVideo || !syncEnabled || emitting || !Number.isFinite(video.duration) || !video.paused) return
    const ratio = clamp((frame() - currentVideo.start) / Math.max(1, currentVideo.end - currentVideo.start), 0, 1)
    const at = ratio * video.duration
    if (Math.abs(video.currentTime - at) > .006) video.currentTime = at
    scrub.value = ratio
    syncLabel(time, String(Math.round(currentVideo.start + ratio * (currentVideo.end - currentVideo.start))))
  }
  function fallbackImage(doc) {
    const stamp = doc.id + ':' + doc.frame
    if (previewStamp === stamp || !preview || foldState) return
    previewStamp = stamp
    clearTimeout(imageTimer)
    const token = ++previewToken
    imageTimer = setTimeout(async () => {
      try {
        const url = await preview()
        if (token !== previewToken || disposed) return
        if (url) image.src = url
        else previewStamp = ''
        image.hidden = !url
        placeholder.hidden = !!url
      } catch (err) {
        if (token === previewToken && !disposed) handleError(err)
      }
    }, 125)
  }
  function updatePreview(doc) {
    const f = frame()
    const exact = byFrame(f)
    const pinned = clips.find(c => interval(c) === selectedVideo)
    const inRange = c => c.start <= f && f <= c.end
    const clip = pinned && (inRange(pinned) || !syncEnabled || !video.paused)
      ? pinned : clips.find(c => inRange(c) && (complete(c) || working(c) || failed(c)))
    const selected = selectedKey === f ? exact : null
    const item = selected || (pinned === clip && pinned ? clip : exact || clip)
    const movie = !!(item && item.start != null)
    const url = item?.url || item?.previousUrl || (!movie&&item?.guideThumb)
    const token = item ? (movie ? 'v' + interval(item) : 'i' + item.frame) + '|' + (url || '') : 'viewport'
    if (sourceId !== token) {
      stopVideo()
      previewToken++
      previewStamp = ''
      sourceId = token
      notice = ''
      if (video.hasAttribute('src')) {
        video.removeAttribute('src')
        video.load()
      }
      image.removeAttribute('src')
      image.hidden = video.hidden = placeholder.hidden = true
      if (movie && url) {
        video.src = url
        video.hidden = false
      } else if (url) {
        image.src = url
        image.hidden = false
      } else placeholder.hidden = false
    }
    currentVideo = movie && url ? item : null
    if (!url) fallbackImage(doc)
    controls.hidden = !currentVideo
    const name = movie ? 'Clip ' + interval(item) : item ? (item.url?'Key ':item.previousUrl?'Last image ':'3D guide ') + item.frame : 'Viewport'
    syncLabel(kind, name)
    const farm=item?.farm
    let phase=progress(item)
    if(item?.state==='pending'&&farm?.position>0)phase+=' #'+farm.position+(farm.total?' / '+farm.total:'')
    if(item?.state==='rendering'){
      if(farm?.worker)phase+=' · '+farm.worker
      if(farm?.progress>0)phase+=' '+Math.round(farm.progress*100)+'%'
    }
    status.title=farm?.stage||phase
    syncLabel(status,phase)
    status.dataset.status = progress(item)
    const tip = String(item?.prompt || (movie && byFrame(item.start)?.prompt) || '')
    viewport.title = tip
    kind.title = tip
    showError(actionError || item?.error || notice || '')
    alignPlayer()
  }

  function update() {
    if (disposed) return
    const doc = getDoc()
    if (!doc) return
    const f = Math.round(doc.frame)
    if (doc.id !== sceneId) {
      stopVideo()
      sourceId = selectedKey = selectedVideo = null
      draft = null
      clearTimeout(inputTimer)
      preferred.clear()
      signature = lastModePair = ''
      sceneId = doc.id
    } else if (priorFrame !== f && draft) commitPrompt()
    if (priorFrame !== f) {
      if (selectedKey !== f) selectedKey = null
      if (!emitting && currentVideo && !video.paused && syncEnabled) stopVideo()
      actionError = ''
    }
    priorFrame = f
    keys = [...(doc.aiKeys || [])].filter(k => k.frame >= 1 && k.frame <= doc.end).sort((a, b) => a.frame - b.frame)
    clips = [...(doc.aiVideos || [])].filter(c => c.end > c.start && c.start <= doc.end &&
      c.state !== 'idle' && keys.some((k, i) => k.frame === c.start && keys[i + 1]?.frame === c.end)
    ).sort((a, b) => a.start - b.start)
    const nextSig = JSON.stringify([doc.end, doc.fps,
      keys.map(k => [k.frame, k.prompt, k.state, k.url, k.previousUrl, k.error,!!k.guideThumb,approved(k)]),
      clips.map(c => [c.start, c.end, c.mode, c.prompt, c.state, c.url, c.error])])
    if (signature !== nextSig) {
      signature = nextSig
      drawRows()
    }
    const key = byFrame(f)
    if (!draft && input.value !== (key?.prompt || '')) input.value = key?.prompt || ''
    syncLabel(frameNumber, String(f))
    input.title = 'Frame ' + f + (input.value ? ' · ' + input.value : '')
    prev.disabled = !keys.some(k => k.frame < f)
    next.disabled = !keys.some(k => k.frame > f)
    redo.disabled = !key?.prompt || working(key)
    remove.disabled = !key
    const count=waitingCount?.()||0
    clearQueue.hidden=!count
    syncLabel(queueSize,String(count))
    label(clearQueue,'Clear '+count+' waiting image jobs in this scene · Running renders finish')
    apply.hidden = !!key
    const ready=approvedTake(doc)
    settings.hidden=!key
    settings.setAttribute('aria-pressed',String(!!key?.guideStrengths||!!key?.lockFraming))
    accept.disabled=!key?.url||key.state!=='completed'
    accept.hidden=!key
    accept.setAttribute('aria-pressed',String(approved(key)))
    label(accept,approved(key)?'Withdraw keyframe approval':'Approve keyframe for video')
    auto.setAttribute('aria-pressed', String(doc.autoVideo===true))
    auto.hidden = !onAutoVideo||!ready
    approvals.textContent=keys.filter(approved).length+' / '+keys.length
    approvals.hidden=ready
    approvals.title='Approve each finished key image to enable video rendering.'
    mode.hidden=!ready
    renderClip.hidden=!ready
    const pair = intervalAt(f)
    const pairId = pair ? interval(pair) : ''
    lastModePair = pairId
    mode.value = pair ? currentMode(pair) : 'minimax'
    mode.title = mode.selectedOptions[0]?.textContent || ''
    mode.disabled = !pair
    const existing = clips.find(c => interval(c) === pairId)
    renderClip.disabled = !ready || !pair || !complete(byFrame(pair.start)) || !complete(byFrame(pair.end)) || working(existing)
    label(renderClip, pair ? 'Generate video · ' + pairId + ' · ' + mode.title : 'Add two AI keys to generate video')
    moveCursor()
    updatePreview(doc)
  }

  on(input, 'focus', () => { if (timeline.querySelector('.tl-play')?.title.startsWith('Pause')) seek(frame()) })
  on(input, 'input', changePrompt)
  on(input, 'blur', commitPrompt)
  on(input, 'keydown', e => {
    e.stopPropagation()
    if (e.key === 'Enter' && !e.isComposing) {
      e.preventDefault()
      commitPrompt()
      input.blur()
    }
    if (e.key === 'Escape') {
      clearTimeout(inputTimer)
      draft = null
      input.value = byFrame(frame())?.prompt || ''
      input.blur()
    }
  })
  on(apply, 'click', () => {
    if (input.value.trim()) commitPrompt()
    else input.focus()
  })
  on(settings,'click',()=>{commitPrompt();keySettings?.(frame())})
  on(clearQueue,'click',()=>invoke(async()=>{
    if(clearQueue.disabled)return
    clearQueue.disabled=true
    try{await clearWaiting?.()}finally{clearQueue.disabled=false}
  }))
  on(accept,'click',()=>invoke(()=>reviewKey?.(frame())))
  on(redo, 'click', () => {
    const current = frame()
    commitPrompt()
    invoke(() => retry(current))
  })
  on(remove, 'click', () => {
    const current = frame()
    draft = null
    clearTimeout(inputTimer)
    selectedKey = null
    invoke(() => removeKey(current))
  })
  on(prev, 'click', () => {
    const key = keys.filter(k => k.frame < frame()).at(-1)
    if (key) jump(key.frame, null, key.frame)
  })
  on(next, 'click', () => {
    const key = keys.find(k => k.frame > frame())
    if (key) jump(key.frame, null, key.frame)
  })
  on(mode, 'change', () => {
    preferred.set(lastModePair, mode.value)
    mode.title = mode.selectedOptions[0].textContent
    const pair = intervalAt(frame())
    if (pair && onVideoMode) invoke(() => onVideoMode(pair.start, pair.end, mode.value))
  })
  on(renderClip, 'click', () => {
    const pair = intervalAt(frame())
    if (!pair) return
    const model = currentMode(pair)
    jump(pair.start, pair)
    invoke(() => generateVideo(pair.start, pair.end, model))
  })
  on(auto, 'click', () => invoke(() => onAutoVideo?.(getDoc().autoVideo!==true)))
  let dragging=null,ignoreClick=false
  on(keyLane,'pointerdown',e=>{
    const marker=e.target.closest('[data-frame]')
    if(e.button!==0||!marker||!moveKey)return
    const from=Number(marker.dataset.frame)
    dragging={x:e.clientX,from,to:from,marker,copy:e.ctrlKey||e.metaKey}
    ignoreClick=false
    marker.setPointerCapture(e.pointerId)
  })
  on(keyLane,'pointermove',e=>{
    if(!dragging)return
    const {marker,x,from}=dragging
    if(Math.abs(e.clientX-x)<4&&!ignoreClick)return
    ignoreClick=true
    dragging.to=clamp(from+Math.round((e.clientX-x)*span/pixels),1,getDoc().end)
    marker.classList.add('rat-moving')
    marker.style.transform='translateX('+(xAt(dragging.to)-xAt(from))+'px)'
    marker.querySelector('.rat-key-number').textContent=String(dragging.to)
  })
  function finishDrag(e){
    if(!dragging)return
    const {marker,from,to,copy}=dragging
    dragging=null
    marker.classList.remove('rat-moving')
    marker.style.transform=''
    marker.querySelector('.rat-key-number').textContent=String(from)
    if(ignoreClick&&e.type==='pointerup')invoke(()=>moveKey(from,to,copy))
    setTimeout(()=>{ignoreClick=false},0)
  }
  on(keyLane,'pointerup',finishDrag)
  on(keyLane,'pointercancel',finishDrag)
  on(keyLane, 'click', e => {
    if(ignoreClick)return
    const key = e.target.closest('[data-frame]')
    const f = key ? Number(key.dataset.frame) : frameAt(e.clientX - keyLane.getBoundingClientRect().left)
    jump(f, null, f)
  })
  on(keyLane, 'dblclick', () => input.focus())
  on(videoLane, 'click', e => {
    const target = e.target.closest('button')
    const f = frameAt(e.clientX - videoLane.getBoundingClientRect().left)
    if (!target) return jump(f)
    const item = bars.find(entry => entry.bar === target)?.item
    if (!item) return
    if (target.dataset.generate || failed(item)) {
      if(!approvedTake(getDoc()))return
      const model = currentMode(item)
      jump(item.start, item)
      invoke(() => generateVideo(item.start, item.end, model))
    } else jump(clamp(f, item.start, item.end), item)
  })
  function retime(){
    if(!currentVideo||!Number.isFinite(video.duration))return
    video.playbackRate=clamp(video.duration*getDoc().fps/Math.max(1,currentVideo.end-currentVideo.start),.25,12)
  }
  on(video, 'loadedmetadata', ()=>{retime();alignPlayer()})
  on(video, 'play', () => {
    retime()
    play.replaceChildren(createElement(Pause))
    label(play, 'Pause generated video')
    cancelAnimationFrame(playRequest)
    refreshPlayer()
  })
  on(video, 'pause', () => {
    play.replaceChildren(createElement(Play))
    label(play, 'Play generated video')
    cancelAnimationFrame(playRequest)
  })
  on(video, 'ended', () => {
    if (currentVideo && syncEnabled) {
      const end=currentVideo.end
      const nextClip=clips.find(c=>c.start===end&&complete(c))
      if(nextClip){
        selectedVideo=interval(nextClip)
        selectedKey=null
        seek(end)
        video.currentTime=0
        video.play().catch(handleError)
        return
      }
      seek(end)
    }
    refreshPlayer()
  })
  on(play, 'click', () => {
    if (!currentVideo) return
    if (!video.paused) return stopVideo()
    selectedVideo = interval(currentVideo)
    if (video.ended || videoFraction() >= .999) video.currentTime = 0
    video.play().catch(handleError)
  })
  on(scrub, 'input', () => {
    if (!currentVideo || !Number.isFinite(video.duration)) return
    stopVideo()
    const fraction = Number(scrub.value)
    video.currentTime = fraction * video.duration
    const at = Math.round(currentVideo.start + fraction * (currentVideo.end - currentVideo.start))
    syncLabel(time, String(at))
    if (syncEnabled) seek(at)
  })
  on(sync, 'click', () => {
    syncEnabled = !syncEnabled
    sync.setAttribute('aria-pressed', String(syncEnabled))
    if (syncEnabled) {
      stopVideo()
      update()
    }
  })
  on(expand, 'click', () => {
    if (document.fullscreenElement === monitor) document.exitFullscreen().catch(handleError)
    else monitor.requestFullscreen?.().catch(handleError)
  })
  for (const media of [video, image]) {
    on(media, 'error', () => {
      if (!media.hasAttribute('src')) return
      notice = 'Preview unavailable'
      showError(notice)
    })
    on(media, 'loadeddata', () => { notice = '' })
  }
  on(fold, 'click', () => {
    foldState = !foldState
    timeline.classList.toggle('rs-ai-folded', foldState)
    fold.setAttribute('aria-expanded', String(!foldState))
    fold.replaceChildren(createElement(foldState ? ChevronUp : ChevronDown))
    label(fold, foldState ? 'Expand AI tracks' : 'Collapse AI tracks')
    if (foldState) stopVideo()
    else {
      requestAnimationFrame(placeRows)
      update()
    }
  })
  for (const part of [strip, monitor]) {
    on(part, 'keydown', event => {
      if (event.target.closest('button,select,input')) event.stopPropagation()
    })
  }
  const resize = new ResizeObserver(placeRows)
  resize.observe(ruler)
  resize.observe(strip)
  const position = new MutationObserver(placeRows)
  position.observe(windowRange, {attributes: true, attributeFilter: ['style']})
  update()
  return {
    update,
    dispose() {
      disposed = true
      controller.abort()
      position.disconnect()
      resize.disconnect()
      clearTimeout(imageTimer)
      clearTimeout(inputTimer)
      stopVideo()
      video.removeAttribute('src')
      video.load()
      strip.remove()
      monitor.remove()
      timeline.classList.remove('rs-ai-enabled', 'rs-ai-folded')
    },
  }
}
