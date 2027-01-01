import {approved,approvedTake} from './approvals.js'
import {
  ListX, Check, SlidersHorizontal, ChevronDown, ChevronLeft, ChevronRight, ChevronUp, CircleAlert, Film, Image, ImagePlus,
  Link2, ListVideo, LoaderCircle, Maximize2, Minimize2, Pause, Play, RefreshCw, Sparkles, Trash2, createElement,
} from 'lucide'
import './ai-timeline.css'

const clamp = (n, min, max) => Math.min(max, Math.max(min, n))
const working = item => /scheduled|capturing|queued|pending|wait|submit|process|running|render|loading|generating|retrying/i.test(item?.state || '')
const failed = item => !!item?.error || /fail|error|cancel/i.test(item?.state || '')
const complete = item => !!item?.url && !failed(item) && !working(item)
const interval = clip => clip.start + '–' + clip.end
const masterSelection = 'master'
// Browser media clocks can truncate a seek to the preceding microsecond.
// A sub-microsecond error must never move an A/B comparison a whole frame.
const mediaSample=(seconds,fps)=>Math.floor((seconds+1.1e-6)*fps)
const assetUrl = /^\/scene\/api\/assets\/[0-9a-f]{64}$/
const clipModeLabel = mode => ({
  'locked-orbit': 'Locked orbit', minimax: 'MiniMax H3', ltx: 'LTX', control: 'LTX Control'
})[mode] || 'Video'

function alternateCut(primary) {
  const previous = primary?.previous
  if (!previous || typeof previous.url !== 'string' || !assetUrl.test(previous.url) ||
      previous.url === primary.url || previous.error || (previous.state && previous.state !== 'completed')) return null
  return ['start', 'end', 'fps', 'sourceFps'].every(field => previous[field] === primary[field]) ? previous : null
}

function cutName(cut, fallback) {
  return typeof cut?.name === 'string' && cut.name.trim() ? cut.name.trim() : fallback
}

function validatedMaster(doc, keys, clips) {
  const master = doc.aiMaster
  if (!master || typeof master.url !== 'string' || !assetUrl.test(master.url) ||
      master.error || (master.state && master.state !== 'completed')) return null
  if (!Number.isFinite(doc.fps) || doc.fps <= 0 || master.fps !== doc.fps || master.sourceFps !== doc.fps ||
      master.start !== 1 || master.end !== doc.end || !Number.isInteger(master.end) || master.end <= master.start) return null
  if (!Array.isArray(master.keyDigests) || !Array.isArray(master.clipDigests) ||
      doc.aiKeys?.length !== keys.length || doc.aiVideos?.length !== clips.length ||
      clips.length < 1 || clips.length !== keys.length - 1 || keys.length !== master.keyDigests.length ||
      clips.length !== master.clipDigests.length || keys[0].frame !== master.start || keys.at(-1).frame !== master.end) return null
  const matches = (entry, hash) => entry.state === 'completed' && complete(entry) &&
    typeof hash === 'string' && hash.length > 0 && entry.digest === hash
  if (!keys.every((key, i) => Number.isInteger(key.frame) && matches(key, master.keyDigests[i]))) return null
  if (!clips.every((clip, i) => {
    const first = keys[i], last = keys[i + 1]
    if (clip.start !== first.frame || clip.end !== last.frame || !matches(clip, master.clipDigests[i])) return false
    if (clip.firstUrl && clip.firstUrl !== first.url || clip.lastUrl && clip.lastUrl !== last.url) return false
    const signature = clip.signature
    return (!signature?.fps || signature.fps === doc.fps) &&
      (!signature?.a || signature.a === first.digest) && (!signature?.b || signature.b === last.digest)
  })) return null
  return master
}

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
  const compareCut = button(top, 'rat-cut', null, 'Compare cuts')
  const cutLetter = element(compareCut, 'span', 'rat-cut-letter')
  const cutTitle = element(compareCut, 'span', 'rat-cut-title')
  compareCut.hidden = true
  const playAll = button(top, 'rat-play-all', ListVideo, 'Play generated clips from the beginning')
  const expand = button(top, 'rat-expand', Maximize2, 'Full-screen preview')
  const viewport = element(monitor, 'div', 'rat-media')
  const image = element(viewport, 'img', 'rat-image')
  image.alt = 'AI keyframe preview'
  image.draggable = false
  const players = [element(viewport, 'video', 'rat-video'), element(viewport, 'video', 'rat-video')]
  for (const player of players) {
    player.playsInline = true
    player.preload = 'metadata'
    player.muted = true
    player.hidden = true
  }
  let [video, standby] = players
  standby.className = 'rat-video-buffer'
  let bufferedUrl = '', playing = null, pendingScrub = null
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
  let keys = [], clips = [], markers = [], bars = [], master = null
  let primary = null, alternate = null, preferPrevious = false, cutPair = '', unavailableCut = ''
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
    playing = null
    pendingScrub = null
    video.pause()
    cancelAnimationFrame(playRequest)
    playRequest = null
    if (play.title === 'Pause generated video') {
      play.replaceChildren(createElement(Play))
      label(play, 'Play generated video')
    }
  }

  function clearStandby() {
    bufferedUrl = ''
    if (!standby.hasAttribute('src')) return
    standby.pause()
    standby.removeAttribute('src')
    standby.load()
  }

  function nextClip(clip) {
    return clips.find(candidate => candidate.start === clip.end && complete(candidate))
  }

  function preloadNext() {
    const next = currentVideo === master
      ? (preferPrevious ? primary : alternate)
      : syncEnabled && currentVideo && nextClip(currentVideo)
    if (!next) return clearStandby()
    if (bufferedUrl === next.url) return
    bufferedUrl = next.url
    standby.preload = 'auto'
    standby.src = next.url
    standby.load()
  }

  function outgoingClip() {
    return clips.find(clip => clip.start === frame() && complete(clip))
  }

  function selectClip(clip, at) {
    selectedVideo = clip === master ? masterSelection : interval(clip)
    selectedKey = null
    emitting = true
    try {
      if (frame() !== at) seek(at)
      update()
    } finally {
      emitting = false
    }
  }

  function startPlaying() {
    if (!currentVideo || !complete(currentVideo)) return
    if (timeline.querySelector('.tl-play')?.title.startsWith('Pause')) seek(frame())
    if (syncEnabled) seekPreview(clamp((frame() - currentVideo.start) / (currentVideo.end - currentVideo.start), 0, 1))
    const intent = { player: video, token: sourceId }
    playing = intent
    // The mastered soundtrack is enabled only on an explicit playback action.
    video.muted = currentVideo !== master
    actionError = ''
    showError('')
    preloadNext()
    retime()
    video.play().catch(error => {
      if (playing !== intent) return
      if (restorePrimary() || playSourceClips()) return
      stopVideo()
      handleError(error)
    })
  }

  function restorePrimary() {
    if (!alternate || currentVideo !== alternate) return false
    const resume = !!playing
    const at = frame()
    unavailableCut = alternate.url
    stopVideo()
    preferPrevious = false
    master = primary
    selectClip(master, at)
    alignPlayer()
    if (resume) startPlaying()
    return true
  }

  function wrongDuration() {
    return currentVideo && currentVideo === master && Number.isFinite(video.duration) &&
      Math.abs(video.duration * master.fps - (master.end - master.start + 1)) > .5
  }

  function playSourceClips() {
    if (!playing || !currentVideo || currentVideo !== master) return false
    const at = frame()
    const segment = clips.find(clip => complete(clip) && at >= clip.start && at < clip.end)
    if (!segment) return false
    stopVideo()
    selectClip(segment, at)
    startPlaying()
    return true
  }

  function jump(f, clip = null, imageFrame = null) {
    commitPrompt()
    stopVideo()
    actionError = ''
    if (clip) {
      selectClip(clip, f)
      alignPlayer()
      return
    }
    selectedVideo = null
    selectedKey = imageFrame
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
      if (key.url || key.previousUrl || key.guideThumb || key.depthThumb) {
        const pic = element(marker, 'img', 'rat-key-thumb')
        pic.alt = ''
        pic.draggable = false
        pic.src = key.url || key.previousUrl || key.guideThumb || key.depthThumb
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
      const cut = clipModeLabel(clip.mode)
      const action = button(videoLane, 'rat-clip', failed(clip) ? CircleAlert : complete(clip) ? Play : LoaderCircle,
        [cut, interval(clip), state, prompt, clip.error].filter(Boolean).join(' · '),
        cut + '  ·  ' + interval(clip))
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
    if (currentVideo && currentVideo === master) {
      return clamp(video.currentTime * master.fps / (master.end - master.start), 0, 1)
    }
    return video.duration > 0 ? clamp(video.currentTime / video.duration, 0, 1) : 0
  }
  function refreshPlayer() {
    const active = currentVideo
    if (!active) return
    if (!Number.isFinite(video.duration) || video.duration <= 0 || pendingScrub != null) {
      if (playing && !video.paused) playRequest = requestAnimationFrame(refreshPlayer)
      return
    }
    const normalized = videoFraction()
    scrub.value = normalized
    const f = active === master
      ? Math.min(master.end, master.start + mediaSample(video.currentTime,master.fps))
      : Math.round(active.start + normalized * (active.end - active.start))
    syncLabel(time, String(f))
    if (syncEnabled && playing && !video.paused && frame() !== f) {
      emitting = true
      try { seek(f) } finally { emitting = false }
    }
    if (playing && !video.paused) playRequest = requestAnimationFrame(refreshPlayer)
  }
  function seekPreview(ratio) {
    if (!currentVideo || !Number.isFinite(video.duration) || video.duration <= 0) {
      pendingScrub = ratio
      return
    }
    pendingScrub = null
    // currentTime == duration dispatches an ended event on several engines,
    // even for a paused seek. Keep the playhead on the last decoded sample.
    const halfSample = .5 / (Number(currentVideo.sourceFps) > 0 ? currentVideo.sourceFps : 24)
    const timestamp = currentVideo === master
      ? Math.round(ratio * (master.end - master.start)) / master.fps
      : ratio * video.duration
    const at = Math.min(timestamp, Math.max(0, video.duration - halfSample))
    if (Math.abs(video.currentTime - at) > .001) video.currentTime = at
  }
  function alignPlayer() {
    if (!currentVideo || emitting || playing || !video.paused) return
    if (!syncEnabled && pendingScrub == null) return
    const ratio = pendingScrub ?? clamp((frame() - currentVideo.start) / (currentVideo.end - currentVideo.start), 0, 1)
    seekPreview(ratio)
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
    const pinned = selectedVideo === masterSelection ? master : clips.find(c => interval(c) === selectedVideo)
    const inRange = c => c.start <= f && (f < c.end || (f === doc.end && f === c.end))
    const keepEnd = pinned && pinned.end === f && (emitting || playing || pinned === currentVideo)
    const clip = pinned && (inRange(pinned) || keepEnd || !syncEnabled || playing)
      ? pinned : clips.find(c => inRange(c) && (complete(c) || working(c) || failed(c)))
    const selected = selectedKey === f ? exact : null
    const item = selected || (pinned === clip && pinned ? clip : exact || clip)
    const movie = !!(item && item.start != null)
    const url = item?.url || item?.previousUrl || (!movie&&(item?.guideThumb||item?.depthThumb))
    const token = item ? (item === master ? masterSelection : movie ? 'v' + interval(item) : 'i' + item.frame) + '|' + (url || '') : 'viewport'
    if (sourceId !== token) {
      stopVideo()
      previewToken++
      previewStamp = ''
      sourceId = token
      notice = ''
      const warm = movie && url && bufferedUrl === url
      if (warm) {
        video.hidden = true
        const old = video
        video = standby
        standby = old
        video.className = 'rat-video'
        standby.className = 'rat-video-buffer'
        bufferedUrl = currentVideo?.url || ''
      } else if (video.hasAttribute('src')) {
        video.removeAttribute('src')
        video.load()
      }
      image.removeAttribute('src')
      image.hidden = video.hidden = placeholder.hidden = true
      if (movie && url) {
        video.muted = true
        if (!warm) video.src = url
        video.hidden = false
      } else if (url) {
        image.src = url
        image.hidden = false
      } else placeholder.hidden = false
    }
    currentVideo = movie && url ? item : null
    if (!url) fallbackImage(doc)
    controls.hidden = !currentVideo && !outgoingClip()
    if (!currentVideo && !controls.hidden) {
      scrub.value = 0
      syncLabel(time, String(f))
    }
    const name = movie && item === master ? (alternate ? interval(item) : cutName(item, 'Master') + ' ' + interval(item))
      : movie ? 'Clip ' + interval(item) : item ? (item.url?'Key ':item.previousUrl?'Last image ':'3D guide ') + item.frame : 'Viewport'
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

  function updateCuts(doc) {
    primary = validatedMaster(doc, keys, clips)
    alternate = alternateCut(primary)
    if (alternate?.url === unavailableCut) alternate = null
    const pair = alternate ? primary.url + '|' + alternate.url : ''
    if (pair !== cutPair) {
      preferPrevious = false
      cutPair = pair
      clearStandby()
    }
    master = preferPrevious ? alternate : primary
    compareCut.hidden = !alternate
    if (!alternate) return
    const primaryName = cutName(primary, primary.kind === 'locked-orbit' ? 'Locked orbit' : 'Current')
    const priorName = cutName(alternate, 'Previous')
    const shown = preferPrevious ? priorName : primaryName
    const destination = preferPrevious ? primaryName : priorName
    syncLabel(cutLetter, preferPrevious ? 'B' : 'A')
    syncLabel(cutTitle, shown)
    compareCut.setAttribute('aria-pressed', String(preferPrevious))
    label(compareCut, shown + ' · Switch to ' + destination + ' at this frame')
  }

  function update() {
    if (disposed) return
    const doc = getDoc()
    if (!doc) return
    const f = Math.round(doc.frame)
    if (doc.id !== sceneId) {
      stopVideo()
      clearStandby()
      cutPair = ''
      unavailableCut = ''
      preferPrevious = false
      sourceId = selectedKey = selectedVideo = null
      draft = null
      clearTimeout(inputTimer)
      preferred.clear()
      signature = lastModePair = ''
      sceneId = doc.id
    } else if (priorFrame !== f && draft) commitPrompt()
    if (priorFrame !== f) {
      if (selectedKey !== f) selectedKey = null
      if (!emitting && currentVideo && syncEnabled) {
        stopVideo()
        if (f < currentVideo.start || (f >= currentVideo.end && selectedVideo !== masterSelection)) selectedVideo = null
      }
      actionError = ''
    }
    priorFrame = f
    keys = [...(doc.aiKeys || [])].filter(k => k.frame >= 1 && k.frame <= doc.end).sort((a, b) => a.frame - b.frame)
    clips = [...(doc.aiVideos || [])].filter(c => c.end > c.start && c.start <= doc.end &&
      c.state !== 'idle' && keys.some((k, i) => k.frame === c.start && keys[i + 1]?.frame === c.end)
    ).sort((a, b) => a.start - b.start)
    updateCuts(doc)
    if (!master && selectedVideo === masterSelection) {
      stopVideo()
      selectedVideo = null
    }
    playAll.hidden = !clips.some(complete)
    const nextSig = JSON.stringify([doc.end, doc.fps,
      keys.map(k => [k.frame, k.prompt, k.state, k.url, k.previousUrl, k.error,!!k.guideThumb,!!k.depthThumb,approved(k)]),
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
    if (currentVideo && currentVideo === master) {
      video.playbackRate = 1
      return
    }
    if(!currentVideo||!Number.isFinite(video.duration))return
    video.playbackRate=clamp(video.duration*getDoc().fps/Math.max(1,currentVideo.end-currentVideo.start),.25,12)
  }
  function onPlayer(event, handler) {
    for (const player of players) on(player, event, () => {
      if (player === video && currentVideo && !disposed) handler()
    })
  }
  onPlayer('loadedmetadata', () => {
    if (wrongDuration() && (restorePrimary() || playSourceClips())) return
    retime()
    if (pendingScrub != null) seekPreview(pendingScrub)
    else alignPlayer()
  })
  onPlayer('play', () => {
    if (!playing || playing.player !== video || playing.token !== sourceId) return
    retime()
    play.replaceChildren(createElement(Pause))
    label(play, 'Pause generated video')
    cancelAnimationFrame(playRequest)
    refreshPlayer()
  })
  onPlayer('pause', () => {
    if (!video.paused) return
    if (!video.ended) playing = null
    play.replaceChildren(createElement(Play))
    label(play, 'Play generated video')
    cancelAnimationFrame(playRequest)
  })
  onPlayer('ended', () => {
    if (!playing || playing.player !== video || playing.token !== sourceId || !video.ended) return
    const end = currentVideo.end
    const next = syncEnabled && currentVideo !== master && nextClip(currentVideo)
    stopVideo()
    if (next) {
      selectClip(next, end)
      startPlaying()
      return
    }
    if (syncEnabled) selectClip(currentVideo, end)
    scrub.value = 1
    syncLabel(time, String(end))
  })
  on(compareCut, 'click', () => {
    update()
    if (!alternate) return
    const resume = !!playing
    const fromMaster = currentVideo === master
    const instant = fromMaster && (resume || !syncEnabled) && Number.isFinite(video.duration) && pendingScrub == null
      ? master.start + mediaSample(video.currentTime,master.fps)
      : frame()
    const at = clamp(instant, master.start, master.end)
    stopVideo()
    preferPrevious = !preferPrevious
    master = preferPrevious ? alternate : primary
    selectClip(master, syncEnabled ? at : frame())
    // The buffered film may already have emitted loadedmetadata while hidden.
    if (wrongDuration() && restorePrimary()) {
      if (resume) startPlaying()
      return
    }
    const ratio = (at - master.start) / (master.end - master.start)
    seekPreview(ratio)
    scrub.value = ratio
    syncLabel(time, String(at))
    if (resume) startPlaying()
  })
  on(playAll, 'click', () => {
    update()
    const first = master || clips.find(complete)
    if (!first) return
    stopVideo()
    syncEnabled = true
    sync.setAttribute('aria-pressed', 'true')
    selectClip(first, first.start)
    startPlaying()
  })
  on(play, 'click', () => {
    if (playing || !video.paused) return stopVideo()
    if (!currentVideo) {
      const clip = outgoingClip()
      if (!clip) return
      selectClip(clip, clip.start)
    }
    if (!currentVideo || !complete(currentVideo)) return
    selectedVideo = currentVideo === master ? masterSelection : interval(currentVideo)
    selectedKey = null
    if (video.ended || videoFraction() >= .999 || (syncEnabled && frame() === currentVideo.end)) {
      if (syncEnabled) selectClip(currentVideo, currentVideo.start)
      seekPreview(0)
    }
    startPlaying()
  })
  on(scrub, 'input', () => {
    const clip = currentVideo || outgoingClip()
    if (!clip) return
    const fraction = clamp(Number(scrub.value), 0, 1)
    stopVideo()
    const at = Math.round(clip.start + fraction * (clip.end - clip.start))
    selectClip(clip, syncEnabled ? at : frame())
    seekPreview(fraction)
    scrub.value = fraction
    syncLabel(time, String(at))
  })
  on(sync, 'click', () => {
    syncEnabled = !syncEnabled
    sync.setAttribute('aria-pressed', String(syncEnabled))
    if (syncEnabled) {
      stopVideo()
      update()
    }
  })
  // Embedded browsers may accept requestFullscreen without expanding
  // the element. Use the editor's viewport so controls and audio stay live.
  let theatre=false
  function setTheatre(value){
    theatre=value
    timeline.classList.toggle('rat-theatre', value)
    expand.setAttribute('aria-pressed',String(value))
    label(expand,value?'Exit full-screen preview (Esc)':'Full-screen preview')
    expand.replaceChildren(createElement(value?Minimize2:Maximize2))
  }
  on(expand, 'click', () => setTheatre(!theatre))
  if(document.addEventListener)document.addEventListener('keydown',event=>{
    if(!theatre||event.key!=='Escape')return
    event.preventDefault()
    event.stopPropagation()
    setTheatre(false)
  },{capture:true,signal:controller.signal})
  for (const media of [...players, image]) {
    on(media, 'error', () => {
      if (media === standby) {
        bufferedUrl = ''
        return
      }
      if (!media.hasAttribute('src')) return
      if (media === video && (restorePrimary() || playSourceClips())) return
      if (media === video) stopVideo()
      notice = 'Preview unavailable'
      showError(notice)
    })
    on(media, 'loadeddata', () => { if (media !== standby) notice = '' })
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
      clearStandby()
      video.removeAttribute('src')
      video.load()
      strip.remove()
      monitor.remove()
      timeline.classList.remove('rs-ai-enabled', 'rs-ai-folded', 'rat-theatre')
    },
  }
}
