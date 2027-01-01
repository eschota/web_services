import { modal } from './ui.js'
import './compare.css'

const frames = 450
const fps = 30
const marks = [1, 150, 300, 450]
const takes = [
  { id: 'blocking', label: '3D blocking' },
  { id: 'ai', label: 'AI keyframes' },
]

const glyphs = {
  play: '<path d="M7 4.6v14.8L19 12 7 4.6Z" fill="currentColor"/>',
  pause: '<path d="M7 5h3v14H7zm7 0h3v14h-3z" fill="currentColor"/>',
  previous: '<path d="M6 5v14m12-13-9 6 9 6z"/>',
  next: '<path d="M18 5v14M6 6l9 6-9 6z"/>',
  split: '<path d="m8 8-4 4 4 4m8-8 4 4-4 4M12 5v14"/>',
}

function icon(name) {
  return `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"
    stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${glyphs[name]}</svg>`
}

function button(action, label) {
  return `<button type="button" data-compare="${action}" title="${label}" aria-label="${label}">${icon(action)}</button>`
}

function markup() {
  const media = takes.map(({ id, label }) =>
    `<video data-take="${id}" muted playsinline preload="auto" disablepictureinpicture aria-label="${label}"></video>`
  ).join('')
  const chapters = marks.map(frame =>
    `<button type="button" data-frame="${frame}" aria-label="Frame ${frame}" title="Frame ${frame}"
       style="left:${100 * (frame - 1) / (frames - 1)}%">${frame}</button>`
  ).join('')
  return `
    <div class="rs-compare">
      <div class="rsc-viewport">
        ${media}
        <span class="rsc-label rsc-label-left">3D blocking</span>
        <span class="rsc-label rsc-label-right">AI keyframes</span>
        <div class="rsc-line"><span>${icon('split')}</span></div>
        <input type="range" class="rsc-split" min="0" max="100" value="50" step="0.1"
               aria-label="Reveal 3D blocking" title="Drag to compare · Double click to center">
        <div class="rsc-overlay"><span class="rsc-status" role="status">Loading both takes…</span>
          <button type="button" class="soft" data-compare="retry" hidden>Retry</button>
        </div>
      </div>
      <div class="rsc-controls">
        <div class="rsc-transport">
          ${button('previous', 'Previous frame')}
          ${button('play', 'Play')}
          ${button('next', 'Next frame')}
        </div>
        <div class="rsc-scrubber">
          <input type="range" class="rsc-seek" value="1" min="1" step="1" max="${frames}" aria-label="Playback frame">
          <div class="rsc-marks">${chapters}</div>
        </div>
        <output class="rsc-position" aria-label="Current frame"><strong>1</strong> / ${frames}</output>
      </div>
    </div>`
}

let disposePrevious

export function showComparison() {
  disposePrevious?.()
  const dialog = modal('Compare takes', markup())
  const panel = dialog.querySelector('.rs-compare')
  const get = selector => panel.querySelector(selector)
  const videos = Array.from(panel.querySelectorAll('video'))
  const [blocking, ai] = videos
  const split = get('.rsc-split')
  const seek = get('.rsc-seek')
  const readout = get('.rsc-position strong')
  const play = get('[data-compare="play"]')
  const overlay = get('.rsc-overlay')
  const status = get('.rsc-status')
  const retry = get('[data-compare="retry"]')
  const controls = panel.querySelectorAll('.rsc-controls button, .rsc-seek')
  const markers = panel.querySelectorAll('[data-frame]')
  const listeners = new AbortController()
  const on = (node, event, callback) => node.addEventListener(event, callback, { signal: listeners.signal })
  let anim = 0
  let playAttempt = 0
  let loadTimer
  let desired = true
  let playing = false
  let starting = false
  let ready = false
  let failed = false
  let dragging = false
  let disposed = false
  let frame = 1

  // Both clips represent the same 450 timeline frames. Map each to its actual
  // duration to allow small differences between encoded video time bases.
  function timeAt(video, index) {
    return (index - 1) * video.duration / frames
  }

  function showFrame(value) {
    frame = Math.max(1, Math.min(frames, Math.round(value)))
    seek.value = String(frame)
    readout.textContent = String(frame)
    seek.setAttribute('aria-valuetext', `Frame ${frame} of ${frames}`)
    panel.style.setProperty('--rsc-time', 100 * (frame - 1) / (frames - 1) + '%')
    for (const marker of markers) marker.classList.toggle('is-current', Number(marker.dataset.frame) === frame)
  }

  function reveal() {
    const width = Number(split.value)
    panel.style.setProperty('--rsc-split', width + '%')
    split.setAttribute('aria-valuetext', `${Math.round(width)}% 3D blocking`)
    get('.rsc-label-left').hidden = width < 13
    get('.rsc-label-right').hidden = width > 87
  }

  function updatePlay() {
    const action = desired ? 'Pause' : 'Play'
    play.title = action + ' · Space'
    play.setAttribute('aria-label', action)
    play.innerHTML = icon(desired ? 'pause' : 'play')
  }

  function stop() {
    playAttempt++
    starting = false
    playing = false
    cancelAnimationFrame(anim)
    for (const video of videos) video.pause()
  }

  function fail(text) {
    if (disposed || failed) return
    failed = true
    ready = false
    desired = false
    stop()
    clearTimeout(loadTimer)
    updatePlay()
    for (const control of controls) control.disabled = true
    status.textContent = text
    retry.hidden = false
    overlay.hidden = false
  }

  function place(value) {
    showFrame(value)
    for (const video of videos) {
      if (Number.isFinite(video.duration)) video.currentTime = timeAt(video, frame)
    }
  }

  function pauseAt(value) {
    if (!ready) return
    desired = false
    stop()
    place(value)
    updatePlay()
    overlay.hidden = true
  }

  function tick() {
    if (disposed || !playing) return
    if (blocking.ended || ai.ended) return pauseAt(frames)
    const fraction = blocking.currentTime / blocking.duration
    const syncTime = fraction * ai.duration
    const drift = syncTime - ai.currentTime
    if (!ai.seeking && Math.abs(drift) > 2 / fps) {
      ai.currentTime = syncTime
    } else {
      const correction = Math.max(-.04, Math.min(.04, drift * .7))
      const rate = ai.duration / blocking.duration + correction
      if (Math.abs(ai.playbackRate - rate) > .002) ai.playbackRate = rate
    }
    const current = Math.floor(fraction * frames) + 1
    if (current !== frame) showFrame(current)
    anim = requestAnimationFrame(tick)
  }

  async function resume() {
    if (!desired || disposed || failed || starting || playing || dragging || document.hidden || !ready) return
    if (videos.some(video => video.readyState < 3)) return
    const attempt = ++playAttempt
    starting = true
    ai.playbackRate = ai.duration / blocking.duration
    try {
      await Promise.all(videos.map(video => video.play()))
      if (attempt !== playAttempt || disposed) return
      playing = true
      overlay.hidden = true
      anim = requestAnimationFrame(tick)
    } catch (error) {
      if (attempt !== playAttempt || disposed) return
      if (error.name === 'NotAllowedError') pauseAt(frame)
      else fail('Playback unavailable. Retry both takes.')
    } finally {
      if (attempt === playAttempt) starting = false
    }
  }

  function checkReady() {
    if (disposed || failed || videos.some(video => video.readyState < 3)) return
    if (videos.some(video => !Number.isFinite(video.duration) || video.duration <= 0)) return fail('Invalid video duration.')
    clearTimeout(loadTimer)
    ready = true
    for (const control of controls) control.disabled = false
    overlay.hidden = true
    resume()
  }

  function toggle() {
    if (!ready) return
    if (desired) return pauseAt(frame)
    if (frame === frames) place(1)
    desired = true
    updatePlay()
    resume()
  }

  function load() {
    stop()
    ready = false
    failed = false
    desired = true
    dragging = false
    updatePlay()
    showFrame(1)
    for (const control of controls) control.disabled = true
    retry.hidden = true
    overlay.hidden = false
    status.textContent = 'Loading both takes…'
    clearTimeout(loadTimer)
    loadTimer = setTimeout(() => fail('Loading timed out. Retry both takes.'), 45000)
    videos.forEach((video, i) => {
      video.muted = true
      video.src = '/scene/demo/' + takes[i].id + '.mp4'
      video.load()
    })
  }

  videos.forEach((video, i) => {
    on(video, 'error', () => fail(`Could not load ${takes[i].label}.`))
    on(video, 'canplay', checkReady)
    on(video, 'seeked', checkReady)
    on(video, 'ended', () => { if (playing) pauseAt(frames) })
    on(video, 'waiting', () => {
      if (!playing || video.seeking || video.readyState >= 3) return
      stop()
      status.textContent = 'Buffering…'
      overlay.hidden = false
      clearTimeout(loadTimer)
      loadTimer = setTimeout(() => fail('Playback stalled. Retry both takes.'), 45000)
    })
  })
  on(split, 'input', reveal)
  on(split, 'dblclick', () => { split.value = '50'; reveal() })
  on(seek, 'pointerdown', () => {
    dragging = true
    stop()
  })
  on(seek, 'input', () => {
    if (!dragging) return pauseAt(Number(seek.value))
    place(Number(seek.value))
  })
  function endScrub() {
    if (!dragging) return
    dragging = false
    if (frame === frames) pauseAt(frame)
    else resume()
  }
  on(window, 'pointerup', endScrub)
  on(window, 'pointercancel', endScrub)
  on(play, 'click', toggle)
  on(get('[data-compare="previous"]'), 'click', () => pauseAt(frame - 1))
  on(get('[data-compare="next"]'), 'click', () => pauseAt(frame + 1))
  on(retry, 'click', load)
  for (const button of markers) on(button, 'click', () => pauseAt(Number(button.dataset.frame)))
  on(dialog, 'keydown', event => {
    if (event.key === 'Escape') return
    event.stopPropagation()
    if (event.code === 'Space' && event.target.tagName !== 'BUTTON') {
      event.preventDefault()
      toggle()
    } else if (event.target.tagName !== 'INPUT' && ['ArrowLeft', 'ArrowRight'].includes(event.key)) {
      event.preventDefault()
      pauseAt(frame + (event.key === 'ArrowRight' ? 1 : -1))
    }
  })
  on(document, 'visibilitychange', () => {
    if (document.hidden) stop()
    else if (ready) { place(frame); resume() }
  })
  const observer = new MutationObserver(() => {
    if (!panel.isConnected || !dialog.open) dispose()
  })
  function dispose() {
    if (disposed) return
    disposed = true
    observer.disconnect()
    listeners.abort()
    clearTimeout(loadTimer)
    stop()
    for (const video of videos) {
      video.removeAttribute('src')
      video.load()
    }
    panel.remove()
    if (disposePrevious === dispose) disposePrevious = null
  }
  disposePrevious = dispose
  observer.observe(dialog, { childList: true, attributes: true, attributeFilter: ['open'] })
  on(dialog, 'close', () => { if (!dialog.open) dispose() })
  on(window, 'pagehide', dispose)
  reveal()
  load()
  split.focus({ preventScroll: true })
  return dialog
}
