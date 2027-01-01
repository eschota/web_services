import test, { after } from 'node:test'
import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'

// Execute the real timeline handlers with a deterministic media clock and
// in-memory DOM. No media downloads, automation, GPU jobs or browser needed.
const vite = await createServer({
  root: fileURLToPath(new URL('../', import.meta.url)), configFile: false,
  logLevel: 'error', appType: 'custom', server: { middlewareMode: true, watch: null, hmr: false },
  optimizeDeps: { noDiscovery: true, include: [] },
})
after(() => vite.close())
const { createAITimeline } = await vite.ssrLoadModule('/src/ai-timeline.js')

class Element extends EventTarget {
  constructor(tag = 'div', name = '') {
    super()
    this.tag = tag
    this.className = name
    this.children = []
    this.attrs = new Map()
    this.classList = { toggle() {}, add() {}, remove() {} }
    this.dataset = {}
    this.style = { setProperty() {}, getPropertyValue() { return '' } }
    this.clientWidth = 926
    this.value = ''
    this.paused = true
    this.ended = false
    this.currentTime = 0
    this.duration = NaN
    this.plays = []
  }
  append(...nodes) { this.children.push(...nodes) }
  appendChild(node) { this.append(node) }
  replaceChildren(...nodes) { this.children = nodes }
  remove() {}
  add(option) { this.append(option) }
  get selectedOptions() { return this.children.filter(item => item.value === this.value) }
  setAttribute(name, value) { this.attrs.set(name, value) }
  hasAttribute(name) { return this.attrs.has(name) }
  removeAttribute(name) { this.attrs.delete(name) }
  set src(url) {
    this.attrs.set('src', url)
    this.ended = false
    this.currentTime = 0
    this.duration = NaN
  }
  get src() { return this.attrs.get('src') }
  getBoundingClientRect() { return { left: 0, right: 926, width: 926 } }
  querySelector(selector) {
    for (const child of this.children) {
      if (child.className?.split(' ').includes(selector.slice(1))) return child
      const result = child.querySelector?.(selector)
      if (result) return result
    }
    return null
  }
  fire(name, details = {}) { this.dispatchEvent(Object.assign(new Event(name), details)) }
  load() { if (!this.src) this.duration = NaN }
  metadata(duration = 124 / 24) {
    this.duration = duration
    this.fire('loadedmetadata')
  }
  async play() {
    this.plays.push(this.src)
    this.paused = false
    this.ended = false
    this.fire('play')
  }
  pause() {
    if (this.paused) return
    this.paused = true
    this.fire('pause')
  }
  finish() {
    this.currentTime = this.duration
    this.ended = true
    this.pause()
    this.fire('ended')
  }
}

function setup(t) {
  const original = new Map()
  function replace(name, value) {
    original.set(name, Object.getOwnPropertyDescriptor(globalThis, name))
    Object.defineProperty(globalThis, name, { configurable: true, value })
  }
  const frames = new Map()
  let sequence = 0
  replace('requestAnimationFrame', fn => {
    frames.set(++sequence, fn)
    return sequence
  })
  replace('cancelAnimationFrame', id => frames.delete(id))
  const tick = () => {
    const callbacks = [...frames.values()]
    frames.clear()
    for (const callback of callbacks) callback()
  }
  const players = []
  replace('document', {
    createElement(tag) {
      const element = new Element(tag)
      if (tag === 'video') players.push(element)
      return element
    },
    createElementNS: (_, name) => new Element(name),
  })
  replace('ResizeObserver', class { observe() {} disconnect() {} })
  replace('MutationObserver', class { observe() {} disconnect() {} })
  replace('Option', class { constructor(text, value) { this.textContent = text; this.value = value } })
  const timeline = new Element()
  timeline.append(new Element('div', 'tl-ruler'), new Element('div', 'tl-overview-window'))
  const keys = [1, 150, 186, 222, 246, 278, 330, 450]
  const doc = {
    id: 'review', end: 450, frame: 1, fps: 30, autoVideo: false,
    aiKeys: keys.map(frame => ({ frame, prompt: 'pose', state: 'completed', url: 'key-' + frame })),
    aiVideos: keys.slice(1).map((end, i) => ({
      start: keys[i], end, mode: 'minimax', url: 'clip-' + i, state: 'completed', sourceFps: 24,
    })),
  }
  let submissions = 0
  const generate = () => { submissions++ }
  const seek = frame => { doc.frame = frame; ui.update() }
  const ui = createAITimeline({
    getDoc: () => doc, timeline, seek, generateVideo: generate, retry: generate, setPrompt: generate,
  })
  t.after(() => {
    ui.dispose()
    assert.equal(submissions, 0)
    assert.equal(doc.autoVideo, false)
    assert.equal(frames.size, 0)
    for (const [name, value] of original) {
      if (value) Object.defineProperty(globalThis, name, value)
      else delete globalThis[name]
    }
  })
  return {
    doc, ui, seek, tick, keys, players, active: () => players.find(v => !v.hidden),
    element: name => timeline.querySelector('.rat-' + name),
  }
}

function addMaster(doc) {
  doc.aiKeys.forEach((key, i) => { key.digest = 'still-' + i })
  doc.aiVideos.forEach((clip, i) => { clip.digest = 'video-' + i })
  doc.aiMaster = {
    url: '/scene/api/assets/' + 'a1'.repeat(32),
    sourceFps: 30, start: 1, end: 450, fps: 30,
    keyDigests: doc.aiKeys.map(key => key.digest),
    clipDigests: doc.aiVideos.map(clip => clip.digest),
  }
  return doc.aiMaster
}

function addAlternate(doc) {
  const master = addMaster(doc)
  master.name = 'Locked orbit'
  master.kind = 'locked-orbit'
  master.previous = {
    name: 'MiniMax', url: '/scene/api/assets/' + 'b2'.repeat(32),
    fps: 30, sourceFps: 30, start: 1, end: 450
  }
  for (const clip of doc.aiVideos) clip.mode = 'locked-orbit'
  return master
}

test('the monitor plays seven adjacent H3 clips, retimed to exact scene intervals without approvals or generation', t => {
  const { doc, keys, element, players, active, tick } = setup(t)
  assert.equal(element('controls').hidden, false)
  assert.equal(element('render').hidden, true)
  element('play').fire('click')
  for (let i = 0; i < 7; i++) {
    const video = active()
    assert.equal(video.src, 'clip-' + i)
    assert.equal(video.paused, false)
    assert.equal(doc.frame, keys[i])
    if (i < 6) {
      const next = players.find(v => v !== video)
      assert.equal(next.src, 'clip-' + (i + 1))
      next.metadata()
    }
    if (!Number.isFinite(video.duration)) video.metadata()
    const length = keys[i + 1] - keys[i]
    assert.ok(Math.abs(video.duration / video.playbackRate - length / 30) < 1e-8)
    video.currentTime = video.duration / 2
    tick()
    assert.equal(doc.frame, Math.round(keys[i] + length / 2))
    video.finish()
  }
  assert.equal(doc.frame, 450)
  assert.equal(players.flatMap(player => player.plays).length, 7)
  assert.equal(active().paused, true)
  assert.equal(element('time').textContent, '450')
  element('play-all').fire('click')
  assert.equal(doc.frame, 1)
  assert.equal(active().src, 'clip-0')
})

test('manual scrub to the exact end pins the clip, never auto-advances and ignores late ended events', t => {
  const { doc, seek, players, active, element } = setup(t)
  const scrub = element('scrub')
  scrub.value = '1'
  scrub.fire('input')
  const first = active()
  assert.equal(first.src, 'clip-0')
  assert.equal(doc.frame, 150)
  first.metadata()
  assert.ok(first.currentTime < first.duration && first.currentTime > first.duration - .045)
  first.finish()
  assert.equal(active().src, 'clip-0')
  assert.equal(element('controls').hidden, false)
  assert.equal(players.flatMap(player => player.plays).length, 0)
  scrub.value = '.5'
  scrub.fire('input')
  assert.equal(doc.frame, 76)
  assert.equal(first.currentTime, first.duration / 2)
  element('play').fire('click')
  seek(222)
  first.finish()
  assert.equal(doc.frame, 222)
  assert.equal(players.flatMap(player => player.plays).length, 1)
  element('play').fire('click')
  assert.equal(active().src, 'clip-3')
})

test('external timeline seeks and scene switches dispose prebuffer state, and gaps never trigger jobs', t => {
  const { doc, ui, seek, players, active, element } = setup(t)
  doc.aiVideos.splice(1, 1)
  ui.update()
  element('play').fire('click')
  const first = active()
  first.metadata()
  first.finish()
  assert.equal(doc.frame, 150)
  assert.equal(first.paused, true)
  assert.equal(players.flatMap(player => player.plays).length, 1)
  seek(224)
  const clip = active()
  clip.metadata()
  element('play').fire('click')
  assert.equal(clip.paused, false)
  doc.id = 'other'
  doc.frame = 1
  doc.aiVideos = []
  ui.update()
  assert.equal(players.every(player => !player.src && player.paused), true)
  clip.finish()
  assert.equal(doc.frame, 1)
  assert.equal(element('play-all').hidden, true)
})

test('a valid mastered take starts only on Play all and keeps the soundtrack at native speed through frame 450', t => {
  const { doc, ui, players, active, tick, element } = setup(t)
  const master = addMaster(doc)
  ui.update()
  assert.equal(players.every(video => video.plays.length === 0 && !video.src), true)
  element('play-all').fire('click')
  const movie = active()
  assert.equal(movie.src, master.url)
  assert.equal(movie.muted, false)
  assert.equal(movie.paused, false)
  movie.metadata(15)
  assert.equal(movie.playbackRate, 1)
  for (const f of [1, 149, 150, 186, 222, 246, 278, 330, 449, 450]) {
    movie.currentTime = (f - 1) / 30
    tick()
    assert.equal(doc.frame, f)
    assert.equal(active(), movie)
    assert.equal(movie.paused, false)
  }
  movie.currentTime = 14.9999
  tick()
  assert.equal(doc.frame, 450)
  movie.finish()
  assert.equal(doc.frame, 450)
  assert.equal(element('time').textContent, '450')
  assert.equal(movie.paused, true)
  assert.deepEqual(players.flatMap(video => video.plays), [master.url])
})

test('master seeks snap to sample timestamps and explicit segment selection restores clip timing', t => {
  const { doc, ui, active, element, seek } = setup(t)
  const master = addMaster(doc)
  ui.update()
  element('play-all').fire('click')
  const movie = active()
  movie.metadata(15)
  element('play').fire('click')
  for (const f of [222, 246, 1, 450]) {
    seek(f)
    assert.equal(active().src, master.url)
    assert.equal(movie.currentTime, (f - 1) / 30)
  }
  const scrub = element('scrub')
  scrub.value = '0.5'
  scrub.fire('input')
  assert.equal(doc.frame, 226)
  assert.equal(movie.currentTime, 225 / 30)
  scrub.value = '1'
  scrub.fire('input')
  assert.equal(movie.currentTime, 449 / 30)
  assert.equal(movie.paused, true)
  const lane = element('videos')
  lane.closest = () => lane.children.find(node => node.dataset.clip === '246–278')
  lane.fire('click', { clientX: 14 + 2 * (250 - 1) })
  assert.equal(active().src, 'clip-4')
  assert.equal(active().muted, true)
  active().metadata()
  assert.ok(Math.abs(active().playbackRate - (124 / 24) * 30 / 32) < .00001)
})

test('malformed, stale or incomplete master manifests fall back to the original segments', t => {
  const { doc, ui, active, element } = setup(t)
  addMaster(doc)
  const saved = structuredClone(doc)
  const invalidations = [
    d => { d.aiMaster.url = 'https://outside.invalid/movie.mp4' },
    d => { d.aiMaster.url = '/scene/api/assets/' + 'z'.repeat(64) },
    d => { d.aiMaster.end = 449 },
    d => { d.aiMaster.start = 2 },
    d => { d.aiMaster.sourceFps = 24 },
    d => { d.fps = 25 },
    d => { d.aiMaster.keyDigests.pop() },
    d => { d.aiMaster.clipDigests.reverse() },
    d => { d.aiVideos[4].digest = 'newer-video' },
    d => { d.aiKeys[5].digest = 'newer-key' },
    d => { d.aiVideos[3].state = 'pending' },
    d => { d.aiKeys[6].state = 'error' },
    d => { d.aiVideos[2].end++ },
    d => { d.aiKeys[6].frame-- },
    d => { d.aiVideos[3].signature = { fps: 24 } },
    d => { d.aiVideos[2].firstUrl = 'obsolete-image' },
    d => { d.aiVideos[1].signature = { a: 'obsolete-source' } },
    d => { d.aiVideos.push({ start: 10, end: 15, state: 'idle' }) },
  ]
  for (const [i, change] of invalidations.entries()) {
    Object.assign(doc, structuredClone(saved), { id: 'case-' + i })
    change(doc)
    ui.update()
    element('play-all').fire('click')
    assert.equal(active().src, 'clip-0', 'case ' + i)
    assert.equal(active().muted, true)
  }
})

test('master invalidates in place on edit and falls back if media metadata or decoding fails', t => {
  const { doc, ui, active, element } = setup(t)
  const master = addMaster(doc)
  ui.update()
  element('play-all').fire('click')
  active().metadata(12)
  assert.equal(active().src, 'clip-0')
  element('play-all').fire('click')
  assert.equal(active().src, master.url)
  active().fire('error')
  assert.equal(active().src, 'clip-0')
  element('play-all').fire('click')
  const movie = active()
  movie.metadata(15)
  doc.aiKeys[3].digest = 'updated'
  ui.update()
  assert.equal(movie.paused, true)
  assert.equal(active(), undefined)
  assert.equal(element('image').src, 'key-1')
})

test('A/B uses the same sample while paused, plays the chosen film with sound and preserves the edit', t => {
  const { doc, ui, active, element, seek, players } = setup(t)
  const primary = addAlternate(doc)
  const saved = JSON.stringify(doc.aiMaster)
  ui.update()
  assert.equal(element('cut').hidden, false)
  assert.equal(element('cut-letter').textContent, 'A')
  assert.equal(element('cut-title').textContent, 'Locked orbit')
  assert.match(element('cut').title, /Switch to MiniMax/)
  assert.ok(players.every(player => !player.src && player.paused))
  assert.equal(element('videos').children.length, 7)
  for (const bar of element('videos').children) {
    assert.match(bar.querySelector('.rat-caption').textContent, /^Locked orbit/)
    assert.match(bar.title, /^Locked orbit/)
  }
  seek(246)
  element('cut').fire('click')
  const oldCut = active()
  assert.equal(oldCut.src, primary.previous.url)
  assert.equal(element('cut-letter').textContent, 'B')
  assert.equal(element('cut-title').textContent, 'MiniMax')
  oldCut.metadata(15)
  assert.equal(oldCut.paused, true)
  assert.equal(oldCut.currentTime, 245 / 30)
  assert.equal(doc.frame, 246)
  element('play-all').fire('click')
  assert.equal(doc.frame, 1)
  assert.equal(active().src, primary.previous.url)
  assert.equal(active().muted, false)
  assert.equal(active().playbackRate, 1)
  assert.equal(active().currentTime, 0)
  assert.equal(JSON.stringify(doc.aiMaster), saved)
})

test('switching cuts in playback reuses the warm buffer without losing the scene time or audio', t => {
  const { doc, ui, active, element, players, tick } = setup(t)
  const primary = addAlternate(doc)
  ui.update()
  element('play-all').fire('click')
  const first = active()
  first.metadata(15)
  const other = players.find(player => player !== first)
  assert.equal(other.src, primary.previous.url)
  other.metadata(15)
  first.currentTime = 221 / 30
  tick()
  assert.equal(doc.frame, 222)
  element('cut').fire('click')
  assert.equal(active(), other)
  assert.equal(active().paused, false)
  assert.equal(active().muted, false)
  assert.equal(active().playbackRate, 1)
  assert.equal(active().currentTime, 221 / 30)
  assert.equal(first.paused, true)
  other.currentTime = 277 / 30
  tick()
  element('cut').fire('click')
  assert.equal(active().src, primary.url)
  assert.equal(active().currentTime, 277 / 30)
  assert.equal(active().paused, false)
  assert.equal(doc.frame, 278)
  active().finish()
  assert.equal(doc.frame, 450)
  assert.equal(active().paused, true)
})

test('only a complete current manifest with a distinct compatible alternate exposes A/B', t => {
  const { doc, ui, active, element } = setup(t)
  const primary = addAlternate(doc)
  const valid = structuredClone(primary.previous)
  for (const override of [
    { start: 2 }, { end: 449 }, { fps: 60 }, { sourceFps: 24 }, { state: 'pending' },
    { error: 'missing' }, { url: primary.url }, { url: '/scene/api/assets/not-a-hash' },
    { url: 'https://untrusted.invalid/example.mp4' },
  ]) {
    primary.previous = { ...valid, ...override }
    ui.update()
    assert.equal(element('cut').hidden, true)
    element('play-all').fire('click')
    assert.equal(active().src, primary.url)
    element('play').fire('click')
  }
  primary.previous = valid
  ui.update()
  element('cut').fire('click')
  assert.equal(active().src, valid.url)
  doc.aiVideos[2].digest = 'revised'
  ui.update()
  assert.equal(element('cut').hidden, true)
  element('play-all').fire('click')
  assert.equal(active().src, 'clip-0')
})

test('a prebuffered alternate of the wrong duration returns to the primary cut on the same frame', t => {
  const { doc, ui, active, element, players, tick } = setup(t)
  const primary = addAlternate(doc)
  ui.update()
  element('play-all').fire('click')
  active().metadata(15)
  players.find(video => video.hidden).metadata(14)
  active().currentTime = 221 / 30
  tick()
  element('cut').fire('click')
  assert.equal(element('cut').hidden, true)
  assert.equal(active().src, primary.url)
  assert.equal(active().paused, false)
  active().metadata(15)
  assert.equal(active().currentTime, 221 / 30)
  assert.equal(doc.frame, 222)
})

test('switching between paused films never backs up one frame on a truncated microsecond clock',t=>{
  const {doc,ui,active,element,players,seek}=setup(t)
  addAlternate(doc)
  ui.update()
  element('play-all').fire('click')
  for(const p of players)p.metadata(15)
  element('play').fire('click')
  seek(270)
  for(let i=0;i<6;i++){
    active().currentTime=8.966666
    element('cut').fire('click')
    assert.equal(doc.frame,270)
    assert.ok(Math.abs(active().currentTime-269/30)<.00001)
  }
})
