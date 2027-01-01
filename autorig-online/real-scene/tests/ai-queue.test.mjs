import assert from 'node:assert/strict'
import test from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { createAIQueue } from '../src/ai-queue.js'

const frame = (n, prompt = 'soft morning light') => ({ frame: n, prompt, seed: 42 })
const scene = (...keys) => ({ id: crypto.randomUUID(), fps: 30, aiKeys: keys })
const buffers = () => ({ rgb: new Blob(['color']), depth: new Blob(['depth']) })

function deferred() {
  let resolve
  const promise = new Promise(done => { resolve = done })
  return { promise, resolve }
}

async function until(test, timeout = 1600) {
  const deadline = Date.now() + timeout
  while (!test()) {
    if (Date.now() > deadline) throw new Error('Timed out waiting for queue state.')
    await wait(3)
  }
}

function fixture(t, options = {}) {
  const calls = { capture: [], still: [], video: [], status: [], change: [] }
  const queue = createAIQueue({
    debounceMs: 25, pollMs: 8, ...options,
    capture: async n => {
      calls.capture.push(n)
      return options.capture ? options.capture(n) : buffers()
    },
    changed: key => calls.change.push([key.frame ?? key.start, key.state]),
    render: {
      async submitStill(data) {
        calls.still.push(data)
        return options.still ? options.still(data) : { id: 'image-' + calls.still.length }
      },
      async submitVideo(data) {
        calls.video.push(data)
        return { id: 'video-' + calls.video.length }
      },
      async taskStatus(id, { signal }) {
        calls.status.push(id)
        return options.status ? options.status(id, signal) : { state: 'completed', url: '/renders/' + id }
      }
    }
  })
  t.after(() => queue.dispose())
  return { queue, calls }
}

test('debounces inputs, flushes immediately and never submits an empty prompt', async t => {
  const { queue, calls } = fixture(t)
  const key = frame(30, ' ')
  queue.attach(scene(key))
  queue.schedule(30, 'old')
  await queue.flush(30, 'old')
  await wait(40)
  assert.equal(calls.still.length, 0)
  key.prompt = 'image A'
  queue.schedule(30, 1)
  queue.schedule(30, 2)
  queue.schedule(30, 3)
  assert.equal(key.state, 'scheduled')
  assert.equal(calls.capture.length, 0)
  await until(() => key.state === 'completed')
  assert.equal(key.signature, 3)
  assert.equal(calls.still.length, 1)
  assert.equal(calls.still[0].prompt, 'image A')
  assert.ok(calls.still[0].depth instanceof Blob)
  assert.ok(calls.still[0].rgb instanceof Blob)
  key.prompt = 'image B'
  queue.schedule(30, 4)
  await queue.flush(30, 4)
  assert.equal(key.state, 'pending')
  assert.equal(key.previousUrl, '/renders/image-1')
  await until(() => key.state === 'completed')
  await wait(30)
  assert.equal(calls.still.length, 2)
  queue.schedule(30, 5)
  key.prompt = ''
  queue.schedule(30, 6)
  await wait(30)
  assert.equal(key.state, 'idle')
  assert.equal(calls.still.length, 2)
})

test('equal content across frames shares a single capture, submission, poll, and cached result', async t => {
  const { queue, calls } = fixture(t)
  const a = frame(1), b = frame(20)
  const doc = scene(a, b)
  queue.attach(doc)
  await Promise.all([queue.flush(1, { x: 1, camera: { y: 2, z: 3 } }),
    queue.flush(20, { camera: { z: 3, y: 2 }, x: 1 })])
  await until(() => a.state === 'completed' && b.state === 'completed')
  assert.equal(a.digest, b.digest)
  assert.match(a.digest, /^[0-9a-f]{64}$/)
  assert.equal(a.url, b.url)
  assert.equal(calls.capture.length, 1)
  assert.equal(calls.still.length, 1)
  assert.equal(calls.status.length, 1)
  a.prompt = 'changed'
  await queue.flush(1, a.signature)
  await until(() => a.state === 'completed')
  const saved = JSON.parse(JSON.stringify(doc))
  queue.attach(saved)
  saved.aiKeys[0].prompt = b.prompt
  await queue.flush(1, b.signature)
  assert.equal(saved.aiKeys[0].url, b.url)
  assert.equal(calls.still.length, 2)
})

test('in-flight captures serialize and obsolete captures cannot dispatch or affect another frame', async t => {
  const gate = deferred()
  let capturing = 0, peak = 0
  const { queue, calls } = fixture(t, {
    async capture(n) {
      peak = Math.max(++capturing, peak)
      if (n === 1) await gate.promise
      capturing--
      return buffers()
    }
  })
  const a = frame(1), b = frame(3)
  queue.attach(scene(a, b))
  const old = queue.flush(1, 1)
  await until(() => calls.capture.length > 0)
  const other = queue.flush(3, 2)
  a.prompt = 'new'
  const latest = queue.flush(1, 3)
  gate.resolve()
  await Promise.all([old, other, latest])
  await until(() => a.state === 'completed' && b.state === 'completed')
  assert.equal(peak, 1)
  assert.equal(calls.still.length, 2)
  assert.notEqual(a.url, b.url)
  assert.equal(a.signature, 3)
})

test('removing or editing one key discards its late result but leaves peers running', async t => {
  const gate = deferred()
  const { queue, calls } = fixture(t, {
    status: async id => id === 'image-1' ? gate.promise : { state: 'completed', url: '/' + id }
  })
  const a = frame(1), b = frame(2), doc = scene(a, b)
  queue.attach(doc)
  await queue.flush(1, 'old')
  await queue.flush(2, 'peer')
  await until(() => calls.status.includes('image-1'))
  await queue.flush(1, 'new')
  gate.resolve({ state: 'completed', url: '/obsolete' })
  await until(() => a.state === 'completed' && b.state === 'completed')
  assert.equal(a.url, '/image-3')
  assert.equal(b.url, '/image-2')
  await queue.flush(1, 'being deleted')
  doc.aiKeys.splice(0, 1)
  queue.cancel(1)
  await wait(30)
  assert.equal(calls.status.includes('image-4'), false)
})

test('switching scenes discards stale responses, then resumes persisted pending IDs without resubmitting', async t => {
  const gate = deferred()
  let block = true
  const { queue, calls } = fixture(t, {
    status: async id => block ? gate.promise : { state: 'completed', url: '/' + id }
  })
  const oldScene = scene(frame(1), frame(2))
  queue.attach(oldScene)
  await queue.flush(1, 'A')
  await queue.flush(2, 'B')
  await until(() => calls.status.length === 2)
  const saved = JSON.parse(JSON.stringify(oldScene))
  const nextScene = scene(frame(1))
  queue.attach(nextScene)
  const previousCount = calls.change.length
  gate.resolve({ state: 'completed', url: '/old' })
  await wait(25)
  assert.equal(calls.change.length, previousCount)
  assert.equal(nextScene.aiKeys[0].url, undefined)
  assert.equal(oldScene.aiKeys[0].state, 'pending')
  block = false
  queue.attach(saved)
  await until(() => saved.aiKeys.every(key => key.state === 'completed'))
  assert.deepEqual(saved.aiKeys.map(key => key.url), ['/image-1', '/image-2'])
  assert.equal(calls.still.length, 2)
  await queue.flush(1, 'A')
  assert.equal(calls.still.length, 2)
})

test('video requires two completed endpoint URLs, preserves precise duration and deduplicates driver bytes', async t => {
  const { queue, calls } = fixture(t)
  const doc = scene(frame(1), frame(150))
  queue.attach(doc)
  const options = { start: 1, end: 150, prompt: 'slow tilt', mode: 'control', signature: { shot: 1 }, seed: 8 }
  await queue.video(options)
  assert.equal(doc.aiVideos[0].state, 'error')
  assert.equal(calls.video.length, 0)
  Object.assign(doc.aiKeys[0], { state: 'completed', url: '/head' })
  Object.assign(doc.aiKeys[1], { state: 'completed', url: '/kneel' })
  await queue.video({ ...options, driver: new Blob(['guide']) })
  const key = doc.aiVideos[0]
  await until(() => key.state === 'completed')
  assert.equal(calls.video[0].seconds, 149 / 30)
  assert.equal(calls.video[0].firstUrl, '/head')
  assert.equal(calls.video[0].lastUrl, '/kneel')
  assert.equal(calls.video[0].mode, 'control')
  assert.equal(calls.video[0].seed, 8)
  assert.equal(await calls.video[0].driver.text(), 'guide')
  assert.equal(key.driver, undefined)
  await queue.video({ ...options, driver: new Blob(['guide']) })
  assert.equal(calls.video.length, 1)
  await queue.video({ ...options, driver: new Blob(['guide B']) })
  assert.equal(calls.video.length, 2)
  assert.equal(key.previousUrl, '/renders/video-1')
  queue.cancel(key)
  assert.equal(key.state, 'idle')
  assert.equal(key.taskId, null)
})

test('retry resumes a timed-out task without a second submit and rerenders explicit terminal errors', async t => {
  let outcome = 'pending'
  const { queue, calls } = fixture(t, {
    maxPolls: 2,
    status: async () => ({ state: outcome, url: outcome === 'completed' ? '/done' : undefined, error: 'declined' })
  })
  const key = frame(12)
  queue.attach(scene(key))
  await queue.flush(12, 'input')
  await until(() => key.state === 'error')
  assert.equal(key.taskId, 'image-1')
  outcome = 'error'
  await queue.retry(12)
  await until(() => key.state === 'error')
  assert.equal(calls.still.length, 1)
  assert.equal(key.taskId, null)
  outcome = 'completed'
  await queue.retry(12)
  await until(() => key.state === 'completed')
  assert.equal(calls.still.length, 2)
  assert.equal(key.url, '/done')
})

test('same-document refresh preserves active work and cloned scenes cannot adopt a pending task', async t => {
  const gate = deferred()
  const { queue, calls } = fixture(t, { still: () => gate.promise })
  const doc = scene(frame(1))
  queue.attach(doc)
  const pending = queue.flush(1, { camera: [1, 2, 3] })
  await until(() => calls.still.length > 0)
  queue.attach(doc)
  gate.resolve({ id: 'received' })
  await pending
  assert.equal(calls.still.length, 1)
  assert.equal(doc.aiKeys[0].taskId, 'received')
  const duplicate = JSON.parse(JSON.stringify(doc))
  duplicate.id = crypto.randomUUID()
  queue.attach(duplicate)
  await wait(25)
  assert.equal(duplicate.aiKeys[0].state, 'idle')
  assert.equal(duplicate.aiKeys[0].taskId, null)
  assert.equal(calls.status.length, 0)
  queue.attach(doc)
  await until(() => doc.aiKeys[0].state === 'completed')
  assert.equal(doc.aiKeys[0].url, '/renders/received')
})

test('a shared in-flight task survives cancelling one subscriber', async t => {
  const { queue, calls } = fixture(t)
  const a = frame(2), b = frame(17)
  queue.attach(scene(a, b))
  await Promise.all([queue.flush(2, 'shared'), queue.flush(17, 'shared')])
  queue.cancel(2)
  await until(() => b.state === 'completed')
  assert.equal(a.state, 'idle')
  assert.equal(a.url, '')
  assert.equal(calls.still.length, 1)
  assert.equal(calls.status.length, 1)
})

test('the queue snapshots mutable signatures and restores unsaved task IDs from this tab only', async t => {
  const store = new Map()
  const old = Object.getOwnPropertyDescriptor(globalThis, 'sessionStorage')
  Object.defineProperty(globalThis, 'sessionStorage', {
    configurable: true,
    value: { getItem: key => store.get(key), setItem: (key, entry) => store.set(key, entry) }
  })
  t.after(() => {
    if (old) Object.defineProperty(globalThis, 'sessionStorage', old)
    else delete globalThis.sessionStorage
  })
  const first = fixture(t)
  const doc = scene(frame(10))
  const signature = { lights: [1, 2, 3] }
  first.queue.attach(doc)
  const request = first.queue.flush(10, signature)
  signature.lights[0] = 900
  await request
  assert.equal(doc.aiKeys[0].signature.lights[0], 1)
  first.queue.dispose()
  const recovered = fixture(t)
  const earlierSnapshot = { ...scene(frame(10)), id: doc.id }
  recovered.queue.attach(earlierSnapshot)
  await recovered.queue.flush(10, { lights: [1, 2, 3] })
  await until(() => earlierSnapshot.aiKeys[0].state === 'completed')
  assert.equal(recovered.calls.still.length, 0)
  assert.deepEqual(recovered.calls.status, ['image-1'])
  assert.equal(earlierSnapshot.aiKeys[0].url, '/renders/image-1')
  const other = scene(frame(10))
  recovered.queue.attach(other)
  await recovered.queue.flush(10, { lights: [1, 2, 3] })
  assert.equal(recovered.calls.still.length, 1)
})

test('changing queue position and progress on the same worker update the key and release its old metrics when ready',async t=>{
  const doc=scene(frame(22))
  const phases=[{state:'pending',farm:{position:8}},{state:'pending',farm:{position:5}},
    {state:'rendering',farm:{worker:'f5',progress:.1}},{state:'rendering',farm:{worker:'f5',progress:.7}},
    {state:'completed',url:'new-result'}]
  const observed=[]
  const {queue}=fixture(t,{status:async()=>{
    observed.push(doc.aiKeys[0].farm)
    return phases.shift()
  }})
  queue.attach(doc)
  await queue.flush(22,{lens:105})
  await until(()=>doc.aiKeys[0].state==='completed')
  assert.deepEqual(observed,[undefined,{position:8},{position:5},{worker:'f5',progress:.1},{worker:'f5',progress:.7}])
  assert.equal(doc.aiKeys[0].farm,undefined)
  assert.equal(doc.aiKeys[0].url,'new-result')
})
