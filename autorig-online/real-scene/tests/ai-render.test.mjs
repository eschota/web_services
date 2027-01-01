import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'

const task = '426ebc75-cf4d-48fa-9056-fdbade118474'
const still = 'https://autorig.online/renderfin/render/default_user/photo.png'
const end = 'https://autorig.online/renderfin/render/default_user/final.png'
const clip = 'https://autorig.online/renderfin/render/default_user/clip.mp4'
const reference = (number, ext = 'png') =>
  'https://autorig.online/renderfin/render/real-scene/' + String(number).padStart(48, 'a') + '.' + ext
const png = value => new Blob([value], { type: 'image/png' })
const driver = new Blob(['motion'], { type: 'video/mp4' })
let instance = 0

async function fixture(t, responses = []) {
  const api = await import('../src/ai-render.js?case=' + ++instance)
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000000 })
  const calls = []
  t.mock.method(globalThis, 'fetch', async (path, options) => {
    assert.equal(options.mode, 'same-origin')
    assert.equal(options.credentials, 'same-origin')
    const body = typeof options.body === 'string' ? JSON.parse(options.body) : options.body
    calls.push({ path, body, method: options.method || 'GET', time: Date.now() })
    assert.ok(responses.length, 'Unexpected request to ' + path)
    const result = responses.shift()
    if (result instanceof Error) throw result
    if (typeof result === 'function') return result()
    return Response.json(result.data ?? result, { status: result.http ?? 200 })
  })
  // All network calls are mocked. Drive the queue clock until this operation settles.
  async function run(promise) {
    let result
    promise.then(value => { result = { value } }, error => { result = { error } })
    for (let tick = 0; tick < 100; tick++) {
      await setImmediate()
      if (result) break
      t.mock.timers.tick(100)
    }
    assert.ok(result, 'Queue did not settle')
    if (result.error) throw result.error
    return result.value
  }
  return { ...api, calls, run }
}

test('Qwen edit sends separate RGB and Z-depth references and keeps the input prompt', async t => {
  const rgb = png('color')
  const depth = png('depth')
  const api = await fixture(t, [
    { url: reference(1) }, { url: reference(2) },
    { task_id_string: task, status_string: 'pending', image_url_string: still },
    { task_id_string: task, status_string: 'completed' },
  ])
  const result = await api.run(api.submitStill({ rgb, depth, seed: 804, prompt: 'Warm candle light.' }))
  assert.deepEqual(result, { id: task })
  assert.deepEqual(api.calls.map(call => call.path), ['/scene/api/references', '/scene/api/references', '/api/qwen-image'])
  assert.equal(api.calls[0].body, rgb)
  assert.equal(api.calls[1].body, depth)
  const body = api.calls[2].body
  assert.equal(body.mode, 'edit')
  assert.equal(body.image_url, reference(1))
  assert.deepEqual(body.reference_image_urls, [reference(2)])
  assert.match(body.prompt, /Z-depth/)
  assert.match(body.prompt, /clothing/)
  assert.match(body.prompt, /Warm candle light/)
  assert.equal(body.prompt_translate, false)
  assert.equal(body.seed, 804)
  assert.deepEqual([body.width, body.height, body.wait_seconds], [1280, 720, 0])
  assert.deepEqual(await api.run(api.taskStatus(result.id)), { state: 'completed', url: still })
})

test('five-second LTX and H3 transitions specify both endpoints and the correct family', async t => {
  const api = await fixture(t, [{ task_id_string: task }, { task_id_string: task }])
  const params = { firstUrl: still, lastUrl: end, seed: 42, seconds: 5, prompt: 'Kneel slowly.' }
  await api.run(Promise.all(['ltx', 'minimax'].map(mode => api.submitVideo({ ...params, mode }))))
  assert.ok(api.calls[1].time - api.calls[0].time > 1000)
  for (const { path, body } of api.calls) {
    assert.equal(path, '/api/video')
    assert.equal(body.image_url, still)
    assert.equal(body.image_url_end, end)
    assert.equal(body.seed, 42)
    assert.equal(body.prompt, params.prompt)
    assert.equal(body.prompt_translate, false)
    assert.equal(body.fps, 24)
    assert.equal(body.wait_seconds, 0)
    assert.ok(!body.control_video_url)
  }
  assert.equal(api.calls[0].body.checkpoint, 'ltx10eros_v14_2989669.safetensors')
  assert.equal(api.calls[0].body.frame_count, 121)
  assert.equal(api.calls[1].body.checkpoint, 'h3ErosMax_beta5_3185144.safetensors')
  assert.equal(api.calls[1].body.frame_count, 124)
})

test('driving video follows LTX control semantics and duration limits', async t => {
  const api = await fixture(t, [
    { url: reference(3, 'mp4') }, { task_id_string: task },
    { task_id_string: task }, { task_id_string: task },
  ])
  await api.run(api.submitVideo({ firstUrl: still, lastUrl: end, mode: 'control', seconds: 15, driver }))
  assert.equal(api.calls[0].body, driver)
  const body = api.calls[1].body
  assert.equal(body.control_video_url, reference(3, 'mp4'))
  assert.equal(body.control_channel, 'depth')
  assert.equal(body.control_strength, .89)
  assert.ok(!body.image_url_end)
  assert.deepEqual([body.width, body.height, body.fps, body.frame_count], [512, 288, 24, 361])
  for (const mode of ['ltx', 'minimax']) {
    await api.run(api.submitVideo({ firstUrl: still, lastUrl: end, mode, seconds: 90 }))
  }
  assert.deepEqual(api.calls.slice(2).map(call => call.body.frame_count), [393, 362])
})

test('queue and render-status retain pending jobs and expose only finished URLs', async t => {
  const api = await fixture(t, [
    { status_string: 'queued', output_url_string: clip },
    { status_string: 'rendering' },
    { status_string: 'completed', video_url_string: clip },
    { status_string: 'cancelled', error_string: 'User cancelled.' },
    { status_string: 'failed', error_string: 'Worker rejected input.' },
    { status_string: 'completed' },
    { http: 404, data: { detail: 'Not found' } },
    { http: 503, data: { detail: { message_string: 'Retry later.' } } },
  ])
  const query = () => api.run(api.taskStatus(task))
  assert.deepEqual(await query(), { state: 'pending' })
  assert.deepEqual(await query(), { state: 'rendering' })
  assert.deepEqual(await query(), { state: 'completed', url: clip })
  assert.deepEqual(await query(), { state: 'error', error: 'User cancelled.' })
  assert.deepEqual(await query(), { state: 'error', error: 'Worker rejected input.' })
  assert.equal((await query()).state, 'error')
  assert.equal((await query()).state, 'error')
  await assert.rejects(query(), { status: 503, message: 'Retry later.' })
  for (const call of api.calls) {
    assert.equal(call.path, '/api/ai/render-status/' + task)
    assert.equal(call.method, 'GET')
  }
})

test('cancellation while queued removes pending work and a failed request does not stall others', async t => {
  let release
  const held = new Promise(resolve => { release = resolve })
  const api = await fixture(t, [() => held, { status_string: 'rendering' }])
  const first = api.taskStatus(task)
  const controller = new AbortController()
  const skipped = api.taskStatus(task, { signal: controller.signal })
  const next = api.taskStatus(task)
  await setImmediate()
  assert.equal(api.calls.length, 1)
  controller.abort()
  await assert.rejects(skipped, { name: 'AbortError' })
  release(Response.json({ detail: 'Slow worker' }, { status: 429 }))
  await assert.rejects(first, { status: 429 })
  assert.deepEqual(await api.run(next), { state: 'rendering' })
  assert.equal(api.calls.length, 2)
  assert.ok(api.calls[1].time - api.calls[0].time > 1000)
})

test('invalid inputs are refused before upload and foreign media cannot enter the farm', async t => {
  const api = await fixture(t, [{ url: 'https://other.invalid/image.png' }])
  await assert.rejects(api.submitStill({ rgb: png('x'), depth: null }), /Depth/)
  await assert.rejects(api.submitVideo({ firstUrl: still, mode: 'control' }), /Driving/)
  await assert.rejects(api.submitVideo({ firstUrl: still, lastUrl: end, mode: 'external' }), /engine/)
  await assert.rejects(api.submitVideo({ firstUrl: 'javascript:alert(0)', lastUrl: end }), /URL/)
  await assert.rejects(api.taskStatus('../foo'), /task ID/)
  assert.equal(api.calls.length, 0)
  await assert.rejects(api.run(api.submitStill({ rgb: png('x'), depth: png('z') })), /URL/)
  assert.equal(api.calls.length, 1)
})

test('a short automatic interval stays on MiniMax H3',async t=>{
  const api=await fixture(t,[{task_id_string:task}])
  await api.run(api.submitVideo({firstUrl:still,lastUrl:end,seed:42,seconds:1.066666,prompt:'Flying kick'}))
  assert.equal(api.calls[0].body.checkpoint,'h3ErosMax_beta5_3185144.safetensors')
  assert.equal(api.calls[0].body.frame_count,124)
  assert.equal(api.calls[0].body.image_url_end,end)
})

test('the scene portrait is the second Qwen reference and only the last input is depth',async t=>{
  const api=await fixture(t,[{url:reference(1)},{url:reference(2)},{url:reference(3)},{task_id_string:task}])
  const scenePrompt='A real stone cathedral, one adult in an opaque black leather stunt suit.'
  await api.run(api.submitStill({rgb:png('rgb'),depth:png('depth'),portrait:png('portrait'),scenePrompt,prompt:'Kick as the camera crosses the nave.'}))
  const body=api.calls.at(-1).body
  assert.equal(body.image_url,reference(1))
  assert.deepEqual(body.reference_image_urls,[reference(2),reference(3)])
  assert.match(body.prompt,/<image2> supplies facial identity/)
  assert.match(body.prompt,/<image3> is the Z-depth/)
  assert.ok(body.prompt.includes(scenePrompt))
  assert.match(body.prompt,/camera crosses the nave/)
  assert.match(body.system_prompt,/cinematographer/)
})

