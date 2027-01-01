import test from 'node:test'
import assert from 'node:assert/strict'
import { attachNodesBridge } from '../deploy/nodes-bridge.js'
import { cinemaSystem, stillDirection } from '../src/identity.js'

const media = n => 'https://autorig.online/renderfin/render/real-scene/' + n.toString(16).padStart(48, '0') + '.png'

function send(t, patch, transform = graph => graph) {
  const origin = 'https://autorig.online'
  if (!globalThis.window) {
    const previous = { location: globalThis.location, window: globalThis.window }
    globalThis.location = new URL(origin + '/scene')
    globalThis.window = {}
    t.after(() => {
      for (const [key, value] of Object.entries(previous)) {
        if (value === undefined) delete globalThis[key]
        else globalThis[key] = value
      }
    })
  }
  const data = {
    type: 'real-scene:media', nonce: 'qa', filename: 'Test scene',
    frames: [media(1)], times: [0], photo: true, prompt: 'Slow dolly', ...patch,
  }
  let graph, receive, reply
  const target = {
    location: new URL(origin + '/nodes?fromScene=qa'),
    crypto,
    history: { replaceState() {} },
    addEventListener(_name, fn) { receive = fn },
    removeEventListener() {},
    AINodesHost: {
      graphId: () => null, signature: () => 'fresh',
      load(value) { graph = structuredClone(value) },
      full: () => transform(structuredClone(graph)),
      elementFor: id => ({ querySelector: () => ({ value: graph.nodes.find(node => node.id === id)?.value }) }),
    },
  }
  attachNodesBridge(target, 'qa')
  receive({ source: window, origin, data, ports: [{ postMessage(value) { reply = value }, close() {} }] })
  return { graph, reply }
}

function inspect(t, patch) {
  const { graph, reply } = send(t, patch)
  assert.equal(reply.ok, true, reply.message)
  const node = id => graph.nodes.find(entry => entry.id === id)
  const wires = id => graph.links.filter(link => link.to === id)
  const inputs = id => Object.fromEntries(wires(id).map(link => [link.input, link.from]))
  for (const link of graph.links) {
    assert.ok(node(link.from), 'Missing output node ' + link.from)
    assert.ok(node(link.to), 'Missing input node ' + link.to)
  }
  return { graph, node, wires, inputs }
}

test('RGB, depth and portrait keep the right sockets, weights, camera, seed and exact editable text layers', t => {
  const view = {
    scenePrompt: 'Warm cathedral', objectPrompt: 'Actor in a white blouse', framePrompt: 'Palms joined',
    guideStrengths: [.7, .95, .35], seed: 185, lockFraming: true, camera: { lens: 125 },
  }
  const guide = 'Image 3 has one reference for Sura.'
  const { graph, node, inputs } = inspect(t, {
    depths: [media(2)], portraits: [media(3)], contexts: [{ view, guide }], scenePrompt: view.scenePrompt,
  })
  assert.equal(graph.render_quality, 'preview')
  assert.deepEqual(inputs('photo_0'), {
    image: 'guide_0', reference_2: 'depth_0', reference_3: 'views_0', prompt: 'frame_text_0',
  })
  assert.deepEqual(inputs('frame_text_0'), {
    text_1: 'layout_0', text_2: 'cue_0', text_3: 'scene_direction', text_4: 'objects_0',
  })
  assert.equal(node('layout_0').value, stillDirection({
    prompt: '', hasDepth: true, hasPortrait: true, referenceGuide: guide,
    lockFraming: true, camera: view.camera,
  }))
  assert.match(node('layout_0').value, /<image2>.*Z-depth/)
  assert.match(node('layout_0').value, /<image3>.*appearance/)
  assert.match(node('layout_0').value, /125 mm/)
  assert.equal(node('cue_0').value, view.framePrompt)
  assert.equal(node('objects_0').value, view.objectPrompt)
  assert.equal(node('scene_direction').value, view.scenePrompt)
  const params = node('photo_0').params
  assert.deepEqual([params.rs_1, params.rs_2, params.rs_3], [.7, .35, .95])
  assert.deepEqual([params.width, params.height, params._size_auto, params._follow_input_size], [1792, 1008, false, false])
  assert.equal(params.seed, 185)
  assert.equal(params.prompt, '')
  assert.equal(params.prompt_translate, 'off')
  assert.equal(params._system_prompt, cinemaSystem)
  assert.ok(!('system_prompt' in params) && !('prompt_edit' in params))
  assert.doesNotMatch(JSON.stringify(graph), /Remix \{images\}/i)
  assert.ok(!graph.nodes.some(item => item.service?.startsWith('video')))
})

test('disabled fields do not leak between keys; a lone photo or depth map uses image 2', t => {
  const { graph, node, inputs } = inspect(t, {
    frames: [media(10), media(11), media(12)], times: [0, 5, 10],
    depths: [media(30), media(31), null], portraits: [media(40), null, null], portrait: media(98),
    scenePrompt: 'Global direction', stillPrompts: ['fallback text', 'Second cue', 'Third cue'],
    contexts: [
      { view: { depthEnabled: false, scenePrompt: '', framePrompt: '', objectPrompt: '', seed: 0 } },
      { view: { scenePrompt: 'Only key 2', objectPrompt: 'Key 2 objects' } },
      { view: {} },
    ],
    approvedForVideo: false,
  })
  assert.deepEqual(inputs('photo_0'), { image: 'guide_0', reference_2: 'views_0', prompt: 'frame_text_0' })
  assert.equal(node('photo_0').params.rs_2, 1)
  assert.equal(node('photo_0').params.seed, 0)
  assert.equal(node('photo_0').params.rs_3, undefined)
  assert.equal(node('depth_0'), undefined)
  assert.doesNotMatch(node('layout_0').value, /Z-depth|<image3>/)
  assert.match(node('layout_0').value, /<image2>.*appearance/)
  assert.equal(node('cue_0'), undefined)
  assert.equal(node('objects_0'), undefined)
  assert.deepEqual(inputs('frame_text_0'), { text_1: 'layout_0' })
  assert.equal(node('scene_1').value, 'Only key 2')
  assert.deepEqual(inputs('frame_text_1'), {
    text_1: 'layout_1', text_2: 'cue_1', text_3: 'scene_1', text_4: 'objects_1',
  })
  assert.equal(inputs('photo_1').reference_2, 'depth_1')
  assert.equal(node('depth_1').value, media(31))
  assert.equal(node('photo_1').params.rs_2, .8)
  assert.equal(node('views_1'), undefined)
  assert.match(node('layout_1').value, /<image2>.*Z-depth/)
  assert.doesNotMatch(node('layout_1').value, /appearance only|<image3>/)
  assert.equal(inputs('frame_text_2').text_3, 'scene_direction')
  assert.deepEqual(inputs('photo_2'), { image: 'guide_2', prompt: 'frame_text_2' })
  assert.doesNotMatch(node('layout_2').value, /Z-depth|<image2>|<image3>/)
  assert.ok(!graph.nodes.some(n => n.value === media(98) || n.value === 'fallback text'))
})

test('zero influence retains enabled pictures and global direction stays absent on disabled frames', t => {
  const { graph, node, inputs } = inspect(t, {
    frames: [media(1), media(2)], times: [0, 5], depths: [media(20), media(21)],
    portraits: [media(30), media(30)], scenePrompt: 'Disabled global cue',
    contexts: [
      { view: { scenePrompt: '', framePrompt: 'Stand', guideStrengths: [1, 0, 0] } },
      { view: { scenePrompt: '', framePrompt: 'Kneel', guideStrengths: [.6, .75, .15] } },
    ],
    approvedForVideo: true,
  })
  assert.equal(node('scene_direction'), undefined)
  assert.equal(node('photo_0').params.rs_2, 0)
  assert.equal(node('photo_0').params.rs_3, 0)
  assert.equal(inputs('photo_0').reference_2, 'depth_0')
  assert.equal(inputs('photo_0').reference_3, 'views_0')
  assert.equal(inputs('photo_1').reference_3, 'views_0')
  assert.equal(node('photo_1').params.rs_3, .75)
  assert.equal(node('photo_1').params.rs_2, .15)
  assert.equal(graph.nodes.filter(item => item.value === media(30)).length, 1)
  assert.deepEqual(inputs('take_1'), { image: 'photo_0', image_url_end: 'photo_1', prompt: 'motion_text_1' })
  assert.equal(node('take_1').params.prompt_translate, 'off')
  assert.deepEqual(inputs('motion_text_1'), { text_1: 'action_1', text_2: 'cue_0', text_3: 'cue_1' })
})

test('depth-first keys use the primary capture once, with the actor in the second socket', t => {
  const guide = 'Image 2 has one reference for Sura.'
  const view = { rgbEnabled: false, depthEnabled: true, guideStrengths: [.45, .9, .8], camera: { lens: 65 } }
  const { graph, node, inputs } = inspect(t, {
    frames: [media(17)], depths: [null], portraits: [media(33)], contexts: [{ view, guide }],
  })
  assert.equal(node('guide_0'), undefined)
  assert.equal(node('depth_0').value, media(17))
  assert.equal(node('views_0').value, media(33))
  assert.equal(graph.nodes.filter(n => n.entity_type === 'media').length, 2)
  assert.deepEqual(inputs('photo_0'), { image: 'depth_0', reference_2: 'views_0', prompt: 'frame_text_0' })
  const params = node('photo_0').params
  assert.deepEqual([params.rs_1, params.rs_2, params.rs_3], [.8, .9, undefined])
  assert.equal(node('layout_0').value, stillDirection({
    prompt: '', rgbEnabled: false, hasDepth: true, hasPortrait: true, camera: view.camera, referenceGuide: guide,
  }))
  assert.ok(!graph.nodes.some(item => item.service?.startsWith('video')))
})

test('depth alone keeps its default strength and mixed RGB keys retain socket and cue order', t => {
  const { graph, node, inputs } = inspect(t, {
    frames: [media(11), media(12), media(13)], depths: [null, media(22), null],
    portraits: [null, media(32), media(32)], times: [0, 5, 10],
    contexts: [
      { view: { rgbEnabled: false, depthEnabled: true, framePrompt: 'Low angle' } },
      { view: { framePrompt: 'Closeup', guideStrengths: [.6, .5, .3] } },
      { view: { rgbEnabled: false, depthEnabled: true, guideStrengths: [1, .35, 0] } },
    ],
    approvedForVideo: true,
  })
  assert.deepEqual(inputs('photo_0'), { image: 'depth_0', prompt: 'frame_text_0' })
  assert.equal(node('photo_0').params.rs_1, .8)
  assert.equal(node('photo_0').params.rs_2, undefined)
  assert.equal(node('layout_0').value, stillDirection({ prompt: '', rgbEnabled: false, hasDepth: true, hasPortrait: false }))
  assert.deepEqual(inputs('photo_1'), {
    image: 'guide_1', reference_2: 'depth_1', reference_3: 'views_1', prompt: 'frame_text_1',
  })
  assert.deepEqual(inputs('photo_2'), { image: 'depth_2', reference_2: 'views_1', prompt: 'frame_text_2' })
  assert.equal(node('depth_2').value, media(13))
  assert.equal(node('photo_2').params.rs_1, 0)
  assert.equal(node('photo_2').params.rs_2, .35)
  assert.equal(graph.nodes.filter(n => n.entity_type === 'media').length, 5)
  assert.equal(inputs('take_1').image, 'photo_0')
  assert.equal(inputs('take_2').image_url_end, 'photo_2')
  assert.equal(inputs('frame_text_0').text_2, 'cue_0')
  assert.equal(inputs('frame_text_1').text_2, 'cue_1')
})

test('graph refuses misaligned arrays and invalid sources before changing the page', t => {
  const malformed = [
    { depths: [media(5), media(6)] },
    { frames: [media(1), media(2)], times: [1, 1] },
    { frames: ['https://other.invalid/renderfin/render/real-scene/' + 'a'.repeat(48) + '.png'] },
    { contexts: [{ view: { seed: -1 } }] },
    { contexts: [{ view: { guideStrengths: [1, 2, 1] } }] },
    { contexts: [{ view: { rgbEnabled: false, depthEnabled: false } }] },
  ]
  for (const patch of malformed) {
    const { graph, reply } = send(t, patch)
    assert.equal(reply.ok, false)
    assert.equal(graph, undefined)
  }
})

test('a dropped custom system prompt fails the post-import check', t => {
  const { reply } = send(t, {}, graph => {
    delete graph.nodes.find(node => node.service === 'qwen_image').params._system_prompt
    return graph
  })
  assert.equal(reply.ok, false)
  assert.match(reply.message, /instructions/)
})

test('standalone driving clip can have an independent Qwen keyframe with a custom system prompt', t => {
  const { node, inputs } = inspect(t, {
    frames: undefined, image: media(7), video: media(8).replace('.png', '.mp4'),
    frameCount: 121, channel: 'depth', photo: true,
  })
  assert.equal(node('photograph').params._system_prompt, cinemaSystem)
  assert.equal(node('photograph').params.prompt_translate, 'off')
  assert.equal(node('photograph').params._size_auto, false)
  assert.equal(inputs('transfer').image, 'photograph')
})
