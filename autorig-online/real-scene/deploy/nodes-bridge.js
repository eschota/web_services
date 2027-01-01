import {stillDirection,cinemaSystem} from '../src/identity.js'
export function checkedReference(source) {
  const url = new URL(source);
  if (url.origin !== location.origin || !/^\/renderfin\/render\/real-scene\/[a-f0-9]{48}\.(png|mp4)$/.test(url.pathname) ||
      url.username || url.password || url.search || url.hash) {
    throw new Error('Invalid Real Scene reference.');
  }
  return url.href;
}

function mediaNode(id, y, source) {
  return { id, kind: 'input', entity_type: 'media', value: checkedReference(source),
    x: 60, y, params: { _display_mode: 'medium' } };
}

const manualSize = { _follow_input_size: false, _size_auto: false }
const editParams = {
  mode: 'edit', ...manualSize, prompt_translate: 'off', prompt: '',
  _system_prompt: cinemaSystem, _display_mode: 'medium',
}

function guideWeight(levels, index, fallback) {
  const value = levels?.[index] ?? fallback
  if (!Number.isFinite(value) || value < 0 || value > 1) throw new Error('Reference strengths must be between 0 and 1.')
  return value
}

function stillInputs(data, index, view) {
  // Saved Scene weights use RGB, appearance, depth. Nodes strengths follow
  // the actual image sockets, compacted when a reference is disabled.
  const levels = view.guideStrengths
  const rgbWeight = guideWeight(levels, 0, 1)
  const photoWeight = guideWeight(levels, 1, 1)
  const depthWeight = guideWeight(levels, 2, .8)
  const portrait = data.portraits?.[index] === undefined ? data.portrait : data.portraits[index]
  // With color off, frames[index] already holds the depth capture. It is
  // connected once as the primary image, never again as a secondary image.
  const extraDepth = view.rgbEnabled === false || view.depthEnabled === false ? null : data.depths?.[index]
  return { rgbWeight, photoWeight, depthWeight, extraDepth, portrait }
}

function shots(graph, data) {
  const points = data.frames
  if (!Array.isArray(points) || points.length < 1 || points.length > 12 ||
      !Array.isArray(data.times) || points.length !== data.times.length) {
    throw new Error('Choose 1 to 12 keyframes.')
  }
  if (data.times.some((time, i) => !Number.isFinite(time) || time < 0 || (i && time <= data.times[i - 1]))) {
    throw new Error('Keyframe times must be in ascending order.')
  }
  for (const field of ['depths', 'portraits']) {
    if (data[field] != null && (!Array.isArray(data[field]) ||
        (data[field].length && data[field].length !== points.length))) {
      throw new Error('Reference slots must match the selected keyframes.')
    }
  }
  const connect = (from, output, to, input) => graph.links.push({ from, output, to, input })
  const primary = i => (data.contexts?.[i]?.view?.rgbEnabled === false ? 'depth_' : 'guide_') + i
  const source = i => data.photo ? 'photo_' + i : primary(i)
  const socket = data.photo ? 'image_url_string' : 'value'
  const directions = String(data.prompt || '').split('\n')
  const addText = (id, x, y, text) => {
    const value = String(text ?? '').trim()
    if (!value) return null
    graph.nodes.push({ id, kind: 'input', entity_type: 'text', x, y, value, params: {} })
    return id
  }
  const combine = (id, x, y, inputs) => {
    graph.nodes.push({ id, kind: 'service', service: 'text_join', x, y, params: { _display_mode: 'medium' } })
    const distinct = [...new Set(inputs.filter(Boolean))]
    distinct.forEach((from, i) => connect(from, 'value', id, 'text_' + (i + 1)))
  }
  const globalText = String(data.scenePrompt ?? '').trim()
  const photos = new Map()
  const contexts = []
  let globalNode
  for (let i = 0; i < points.length; i++) {
    const y = 440 + i * 1330
    const ctx = data.contexts?.[i] || {}
    const view = ctx.view || {}
    const sceneText = String(view.scenePrompt ?? globalText).trim()
    let sceneNode
    if (sceneText && sceneText === globalText) {
      globalNode ??= addText('scene_direction', 30, 24, globalText)
      sceneNode = globalNode
    } else {
      sceneNode = addText('scene_' + i, 30, y + 968, sceneText)
    }
    const cue = addText('cue_' + i, 30, y, view.framePrompt ?? data.stillPrompts?.[i])
    const objects = addText('objects_' + i, 30, y + 325, view.objectPrompt)
    contexts.push({ sceneNode, cue, objects })
    const rgbEnabled = view.rgbEnabled !== false
    if (!rgbEnabled && view.depthEnabled === false) throw new Error('Each keyframe needs an RGB or depth guide.')
    const id = primary(i)
    graph.nodes.push({ ...mediaNode(id, y, points[i]), x: 910 })
    if (data.photo) {
      const { extraDepth, portrait, rgbWeight, depthWeight, photoWeight } = stillInputs(data, i, view)
      const direction = stillDirection({
        prompt: '', replaceBackground: view.replaceBackground, rgbEnabled,
        hasDepth: !rgbEnabled || !!extraDepth, hasPortrait: !!portrait,
        referenceGuide: portrait ? ctx.guide : '', lockFraming: view.lockFraming, camera: view.camera,
      })
      const layout = addText('layout_' + i, 30, y + 649, direction)
      combine('frame_text_' + i, 468, y, [layout, cue, sceneNode, objects])
      const params = { ...editParams, width: 1792, height: 1008, rs_1: rgbEnabled ? rgbWeight : depthWeight }
      if (view.seed != null) {
        if (!Number.isSafeInteger(view.seed) || view.seed < 0) throw new Error('The frame seed must be a nonnegative integer.')
        params.seed = view.seed
      }
      graph.nodes.push({ id: source(i), kind: 'service', service: 'qwen_image', x: 1390, y, params })
      connect('frame_text_' + i, 'answer_string', source(i), 'prompt')
      connect(id, 'value', source(i), 'image')
      if (extraDepth) {
        graph.nodes.push({ ...mediaNode('depth_' + i, y + 478, extraDepth), x: 910 })
        connect('depth_' + i, 'value', source(i), 'reference_2')
        params.rs_2 = depthWeight
      }
      if (portrait) {
        if (!photos.has(portrait)) {
          const key = 'views_' + i
          graph.nodes.push({ ...mediaNode(key, y + 650, portrait), x: 468 })
          photos.set(portrait, key)
        }
        const ordinal = extraDepth ? 3 : 2
        connect(photos.get(portrait), 'value', source(i), 'reference_' + ordinal)
        params['rs_' + ordinal] = photoWeight
      }
    }
    if (i === 0 || data.approvedForVideo !== true) continue
    const count = Math.max(124, Math.min(362, Math.round((data.times[i] - data.times[i - 1]) * 24)))
    const clip = 'take_' + i
    const action = addText('action_' + i, 1390, y - 430, directions[i - 1]?.trim() || directions[0]?.trim() || 'Continuous camera movement.')
    const previous = contexts[i - 1]
    const movingText = 'motion_text_' + i
    combine(movingText, 1870, y - 875, [action, previous.sceneNode, sceneNode, previous.objects, objects, previous.cue, cue])
    graph.nodes.push({ id: clip, kind: 'service', service: 'video', x: 2310, y: y - 795, params: {
      frame_count: count, _frames_auto: false, width: 832, height: 468, ...manualSize, prompt_translate: 'off',
      checkpoint: 'h3ErosMax_beta5_3185144.safetensors', _display_mode: 'medium',
    } })
    connect(movingText, 'answer_string', clip, 'prompt')
    connect(source(i - 1), socket, clip, 'image')
    connect(source(i), socket, clip, 'image_url_end')
  }
  if (points.length > 2 && data.approvedForVideo === true) {
    graph.nodes.push({ id: 'assembly', kind: 'service', service: 'video_merge', x: 2770, y: 460, params: {} })
    for (let i = 1; i < points.length; i++) connect('take_' + i, 'video_url_string', 'assembly', 'video_' + i)
  }
  return graph
}

function importPlan(data, instanceId) {
  const name = String(data.filename).replace(/\.[^.]+$/, '').slice(0, 80) || 'Real Scene';
  const graph = { name, instance_id: instanceId, render_quality: 'preview', nodes: [], links: [] };
  if (data.frames) return shots(graph,data)
  if (data.blob) {
    graph.nodes.push(mediaNode('source', 90, data.blob));
    return graph;
  }
  const size=data.frameCount<=97?[960,540]:data.frameCount<=121?[832,468]:data.frameCount<=233?[640,352]:[512,288];
  graph.nodes.push(
    mediaNode('keyframe', 30, data.image),
    mediaNode('motion', 500, data.video),
    { id: 'action', kind: 'input', entity_type: 'text', value: data.prompt, x: 495, y: 545, params: {} },
    {
      id: 'transfer', kind: 'service', service: 'video_control', x: 980, y: 130,
      params: { frame_count: data.frameCount, width:size[0],height:size[1], ...manualSize, _frames_auto: false, control_channel: data.channel,
        control_strength:.89,
        _display_mode: 'all' },
    },
  );
  graph.links = [['keyframe', 'image'], ['motion', 'control_video_url'], ['action', 'prompt']]
    .map(([from, input]) => ({ from, output: 'value', to: 'transfer', input }));
  if(data.photo){
    graph.nodes.push({id:'photograph',kind:'service',service:'qwen_image',x:485,y:30,params:{
      ...editParams,width:1280,height:720,
      prompt:'Rephotograph this 3D blocking as a realistic live-action film still. Keep the same characters, ages, facial identity, wardrobe, pose, background geometry, props, lighting, and exact camera framing. Preserve the very first pose and crop. Natural skin and materials, soft filmic contrast, no text.'
    }});
    graph.links[0]={from:'photograph',output:'image_url_string',to:'transfer',input:'image'};
    graph.links.push({from:'keyframe',output:'value',to:'photograph',input:'image'});
  }
  return graph;
}

// Bundled into Real Scene. Register a one-use listener in a new, same-origin
// Nodes tab without modifying Nodes' own scripts or any existing graph.
export function attachNodesBridge(target, nonce) {
  const origin = location.origin;
  const opener = window;
  const isFresh = () => {
    const url = new URL(target.location.href);
    return url.origin === origin && url.pathname === '/nodes' &&
      url.searchParams.get('fromScene') === nonce && !url.searchParams.has('g') &&
      !url.searchParams.has('avatar') && !target.AINodesHost.graphId();
  };
  if (!isFresh()) throw new Error('Nodes has already switched to a different graph.');
  const host = target.AINodesHost;
  const initial = host.signature();
  function receive(event) {
    if (event.origin !== origin || event.source !== opener || event.data?.nonce !== nonce ||
        event.data.type !== 'real-scene:media' || event.ports.length !== 1) return;
    target.removeEventListener('message', receive);
    const reply = event.ports[0];
    try {
      if (target.AINodesHost !== host || !isFresh() || host.signature() !== initial) {
        throw new Error('The new Nodes tab changed before import. Open a fresh tab to retry.');
      }
      const graph = importPlan(event.data, target.crypto.randomUUID());
      host.load(graph);
      const current = host.full();
      if (current.nodes.length !== graph.nodes.length || current.links.length !== graph.links.length ||
          (event.data.video && !host.elementFor('transfer')?.querySelector('[data-param="control_channel"]'))) {
        throw new Error('This version of Nodes does not support the requested graph.');
      }
      for (const node of graph.nodes.filter(item => item.entity_type === 'media')) {
        const element = host.elementFor(node.id);
        if (element?.querySelector('[data-value]')?.value !== node.value) {
          throw new Error('Nodes could not populate a Media input.');
        }
      }
      for (const node of graph.nodes.filter(item => item.service === 'qwen_image')) {
        const actual = current.nodes.find(item => item.id === node.id)?.params
        if (actual?._system_prompt !== node.params._system_prompt || actual.prompt_translate !== 'off' ||
            actual._size_auto !== false || Number(actual.width) !== node.params.width ||
            Number(actual.height) !== node.params.height || actual.prompt !== node.params.prompt) {
          throw new Error('Nodes did not preserve the Qwen edit instructions or resolution.')
        }
      }
      if (graph.links.length) {
        const transfer = current.nodes.find(node => node.service === 'video_control');
        const configured = event.data.frames || (transfer?.params?.control_channel === event.data.channel &&
          Number(transfer.params.frame_count) === event.data.frameCount);
        if (!configured || !graph.links.every(link => current.links.some(item =>
          item.to === link.to && item.from === link.from && item.input === link.input))) {
          throw new Error('Nodes did not keep the selected motion settings or connections.');
        }
      }
      if (isFresh()) {
        const clean = new URL(target.location.href);
        clean.searchParams.delete('fromScene');
        target.history.replaceState(null, '', clean.pathname + clean.search);
      }
      host.toast?.('Media imported from Real Scene.');
      reply.postMessage({ ok: true });
    } catch (error) {
      reply.postMessage({ ok: false, message: error.message });
    } finally {
      reply.close();
    }
  }
  target.addEventListener('message', receive);
  return () => target.removeEventListener('message', receive);
}
