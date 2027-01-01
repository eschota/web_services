import {draftSize} from './frame-inputs.js'
import {stillDirection,cinemaSystem} from './identity.js'
// The editor shares AutoRig's same-origin Nodes API. A source URL is a future
// output address, so only the status endpoint can mark a task complete.
const MIN_REQUEST_GAP = 1100
const LTX = 'ltx10eros_v14_2989669.safetensors'
const MINIMAX = 'h3ErosMax_beta5_3185144.safetensors'
const TASK_ID = /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i
const outputHints = new Map()
let tail = Promise.resolve()
let nextRequestAt = 0

function waitTurn(ms, signal) {
  return new Promise((resolve, reject) => {
    const cancel = () => {
      clearTimeout(timer)
      reject(signal.reason)
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', cancel)
      resolve()
    }, ms)
    signal?.addEventListener('abort', cancel, { once: true })
  })
}

function queued(operation, signal) {
  // Reference ingestion allows only one request per owner. Wait for the previous
  // response as well as spacing starts; a failed job must not poison the queue.
  const request = tail.then(async () => {
    signal?.throwIfAborted()
    const delay = nextRequestAt - Date.now()
    if (delay > 0) await waitTurn(delay, signal)
    signal?.throwIfAborted()
    nextRequestAt = Date.now() + MIN_REQUEST_GAP
    return operation()
  })
  tail = request.catch(() => {})
  if (!signal) return request
  if (signal.aborted) return Promise.reject(signal.reason)
  return new Promise((resolve, reject) => {
    const cancel = () => reject(signal.reason)
    signal.addEventListener('abort', cancel, { once: true })
    request.then(resolve, reject).finally(() => signal.removeEventListener('abort', cancel))
  })
}

function explain(result, fallback) {
  const detail = result?.detail
  if (typeof detail === 'string') return detail
  if (Array.isArray(detail) && detail.length) return detail.map(item => item.msg).filter(Boolean).join(' · ') || fallback
  return detail?.message_string || detail?.error_string || result?.message_string || result?.error_string ||
    (typeof result?.error === 'string' && result.error) || fallback
}

function request(path, { body, signal } = {}) {
  return queued(async () => {
    const timeout = AbortSignal.timeout(body ? 120000 : 30000)
    const options = {
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
      mode: 'same-origin', credentials: 'same-origin', cache: 'no-store', redirect: 'error',
    }
    if (body) {
      const media = body instanceof Blob
      options.method = 'POST'
      options.headers = { 'Content-Type': media ? body.type : 'application/json' }
      options.body = media ? body : JSON.stringify(body)
    }
    const response = await fetch(path, options)
    const result = await response.json().catch(() => null)
    options.signal.throwIfAborted()
    if (!response.ok) {
      const error = new Error(explain(result, `AutoRig returned HTTP ${response.status}.`))
      error.status = response.status
      throw error
    }
    if (!result || typeof result !== 'object') throw new Error('Invalid response from AutoRig.')
    return result
  }, signal)
}

function mediaUrl(input) {
  if (typeof input !== 'string' || !input.trim()) throw new Error('A reference URL is required.')
  const url = new URL(input, globalThis.location?.origin || 'https://autorig.online')
  if (url.protocol !== 'https:' || !['autorig.online', 'www.autorig.online'].includes(url.host) ||
      url.username || url.password || !/^\/(renderfin\/render|scene)\//.test(url.pathname)) {
    throw new Error('Expected an AutoRig media URL.')
  }
  return url.href
}

function checkBlob(blob, type, name) {
  if (!(blob instanceof Blob) || blob.size === 0 || blob.type !== type) {
    throw new Error(`${name} requires a nonempty ${type === 'image/png' ? 'PNG' : 'MP4'}.`)
  }
  const limit = type === 'image/png' ? 12 : 100
  if (blob.size > limit * 1024 ** 2) throw new Error(`${name} exceeds ${limit} MiB.`)
}

async function reference(blob, signal) {
  const result = await request('/scene/api/references', { body: blob, signal })
  const url = mediaUrl(result.url)
  const path = new URL(url).pathname
  const expected = blob.type === 'image/png' ? '.png' : '.mp4'
  if (!/^\/renderfin\/render\/real-scene\/[a-f0-9]{48}\.(mp4|png)$/.test(path) || !path.endsWith(expected)) {
    throw new Error('Invalid Scene media reference.')
  }
  return url
}

function checkedSeed(seed) {
  if (!Number.isSafeInteger(seed) || seed < 0) throw new Error('Seed must be a nonnegative integer.')
  return seed
}

function output(result) {
  return result.output_url_string || result.image_url_string || result.video_url_string
}

async function submit(path, body, signal) {
  const result = await request(path, { body, signal })
  const id = result.task_id_string
  if (result.success_bool === false || !TASK_ID.test(id || '')) {
    throw new Error(explain(result, 'AutoRig did not return a render task ID.'))
  }
  const hintedUrl = output(result)
  if (hintedUrl) {
    outputHints.set(id, hintedUrl)
    if (outputHints.size > 256) outputHints.delete(outputHints.keys().next().value)
  }
  return { id }
}

const portraits=new WeakMap()
async function portraitUrl(blob,signal){
  if(!blob)return null
  checkBlob(blob,'image/png','Identity portrait')
  let hit=portraits.get(blob)
  if(!hit||Date.now()-hit.time>5*3600000){
    hit={time:Date.now(),request:reference(blob)}
    portraits.set(blob,hit)
    hit.request.catch(()=>portraits.delete(blob))
  }
  const url=await hit.request
  signal?.throwIfAborted()
  return url
}
export async function submitStill({ rgb, depth, portrait, scenePrompt='', referenceGuide='',guideStrengths=[1,1,.8],rgbEnabled=!!rgb,depthEnabled=true,replaceBackground=true,camera,lockFraming=false, width=draftSize.width,height=draftSize.height,prompt = '', seed = 0, signal }) {
  if(!rgbEnabled&&!depthEnabled)throw Error('Enable depth or RGB before submitting a shot.')
  if(rgbEnabled)checkBlob(rgb, 'image/png', 'Color frame')
  if(depthEnabled)checkBlob(depth, 'image/png', 'Depth frame')
  checkedSeed(seed)
  const colorUrl = rgbEnabled?await reference(rgb, signal):null
  const depthUrl = depthEnabled?await reference(depth, signal):null
  const identity=await portraitUrl(portrait,signal)
  const direction=stillDirection({scenePrompt,prompt,rgbEnabled,replaceBackground,hasDepth:!!depthUrl,hasPortrait:!!identity,referenceGuide,lockFraming,camera})
  const inputs=[[colorUrl,guideStrengths[0],false],[depthUrl,guideStrengths[2]??.8,true],[identity,guideStrengths[1],false]].filter(([url])=>url)
  return submit('/api/qwen-image', {
    mode:'edit',image_url:inputs[0][0],reference_image_urls:inputs.slice(1).map(i=>i[0]),
    system_prompt:cinemaSystem,
    reference_strengths:inputs.map(i=>i[1]),
    reference_attenuate:inputs.map(i=>i[2]),
    prompt: direction, prompt_translate: false, width, height, seed, wait_seconds: 0,
  }, signal)
}

export async function submitVideo({ firstUrl, lastUrl, prompt = '', seed = 0, seconds = 5,
  signal, driver, mode = 'minimax', channel = 'depth' }) {
  if (!['ltx', 'minimax', 'control'].includes(mode)) throw new Error('Unknown video engine.')
  if (!Number.isFinite(seconds) || seconds <= 0) throw new Error('Choose a positive clip duration.')
  const first = mediaUrl(firstUrl)
  const minimax = mode === 'minimax'
  const frameCount = minimax
    ? Math.max(124, Math.min(362, Math.round(seconds * 24)))
    : Math.max(9, Math.min(393, Math.round(seconds * 3) * 8 + 1))
  const longGuide = mode === 'control' && frameCount > 121
  const body = {
    image_url: first, prompt: String(prompt).trim(), prompt_translate: false,
    checkpoint: minimax ? MINIMAX : LTX,
    width: minimax ? draftSize.width : longGuide ? 512 : 832, height: minimax ? draftSize.height : longGuide ? 288 : 468,
    frame_count: frameCount, fps: 24, seed: checkedSeed(seed), wait_seconds: 0,
  }
  if (mode === 'control') {
    checkBlob(driver, 'video/mp4', 'Driving clip')
    if (!['canny', 'pose', 'depth'].includes(channel)) throw new Error('Choose Depth, Pose or Canny.')
    body.control_video_url = await reference(driver, signal)
    body.control_channel = channel
    body.control_strength = .89
  } else {
    body.image_url_end = mediaUrl(lastUrl)
  }
  return submit('/api/video', body, signal)
}

export async function taskStatus(id, { signal } = {}) {
  if (!TASK_ID.test(id || '')) throw new Error('Invalid AutoRig task ID.')
  let result
  try {
    result = await request('/api/ai/render-status/' + encodeURIComponent(id), { signal })
  } catch (error) {
    if (error.status !== 404) throw error
    outputHints.delete(id)
    return { state: 'error', error: 'Render task expired or was removed.' }
  }
  if (result.task_id_string && result.task_id_string !== id) throw new Error('Mismatched render status.')
  const phase = String(result.status_string || result.status || '').toLowerCase()
  if (['failed', 'cancelled', 'canceled', 'error'].includes(phase) || result.success_bool === false) {
    outputHints.delete(id)
    return { state: 'error', error: explain(result, 'Render ' + (phase || 'failed') + '.') }
  }
  if (phase === 'completed' || phase === 'done') {
    const url = output(result) || outputHints.get(id)
    outputHints.delete(id)
    if (!url) return { state: 'error', error: 'The completed render has no media URL.' }
    return { state: 'completed', url: mediaUrl(url) }
  }
  const farm={}
  for(const [name,field] of [['position','queue_position_int'],['total','queue_length_int']]){
    const v=result[field]
    if(Number.isInteger(v)&&v>=0)farm[name]=v
  }
  if(result.node_string)farm.worker=String(result.node_string).slice(0,56)
  if(result.stage_string)farm.stage=String(result.stage_string).slice(0,110)
  if(Number.isFinite(result.progress_float))farm.progress=Math.min(1,Math.max(0,result.progress_float))
  const detail=Object.keys(farm).length?{farm}:{}
  if (['rendering', 'running', 'processing'].includes(phase)) return { state: 'rendering',...detail }
  if (['pending', 'queued', 'waiting', 'accepted'].includes(phase)) return { state: 'pending',...detail }
  throw new Error('Unexpected render status. Check this task again.')
}

export async function cancelPending(ids) {
  const task_ids=[...new Set(ids)]
  if(!task_ids.length||task_ids.length>64||!task_ids.every(id=>TASK_ID.test(id)))throw Error('Invalid Scene task list.')
  const outcome=await request('/api/ai/cancel',{body:{task_ids,reason:'Cleared from the Real Scene image queue'}})
  if(outcome.success_bool!==true)throw Error('Could not verify the cancelled tasks.')
  return {cancelled:outcome.cancelled_int||0,running:outcome.running_int||0,unknown:(outcome.unknown_int||0)+(outcome.denied_int||0)}
}
