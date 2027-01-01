// Inputs are compact snapshots of the camera, pose and render settings. A
// still is captured only after the digest misses both completed and live jobs.
function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical)
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map(key => [key, canonical(value[key])]))
  }
  return value
}

const encode = value => JSON.stringify(canonical(value))
const running = state => state === 'pending' || state === 'rendering'
const videoKey = key => key != null && typeof key === 'object' && key.start != null && key.end != null
const slotFor = key => videoKey(key) ? 'video:' + key.start + ':' + key.end : 'frame:' + (key?.frame ?? key)
const cleanPrompt = text => typeof text === 'string' ? text.trim() : ''
const messageOf = error => error?.message || String(error || 'Render failed.')
const now = () => Date.now()

async function sha256(data) {
  const bytes = typeof data === 'string' ? new TextEncoder().encode(data) : data
  const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes))
  return [...hash].map(n => n.toString(16).padStart(2, '0')).join('')
}

function savedJobs(sceneId) {
  if (!sceneId) return []
  try {
    const saved = JSON.parse(sessionStorage.getItem('real-scene.ai.v1:' + sceneId))
    return Array.isArray(saved) ? saved : []
  } catch {
    return []
  }
}

function remember(context, record) {
  const records = context.cache
  records.delete(record.digest)
  records.set(record.digest, record)
  // Keep a short result history for undo. Pending tasks also have receipts on
  // their keys, so they can resume even if evicted from this small index.
  while (records.size > 80) records.delete(records.keys().next().value)
  const ordered = [...records.values()]
  if (context.doc.id === context.id) context.doc.aiCache = ordered
  if (context.id) {
    try {
      sessionStorage.setItem('real-scene.ai.v1:' + context.id, JSON.stringify(ordered))
    } catch {
      // A browser may block sessionStorage. Scene JSON is still authoritative.
    }
  }
}

function limited(limit) {
  const queue = []
  let active = 0
  function run() {
    while (active < limit && queue.length) {
      const entry = queue.shift()
      active++
      Promise.resolve().then(entry.task).then(entry.resolve, entry.reject).finally(() => {
        active--
        run()
      })
    }
  }
  return task => new Promise((resolve, reject) => {
    queue.push({ task, resolve, reject })
    run()
  })
}

export function createAIQueue({
  capture, changed = () => {}, render, debounceMs = 2500, pollMs = 3000, maxPolls = 1200
}) {
  const captureOne = limited(1)
  const submit = limited(2)
  const checkStatus = limited(3)
  const driverHashes = new WeakMap()
  const completedInputs = new WeakMap()
  let context = null
  let disposed = false

  function lookup(key, scene = context) {
    if (!scene) return null
    const entries = videoKey(key) ? scene.doc.aiVideos : scene.doc.aiKeys
    const slot = slotFor(key)
    return entries.find(item => slotFor(item) === slot)
  }

  function notify(scene, key, patch) {
    if (context !== scene || scene.doc.id !== scene.id || lookup(key, scene) !== key) return
    if(!running(patch.state)||patch.taskId&&key.taskId!==patch.taskId)delete key.farm
    if ('taskId' in patch) {
      if (patch.taskId) key.taskSceneId = scene.id
      else delete key.taskSceneId
    }
    Object.assign(key, patch, { updatedAt: now() })
    changed(key)
  }

  function inputs(key, signature) {
    const values = {
      kind: videoKey(key) ? 'video' : 'still', prompt: cleanPrompt(key.prompt), seed: key.seed ?? 0,
      signature: signature ?? { frame: key.frame }
    }
    if (videoKey(key)) {
      Object.assign(values, {
        mode: key.mode, seconds: key.seconds, firstUrl: key.firstUrl, lastUrl: key.lastUrl,
        driverDigest: key.driverDigest || ''
      })
    }
    return values
  }

  function current(op) {
    if (disposed || context !== op.scene || op.scene.doc.id !== op.scene.id ||
        op.scene.operations.get(op.slot) !== op || lookup(op.key, op.scene) !== op.key ||
        slotFor(op.key) !== op.slot || cleanPrompt(op.key.prompt) !== op.prompt) return false
    return op.key.signature === op.signature && encode(inputs(op.key, op.signature)) === op.stamp
  }

  function stopJob(job) {
    clearTimeout(job.timer)
    job.abort.abort()
    if (job.scene.jobs.get(job.digest) === job) job.scene.jobs.delete(job.digest)
  }

  function detach(op) {
    if (!op) return
    clearTimeout(op.timer)
    if (op.scene.operations.get(op.slot) === op) op.scene.operations.delete(op.slot)
    if (op.job) {
      op.job.members.delete(op)
      if (!op.job.members.size) stopJob(op.job)
    }
  }

  function usable(job) {
    if (job.abort.signal.aborted || job.scene !== context) return false
    for (const op of job.members) if (!current(op)) detach(op)
    return !!job.members.size
  }

  function broadcast(job, patch) {
    for (const op of [...job.members]) {
      if (!current(op)) {
        detach(op)
        continue
      }
      if (patch.state === 'completed') completedInputs.set(op.key, op.stamp)
      notify(op.scene, op.key, patch)
    }
  }

  function receipt(job, state, url = '') {
    return { sceneId: job.scene.id, kind: job.kind, digest: job.digest, taskId: job.taskId || null, state, url, updatedAt: now() }
  }

  function finish(job, state, details = {}) {
    if (!usable(job)) return
    if (state === 'completed') remember(job.scene, receipt(job, state, details.url))
    else if (!details.taskId) remember(job.scene, receipt(job, 'error'))
    broadcast(job, { state, error: '', taskId: null, ...details })
    for (const op of [...job.members]) detach(op)
  }

  function waitForStatus(job, delay = pollMs) {
    if (!usable(job)) return
    if (job.checks >= maxPolls) {
      finish(job, 'error', { taskId: job.taskId, error: 'Polling paused. Retry to resume this task.' })
      return
    }
    job.timer = setTimeout(() => checkStatus(async () => {
      if (!usable(job)) return
      job.checks++
      try {
        const result = await render.taskStatus(job.taskId, { signal: job.abort.signal })
        if (!usable(job)) return
        if (result.state === 'completed' && result.url) {
          finish(job, 'completed', { url: result.url })
        } else if (!running(result.state)) {
          finish(job, 'error', { error: result.error || 'The renderer returned no usable result.' })
        } else {
          job.errors = 0
          const transition=job.state!==result.state
          if(transition){
            job.state=result.state
            remember(job.scene,receipt(job,job.state))
          }
          if(transition||JSON.stringify(job.farm)!==JSON.stringify(result.farm)){
            job.farm=result.farm
            broadcast(job,{state:job.state,farm:job.farm})
          }
          waitForStatus(job)
        }
      } catch (error) {
        if (!usable(job)) return
        job.errors++
        if (job.errors >= 5) {
          finish(job, 'error', { taskId: job.taskId, error: messageOf(error) })
        } else waitForStatus(job, Math.min(60000, pollMs * 2 ** job.errors))
      }
    }), delay)
  }

  async function dispatch(job, driver) {
    try {
      if (!usable(job)) return
      const { key, prompt, seed } = job.members.values().next().value
      const signal = job.abort.signal
      let request
      if (videoKey(key)) {
        const { firstUrl, lastUrl, mode, seconds } = key
        request = () => render.submitVideo({ firstUrl, lastUrl, prompt, seed, seconds, signal, mode, driver })
      } else {
        const buffers = await captureOne(async () => {
          if (usable(job)) return capture(job.members.values().next().value.key.frame)
        })
        if (!usable(job)) return
        if (!buffers || (buffers.rgbEnabled!==false && !buffers.rgb) ||
            (buffers.depthEnabled!==false && !buffers.depth) ||
            (buffers.rgbEnabled===false && buffers.depthEnabled===false))
          throw new Error('Missing requested RGB or depth capture.')
        request = () => render.submitStill({ ...buffers, prompt, seed, signal })
      }
      const submitted = await submit(() => {
        if(!usable(job))return null
        job.submitting=true
        return request()
      })
      if (!usable(job)) return
      if (!submitted?.id) throw new Error('The renderer did not return a task ID.')
      job.taskId = submitted.id
      job.state = 'pending'
      remember(job.scene, receipt(job, job.state))
      broadcast(job, { state: job.state, taskId: job.taskId, error: '' })
      waitForStatus(job,Math.min(pollMs,1100))
    } catch (error) {
      finish(job, 'error', { error: messageOf(error) })
    }
  }

  function join(op, digest, saved, driver) {
    const scene = op.scene
    let job = scene.jobs.get(digest)
    if (!job) {
      const resume = saved?.taskId && running(saved.state)
      job = {
        digest, scene, kind:videoKey(op.key)?'video':'still', members: new Set(), abort: new AbortController(),
        state: resume ? saved.state : 'capturing', taskId: resume ? saved.taskId : null,
        checks: 0, errors: 0, timer: null
      }
      scene.jobs.set(digest, job)
    }
    op.job = job
    job.members.add(op)
    notify(scene, op.key, { digest, state: job.state, taskId: job.taskId, error: '' })
    if (job.members.size === 1) {
      if (job.taskId) waitForStatus(job)
      else job.submission = dispatch(job, driver)
    }
    return job.submission
  }

  function cancel(value) {
    if (!context) return
    const key = lookup(value)
    detach(context.operations.get(slotFor(value)))
    if (key) {
      notify(context, key, {
        state: 'idle', digest: '', taskId: null, error: '', url: '',
        previousUrl: key.url || key.previousUrl || ''
      })
    }
  }

  async function launch(op, driver) {
    if (!current(op)) return
    const { scene, key } = op
    try {
      if (driver) {
        if (!driverHashes.has(driver)) driverHashes.set(driver, driver.arrayBuffer().then(sha256))
        const hash = await driverHashes.get(driver)
        if (!current(op)) return
        key.driverDigest = hash
        op.stamp = encode(inputs(key, op.signature))
      }
      const digest = await sha256(encode(inputs(key, op.signature)))
      if (!current(op)) return
      const saved = scene.cache.get(digest)
      if (saved?.state === 'completed' && saved.url) {
        completedInputs.set(key, op.stamp)
        const previousUrl = saved.url === op.lastUrl ? op.previousUrl : key.previousUrl
        notify(scene, key, { digest, state: 'completed', url: saved.url, previousUrl, error: '', taskId: null })
        detach(op)
        return key
      }
      if (key.mode === 'control' && !driver && !saved?.taskId && !scene.jobs.has(digest)) {
        throw new Error('Choose the motion guide again to render this video.')
      }
      await join(op, digest, saved, driver)
    } catch (error) {
      if (current(op)) notify(scene, key, { state: 'error', error: messageOf(error), taskId: null })
      detach(op)
    }
    return key
  }

  function begin(op, driver) {
    clearTimeout(op.timer)
    op.timer = null
    if (!op.promise) op.promise = launch(op, driver)
    return op.promise
  }

  function queue(key, signature, immediate, driver) {
    const scene = context
    const slot = slotFor(key)
    const prior = scene.operations.get(slot)
    const prompt = cleanPrompt(key.prompt)
    if (!prompt) {
      cancel(key)
      return
    }
    // Arrays in an editor snapshot can alias live camera and light settings.
    // Detach the signature before a slider edit can modify the received key.
    const snapshot = structuredClone(signature)
    const stamp = encode(inputs(key, snapshot))
    if (!driver && key.state === 'completed' && completedInputs.get(key) === stamp && key.url) return key
    if (prior?.key === key && prior.stamp === stamp && prior.driver === driver && current(prior)) {
      return immediate ? begin(prior, driver) : key
    }
    detach(prior)
    const op = {
      key, slot, prompt, seed: key.seed ?? 0, scene, signature: snapshot, stamp, driver,
      lastUrl: key.url || '', previousUrl: key.previousUrl || ''
    }
    scene.operations.set(slot, op)
    notify(scene, key, {
      state: 'scheduled', signature: snapshot, taskId: null, digest: '', url: '',
      previousUrl: key.url || key.previousUrl || '', error: ''
    })
    if (immediate) return begin(op, driver)
    op.timer = setTimeout(() => begin(op, driver), debounceMs)
    return key
  }

  function still(frame, signature, immediate) {
    if (!context || disposed) return
    const key = lookup(frame)
    if (!key) {
      cancel(frame)
      return
    }
    return queue(key, signature ?? key.signature ?? { frame }, immediate)
  }

  function video(options) {
    if (!context || disposed) return
    const { start, end, driver } = options
    if (!Number.isInteger(start) || !Number.isInteger(end) || end <= start) throw new Error('Choose a valid video frame range.')
    let key = lookup(options)
    if (!key) {
      key = { start, end }
      context.doc.aiVideos.push(key)
    }
    key.prompt = options.prompt ?? key.prompt ?? ''
    if (!cleanPrompt(key.prompt)) return cancel(key)
    const first = lookup(start), last = lookup(end)
    if (first?.state !== 'completed' || !first.url || last?.state !== 'completed' || !last.url) {
      cancel(key)
      notify(context, key, { state: 'error', error: 'Render both endpoint frames before starting the video.' })
      return key
    }
    key.seed = options.seed ?? key.seed ?? 0
    key.mode = options.mode ?? key.mode ?? 'minimax'
    key.firstUrl = first.url
    key.lastUrl = last.url
    key.seconds = (end - start) / (Number(context.doc.fps) || 30)
    if (key.mode !== 'control') delete key.driverDigest
    return queue(key, options.signature ?? key.signature ?? { start, end }, true, driver)
  }

  function resume(scene, key) {
    const slot = slotFor(key)
    const op = {
      scene, slot, key, prompt: cleanPrompt(key.prompt), seed: key.seed ?? 0,
      signature: key.signature, stamp: encode(inputs(key, key.signature))
    }
    scene.operations.set(slot, op)
    const digest = key.digest || 'task:' + key.taskId
    const saved = scene.cache.get(digest)
    if (saved?.state === 'completed' && saved.url) {
      completedInputs.set(key, op.stamp)
      notify(scene, key, { digest, state: 'completed', url: saved.url, taskId: null, error: '' })
      detach(op)
    } else {
      join(op, digest, { ...key, state: running(key.state) ? key.state : 'pending' })
    }
  }

  function retry(value, driver) {
    const key = lookup(value)
    if (!key) return
    if (!cleanPrompt(key.prompt)) return cancel(key)
    if (key.taskId && key.state === 'error') {
      detach(context.operations.get(slotFor(key)))
      return resume(context, key)
    }
    if (videoKey(key)) return video({ ...key, driver })
    return still(key.frame, key.signature, true)
  }

  function leave() {
    if (!context) return
    for (const op of [...context.operations.values()]) detach(op)
    context = null
  }

  function attach(doc) {
    if (disposed) return
    if (!doc) return leave()
    const active = context?.doc === doc && context.id === doc.id
    if (!active) leave()
    doc.aiKeys ??= []
    doc.aiVideos ??= []
    const scene = active ? context : { doc, id: doc.id, cache: new Map(), operations: new Map(), jobs: new Map() }
    context = scene
    for (const op of [...scene.operations.values()]) if (!current(op)) detach(op)
    const saved = Array.isArray(doc.aiCache) ? doc.aiCache : []
    for (const record of [...saved, ...savedJobs(doc.id)]) {
      if (!record?.digest || record.sceneId !== scene.id) continue
      const previous = scene.cache.get(record.digest)
      if (!previous || record.updatedAt > previous.updatedAt) scene.cache.set(record.digest, record)
    }
    for (const key of [...doc.aiKeys, ...doc.aiVideos]) {
      if (scene.operations.has(slotFor(key))) continue
      if (key.taskId && key.taskSceneId && key.taskSceneId !== doc.id) {
        cancel(key)
        continue
      }
      if (!cleanPrompt(key.prompt)) {
        if (key.taskId || key.state === 'scheduled' || key.state === 'capturing') cancel(key)
        continue
      }
      if (key.digest && key.state === 'completed' && key.url) {
        scene.cache.set(key.digest, { sceneId: scene.id, digest: key.digest, state: 'completed', url: key.url })
      } else if (key.taskId && running(key.state)) {
        resume(scene, key)
      } else if (key.state === 'scheduled' || key.state === 'capturing') {
        queue(key, key.signature, false)
      }
    }
  }

  function waiting() {
    if(!context)return {keys:[],ids:new Set()}
    const keys=context.doc.aiKeys.filter(k=>['scheduled','capturing','pending'].includes(k.state))
    const ids=new Set(keys.filter(k=>k.taskSceneId===context.id&&k.taskId).map(k=>k.taskId))
    for(const k of context.doc.aiKeys)for(const v of k.variants||[])
      if(v.state==='pending'&&v.taskId)ids.add(v.taskId)
    // A newer edit may have replaced the key while an earlier job was waiting.
    for(const entry of context.cache.values())if(entry.sceneId===context.id&&entry.kind==='still'&&entry.taskId&&entry.state==='pending')ids.add(entry.taskId)
    return {keys,ids}
  }
  function waitingCount(){
    const {keys,ids}=waiting()
    return keys.filter(k=>!k.taskId).length+ids.size
  }
  async function clearWaiting(){
    const scene=context
    const {keys,ids}=waiting()
    const totals={cancelled:0,running:0,unknown:0}
    const outstanding=new Set()
    const stop=key=>{
      detach(scene.operations.get(slotFor(key)))
      notify(scene,key,{state:'cancelled',taskId:null,digest:'',error:'',url:''})
      totals.cancelled++
    }
    for(const key of keys){
      if(key.taskId)continue
      const job=scene.operations.get(slotFor(key))?.job
      if(job?.submitting)outstanding.add(job)
      else stop(key)
    }
    // Keep the receipt if the POST already left the browser. A GPU may have
    // claimed it during the round trip, in which case polling must continue.
    for(const job of outstanding){
      await job.submission
      if(job.taskId&&job.state==='pending')ids.add(job.taskId)
    }
    const pending=[...ids]
    while(pending.length){
      if(context!==scene||scene.id!==scene.doc.id)break
      const batch=pending.splice(0,64)
      const result=await render.cancelPending(batch)
      for(const k of Object.keys(totals))totals[k]+=result[k]
      if(result.cancelled===batch.length){
        for(const key of scene.doc.aiKeys)for(const v of key.variants||[])if(v.state==='pending'&&batch.includes(v.taskId)){
          Object.assign(v,{state:'cancelled',taskId:null,farm:null})
          if(context===scene)changed(key)
        }
        for(const entry of [...scene.cache.values()])if(entry.state==='pending'&&batch.includes(entry.taskId))
          remember(scene,{...entry,state:'cancelled',updatedAt:now()})
        for(const key of scene.doc.aiKeys)if(key.state==='pending'&&batch.includes(key.taskId)){
          detach(scene.operations.get(slotFor(key)))
          notify(scene,key,{state:'cancelled',taskId:null,digest:'',error:'',url:''})
        }
      }else if(!result.unknown){
        // Mixed batches return counts only. Live keys still poll for their
        // individual results. Do not offer a second cancel for obsolete IDs.
        for(const entry of [...scene.cache.values()])if(entry.state==='pending'&&batch.includes(entry.taskId)
            &&!scene.doc.aiKeys.some(k=>k.taskId===entry.taskId))
          remember(scene,{...entry,state:'detached',updatedAt:now()})
      }
    }
    return totals
  }

  function dispose() {
    leave()
    disposed = true
  }

  return {
    attach, dispose, cancel, retry, video, waitingCount, clearWaiting,
    schedule: (frame, signature) => still(frame, signature, false),
    flush: async (frame, signature) => still(frame, signature, true)
  }
}
