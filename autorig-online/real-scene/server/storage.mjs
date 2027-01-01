import { createHash, randomUUID } from 'node:crypto'
import { createReadStream, createWriteStream } from 'node:fs'
import { mkdir, open, readFile, readdir, rename, rm, stat } from 'node:fs/promises'
import path from 'node:path'
import { Transform } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { setTimeout as delay } from 'node:timers/promises'
import express from 'express'

const maxModelBytes = 512 * 1024 ** 2
const maxThumbnailBytes = 2 * 1024 ** 2
const maxSceneHeader = maxThumbnailBytes + 8192
const pendingWrites = new Map()
const digestPattern = /^[a-f0-9]{64}$/
const sceneIdPattern = /^[a-zA-Z0-9_-]{1,128}$/
const modelPattern = /\.(?:glb|gltf|vrm|fbx|obj|stl|dae|ply|3ds|usdz|realscene\.json)$/i
const resourcePattern = /\.(?:mp4|bvh|bin|mtl|jpe?g|png|webp|tga|bmp|ktx2|dds|gif|hdr|exr|avif|svg|tiff?)$/i
const maxExchangeBytes = 128 * 1024 ** 2
const limits = {
  scenes: { count: 256, bytes: 1024 ** 3 },
  assets: { count: 2048, bytes: 2 * 1024 ** 3 },
  bundles: { count: 256, bytes: 32 * 1024 ** 2 }
}
const codecs = new Map([
  ['draco_decoder.js', 'draco/gltf'],
  ['draco_decoder.wasm', 'draco/gltf'],
  ['draco_wasm_wrapper.js', 'draco/gltf'],
  ['basis_transcoder.js', 'basis'],
  ['basis_transcoder.wasm', 'basis']
])

const digest = value => createHash('sha256').update(value).digest('hex')
const badRequest = (message, status = 400) => Object.assign(new Error(message), { status })

function requireId(value, pattern) {
  if (typeof value !== 'string' || !pattern.test(value)) throw badRequest('Invalid library ID.')
  return value
}

function safeName(value) {
  if (typeof value !== 'string') throw badRequest('A filename is required.')
  const name = path.win32.basename(value).trim()
  if (!name || name.length > 255 || /[\u0000-\u001f]/.test(name)) {
    throw badRequest('Invalid filename.')
  }
  return name
}

async function inOrder(file, task) {
  const previous = pendingWrites.get(file) || Promise.resolve()
  const current = previous.then(task, task)
  pendingWrites.set(file, current)
  try {
    return await current
  } finally {
    if (pendingWrites.get(file) === current) pendingWrites.delete(file)
  }
}

async function capacity(directory, file, kind) {
  const entries = await readdir(directory, { withFileTypes: true })
  let count = 0
  let bytes = 0
  const otherFiles = entries.filter(entry => entry.isFile() && entry.name !== path.basename(file))
  for (let i = 0; i < otherFiles.length; i += 32) {
    const group = otherFiles.slice(i, i + 32)
    const sizes = await Promise.all(group.map(entry => stat(path.join(directory, entry.name))))
    for (const item of sizes) bytes += item.size
    count += group.filter(entry => kind !== 'assets' || entry.name.endsWith('.data')).length
  }
  if (count >= limits[kind].count || bytes >= limits[kind].bytes) {
    throw badRequest('This studio library is full. Remove unused files or scenes before saving.', 413)
  }
  return limits[kind].bytes - bytes
}

async function saveWithinLimit(file, parts, kind) {
  const directory = path.dirname(file)
  await inOrder(directory, async () => {
    const remaining = await capacity(directory, file, kind)
    if (parts.reduce((total, part) => total + Buffer.byteLength(part), 0) > remaining) {
      throw badRequest('There is not enough space in this studio library.', 413)
    }
    await writeAtomic(file, parts)
  })
}

function validateExchange(scene) {
  if (scene?.format !== 'RealScene/1' || !Array.isArray(scene.meshes) || !scene.meshes.length ||
      !Array.isArray(scene.images) || !Array.isArray(scene.materials) || !Array.isArray(scene.lightmaps)) {
    throw badRequest('Expected a RealScene/1 exchange with meshes, images, materials and lightmaps.', 422)
  }
  if (scene.meshes.length > 100000 || scene.images.length > 4096 || scene.lightmaps.length > 256 ||
      scene.materials.length > 100000 || scene.images.some(image => typeof image?.data !== 'string') ||
      scene.meshes.some(mesh => typeof mesh?.position !== 'string' || !mesh.position || !Array.isArray(mesh.groups))) {
    throw badRequest('Invalid geometry or image table in Real Scene exchange.', 422)
  }
}

async function replaceFile(temporary, file) {
  // On Windows a concurrent reader or antivirus scan can hold a transient
  // lock on the destination. Keep the last valid revision intact throughout.
  for (let attempt = 0; ; attempt++) {
    try {
      await rename(temporary, file)
      return
    } catch (error) {
      if (!['EBUSY', 'EPERM', 'EACCES'].includes(error.code) || attempt === 6) throw error
      await delay(15 * 2 ** attempt)
    }
  }
}

async function writeAtomic(file, parts) {
  return inOrder(file, () => writeRevision(file, parts))
}

async function writeRevision(file, parts) {
  const temporary = file + '.' + randomUUID() + '.tmp'
  try {
    const handle = await open(temporary, 'wx')
    try {
      for (const part of parts) await handle.writeFile(part)
      await handle.sync()
    } finally {
      await handle.close()
    }
    await replaceFile(temporary, file)
  } finally {
    await rm(temporary, { force: true })
  }
}

// Keep the summary and the scene in a single atomic revision. Reading the
// library needs only the first line, even when a bake contains many MB.
async function readSummary(file) {
  const stream = createReadStream(file, { end: maxSceneHeader })
  const chunks = []
  for await (const chunk of stream) {
    const newline = chunk.indexOf(10)
    if (newline >= 0) {
      chunks.push(chunk.subarray(0, newline))
      return JSON.parse(Buffer.concat(chunks).toString('utf8'))
    }
    chunks.push(chunk)
  }
  throw badRequest('This scene has an invalid header.', 422)
}

async function listFiles(directory, extension, read) {
  const files = (await readdir(directory)).filter(name => name.endsWith(extension))
  const entries = []
  for (const file of files) {
    try {
      entries.push(await read(path.join(directory, file)))
    } catch (error) {
      // A concurrent scene delete can remove a file after enumeration.
      if (error.code !== 'ENOENT') throw error
    }
  }
  return entries.sort((a, b) => b.updatedAt.localeCompare(a.updatedAt))
}

export function installStorage(app, projectDir) {
  const base = path.resolve(projectDir, '.work', 'library')
  const sceneFile = req => path.join(req.library.scenes, digest(requireId(req.params.id, sceneIdPattern)) + '.scene')
  const assetFile = (req, id) => path.join(req.library.assets, requireId(id, digestPattern) + '.data')
  const bundleFile = (req, id) => path.join(req.library.bundles, requireId(id, digestPattern) + '.json')
  const readJson = async file => JSON.parse(await readFile(file, 'utf8'))
  const router = express.Router()

  router.get('/codecs/:name', (req, res, next) => {
    const subfolder = codecs.get(req.params.name)
    if (!subfolder) return res.sendStatus(404)
    const file = path.resolve(projectDir, 'node_modules/three/examples/jsm/libs', subfolder, req.params.name)
    res.sendFile(file, { maxAge: '1d' }, error => { if (error) next(error) })
  })

  router.use(['/scenes', '/assets', '/bundles'], async (req, res, next) => {
    if (typeof req.sceneOwner !== 'string' || !digestPattern.test(req.sceneOwner)) {
      return res.status(401).json({ error: 'A studio session is required.' })
    }
    if (req.get('sec-fetch-site') === 'cross-site') {
      return res.status(403).json({ error: 'Please open the studio to access your library.' })
    }
    res.set('Cache-Control', 'no-store')
    const root = path.join(base, req.sceneOwner)
    req.library = {
      scenes: path.join(root, 'scenes'),
      assets: path.join(root, 'assets'),
      bundles: path.join(root, 'bundles')
    }
    await Promise.all(Object.values(req.library).map(dir => mkdir(dir, { recursive: true })))
    next()
  })

  router.get('/scenes', async (req, res) => {
    res.json(await listFiles(req.library.scenes, '.scene', readSummary))
  })

  router.get('/scenes/:id', async (req, res) => {
    const file = await readFile(sceneFile(req))
    const newline = file.indexOf(10)
    if (newline < 0) throw badRequest('This scene has an invalid header.', 422)
    res.type('json').send(file.subarray(newline + 1))
  })

  // Keep returned media with the saved take without overwriting any other
  // editor's camera, prompt or scene changes while a farm job was running.
  router.patch('/scenes/:id/results', express.json({limit:'8mb'}), async (req,res)=>{
    const file=sceneFile(req), body=req.body
    if(!body?.updatedAt||!Array.isArray(body.aiKeys)||!Array.isArray(body.aiVideos))throw badRequest('Invalid results.')
    await inOrder(req.library.scenes,async()=>{
      const saved=await readFile(file,'utf8')
      const split=saved.indexOf('\n')
      if(split<0)throw badRequest('Invalid scene.',422)
      const doc=JSON.parse(saved.slice(split+1))
      if(doc.updatedAt!==body.updatedAt)throw badRequest('The scene changed.',409)
      const same=body.aiKeys.length===(doc.aiKeys||[]).length && body.aiKeys.every((key,i)=>{
        const old=doc.aiKeys[i]
        return old.frame===key.frame && old.prompt===key.prompt && old.seed===key.seed &&
          JSON.stringify(old.signature)===JSON.stringify(key.signature)
      })
      if(!same)throw badRequest('Save new keys before attaching results.',409)
      const payload=JSON.stringify({...doc,aiKeys:body.aiKeys,aiVideos:body.aiVideos,aiCache:body.aiCache||[]})
      const header=saved.slice(0,split+1)
      const remaining=await capacity(req.library.scenes,file,'scenes')
      if(Buffer.byteLength(payload)+Buffer.byteLength(header)>remaining)throw badRequest('Library is full.',413)
      await writeAtomic(file,[header,payload])
    })
    res.sendStatus(204)
  })

  router.put('/scenes/:id', express.json({ limit: '256mb' }), async (req, res) => {
    const file = sceneFile(req)
    const scene = req.body
    if (!scene || typeof scene !== 'object' || Array.isArray(scene)) throw badRequest('A scene object is required.')
    const name = typeof scene.name === 'string' ? scene.name.trim() : ''
    if (!name || name.length > 255) throw badRequest('Enter a scene name up to 255 characters.')
    const thumbnail = scene.thumbnail || null
    if (thumbnail && (typeof thumbnail !== 'string' || thumbnail.length > maxThumbnailBytes ||
        !/^data:image\/(png|jpe?g|webp);base64,[A-Za-z0-9+/=]+$/i.test(thumbnail))) {
      throw badRequest('The scene thumbnail must be a PNG, JPEG or WebP data URL below 2 MB.')
    }
    const summary = { id: req.params.id, name, thumbnail, updatedAt: new Date().toISOString() }
    await saveWithinLimit(file, [JSON.stringify(summary) + '\n', JSON.stringify({ ...scene, ...summary })], 'scenes')
    res.json(summary)
  })

  router.delete('/scenes/:id', async (req, res) => {
    const file = sceneFile(req)
    await inOrder(req.library.scenes, () => rm(file, { force: true }))
    res.sendStatus(204)
  })

  router.get('/assets', async (req, res) => {
    res.json(await listFiles(req.library.assets, '.json', readJson))
  })

  router.post('/assets', async (req, res) => {
    const name = safeName(req.query.name)
    const { assets } = req.library
    if (!modelPattern.test(name) && !resourcePattern.test(name)) throw badRequest('Unsupported model or resource type.', 415)
    const exchange = /\.realscene\.json$/i.test(name)
    const fileLimit = exchange ? maxExchangeBytes : maxModelBytes
    if (Number(req.get('content-length')) > fileLimit) {
      throw badRequest('File exceeds ' + fileLimit / 1024 ** 2 + ' MB.', 413)
    }
    await inOrder(assets, async () => {
      const remaining = await capacity(assets, '', 'assets')
      await upload(req, res, name, exchange, Math.min(fileLimit, remaining))
    })
  })

  async function upload(req, res, name, exchange, limit) {
    const { assets } = req.library
    if (Number(req.get('content-length')) > limit) throw badRequest('Insufficient studio library storage.', 413)
    let size = 0
    const sha = createHash('sha256')
    const meter = new Transform({
      transform(chunk, encoding, done) {
        size += chunk.length
        if (size > limit) return done(badRequest('This upload exceeds the studio storage limit.', 413))
        sha.update(chunk)
        done(null, chunk)
      }
    })
    const temp = path.join(assets, randomUUID() + '.upload')
    try {
      await pipeline(req, meter, createWriteStream(temp, { flags: 'wx' }))
      if (!size) throw badRequest('This file is empty.')
      if (/\.mp4$/i.test(name)) {
        const fd=await open(temp,'r')
        try {
          const buf=Buffer.alloc(12)
          const {bytesRead}=await fd.read(buf,0,buf.length,0)
          if(bytesRead!==12||buf.toString('ascii',4,8)!=='ftyp'||buf.readUInt32BE(0)>size)
            throw badRequest('Invalid MP4 header.',422)
        }finally{await fd.close()}
      }
      if (exchange) {
        let scene
        try {
          scene = JSON.parse(await readFile(temp, 'utf8'))
        } catch (error) {
          if (error instanceof SyntaxError) throw badRequest('Invalid Real Scene exchange JSON.', 422)
          throw error
        }
        validateExchange(scene)
      }
      const id = sha.digest('hex')
      const target = assetFile(req, id)
      const record = { id, name, size, url: '/scene/api/assets/' + id, updatedAt: new Date().toISOString() }
      // Equal content always maps to the same permanent URL. Avoid replacing
      // a large immutable blob while another tab is downloading it.
      try {
        const info = await stat(target)
        if (info.size !== size) throw badRequest('Stored resource failed the size check.', 409)
      } catch (error) {
        if (error.code !== 'ENOENT') throw error
        await replaceFile(temp, target)
      }
      await writeAtomic(path.join(assets, id + '.json'), [JSON.stringify(record)])
      res.status(201).json(record)
    } finally {
      await rm(temp, { force: true })
    }
  }

  router.get('/assets/:id', async (req, res, next) => {
    const file = assetFile(req, req.params.id)
    const asset = await readJson(path.join(req.library.assets, req.params.id + '.json'))
    const ext = path.extname(asset.name).toLowerCase()
    const images = ['.png', '.jpeg', '.jpg', '.webp', '.avif', '.bmp', '.gif']
    res.set('Content-Type', ext === '.mp4' ? 'video/mp4' : images.includes(ext) ? 'image/' + (ext === '.jpg' ? 'jpeg' : ext.slice(1)) : 'application/octet-stream')
    res.set('Cross-Origin-Resource-Policy', 'same-origin')
    res.set('X-Content-Type-Options', 'nosniff')
    res.set('Content-Security-Policy', "default-src 'none'; sandbox")
    res.sendFile(file, { dotfiles: 'allow' }, error => { if (error) next(error) })
  })

  // Group already uploaded files so relative glTF buffers and texture links
  // are resolved against the same selection on every subsequent scene load.
  router.post('/bundles', express.json({ limit: '4mb' }), async (req, res) => {
    const items = req.body?.files
    if (!Array.isArray(items) || !items.length || items.length > 4096) {
      throw badRequest('An import must contain between 1 and 4096 files.')
    }
    const seen = new Set()
    const files = []
    for (const item of items) {
      if (typeof item?.path !== 'string' || !item.path || item.path.length > 1024 ||
          item.path.split('/').some(p => !p || p === '.' || p === '..') || /[\\\u0000-\u001f]/.test(item.path)) {
        throw badRequest('Invalid resource path in model import.')
      }
      if (seen.has(item.path)) throw badRequest('Two imported files have the same path.')
      seen.add(item.path)
      await stat(assetFile(req, item.id))
      files.push({ path: item.path, id: item.id })
    }
    files.sort((a, b) => a.path.localeCompare(b.path))
    const json = JSON.stringify(files)
    const id = digest(json)
    await saveWithinLimit(bundleFile(req, id), [json], 'bundles')
    const models = []
    for (const item of files.filter(file => modelPattern.test(file.path))) {
      const metadata = path.join(req.library.assets, item.id + '.json')
      const asset = await readJson(metadata)
      const query = new URLSearchParams({ bundle: id, entry: item.path })
      const url = '/scene/api/assets/' + item.id + '?' + query
      const updated = { ...asset, name: safeName(item.path), url }
      await writeAtomic(metadata, [JSON.stringify(updated)])
      models.push(updated)
    }
    res.status(201).json({ id, models })
  })

  router.get('/bundles/:id', async (req, res) => {
    res.json(await readJson(bundleFile(req, req.params.id)))
  })

  router.use((error, req, res, next) => {
    if (res.headersSent) return next(error)
    if (error.code === 'ENOENT' || error.status === 404) return res.status(404).json({ error: 'Library entry not found.' })
    if (error.type === 'entity.too.large') return res.status(413).json({ error: 'The request exceeds the storage limit.' })
    if (error.type === 'entity.parse.failed') return res.status(400).json({ error: 'Invalid JSON.' })
    if (error.status >= 400 && error.status < 500) return res.status(error.status).json({ error: error.message })
    console.error('Real Scene library:', error.code || error.name)
    res.status(500).json({ error: 'Could not read or write the local project library.' })
  })

  app.use('/api', router)
}
