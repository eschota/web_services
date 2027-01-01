import { identityPng } from './identity.js'

const MAX_SIDE = 2048
const MAX_FILE_BYTES = 12 * 1024 ** 2
const CACHE_BYTES = 24 * 1024 ** 2
const cache = new Map()
const inFlight = new Map()
let cachedBytes = 0
let drawing = Promise.resolve()

function layout(count) {
  const columns = Math.ceil(Math.sqrt(count))
  const rows = Math.ceil(count / columns)
  const cell = Math.floor(MAX_SIDE / columns)
  return { columns, rows, cell }
}

function text(value) {
  return String(value ?? '').replace(/[\u0000-\u001f\u007f]+/g, ' ').replace(/\s+/g, ' ').trim()
}

function describe(reference) {
  const name = text(reference.objectName) || text(reference.objectId) || text(reference.asset?.name) || 'object'
  const kind = text(reference.kind).replace(/[_-]+/g, ' ')
  const view = text(reference.view).replace(/[_-]+/g, ' ')
  return [kind, '“' + name + '”', view ? '(' + view + ')' : ''].filter(Boolean).join(' ')
}

export function sheetDescription(references = [], index = 2) {
  if (!references?.length) return ''
  if (references.length === 1) return 'Image '+index+' has one reference for ' + describe(references[0]) + '.'
  const { columns, rows } = layout(references.length)
  const cells = references.map((reference, i) =>
    `R${Math.floor(i / columns) + 1}C${i % columns + 1} — ${describe(reference)}`)
  return [
    `Image ${index} has ${references.length} references in ${rows} rows and ${columns} columns, row-major from the top left.`,
    cells.join('. ') + '.',
    'Match each cell only to its subject in image 1. Keep the original composition and do not draw the grid.',
  ].join(' ')
}

function canvasOf(width, height) {
  const canvas = document.createElement('canvas')
  canvas.width = width
  canvas.height = height
  const ctx = canvas.getContext('2d', { alpha: false })
  if (!ctx) throw new Error('Cannot create a reference sheet on this device.')
  ctx.imageSmoothingEnabled = true
  ctx.imageSmoothingQuality = 'high'
  return { canvas, ctx }
}

function png(canvas) {
  return new Promise((resolve, reject) => {
    canvas.toBlob(blob => {
      if (blob?.size) resolve(blob)
      else reject(new Error('Could not encode the reference sheet.'))
    }, 'image/png')
  })
}

async function buildSheet(assets) {
  if (assets.length === 1) return identityPng(assets[0])
  const { columns, rows, cell } = layout(assets.length)
  const padding = Math.max(1, Math.round(cell * .006))
  const inner = cell - 2 * padding
  if (inner < 1) throw new Error('Too many reference photos for one sheet.')
  const { canvas, ctx } = canvasOf(cell * columns, cell * rows)
  try {
    ctx.fillStyle = '#777777'
    ctx.fillRect(0, 0, canvas.width, canvas.height)
    for (let i = 0; i < assets.length; i++) {
      // Only a single decoded photo is live, even for a large cast.
      const bitmap = await createImageBitmap(await identityPng(assets[i]))
      try {
        const scale = Math.min(inner / bitmap.width, inner / bitmap.height)
        const width = Math.max(1, Math.round(bitmap.width * scale))
        const height = Math.max(1, Math.round(bitmap.height * scale))
        const x = (i % columns) * cell + Math.floor((cell - width) / 2)
        const y = Math.floor(i / columns) * cell + Math.floor((cell - height) / 2)
        ctx.drawImage(bitmap, x, y, width, height)
      } finally {
        bitmap.close()
      }
    }
    const full = await png(canvas)
    if (full.size <= MAX_FILE_BYTES) return full
    // The media endpoint has a 12 MiB ceiling. High-entropy, four-channel
    // PNGs can exceed it even at 2048 px, so reduce the finished sheet once.
    const reduced = canvasOf(Math.floor(canvas.width * .75), Math.floor(canvas.height * .75))
    try {
      reduced.ctx.drawImage(canvas, 0, 0, reduced.canvas.width, reduced.canvas.height)
      const result = await png(reduced.canvas)
      if (result.size > MAX_FILE_BYTES) throw new Error('The reference sheet exceeds 12 MiB.')
      return result
    } finally {
      reduced.canvas.width = 0
    }
  } finally {
    canvas.width = 0
  }
}

function remember(key, blob) {
  cache.set(key, blob)
  cachedBytes += blob.size
  while (cache.size > 4 || cachedBytes > CACHE_BYTES) {
    const oldest = cache.keys().next().value
    cachedBytes -= cache.get(oldest).size
    cache.delete(oldest)
  }
}

export async function contextSheet(references = []) {
  if (!references?.length) return null
  const assets = references.map(reference => {
    const asset = reference?.asset
    if (!asset?.id) throw new Error('A selected reference photo is missing from the scene library.')
    return { id: asset.id, name: asset.name, url: asset.url }
  })
  // Asset IDs are content digests. Their order determines cells, while names
  // and view descriptions only affect the separately generated prompt text.
  const key = JSON.stringify(assets.map(({ id, url }) => [id, url]))
  const saved = cache.get(key)
  if (saved) {
    cache.delete(key)
    cache.set(key, saved)
    return saved
  }
  if (inFlight.has(key)) return inFlight.get(key)
  const pending = drawing.then(() => buildSheet(assets))
  inFlight.set(key, pending)
  drawing = pending.then(blob => remember(key, blob), () => {}).finally(() => inFlight.delete(key))
  return pending
}
