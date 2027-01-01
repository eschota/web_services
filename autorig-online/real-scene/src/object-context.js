import { Vector3 } from 'three'
import { quaternionFor, sample } from './project.js'

export const contextViews = [
  ['front', 'Front'], ['back', 'Back'], ['left', 'Left'], ['right', 'Right'],
  ['top', 'Top'], ['bottom', 'Bottom'], ['perspective', 'Perspective'],
  ['threeQuarter', 'Three-quarter'], ['face', 'Face']
]

const directions = new Set(contextViews.map(([id]) => id))
const cleanChoice = value => typeof value === 'string' && value.trim() ? value.trim() : 'auto'
const cleanPrompt = value => typeof value === 'string' ? value.trim() : ''
const validFrame = frame => Number.isFinite(frame) && frame >= 1
const defaults = { position: [0, 0, 0], rotation: [0, 0, 0], scale: [1, 1, 1] }

export function ensureContext(object) {
  if (!object.context || typeof object.context !== 'object' || Array.isArray(object.context)) object.context = {}
  const c = object.context
  c.version = 1
  if (typeof c.prompt !== 'string') c.prompt = ''
  c.choice = cleanChoice(c.choice)
  if (!Array.isArray(c.photos)) c.photos = []
  if (!Array.isArray(c.keys)) c.keys = []
  return c
}

// Loading or evaluating a document must not create context records, dirty
// unrelated objects, or sort the user's imported arrays in place.
export function contextAt(object, frame) {
  const context = object.context ?? {}
  let active
  if (Array.isArray(context.keys)) {
    for (const key of context.keys) {
      if (validFrame(key?.frame) && key.frame <= frame && (!active || active.frame <= key.frame)) active = key
    }
  }
  return {
    choice: cleanChoice(active?.choice ?? context.choice),
    prompt: cleanPrompt(active?.prompt ?? context.prompt)
  }
}

export function setContextKey(object, frame, choice, prompt) {
  if (!Number.isInteger(frame) || frame <= 0) throw new RangeError('Choose a positive whole frame.')
  const context = ensureContext(object)
  const key = { frame, choice: cleanChoice(choice) }
  if (typeof prompt === 'string') key.prompt = prompt
  context.keys = context.keys.filter(row => validFrame(row?.frame) && row.frame !== frame)
  context.keys.push(key)
  context.keys.sort((a, b) => a.frame - b.frame)
  return key
}

export function removeContextKey(object, frame) {
  const keys = object.context?.keys
  if (!Array.isArray(keys)) return false
  const retained = keys.filter(key => key?.frame !== frame)
  if (retained.length === keys.length) return false
  object.context.keys = retained
  return true
}

function at(object, property, frame) {
  return object.tracks ? sample(object, property, frame) : object[property]
}

function xyz(value, fallback) {
  return Array.isArray(value) && value.length === 3 && value.every(Number.isFinite) ? value : fallback
}

function cameraAt(doc, frame) {
  const cameras = doc.objects.filter(object => object.kind === 'camera')
  const camera = cameras.find(item => item.id === doc.activeCamera) || cameras[0]
  if (!camera) return null
  const position = xyz(at(camera, 'position', frame))
  if (!position) return null
  const lens = Number(at(camera, 'lens', frame))
  return {
    position: new Vector3().fromArray(position),
    target: xyz(at(camera, 'target', frame)),
    lens: lens > 0 && Number.isFinite(lens) ? lens : 35,
    follow: camera.follow, kickSubject: camera.kickSubject
  }
}

function objectView(object, camera, frame) {
  if (!camera) return { view: 'front', side: 'right', closerToFront: true, frontVisible: true }
  const transform = at(object, 'transform', frame) ?? defaults
  const motionCenter = camera.kickSubject && camera.kickSubject === object.id && camera.target
  const position = new Vector3().fromArray(motionCenter || xyz(transform.position, defaults.position))
  const scale = xyz(transform.scale, defaults.scale)
  const inverse = quaternionFor(xyz(transform.rotation, defaults.rotation)).invert()
  const local = camera.position.clone().sub(position).applyQuaternion(inverse)
  const actor = object.kind === 'character'
  const height = Math.max(.001, Math.abs(scale[1])) * 1.72

  // Actor pivots are normally on the floor. When the camera is aimed at
  // their face, measure the viewing angle from that height instead of the feet.
  if (actor && !motionCenter) {
    if (camera.follow && camera.follow === object.id) {
      // A follow target is an offset from the face. The precise head bone
      // lives only in the running viewer; approximate its height for a
      // document-only keyframe selection, including Sura's prayer hold.
      const clip = at(object, 'clip', frame)?.clip
      const faceHeight = clip === 'hold' ? .62 : .92
      local.y -= faceHeight * height * Math.sign(scale[1] || 1)
      if (camera.target) local.sub(new Vector3().fromArray(camera.target).applyQuaternion(inverse))
    } else if (!camera.follow && camera.target) {
      const aim = new Vector3().fromArray(camera.target).sub(position).applyQuaternion(inverse)
      const direction = Math.sign(scale[1] || 1)
      local.y -= direction * Math.max(0, Math.min(height, aim.y * direction))
    }
  }
  // Non-uniform scale changes the apparent size, not the directions in
  // which local axes point. Reflections do reverse their corresponding axes.
  for (const [i, axis] of ['x', 'y', 'z'].entries()) if (scale[i] < 0) local[axis] *= -1
  const distance = local.length()
  const azimuth = Math.abs(Math.atan2(local.x, local.z)) * 180 / Math.PI
  const pitch = Math.atan2(local.y, Math.hypot(local.x, local.z)) * 180 / Math.PI
  const side = local.x < 0 ? 'left' : 'right'
  let view
  if (Math.abs(pitch) >= 55) view = pitch > 0 ? 'top' : 'bottom'
  else if (Math.abs(pitch) >= 33) view = 'perspective'
  else if (azimuth < 23) view = 'front'
  else if (azimuth < 67) view = 'threeQuarter'
  else if (azimuth <= 113) view = side
  else if (azimuth <= 157) view = 'perspective'
  else view = 'back'

  const frontVisible = azimuth < 104 && Math.abs(pitch) < 55
  // Match Three's default 35 mm film gauge. A shot narrower than one
  // standing actor height predominantly shows the head and upper torso.
  const portrait = actor && distance > 0 && distance * 35 / camera.lens < .83 * height
  return { view, side, portrait, frontVisible, closerToFront: azimuth <= 90 }
}

function selectedPhotos(context, choice, actor, orientation) {
  if (choice === 'none') return []
  const available = (Array.isArray(context.photos) ? context.photos : []).filter(photo =>
    photo?.enabled !== false && typeof photo?.id === 'string' && photo.id && photo.asset?.id &&
    typeof photo.asset?.url === 'string' && photo.asset.url && directions.has(photo.view))
  if (!available.length) return []
  const manual = available.find(photo => choice !== 'auto' && photo.id === choice)
  if (manual) return [manual]

  const { view, side, portrait, frontVisible, closerToFront } = orientation
  const fallback = closerToFront ? 'front' : 'back'
  const priorities = [view, 'perspective', fallback, side, 'threeQuarter', 'front', 'back', 'left', 'right', 'top', 'bottom']
  const byView = new Map()
  for (const photo of available) if (!byView.has(photo.view)) byView.set(photo.view, photo)
  const body = priorities.map(id => byView.get(id)).find(Boolean)
  const face = byView.get('face')
  if (!body) return face ? [face] : []
  if(context.singleReference)return [portrait&&frontVisible&&face?face:body]
  if (!actor || !face || !frontVisible || body.asset.id === face.asset.id || body.asset.url === face.asset.url) return [body]
  return portrait ? [face, body] : [body, face]
}

export function resolveContext(doc, frame = doc.frame ?? 1) {
  const camera = cameraAt(doc, frame)
  const objects = [], references = [], prompts = []
  for (const object of doc.objects) {
    if (object.visible === false || object.kind === 'camera' || !object.context) continue
    const { prompt, choice } = contextAt(object, frame)
    const orientation = objectView(object, camera, frame)
    const photos = selectedPhotos(object.context, choice, object.kind === 'character', orientation)
    const photo = photos[0] ?? null
    const { id, name, kind } = object
    const activeChoice = choice !== 'none' && choice !== 'auto' && photo?.id !== choice ? 'auto' : choice
    objects.push({ id, name, kind, prompt, view: photo?.view ?? orientation.view, photo, photos, activeChoice })
    if (prompt) prompts.push((name || kind || 'Object') + ' — ' + prompt)
    for (const entry of photos) {
      references.push({ asset: entry.asset, id: entry.id, objectId: id, objectName: name, kind, view: entry.view })
    }
  }
  return { version: 1, frame, objects, prompt: prompts.join('\n'), references }
}
