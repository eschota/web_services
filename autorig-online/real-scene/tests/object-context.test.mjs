import test from 'node:test'
import assert from 'node:assert/strict'
import { character, makeScene, newCamera, prayerTake, trackKey, transform } from '../src/project.js'
import { kickTake } from '../src/kick-take.js'
import { kickPosition } from '../src/kick.js'
import {
  contextAt, contextViews, ensureContext, removeContextKey, resolveContext, setContextKey
} from '../src/object-context.js'

function photo(view, id = view) {
  return { id, view, name: id, asset: { id: 'hash-' + id, url: '/scene/api/assets/' + id, name: id + '.jpg' } }
}

function fixture(subject = transform('item', 'Sculpture', 'model')) {
  const doc = makeScene(false)
  const camera = doc.objects[0]
  camera.position = [0, 0, 4]
  camera.target = [0, 0, 0]
  camera.lens = 35
  ensureContext(subject).photos = contextViews.map(([id]) => photo(id))
  doc.objects.push(subject)
  return { doc, camera, subject }
}

const views = (doc, frame = 1) => resolveContext(doc, frame).references.map(ref => ref.view)

test('local axes and three-quarter viewpoints use the active camera at a sampled frame', () => {
  const { doc, camera, subject } = fixture()
  const cases = [
    [[0, 0, 6], 'front'], [[0, 0, -6], 'back'], [[6, 0, 0], 'right'], [[-6, 0, 0], 'left'],
    [[0, 6, 0], 'top'], [[0, -6, 0], 'bottom'], [[-4, 0, 4], 'threeQuarter'], [[4, 0, -4], 'perspective']
  ]
  for (const [position, expected] of cases) {
    camera.position = position
    assert.deepEqual(views(doc), [expected])
  }
  const second = newCamera('Other', [8, 0, 2], [8, 0, 0], 80)
  doc.activeCamera = second.id
  doc.objects.push(second)
  subject.transform.position = [8, 0, 0]
  subject.transform.rotation = [0, 90, 0]
  assert.deepEqual(views(doc), ['left'])
  subject.transform.scale = [-1, 2, 1]
  assert.deepEqual(views(doc), ['right'])
  subject.transform.scale = [1, 1, 1]
  const end = { ...subject.transform, rotation: [0, 180, 0] }
  subject.tracks.transform = [trackKey(1, subject.transform, 'linear'), trackKey(41, end)]
  assert.deepEqual(views(doc, 21), ['perspective'])
  assert.deepEqual(views(doc, 41), ['back'])
})

test('step overrides replace one frame, support empty prompts, and return to the base settings', () => {
  const { doc, subject } = fixture()
  subject.context.prompt = '  marble with gold lettering  '
  setContextKey(subject, 75, 'back', 'rear engraving')
  setContextKey(subject, 25, 'left', 'first version')
  setContextKey(subject, 25, 'right', 'new version')
  setContextKey(subject, 60, 'none', '')
  setContextKey(subject, 105, 'auto')
  assert.deepEqual(subject.context.keys.map(k => k.frame), [25, 60, 75, 105])
  assert.equal(contextAt(subject, 24).prompt, 'marble with gold lettering')
  assert.deepEqual(contextAt(subject, 25), { choice: 'right', prompt: 'new version' })
  assert.deepEqual(views(doc, 59), ['right'])
  assert.deepEqual(views(doc, 60), [])
  assert.equal(resolveContext(doc, 60).prompt, '')
  assert.equal(resolveContext(doc, 60).objects[0].activeChoice, 'none')
  assert.equal(resolveContext(doc, 60).objects[0].photo, null)
  assert.deepEqual(views(doc, 74), [])
  assert.deepEqual(views(doc, 75), ['back'])
  assert.equal(removeContextKey(subject, 75), true)
  assert.equal(removeContextKey(subject, 75), false)
  assert.deepEqual(views(doc, 90), [])
  assert.deepEqual(views(doc, 105), ['front'])
  assert.equal(resolveContext(doc, 105).prompt, 'Sculpture — marble with gold lettering')
  assert.throws(() => setContextKey(subject, 0, 'auto'), RangeError)
})

test('explicit choice, missing views, disabled photos and empty context are deterministic and read-only', () => {
  const { doc, subject } = fixture(character())
  subject.context.photos = [
    photo('face'), photo('right', 'right-side'), { ...photo('front'), enabled: false },
    photo('perspective'), { id: 'broken', view: 'front' }
  ]
  subject.context.choice = 'right-side'
  assert.deepEqual(views(doc), ['right'])
  subject.context.choice = 'front'
  assert.deepEqual(views(doc), ['perspective', 'face'])
  assert.equal(resolveContext(doc, 1).objects[0].activeChoice, 'auto')
  subject.context.choice = 'none'
  subject.context.prompt = 'blue scarf'
  assert.deepEqual(views(doc), [])
  assert.match(resolveContext(doc).prompt, /blue scarf/)
  const before = JSON.stringify(doc)
  resolveContext(doc, 108)
  assert.equal(JSON.stringify(doc), before)
  const empty = { objects: [{ id: 'box', kind: 'model' }] }
  assert.deepEqual(resolveContext(empty), { version: 1, frame: 1, objects: [], prompt: '', references: [] })
  assert.equal(removeContextKey(empty.objects[0], 10), false)
  assert.equal(empty.objects[0].context, undefined)
})

test('Sura prayer favors the portrait on a telephoto closeup and skips the portrait from behind', () => {
  const { doc, subject } = fixture(character())
  const camera = prayerTake(doc, subject)
  assert.deepEqual(views(doc, 1), ['front', 'face'])
  assert.deepEqual(views(doc, 150), ['front', 'face'])
  assert.deepEqual(views(doc, 300), ['front', 'face'])
  assert.deepEqual(views(doc, 450), ['face', 'front'])
  camera.tracks.position = [trackKey(1, [0, 1.58, -1])]
  assert.deepEqual(views(doc, 450), ['back'])
  assert.equal(resolveContext(doc, 450).objects[0].view, 'back')
  setContextKey(subject, 450, 'face')
  assert.deepEqual(views(doc, 450), ['face'])
})

test('orbiting kick uses the animated subject center, not the original start position', () => {
  const { doc, subject } = fixture(character())
  const camera = kickTake(doc, subject)
  // The camera passes the side-reference threshold between 185 and 186.
  assert.deepEqual(views(doc, 184), ['threeQuarter', 'face'])
  assert.deepEqual(views(doc, 186), ['right', 'face'])
  assert.deepEqual(views(doc, 225), ['back'])
  assert.deepEqual(views(doc, 260), ['left', 'face'])
  assert.deepEqual(views(doc, 299), ['front', 'face'])
  const restored = JSON.parse(JSON.stringify(doc))
  assert.deepEqual(resolveContext(restored, 225), resolveContext(doc, 225))
  subject.transform.position = [35, -10, -80]
  assert.deepEqual(views(doc, 225), ['threeQuarter', 'face'])
  // A legacy orbit with a baked target but no kick track still has an
  // animation center in camera data and does not depend on the floor pivot.
  subject.tracks.clip = []
  subject.clip.clip = ''
  assert.deepEqual(views(doc, 225), ['back'])
  delete camera.kickSubject
  assert.deepEqual(views(doc, 225), ['threeQuarter', 'face'])
})

test('visible prompts and references keep model association, layer order and per-object limits', () => {
  const { doc, subject } = fixture(character())
  subject.context.prompt = 'natural expression'
  const other = transform('other', 'Altar', 'model')
  ensureContext(other).photos = [photo('front', 'carving'), photo('face', 'statue')]
  other.context.prompt = 'dark oak'
  const hidden = character('Hidden')
  hidden.visible = false
  ensureContext(hidden).photos.push(photo('face', 'private'))
  hidden.context.prompt = 'never included'
  doc.objects.push(hidden, other)
  const result = resolveContext(doc, 13)
  assert.equal(result.version, 1)
  assert.equal(result.frame, 13)
  assert.deepEqual(result.objects.map(row => row.id), [subject.id, other.id])
  assert.deepEqual(result.references.map(ref => [ref.objectId, ref.id]), [
    [subject.id, 'front'], [subject.id, 'face'], [other.id, 'carving']
  ])
  assert.equal(result.references[2].asset.id, 'hash-carving')
  assert.equal(result.references[2].kind, 'model')
  assert.equal(result.references[2].objectName, 'Altar')
  assert.equal(result.prompt, 'Sura — natural expression\nAltar — dark oak')
  subject.context.photos.find(p => p.view === 'face').asset = subject.context.photos[0].asset
  assert.deepEqual(views(doc), ['front', 'front'])
})

test('AI input controls affect only the exact frame and each object independently', () => {
  const { doc, subject } = fixture(character())
  subject.context.prompt = 'green scarf'
  subject.sockets = [{ name: 'Wrist', attachments: [{ name: 'private prop' }] }]
  setContextKey(subject, 20, 'left', 'staged prompt')
  const other = transform('prop', 'Gate', 'model')
  ensureContext(other).prompt = 'cast iron'
  other.context.photos = [photo('front', 'metal')]
  doc.objects.push(other)
  doc.aiKeys = [
    { frame: 25, inputs: { objects: {
      [subject.id]: { text: false, selection: ['right', 'back'] },
      prop: { photos: false, selection: ['metal'] }
    } } },
    { frame: 30, inputs: { objects: { [subject.id]: { text: false, photos: false } } } }
  ]
  const before = JSON.stringify(doc)
  const result = resolveContext(doc, 25)
  assert.equal(result.prompt, 'Gate — cast iron')
  assert.deepEqual(result.references.map(ref => ref.id), ['right', 'back'])
  assert.equal(result.objects[0].includeText, false)
  assert.equal(result.objects[0].includePhotos, true)
  assert.equal(result.objects[0].prompt, '')
  assert.equal(result.objects[0].photo.id, 'right')
  assert.deepEqual(result.objects[0].activeChoice, ['right', 'back'])
  assert.equal(result.objects[1].includeText, true)
  assert.equal(result.objects[1].includePhotos, false)
  assert.equal(result.objects[1].activeChoice, 'none')
  assert.equal(result.objects[1].photo, null)
  assert.doesNotMatch(JSON.stringify(result), /private prop|green scarf|staged prompt/)
  for (const frame of [24, 26, 31]) {
    const neighbor = resolveContext(doc, frame)
    assert.equal(neighbor.objects[0].prompt, 'staged prompt')
    assert.equal(neighbor.objects[0].includeText, true)
    assert.equal(neighbor.objects[0].activeChoice, 'left')
    assert.deepEqual(neighbor.references.map(ref => ref.id), ['left', 'metal'])
  }
  const muted = resolveContext(doc, 30).objects[0]
  assert.equal(muted.includeText, false)
  assert.equal(muted.includePhotos, false)
  assert.equal(muted.prompt, '')
  assert.deepEqual(muted.photos, [])
  assert.equal(JSON.stringify(doc), before)
})

test('manual order bypasses singleReference and never substitutes disabled, hidden or absent images', () => {
  const { doc, subject } = fixture(character())
  subject.context.singleReference = true
  subject.context.photos = [
    photo('front', 'front-a'), photo('face', 'portrait'), photo('front', 'front-b'),
    { ...photo('right'), enabled: false }, { ...photo('left'), hidden: true }, { ...photo('top'), visible: false }
  ]
  const config = { selection: 'auto' }
  doc.aiKeys = [{ frame: 40, inputs: { objects: { [subject.id]: config } } }]
  assert.deepEqual(views(doc, 40), ['front'])
  setContextKey(subject, 30, 'none')
  assert.deepEqual(views(doc, 40), ['front'])
  assert.deepEqual(views(doc, 39), [])
  config.selection = ['front-b', 'left', 'missing', 'portrait', 'right', 'top', 'front-a']
  const result = resolveContext(doc, 40)
  assert.deepEqual(result.references.map(ref => ref.id), ['front-b', 'portrait', 'front-a'])
  assert.deepEqual(result.objects[0].photos.map(ref => ref.id), ['front-b', 'portrait', 'front-a'])
  assert.deepEqual(views(doc, 41), [])
  subject.context.keys = []
  config.selection = ['right', 'left', 'missing']
  assert.deepEqual(views(doc, 40), [])
  config.selection = []
  assert.deepEqual(views(doc, 40), [])
  config.selection = 'auto'
  assert.deepEqual(views(doc, 40), ['front'])
})

test('manual selection caps each object at twelve enabled entries and ignores hidden subjects', () => {
  const { doc, subject } = fixture()
  const extra = character()
  const hidden = character()
  hidden.visible = false
  doc.objects.push(extra, hidden)
  const objects = {}
  for (const object of [subject, extra, hidden]) {
    const inputs = Array.from({ length: 18 }, (_, n) => photo('perspective', object.id + '-' + n))
    inputs[17].enabled = false
    ensureContext(object).photos = inputs
    objects[object.id] = { selection: inputs.map(item => item.id).reverse() }
  }
  doc.aiKeys = [{ frame: 17, inputs: { objects } }]
  const result = resolveContext(doc, 17)
  assert.equal(result.objects.length, 2)
  assert.equal(result.references.length, 24)
  for (const item of result.objects) {
    assert.equal(item.photos.length, 12)
    assert.deepEqual(item.photos.map(row => row.id), Array.from({ length: 12 }, (_, i) => item.id + '-' + (16 - i)))
  }
  assert.deepEqual(resolveContext(JSON.parse(JSON.stringify(doc)), 17), result)
})

test('single reference follows the exact view even with a long lens and pinned portraits', () => {
  const { doc, subject, camera } = fixture(character())
  subject.context.singleReference = true
  subject.context.choice = 'face'
  setContextKey(subject, 1, 'face', 'Keep the costume')
  const directions = [
    [[0, 1.6, .27], 'front'], [[-.25, 1.6, 0], 'left'], [[.25, 1.6, 0], 'right'],
    [[0, 1.6, -.25], 'back'], [[0, 3, 0], 'top'], [[0, -.2, 0], 'bottom']
  ]
  camera.target = [0, 1.6, 0]
  camera.lens = 200
  for (const [position, expected] of directions) {
    camera.position = position
    doc.aiKeys = [{ frame: 45, inputs: { objects: { [subject.id]: { selection: 'auto' } } } }]
    assert.deepEqual(views(doc, 45), [expected])
    assert.equal(resolveContext(doc, 45).objects[0].activeChoice, 'auto')
    assert.equal(resolveContext(doc, 45).objects[0].prompt, 'Keep the costume')
    assert.deepEqual(views(doc, 44), ['face'])
    assert.deepEqual(views(doc, 46), ['face'])
    doc.aiKeys[0].inputs.objects[subject.id].selection = ['face']
    assert.deepEqual(views(doc, 45), ['face'])
  }
  doc.aiInputDrafts = { 48: { objects: { [subject.id]: { selection: 'auto' } } } }
  assert.deepEqual(views(doc, 48), ['bottom'])
  subject.context.photos = [photo('face')]
  assert.deepEqual(views(doc, 48), ['face'])
})

test('Sura orbit resolves both obliques to different sides and the rear shot to back', () => {
  const doc = makeScene()
  const sura = character()
  doc.objects.push(sura)
  const camera = kickTake(doc, sura)
  const context = ensureContext(sura)
  context.singleReference = true
  context.photos = [
    photo('face', 'portrait'), photo('threeQuarter', 'generic'), photo('perspective', 'persp'),
    photo('left', 'left-oblique'), photo('right', 'right-34'), photo('front'), photo('back')
  ]
  const expected = [
    [1, 'right-34'], [186, 'right-34'], [222, 'back'],
    [246, 'left-oblique'], [278, 'left-oblique'], [330, 'right-34']
  ]
  setContextKey(sura, 1, 'portrait')
  doc.aiKeys = expected.map(([frame]) => ({ frame, inputs: { objects: { [sura.id]: { selection: 'auto' } } } }))
  for (const [frame, id] of expected) {
    assert.deepEqual(resolveContext(doc, frame).references.map(reference => reference.id), [id])
  }
  camera.tracks.lens = [trackKey(1, 400)]
  assert.deepEqual(views(doc, 186), ['right'])
  assert.deepEqual(views(doc, 222), ['back'])
  assert.deepEqual(views(doc, 246), ['left'])
  assert.deepEqual(views(doc, 278), ['left'])
  context.photos.find(p => p.id === 'left-oblique').enabled = false
  assert.deepEqual(views(doc, 278), ['threeQuarter'])
  assert.deepEqual(views(doc, 279), ['face'])
})

test('a restarted kick uses its local clock, placement, rotation and mirrored scale on a free camera', () => {
  const { doc, subject, camera } = fixture(character())
  subject.context.singleReference = true
  const clip = { clip: 'kick', speed: 2 }
  subject.tracks.clip = [trackKey(101, clip, 'step')]
  subject.transform = { position: [3, 0, 5], rotation: [0, 90, 0], scale: [1, 1, 1.5] }
  const root = kickPosition(81)
  // Local +Z now points along world +X. Point at the moving hips, not
  // the fixed pivot several metres farther down the path.
  const x = 3 + root.z * 1.5
  camera.position = [x, root.y, 7]
  camera.target = [x, root.y, 5]
  assert.deepEqual(views(doc, 141), ['left'])
  subject.transform.scale[0] = -1
  assert.deepEqual(views(doc, 141), ['right'])
  subject.transform.scale[0] = 1
  camera.position = [x + .1, root.y, 5]
  assert.deepEqual(views(doc, 141), ['front'])
})
