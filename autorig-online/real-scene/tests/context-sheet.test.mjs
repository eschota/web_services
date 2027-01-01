import test from 'node:test'
import assert from 'node:assert/strict'
import { contextSheet, sheetDescription } from '../src/context-sheet.js'
import { identityPng } from '../src/identity.js'

function reference(n, objectName, view, kind = 'character') {
  const id = n.toString(16).padStart(64, '0')
  return {
    id: 'view-' + n, objectId: 'object-' + n, objectName, view, kind,
    asset: { id, name: 'photo-' + n + '.png', url: '/scene/api/assets/' + id },
  }
}

// Exercise identityPng and its private-library URL check. Only browser decoding,
// canvas and the HTTP response are simulated, with no network or real renders.
function browser(t, { failFirst = false, large = false } = {}) {
  const drawn = []
  const encoded = []
  const reads = []
  const stats = { open: 0, peak: 0 }
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    assert.match(url, /^\/scene\/api\/assets\/[a-f0-9]{64}$/)
    assert.equal(options.credentials, 'same-origin')
    assert.equal(options.mode, 'same-origin')
    reads.push(url)
    if (failFirst && reads.length === 1) return new Response('', { status: 404 })
    const id = parseInt(url.split('/').at(-1), 16)
    return new Response(String(id), { headers: { 'Content-Type': 'image/png' } })
  })
  const previous = { document: globalThis.document, createImageBitmap: globalThis.createImageBitmap }
  t.after(() => {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete globalThis[key]
      else globalThis[key] = value
    }
  })
  globalThis.createImageBitmap = async blob => {
    const id = Number(await blob.text())
    stats.open++
    stats.peak = Math.max(stats.open, stats.peak)
    return {
      id, width: id % 2 ? 900 : 1600, height: id % 2 ? 1800 : 800,
      close() { stats.open-- },
    }
  }
  globalThis.document = {
    createElement(type) {
      assert.equal(type, 'canvas')
      return {
        getContext(mode, options) {
          assert.equal(mode, '2d')
          assert.equal(options.alpha, false)
          return {
            fillRect() {},
            drawImage(source, x, y, width, height) { drawn.push({ id: source.id, x, y, width, height }) },
          }
        },
        toBlob(resolve, type) {
          assert.equal(type, 'image/png')
          encoded.push([this.width, this.height])
          const content = large && encoded.length === 1 ? new Uint8Array(12 * 1024 ** 2 + 1) : 'sheet'
          resolve(new Blob([content], { type }))
        },
      }
    },
  }
  return { drawn, encoded, reads, stats }
}

test('empty scenes omit image 2 and its description', async () => {
  assert.equal(await contextSheet([]), null)
  assert.equal(await contextSheet(null), null)
  assert.equal(sheetDescription([]), '')
})

test('single reference returns exactly the original identity PNG with no sheet conversion', async t => {
  const { reads, drawn, encoded } = browser(t)
  const ref = reference(1, 'Sura', 'front')
  const png = await identityPng(ref.asset)
  assert.equal(await contextSheet([ref]), png)
  assert.equal(await contextSheet([{ ...ref, objectName: 'Renamed actor' }]), png)
  assert.match(sheetDescription([ref]), /Image 2.*Sura.*front/)
  assert.equal(reads.length, 1)
  assert.equal(drawn.length, 0)
  assert.equal(encoded.length, 0)
})

test('row-major cell descriptions match portrait and landscape placements without cropping', async t => {
  const { reads, drawn, encoded, stats } = browser(t)
  const refs = [
    reference(11, 'Sura', 'front'),
    reference(12, 'Altar', 'right_front', 'model'),
    reference(13, 'Elena', 'back'),
  ]
  const [a, b] = await Promise.all([contextSheet(refs), contextSheet(structuredClone(refs))])
  assert.equal(a, b)
  assert.equal(a.type, 'image/png')
  assert.equal(await contextSheet(refs), a)
  assert.equal(reads.length, 3)
  assert.deepEqual(encoded, [[2048, 2048]])
  assert.deepEqual(drawn.map(tile => tile.id), [11, 12, 13])
  for (const [i, tile] of drawn.entries()) {
    const left = i % 2 * 1024
    const top = Math.floor(i / 2) * 1024
    assert.ok(tile.x > left && tile.x + tile.width < left + 1024)
    assert.ok(tile.y > top && tile.y + tile.height < top + 1024)
    assert.ok(Math.abs(tile.x + tile.width / 2 - left - 512) <= .5)
    assert.ok(Math.abs(tile.y + tile.height / 2 - top - 512) <= .5)
    assert.equal(tile.width / tile.height, tile.id % 2 ? .5 : 2)
  }
  assert.equal(stats.peak, 1)
  assert.equal(stats.open, 0)
  assert.match(sheetDescription(refs), /row-major.*R1C1.*Sura.*front.*R1C2.*Altar.*right front.*R2C1.*Elena.*back/)
  const swapped = [refs[2], refs[0], refs[1]]
  assert.notEqual(await contextSheet(swapped), a)
  assert.deepEqual(drawn.slice(-3).map(tile => tile.id), [13, 11, 12])
  assert.match(sheetDescription(swapped), /R1C1.*Elena.*R1C2.*Sura.*R2C1.*Altar/)
})

test('a crowded grid stays within 2048 pixels, reduces oversized PNGs and releases all bitmaps', async t => {
  const { encoded, stats } = browser(t, { large: true })
  const refs = Array.from({ length: 6 }, (_, i) => reference(30 + i, 'Prop ' + i, 'front', 'model'))
  const result = await contextSheet(refs)
  assert.ok(result.size <= 12 * 1024 ** 2)
  assert.deepEqual(encoded, [[2046, 1364], [1534, 1023]])
  assert.match(sheetDescription(refs), /2 rows and 3 columns.*R2C3.*Prop 5/)
  assert.equal(stats.open, 0)
  assert.equal(stats.peak, 1)
})

test('failed asset reads can be retried and invalid or missing assets are never sent to fetch', async t => {
  const { reads } = browser(t, { failFirst: true })
  const ref = reference(65, 'Railing', 'side', 'model')
  const refs = [ref, reference(66, 'Door', 'top', 'model')]
  await assert.rejects(contextSheet(refs), /could not be loaded/)
  const sheet = await contextSheet(refs)
  assert.equal(sheet.type, 'image/png')
  assert.equal(reads.length, 3)
  const foreign = { ...ref, asset: { ...ref.asset, url: 'https://example.invalid/ref.png' } }
  await assert.rejects(contextSheet([foreign, refs[1]]), /scene library/)
  await assert.rejects(contextSheet([{}]), /missing/)
  assert.equal(reads.length, 3)
})
