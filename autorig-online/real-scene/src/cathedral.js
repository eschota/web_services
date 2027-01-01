import * as THREE from 'three'
import { mergeGeometries } from 'three/addons/utils/BufferGeometryUtils.js'

const ASSET_ROOT = '/scene/cathedral/'
const atlasScale = .85

// Leaded lancets fit the dimensions of the openings in SampleSceneBuilder.CathedralWalls.cs.
// The five lower panels sit in the original carved reredos behind the altar.
function leadedGlass(variant) {
  const canvas = document.createElement('canvas')
  canvas.width = 512
  canvas.height = 1024
  const ctx = canvas.getContext('2d')
  const palettes = [
    ['#164275', '#318fb1', '#46798e', '#582439', '#953937', '#e8b466', '#ab5721', '#ffdfa1'],
    ['#173366', '#23758b', '#2a5568', '#872128', '#ae3c33', '#e4a64f', '#bd7230', '#ffecbe'],
    ['#232961', '#426fb0', '#5f7190', '#51264c', '#953246', '#c9a361', '#aa5e33', '#ffd897']
  ]
  const colors = palettes[variant]
  let seed = 2409 + 29 * variant
  const rand = () => {
    seed = Math.imul(seed, 1664525) + 1013904223 | 0
    return (seed >>> 0) / 4294967296
  }
  function pane(color, width = 4) {
    ctx.fillStyle = color
    ctx.fill()
    ctx.lineWidth = width
    ctx.strokeStyle = '#160f15'
    ctx.stroke()
  }
  function ring(radius, color, width = 4) {
    ctx.beginPath()
    ctx.arc(0, 0, radius, 0, Math.PI * 2)
    pane(color, width)
  }
  function petal(r0, r1, width, color) {
    ctx.beginPath()
    ctx.moveTo(0, -r0)
    ctx.bezierCurveTo(-width, -r0 - 8, -width, -r1 + 30, 0, -r1)
    ctx.bezierCurveTo(width, -r1 + 30, width, -r0 - 8, 0, -r0)
    pane(color)
  }
  ctx.fillStyle = '#191521'
  ctx.fillRect(0, 0, 512, 1024)
  ctx.lineJoin = 'round'
  for (let y = -42, j = 0; y < 1100; y += 43, j++) {
    for (let x = j % 2 ? 0 : -36; x < 580; x += 72) {
      ctx.beginPath()
      ctx.moveTo(x, y - 43)
      ctx.lineTo(x + 36, y)
      ctx.lineTo(x, y + 43)
      ctx.lineTo(x - 36, y)
      ctx.closePath()
      pane(colors[rand() > .15 ? Math.floor(rand() * 3) : 3], 3)
    }
  }
  for (const x of [18, 494]) {
    for (let y = 0; y < 1030; y += 35) {
      ctx.beginPath()
      ctx.rect(x - 17, y, 34, 35)
      pane(colors[rand() > .55 ? 5 : 6])
    }
  }
  const compositions = [
    [[110, 80, 8], [380, 173, 12], [696, 125, 8], [919, 82, 8]],
    [[138, 104, 8], [510, 204, 16], [880, 107, 8]],
    [[153, 104, 6], [415, 144, 8], [762, 185, 12]]
  ]
  for (const [y, radius, count] of compositions[variant]) {
    ctx.save()
    ctx.translate(256, y)
    ctx.scale(radius / 200, radius / 200)
    ring(206, colors[5], 7)
    ring(194, colors[0])
    for (let i = 0; i < count * 2; i++) {
      ctx.rotate(Math.PI / count)
      petal(105, 185, count >= 12 ? 15 : 19, colors[i % 2 ? 7 : 4])
    }
    ring(116, colors[6])
    ring(107, colors[0])
    for (let i = 0; i < count; i++) {
      ctx.rotate(2 * Math.PI / count)
      petal(26, 104, 21, colors[i % 2 ? 1 : 7])
    }
    ring(32, colors[5])
    ring(23, colors[4])
    ring(12, colors[7], 3)
    ctx.restore()
  }
  // Rippled cathedral glass has uneven transmission even across a single pane.
  const glass = ctx.getImageData(0, 0, canvas.width, canvas.height)
  const pixels = glass.data
  for (let y = 0; y < canvas.height; y++) {
    for (let x = 0; x < canvas.width; x++) {
      const offset = (y * canvas.width + x) * 4
      const caustic = .79 + .14 * Math.sin(x * .034 + Math.cos(y * .069))
                      + .075 * Math.sin(y * .077 - x * .021) + .22 * rand()
      const seam = Math.min(1, .67 + .008 * Math.min(x, 512 - x))
      for (let c = 0; c < 3; c++) pixels[offset + c] *= caustic * seam
    }
  }
  ctx.putImageData(glass, 0, 0)
  const tex = new THREE.CanvasTexture(canvas)
  tex.name = 'Cathedral · leaded glass ' + (variant + 1)
  tex.colorSpace = THREE.SRGBColorSpace
  tex.anisotropy = 4
  return tex
}

function lancetGeometry(width, height, rise) {
  const side = width / 2
  const spring = height - rise
  const radius = (rise * rise + side * side) / width
  const shape = new THREE.Shape()
  shape.moveTo(-side, 0)
  shape.lineTo(side, 0)
  shape.lineTo(side, spring)
  for (const sign of [1, -1]) {
    for (let i = 0; i <= 20; i++) {
      const dy = rise * (sign > 0 ? i / 20 : 1 - i / 20)
      const dx = Math.sqrt(Math.max(0, radius * radius - dy * dy)) - radius + side
      shape.lineTo(sign * dx, spring + dy)
    }
  }
  shape.closePath()
  const geometry = new THREE.ShapeGeometry(shape)
  const uv = geometry.attributes.uv
  for (let i = 0; i < uv.count; i++) uv.setXY(i, uv.getX(i) / width + .5, uv.getY(i) / height)
  return geometry
}

function detail(group, name, geometry, material) {
  const mesh = new THREE.Mesh(geometry, material)
  mesh.name = name
  mesh.userData.skipBake = true
  mesh.userData.cathedralDetail = true
  group.add(mesh)
  return mesh
}

function addGlass(group) {
  const panes = [[], [], []]
  const niches = [[], [], []]
  for (let i = 0; i < 12; i++) {
    for (const side of [-1, 1]) {
      const segment = lancetGeometry(3.50, 7.02, 2.4)
      segment.rotateY(-side * Math.PI * .5).translate(side * 9.53, 7.59, -4.42 + 6 * i)
      panes[(i + side + 1) % 3].push(segment)
    }
  }
  for (const [x, w, y, h, rise, variant] of [
    [-3.8, 1.73, 5.69, 7.65, 2.8, 0], [0, 2.34, 5.09, 10.83, 3.6, 1], [3.8, 1.73, 5.69, 7.65, 2.8, 2]
  ]) panes[variant].push(lancetGeometry(w, h, rise).translate(x, y, -7.94))
  for (let i = -2; i <= 2; i++) {
    niches[Math.abs(i)].push(lancetGeometry(1.43, 3.03, 1.42).translate(1.8 * i, .99, -6.88))
  }
  for (let i = 0; i < 3; i++) {
    const map = leadedGlass(i)
    for (const [parts, intensity, name] of [[panes[i], 3.0, 'Clerestory'], [niches[i], 1.05, 'Reredos glass']]) {
      const mat = new THREE.MeshStandardMaterial({
        name, color: 0x292125, map, emissiveMap: map, emissive: 0xffffff,
        emissiveIntensity: intensity, roughness: .24, side: THREE.DoubleSide
      })
      detail(group, name, mergeGeometries(parts), mat)
      for (const geometry of parts) geometry.dispose()
    }
  }
}

function addSanctuaryTrim(group, materials) {
  const brass = materials.get('Gold:false').clone()
  brass.name = 'Cathedral brass · mouldings'
  brass.color.set(0xf7cf7b)
  brass.roughness = .82
  brass.emissive.set(0x39200b)
  brass.emissiveIntensity = .23
  const stone = materials.get('StoneDark:true').clone()
  stone.name = 'Cathedral stone · recessed arch'
  stone.lightMap = null
  stone.color.set(0x655a50)
  const brassParts = []
  const stoneParts = []
  function floret(x, y, z, radius, petals = 8) {
    const ornament = new THREE.TorusGeometry(radius, radius * .061, 6, 32)
    brassParts.push(ornament.translate(x, y, z))
    for (let j = 0; j < petals; j++) {
      const angle = Math.PI * 2 * j / petals
      const petal = new THREE.SphereGeometry(radius, 8, 5)
      petal.scale(.14, .35, .07).translate(0, .52 * radius, 0).rotateZ(angle)
      brassParts.push(petal.translate(x, y, z))
    }
    brassParts.push(new THREE.SphereGeometry(.17 * radius, 10, 6).translate(x, y, z))
  }
  const molding = (x, half, spring, top, z, radius, materialParts) => {
    const rise = top - spring
    const R = (rise * rise + half * half) / (2 * half)
    const path = new THREE.CurvePath()
    const v = (u, y) => new THREE.Vector3(x + u, y, z)
    path.add(new THREE.LineCurve3(v(-half, .97), v(-half, spring)))
    const angle = Math.asin(rise / R)
    for (let halfIndex = 0; halfIndex < 2; halfIndex++) {
      const points = []
      for (let j = 0; j <= 32; j++) {
        const t = angle * (halfIndex === 0 ? j / 32 : 1 - j / 32)
        const dx = R * Math.cos(t) - R + half
        points.push(v(halfIndex === 0 ? -dx : dx, spring + R * Math.sin(t)))
      }
      path.add(new THREE.CatmullRomCurve3(points))
    }
    path.add(new THREE.LineCurve3(v(half, spring), v(half, .97)))
    materialParts.push(new THREE.TubeGeometry(path, 128, radius, 8))
  }
  for (let i = -2; i <= 2; i++) {
    const x = i * 1.8
    molding(x, .817, 2.60, 4.225, -6.326, .049, stoneParts)
    molding(x, .795, 2.60, 4.19, -6.28, .014, brassParts)
    molding(x, .869, 2.60, 4.278, -6.302, .016, brassParts)
    for (const side of [-1, 1]) {
      const shaftX = x + .816 * side
      for (const y of [1.035, 1.13, 2.53, 2.59]) {
        brassParts.push(new THREE.CylinderGeometry(.066, .066, .052, 12).translate(shaftX, y, -6.29))
      }
    }
    if (i !== 2) {
      floret(x + .9, 3.928, -6.271, .207, 6)
      const finial = new THREE.OctahedronGeometry(.063)
      finial.setIndex(Array.from({ length: finial.attributes.position.count }, (_, i) => i))
      brassParts.push(finial.scale(.86, 2.1, .55).translate(x + .9, 3.54, -6.262))
    }
  }
  // A cluster of narrow colonnettes at each end supports the cornice.
  for (const side of [-1, 1]) {
    const x = 4.87 * side
    const profile = [
      [.190, -.88], [.190, .62], [.212, .644], [.212, .778], [.189, .824], [.202, .873],
      [.152, .918], [.136, 1], [.136, 4.09], [.176, 4.132], [.212, 4.267],
      [.188, 4.298], [.248, 4.326], [.24, 4.468], [.258, 4.521]
    ]
    for (const dx of [-.16, 0, .16]) {
      const shaft = new THREE.LatheGeometry(profile.map(([r, y]) => new THREE.Vector2(r, y)), 14)
      stoneParts.push(shaft.translate(x + dx, 0, dx === 0 ? -6.195 : -6.288))
    }
    for (const y of [.864, 1.025, 4.1, 4.289]) {
      brassParts.push(new THREE.BoxGeometry(.72, .027, .50).translate(x, y, -6.245))
    }
  }
  for (const y of [.923, .975, 4.459, 4.54]) {
    brassParts.push(new THREE.BoxGeometry(9.42, .031, .052).translate(0, y, -6.298))
  }
  for (const y of [.872, 4.566]) {
    stoneParts.push(new THREE.BoxGeometry(9.6, .068, .164).translate(0, y, -6.251))
  }
  for (const y of [.13, .748]) {
    brassParts.push(new THREE.BoxGeometry(3.70, .015, .025).translate(0, y, -.816))
  }
  for (const x of [-1.836, 1.836]) {
    brassParts.push(new THREE.BoxGeometry(.014, .632, .025).translate(x, .435, -.816))
  }
  for (const x of [-2.2, -1.32, -.44, .44, 1.32, 2.2]) {
    const profile = [[.015, 0], [.082, .001], [.086, .012], [.064, .017], [.06, .033],
                     [.084, .041], [.085, .046], [.056, .045]]
    brassParts.push(new THREE.LatheGeometry(profile.map(p => new THREE.Vector2(...p)), 32).translate(x, .915, -1.32))
  }
  for (const sign of [-1, 1]) {
    const x = 2.08 * sign
    stoneParts.push(new THREE.BoxGeometry(.239, .098, .143).translate(x, .073, -.80))
    stoneParts.push(new THREE.BoxGeometry(.239, .094, .143).translate(x, .846, -.80))
    for (const dx of [-.055, 0, .055]) {
      stoneParts.push(new THREE.CylinderGeometry(.042, .042, .62, 14).translate(x + dx, .434, -.784))
    }
    for (const y of [.125, .748]) {
      brassParts.push(new THREE.BoxGeometry(.227, .023, .112).translate(x, y, -.79))
      stoneParts.push(new THREE.BoxGeometry(.229, .045, .124).translate(x, y + .031, -.79))
    }
    for (const y of [.195, .698]) {
      brassParts.push(new THREE.BoxGeometry(.204, .014, .092).translate(x, y, -.786))
    }
    floret(sign * 1.36, .435, -.807, .119)
  }
  for (const [parts, mat, name] of [[stoneParts, stone, 'Carved lancet surrounds'], [brassParts, brass, 'Altar brasswork']]) {
    const merged = mergeGeometries(parts)
    const mesh = detail(group, name, merged, mat)
    mesh.receiveShadow = true
    for (const geometry of parts) geometry.dispose()
  }
}

function addFlames(group) {
  const canvas = document.createElement('canvas')
  canvas.width = canvas.height = 128
  const ctx = canvas.getContext('2d')
  const halo = ctx.createRadialGradient(64, 64, 0, 64, 64, 64)
  halo.addColorStop(0, 'rgba(255,247,199,.95)')
  halo.addColorStop(.09, 'rgba(255,186,84,.6)')
  halo.addColorStop(.34, 'rgba(242,127,38,.22)')
  halo.addColorStop(1, 'rgba(226,87,21,0)')
  ctx.fillStyle = halo
  ctx.fillRect(0, 0, 128, 128)
  const texture = new THREE.CanvasTexture(canvas)
  texture.colorSpace = THREE.SRGBColorSpace
  const glow = new THREE.SpriteMaterial({
    name: 'Soft candlelight', map: texture, transparent: true, depthWrite: false,
    blending: THREE.AdditiveBlending, toneMapped: false
  })
  const fire = new THREE.MeshBasicMaterial({
    name: 'Flame', color: new THREE.Color(8.0, 3.55, .72), toneMapped: false
  })
  const profile = [[0, 0], [.009, .004], [.012, .018], [.011, .03], [.007, .047], [0, .072]]
  const shape = new THREE.LatheGeometry(profile.map(p => new THREE.Vector2(...p)), 10)
  const flames = []
  const sideCandles = []
  for (const x of [-2.2, -1.32, -.44, .44, 1.32, 2.2]) {
    const sprite = new THREE.Sprite(glow)
    sprite.name = 'Candlelight'
    sprite.scale.setScalar(.38)
    sprite.position.set(x, 1.333, -1.304)
    sprite.userData.skipBake = true
    group.add(sprite)
    flames.push(shape.clone().translate(x, 1.305, -1.32))
  }
  for (const x of [-3, 3]) {
    sideCandles.push(new THREE.CylinderGeometry(.083, .088, .596, 28).translate(x, 1.523, -1.02))
    flames.push(shape.clone().scale(1.5, 1.62, 1.5).translate(x, 1.821, -1.02))
    const flare = new THREE.Sprite(glow)
    flare.name = 'Processional candle glow'
    flare.scale.setScalar(.69)
    flare.position.set(x, 1.873, -.987)
    flare.userData.skipBake = true
    group.add(flare)
  }
  const wax = new THREE.MeshStandardMaterial({
    name: 'Processional candle wax', color: 0xffebc9, emissive: 0xb96520,
    emissiveIntensity: .11, roughness: .76
  })
  detail(group, 'Processional candles', mergeGeometries(sideCandles), wax)
  detail(group, 'Altar flames', mergeGeometries(flames), fire)
  shape.dispose()
  for (const geometry of [...flames, ...sideCandles]) geometry.dispose()
}

async function readFile(filename, type) {
  const response = await fetch(ASSET_ROOT + filename)
  if (!response.ok) throw new Error(`Cathedral asset ${filename} could not be loaded (${response.status})`)
  return response[type]()
}

function readGeometry(batch, buffer) {
  const geometry = new THREE.BufferGeometry()
  const n = batch.vertices
  geometry.setAttribute('position', new THREE.BufferAttribute(new Float32Array(buffer, batch.position, 3 * n), 3))
  geometry.setAttribute('normal', new THREE.BufferAttribute(new Int16Array(buffer, batch.normal, 3 * n), 3, true))
  geometry.setAttribute('uv', new THREE.BufferAttribute(new Float32Array(buffer, batch.uv, 2 * n), 2))
  if (batch.baked) {
    const lightUV = new Uint16Array(buffer, batch.uv1, 2 * n)
    geometry.setAttribute('uv1', new THREE.BufferAttribute(lightUV, 2, true))
  }
  const Index = n < 65536 ? Uint16Array : Uint32Array
  geometry.setIndex(new THREE.BufferAttribute(new Index(buffer, batch.index, batch.indices), 1))
  geometry.computeBoundingSphere()
  return geometry
}

async function sourceMaterials(scene) {
  const loader = new THREE.TextureLoader()
  const cache = new Map()
  function texture(name, space = THREE.NoColorSpace, lightmap = false) {
    if (!name) return null
    if (!cache.has(name)) {
      const loaded = loader.loadAsync(ASSET_ROOT + name).then(map => {
        map.name = name
        map.colorSpace = space
        map.anisotropy = 4
        if (lightmap) map.channel = 1
        else map.wrapS = map.wrapT = THREE.RepeatWrapping
        return map
      })
      cache.set(name, loaded)
    }
    return cache.get(name)
  }
  const materials = new Map()
  const lightmap = texture('Cathedral_Indirect.png', THREE.SRGBColorSpace, true)
  await Promise.all(scene.materials.map(async item => {
    const [map, normalMap, mask, lightMap] = await Promise.all([
      texture(item.albedo, THREE.SRGBColorSpace), texture(item.normal), texture(item.mask), lightmap
    ])
    const variants = new Set(scene.meshes.filter(batch => batch.material === item.name).map(batch => batch.baked))
    for (const baked of variants) {
      const material = new THREE.MeshStandardMaterial({
        name: 'Cathedral_' + item.name,
        color: new THREE.Color().fromArray(item.color).convertSRGBToLinear(),
        map, normalMap,
        roughness: mask ? 1 : 1 - item.smoothness, roughnessMap: mask,
        metalness: mask && item.metallic > 0 ? 1 : item.metallic, metalnessMap: mask,
        lightMap: baked ? lightMap : null,
        lightMapIntensity: scene.lightmapPeak * atlasScale
      })
      material.userData.unityMaterial = item.name
      material.userData.sourceLightMapIntensity = material.lightMapIntensity
      materials.set(item.name + ':' + baked, material)
    }
  }))
  return materials
}

export async function createCathedral() {
  const [scene, buffer] = await Promise.all([
    readFile('Cathedral.json', 'json'), readFile('Cathedral.bin', 'arrayBuffer')
  ])
  const materials = await sourceMaterials(scene)
  const group = new THREE.Group()
  group.name = 'Cathedral · Real Volumetric'
  group.userData.realSceneCathedral = true
  group.userData.source = scene.source
  group.userData.unityOrigin = scene.unityOrigin
  group.userData.sourceCounts = scene.counts
  for (const batch of scene.meshes) {
    const mesh = new THREE.Mesh(readGeometry(batch, buffer), materials.get(batch.material + ':' + batch.baked))
    mesh.name = `${batch.role} · ${batch.material} · ${batch.sector}`
    mesh.castShadow = batch.role !== 'Architecture'
    mesh.receiveShadow = true
    if (batch.baked) {
      mesh.userData.lightmapAtlas = true
      mesh.userData.lightmapPage = 0
    } else mesh.userData.skipBake = true
    group.add(mesh)
  }
  addGlass(group)
  addSanctuaryTrim(group, materials)
  addFlames(group)
  return group
}
