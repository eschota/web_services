import * as THREE from 'three'
import { atmosphereFragment, brightFragment, presentFragment, quadVertex, volumeFilterFragment } from './lighting/atmosphere.js'

export const DEFAULT_LIGHTING = Object.freeze({
  exposure: 1.08,
  fog: 0.022,
  shafts: 0.85,
  bloom: 0.22,
  shadows: true,
})

const studioBackground = 0x242931
const windowDirection = new THREE.Vector3(-9.25, 9.28, -3.72)
const actorTarget = new THREE.Vector3(0, 1.05, 0)

function createPass(name, fragmentShader, parameters, options = {}) {
  const uniforms = {}
  for (const [key, value] of Object.entries(parameters)) uniforms[key] = { value }
  return new THREE.ShaderMaterial({
    name,
    uniforms,
    vertexShader: quadVertex,
    fragmentShader,
    depthWrite: false,
    depthTest: false,
    toneMapped: false,
    ...options,
  })
}

function qualityTier(renderer) {
  const gl = renderer.getContext()
  const info = gl.getExtension('WEBGL_debug_renderer_info')
  const chip = info && gl.getParameter(info.UNMASKED_RENDERER_WEBGL)
  const slow = /swiftshader|llvmpipe|microsoft basic|software rasterizer/i.test(chip || '')
  const hdr = renderer.extensions.has('EXT_color_buffer_float')
  const msaa = !slow && hdr && renderer.capabilities.maxSamples >= 4 ? 4 : 0
  return { slow, hdr, msaa }
}

function createTargets(tier) {
  const type = tier.hdr ? THREE.HalfFloatType : THREE.UnsignedByteType
  const beauty = new THREE.WebGLRenderTarget(1, 1, {
    type,
    samples: tier.msaa,
    depthTexture: new THREE.DepthTexture(1, 1, THREE.UnsignedIntType),
  })
  const volume = new THREE.WebGLRenderTarget(1, 1, {
    type, minFilter: THREE.NearestFilter, magFilter: THREE.NearestFilter, depthBuffer: false,
  })
  const highlights = new THREE.WebGLRenderTarget(1, 1, {
    type, generateMipmaps: true, minFilter: THREE.LinearMipmapLinearFilter, depthBuffer: false,
  })
  const filtered = volume.clone()
  beauty.texture.name = 'Real Scene • HDR'
  volume.texture.name = 'Real Volumetric • in-scattering'
  filtered.texture.name = 'Real Volumetric • bilateral resolve'
  highlights.texture.name = 'Real Scene • highlight pyramid'
  return { beauty, volume, filtered, highlights }
}

async function loadCathedralProbe() {
  const url = new URL('lighting/cathedral.rgba16f', new URL(import.meta.env.BASE_URL, window.location.href))
  const response = await fetch(url)
  if (!response.ok) throw new Error(`Cathedral probe HTTP ${response.status}`)
  const buffer = new Uint16Array(await response.arrayBuffer())
  if (buffer.length !== 1024 * 512 * 4) throw new Error('Unexpected Cathedral reflection-probe dimensions')
  const probe = new THREE.DataTexture(buffer, 1024, 512, THREE.RGBAFormat, THREE.HalfFloatType)
  probe.mapping = THREE.EquirectangularReflectionMapping
  probe.colorSpace = THREE.LinearSRGBColorSpace
  probe.magFilter = probe.minFilter = THREE.LinearFilter
  probe.name = 'Real Volumetric • Cathedral reflection probe'
  probe.needsUpdate = true
  return probe
}

function makeWindowCookie() {
  const image = document.createElement('canvas')
  image.width = image.height = 512
  const ctx = image.getContext('2d')
  ctx.fillStyle = '#000'
  ctx.fillRect(0, 0, 512, 512)
  const glass = ctx.createLinearGradient(105, 0, 405, 0)
  glass.addColorStop(0, '#5991c8')
  glass.addColorStop(.22, '#ffd379')
  glass.addColorStop(.44, '#fff6d6')
  glass.addColorStop(.70, '#f4da99')
  glass.addColorStop(1, '#a86a5d')
  ctx.filter = 'blur(3px)'
  ctx.fillStyle = glass
  for (const x of [122, 214, 306]) {
    ctx.beginPath()
    ctx.moveTo(x, 447)
    ctx.lineTo(x, 159)
    ctx.quadraticCurveTo(x, 103, x + 42, 67)
    ctx.quadraticCurveTo(x + 84, 103, x + 84, 159)
    ctx.lineTo(x + 84, 447)
    ctx.closePath()
    ctx.fill()
    ctx.fillStyle = '#000'
    ctx.fillRect(x, 187, 84, 10)
    ctx.fillRect(x, 356, 84, 7)
    ctx.fillRect(x + 39, 130, 6, 316)
    ctx.fillStyle = glass
  }
  const texture = new THREE.CanvasTexture(image)
  texture.colorSpace = THREE.SRGBColorSpace
  texture.name = 'Clerestory · amber and cobalt panes'
  return texture
}

function makeRig(tier) {
  const rig = new THREE.Group()
  rig.name = 'Real Scene · studio lighting'
  rig.userData.studioLighting = true
  const sanctuary = new THREE.Group()
  sanctuary.matrixAutoUpdate = false
  sanctuary.name = 'Cathedral · light positions'
  rig.add(sanctuary)
  const sun = new THREE.DirectionalLight(0xffe5b9, 2.36)
  sun.name = 'Cathedral · south clerestory'
  sun.position.copy(windowDirection).add(actorTarget)
  sun.target.position.copy(actorTarget)
  sun.shadow.mapSize.setScalar(tier.slow ? 1024 : 2048)
  Object.assign(sun.shadow.camera, {
    left: -8.5, right: 8.5, top: 8.5, bottom: -8.5, near: .12, far: 38,
  })
  sun.shadow.camera.updateProjectionMatrix()
  sun.shadow.normalBias = .012
  sun.shadow.bias = -.00012
  sun.shadow.radius = 2.6
  sanctuary.add(sun, sun.target)

  const hemi = new THREE.HemisphereLight(0xafccff, 0x997766, .58)
  hemi.name = 'Cool sky / floor bounce'
  const key = new THREE.SpotLight(0xffefdf, 19, 6.2, .435, .96, 2)
  key.name = 'Portrait key'
  key.position.set(-2.1, 3.4, 2.55)
  key.target.position.copy(actorTarget)
  const fill = new THREE.DirectionalLight(0x9bbcff, .38)
  fill.name = 'Portrait fill'
  fill.position.set(3, 2.7, 4)
  const bounce = new THREE.SpotLight(0xfff4e6, 3.7, 4.5, .63, .87, 2)
  bounce.name = 'Portrait bounce card'
  bounce.position.set(.88, 1.52, 1.94)
  bounce.target.position.set(0, 1.34, 0)
  const candles = [-1, 1].map(sign => {
    const light = new THREE.PointLight(0xffa150, 1.95, 4.7, 2)
    light.name = 'Altar flame'
    light.position.set(sign * 1.32, 1.47, -1.26)
    return light
  })
  const stainedLight = new THREE.SpotLight(0xffe1ab, 575, 25, .285, .23, 2)
  stainedLight.position.set(-9.25, 10.9, -4.42)
  stainedLight.target.position.set(.82, .18, -.98)
  stainedLight.name = 'Cathedral · illuminated glass'
  stainedLight.map = makeWindowCookie()
  for (const light of [hemi, key, fill, bounce, stainedLight, ...candles]) light.userData.noBake = true
  rig.add(hemi, key, key.target, fill, bounce, bounce.target)
  sanctuary.add(stainedLight, stainedLight.target, ...candles)
  return { rig, sanctuary, sun, key, fill, hemi, candles, stainedLight }
}

export function createLighting(renderer, scene, camera) {
  const previous = {
    background: scene.background,
    environment: scene.environment,
    environmentIntensity: scene.environmentIntensity,
    toneMapping: renderer.toneMapping,
    exposure: renderer.toneMappingExposure,
    shadow: renderer.shadowMap.enabled,
    shadowType: renderer.shadowMap.type,
    colorSpace: renderer.outputColorSpace,
  }
  const settings = { ...DEFAULT_LIGHTING }
  const tier = qualityTier(renderer)
  const { beauty, volume, filtered, highlights } = createTargets(tier)
  const { rig, sanctuary, sun, key, fill, hemi, candles, stainedLight } = makeRig(tier)
  scene.add(rig)
  if (!scene.background) scene.background = new THREE.Color(studioBackground)
  renderer.outputColorSpace = THREE.SRGBColorSpace
  renderer.toneMapping = THREE.ACESFilmicToneMapping
  renderer.shadowMap.type = THREE.PCFSoftShadowMap

  let disposed = false
  let environment
  const inverseChurch = new THREE.Matrix4()
  const clipToWorld = new THREE.Matrix4()
  const eye = new THREE.Vector3()
  const size = new THREE.Vector2()
  const pixel = new THREE.Vector2(1, 1)
  const fogPixel = new THREE.Vector2(1, 1)
  const highlightOffset = new THREE.Vector2(1, 1)
  const fullscreen = new THREE.BufferGeometry()
  fullscreen.setAttribute('position', new THREE.Float32BufferAttribute([-1, -1, 0, 3, -1, 0, -1, 3, 0], 3))
  const nearCam = new THREE.OrthographicCamera(-1, 1, 1, -1, 0, 1)
  const blit = new THREE.Scene()

  const fogPass = createPass('Real Volumetric • Cathedral', atmosphereFragment, {
    zBuffer: beauty.depthTexture, sunMap: null, worldToSun: sun.shadow.matrix,
    clipToWorld, worldToChurch: inverseChurch, eyePosition: eye,
    density: settings.fog, strength: settings.shafts,
    clock: 0, cathedral: false, shadowed: false, ortho: false,
  }, { defines: { STEPS: tier.slow ? 12 : 42 } })
  const filterPass = createPass('Real Volumetric • resolve', volumeFilterFragment, {
    sourceVolume: volume.texture, fogPixel,
  })
  const highlightPass = createPass('Real Scene • bloom', brightFragment, {
    beauty: beauty.texture, offset: highlightOffset, threshold: tier.hdr ? 1.06 : .86,
  })
  const finalPass = createPass('Real Scene • display', presentFragment, {
    beauty: beauty.texture, zBuffer: beauty.depthTexture, highlights: highlights.texture,
    atmosphere: filtered.texture, pixel, fogPixel, fogDensity: settings.fog,
    clipToView: camera.projectionMatrixInverse, glow: settings.bloom, cameraNear: camera.near,
    ortho: false, useFog: true, cathedral: false, focus: 0, lensBlur: 0, blurLimit: 12,
  }, {
    toneMapped: true, dithering: !tier.slow,
    defines: { DOF_TAPS: tier.slow ? 9 : 24, ...(!tier.msaa && !tier.slow && { ANTIALIAS: 1 }) },
  })
  const screen = new THREE.Mesh(fullscreen, finalPass)
  screen.frustumCulled = false
  blit.add(screen)

  const ready = loadCathedralProbe().then(texture => {
    if (disposed) return texture.dispose()
    environment = texture
    if (!scene.environment || scene.environment === previous.environment) {
      scene.environment = texture
      scene.environmentIntensity = .56
    }
  }).catch(error => console.warn('Real Scene environment:', error.message))

  function resize() {
    renderer.getDrawingBufferSize(size)
    const w = Math.max(1, size.x)
    const h = Math.max(1, size.y)
    if (beauty.width === w && beauty.height === h) return
    const scale = tier.slow ? 4 : 2
    beauty.setSize(w, h)
    volume.setSize(Math.ceil(w / scale), Math.ceil(h / scale))
    filtered.setSize(volume.width, volume.height)
    highlights.setSize(Math.ceil(w / 4), Math.ceil(h / 4))
    pixel.set(1 / w, 1 / h)
    fogPixel.set(1 / volume.width, 1 / volume.height)
    highlightOffset.set(1.25 / w, 1.25 / h)
    finalPass.uniforms.blurLimit.value = Math.min(21, w * .013)
  }

  function set(options = {}) {
    for (const [key, minimum, maximum] of [
      ['exposure', .05, 5], ['fog', 0, .4], ['shafts', 0, 6], ['bloom', 0, 2],
    ]) {
      if (Number.isFinite(options[key])) settings[key] = THREE.MathUtils.clamp(options[key], minimum, maximum)
    }
    if ('shadows' in options) settings.shadows = Boolean(options.shadows)
    renderer.toneMappingExposure = settings.exposure
    renderer.shadowMap.enabled = settings.shadows
    sun.castShadow = settings.shadows
    fogPass.uniforms.density.value = settings.fog
    fogPass.uniforms.strength.value = settings.shafts
    finalPass.uniforms.fogDensity.value = settings.fog
    finalPass.uniforms.useFog.value = settings.fog > 0
    finalPass.uniforms.glow.value = settings.bloom
  }

  function studio(seconds) {
    let cathedral
    scene.traverseVisible(object => {
      if (!cathedral && object.userData.realSceneCathedral) cathedral = object
    })
    const active = Boolean(cathedral)
    fogPass.uniforms.cathedral.value = active
    finalPass.uniforms.cathedral.value = active
    sun.intensity = active ? .55 : 1.9
    hemi.intensity = active ? .48 : 1.22
    key.intensity = active ? 25 : 23
    fill.intensity = active ? .32 : 1.08
    stainedLight.intensity = active ? 635 : 0
    for (let i = 0; i < candles.length; i++) {
      const moment = seconds * 3.2 + i * 2.9
      candles[i].intensity = active ? 1.18 + .10 * Math.sin(moment) + .06 * Math.sin(moment * 2.6) : 0
    }
    if (active) {
      cathedral.updateWorldMatrix(true, false)
      inverseChurch.copy(cathedral.matrixWorld).invert()
      sanctuary.matrix.copy(cathedral.matrixWorld)
    } else {
      inverseChurch.identity()
      sanctuary.matrix.identity()
    }
    sanctuary.matrixWorldNeedsUpdate = true
    if (environment && (!scene.environment || scene.environment === environment)) {
      scene.environment = active ? environment : previous.environment
      scene.environmentIntensity = active ? .56 : previous.environmentIntensity
    }
  }

  function draw(target, material) {
    screen.material = material
    renderer.setRenderTarget(target)
    renderer.render(blit, nearCam)
  }

  function render(activeCamera = camera, seconds = 0) {
    if (disposed) return
    resize()
    studio(seconds)
    const target = renderer.getRenderTarget()
    const clear = renderer.autoClear
    renderer.autoClear = true
    try {
      renderer.setRenderTarget(beauty)
      renderer.render(scene, activeCamera)
      if (settings.fog > 0) {
        clipToWorld.multiplyMatrices(activeCamera.matrixWorld, activeCamera.projectionMatrixInverse)
        eye.setFromMatrixPosition(activeCamera.matrixWorld)
        fogPass.uniforms.sunMap.value = sun.shadow.map?.texture ?? null
        fogPass.uniforms.shadowed.value = Boolean(settings.shadows && sun.shadow.map)
        fogPass.uniforms.ortho.value = activeCamera.isOrthographicCamera === true
        fogPass.uniforms.clock.value = seconds
        draw(volume, fogPass)
        draw(filtered, filterPass)
      }
      if (settings.bloom > 0) draw(highlights, highlightPass)
      finalPass.uniforms.clipToView.value = activeCamera.projectionMatrixInverse
      finalPass.uniforms.cameraNear.value = activeCamera.near
      finalPass.uniforms.ortho.value = activeCamera.isOrthographicCamera === true
      const { aperture = 5.6, focusDistance = 0 } = activeCamera.userData
      const focal = activeCamera.isPerspectiveCamera ? activeCamera.getFocalLength() * .001 : 0
      finalPass.uniforms.focus.value = focusDistance
      finalPass.uniforms.lensBlur.value = aperture > 0 && focusDistance > focal && focal > 0
        ? .5 * (focal * focal) * beauty.width / (aperture * (focusDistance - focal) * activeCamera.getFilmWidth() * .001)
        : 0
      draw(target, finalPass)
    } finally {
      renderer.setRenderTarget(target)
      renderer.autoClear = clear
    }
  }

  function dispose() {
    if (disposed) return
    disposed = true
    scene.remove(rig)
    sun.shadow.dispose()
    stainedLight.map.dispose()
    stainedLight.shadow.dispose()
    for (const resource of [beauty, highlights, volume, filtered, fogPass, filterPass, finalPass, highlightPass, fullscreen]) resource.dispose()
    if (scene.environment === environment) {
      scene.environment = previous.environment
      scene.environmentIntensity = previous.environmentIntensity
    }
    environment?.dispose()
    scene.background = previous.background
    renderer.toneMapping = previous.toneMapping
    renderer.toneMappingExposure = previous.exposure
    renderer.outputColorSpace = previous.colorSpace
    renderer.shadowMap.enabled = previous.shadow
    renderer.shadowMap.type = previous.shadowType
  }

  set()
  resize()
  function aimAtAction(point) {
    const delta=point ? new THREE.Vector3(point.x,point.y-1,point.z) : new THREE.Vector3()
    for(const lamp of [key,rig.getObjectByName('Portrait bounce card')]){
      if(!lamp)continue
      lamp.userData.studioPosition??=lamp.position.clone()
      lamp.target.userData.studioPosition??=lamp.target.position.clone()
      lamp.position.copy(lamp.userData.studioPosition).add(delta)
      lamp.target.position.copy(lamp.target.userData.studioPosition).add(delta)
    }
    sun.position.copy(windowDirection).add(actorTarget).add(delta)
    sun.target.position.copy(actorTarget).add(delta)
  }
  return { render, resize, set, dispose, ready, rig, settings, aimAtAction }
}
