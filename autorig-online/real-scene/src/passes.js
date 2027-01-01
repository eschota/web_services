import * as THREE from 'three'
import { boneKey } from './autorig/retarget.js'

// These are data images. Depth, normal and identity values are written directly
// to the target, without the beauty camera's display curve or post effects.
const fragments = {
  depth: `
    float linearDepth = clamp((vViewPosition.z - depthRange.x) / (depthRange.y - depthRange.x), 0., 1.);
    gl_FragColor = vec4(vec3(1. - linearDepth), 1.);
  `,
  normals: `
    gl_FragColor = vec4(normalize(normal) * .5 + .5, 1.);
  `,
  ids: `
    gl_FragColor = vec4(objectId, 1.);
  `,
  subjectMask: `
    gl_FragColor = vec4(objectId, 1.);
  `,
  clay: `
    vec3 n = normalize(normal);
    vec3 v = normalize(vViewPosition);
    vec3 light = normalize(vec3(-.45, .74, .83));
    float key = clamp(.34 + .66 * dot(n, light), 0., 1.);
    float edge = pow(1. - max(0., dot(n, v)), 3.);
    float specular = pow(max(0., dot(n, normalize(v + light))), 30.);
    vec3 clay = mix(vec3(.065, .077, .096), vec3(.79, .765, .72), key * key);
    clay += vec3(.08 * specular) + edge * vec3(.115, .126, .15);
    gl_FragColor = vec4(clay, 1.);
    #include <colorspace_fragment>
  `,
}

function subjectColor(id) {
  let seed = 2166136261
  for (const character of String(id)) seed = Math.imul(seed ^ character.charCodeAt(0), 16777619)
  // Reserve black for the background and keep the labels visible on black.
  return new THREE.Vector3(
    35 + (seed >>> 16 & 255) % 220,
    35 + (seed >>> 8 & 255) % 220,
    35 + (seed & 255) % 220,
  ).divideScalar(255)
}

function dataMaterial(source, pass, subject, depthRange) {
  // Starting with the built-in matcap shader preserves Three's animated
  // morph targets, skinning, instancing, clipping and cutout texture plumbing.
  const material = new THREE.MeshMatcapMaterial({
    name: `Real Scene · ${pass}`,
    side: source.side,
    flatShading: !!source.flatShading,
    fog: false,
    toneMapped: false,
    blending: THREE.NoBlending,
  })
  const binary = pass === 'subjectMask'
  const secondary = binary && source.customProgramCacheKey().includes(':real-scene-secondary-')
  material.customProgramCacheKey = () => `real-scene-${pass}${secondary ? '-secondary' : ''}`
  const color = binary ? new THREE.Vector3().setScalar(subject ? 1 : 0) : subjectColor(subject)
  material.onBeforeCompile = (shader, renderer) => {
    if (secondary) {
      // AutoRig bends hair and fabric after skinning. Keep its vertex code and
      // uniforms for the identical silhouette, without the beauty fragment code.
      const fragment = shader.fragmentShader
      source.onBeforeCompile(shader, renderer)
      shader.fragmentShader = fragment
    }
    shader.uniforms.depthRange = {value: depthRange}
    shader.uniforms.objectId = {value: color}
    const lighting = shader.fragmentShader.indexOf('vec3 viewDir =')
    if (lighting < 0) throw new Error('The Three.js matcap shader layout has changed')
    shader.fragmentShader = 'uniform vec2 depthRange;\nuniform vec3 objectId;\n'
      + shader.fragmentShader.slice(0, lighting) + fragments[pass] + '\n}'
  }
  return material
}

function syncMaterial(material, source, pass) {
  const cutout = source.alphaTest > 0 || source.transparent || source.alphaHash
  const threshold = source.alphaTest || (cutout ? .35 : 0)
  const map = cutout ? source.map ?? null : null
  const normalMap = pass === 'normals' ? source.normalMap ?? null : null
  if (material.map !== map || material.normalMap !== normalMap
      || material.alphaMap !== (source.alphaMap ?? null)
      || material.displacementMap !== (source.displacementMap ?? null)
      || material.side !== source.side || Boolean(material.alphaTest) !== Boolean(threshold)) {
    material.needsUpdate = true
  }
  material.map = map
  material.alphaMap = source.alphaMap ?? null
  material.opacity = source.opacity
  material.alphaTest = threshold
  material.side = source.side
  material.visible = source.visible && source.opacity > .001
  material.normalMap = normalMap
  if (normalMap && source.normalScale) material.normalScale.copy(source.normalScale)
  material.displacementMap = source.displacementMap ?? null
  material.displacementScale = source.displacementScale ?? 1
  material.displacementBias = source.displacementBias ?? 0
  material.clippingPlanes = source.clippingPlanes
  material.clipIntersection = source.clipIntersection
  if (pass === 'subjectMask') {
    material.depthTest = true
    material.depthWrite = true
    material.polygonOffset = source.polygonOffset
    material.polygonOffsetFactor = source.polygonOffsetFactor
    material.polygonOffsetUnits = source.polygonOffsetUnits
    material.visible &&= source.colorWrite !== false
  }
}

const joints = [
  'head', 'neck', 'rightarm', 'rightforearm', 'righthand', 'leftarm', 'leftforearm', 'lefthand',
  'rightupleg', 'rightleg', 'rightfoot', 'leftupleg', 'leftleg', 'leftfoot',
  'righteye', 'lefteye', 'rightear', 'leftear',
]
const segments = [
  [1, 2], [1, 5], [2, 3], [3, 4], [5, 6], [6, 7], [1, 8], [8, 9], [9, 10],
  [1, 11], [11, 12], [12, 13], [1, 0], [0, 14], [14, 16], [0, 15], [15, 17],
]

function skeletonImage() {
  const canvas = document.createElement('canvas')
  const context = canvas.getContext('2d', {alpha: false})
  const map = new THREE.CanvasTexture(canvas)
  map.minFilter = map.magFilter = THREE.LinearFilter
  map.generateMipmaps = false
  map.colorSpace = THREE.SRGBColorSpace
  const projection = new THREE.OrthographicCamera(-1, 1, 1, -1, 0, 1)
  const layer = new THREE.Scene()
  const plane = new THREE.Mesh(new THREE.PlaneGeometry(2, 2), new THREE.MeshBasicMaterial({
    map, depthTest: false, depthWrite: false, toneMapped: false, fog: false,
  }))
  plane.frustumCulled = false
  layer.add(plane)
  const clip = new THREE.Matrix4()
  const viewport = new THREE.Vector2()
  const point = new THREE.Vector3()

  function project(bone) {
    if (!bone) return
    point.setFromMatrixPosition(bone.matrixWorld).applyMatrix4(clip)
    if (point.z < -1 || point.z > 1 || !Number.isFinite(point.x + point.y)) return
    return [(point.x * .5 + .5) * canvas.width, (.5 - .5 * point.y) * canvas.height]
  }

  function link(a, b, color, radius, alpha) {
    if (!a || !b) return
    const dx = b[0] - a[0]
    const dy = b[1] - a[1]
    const length = Math.hypot(dx, dy)
    if (!(length > .01)) return
    context.fillStyle = color
    context.globalAlpha = alpha
    context.beginPath()
    context.ellipse((a[0] + b[0]) / 2, (a[1] + b[1]) / 2, length / 2, radius,
      Math.atan2(dy, dx), 0, Math.PI * 2)
    context.fill()
  }

  function dot(p, color, size) {
    if (!p) return
    context.fillStyle = color
    context.globalAlpha = 1
    context.beginPath()
    context.arc(p[0], p[1], size, 0, Math.PI * 2)
    context.fill()
  }

  function drawRig(root, radius) {
    const bones = new Map()
    root.traverseVisible(node => {
      if (node.isBone) bones.set(boneKey(node.name), node)
    })
    if (!bones.size) return
    const color = index => `hsl(${index * 20},100%,50%)`
    if (!bones.has('neck') && bones.has('spine2')) bones.set('neck', bones.get('spine2'))
    if (!bones.has('hips') || !bones.has('neck')) {
      let n = 0
      for (const bone of bones.values()) {
        if (!bone.parent?.isBone) continue
        const a = project(bone.parent), b = project(bone)
        const lineColor = color(n++)
        link(a, b, lineColor, radius * .65, .7)
        dot(b, lineColor, radius * .69)
      }
      return
    }
    const points = joints.map(name => project(bones.get(name)))
    if (points[14] && points[15]) {
      const left = points[14], right = points[15]
      const separation = Math.hypot(left[0] - right[0], left[1] - right[1])
      points[0] = [(left[0] + right[0]) / 2, (left[1] + right[1]) / 2 + separation * .36]
    }
    segments.forEach(([a, b], i) => link(points[a], points[b], color(i), radius, .68))
    points.forEach((p, i) => dot(p, color(i), radius))
    for (const side of ['left', 'right']) {
      const hand = project(bones.get(side + 'hand'))
      for (const [index, digit] of ['thumb', 'index', 'middle', 'ring', 'pinky'].entries()) {
        let previous = hand
        for (let n = 1; n <= 4; n++) {
          const p = project(bones.get(side + 'hand' + digit + n))
          if (p) {
            link(previous, p, color(index * 3), radius * .34, .9)
            dot(p, '#ff6b5f', radius * .44)
            previous = p
          }
        }
      }
    }
  }

  function render(renderer, camera, subjects) {
    const target = renderer.getRenderTarget()
    if (target) viewport.set(target.width, target.height)
    else renderer.getDrawingBufferSize(viewport)
    if (canvas.width !== viewport.x || canvas.height !== viewport.y) {
      canvas.width = viewport.x
      canvas.height = viewport.y
    }
    clip.multiplyMatrices(camera.projectionMatrix, camera.matrixWorldInverse)
    context.fillStyle = '#000'
    context.globalAlpha = 1
    context.fillRect(0, 0, canvas.width, canvas.height)
    for (const subject of subjects) drawRig(subject, Math.max(2.3, Math.min(canvas.width, canvas.height) / 148))
    map.needsUpdate = true
    renderer.render(layer, projection)
  }

  function dispose() {
    plane.geometry.dispose()
    plane.material.dispose()
    map.dispose()
    canvas.width = canvas.height = 1
  }
  return { render, dispose }
}

// Resolve the labels into a single-sample buffer. The beauty viewport uses
// MSAA, which would otherwise mix unrelated object colours at every outline.
function labelImage() {
  const size = new THREE.Vector2()
  const target = new THREE.WebGLRenderTarget(1, 1, {
    minFilter: THREE.NearestFilter, magFilter: THREE.NearestFilter, samples: 0,
  })
  const camera = new THREE.OrthographicCamera(-1, 1, 1, -1, 0, 1)
  const layer = new THREE.Scene()
  const screen = new THREE.Mesh(new THREE.PlaneGeometry(2, 2), new THREE.ShaderMaterial({
    uniforms: {labels: {value: target.texture}},
    vertexShader: 'varying vec2 vUv; void main(){vUv=uv;gl_Position=vec4(position.xy,0.,1.);}',
    fragmentShader: 'uniform sampler2D labels; varying vec2 vUv; void main(){gl_FragColor=texture2D(labels,vUv);}',
    depthTest: false, depthWrite: false, toneMapped: false,
  }))
  screen.frustumCulled = false
  layer.add(screen)
  function render(renderer, scene, eye) {
    const destination = renderer.getRenderTarget()
    const face = renderer.getActiveCubeFace()
    const mip = renderer.getActiveMipmapLevel()
    if (destination) size.set(destination.width, destination.height)
    else renderer.getDrawingBufferSize(size)
    target.setSize(size.x, size.y)
    try {
      renderer.setRenderTarget(target)
      renderer.render(scene, eye)
    } finally {
      renderer.setRenderTarget(destination, face, mip)
    }
    renderer.render(layer, camera)
  }
  function dispose() {
    screen.material.dispose()
    screen.geometry.dispose()
    target.dispose()
  }
  return { render, dispose }
}

export function createPasses(renderer, scene) {
  const cache = new Map()
  const depthRange = new THREE.Vector2()
  const skeleton = skeletonImage()
  const labels = labelImage()
  const clearColor = new THREE.Color()

  function materialFor(source, pass, subject) {
    const key = source.uuid + '/' + pass + '/' + subject
    let material = cache.get(key)
    if (!material) {
      material = dataMaterial(source, pass, subject, depthRange)
      cache.set(key, material)
    }
    syncMaterial(material, source, pass)
    return material
  }

  function render(camera, pass, selection) {
    if (pass !== 'pose' && !Object.hasOwn(fragments, pass)) throw new Error(`Unknown technical pass: ${pass}`)
    const mask = pass === 'subjectMask'
    if (mask && !(selection instanceof Set)) throw new TypeError('The subject mask requires a Set of scene IDs')
    const subjects = []
    const renderables = []
    const hidden = []
    const originals = []
    scene.updateMatrixWorld()
    camera.updateWorldMatrix(true, false)
    scene.traverseVisible(node => {
      if (node.userData.subject != null) subjects.push(node)
      if (node.isMesh || node.isSprite || node.isLine || node.isPoints) renderables.push(node)
    })
    const near = Math.max(camera.near, Number(camera.userData.depthNear) || .025)
    const far = Math.max(near + .001, Math.min(camera.far, Number(camera.userData.depthFar) || 12))
    depthRange.set(near, far)
    const background = scene.background
    const override = scene.overrideMaterial
    const autoClear = renderer.autoClear
    const shadows = renderer.shadowMap.enabled
    const alpha = renderer.getClearAlpha()
    renderer.getClearColor(clearColor)
    try {
      renderer.autoClear = true
      renderer.shadowMap.enabled = false
      renderer.setClearColor(0x000000, 1)
      scene.background = null
      scene.overrideMaterial = null
      if (pass === 'pose') {
        skeleton.render(renderer, camera, subjects)
        return
      }
      const used = new Set()
      for (const node of renderables) {
        let root = node
        let helper = false
        while (root && root.userData.subject == null) {
          if (root.userData.editorOnly || root.isTransformControlsRoot || root.isLightHelper) helper = true
          root = root.parent
        }
        if ((!root && !mask) || helper || !node.isMesh || !node.material) {
          hidden.push(node)
          node.visible = false
          continue
        }
        // Socket mesh descendants inherit the character ID. A socket layer can
        // also be requested explicitly without selecting its whole character.
        const subject = mask
          ? !!((root && selection.has(root.userData.subject)) ||
              (typeof node.userData.sceneAttachment === 'string' && selection.has(node.userData.sceneAttachment)))
          : root.userData.subject
        const replace = source => {
          used.add(source.uuid)
          return materialFor(source, pass, subject)
        }
        originals.push([node, node.material])
        node.material = Array.isArray(node.material) ? node.material.map(replace) : replace(node.material)
      }
      for (const [key, material] of cache) {
        if (!used.has(key.split('/', 1)[0])) {
          material.dispose()
          cache.delete(key)
        }
      }
      if (pass === 'ids' || mask) labels.render(renderer, scene, camera)
      else renderer.render(scene, camera)
    } finally {
      for (const [node, original] of originals) node.material = original
      for (const node of hidden) node.visible = true
      scene.background = background
      scene.overrideMaterial = override
      renderer.autoClear = autoClear
      renderer.shadowMap.enabled = shadows
      renderer.setClearColor(clearColor, alpha)
    }
  }

  function dispose() {
    for (const material of cache.values()) material.dispose()
    cache.clear()
    skeleton.dispose()
    labels.dispose()
  }
  return { render, dispose }
}
