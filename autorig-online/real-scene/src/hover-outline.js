import * as THREE from 'three'

// Write one binary value for the nearest fragment of each visible surface.
// MeshDepthMaterial retains Three's skinning, morph, cutout, instancing and
// displacement chunks. All members of the selection share a single silhouette.
function maskMaterial(selected) {
  const material = new THREE.MeshDepthMaterial({ blending: THREE.NoBlending, toneMapped: false })
  material.name = selected ? 'Hover · selected geometry' : 'Hover · occlusion'
  material.customProgramCacheKey = () => `real-scene-hover-${selected ? 1 : 0}`
  material.onBeforeCompile = shader => {
    const marker = '#include <logdepthbuf_fragment>'
    const end = shader.fragmentShader.indexOf(marker)
    if (end < 0) throw new Error('Three.js depth shader is missing its depth output')
    shader.fragmentShader = shader.fragmentShader.slice(0, end + marker.length) + `
      gl_FragColor = vec4(${selected ? '1.0' : '0.0'}, 0.0, 0.0, 1.0);
    }`
  }
  return material
}

function matchSurface(mask, source) {
  const alpha = source.alphaTest || (source.transparent || source.alphaHash ? .33 : 0)
  const map = alpha > 0 ? source.map ?? null : null
  const alphaMap = source.alphaMap ?? null
  const displacement = source.displacementMap ?? null
  if (mask.map !== map || mask.alphaMap !== alphaMap || mask.displacementMap !== displacement ||
      mask.side !== source.side || Boolean(mask.alphaTest) !== Boolean(alpha)) {
    mask.needsUpdate = true
  }
  mask.side = source.side
  mask.map = map
  mask.alphaMap = alphaMap
  mask.opacity = source.opacity
  mask.alphaTest = alpha
  mask.displacementMap = displacement
  mask.displacementBias = source.displacementBias ?? 0
  mask.displacementScale = source.displacementScale ?? 1
  mask.clippingPlanes = source.clippingPlanes
  mask.clipIntersection = source.clipIntersection
  mask.polygonOffset = source.polygonOffset
  mask.polygonOffsetFactor = source.polygonOffsetFactor
  mask.polygonOffsetUnits = source.polygonOffsetUnits
  mask.visible = source.visible && source.opacity > .001 && source.colorWrite !== false
}

const outlineFragment = /* glsl */ `
  uniform sampler2D silhouette;
  uniform sampler2D surfaceDepth;
  uniform vec2 texel;
  uniform float radius;
  uniform vec3 gold;
  varying vec2 uvScreen;

  void main() {
    // Never tint or darken the selected surface itself.
    if (texture2D(silhouette, uvScreen).r > .5) discard;
    float here = texture2D(surfaceDepth, uvScreen).r;
    float rim = 0.;
    float feather = 0.;
    vec2 dir = vec2(1., 0.);
    const mat2 rotate30 = mat2(.8660254, .5, -.5, .8660254);
    for (int i = 0; i < 12; i++) {
      vec2 uv = uvScreen + dir * texel * radius;
      float hit = textureLod(silhouette, uv, 0.).r;
      if (hit > 0.) {
        float sampleZ = textureLod(surfaceDepth, uv, 0.).r;
        // Keep the stroke off foreground occluders, even for a raised wrist
        // passing behind a prop. Allow a small slope across the stroke width.
        float clear = step(sampleZ, here + max(.000002, .012 * (1. - here)));
        rim = max(rim, hit * clear);
      }
      vec2 outside = uvScreen + dir * texel * (radius + 1.15);
      feather = max(feather, textureLod(silhouette, outside, 0.).r);
      dir = rotate30 * dir;
    }
    if (rim < .015) discard;
    float opacity = smoothstep(.015, .88, rim) * mix(.88, 1., feather);
    gl_FragColor = vec4(gold, opacity);
    #include <colorspace_fragment>
  }
`

export function createHoverOutline(renderer, scene, camera) {
  const selected = new Set()
  const masks = new Map()
  const size = new THREE.Vector2()
  const clearColor = new THREE.Color()
  const mask = new THREE.WebGLRenderTarget(1, 1, {
    format: THREE.RedFormat,
    type: THREE.UnsignedByteType,
    depthTexture: new THREE.DepthTexture(1, 1, THREE.UnsignedIntType),
    minFilter: THREE.LinearFilter,
    magFilter: THREE.LinearFilter,
    generateMipmaps: false,
  })
  mask.texture.name = 'Real Scene · visible selection'
  const overlay = new THREE.Scene()
  const screenCamera = new THREE.OrthographicCamera(-1, 1, 1, -1, 0, 1)
  const stroke = new THREE.ShaderMaterial({
    name: 'Real Scene · outer hover contour',
    transparent: true,
    depthTest: false,
    depthWrite: false,
    toneMapped: false,
    uniforms: {
      silhouette: { value: mask.texture },
      surfaceDepth: { value: mask.depthTexture },
      texel: { value: new THREE.Vector2() },
      radius: { value: 2 },
      gold: { value: new THREE.Color(0xffac21) },
    },
    vertexShader: `
      varying vec2 uvScreen;
      void main() {
        uvScreen = position.xy * .5 + .5;
        gl_Position = vec4(position.xy, 0., 1.);
      }
    `,
    fragmentShader: outlineFragment,
  })
  const geometry = new THREE.BufferGeometry()
  geometry.setAttribute('position', new THREE.Float32BufferAttribute([-1, -1, 0, 3, -1, 0, -1, 3, 0], 3))
  const triangle = new THREE.Mesh(geometry, stroke)
  triangle.frustumCulled = false
  overlay.add(triangle)

  function set(meshes = []) {
    selected.clear()
    for (const mesh of meshes ?? []) {
      if (mesh?.isMesh) selected.add(mesh)
    }
  }

  function replacement(source, highlight) {
    let entry = masks.get(source)
    if (!entry) {
      entry = {}
      masks.set(source, entry)
      source.addEventListener('dispose', releaseMaterial)
    }
    const key = highlight ? 'selected' : 'occluder'
    const material = entry[key] ??= maskMaterial(highlight)
    matchSurface(material, source)
    return material
  }

  function releaseMaterial(event) {
    const source = event.target
    const entry = masks.get(source)
    if (!entry) return
    source.removeEventListener('dispose', releaseMaterial)
    entry.selected?.dispose()
    entry.occluder?.dispose()
    masks.delete(source)
  }

  function draw() {
    if (!selected.size) return
    const original = []
    const hidden = []
    const background = scene.background
    const override = scene.overrideMaterial
    const target = renderer.getRenderTarget()
    const face = renderer.getActiveCubeFace()
    const mip = renderer.getActiveMipmapLevel()
    const clearAlpha = renderer.getClearAlpha()
    const autoClear = renderer.autoClear
    const shadows = renderer.shadowMap.enabled
    renderer.getClearColor(clearColor)
    if (target) size.set(target.width, target.height)
    else renderer.getDrawingBufferSize(size)
    if (!size.x || !size.y) return

    let active = false
    try {
      scene.traverseVisible(node => {
        if (node.isTransformControlsRoot || node.userData.editorOnly || node.isLine || node.isPoints || node.isSprite) {
          hidden.push(node)
          node.visible = false
          return
        }
        if (!node.isMesh || !node.material) return
        const highlight = selected.has(node)
        if (highlight && node.layers.test(camera.layers)) active = true
        original.push([node, node.material])
        node.material = Array.isArray(node.material)
          ? node.material.map(source => replacement(source, highlight))
          : replacement(node.material, highlight)
      })
      if (!active) return
      mask.setSize(size.x, size.y)
      stroke.uniforms.texel.value.set(1 / size.x, 1 / size.y)
      stroke.uniforms.radius.value = THREE.MathUtils.clamp(renderer.getPixelRatio() * 1.9, 1.5, 3.5)
      scene.background = null
      scene.overrideMaterial = null
      renderer.autoClear = false
      renderer.shadowMap.enabled = false
      renderer.setRenderTarget(mask)
      renderer.setClearColor(0x000000, 0)
      renderer.clear(true, true, false)
      renderer.render(scene, camera)
      renderer.setRenderTarget(target, face, mip)
      renderer.render(overlay, screenCamera)
    } finally {
      for (const [node, material] of original) node.material = material
      for (const node of hidden) node.visible = true
      scene.background = background
      scene.overrideMaterial = override
      renderer.autoClear = autoClear
      renderer.shadowMap.enabled = shadows
      renderer.setClearColor(clearColor, clearAlpha)
      if (renderer.getRenderTarget() !== target) renderer.setRenderTarget(target, face, mip)
    }
  }

  function dispose() {
    selected.clear()
    for (const source of masks.keys()) releaseMaterial({target: source})
    geometry.dispose()
    stroke.dispose()
    mask.dispose()
  }

  return { set, draw, dispose }
}
