import { withSlotLibrary } from './slot-library.js'
import { Group, LoadingManager, Mesh, MeshStandardMaterial } from 'three'
import { GLTFLoader } from 'three/addons/loaders/GLTFLoader.js'
import { DRACOLoader } from 'three/addons/loaders/DRACOLoader.js'
import { MeshoptDecoder } from 'three/addons/libs/meshopt_decoder.module.js'

const api = '/scene/api'
const codecPath = api + '/codecs/'
const modelPattern = /\.(?:glb|gltf|vrm|fbx|obj|stl|dae|ply|3ds|usdz|realscene\.json)$/i
const sidecarPattern = /\.(?:bin|mtl|jpe?g|png|webp|tga|bmp|ktx2|dds|gif|hdr|exr|avif|svg|tiff?)$/i
const draco = new DRACOLoader().setDecoderPath(codecPath).setWorkerLimit(2)
let renderer

export function configureModelRenderer(webglRenderer) {
  renderer = webglRenderer
}

async function request(url, options) {
  const response = await fetch(url, { ...options, redirect: 'error' })
  if (!response.ok) {
    const result = await response.json().catch(() => ({}))
    throw new Error(result.error || 'The model library returned HTTP ' + response.status)
  }
  return response.json()
}

export async function uploadFile(file,progress) {
  if (!file?.size || !file.name) throw new Error('Choose a non-empty file.')
  if (file.size > 512 * 1024 ** 2) throw new Error(file.name + ' exceeds 512 MB.')
  if (/\.realscene\.json$/i.test(file.name) && file.size > 128 * 1024 ** 2) {
    throw new Error('Real Scene exchange files are limited to 128 MB.')
  }
  if(progress)return new Promise((resolve,reject)=>{
    const xhr=new XMLHttpRequest()
    xhr.open('POST',api+'/assets?name='+encodeURIComponent(file.name))
    xhr.responseType='json'
    xhr.setRequestHeader('Content-Type','application/octet-stream')
    xhr.upload.onprogress=e=>{if(e.lengthComputable)progress(file.name,Math.floor(100*e.loaded/e.total))}
    xhr.onload=()=>xhr.status>=200&&xhr.status<300&&xhr.response?.id?resolve(xhr.response):reject(Error(xhr.response?.error||'Could not import '+file.name))
    xhr.onerror=xhr.onabort=()=>reject(Error('Transfer interrupted. Import '+file.name+' again.'))
    xhr.send(file)
  })
  return request(api + '/assets?name=' + encodeURIComponent(file.name), {
    method: 'POST',
    body: file,
    headers: { 'Content-Type': 'application/octet-stream' }
  })
}

// One import can have many models, plus geometry buffers, material libraries
// and texture maps. A scene needs only each model's URL to restore the links.
export async function uploadFiles(input,progress) {
  const files = Array.from(input)
  const models = files.filter(file => modelPattern.test(file.name))
  if (!models.length) throw new Error('Select a 3D model and its accompanying textures or buffers.')
  const selected = files.filter(file => modelPattern.test(file.name) || sidecarPattern.test(file.name))
  if (!selected.some(file => sidecarPattern.test(file.name))) {
    const records = []
    for (const file of models) records.push(await uploadFile(file,progress))
    return records
  }
  const entries = []
  for (const file of selected) {
    const record = await uploadFile(file,progress)
    entries.push({ path: file.webkitRelativePath || file.name, id: record.id })
  }
  const bundle = await request(api + '/bundles', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ files: entries })
  })
  return bundle.models
}

function normalPath(value) {
  const path = []
  for (const component of value.replaceAll('\\', '/').split('/')) {
    if (!component || component === '.') continue
    if (component === '..') path.pop()
    else path.push(component)
  }
  return path.join('/')
}

function decodePath(value) {
  try {
    return decodeURIComponent(value)
  } catch {
    return value
  }
}

async function modelResources(modelUrl) {
  const manager = new LoadingManager()
  const source = new URL(modelUrl, location.href)
  const isUploaded = /^\/scene\/api\/assets\/[a-f0-9]{64}$/.test(source.pathname)
  const isBundled = /^\/scene\/(?:sura|autorig|cathedral)\//.test(source.pathname)
  if (source.origin !== location.origin || source.username || source.password ||
      (!isUploaded && !isBundled && source.protocol !== 'blob:')) {
    throw new Error('Import model files from this studio or your computer.')
  }
  const bundle = source.searchParams.get('bundle')
  if (bundle && !/^[0-9a-f]{64}$/.test(bundle)) throw new Error('Invalid model resource bundle.')
  const files = bundle ? await request(api + '/bundles/' + encodeURIComponent(bundle)) : []
  const paths = new Map(files.map(file => [file.path, file]))
  const uniqueNames = new Map()
  for (const file of files) {
    const key = file.path.split('/').pop().toLowerCase()
    uniqueNames.set(key, uniqueNames.has(key) ? null : file)
  }
  const entry = source.searchParams.get('entry') || ''
  const parent = entry.slice(0, entry.lastIndexOf('/') + 1)
  const missing = new Set()
  function resolve(reference, folder = parent) {
    const path = decodePath(reference.split(/[?#]/)[0])
    const key = normalPath(folder + path)
    return paths.get(key) || paths.get(normalPath(path)) || uniqueNames.get(key.split('/').pop().toLowerCase())
  }
  manager.setURLModifier(raw => {
    if (/^data:/i.test(raw)) return raw
    const absolute = new URL(raw, location.href)
    if (absolute.protocol === 'blob:' && absolute.origin === location.origin) return absolute.href
    if (absolute.href === source.href) return source.href
    if (absolute.origin === location.origin && absolute.pathname.startsWith(codecPath)) return absolute.href
    // Three resolves native sidecars against the main model URL before
    // calling the modifier. Only resolve the files in this selected bundle.
    const prefix = source.pathname.slice(0, source.pathname.lastIndexOf('/') + 1)
    const path = absolute.pathname.startsWith(prefix) ? absolute.pathname.slice(prefix.length) : raw
    const item = resolve(path)
    if (item) return new URL(api + '/assets/' + item.id, location.href).href
    if (absolute.origin === location.origin && isBundled && absolute.pathname.startsWith(prefix)) return absolute.href
    missing.add(path.split('/').pop())
    throw new Error('Missing model resource ' + path.split('/').pop() + '. Select the model and its files together.')
  })
  manager.onError = url => missing.add(decodePath(url.split('/').pop()))
  return { manager, resolve, paths, missing, source }
}

async function loadGltf(url, resources) {
  const loader = withSlotLibrary(new GLTFLoader(resources.manager))
  loader.setDRACOLoader(draco).setMeshoptDecoder(MeshoptDecoder)
  if (renderer) {
    const { KTX2Loader } = await import('three/addons/loaders/KTX2Loader.js')
    // KTX2Loader's own manager is also used for resolving relative image URIs.
    const transcoder = new KTX2Loader(resources.manager).setTranscoderPath(codecPath).detectSupport(renderer)
    loader.setKTX2Loader(transcoder)
    try {
      return await loader.loadAsync(url)
    } finally {
      if (transcoder.transcoderPending) transcoder.dispose()
    }
  }
  return loader.loadAsync(url)
}

async function loadObj(url, resources) {
  const { OBJLoader } = await import('three/addons/loaders/OBJLoader.js')
  const loader = new OBJLoader(resources.manager)
  const response = await fetch(url, { redirect: 'error' })
  if (!response.ok) throw new Error('Could not read OBJ geometry.')
  const source = await response.text()
  const mtllib = /^\s*mtllib\s+(.+?)\s*$/im.exec(source)?.[1]
  if (mtllib) {
    const file = resources.resolve(mtllib)
    if (file) {
      const { MTLLoader } = await import('three/addons/loaders/MTLLoader.js')
      const material = await fetch(api + '/assets/' + file.id, { redirect: 'error' })
      if (!material.ok) throw new Error('Could not read OBJ materials.')
      const base = file.path.slice(0, file.path.lastIndexOf('/') + 1)
      const mtl = new MTLLoader(resources.manager).parse(await material.text(), base)
      mtl.preload()
      loader.setMaterials(mtl)
    } else resources.missing.add(mtllib)
  }
  return loader.parse(source)
}

async function parseModel(url, extension, resources) {
  const { manager, paths } = resources
  if (extension === 'realscene.json') {
    const data = await request(url)
    const { importUnityScene } = await import('./baker.js')
    return importUnityScene(data)
  }
  if (extension === 'glb' || extension === 'gltf' || extension === 'vrm') {
    const gltf = await loadGltf(url, resources)
    gltf.scene.animations = gltf.animations
    return gltf.scene
  }
  if (Array.from(paths.keys()).some(path => /\.tga$/i.test(path)) || extension === 'fbx') {
    const { TGALoader } = await import('three/addons/loaders/TGALoader.js')
    manager.addHandler(/\.tga$/i, new TGALoader(manager))
  }
  if (extension === 'obj') return loadObj(url, resources)
  if (extension === 'fbx') {
    const { FBXLoader } = await import('three/addons/loaders/FBXLoader.js')
    return new FBXLoader(manager).loadAsync(url)
  }
  if (extension === 'dae') {
    const { ColladaLoader } = await import('three/addons/loaders/ColladaLoader.js')
    const collada = await new ColladaLoader(manager).loadAsync(url)
    return collada.scene
  }
  if (extension === '3ds') {
    const { TDSLoader } = await import('three/addons/loaders/TDSLoader.js')
    return new TDSLoader(manager).loadAsync(url)
  }
  if (extension === 'usdz') {
    const { USDLoader } = await import('three/addons/loaders/USDLoader.js')
    return new USDLoader(manager).loadAsync(url)
  }
  if (extension === 'stl' || extension === 'ply') {
    const Loader = extension === 'stl'
      ? (await import('three/addons/loaders/STLLoader.js')).STLLoader
      : (await import('three/addons/loaders/PLYLoader.js')).PLYLoader
    const loader = new Loader(manager)
    const geometry = await loader.loadAsync(url)
    if (!geometry.getAttribute('normal')) geometry.computeVertexNormals()
    return new Mesh(geometry, new MeshStandardMaterial({
      color: geometry.hasAttribute('color') ? 0xffffff : 0xaaa9a4,
      vertexColors: geometry.hasAttribute('color'),
      roughness: 0.72
    }))
  }
  throw new Error('Unsupported 3D format: ' + extension)
}

export async function loadModel(url, filename, localFile) {
  const name = filename || decodePath(new URL(url, location.href).pathname.split('/').pop())
  const extension = /\.realscene\.json$/i.test(name) ? 'realscene.json' : name.split('.').pop().toLowerCase()
  const resources = await modelResources(url)
  const localUrl=localFile&&extension==='glb'&&!resources.source.search?URL.createObjectURL(localFile):null
  let object
  try { object = await parseModel(localUrl||resources.source.href, extension, resources) }
  finally { if(localUrl)URL.revokeObjectURL(localUrl) }
  const root = new Group()
  root.name = name.replace(/\.(?:realscene\.)?[^.]+$/i, '')
  root.animations = object.animations || []
  if (object.userData.unityLights) root.userData.unityLights = object.userData.unityLights
  root.add(object)
  let renderables = 0
  root.traverse(node => {
    if (!node.isMesh && !node.isLine && !node.isPoints) return
    if (!node.geometry?.getAttribute('position')?.count) return
    renderables++
    if (node.isMesh) {
      node.castShadow = true
      node.receiveShadow = true
    }
  })
  if (!renderables) throw new Error('This file contains no renderable geometry. Import a motion-only file as animation.')
  root.userData.missingFiles = Array.from(resources.missing)
  root.updateMatrixWorld(true)
  return root
}
