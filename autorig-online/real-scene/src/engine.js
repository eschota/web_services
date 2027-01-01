import {createKick, kickClock} from './kick.js'
import {createHoverOutline} from './hover-outline.js'
import {createVariants} from './variants.js'
import * as T from 'three'
import { OrbitControls } from 'three/addons/controls/OrbitControls.js'
import { TransformControls } from 'three/addons/controls/TransformControls.js'
import { configureSura, isSuraPackage, loadSura, poseSura, focusSura } from './sura.js'
import { createCathedral } from './cathedral.js'
import { createActor } from './autorig.js'
import { createLighting } from './lighting.js'
import { configureModelRenderer, loadModel } from './assets.js'
import { getKeys, keyAtOrBefore, quaternionFor, sample } from './project.js'
import { applyLightmaps, clearLightmaps } from './baker.js'
import { createPasses } from './passes.js'
import { createSockets } from './sockets.js'

export function createStage(canvas,callbacks){
  const scene=new T.Scene()
  const camera=new T.PerspectiveCamera(42,1,.012,230)
  const renderer=new T.WebGLRenderer({canvas,antialias:true,alpha:false,preserveDrawingBuffer:true,powerPreference:'high-performance'})
  renderer.setPixelRatio(Math.min(window.devicePixelRatio,1.5))
  configureModelRenderer(renderer)
  const lighting=createLighting(renderer,scene,camera)
  const passes=createPasses(renderer,scene)
  const hover=createHoverOutline(renderer,scene,camera)
  function outline(meshes){hover.set(meshes);invalidate()}
  let pass='beauty'
  const orbit=new OrbitControls(camera,canvas)
  orbit.minDistance=.04
  orbit.maxDistance=160
  orbit.enableDamping=false
  orbit.mouseButtons.MIDDLE=T.MOUSE.PAN
  orbit.panSpeed=.85
  orbit.rotateSpeed=.72
  orbit.zoomSpeed=.83
  const gizmo=new TransformControls(camera,canvas)
  gizmo.setSize(.74)
  const gizmoHelper=gizmo.getHelper()
  scene.add(gizmoHelper)
  const grid=new T.GridHelper(30,60,0x96816b,0x686972)
  grid.material.transparent=true
  grid.material.opacity=.26
  grid.position.y=.003
  grid.visible=false
  scene.add(grid)
  const actors=new Map()
  const gate=document.createElement('div')
  gate.className='rs-film-gate'
  canvas.parentElement.append(gate)
  const raycaster=new T.Raycaster()
  const pointer=new T.Vector2()
  let rendering=false, updating=false,dragging=false, orbiting=false, changed=false, project, lastFrame=0
  let mode='select',selection=null,activeBone=null
  let navigating=false
  let loadGeneration=0
  let schedule=0
  const item=id=>project?.objects.find(x=>x.id===id)
  const findRuntime=id=>actors.get(id)
  function poseOnly(){
    return [...actors.values()].some(r=>r.sura && r.root.visible && r.source.userData.posePreview)
  }
  function draw() {
    if(!project) return
    if(poseOnly()){passes.render(camera,'pose');return}
    if(pass==='beauty'){
      const subject = item(project.activeCamera)?.kickSubject
      const clock = subject && actors.get(subject)?.kickClock
      lighting.render(camera,((clock?.effects ?? project.frame)-1)/project.fps)
      if(!rendering)hover.draw()
    }
    else passes.render(camera,pass)
  }
  function drawSubjectMask(ids) {
    const target = renderer.getRenderTarget()
    const face = renderer.getActiveCubeFace()
    const level = renderer.getActiveMipmapLevel()
    const helpers = [gizmoHelper, grid, ...Array.from(actors.values(), entry => entry.helper)].filter(Boolean)
    const visibility = helpers.map(node => node.visible)
    try {
      for (const helper of helpers) helper.visible = false
      renderer.setRenderTarget(null)
      passes.render(camera, 'subjectMask', ids)
    } finally {
      helpers.forEach((node, index) => { node.visible = visibility[index] })
      if (target) renderer.setRenderTarget(target, face, level)
    }
  }
  function invalidate(){
    if(!schedule && !rendering) schedule=requestAnimationFrame(()=>{schedule=0;draw()})
  }
  function resize(w=canvas.parentElement.clientWidth,h=canvas.parentElement.clientHeight){
    if(w<1||h<1)return
    camera.aspect=w/h
    // The AI camera uses a 16:9 gate. A wider editor shows overscan on
    // the sides instead of chopping off the actor's feet in the viewport.
    camera.zoom=rendering?1:Math.min(1,(16/9)/camera.aspect)
    gate.hidden=rendering
    if(!rendering){
      gate.style.width=Math.min(w,h*16/9)+'px'
      gate.style.height=Math.min(h,w*9/16)+'px'
    }
    renderer.setSize(w,h,false)
    camera.setFocalLength(camera.userData.lens || 24)
    lighting.resize(w,h)
    invalidate()
  }
  new ResizeObserver(()=>{if(!rendering)resize()}).observe(canvas.parentElement)
  function cleanup(r){
    hover.set([])
    r.variants?.dispose()
    r.sockets?.dispose()
    r.actor?.dispose()
    r.helper?.removeFromParent()
    r.helper?.dispose?.()
    r.root.removeFromParent()
    r.root.traverse(o=>{
      o.geometry?.dispose()
      for(const mat of [o.material].flat()) if(mat) {
        for(const value of Object.values(mat)) if(value?.isTexture && value!==scene.environment) value.dispose()
        mat.dispose()
      }
    })
  }
  async function build(obj,localFile) {
    let root,actor,helper
    if(obj.kind==='camera')return
    if(obj.kind==='cathedral')root=await createCathedral()
    else if(obj.kind==='character'&&!obj.asset)root=await loadSura({...obj,bindPose:true})
    else if(obj.kind==='light') {
      root=new T.PointLight(obj.color,obj.intensity,obj.distance,2)
      root.castShadow=!!obj.shadow
      helper=new T.PointLightHelper(root,.072)
    } else if(obj.asset) root=await loadModel(obj.asset.url,obj.asset.name,localFile)
    else if(obj.primitive) {
      const geometry=obj.primitive==='sphere'?new T.SphereGeometry(.5,48,24):obj.primitive==='floor'?new T.BoxGeometry(8,.06,8):new T.BoxGeometry(1,1,1)
      root=new T.Mesh(geometry,new T.MeshStandardMaterial({color:'#c5b8a7',roughness:.6}))
      root.castShadow=root.receiveShadow=true
    } else throw Error('Missing model source')
    const sura=obj.kind==='character'&&(!obj.asset||isSuraPackage(root))
    if(sura&&obj.asset)configureSura(root,{...obj,bindPose:true})
    if(obj.kind==='character'){
      actor=await createActor(root)
      for(const asset of obj.motionAssets||[]) await actor.addClip(asset.url,asset.name,asset.id)
      actor.setDynamics({cloth:obj.cloth,hair:obj.hair})
    }
    const kick=sura?await createKick(root,actor):null
    const variants=!sura && obj.asset && ['character','model'].includes(obj.kind)?createVariants(root,obj):null
    const sockets=['character','model'].includes(obj.kind)?await createSockets(root,obj):null
    const pivot=new T.Group()
    pivot.name=obj.name
    pivot.userData.subject=obj.id
    pivot.add(root)
    return {root:pivot,source:root,actor,helper,sockets,sura,variants,kick}
  }
  async function add(obj,localFile){
    const generation=loadGeneration
    const r=await build(obj,localFile)
    if(!r)return
    if(generation!==loadGeneration){cleanup(r);return}
    if(actors.has(obj.id))cleanup(actors.get(obj.id))
    actors.set(obj.id,r)
    scene.add(r.root)
    if(r.helper)scene.add(r.helper)
    return r
  }
  function remove(id){
    if(actors.has(id)){cleanup(actors.get(id));actors.delete(id)}
    gizmo.detach()
  }
  async function load(doc){
    const next=++loadGeneration
    const made=await Promise.all(doc.objects.map(async o=>[o,await build(o)]))
    if(next!==loadGeneration){for(const [,r] of made)if(r)cleanup(r);return}
    gizmo.detach()
    if(project?.bake)clearLightmaps(staticRoots())
    for(const r of actors.values())cleanup(r)
    actors.clear()
    project=doc
    for(const [obj,r] of made)if(r){
      actors.set(obj.id,r)
      scene.add(r.root)
      if(r.helper)scene.add(r.helper)
    }
    lighting.set(doc.lighting)
    grid.visible=!!doc.grid
    lastFrame=0
    resize()
    evaluate()
    if(doc.bake)await applyLightmaps(staticRoots(),doc.bake)
    await lighting.ready
    draw()
  }
  function staticRoots(){
    return project.objects.filter(obj=>obj.static&&obj.visible).map(obj=>actors.get(obj.id)?.root).filter(Boolean)
  }
  function getLights(){
    const list=[]
    scene.traverseVisible(o=>{if(o.isLight)list.push(o)})
    return list
  }
  function face(id){
    const obj=item(id), r=actors.get(id)
    if(!r)return new T.Vector3()
    if(r.sura)return focusSura(r.source)
    const head=r.actor?.bones.find(b=>/head$/i.test(b.name))
    return head?.getWorldPosition(new T.Vector3())||new T.Box3().setFromObject(r.root).getCenter(new T.Vector3())
  }
  function actionClock(obj,frame){
    const settings=sample(obj,'clip',frame)
    if(settings.clip!=='kick')return null
    const key=keyAtOrBefore(getKeys(obj,'clip'),frame)
    return kickClock(frame,key?.frame??1,settings.speed??1)
  }
  function animate(obj,r,frame,dt){
    const settings=sample(obj,'clip',frame)
    const key=keyAtOrBefore(getKeys(obj,'clip'),frame)
    const localFrame=frame-(key?.frame||1)+1
    const time=(localFrame-1)/project.fps
    const procedural=r.sura && ['prayer','hold'].includes(settings.clip)
    const clock=r.kickClock
    if(clock)r.kick.evaluate(clock.local)
    else r.actor.evaluate(procedural?null:settings.clip,time,settings)
    if(procedural) {
      const duration=getKeys(obj,'clip').find(k=>k.frame>frame)?.frame-(key?.frame||1)
      const kf=settings.clip==='hold'?149+localFrame:(duration>0?(localFrame-1)*149/duration+1:localFrame)
      poseSura(r.source,1+(kf-1)*settings.speed)
    }
    // A zero time step clears spring history for direct seeks into the hold.
    // The exact same shader clock also freezes wind in the hair and fabric.
    r.actor.updateDynamics(clock?.frozen?0:dt,((clock?.effects??frame)-1)/project.fps)
    for(const name of Object.keys(obj.bones||{})){
      const b=r.actor.bones.find(x=>x.name===name)
      if(!b)continue
      b.userData.sceneBase=b.quaternion.clone()
      b.quaternion.multiply(quaternionFor(sample(obj,'bone/'+name,clock?.tracks??frame)))
    }
    r.root.updateMatrixWorld(true)
    // A raycast after moving the rig must not reuse a bind-pose bounding sphere.
    r.source.traverseVisible(n=>{if(n.isSkinnedMesh)n.boundingSphere=null})
  }
  function evaluate({keepView=false}={}){
    if(!project)return
    updating=true
    try{
      const frame=project.frame, dt=Math.max(0,Math.min(.1,(frame-lastFrame)/project.fps))
      for(const obj of project.objects){
        const r=actors.get(obj.id)
        if(!r)continue
        r.root.visible=obj.visible
        r.kickClock=r.kick && obj.visible ? actionClock(obj,frame) : null
        const t=sample(obj,'transform',r.kickClock?.tracks??frame)
        r.root.position.fromArray(t.position)
        r.root.quaternion.copy(quaternionFor(t.rotation))
        r.root.scale.fromArray(t.scale)
        if(r.actor && obj.visible)animate(obj,r,frame,dt)
        if(obj.visible)r.sockets?.update()
        if(obj.kind==='light'){
          const light=r.source
          light.intensity=sample(obj,'intensity',frame)
          light.color.set(obj.color)
          light.distance=obj.distance
          light.castShadow=!!obj.shadow
          r.helper.visible=obj.visible&&!rendering&&selection===obj.id
          r.helper.update()
        }
      }
      const cam=item(project.activeCamera)
      const action=cam?.kickSubject && actors.get(cam.kickSubject)
      lighting.aimAtAction(action?.kick?.hips.getWorldPosition(new T.Vector3()))
      if(cam && !keepView){
        const focus=new T.Vector3().fromArray(sample(cam,'target',frame))
        if(cam.follow)focus.add(face(cam.follow))
        orbit.target.copy(focus)
        camera.position.fromArray(sample(cam,'position',frame))
        camera.userData.lens=sample(cam,'lens',frame)
        camera.setFocalLength(camera.userData.lens)
        camera.userData.aperture=cam.aperture??5.6
        orbit.update()
      }
      camera.userData.focusDistance=cam?.manualFocus||camera.position.distanceTo(orbit.target)
      lastFrame=frame
      if(!rendering)invalidate()
    }finally{updating=false}
  }
  function configure(selected,tool,bone=null){
    selection=selected
    mode=tool
    activeBone=bone
    gizmo.detach()
    const r=actors.get(selection)
    if(r && mode!=='select' && !rendering){
      let object=r.root
      if(bone && r.actor) object=r.actor.bones.find(b=>b.name===bone)||r.root
      gizmo.setMode(bone?'rotate':mode)
      gizmo.setSpace(bone?'local':'world')
      gizmo.attach(object)
    }
    for(const [id,entity] of actors) if(entity.helper)entity.helper.visible=!rendering&&id===selected&&item(id).visible
    invalidate()
  }
  function snapshot(){
    return { position:camera.position.toArray(),target:orbit.target.toArray(),lens:camera.getFocalLength() }
  }
  function fit(id){
    const r=actors.get(id)
    if(!r)return
    const box=new T.Box3()
    r.root.updateWorldMatrix(true,true)
    r.root.traverseVisible(node=>{
      if(!node.isMesh||node.userData.editorOnly)return
      if(node.isSkinnedMesh)node.computeBoundingBox()
      else if(!node.geometry.boundingBox)node.geometry.computeBoundingBox()
      const bounds=node.isSkinnedMesh?node.boundingBox:node.geometry.boundingBox
      if(bounds)box.union(bounds.clone().applyMatrix4(node.matrixWorld))
    })
    if(box.isEmpty()) return
    const target=box.getCenter(new T.Vector3())
    const size=box.getSize(new T.Vector3())
    const dist=Math.max(size.y,size.x/camera.aspect,.5)*.62/Math.tan(T.MathUtils.degToRad(camera.fov)/2)
    const direction=camera.position.clone().sub(orbit.target).normalize()
    orbit.target.copy(target)
    camera.position.copy(target).addScaledVector(direction,dist)
    orbit.update()
    callbacks.orbit(snapshot())
    invalidate()
  }
  function pick(event,ignoreEnvironment=false,detail=false){
    if(!project||dragging||rendering)return
    const rect=canvas.getBoundingClientRect()
    pointer.set((event.clientX-rect.left)/rect.width*2-1,1-(event.clientY-rect.top)/rect.height*2)
    raycaster.setFromCamera(pointer,camera)
    const roots=[]
    for(const r of actors.values()){
      if(ignoreEnvironment&&!r.actor&&!r.variants)continue
      r.root.traverseVisible(n=>{if(n.isMesh&&!n.userData.editorOnly)roots.push(n)})
    }
    for(const hit of raycaster.intersectObjects(roots,false)){
      let n=hit.object
      while(n && n.visible){
        if(n.userData.subject)return detail?{id:n.userData.subject,mesh:hit.object,point:hit.point}:n.userData.subject
        n=n.parent
      }
    }
  }
  let down
  canvas.addEventListener('dblclick',e=>{
    if(e.button!==0||dragging||rendering)return
    const hit=pick(e,false,true)
    if(!hit||item(hit.id)?.kind==='cathedral')return
    callbacks.select(hit.id,undefined,hit)
    fit(hit.id)
  })
  canvas.addEventListener('pointerdown',e=>{down={x:e.clientX,y:e.clientY};navigating=false})
  canvas.addEventListener('pointerup',e=>{
    if(!down||dragging||navigating||e.button!==0||Math.hypot(e.clientX-down.x,e.clientY-down.y)>4)return
    const hit=pick(e,false,true)
    if(hit)callbacks.select(hit.id,undefined,hit)
    down=null
  })
  orbit.addEventListener('start',()=>{orbiting=true;changed=false})
  orbit.addEventListener('change',()=>{
    if(!updating&&orbiting&&project){
      changed=navigating=true
      camera.userData.focusDistance=camera.position.distanceTo(orbit.target)
      invalidate()
    }
  })
  orbit.addEventListener('end',()=>{
    orbiting=false
    if(changed && !updating)callbacks.orbit(snapshot())
    changed=false
  })
  gizmo.addEventListener('dragging-changed',e=>{
    dragging=e.value
    orbit.enabled=!dragging
    if(dragging){navigating=true;callbacks.startEdit()}
    else {
      const node=gizmo.object
      if(!node)return
      if(activeBone){
        const rest=node.userData.sceneBase||new T.Quaternion()
        const rotation=new T.Euler().setFromQuaternion(rest.clone().invert().multiply(node.quaternion),'XYZ')
        callbacks.commit(selection,'bone/'+activeBone,rotation.toArray().slice(0,3).map(T.MathUtils.radToDeg))
      }else callbacks.commit(selection,'transform',{position:node.position.toArray(),rotation:node.rotation.toArray().slice(0,3).map(T.MathUtils.radToDeg),scale:node.scale.toArray()})
    }
  })
  gizmo.addEventListener('change',invalidate)
  async function begin(w,h){
    rendering=true
    orbit.enabled=false
    gizmo.detach()
    grid.visible=false
    for(const r of actors.values()){
      if(r.helper)r.helper.visible=false
      r.actor?.setDebug({mode:'off',skeleton:false})
    }
    renderer.setPixelRatio(1)
    resize(w,h)
    await lighting.ready
  }
  function finish(){
    rendering=false
    orbit.enabled=true
    grid.visible=!!project.grid
    renderer.setPixelRatio(Math.min(devicePixelRatio,1.5))
    resize()
    configure(selection,mode,activeBone)
    evaluate()
  }
  return {scene,renderer,lighting,camera,grid,actors,outline,poseOnly,configure,load,add,remove,evaluate,draw,drawSubjectMask,resize,invalidate,
    setPass(value){pass=value;invalidate()}, get pass(){return pass},
    getLights,staticRoots,face,pick,fit,findRuntime,snapshot,begin,finish,
    get busy(){return dragging||orbiting||rendering}}
}
