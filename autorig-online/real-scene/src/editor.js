import {createViewportVariants} from './viewport-variants.js'
import {createViewportShot} from './viewport-shot.js'
import {createViewportLens} from './viewport-lens.js'
import {createViewportCompare} from './viewport-compare.js'
import {lensEdit,lensKey} from './lens-edit.js'
import {approvedTake} from './approvals.js'
import {mountObjectPhotos} from './object-photos.js'
import {contextAt,setContextKey,removeContextKey} from './object-context.js'
import {directionLabel,openDirection,setStuntDirections} from './direction.js'
import {createVideoStudio} from './ai-studio.js'
import {kickTake,kickKeys} from './kick-take.js'
import {installGarmentHover} from './garment-hover.js'
import {showComparison} from './compare.js'
import {hasSkin} from './slot-library.js'
import * as T from 'three'
import { createStage } from './engine.js'
import { createTimeline } from './timeline.js'
import { sample, putKey, getKeys, listTracks, setBase, identity, copy, v3, transform, uid, makeScene, character, newCamera, prayerTake } from './project.js'
import { $, esc, icon, itemIcon, bt, renderIcons, popup, modal, notify, askName, api, download } from './ui.js'
import { inspector, wardrobe, wardrobeSlots, layersKey, layersFor } from './inspector.js'
import { DEFAULT_LIGHTING } from './lighting.js'
import { setSuraStyle, suraSlot } from './sura.js'
import { uploadFile, uploadFiles } from './assets.js'
import { showRecorder } from './record.js'
import { showAutoRigTasks } from './autorigTasks.js'
import { exportBlocking } from './blocking.js'
import { sendToNodes } from './sendToNodes.js'
import { showMotionTransfer } from './motion-transfer.js'
import { showKeyframes } from './keyframes.js'
import { bakeLightmaps, clearLightmaps, exportUnityScene } from './baker.js'
import './chrome.css'
import './timeline.css'

const initial = makeScene()
let doc=initial
const state={
  selected:doc.activeCamera, prop:'position', bone:'', tool:'select', tab:'object', playing:false, autoKey:false,
  skeleton:false, debug:'off', material:0, materials:[], baking:false, bakeOptions:{resolution:512,samples:8,bounces:true,direct:false,intensity:1},
  dirty:false, loading:true, exporting:false
}
let lastTick, firstFrame, savedThumb='', visibleScenes=[], bakeController, startEditing=false
const history=[],future=[]
const obj=id=>doc.objects.find(o=>o.id===id)
const active=()=>obj(doc.activeCamera)
const current=()=>obj(state.selected)
const canvas=$('#screen')
const region=$('#viewport')
const dialog=$('#modal')
let engine, timeline, ai, objectPhotos, lensHUD, compare, shotHUD, variantHUD, lensEditing=false
const track=id=>listTracks(doc).find(t=>t.id===id)
const selection=()=>state.selected+'|'+state.prop
const passes={beauty:'Beauty',clay:'Clay',depth:'Depth',normals:'Normals',ids:'Object ID',pose:'Pose'}
const snapshot=()=>({...copy({...doc,bake:null}),bake:doc.bake})
function checkpoint(){
  if(state.loading||state.exporting)return
  history.push(snapshot())
  if(history.length>48)history.shift()
  future.length=0
  mark()
}
function mark(){
  state.dirty=true
  ai?.invalidate()
  const dot=$('#project .save-dot')
  if(dot)dot.textContent='Edited'
  for(const [action,arr] of [['undo',history],['redo',future]]){
    const b=$('#history [data-do="'+action+'"]')
    if(b)b.disabled=!arr.length
  }
}
function run(fn){
  return async(...args)=>{
    try{return await fn(...args)}
    catch(e){console.error(e);notify(e.message||String(e),6000)}
  }
}
function busy(label='Opening scene…'){
  state.loading=true
  $('#loadText').textContent=label
  $('#load').hidden=false
  hideWardrobe()
}
function ready(){
  state.loading=false
  $('#load').hidden=true
}
function showTimeline(){
  timeline.update({start:1,end:doc.end,frame:doc.frame,fps:doc.fps,loop:doc.loop,autoKey:state.autoKey,
    playing:state.playing,selectedTrack:selection(),tracks:listTracks(doc)})
  ai?.update()
  lensHUD?.update()
  compare?.update()
  shotHUD?.update()
  variantHUD?.update()
  garmentHover?.update()
}
function thumb(){
  const image=document.createElement('canvas')
  image.width=240
  image.height=138
  const ctx=image.getContext('2d')
  const scale=Math.max(image.width/canvas.width,image.height/canvas.height)
  ctx.drawImage(canvas,(image.width-canvas.width*scale)/2,(image.height-canvas.height*scale)/2,canvas.width*scale,canvas.height*scale)
  return image.toDataURL('image/jpeg',.82)
}
function currentTime(){
  const n=doc.frame-1
  const pad=x=>String(Math.floor(x)).padStart(2,'0')
  return [n/(3600*doc.fps),n/(60*doc.fps)%60,n/doc.fps%60,n%doc.fps].map(pad).join(':')
}
function refreshFields(){
  $('#shotData').textContent=currentTime()
  const cam=active()
  lensHUD?.update()
  compare?.update()
  shotHUD?.update()
  variantHUD?.update()
  const focus=$('#focusValue')
  if(focus)focus.textContent=engine.camera.userData.focusDistance.toFixed(2)
  const o=current()
  objectPhotos?.update()
  if(!o||state.tab==='light')return
  for(const field of $('#inspector').querySelectorAll('[data-set]')){
    if(field===document.activeElement && !state.playing)continue
    const [p,...rest]=field.dataset.set.split('.')
    if(!['lens','target','position','transform','clip','bone','intensity'].includes(p))continue
    if(p==='bone'&&!rest.length)continue
    let x=sample(o,p==='bone'?'bone/'+state.bone:p,doc.frame)
    if(o===cam&&p==='lens')x=engine.camera.getFocalLength()
    if(o===cam&&p==='position')x=engine.camera.position.toArray()
    if(o===cam&&p==='target')x=cameraTarget(cam)
    for(const part of rest)x=x?.[part]
    if(x==null)continue
    if(field.type==='checkbox')field.checked=!!x
    else field.value=typeof x==='number'?Number(x.toFixed(3)):x
  }
  for(const b of $('#inspector').querySelectorAll('[data-do^="key:"]')){
    b.classList.toggle('keyed',getKeys(o,b.dataset.do.slice(4)).some(k=>k.frame===doc.frame))
  }
}
function applyMaterials(o){
  const entity=engine.findRuntime(o.id)
  if(!entity)return []
  const materials=new Set()
  entity.source.traverse(n=>{
    for(const mat of [n.material].flat())if(mat?.isMeshStandardMaterial)materials.add(mat)
  })
  const items=[...materials]
  for(const [k,v] of Object.entries(o.surfaces||{})){
    const mat=items[+k]
    if(!mat)continue
    if(v.color)mat.color.set(v.color)
    if(v.roughness!=null)mat.roughness=v.roughness
    if(v.metalness!=null)mat.metalness=v.metalness
  }
  return items
}
function showInspector(){
  objectPhotos?.dispose();objectPhotos=null
  const o=current()
  const container=$('#inspector')
  const scroll=container.parentElement.scrollTop
  state.materials=o&&['model','cathedral'].includes(o.kind)?applyMaterials(o):[]
  $('#tabs').innerHTML=bt('objectTab','sliders-horizontal','Inspector','Inspector',state.tab==='object'?'hot':'')+
    bt('lightTab','sun','Lighting','Lighting',state.tab==='light'?'hot':'')
  container.innerHTML=inspector(doc,o,state,engine)
  if($('#objectPhotos'))objectPhotos=mountObjectPhotos($('#objectPhotos'),o,{
    frame:()=>doc.frame,checkpoint,refresh(){mark();showTimeline();renderIcons()}
  })
  const live=engine.findRuntime(o?.id)
  const sockets=live?.sockets
  if(live?.variants && $('#variant-panel'))live.variants.mount($('#variant-panel'),{
    checkpoint,refresh(){engine.evaluate({keepView:true});engine.invalidate()}
  })
  if(sockets && $('#socket-panel'))sockets.mount($('#socket-panel'),{
    beforeChange:checkpoint,
    onChange(){mark();engine.evaluate()},
    onError:error=>notify(error.message),
    nativeContent:slot=>{
      if(!engine.findRuntime(o.id)?.sura||!wardrobeSlots.includes(slot))return ''
      return '<div class="swatches">'+wardrobe(o,slot)+stackButton()+'</div>'+nativeStack(o,slot)
    },
    afterDraw:renderIcons
  })
  container.parentElement.scrollTop=scroll
  renderIcons()
}
function objectRow(o){
  const visible=o.kind==='camera'?o.id===doc.activeCamera:o.visible
  const action=o.kind==='camera'?'use:':'hide:'
  const title=o.kind==='camera'?'Look through '+o.name:visible?'Hide '+o.name:'Show '+o.name
  return '<div role="button" tabindex="0" data-obj="'+esc(o.id)+'" class="row '+(o===current()?'selected':'')+'">'+
    icon(itemIcon(o))+'<span class="ellipsis">'+esc(o.name)+'</span><span class="spacer"></span>'+
    bt(action+o.id,visible?'eye':'eye-off',title)+'</div>'
}
function outliner(){
  const rows=[['Cameras',['camera']],['Characters',['character']],['Environment',['cathedral','model','light']]]
  const list=rows.map(([title,kinds])=>{
    const items=doc.objects.filter(o=>kinds.includes(o.kind))
    if(!items.length)return ''
    return '<div class="label-row">'+icon('chevron-down')+title+'</div>'+items.map(objectRow).join('')
  }).join('')
  $('#outliner').innerHTML='<div class="titlebar">Hierarchy'+bt('add','plus','Add object')+'</div><div class="list">'+list+'</div>'+
    '<div class="out-footer">'+bt('import','upload','Import 3D models','Import','soft')+bt('add','plus','Add object','Add','soft')+'</div>'
  $('#library').innerHTML='<div class="titlebar">Scenes<div class="tools">'+bt('scenes','folder-open','Open scene library')+bt('new','plus','New scene')+'</div></div>'+
    '<button class="scene-card" data-do="scenes">'+(savedThumb?'<img src="'+esc(savedThumb)+'" alt="">':'')+
    '<div class="ellipsis copy"><span class="name ellipsis">'+esc(doc.name)+'</span><small>'+doc.end+' frames · '+doc.fps+' fps</small></div></button>'
}
function top(){
  $('#direction-bar').innerHTML=directionLabel(doc)
  $('#project').innerHTML='<button data-do="project"><span class="ellipsis">'+esc(doc.name)+'</span>'+icon('chevron-down')+'</button><span class="save-dot">'+(state.dirty?'Edited':doc.updatedAt?'Saved':'')+'</span>'
  $('#history').innerHTML=bt('undo','undo-2','Undo (Ctrl+Z)')+bt('redo','redo-2','Redo (Ctrl+Y)')
  $('#actions').innerHTML=bt('save','save','Save scene (Ctrl+S)','Save','soft')+bt('record','circle','Record video','Record','primary')
  $('#history button:first-child').disabled=!history.length
  $('#history button:last-child').disabled=!future.length
}
function toolbar(){
  $('#tools').innerHTML=bt('leftPanel','panel-left','Hierarchy','','mobile')+
    '<button data-do="cameras" class="viewname">'+icon('video')+'<span>'+esc(active().name)+'</span>'+icon('chevron-down')+'</button>'+
    bt('cameraFromView','circle-plus','Create camera from current view')+'<i class="sep"></i>'+
    '<div class="grouping">'+[['select','mouse-pointer-2','Select (Q)'],['translate','move-3d','Move (W)'],['rotate','rotate-3d','Rotate (E)'],['scale','scale-3d','Scale (R)']].map(([name,glyph,label])=>bt('tool:'+name,glyph,label,'',state.tool===name?'active':'')).join('')+'</div>'+
    '<i class="sep secondary"></i>'+bt('frame','focus','Frame selection (F)','','secondary')+
    (garmentHover?.button()||'')+'<div class="spacer"></div>'+(compare?.button()||'')+bt('passes','layers','Render pass',passes[engine.pass],engine.pass==='beauty'?'':'active')+bt('grid','grid-3x3','Floor grid','',doc.grid?'active':'')+bt('guides','scan','Composition guides','',doc.guides?'active':'')+
    bt('snapshot','image-down','Save current frame as PNG','','secondary')+bt('fullscreen','maximize-2','Expand viewport (Esc to exit)')+bt('rightPanel','panel-right','Inspector','','mobile')
  $('#viewportLabel').innerHTML=icon('camera')+'<span>'+esc(active().name)+'</span><span class="rule"></span><span id="lensReadout"></span>'
  $('#guides').classList.toggle('show',!!doc.guides)
  engine.grid.visible=!!doc.grid
  renderIcons()
  lensHUD?.update()
  compare?.update()
  shotHUD?.update()
  variantHUD?.update()
  garmentHover?.update()
}
function refresh(){
  top()
  outliner()
  toolbar()
  showInspector()
  showTimeline()
  refreshFields()
  engine.configure(state.selected,state.tool,state.bone)
}
function debug(){
  for(const [id,r] of engine.actors)if(r.actor){
    r.actor.setDebug(id===state.selected?{mode:state.debug,skeleton:state.skeleton,bone:state.bone}:{mode:'off',skeleton:false})
  }
  engine.invalidate()
}
function selectObject(id,prop,hit){
  const o=obj(id)
  if(!o)return
  state.selected=id
  state.prop=prop || (o.kind==='camera'?'position':o.kind==='character'?'clip':'transform')
  state.tab='object'
  state.bone=state.prop.startsWith('bone/')?state.prop.slice(5):''
  state.material=0
  if(o.kind==='camera'&&doc.activeCamera!==id){
    doc.activeCamera=id
    engine.evaluate()
    ai?.invalidate()
  }
  if(state.bone)state.tool='rotate'
  if(hit){
    const runtime=engine.findRuntime(id)
    if(!runtime?.sockets?.selectAttachment(hit.mesh)&&runtime?.sura){
      runtime.sockets.selectSocket(suraSlot(hit.mesh,hit.point,runtime.source))
    }
  }
  debug()
  refresh()
  if(hit&&engine.findRuntime(id)?.sura){
    const r=engine.findRuntime(id)
    garmentHover?.show(id,suraSlot(hit.mesh,hit.point,r.source))
  }
}
function playPause(play=!state.playing){
  state.playing=play
  if(play){
    hideWardrobe()
    if(doc.frame>=doc.end)seek(1)
    lastTick=performance.now()
    firstFrame=doc.frame
  }
  showTimeline()
}
function tick(now){
  if(state.playing&&!state.loading&&!state.exporting){
    let f=firstFrame+Math.floor((now-lastTick)*doc.fps/1000)
    if(f>doc.end){
      if(doc.loop)f=1+(f-1)%doc.end
      else {f=doc.end;playPause(false)}
    }
    if(f!==doc.frame)seek(f)
  }
  requestAnimationFrame(tick)
}
function seek(frame){
  if(state.loading||state.exporting)return
  doc.frame=T.MathUtils.clamp(Math.round(frame),1,doc.end)
  engine.evaluate()
  showTimeline()
  refreshFields()
}
function cameraTarget(cam){
  const value=engine.snapshot().target
  return cam.follow?new T.Vector3().fromArray(value).sub(engine.face(cam.follow)).toArray():value
}
function valueFor(o,prop){
  if(o.kind==='camera'&&o.id===doc.activeCamera){
    if(prop==='target')return cameraTarget(o)
    if(prop==='position')return engine.snapshot().position
    if(prop==='lens')return engine.camera.getFocalLength()
  }
  return copy(sample(o,prop,doc.frame))
}
function clearBake(){
  if(!doc.bake)return
  clearLightmaps(engine.staticRoots())
  doc.bake=null
}
function write(o,prop,value,forceKey=false){
  const keys=getKeys(o,prop)
  if(state.autoKey||forceKey||prop==='clip'||keys.some(k=>k.frame===doc.frame))putKey(o,prop,doc.frame,value)
  else if(keys.length){
    const prior=sample(o,prop,doc.frame)
    function offset(base,from,to){
      if(typeof base==='number')return base+to-from
      if(Array.isArray(base))return base.map((v,i)=>offset(v,from[i],to[i]))
      return Object.fromEntries(Object.keys(base).map(k=>[k,offset(base[k],from[k],to[k])]))
    }
    for(const k of keys){
      k.value=offset(k.value,prior,value)
      if(prop==='lens')k.value=T.MathUtils.clamp(k.value,8,600)
    }
  }else setBase(o,prop,value)
  if(o.static&&prop==='transform'){clearBake();o.static=false}
  if(o.kind==='light')clearBake()
  state.prop=prop
  mark()
}
function commit(id,prop,value){
  write(obj(id),prop,value)
  engine.evaluate()
  showTimeline()
  refreshFields()
}
function orbit(view){
  if(state.loading||state.exporting)return
  if(state.autoKey||doc.aiKeys?.some(k=>k.frame===doc.frame&&k.prompt?.trim())){
    checkpoint()
    write(active(),'position',view.position,true)
    write(active(),'target',cameraTarget(active()),true)
    showTimeline()
  }
  refreshFields()
}
function changeLens(value,{start=true,finish=true}={}){
  if(state.loading||state.exporting||!Number.isFinite(Number(value)))return
  if(state.playing)playPause(false)
  const camera=active(), frame=doc.frame
  const keys=getKeys(camera,'lens')
  const prompted=!!doc.aiKeys?.some(k=>k.frame===frame&&k.prompt?.trim())
  const persistent=!keys.length||state.autoKey||prompted||keys.some(k=>k.frame===frame)
  if((start||!lensEditing)&&persistent)checkpoint()
  lensEditing=!finish
  const result=lensEdit(camera,frame,value,{autoKey:state.autoKey,prompted})
  engine.camera.userData.lens=result.mm
  engine.camera.setFocalLength(result.mm)
  engine.invalidate()
  if(current()===camera)state.prop='lens'
  if(persistent)mark()
  if(finish&&result.mode==='preview')notify('Preview · click the diamond to key '+Number(result.mm.toFixed(1))+' mm at frame '+frame,2600)
  showTimeline()
  refreshFields()
  if(current()===camera)for(const el of document.querySelectorAll('#inspector [data-do^="lens:"]')){
    el.classList.toggle('active',Math.abs(Number(el.dataset.do.split(':')[1])-result.mm)<.01)
  }
}
function toggleLensKey(){
  if(state.loading||state.exporting)return
  if(state.playing)playPause(false)
  const camera=active()
  checkpoint()
  const action=lensKey(camera,doc.frame,engine.camera.getFocalLength())
  const mm=sample(camera,'lens',doc.frame)
  engine.camera.userData.lens=mm
  engine.camera.setFocalLength(mm)
  engine.invalidate()
  if(current()===camera)state.prop='lens'
  showTimeline()
  refreshFields()
  notify(action==='added'?'Focal length keyed · '+doc.frame:'Focal length key removed · '+doc.frame,1600)
}
function addKey(id,f){
  const t=track(id)
  if(!t)return
  checkpoint()
  if(t.prop==='references'){
    const at=contextAt(t.obj,f)
    setContextKey(t.obj,f,at.choice,at.prompt)
    state.prop='references'
    showTimeline();objectPhotos?.update();return
  }
  if(t.obj.static && t.prop==='transform'){clearBake();t.obj.static=false}
  putKey(t.obj,t.prop,f,valueFor(t.obj,t.prop))
  state.prop=t.prop
  showTimeline()
  refreshFields()
}
function adjustKey(id,f,change){
  const t=track(id)
  if(!t)return
  const k=t.keys.find(k=>k.frame===f)
  if(!k)return
  checkpoint()
  change(t,k)
  engine.evaluate()
  showTimeline()
  refreshFields()
}
function initTimeline(){
  return createTimeline($('#timeline'),{
    seek:f=>{if(state.playing)playPause(false);seek(f)},
    togglePlay:()=>playPause(),
    toggleAutoKey:()=>{state.autoKey=!state.autoKey;showTimeline()},
    toggleLoop:()=>{doc.loop=!doc.loop;showTimeline()},
    setFps:fps=>{checkpoint();doc.fps=fps;playPause(false);refresh();seek(doc.frame)},
    setEnd:end=>{checkpoint();doc.end=Math.min(9000,end);seek(doc.frame);refresh()},
    selectTrack:id=>{const t=track(id);if(t)selectObject(t.obj.id,t.prop)},
    addKey,
    deleteKey:(id,f)=>adjustKey(id,f,(t,k)=>{if(t.prop==='references'){removeContextKey(t.obj,f);return}t.keys.splice(t.keys.indexOf(k),1);if(!t.keys.length)setBase(t.obj,t.prop,k.value)}),
    moveKey:(id,f,to,duplicate)=>adjustKey(id,f,(t,k)=>{
      if(t.prop==='references'){
        const value=contextAt(t.obj,f)
        if(!duplicate)removeContextKey(t.obj,f)
        setContextKey(t.obj,to,value.choice,value.prompt)
        return
      }
      if(!duplicate)t.keys.splice(t.keys.indexOf(k),1)
      putKey(t.obj,t.prop,to,k.value)
      t.keys.find(x=>x.frame===to).interpolation=k.interpolation
    }),
    setInterpolation:(id,f,mode)=>adjustKey(id,f,(_,k)=>k.interpolation=mode)
  })
}
async function loadScene(next,reset=true){
  if(!next.objects?.some(o=>o.kind==='camera'&&o.id===next.activeCamera))throw Error('Scene needs a valid camera')
  if(state.playing)playPause(false)
  busy('Opening '+next.name+'…')
  try{
    await engine.load(next)
    doc=next
    if(reset){history.length=0;future.length=0}
    state.dirty=!reset
    state.debug='off'
    state.skeleton=false
    state.tool='select'
    state.bone=''
    for(const o of doc.objects)if(o.surfaces)applyMaterials(o)
    engine.draw()
    savedThumb=thumb()
    ready()
    ai?.attach(doc,reset)
    selectObject(doc.activeCamera)
    if(doc.updatedAt)localStorage.setItem('rs-last',doc.id)
    if(!new URLSearchParams(location.search).has('compare'))syncLocation()
  }finally{ready()}
}
function syncLocation(){
  const path=doc.updatedAt?'/scene?scene='+encodeURIComponent(doc.id):'/scene'
  if(location.pathname+location.search!==path)window.history.replaceState(null,'',path)
}
async function save(announce=true){
  if(state.loading)return
  const original=doc
  const image=thumb()
  const record=await api('scenes/'+doc.id,{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({...doc,thumbnail:image})})
  if(original!==doc)return
  doc.updatedAt=record.updatedAt
  localStorage.setItem('rs-last',doc.id)
  state.dirty=false
  ai?.store()
  syncLocation()
  savedThumb=image
  top()
  outliner()
  renderIcons()
  if(announce)notify('Scene saved')
}
async function openLibrary(){
  visibleScenes=await api('scenes')
  const cards=visibleScenes.map(s=>'<div class="scene-option"><button data-do="open:'+esc(s.id)+'" class="scene-card">'+
    (s.thumbnail?'<img src="'+esc(s.thumbnail)+'" alt="">':'')+'<div class="ellipsis copy"><span class="name ellipsis">'+esc(s.name)+'</span><small>'+new Date(s.updatedAt).toLocaleString()+'</small></div></button>'+
    bt('copyScene:'+s.id,'copy','Duplicate '+s.name)+bt('deleteScene:'+s.id,'trash-2','Delete '+s.name)+'</div>').join('')
  modal('Scene library','<div class="cards">'+(cards||'<div class="blank">Your saved scenes will appear here.</div>')+'</div>'+
    '<div class="tools">'+bt('new','plus','New scene','New scene','soft')+bt('template','church','Open empty cathedral','Empty cathedral','soft')+'</div>')
}
function leaveScene(fn){
  if(state.dirty){
    const el=modal('Save changes to '+doc.name+'?','<div class="dialog-actions">'+bt('close',null,'Cancel','Cancel')+'<button id="discard">Discard</button><button id="saveGo" class="primary">Save</button></div>')
    $('#discard').onclick=run(async()=>{el.close();await fn()})
    $('#saveGo').onclick=run(async()=>{await save(false);el.close();await fn()})
  } else {dialog.close();return fn()}
}
async function cloneScene(next){
  next.id=uid()
  next.name+=' copy'
  delete next.updatedAt
  await loadScene(next)
  await save()
}
async function undo(redo){
  const from=redo?future:history,to=redo?history:future
  if(!from.length)return
  const previous=from.pop()
  to.push(snapshot())
  const same=previous.objects.length===doc.objects.length&&previous.objects.every((o,i)=>o.id===doc.objects[i].id && o.motionAssets?.length===doc.objects[i].motionAssets?.length)&&doc.bake===previous.bake
  if(!same)return loadScene(previous,false)
  const id=state.selected
  Object.assign(doc,previous)
  ai?.attach(doc,false)
  for(const o of doc.objects){
    const r=engine.findRuntime(o.id)
    if(r?.actor){
      if(r.sura)setSuraStyle(r.source,o)
      r.actor.setDynamics({cloth:o.cloth,hair:o.hair})
    }
    r?.variants?.sync(o)
    if(r?.sockets)await r.sockets.sync(o)
    if(r?.source && o.surfaces)applyMaterials(o)
  }
  engine.lighting.set(doc.lighting)
  mark()
  engine.evaluate()
  selectObject(id,state.prop)
}
function refreshView(){
  engine.evaluate()
  refresh()
}
async function insert(o,localFile){
  checkpoint()
  if(o.kind==='camera')doc.activeCamera=o.id
  else {
    if(o.static||o.kind==='light')clearBake()
    const r=await engine.add(o,localFile)
    if(o.kind==='model' && !o.primitive){
      const bbox=new T.Box3().setFromObject(r.root)
      if(!bbox.isEmpty()){
        const size=bbox.getSize(new T.Vector3())
        if(size.length()>120 || size.length()<.04) o.transform.scale.fill(2/size.length())
      }
    }
  }
  doc.objects.push(o)
  engine.evaluate()
  selectObject(o.id)
}
async function importObjects(files,kind){
  if(!files.length)return
  busy('Importing '+files[0].name+'…')
  try{
    if(kind==='clip'){
      const actor=current()
      const controller=engine.findRuntime(actor.id)?.actor
      const asset=await uploadFile(files[0])
      const added=await controller.addClip(asset.url,asset.name,asset.id)
      if(!added?.length)throw Error('No compatible animation tracks')
      ready()
      checkpoint()
      if(!actor.motionAssets.some(x=>x.id===asset.id))actor.motionAssets.push(asset)
      commit(actor.id,'clip',{...sample(actor,'clip',doc.frame),clip:added[0].id})
      showInspector()
      return
    }
    const records=await uploadFiles(files,(name,percent)=>{
      $('#loadText').textContent=percent<100?'Importing '+name+' · '+percent+'%':'Reading '+name+'…'
    })
    for(const asset of records){
      const name=asset.name.replace(/\.[^.]+$/,'')
      const localFile=files.find(file=>file.name===asset.name)
      const isActor=kind==='character'||await hasSkin(localFile)
      const entry=isActor?character(name==='sura'?'Sura':name,asset):transform(uid(),name,'model',{asset,static:true})
      if(isActor&&doc.objects.some(o=>o.kind==='character'))entry.transform.position[0]=.9
      ready()
      const inserted=insert(entry,localFile)
      busy('Preparing '+name+'…')
      await inserted
      ready()
      if(!isActor)engine.fit(entry.id)
    }
  }finally{ready()}
}
function pickFiles(kind){
  const input=$('#import')
  input.value=''
  input.multiple=kind!=='clip'
  input.accept=kind==='clip'?'.fbx,.glb,.bvh':'.glb,.gltf,.fbx,.vrm,.obj,.dae,.stl,.usdZ,.3ds,.ply,.bin,.mtl,.png,.jpg,.jpeg,.webp,.tga,.bmp,.ktx2,.hdr,.exr,.json'
  input.onchange=run(()=>importObjects([...input.files],kind))
  input.click()
}
function stackButton(){
  return '<button class="slot '+(state.stack?'on':'')+'" aria-pressed="'+!!state.stack+'" aria-label="Stack items" data-do="stack">'+icon('square-stack')+'</button>'
}
function nativeStack(o,slot){
  const layers=layersFor(o,slot)
  if(layers.length<2)return ''
  return '<div class="native-stack">'+[...layers].reverse().map(item=>{
    const src='/scene/sura/'+(slot==='hairStyle'?'':slot+'-')+item+'.webp'
    return '<div><img alt="" src="'+src+'"><span class="spacer"></span>'+
      bt('raise:'+slot+':'+item,'arrow-up-from-line','Bring to front')+bt('style:'+slot+':'+item,'x','Remove item')+'</div>'
  }).join('')+'</div>'
}
let garmentHover
function hideWardrobe(){garmentHover?.clear()}
function styleChange(key,value,append=false,raise=false,actorId=state.selected){
  const o=obj(actorId)
  if(!o||state.loading||state.exporting||!engine.findRuntime(o.id)?.sura||!wardrobeSlots.includes(key))return
  const r=engine.findRuntime(o.id)
  checkpoint()
  const layerKey=layersKey(key)
  const layers=[...layersFor(o,key)]
  if(!o.accessoryLayers)o.accessoryLayers=layersFor(o,'accessory')
  if(value==='remove')layers.pop()
  else if(raise){layers.splice(layers.indexOf(value),1);layers.push(value)}
  else if(layers.includes(value))layers.splice(layers.indexOf(value),1)
  else if(append)layers.push(value)
  else layers.splice(0,layers.length,value)
  o[layerKey]=layers
  o[key]=layers.at(-1)||'none'
  r.actor.setDebug({mode:'off'})
  setSuraStyle(r.source,o)
  if(engine.poseOnly())notify('Pose preview · Select a top and bottom to return to Beauty',4800)
  r.sockets?.selectSocket(key)
  debug()
  engine.evaluate({keepView:true})
  if(o===current())showInspector()
  garmentHover?.update()
  compare?.update()
  shotHUD?.update()
  variantHUD?.update()
}
function wardrobeHover(){
  garmentHover=installGarmentHover(canvas,{
    stage:engine,state,object:obj,checkpoint,
    styleChange:(id,slot,item,append,raise)=>styleChange(slot,item,append,raise,id),
    async openSocket(id,slot,files){
      const r=engine.findRuntime(id)
      if(!r?.sockets)return
      if(slot)r.sockets.selectSocket(slot)
      selectObject(id)
      $('#right').classList.add('open')
      const panel=$('#socket-panel')
      panel?.scrollIntoView({block:'nearest'})
      if(files?.length){
        const records=await uploadFiles(files)
        if(engine.findRuntime(id)!==r)return
        await r.sockets.attach(slot||r.sockets.selectedSocket,records)
        engine.evaluate({keepView:true})
        garmentHover?.update()
      }
    },
    refresh(o){
      if(o===current()&&state.tab==='object')showInspector()
    }
  })
}
function record(){
  playPause(false)
  showRecorder({canvas,frame:doc.frame,start:1,end:doc.end,fps:doc.fps,sceneName:doc.name,
    async begin(w,h){state.exporting=true;hideWardrobe();await engine.begin(w,h)},
    renderFrame(frame){doc.frame=frame;engine.evaluate();engine.draw()},
    finish(f){doc.frame=f;state.exporting=false;engine.finish();debug();refresh()}
  })
}
async function bake(){
  if(state.baking)return
  const roots=engine.staticRoots()
  if(!roots.length)throw Error('Enable Static for baking on a model first.')
  state.baking=true
  bakeController=new AbortController()
  showInspector()
  try{
    const result=await bakeLightmaps({scene:engine.scene,roots,lights:engine.getLights(),...state.bakeOptions,signal:bakeController.signal,
      onProgress:(n,message)=>{
        if($('#bakeprogress'))$('#bakeprogress').value=n
        if($('#bakeInfo'))$('#bakeInfo').textContent=Math.round(n*100)+'% · '+message
      }})
    checkpoint()
    doc.bake=result
    engine.invalidate()
    notify('Lightmap ready · '+result.charts+' charts')
  }catch(e){if(e.name!=='AbortError')throw e}
  finally{state.baking=false;showInspector()}
}


function changeInput(field,commitChange){
  const key=field.dataset.set
  if(!key||state.loading||state.exporting)return
  const o=current()
  const [prop,sub,index]=key.split('.')
  let value=field.value
  if(field.type==='number'||field.type==='range'){
    if(value===''||!Number.isFinite(+value))return
    value=Math.min(field.max?+field.max:1e5,Math.max(field.min?+field.min:-1e5,+value))
  }
  if(field.type==='checkbox')value=field.checked
  if(prop==='lens'){
    changeLens(value,{start:!lensEditing,finish:commitChange})
    return
  }
  if(prop==='bone'&&!sub){
    state.bone=value
    if(value){
      o.bones[value]??=v3()
      selectObject(o.id,'bone/'+value)
    }else selectObject(o.id)
    return
  }
  if(prop==='debug'||prop==='skeleton'){state[prop]=value;debug();return}
  if(prop==='material'){state.material=+value;showInspector();return}
  if(prop==='bake'){state.bakeOptions[sub]=sub==='bounces'?!!value:+value;return}
  if(!startEditing)checkpoint()
  startEditing=!commitChange
  if(prop==='lighting'){
    doc.lighting[sub]=value
    engine.lighting.set(doc.lighting)
    engine.invalidate()
  }else if(prop==='surface'){
    const mat=state.materials[state.material]
    if(!mat)return
    o.surfaces??={}
    o.surfaces[state.material]??={}
    o.surfaces[state.material][sub]=value
    if(sub==='color')mat.color.set(value)
    else mat[sub]=value
    mat.needsUpdate=true
    engine.invalidate()
  }else if(['position','target','lens','transform','intensity','clip','bone'].includes(prop)){
    const path=prop==='bone'?'bone/'+state.bone:prop
    let next=valueFor(o,path)
    if(prop==='transform'){
      if(sub==='scale'&&Math.abs(value)<.0001)value=.001
      next[sub][+index]=value
    }else if(sub)next[sub]=value
    else next=value
    commit(o.id,path,next)
  }else{
    if(prop==='follow'){
      const desired=valueFor(o,'target')
      const old=o.follow?engine.face(o.follow):new T.Vector3()
      const newFocus=value?engine.face(value):new T.Vector3()
      const shift=old.sub(newFocus)
      const adjust=a=>new T.Vector3().fromArray(a).add(shift).toArray()
      o.target=adjust(o.target)
      for(const key of getKeys(o,'target'))key.value=adjust(key.value)
      if(!getKeys(o,'target').length)o.target=adjust(desired)
      o.follow=value||null
    }else if(prop==='autoFocus')o.manualFocus=value?null:engine.camera.userData.focusDistance
    else if(prop==='aperture')o.aperture=+value
    else {
      if(prop==='static'||o.kind==='light')clearBake()
      o[prop]=value
      if(['hair','cloth'].includes(prop))engine.findRuntime(o.id).actor.setDynamics({[prop]:value})
    }
    engine.evaluate()
  }
  if(commitChange){
    if(field.type==='range'||field.type==='number'||field.type==='color'){
      for(const input of $('#inspector').querySelectorAll('[data-set]'))if(input.dataset.set===key&&input!==field)input.value=value
      refreshFields()
    }else showInspector()
  }
}
function removeCurrent(){
  const o=current()
  if(o.kind==='camera'&&doc.objects.filter(ob=>ob.kind==='camera').length===1)throw Error('Keep one camera in the scene.')
  checkpoint()
  if(o.static||o.kind==='light')clearBake()
  for(const other of doc.objects.filter(b=>b.follow===o.id)){
    const point=engine.face(o.id)
    const adjust=a=>new T.Vector3().fromArray(a).add(point).toArray()
    for(const key of getKeys(other,'target'))key.value=adjust(key.value)
    other.target=adjust(other.target)
    other.follow=null
  }
  engine.remove(o.id)
  doc.objects=doc.objects.filter(ob=>ob!==o)
  if(doc.activeCamera===o.id)doc.activeCamera=doc.objects.find(ob=>ob.kind==='camera').id
  selectObject(doc.activeCamera)
  engine.evaluate()
}
const menus={
  project:[['renameProject','pencil','Rename scene'],['freshTake','clapperboard','New take from this scene'],['new','file-plus-2','New scene'],['scenes','folder-open','Open scene'],['duplicateScene','copy','Duplicate scene'],['template','church','Empty cathedral'],null,['save','save','Save scene'],['exportUnity','box','Export to Unity'],['unityTools','download','Unity bridge'],['help','circle-help','Keyboard shortcuts']],
  add:[['autorig','link','Import AutoRig task'],['addCharacter','users-round','Import character'],['import','box','Import model'],['cameraFromView','video','Camera from view'],['point','lightbulb','Point light'],null,['cathedral','church','Cathedral'],['cube','box','Cube'],['sphere','circle','Sphere'],['floor','grid-2x2','Ground plane']],
  objectMenu:[['rename','pencil','Rename'],['duplicate','copy','Duplicate'],['frame','focus','Frame selection'],['remove','trash-2','Remove from scene']]
}
async function action(command,button,event){
  const [type,id,value]=command.split(':')
  const o=current()
  if(type==='close'){dialog.close();return}
  if(state.loading||state.exporting)return
  if(state.baking&&!['cancelBake','fullscreen'].includes(type))throw Error('Finish or cancel the lightmap bake first.')
  if(menus[type])return popup(button,menus[type])
  switch(type){
    case 'freshTake':{
      playPause(false)
      if(state.dirty)await save(false)
      return askName('New take',doc.name+' · New take',async name=>{
        doc.id=uid()
        doc.name=name
        delete doc.updatedAt
        doc.aiKeys=[];doc.aiVideos=[];doc.aiCache=[]
        history.length=0;future.length=0
        ai.attach(doc,false)
        refresh()
        await save()
      })
    }
    case 'direction':{
      playPause(false)
      hideWardrobe()
      return openDirection(doc,async({scenePrompt,preset,guideStrengths})=>{
        checkpoint()
        doc.scenePrompt=scenePrompt
        doc.guideStrengths=guideStrengths
        doc.inputVersion=2
        if(preset){
          if(!doc.aiKeys.length)doc.aiKeys=kickKeys().filter(k=>k.frame===doc.frame)
          setStuntDirections(doc)
        }
        mark()
        ai.apply()
        top();outliner();showTimeline();renderIcons()
        notify('Scene prompt updated · '+doc.aiKeys.length+' keys')
      })
    }
    case 'autorig':return showAutoRigTasks({onImport:file=>importObjects([file],'character')})
    case 'passes':return popup(button,[...Object.entries(passes).map(([id,name])=>['pass:'+id,id===engine.pass?'check':'layers',name]),null,['blocking','download','Camera & pose data']])
    case 'pass':engine.setPass(id);toolbar();refreshFields();return
    case 'compare':playPause(false);hideWardrobe();return showComparison()
    case 'nodes':return popup(button,[...(active().kickSubject?[['stuntPrompts','sparkles','Use flying kick prompts'],null]:[]),['compare','blend','Compare 3D and AI'],['keyframes','clapperboard','Keyframes to Nodes'],['motionTransfer','film','Motion transfer'],['sendFrame','image-down','Current frame to Nodes'],['blocking','download','Camera & pose data'],['openNodes','arrow-up-right','Open Nodes']])
    case 'keyframes':
      playPause(false)
      hideWardrobe()
      return showKeyframes(engine,doc,flag=>{state.exporting=flag;if(!flag){debug();refresh()}})
    case 'openNodes':window.open('/nodes','_blank','noopener');return
    case 'sendFrame':{
      playPause(false);hideWardrobe()
      engine.draw()
      await sendToNodes(new Promise(resolve=>canvas.toBlob(resolve,'image/png')),doc.name+'-'+doc.frame+'.png')
      notify('Frame opened in Nodes')
      return
    }
    case 'blocking':
      playPause(false)
      state.exporting=true
      try{await exportBlocking(engine,doc)}finally{state.exporting=false}
      return
    case 'motionTransfer':
      if(!approvedTake(doc))return notify('Approve your key images before transferring motion.')
      playPause(false)
      return showMotionTransfer(engine,doc,flag=>{state.exporting=flag;if(!flag){debug();refresh()}})
    case 'open':return leaveScene(async()=>loadScene(await api('scenes/'+id)))
    case 'scenes':return openLibrary()
    case 'template':return leaveScene(()=>{localStorage.removeItem('rs-last');return loadScene(makeScene())})
    case 'new':return leaveScene(()=>askName('New scene','Untitled scene',async name=>{
      const scene=makeScene(false)
      scene.name=name
      await loadScene(scene)
      await save()
    }))
    case 'renameProject':return askName('Rename scene',doc.name,name=>{checkpoint();doc.name=name;refresh()})
    case 'copyScene':return leaveScene(async()=>cloneScene(await api('scenes/'+id)))
    case 'duplicateScene':return cloneScene(snapshot())
    case 'deleteScene':{
      const entry=visibleScenes.find(s=>s.id===id)
      modal('Delete scene?','<p>'+esc(entry.name)+'</p><div class="dialog-actions">'+bt('close',null,'Cancel','Cancel')+bt('confirmDelete:'+id,'trash-2','Delete','Delete','primary')+'</div>')
      return
    }
    case 'confirmDelete':{
      await api('scenes/'+id,{method:'DELETE'})
      if(doc.id===id){doc.id=uid();delete doc.updatedAt;localStorage.removeItem('rs-last');mark()}
      return openLibrary()
    }
    case 'save':return save()
    case 'undo':return undo(false)
    case 'redo':return undo(true)
    case 'record':return record()
    case 'objectTab':state.tab='object';showInspector();break
    case 'lightTab':state.tab='light';showInspector();break
    case 'resetLight':checkpoint();doc.lighting={...DEFAULT_LIGHTING};engine.lighting.set(doc.lighting);showInspector();engine.invalidate();break
    case 'bake':return bake()
    case 'cancelBake':return bakeController?.abort()
    case 'clearBake':checkpoint();clearBake();showInspector();engine.invalidate();break
    case 'exportUnity':{
      notify('Preparing Unity scene…',30000)
      const blob=await exportUnityScene({roots:engine.staticRoots(),lights:engine.getLights(),bake:doc.bake,name:doc.name})
      download(blob,doc.name+'.realscene.json')
      notify('Static scene exported')
      return
    }
    case 'unityTools':{
      const a=document.createElement('a')
      a.href='/scene/RealSceneUnity.zip'
      a.download='RealSceneUnity.zip'
      a.click()
      return
    }
    case 'help':return modal('Keyboard shortcuts','<div class="hotkeys">'+[
      ['Space','Play / pause'],['←  →','Previous / next frame'],['Home · End','First / last frame'],['Q W E R','Select / Move / Rotate / Scale'],
      ['Wheel','Zoom'],['B','Toggle 3D / AI comparison'],['F','Frame selection'],['K','Add key'],['Ctrl + drag','Duplicate keys'],['Shift + drag','Select multiple keys'],['Ctrl + S','Save scene'],
      ['Ctrl + Z / Y','Undo / redo'],['Esc','Exit expanded view']].map(([k,v])=>'<div class="field"><span>'+v+'</span><kbd>'+k+'</kbd></div>').join('')+'</div>')
    case 'leftPanel':case 'rightPanel':{
      const which=type==='leftPanel'?'#left':'#right'
      $(which==='#left'?'#right':'#left').classList.remove('open')
      $(which).classList.toggle('open')
      return
    }
    case 'snapshot':
      hideWardrobe();engine.draw()
      canvas.toBlob(blob=>{if(blob)download(blob,doc.name+'-'+doc.frame+'.png')})
      return
    case 'fullscreen':$('#stage').classList.toggle('full');return
    case 'grid':case 'guides':
      doc[type]=!doc[type];toolbar();engine.invalidate();return
    case 'tool':
      state.tool=id
      if(id!=='rotate')state.bone=''
      if(o.kind==='camera'&&id!=='select'){
        const candidate=doc.objects.find(x=>x.kind==='character')||doc.objects.find(x=>x.kind!=='camera')
        if(candidate)selectObject(candidate.id,'transform')
      }
      engine.configure(state.selected,id,state.bone)
      toolbar()
      return
    case 'frame':
      if(o.kind==='camera')engine.evaluate()
      else engine.fit(o.id)
      return
    case 'cameras':return popup(button,[...doc.objects.filter(o=>o.kind==='camera').map(o=>['use:'+o.id,'video',o.name]),null,['cameraFromView','circle-plus','Camera from view']])
    case 'use':selectObject(id);engine.evaluate();refreshFields();break
    case 'cameraFromView':{
      const view=engine.snapshot()
      const name='Camera '+String(doc.objects.filter(x=>x.kind==='camera').length+1).padStart(2,'0')
      const camera=newCamera(name,view.position,view.target,view.lens)
      for(const prop of ['position','target','lens'])putKey(camera,prop,doc.frame,camera[prop])
      return insert(camera)
    }
    case 'hide':{
      const target=obj(id)
      checkpoint()
      if(target.static||target.kind==='light')clearBake()
      target.visible=!target.visible
      refreshView()
      return
    }
    case 'rename':return askName('Rename object',o.name,name=>{checkpoint();o.name=name;refresh()})
    case 'duplicate':{
      const other=copy(o)
      other.id=uid()
      other.name+=' copy'
      if(o.kind!=='camera'){
        other.transform.position[0]+=.75
        for(const k of getKeys(other,'transform'))k.value.position[0]+=.75
      }
      return insert(other)
    }
    case 'remove':return removeCurrent()
    case 'import':return pickFiles('model')
    case 'addCharacter':return pickFiles('character')
    case 'addClip':return pickFiles('clip')
    case 'kickTake':{
      if(!engine.findRuntime(o.id)?.kick)return
      playPause(false)
      checkpoint()
      kickTake(doc,o)
      engine.evaluate()
      refresh()
      notify('Flying kick · Orbit 186–315 · 30 / 10,000')
      return
    }
    case 'stuntPrompts':{
      if(!active().kickSubject||state.loading||engine.poseOnly())return
      playPause(false)
      checkpoint()
      doc.aiKeys??=[]
      for(const seed of kickKeys()){
        const old=doc.aiKeys.find(k=>k.frame===seed.frame)
        if(!old)doc.aiKeys.push(seed)
        else if(!old.prompt?.trim())Object.assign(old,seed)
      }
      doc.aiKeys.sort((a,b)=>a.frame-b.frame)
      ai.apply()
      showTimeline()
      notify(doc.aiKeys.length+' AI keyframes · RGB + object references + Z-depth')
      return
    }
    case 'prayerTake':{
      if(!engine.findRuntime(o.id)?.sura)return
      playPause(false)
      checkpoint()
      prayerTake(doc,o)
      engine.evaluate()
      refresh()
      notify('Prayer take · 1 — 150 — 300 — 450')
      return
    }
    case 'cathedral':return insert(transform(uid(),'Cathedral','cathedral',{static:true}))
    case 'point':{
      const light=transform(uid(),'Point light','light',{color:'#ffe0bc',distance:7,intensity:8,shadow:false})
      light.transform.position=[.64,1.8,1.4]
      return insert(light)
    }
    case 'cube':case 'sphere':case 'floor':{
      const entry=transform(uid(),{cube:'Cube',sphere:'Sphere',floor:'Ground plane'}[type],'model',{primitive:type,static:true})
      entry.transform.position=type==='floor'?[0,-.03,0]:[.6,.5,0]
      return insert(entry)
    }
    case 'key':return id==='lens'?toggleLensKey():addKey(o.id+'|'+id,doc.frame)
    case 'keyCamera':{
      checkpoint()
      for(const prop of ['position','target','lens'])putKey(o,prop,doc.frame,valueFor(o,prop))
      showTimeline()
      refreshFields()
      return
    }
    case 'lens':return changeLens(+id)
    case 'outfitSlot':return garmentHover?.show(o.id,id)
    case 'clearLens':{
      const camera=active()
      checkpoint()
      camera.lens=engine.camera.getFocalLength()
      camera.tracks.lens=[]
      showInspector();showTimeline();refreshFields()
      return
    }
    case 'resetBone':checkpoint();commit(o.id,'bone/'+state.bone,v3());return
    case 'style':return styleChange(id,value,event?.shiftKey||state.stack)
    case 'raise':return styleChange(id,value,true,true)
    case 'stack':
      state.stack=!state.stack
      for(const el of document.querySelectorAll('[data-do=stack]')){
        el.classList.toggle('on',state.stack)
        el.setAttribute('aria-pressed',String(state.stack))
      }
      return
  }
}

function keyboard(e){
  if(state.exporting||state.loading||document.querySelector('dialog[open]')||e.target.closest('input,select,textarea,[contenteditable]'))return
  const k=e.key.toLowerCase()
  if(k==='escape'){
    $('#pop').hidden=true
    $('#stage').classList.remove('full')
    $('#left').classList.remove('open')
    $('#right').classList.remove('open')
    hideWardrobe()
    return
  }
  if(e.ctrlKey||e.metaKey){
    const name={s:'save',z:e.shiftKey?'redo':'undo',y:'redo',d:'duplicate'}[k]
    if(name){e.preventDefault();return action(name)}
    return
  }
  if(k===' '){e.preventDefault();return playPause()}
  const tool={q:'select',w:'translate',e:'rotate',r:'scale'}[k]
  if(tool)return action('tool:'+tool)
  if(k==='k')return addKey(selection(),doc.frame)
  if(k==='f')return action('frame')
  if(k==='delete')return removeCurrent()
  if(k==='home'||k==='end')return seek(k==='home'?1:doc.end)
  if(k==='arrowright'||k==='arrowleft'){e.preventDefault();seek(doc.frame+(k==='arrowleft'?-1:1))}
}
function events(){
  document.addEventListener('click',run(async e=>{
    const target=e.target.closest('[data-do]')
    $('#pop').hidden=true
    if(target){
      await action(target.dataset.do,target,e)
      return
    }
    const row=e.target.closest('[data-obj]')
    if(row){
      selectObject(row.dataset.obj)
      if(innerWidth<850)$('#left').classList.remove('open')
    }
  }))
  document.addEventListener('keydown',run(keyboard))
  $('#inspector').addEventListener('input',run(e=>{if(e.target.type==='range')changeInput(e.target,false)}))
  $('#inspector').addEventListener('change',run(e=>changeInput(e.target,true)))
  for(const t of ['dragenter','dragover','dragleave','drop'])region.addEventListener(t,run(e=>{
    e.preventDefault()
    canvas.classList.toggle('dragover',t==='dragenter'||t==='dragover')
    if(t==='drop')awaitImport(e)
  }))
  function awaitImport(e){run(()=>importObjects([...e.dataTransfer.files],'model'))()}
  window.addEventListener('beforeunload',e=>{if(state.dirty&&!state.exporting){e.preventDefault();e.returnValue=''}})
  wardrobeHover()
}
export async function boot(){
  engine=createStage(canvas,{select:selectObject,orbit,commit,startEdit:checkpoint})
  timeline=initTimeline()
  compare=createViewportCompare({viewport:region,getDoc:()=>doc,stage:engine,state})
  lensHUD=createViewportLens({getDoc:()=>doc,stage:engine,state,changeLens,toggleKey:toggleLensKey,seek:f=>{if(state.playing)playPause(false);seek(f)}})
  ai=createVideoStudio({
    timeline:$('#timeline'),stage:engine,getDoc:()=>doc,state,seek:f=>{if(state.playing)playPause(false);seek(f)},
    checkpoint,clearHover:hideWardrobe,preview:thumb,
    commitView(){
      const camera=active(),view=engine.snapshot()
      putKey(camera,'position',doc.frame,view.position)
      putKey(camera,'target',doc.frame,cameraTarget(camera))
      putKey(camera,'lens',doc.frame,view.lens)
      showTimeline()
    },
    updateEditor(){debug();refreshFields()}
  })
  shotHUD=createViewportShot({viewport:region,getDoc:()=>doc,state,seek,updateShot:ai.updateShot,openKeySettings:ai.openKeySettings})
  variantHUD=createViewportVariants({viewport:region,getDoc:()=>doc,state,choose:(frame,index)=>{
    ai.selectVariant(frame,index)
    compare.showVariant()
  }})
  ai.onReceipt(()=>{compare.update();shotHUD.update();variantHUD.update()})
  events()
  top()
  outliner()
  toolbar()
  showTimeline()
  try{
    const params=new URLSearchParams(location.search)
    const last=params.get('scene')||(params.has('resume')&&localStorage.getItem('rs-last'))
    if(last&&/^[a-zA-Z0-9_-]{1,128}$/.test(last)){
      try{await loadScene(await api('scenes/'+encodeURIComponent(last)))}
      catch(error){console.warn(error);await loadScene(initial);notify('Opened the empty cathedral. Previous scene unavailable.')}
    }else await loadScene(initial)
    requestAnimationFrame(tick)
    if(new URLSearchParams(location.search).get('compare')==='cathedral')showComparison()
  }catch(error){
    $('#load').hidden=false
    $('#load').textContent='Scene could not open. '+error.message
    throw error
  }
}
