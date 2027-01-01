import {sampleArc} from './orbit-path.js'
import { MathUtils, Quaternion, Euler } from 'three'
import { DEFAULT_LIGHTING } from './lighting.js'

export const uid = () => crypto.randomUUID()
export const copy = value => structuredClone(value)
export const v3 = () => [0, 0, 0]
export const trackKey = (frame, value, interpolation = 'smooth') => ({frame, value:copy(value), interpolation})
export const identity = () => ({position:v3(), rotation:v3(), scale:[1,1,1]})
export const clipSettings = (clip='') => ({clip, speed:1, loop:true, retarget:true, inPlace:true, weight:1})
export const transform = (id, name, kind, extra={}) => ({
  id, name, kind, visible:true, transform:identity(), tracks:{}, ...extra
})
export function character(name='Sura', asset=null) {
  return transform(uid(), name, 'character', {
    asset, clip:clipSettings(asset ? '' : 'prayer'), motionAssets:[], bones:{}, hair:true, cloth:true,
    top:'office',bottom:'office',hairStyle:'waves',topLayers:['office'],bottomLayers:['office'],
    hairLayers:['waves'],accessoryLayers:['clips'],sockets:[]
  })
}
export function newCamera(name, position, target, lens) {
  return transform(uid(),name,'camera',{position,target,lens,follow:null})
}
export function makeScene(template=true) {
  const camera=newCamera('Camera 01',[.34,1.629,2.54],[0,1.38,.05],24)
  const objects=[camera]
  if(template)objects.push(transform(uid(),'Cathedral','cathedral',{static:true}))
  else Object.assign(camera,{position:[2.3,1.5,4.6],target:[0,.86,0],lens:40})
  return {version:1,id:uid(),name:template?'Cathedral':'Untitled scene',frame:1,end:450,fps:30,
    loop:true,activeCamera:camera.id,objects,lighting:{...DEFAULT_LIGHTING},bake:null}
}

// Apply a take to the selected imported actor. Preserve the user's other cameras.
export function prayerTake(doc,actor){
  let camera=doc.objects.find(o=>o.kind==='camera'&&o.prayerSubject===actor.id)
  if(!camera){
    camera=newCamera('Prayer camera',[.34,1.629,2.54],[0,-.11,0],24)
    camera.prayerSubject=actor.id
    doc.objects.push(camera)
  }
  camera.follow=actor.id
  const [x,y,z]=actor.transform.position
  const start=[x+.34,y+1.629,z+2.54]
  const low=[x+.34,y+.2,z+2.14]
  camera.position=start
  camera.target=[0,-.11,0]
  camera.lens=24
  camera.tracks.position=[trackKey(1,start),trackKey(150,start),trackKey(300,low),trackKey(450,low)]
  camera.tracks.target=[trackKey(1,camera.target),trackKey(150,[0,-.19,0]),trackKey(300,[0,-.04,0]),trackKey(450,[0,-.012,0])]
  camera.tracks.lens=[trackKey(1,24),trackKey(300,24),trackKey(450,200)]
  actor.clip=clipSettings('prayer')
  actor.tracks.clip=[trackKey(1,actor.clip,'step'),trackKey(150,{...actor.clip,clip:'hold'},'step')]
  doc.activeCamera=camera.id
  doc.frame=1
  doc.end=Math.max(450,doc.end)
  if(doc.name==='Cathedral')doc.name='Cathedral Prayer'
  return camera
}
export const getKeys=(obj,prop)=>obj.tracks[prop] ?? []
export function putKey(obj,prop,frame,value) {
  const keys=obj.tracks[prop] ??= []
  const existing=keys.find(k=>k.frame===frame)
  if(existing) existing.value=copy(value)
  else keys.push(trackKey(frame,value,prop==='clip'?'step':'smooth'))
  keys.sort((a,b)=>a.frame-b.frame)
}
export function keyAtOrBefore(keys,frame) {
  return keys.findLast(k=>k.frame<=frame)
}
export function baseValue(obj,prop) {
  return prop.startsWith('bone/') ? obj.bones[prop.slice(5)] ?? v3() : obj[prop]
}
export function setBase(obj,prop,value) {
  if(prop.startsWith('bone/')) obj.bones[prop.slice(5)]=copy(value)
  else obj[prop]=copy(value)
}
function interpolate(first,second,t) {
  if (typeof first==='number') return MathUtils.lerp(first,second,t)
  if (Array.isArray(first)) return first.map((v,i)=>MathUtils.lerp(v,second[i],t))
  return Object.fromEntries(Object.keys(first).map(k=>[k,interpolate(first[k],second[k],t)]))
}
export function sample(obj,prop,frame) {
  const keys=getKeys(obj,prop)
  const a=keyAtOrBefore(keys,frame)
  if(!a) return keys.length && prop!=='clip'?keys[0].value:baseValue(obj,prop)
  const b=keys.find(k=>k.frame>frame)
  if(!b || a.interpolation==='step' || prop==='clip' || a.frame===frame) return a.value
  if(prop==='position'&&a.orbitArc){
    const pos=sampleArc(a,b,frame)
    if(pos)return pos
  }
  const u=(frame-a.frame)/(b.frame-a.frame)
  const t=a.interpolation==='linear'?u:u*u*(3-2*u)
  return interpolate(a.value,b.value,t)
}
export function listTracks(project) {
  const rows=[]
  const add=(obj,prop,name,kind)=>rows.push({id:obj.id+'|'+prop,obj,prop,name,kind,keys:getKeys(obj,prop)})
  const cameraTracks=obj=>{
    add(obj,'position',obj.name+' · Position','camera')
    add(obj,'target',obj.name+' · Target','camera')
    add(obj,'lens','Focal length','lens')
  }
  const photos=obj=>{
    if(!obj.context?.photos?.length&&!obj.context?.prompt&&!obj.context?.keys?.length)return
    const keys=(obj.context.keys||[]).map(k=>({frame:k.frame,interpolation:'step',value:k.choice}))
    rows.push({id:obj.id+'|references',obj,prop:'references',name:obj.name+' · References',kind:'model',keys})
  }
  const cameras=project.objects.filter(o=>o.kind==='camera')
  cameras.filter(o=>o.id===project.activeCamera).forEach(cameraTracks)
  for(const obj of project.objects.filter(o=>o.kind==='character')) {
    add(obj,'clip',obj.name+' · Motion','motion')
    photos(obj)
    for(const name of Object.keys(obj.bones)) add(obj,'bone/'+name,name,'pose')
    add(obj,'transform',obj.name+' · Transform','pose')
  }
  cameras.filter(o=>o.id!==project.activeCamera).forEach(cameraTracks)
  for(const obj of project.objects.filter(o=>!['camera','character'].includes(o.kind))) {
    add(obj,'transform',obj.name,obj.kind==='light'?'lights':'model')
    photos(obj)
    if(obj.kind==='light') add(obj,'intensity',obj.name+' · Power','lights')
  }
  return rows
}
export function quaternionFor(rotation) {
  return new Quaternion().setFromEuler(new Euler(...rotation.map(MathUtils.degToRad),'XYZ'))
}
