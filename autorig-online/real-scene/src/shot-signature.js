import {getKeys,keyAtOrBefore,sample} from './project.js'
import {frameContext} from './frame-context.js'
import {inputOptions,draftSize} from './frame-inputs.js'

export function aiSignature(doc,frame){
  const camera=doc.objects.find(o=>o.id===doc.activeCamera)
  const props=(o,names)=>Object.fromEntries(names.map(name=>[name,sample(o,name,frame)]))
  const options=inputOptions(doc,frame)
  const objects=[]
  for(const o of doc.objects){
    if(!o.visible||o.kind==='camera'||(!options.rgb&&o.kind==='light'))continue
    const {id,kind,color,distance,shadow,primitive,surfaces,variants,sockets,topLayers,bottomLayers,hairLayers,accessoryLayers,hair,cloth}=o
    const item={id,kind,primitive,color,distance,shadow,surfaces,variants,sockets,topLayers,bottomLayers,hairLayers,accessoryLayers,hair,cloth,
                asset:o.asset?.id,...props(o,['transform'])}
    if(!options.rgb){
      delete item.surfaces
      delete item.color
      delete item.shadow
    }
    if(o.kind==='character'){
      const keys=getKeys(o,'clip')
      item.motion={...sample(o,'clip',frame),origin:keyAtOrBefore(keys,frame)?.frame||1,
        next:keys.find(k=>k.frame>frame)?.frame,assets:o.motionAssets?.map(m=>m.id)}
      item.pose=Object.fromEntries(Object.keys(o.bones||{}).sort().map(k=>[k,sample(o,'bone/'+k,frame)]))
    }
    if(o.kind==='light')item.intensity=sample(o,'intensity',frame)
    objects.push(item)
  }
  const shot=doc.aiKeys?.find(k=>k.frame===frame)
  const {view,refs}=frameContext(doc,frame)
  const resolved=view.objects
  const [rgb,photo,depth]=view.guideStrengths
  const inputs={rgb:options.rgb?rgb:null,...(options.rgb?{blur:view.blur,replaceBackground:options.replaceBackground}:{}),depth:view.depthEnabled?depth:null,photo:refs.length?photo:null,scene:options.scene}
  return {v:7,frame,draftSize,inputs,seed:shot?.seed,...(shot?.lockFraming?{lockFraming:true}:{}),fps:doc.fps,...(view.scenePrompt?{scenePrompt:view.scenePrompt}:{}),
    ...(resolved.length?{subjectContext:resolved}:{}),...(options.rgb?{lighting:doc.lighting,lightingRevision:doc.bake?.createdAt??doc.bake?.covered}:{}),
    camera:{...props(camera,['position','target','lens']),follow:camera.follow,aperture:camera.aperture,manualFocus:camera.manualFocus},
    objects}
}
