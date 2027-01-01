import {inputOptions} from './frame-inputs.js'
import {resolveContext} from './object-context.js'
import {contextSheet,sheetDescription} from './context-sheet.js'
import {sample,keyAtOrBefore,getKeys} from './project.js'

const clean=x=>String(x||'').trim()
export function frameContext(doc,frame){
  const options=inputOptions(doc,frame)
  const ctx=resolveContext(doc,frame)
  const camera=doc.objects.find(o=>o.id===doc.activeCamera)
  const actorById=new Map(doc.objects.map(o=>[o.id,o]))
  const subjects=ctx.objects.filter(o=>o.prompt||o.photos.length).map(o=>{
    const item=actorById.get(o.id)
    const clip=item.kind==='character'?sample(item,'clip',frame):null
    return {id:o.id,name:o.name,kind:o.kind,description:o.prompt,includeText:o.includeText,view:o.view,choice:o.activeChoice,
      photos:o.photos.map(p=>({view:p.view,id:p.asset.id})),
      motion:clip?{...clip,from:keyAtOrBefore(getKeys(item,'clip'),frame)?.frame||1}:null,
      attachments:(o.includeText?item.sockets||[]:[]).flatMap(s=>(s.attachments||[]).filter(a=>a.visible!==false).map(a=>({socket:s.name,name:a.name})))}
  })
  const direction=options.scene?clean(doc.scenePrompt):''
  const shot=doc.aiKeys?.find(k=>k.frame===frame)
  const prompts=subjects.filter(o=>o.includeText).map(o=>[o.name,o.kind,o.description,o.attachments.map(a=>a.name+' on '+a.socket).join(', ')].filter(Boolean).join(' · ')).join('\n')
  const view={version:1,type:'RealScene.FrameContext',sceneId:doc.id,frame,fps:doc.fps,
    camera:camera?{id:camera.id,position:sample(camera,'position',frame),target:sample(camera,'target',frame),
      lens:sample(camera,'lens',frame),follow:camera.follow}:null,
    guideStrengths:options.guideStrengths,rgbEnabled:options.rgb,depthEnabled:options.depth,replaceBackground:options.replaceBackground,blur:options.blur,seed:shot?.seed,lockFraming:!!shot?.lockFraming,scenePrompt:direction,framePrompt:clean(shot?.prompt),objectPrompt:prompts,objects:subjects}
  return {view,refs:ctx.references,text:[direction,prompts].filter(Boolean).join('\n\n')}
}

export async function frameReferences(doc,frame){
  const {view,refs,text}=frameContext(doc,frame)
  const portrait=await contextSheet(refs)
  return {portrait,scenePrompt:text,referenceGuide:sheetDescription(refs,view.rgbEnabled&&view.depthEnabled?3:2),view,
    guideStrengths:view.guideStrengths,rgbEnabled:view.rgbEnabled,depthEnabled:view.depthEnabled,replaceBackground:view.replaceBackground,lockFraming:view.lockFraming,camera:view.camera}
}

export function intervalDirection(doc,a,b,action){
  const from=frameContext(doc,a),to=frameContext(doc,b)
  const scenes=[from.text,to.text].filter((v,i,arr)=>v&&arr.indexOf(v)===i)
  const prompts=[from.view.framePrompt,to.view.framePrompt]
  const details=scenes.length?['Opening key. '+prompts[0],'Final key. '+prompts[1]]:[]
  return [action,...details,...scenes].filter(Boolean).join('\n\n').slice(0,3950)
}
