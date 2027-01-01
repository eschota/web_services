import {inputOptions,guideFrame,draftSize} from './frame-inputs.js'
import {editKey} from './key-settings.js'
import {approvedTake,clearApproval,toggleApproval,prepareStillReview} from './approvals.js'
import {frameContext,frameReferences,intervalDirection} from './frame-context.js'
import {createAIQueue} from './ai-queue.js'
import {createAITimeline} from './ai-timeline.js'
import * as render from './ai-render.js'
import {getKeys,keyAtOrBefore,sample} from './project.js'
import {notify} from './ui.js'

function aiSignature(doc,frame){
  const camera=doc.objects.find(o=>o.id===doc.activeCamera)
  const props=(o,names)=>Object.fromEntries(names.map(name=>[name,sample(o,name,frame)]))
  const objects=[]
  for(const o of doc.objects){
    if(!o.visible||o.kind==='camera')continue
    const {id,kind,color,distance,shadow,primitive,surfaces,variants,sockets,topLayers,bottomLayers,hairLayers,accessoryLayers,hair,cloth}=o
    const item={id,kind,primitive,color,distance,shadow,surfaces,variants,sockets,topLayers,bottomLayers,hairLayers,accessoryLayers,hair,cloth,
                asset:o.asset?.id,...props(o,['transform'])}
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
  const options=inputOptions(doc,frame)
  const resolved=view.objects
  const [rgb,photo,depth]=view.guideStrengths
  const inputs={rgb,blur:view.blur,depth:view.depthEnabled?depth:null,photo:refs.length?photo:null,scene:options.scene}
  return {v:5,frame,draftSize,inputs,seed:shot?.seed,...(shot?.lockFraming?{lockFraming:true}:{}),fps:doc.fps,...(view.scenePrompt?{scenePrompt:view.scenePrompt}:{}),
    ...(resolved.length?{subjectContext:resolved}:{}),lighting:doc.lighting,lightingRevision:doc.bake?.createdAt??doc.bake?.covered,
    camera:{...props(camera,['position','target','lens']),follow:camera.follow,aperture:camera.aperture,manualFocus:camera.manualFocus},
    objects}
}

function png(canvas){
  return new Promise((resolve,reject)=>canvas.toBlob(blob=>blob?resolve(blob):reject(Error('Unable to read scene pixels.')),'image/png'))
}
const keyText=k=>k?.prompt?.trim()||''
export function createVideoStudio({timeline,stage,getDoc,state,seek,checkpoint,commitView,updateEditor,clearHover,preview}){
  let ui,active,checkTimer,videoTimer,lastPreview,thumbAt=0,receipts,patchTimer
  let write=Promise.resolve()
  function persistResults(){
    clearTimeout(patchTimer)
    if(!active?.updatedAt||state.dirty)return
    const scene=active
    patchTimer=setTimeout(()=>{
      if(active!==scene||state.dirty)return
      const {updatedAt,aiKeys,aiVideos,aiCache}=scene
      const body=JSON.stringify({updatedAt,aiKeys,aiVideos,aiCache})
      write=write.then(async()=>{
        const result=await fetch('/scene/api/scenes/'+encodeURIComponent(scene.id)+'/results',{
          method:'PATCH',headers:{'Content-Type':'application/json'},body
        })
        if(!result.ok&&result.status!==409)throw Error('Save the scene to keep the rendered media.')
      }).catch(e=>notify(e.message))
    },600)
  }
  const store=()=>{
    if(active!==getDoc()||!active?.id)return
    const {aiKeys,aiVideos,aiCache,autoVideo,aiInputDrafts}=active
    try{sessionStorage.setItem('rs.draft.'+active.id,JSON.stringify({aiKeys,aiVideos,aiCache,autoVideo,aiInputDrafts,updatedAt:active.updatedAt}))}catch{}
  }
  const queue=createAIQueue({capture,render,changed(key){
    if(!active)return
    store()
    persistResults()
    ui?.update()
    if(key.state==='completed'&&key.frame&&active.autoVideo===true&&approvedTake(active))planVideos()
    receipts?.(key)
  }})
  const still=frame=>active?.aiKeys?.find(k=>k.frame===frame)
  async function capture(frame){
    const doc=active
    if(doc!==getDoc()||stage.poseOnly())throw Error('Choose a complete outfit for a rendered reference.')
    while(state.exporting||stage.busy||state.loading||state.playing){
      await new Promise(resolve=>setTimeout(resolve,180))
      if(doc!==active)throw Error('Scene changed.')
    }
    const oldFrame=doc.frame,oldPass=stage.pass
    state.exporting=true
    clearHover()
    try{
      await stage.begin(draftSize.guideWidth,draftSize.guideHeight)
      doc.frame=frame
      stage.evaluate()
      const canvas=stage.renderer.domElement
      stage.setPass('beauty');stage.draw()
      const entry=still(frame)
      const makeThumb=()=>{
        const miniature=document.createElement('canvas')
        miniature.width=384;miniature.height=216
        miniature.getContext('2d').drawImage(canvas,0,0,384,216)
        return miniature.toDataURL('image/jpeg',.83)
      }
      if(entry)entry.guideThumb=makeThumb()
      const options=inputOptions(doc,frame)
      const rgb=png(guideFrame(canvas,options.blur))
      let depth=null
      if(options.depth){
        stage.setPass('depth');stage.draw()
        depth=png(canvas)
        if(entry)entry.depthThumb=makeThumb()
      }else if(entry)delete entry.depthThumb
      // toBlob snapshots synchronously. Give the editor back its viewport
      // before PNG encoding and network I/O finish in the background.
      return Promise.all([rgb,depth,frameReferences(doc,frame)]).then(([rgb,depth,context])=>({rgb,depth,...context,width:draftSize.width,height:draftSize.height}))
    }finally{
      doc.frame=oldFrame
      stage.setPass(oldPass)
      stage.finish()
      state.exporting=false
      updateEditor()
      stage.draw()
    }
  }
  function schedule(key,now=false){
    if(!keyText(key)){if(key.state&&key.state!=='idle')queue.cancel(key.frame);return}
    const signature=aiSignature(active,key.frame)
    if(!now&&key.state&&key.state!=='idle'&&key.queuedPrompt===keyText(key)&&
      JSON.stringify(signature)===JSON.stringify(key.signature))return
    clearApproval(active,key)
    key.queuedPrompt=keyText(key)
    for(const clip of active.aiVideos)if(clip.start===key.frame||clip.end===key.frame){
      if(clip.state!=='idle')queue.cancel(clip)
    }
    if(now)queue.flush(key.frame,signature)
    else queue.schedule(key.frame,signature)
  }
  function invalidate(){
    clearTimeout(checkTimer)
    checkTimer=setTimeout(()=>{
      if(!active||active!==getDoc()||state.loading)return
      for(const key of active.aiKeys)if(key.frame<=active.end)schedule(key)
    },110)
  }
  function setPrompt(frame,value){updateShot(frame,{prompt:value})}
  function updateShot(frame,change){
    if(!active||state.loading||state.exporting||!Number.isInteger(frame)||frame<1||frame>active.end)return
    let key=still(frame)
    const before=key?.inputs??active.aiInputDrafts?.[frame]
    const inputs=change.inputs??before
    const value=String(change.prompt??key?.prompt??'').slice(0,4000)
    const promptChanged=(key?.prompt||'')!==value
    if(!promptChanged&&JSON.stringify(inputs)===JSON.stringify(before))return
    if(!key&&!value.trim()&&!inputs)return
    checkpoint()
    if(!value.trim()){
      if(inputs)(active.aiInputDrafts??={})[frame]=structuredClone(inputs)
      if(key)removeKey(frame,true)
      else store()
    }else{
      if(frame===active.frame&&promptChanged)commitView()
      if(!key){
        key={frame,seed:199714,prompt:''}
        active.aiKeys.push(key)
        active.aiKeys.sort((a,b)=>a.frame-b.frame)
      }
      if(active.aiInputDrafts)delete active.aiInputDrafts[frame]
      if(inputs)key.inputs=structuredClone(inputs)
      key.prompt=value
      schedule(key)
      store()
    }
    ui.update()
    receipts?.(key)
  }
  function removeKey(frame,already=false){
    if(!already)checkpoint()
    active.autoVideo=false
    queue.cancel(frame)
    for(const v of active.aiVideos)if(v.start===frame||v.end===frame)queue.cancel(v)
    active.aiKeys=active.aiKeys.filter(k=>k.frame!==frame)
    active.aiVideos=active.aiVideos.filter(v=>v.start!==frame&&v.end!==frame)
    store()
    ui.update();receipts?.()
  }
  function moveKey(from,to,copy){
    const source=still(from)
    if(!source||to===from||state.exporting)return
    if(still(to)){notify('There is already an AI key at frame '+to);return}
    checkpoint()
    const {prompt,seed,videoMode,videoPrompt,guideStrengths,lockFraming}=source
    if(!copy)removeKey(from,true)
    const key={frame:to,prompt,seed,videoMode,videoPrompt,guideStrengths,lockFraming,inputs:structuredClone(source.inputs),inputVersion:source.inputVersion}
    if(active.aiInputDrafts)delete active.aiInputDrafts[to]
    active.aiKeys.push(key)
    active.aiKeys.sort((a,b)=>a.frame-b.frame)
    seek(to)
    schedule(key)
    store();ui.update()
  }
  function video(start,end,mode,automatic=false){
    if(!approvedTake(active)){
      if(!automatic)notify('Approve every key image before generating video.')
      return
    }
    const a=still(start),b=still(end)
    if(!a?.url||!b?.url||a.state!=='completed'||b.state!=='completed'){
      if(!automatic)notify('Wait for both keyframes to finish.')
      return
    }
    const clip=active.aiVideos.find(v=>v.start===start&&v.end===end)
    const action=a.videoPrompt||[keyText(a),keyText(b),'Continuous natural action. Keep the subject, clothing and setting consistent. No cuts.'].join(' ')
    const prompt=intervalDirection(active,start,end,action)
    const signature={a:a.digest,b:b.digest,fps:active.fps,start,end,mode,prompt}
    if(clip&&JSON.stringify(clip.signature)===JSON.stringify(signature)&&clip.state!=='idle'){
      if(!automatic&&clip.state==='error')queue.retry(clip)
      return
    }
    if(!automatic)checkpoint()
    if(clip && clip.signature?.mode!==mode){
      // Don't present a prior provider's render under a new provider label.
      // Its original receipt remains available in the digest cache.
      queue.cancel(clip)
      clip.previousUrl=''
    }
    queue.video({start,end,prompt,mode,signature,seed:610053+start})
  }
  function planVideos(){
    clearTimeout(videoTimer)
    videoTimer=setTimeout(()=>{
      if(!active||active.autoVideo!==true||!approvedTake(active)||active!==getDoc())return
      const keys=active.aiKeys.filter(k=>keyText(k)&&k.frame<=active.end).sort((a,b)=>a.frame-b.frame)
      // Removed or split intervals remain cached by digest, never on the active track.
      const pairs=new Set(keys.slice(1).map((k,i)=>keys[i].frame+'-'+k.frame))
      for(const v of active.aiVideos)if(!pairs.has(v.start+'-'+v.end)&&v.taskId)queue.cancel(v)
      active.aiVideos=active.aiVideos.filter(v=>pairs.has(v.start+'-'+v.end))
      store();persistResults()
      for(let i=1;i<keys.length;i++){
        const a=keys[i-1],b=keys[i],seconds=(b.frame-a.frame)/active.fps
        if(seconds>15||seconds<.32)continue
        const mode=a.explicitVideoMode||'minimax'
        video(a.frame,b.frame,mode,true)
      }
    },1200)
  }
  function retry(frame){
    const key=still(frame)
    if(key){
      if(key.taskId&&key.state==='error')queue.retry(frame)
      else{
        checkpoint()
        if(key.state==='completed')key.seed=(Number(key.seed)||1)+1
        schedule(key,true)
      }
    }
    else if(typeof frame==='object'&&approvedTake(active))queue.retry(frame)
  }
  function openKeySettings(frame){
    const key=still(frame)
    if(!key||state.exporting)return
    editKey(key,active,patch=>{
      checkpoint()
      Object.assign(key,patch)
      schedule(key);store();ui.update();receipts?.(key)
    })
  }
  ui=createAITimeline({timeline,getDoc,seek,setPrompt,removeKey,moveKey,generateVideo:video,retry,
    keySettings:openKeySettings,waitingCount:queue.waitingCount,
    async clearWaiting(){
      const result=await queue.clearWaiting()
      store();ui.update();persistResults()
      notify(result.cancelled+' cleared · '+result.running+' already started'+(result.unknown?' · '+result.unknown+' unconfirmed':''))
    },
    reviewKey(frame){
      const key=still(frame)
      if(!key||state.exporting)return
      checkpoint();toggleApproval(active,key);store();ui.update()
    },
    onVideoMode(start,end,mode){
      const key=still(start)
      if(!key)return
      checkpoint()
      key.videoMode=key.explicitVideoMode=mode
      store()
    },
    onAutoVideo(value){if(value&&!approvedTake(active))return;checkpoint();active.autoVideo=!!value;store();if(active.autoVideo)planVideos();ui.update()},
    preview(){
      if(state.loading||state.exporting)return lastPreview||''
      if(!lastPreview||performance.now()-thumbAt>180){lastPreview=preview();thumbAt=performance.now()}
      return lastPreview
    }
  })
  function attach(doc,restore=true){
    clearTimeout(checkTimer);clearTimeout(videoTimer)
    active=doc
    if(restore&&doc.updatedAt){
      try{
        const saved=JSON.parse(sessionStorage.getItem('rs.draft.'+doc.id))
        if(saved&&saved.updatedAt===doc.updatedAt)Object.assign(doc,saved)
      }catch{}
    }
    prepareStillReview(doc)
    // Opening an old review must not re-submit all its stills on the first unrelated edit.
    for(const key of doc.aiKeys||[])if(key.signature?.v!==5&&['completed','pending','rendering','error'].includes(key.state)){
      key.signature=structuredClone(aiSignature(doc,key.frame))
      key.queuedPrompt=keyText(key)
    }
    queue.attach(doc)
    ui.update()
  }
  return {attach,updateShot,openKeySettings,update:()=>ui.update(),invalidate,store,apply(){
    for(const k of active.aiKeys)schedule(k)
    store();ui.update()
  },onReceipt(fn){receipts=fn}}
}
