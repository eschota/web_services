// Create a review revision from the actual rendered media, keyed to one scene.
import fs from 'node:fs'
import {createHash} from 'node:crypto'
import {lockKickCamera} from '../src/lock-camera.js'
import {aiSignature} from '../src/shot-signature.js'
import {sample} from '../src/project.js'
const read=n=>JSON.parse(fs.readFileSync('.work/orbit/'+n+'.json','utf8').replace(/^\ufeff/,''))
const doc=JSON.parse(fs.readFileSync(0,'utf8'))
const check=process.argv.includes('--check')
const src=read('live-take')
const camera=doc.objects.find(o=>o.id===doc.activeCamera)
const actor=doc.objects.find(o=>o.id===camera.kickSubject)
const media=check?null:read('media-list')
const mediaUrl=m=>'/scene/api/assets/'+m.id
const assert=(test,msg)=>{if(!test)throw new Error(msg)}
assert(doc.updatedAt===src.updatedAt && doc.aiMaster.url===src.master,'Newer scene revision')
assert(actor && doc.fps===30 && doc.end===450 && doc.aiVideos.length===7,'Wrong take')
assert(JSON.stringify(doc.aiKeys.map(k=>[k.frame,k.digest]))===JSON.stringify(src.aiKeys),'Newer key images')
const keys=[1,150,186,222,246,278,330,450]
assert(keys.every((f,i)=>doc.aiKeys[i].frame===f),'Mismatched time marks')
const old=doc.aiMaster
const path=read('camera')
lockKickCamera(camera,actor)
let worst=0
for(const {frame,eye,aim,lens} of path){
 const v=p=>[p[0],9.62-p[2],p[1]+.878]
 const dist=(p,q)=>Math.hypot(...p.map((n,i)=>n-q[i]))
 const err=Math.max(dist(eye,v(sample(camera,'position',frame))),dist(aim,v(sample(camera,'target',frame))),Math.abs(lens-sample(camera,'lens',frame)))
 assert(err<1e-6,'Camera mismatch at '+frame+': '+err)
 worst=Math.max(worst,err)
}
if(check){console.log('Frame checks passed. Max off-orbit position/lens difference:',worst);process.exit(0)}
const now=Date.now()
for(const k of doc.aiKeys){
 const asset=media.keys[k.frame]
 const oldKey={url:k.url,seed:k.seed,digest:k.digest,label:'MiniMax',prompt:k.prompt,sourceTaskId:k.sourceTaskId,state:'completed'}
 const oldVariants=k.variants?.length?k.variants:[oldKey]
 Object.assign(k,{state:'completed',taskId:null,sourceType:'locked-orbit',url:mediaUrl(asset),digest:asset.id,previousUrl:k.url,error:'',updatedAt:now,queuedPrompt:k.prompt.trim()})
 delete k.sourceTaskId;delete k.approvedUrl;delete k.approvedDigest;delete k.farm;delete k.taskSceneId
 delete k.depthThumb;delete k.guideThumb
 k.variants=[{url:k.url,digest:k.digest,seed:k.seed,label:'Locked',state:'completed',prompt:k.prompt},...oldVariants]
 k.signature=aiSignature(doc,k.frame)
}
const videos=doc.aiVideos.map((v,i)=>{
 const a=doc.aiKeys[i],b=doc.aiKeys[i+1],asset=media.clips[v.start]
 assert(v.start===a.frame&&v.end===b.frame,'Clip boundary error')
 const signature={a:a.digest,b:b.digest,fps:30,start:v.start,end:v.end,mode:'locked-orbit',prompt:v.prompt}
 return {signature,mode:'locked-orbit',sourceFps:30,start:v.start,end:v.end,seconds:(v.end-v.start)/30,state:'completed',firstUrl:a.url,lastUrl:b.url,
   url:mediaUrl(asset),digest:asset.id,prompt:v.prompt,updatedAt:now,taskId:null,error:''}
})
const master={kind:'locked-orbit',name:'Locked orbit',url:mediaUrl(media.master),fps:30,sourceFps:30,start:1,end:450,state:'completed',
  keyDigests:doc.aiKeys.map(k=>k.digest),clipDigests:videos.map(v=>v.digest),
  previous:{name:'MiniMax',url:old.url,start:1,end:450,sourceFps:30,fps:30}}
process.stdout.write(JSON.stringify({cameraId:camera.id,tracks:camera.tracks,aiKeys:doc.aiKeys,aiVideos:videos,aiMaster:master}))
