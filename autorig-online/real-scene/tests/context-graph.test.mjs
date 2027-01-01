import test from 'node:test'
import assert from 'node:assert/strict'
import {attachNodesBridge} from '../deploy/nodes-bridge.js'
import {approvedTake,clearApproval,prepareStillReview,toggleApproval} from '../src/approvals.js'
import {frameContext,intervalDirection} from '../src/frame-context.js'
import {character,makeScene} from '../src/project.js'
import {kickTake} from '../src/kick-take.js'

test('approval belongs to the specific key image and never opts into video on load',()=>{
  const doc={end:450,autoVideo:true,aiKeys:[1,278].map(frame=>({frame,state:'completed',prompt:'action',url:'still'+frame,digest:'abc'+frame})),aiVideos:[{state:'scheduled'},{taskId:'abc',state:'rendering'}]}
  prepareStillReview(doc)
  assert.equal(doc.autoVideo,false)
  assert.equal(doc.aiVideos[0].state,'idle')
  assert.equal(doc.aiVideos[1].state,'rendering')
  assert.equal(approvedTake(doc),false)
  toggleApproval(doc,doc.aiKeys[0])
  assert.equal(approvedTake(doc),false)
  toggleApproval(doc,doc.aiKeys[1])
  assert.equal(approvedTake(doc),true)
  doc.aiKeys[0].digest='pose changed'
  assert.equal(approvedTake(doc),false)
  clearApproval(doc,doc.aiKeys[1])
  assert.equal(doc.autoVideo,false)
})
test('shot context follows the moving actor and preserves separate layers of direction',()=>{
  const doc=makeScene()
  const actor=character('Sura',{id:'actor'})
  doc.objects.push(actor)
  kickTake(doc,actor)
  doc.scenePrompt='Fully dressed stunt performer inside a stone cathedral.'
  actor.context={photos:['front','back','face'].map(id=>({view:id,id,asset:{id,url:'/test/'+id}})),singleReference:true,prompt:'Brown eyes',keys:[{frame:278,choice:'face',prompt:'Focused gaze'}]}
  doc.aiKeys=[{frame:222,prompt:'Rear view'},{frame:278,prompt:'Jump'}]
  assert.equal(frameContext(doc,222).refs[0].id,'back')
  const t=frameContext(doc,278)
  assert.equal(t.refs.length,1)
  assert.equal(t.refs[0].id,'face')
  assert.match(t.text,/Focused gaze/)
  assert.ok(t.text.includes(doc.scenePrompt))
  assert.equal(t.view.framePrompt,'Jump')
  assert.match(intervalDirection(doc,222,278,'Orbit'),/Rear view[\s\S]*Jump/)
})

function graphFor(frames,approvedForVideo){
  globalThis.location=new URL('https://autorig.online/scene')
  globalThis.window={}
  let graph,receive,result
  const host={graphId:()=>null,signature:()=>'draft',load:g=>{graph=g},full:()=>graph,elementFor:id=>({querySelector:()=>({value:graph.nodes.find(n=>n.id===id).value})})}
  const page={location:new URL('https://autorig.online/nodes?fromScene=demo&q=preview'),crypto,AINodesHost:host,history:{replaceState(){}},addEventListener:(_,f)=>receive=f,removeEventListener:()=>{}}
  attachNodesBridge(page,'demo')
  const media=i=>'https://autorig.online/renderfin/render/real-scene/'+String(i).padStart(48,'0')+'.png'
  receive({source:window,origin:location.origin,data:{type:'real-scene:media',nonce:'demo',filename:'Review',scenePrompt:'Cathedral',
    times:frames.map(f=>(f-1)/30),photo:true,frames:frames.map(media),depths:frames.map(f=>media(1000+f)),portraits:frames.map(f=>media(2000+f)),
    contexts:frames.map(f=>({view:{objectPrompt:'Character '+f,camera:{lens:35}}})),stillPrompts:frames.map(f=>'key-'+f),prompt:'Orbit',approvedForVideo},ports:[{postMessage:v=>result=v,close(){}}]})
  assert.ok(result.ok,result.message)
  return graph
}
test('one unapproved key produces only its RGB + depth + identity Qwen graph',()=>{
  const graph=graphFor([278],false)
  assert.equal(graph.nodes.filter(n=>n.service==='qwen_image').length,1)
  assert.equal(graph.nodes.filter(n=>n.service?.startsWith('video')).length,0)
  assert.deepEqual(graph.links.filter(l=>l.to==='photo_0').map(l=>l.input).sort(),['image','prompt','reference_2','reference_3'])
  assert.ok(graph.nodes.some(n=>n.value==='Cathedral'))
  assert.ok(graph.nodes.some(n=>n.value==='Character 278'))
})
test('multi-key shots remain image only until explicit approval',()=>{
  const f=[1,150,186,222,246,278,330,450]
  assert.ok(!graphFor(f,false).nodes.some(n=>n.service?.startsWith('video')))
  const approved=graphFor(f,true)
  const videos=approved.nodes.filter(n=>n.service==='video')
  assert.equal(videos.length,7)
  assert.ok(videos.every(x=>x.params.checkpoint==='h3ErosMax_beta5_3185144.safetensors'))
})


test('key framing has priority without changing the neighbouring key or the scene defaults',()=>{
  const doc=makeScene()
  doc.guideStrengths=[.75,1,.5]
  doc.aiKeys=[{frame:1,lockFraming:true,guideStrengths:[1,1,1],prompt:'Portrait'},{frame:278,prompt:'Jump'}]
  assert.deepEqual(frameContext(doc,1).view.guideStrengths,[1,1,1])
  assert.equal(frameContext(doc,1).view.lockFraming,true)
  assert.deepEqual(frameContext(doc,278).view.guideStrengths,[.75,1,.8])
  assert.equal(frameContext(doc,278).view.lockFraming,false)
})

test('disabled context does not leak scene, text, attachments or photos to adjacent frames',()=>{
  const doc=makeScene(),obj=character('Sura',{id:'actor'})
  doc.objects.push(obj)
  doc.scenePrompt='Shared story'
  obj.sockets=[{name:'Hand',attachments:[{name:'Secret prop'}]}]
  obj.context={prompt:'Secret cast',photos:[{id:'ref',view:'face',asset:{id:'private',url:'/test/face'}}],choice:'ref'}
  const settings={rgb:true,depth:false,blur:4,scene:false,objects:{[obj.id]:{text:false,photos:true,selection:['ref']}}}
  doc.aiKeys=[{frame:44,prompt:'Turn',inputs:settings},{frame:45,prompt:'Stop'}]
  const key=frameContext(doc,44)
  assert.equal(key.view.depthEnabled,false)
  assert.equal(key.view.blur,4)
  assert.equal(key.text,'')
  assert.equal(key.refs.length,1)
  assert.equal(key.view.objects[0].attachments.length,0)
  settings.objects[obj.id].photos=false
  assert.equal(frameContext(doc,44).refs.length,0)
  assert.equal(frameContext(doc,44).view.objects.length,0)
  assert.match(frameContext(doc,45).text,/Shared story[\s\S]*Secret cast[\s\S]*Secret prop/)
  assert.deepEqual(frameContext(doc,45).view.guideStrengths,[1,1,.8])
})
