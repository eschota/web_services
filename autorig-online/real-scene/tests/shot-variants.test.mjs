import test from 'node:test'
import assert from 'node:assert/strict'
import {setTimeout as delay} from 'node:timers/promises'
import {rememberStill,sameShot,useStill,watchVariants} from '../src/shot-variants.js'
import {aiSignature} from '../src/shot-signature.js'
import {makeScene} from '../src/project.js'
import {inputOptions} from '../src/frame-inputs.js'

test('Z-depth is the sole scene image until RGB is explicitly enabled',()=>{
 const doc=makeScene()
 const key={frame:1,prompt:'A photograph',inputs:{depth:false}}
 doc.aiKeys=[key]
 const opt=inputOptions(doc,1)
 assert.equal(opt.rgb,false)
 assert.equal(opt.depth,true)
 const a=aiSignature(doc,1)
 assert.equal(a.inputs.rgb,null)
 assert.equal(a.inputs.depth,.8)
 doc.lighting={contrast:5}
 key.inputs.blur=8
 assert.ok(sameShot(a,aiSignature(doc,1)))
 key.inputs.rgb=true
 assert.equal(inputOptions(doc,1).depth,false)
 assert.equal(sameShot(a,aiSignature(doc,1)),false)
})
test('A, B and C are real receipts, not new tasks, and follow the selected cue',()=>{
 const key={frame:1,url:'a.png',digest:'abc',seed:7,prompt:'Side light',state:'completed'}
 rememberStill(key)
 rememberStill(key)
 assert.equal(key.variants.length,1)
 Object.assign(key,{url:'b.png',digest:'xyz',prompt:'Candlelight',seed:8})
 rememberStill(key)
 assert.equal(useStill(key,0),true)
 assert.equal(key.url,'a.png')
 assert.equal(key.seed,7)
 assert.equal(key.queuedPrompt,'Side light')
 assert.equal(key.previousUrl,'b.png')
 assert.equal(useStill(key,0),false)
 assert.equal(useStill(key,1),true)
 assert.equal(key.prompt,'Candlelight')
})
test('an old receipt cannot attach after a camera change',async()=>{
 const key={frame:1,state:'completed',url:'still',variants:[{state:'pending',taskId:'id1'}]}
 let finish
 const waiting=new Promise(done=>finish=done)
 let changes=0
 const watcher=watchVariants({delay:4,status:()=>waiting,changed:()=>changes++})
 watcher.attach({aiKeys:[key]})
 await delay(20)
 delete key.variants
 finish({state:'completed',url:'late'})
 await delay(18)
 watcher.attach(null)
 assert.equal(changes,0)
 assert.equal(key.url,'still')
})
