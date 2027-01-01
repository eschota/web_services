import test from 'node:test'
import assert from 'node:assert/strict'
import {character,makeScene,putKey,sample} from '../src/project.js'
import {kickTake} from '../src/kick-take.js'
test('one true circle at constant radius and focal length throughout the entire frozen pose',()=>{
 const actor=character(),doc=makeScene()
 doc.objects.push(actor)
 const camera=JSON.parse(JSON.stringify(kickTake(doc,actor)))
 const target=sample(camera,'target',177)
 let sum=0,theta
 for(let f=177;f<=324;f++){
   const p=sample(camera,'position',f)
   const next=Math.atan2(p[0]-target[0],p[2]-target[2])
   if(theta!==undefined){
     const d=Math.atan2(Math.sin(next-theta),Math.cos(next-theta))
     assert.ok(d>0&&d<.05)
     sum+=d
   }
   assert.ok(Math.abs(Math.hypot(p[0]-target[0],p[2]-target[2])-4.07)<1e-8)
   assert.equal(sample(camera,'lens',f),32.8)
   assert.ok(Math.max(...sample(camera,'target',f).map((v,i)=>Math.abs(v-target[i])))<1e-10)
   theta=next
 }
 assert.ok(Math.abs(sum-2*Math.PI)<1e-9)
 const old=sample(camera,'position',190)
 putKey(camera,'position',186,[8,9,10])
 assert.deepEqual(sample(camera,'position',186),[8,9,10])
 assert.notDeepEqual(sample(camera,'position',190),old)
})
