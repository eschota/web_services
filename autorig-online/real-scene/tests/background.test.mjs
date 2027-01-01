import test from 'node:test'
import assert from 'node:assert/strict'
import {replaceSet,foregroundIds} from '../src/guide-capture.js'
import {inputOptions} from '../src/frame-inputs.js'
import {stillDirection} from '../src/identity.js'

test('replacement removes static texture while leaving foreground RGB intact',()=>{
  const w=32,h=24
  const image=new Uint8ClampedArray(w*h*4),mask=new Uint8ClampedArray(image.length)
  for(let y=0;y<h;y++)for(let x=0;x<w;x++){
    const i=4*(x+y*w)
    const v=(x+y)%2?12:220
    image.set([v,v,150,255],i)
    if(x>=10&&x<22&&y>=8&&y<16)mask.set([255,255,255,255],i)
  }
  const original=image.slice()
  replaceSet(image,mask,w,h)
  for(let p=0;p<image.length;p+=4){
    if(mask[p])assert.deepEqual(image.slice(p,p+4),original.slice(p,p+4))
    else assert.deepEqual(image.slice(p,p+4),image.slice(0,4))
  }
  assert.throws(()=>replaceSet(image,mask,1,1),/dimensions/)
})
test('mask keeps cast and moving props only, excluding hidden actors, lights and the set',()=>{
  const doc={objects:[{kind:'cathedral',id:'room'},{kind:'character',id:'actor'},
    {kind:'character',id:'removed',visible:false},{kind:'model',id:'prop',static:false},
    {kind:'model',id:'bench',static:true},{kind:'model',id:'floor',primitive:'floor'},
    {kind:'light',id:'lamp'}]}
  assert.deepEqual([...foregroundIds(doc)],['actor','prop'])
})
test('background choice is local to a key and changes the instruction in both directions',()=>{
  const doc={aiKeys:[{frame:1,inputs:{replaceBackground:false}}]}
  assert.equal(inputOptions(doc,1).replaceBackground,false)
  assert.equal(inputOptions(doc,2).replaceBackground,true)
  assert.match(stillDirection(inputOptions(doc,1)),/Preserve the setting/)
  assert.match(stillDirection(inputOptions(doc,2)),/Rebuild the entire location/)
  assert.doesNotMatch(stillDirection(inputOptions(doc,2)),/Preserve the setting/)
})
