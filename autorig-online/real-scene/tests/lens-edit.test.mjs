import test from 'node:test'
import assert from 'node:assert/strict'
import {newCamera,sample,putKey} from '../src/project.js'
import {lensKey,lensEdit} from '../src/lens-edit.js'
const make=()=>newCamera('Wide',[2,3,4],[1,1,1],24)
test('lens can change independently of the pose and of every other camera',()=>{
  const c=make(),second=make()
  const start=structuredClone(c)
  assert.equal(lensEdit(c,15,35).mode,'base')
  assert.equal(lensKey(c,15,35),'added')
  assert.equal(lensEdit(c,115,200).mode,'preview')
  assert.equal(sample(c,'lens',15),35)
  assert.equal(lensKey(c,115,200),'added')
  assert.equal(sample(c,'lens',65),117.5)
  assert.equal(lensEdit(c,65,85,{autoKey:true}).mode,'key')
  assert.deepEqual(c.tracks.lens.map(k=>k.value),[35,85,200])
  assert.equal(lensKey(c,65,85),'removed')
  assert.equal(sample(c,'lens',65),117.5)
  assert.deepEqual(second.lens,24)
  assert.deepEqual(c.position,start.position)
  assert.deepEqual(c.target,start.target)
  assert.deepEqual(Object.keys(c.tracks),['lens'])
})
test('auto key retains the first lens and manual key removal leaves an editable base',()=>{
  const c=make()
  lensEdit(c,90,75,{autoKey:true})
  assert.deepEqual(c.tracks.lens.map(k=>[k.frame,k.value]),[[1,24],[90,75]])
  lensKey(c,1,24)
  lensKey(c,90,75)
  assert.equal(c.lens,75)
  assert.equal(lensEdit(c,110,5).mm,8)
  assert.equal(lensEdit(c,110,740).mm,600)
  assert.equal(lensEdit(c,111,54.5,{prompted:true}).mode,'key')
  assert.equal(sample(c,'lens',111),54.5)
})

