import test from 'node:test'
import assert from 'node:assert/strict'
import {readFile} from 'node:fs/promises'
import {character,makeScene,prayerTake,sample,listTracks} from '../src/project.js'
import {withSlotLibrary} from '../src/slot-library.js'

test('the empty cathedral receives an editable take on a newly imported actor',()=>{
  const doc=makeScene()
  assert.deepEqual(doc.objects.map(o=>o.kind),['camera','cathedral'])
  const actor=character('Test',{name:'custom.glb'})
  doc.objects.push(actor)
  const cam=prayerTake(doc,actor)
  const restored=JSON.parse(JSON.stringify(doc))
  assert.equal(listTracks(restored)[0].obj.id,cam.id)
  assert.equal(listTracks(restored)[3].obj.id,actor.id)
  assert.equal(sample(actor,'clip',149).clip,'prayer')
  assert.equal(sample(actor,'clip',150).clip,'hold')
  assert.equal(sample(cam,'position',300)[1],.2)
  assert.equal(sample(cam,'position',450)[1],.2)
  assert.equal(sample(cam,'lens',300),24)
  assert.equal(sample(cam,'lens',375),112)
  assert.equal(sample(cam,'lens',450),200)
  prayerTake(doc,actor)
  assert.equal(doc.objects.filter(o=>o.kind==='camera').length,2)
})

test('GLB additional children cannot introduce self links, cycles, or duplicate parents',()=>{
  const json={scenes:[{nodes:[0]}],nodes:[
    {children:[1],extras:{realScene:{optionalChildren:[0,1,2,3,4,5,2,9,-4]}}},
    {mesh:0},{mesh:1,extras:{realScene:{slot:'tail',variant:'scales'}}},
    {mesh:2,children:[0],extras:{realScene:{slot:'x'}}},{mesh:3},{mesh:4,extras:{suraInset:true}}
  ]}
  withSlotLibrary({register(make){make({json}).beforeRoot()}})
  assert.deepEqual(json.nodes[0].children,[1,2,5])
})

test('the packaged GLB shows one outfit to plain readers and all items to Real Scene',async t=>{
  const file=await readFile(new URL('../public/sura/sura.glb',import.meta.url)).catch(()=>null)
  if(!file)return t.skip('Install the owner source bundle for asset verification')
  const json=JSON.parse(file.subarray(20,20+file.readUInt32LE(12)).toString())
  const arm=json.nodes.find(n=>n.name==='Sura_Armature')
  const nodes=()=>arm.children.map(i=>json.nodes[i])
  assert.deepEqual(nodes().filter(n=>n.extras?.suraSlot).map(n=>n.name),['OfficeBlouse','PencilSkirt'])
  assert.equal(nodes().some(n=>n.extras?.suraInset),false)
  withSlotLibrary({register(make){make({json}).beforeRoot()}})
  for(const slot of ['top','bottom','hairStyle']){
    assert.equal(new Set(nodes().filter(n=>n.extras?.realScene?.slot===slot).map(n=>n.extras.realScene.variant)).size,3)
  }
  assert.equal(json.skins[0].joints.length,58)
})


test('wearable switches preserve imported geometry and PBR maps by identity',async()=>{
  const {Group,Mesh,MeshStandardMaterial,Texture,BoxGeometry}=await import('three')
  const {configureSura,setSuraStyle}=await import('../src/sura.js')
  const root=new Group()
  const names=['Sura_Body_Front','Sura_Body_Back','Sura_Head','OfficeBlouse','TankTop','PencilSkirt','Hair']
  const nodes=names.map((name,i)=>{
    const mat=new MeshStandardMaterial({name,map:new Texture(),metalnessMap:new Texture(),normalMap:new Texture(),roughnessMap:new Texture(),aoMap:new Texture(),color:0xe7dcca})
    const m=new Mesh(new BoxGeometry(),mat)
    if(i===3||i===4)m.userData={suraOutfit:i===3?'office':'skirt',suraSlot:'top'}
    if(i===5)m.userData={suraOutfit:'office',suraSlot:'bottom'}
    if(i===6)m.userData={suraHair:'waves'}
    root.add(m)
    return [m,m.geometry,mat,mat.map,mat.normalMap,mat.roughnessMap,mat.aoMap,mat.color.getHex()]
  })
  configureSura(root,{bindPose:true})
  for(const items of [['office'],['skirt'],['skirt','office'],[],['office']]){
    setSuraStyle(root,{topLayers:items,hairLayers:[]})
    assert.equal(root.userData.posePreview,items.length===0)
    for(const [m,g,mat,albedo,normal,roughness,ao,tint] of nodes){
      assert.equal(m.geometry,g);assert.equal(m.material,mat)
      assert.equal(m.material.map,albedo);assert.equal(m.material.normalMap,normal)
      assert.equal(m.material.roughnessMap,roughness);assert.equal(m.material.aoMap,ao)
      assert.equal(m.material.color.getHex(),tint)
    }
  }
})

test('stunt camera circles once during the slowed aerial kick and clears the steps',async()=>{
  const {kickTake,kickKeys}=await import('../src/kick-take.js')
  const actor=character('Sura',{name:'character.glb'})
  const doc=makeScene();doc.objects.push(actor)
  const camera=kickTake(doc,actor)
  assert.equal(doc.activeCamera,camera.id)
  assert.equal(actor.transform.position[1],-.878)
  let last,arc=0
  for(let frame=177;frame<=324;frame++){
    const [x,,z]=sample(camera,'position',frame),[cx,,cz]=sample(camera,'target',frame)
    const angle=Math.atan2(x-cx,z-cz)
    if(last!=null)arc+=Math.atan2(Math.sin(angle-last),Math.cos(angle-last))
    last=angle
  }
  assert.ok(Math.abs(arc-Math.PI*2)<.03)
  assert.equal(sample(actor,'clip',246).clip,'kick')
  assert.deepEqual(kickKeys().map(k=>k.frame),[1,150,186,222,246,278,330,450])
})

