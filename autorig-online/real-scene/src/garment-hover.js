import {suraItem,suraMeshes,setSuraStyle} from './sura.js'
import {layersKey,layersFor,wardrobeOptions} from './inspector.js'

// The lock represents one slot on one instance. Replacing a mesh, changing
// its silhouette or intersecting a different layer cannot invalidate this key.
export function installGarmentHover(canvas,{stage,state,object,checkpoint,refresh}) {
  let focus=null, latest=null, raf=0, delta=0, lastWheel=0, anchor=null, latched=null
  function clear(keepWheel=false){
    if(keepWheel!==true)latched=null
    if(raf)cancelAnimationFrame(raf)
    raf=0;latest=null;anchor=null;delta=0
    if(!focus)return
    focus=null
    stage.outline([])
  }
  function meshes(target){
    const {runtime:r,kind,slot,item}=target
    if(kind==='native')return suraMeshes(r.source,slot,item)
    if(kind==='variant')return r.variants.meshes(slot,item)
    const nodes=[]
    r.source.traverseVisible(n=>{if(n.isMesh&&n.userData.sceneAttachment===item)nodes.push(n)})
    return nodes
  }
  function resolve(e){
    const h=stage.pick(e,true,true)
    if(!h)return null
    const r=stage.findRuntime(h.id)
    if(!r)return null
    const tags=h.mesh.userData
    let found,kind
    if(typeof tags.sceneAttachment==='string'){
      kind='attachment'
      found={slot:tags.socketId,item:tags.sceneAttachment}
    }else if(r.sura){
      kind='native'
      found=suraItem(r.source,h.mesh)
    }else{
      kind='variant'
      found=r.variants?.hit(h.mesh)
    }
    return found?{...found,kind,runtime:r,id:h.id}:null
  }
  function follow(e){
    if(anchor&&Math.hypot(e.clientX-anchor.x,e.clientY-anchor.y)<9)return
    anchor=null
    const next=resolve(e)
    if(!next){clear(true);return}
    if(focus?.id===next.id && focus.kind===next.kind&&focus.slot===next.slot&&focus.item===next.item)return
    focus=next
    delta=0
    stage.outline(meshes(next))
  }
  function allowed(){
    return !stage.busy && !state.loading && !state.exporting && !state.baking && !state.playing &&
      stage.pass==='beauty' && state.tool==='select' && !document.querySelector('dialog[open]')
  }
  function move(e){
    if(!allowed()||e.buttons||e.pointerType==='touch'){clear(true);return}
    latest=e
    if(!raf)raf=requestAnimationFrame(()=>{
      raf=0
      if(latest&&allowed())follow(latest)
    })
  }
  function wheel(e){
    if(e.ctrlKey||e.metaKey||e.altKey||!e.deltaY||!allowed()){clear();return}
    if(raf){cancelAnimationFrame(raf);raf=0}
    // A replacement can force a fresh browser hit-test (pointerleave/enter).
    // Keep the scroll target separately from the transient paint selection.
    if(latched&&Math.hypot(e.clientX-latched.x,e.clientY-latched.y)<10
      &&latched.focus.runtime===stage.findRuntime(latched.focus.id)){
      focus=latched.focus
      anchor={x:latched.x,y:latched.y}
    }else{
      latched=null
      follow(e)
    }
    if(!focus)return
    const {kind,id,slot,item,runtime:r}=focus
    const o=object(id)
    if(!o||!o.visible||r!==stage.findRuntime(id)){clear();return}
    const ext=kind==='attachment'?o.sockets?.find(s=>s.id===slot)?.attachments:null
    const group=kind==='variant'?r.variants.slots.find(g=>g.slot===slot):null
    const choices=kind==='native'?wardrobeOptions[slot].map(x=>x[0]):group?.items??ext?.map(x=>x.id)
    if(!choices||choices.length<2)return
    e.preventDefault()
    e.stopImmediatePropagation()
    anchor??={x:e.clientX,y:e.clientY}
    latched={...anchor,focus}
    const now=performance.now()
    if(now-lastWheel>220||Math.sign(delta)!==Math.sign(e.deltaY))delta=0
    lastWheel=now
    delta+=e.deltaY*(e.deltaMode===1?32:e.deltaMode===2?120:1)
    if(Math.abs(delta)<32)return
    const direction=Math.sign(delta)
    delta=0
    const active=kind==='native'?layersFor(o,slot):group?.active??ext.filter(x=>x.visible!==false).map(x=>x.id)
    const start=choices.indexOf(item)
    let index=start
    for(let i=0;i<choices.length;i++){
      index=(index+direction+choices.length)%choices.length
      if(!active.includes(choices[index]))break
    }
    const next=choices[index]
    if(start<0||next===item)return
    checkpoint()
    const updated=active.map(x=>x===item?next:x)
    if(kind==='native'){
      o[layersKey(slot)]=updated
      o[slot]=updated.at(-1)||'none'
      setSuraStyle(r.source,o)
      if(state.selected===id)r.sockets.selectSocket(slot)
    }else if(kind==='variant'){
      r.variants.select(slot,updated)
    }else{
      for(const x of ext) x.visible=updated.includes(x.id)
      r.sockets.sync(o).catch(console.error)
    }
    focus.item=next
    stage.outline(meshes(focus))
    stage.evaluate({keepView:true})
    refresh(o)
  }
  canvas.addEventListener('pointermove',move)
  canvas.addEventListener('wheel',wheel,{capture:true,passive:false})
  canvas.addEventListener('pointerleave',()=>clear(true))
  canvas.addEventListener('pointercancel',()=>clear(true))
  canvas.addEventListener('pointerdown',()=>clear())
  window.addEventListener('blur',()=>clear(true))
  window.addEventListener('pointerdown',()=>{latched=null},true)
  window.addEventListener('keydown',e=>{if(e.key==='Escape'||e.ctrlKey||e.metaKey)clear()})
  return {clear}
}

