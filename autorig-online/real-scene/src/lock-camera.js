import {sample,trackKey} from './project.js'
import {KICK_HOLD_START as first,KICK_HOLD_END as last,kickPosition} from './kick.js'
import {orbitPoint} from './orbit-path.js'

const smooth=x=>{x=Math.min(1,Math.max(0,x));return x*x*(3-2*x)}
const lerp=(a,b,t)=>a+(b-a)*t
const blend=(a,b,t)=>a.map((v,i)=>lerp(v,b[i],t))

export function lockKickCamera(camera,actor){
  const [x,y,z]=actor.transform.position
  const holdZ=z+kickPosition(first).z+.19
  const arc={center:[x,y+1.64,holdZ],angle:64,radius:4.07,lift:.095,ramp:.12,start:first,end:last}
  const original=structuredClone(camera)
  for(const prop of ['position','target','lens']){
    const keep=original.tracks[prop].filter(k=>k.frame<138||k.frame>354)
    const marks=[]
    for(let f=138;f<=first;f++)marks.push(f)
    for(let f=last;f<=354;f++)marks.push(f)
    if(prop==='position')for(const n of [186,201,222,246,258,278,295,315])marks.push(n)
    for(const f of marks){
      const t=smooth((f-138)/(first-138))*(1-smooth((f-last)/(354-last)))
      const focus=[x,y+1.63,z+kickPosition(f).z+.19]
      const p=orbitPoint(arc,f)
      p[2]+=focus[2]-holdZ
      const value=prop==='lens'?lerp(sample(original,prop,f),32.8,t):
        blend(sample(original,prop,f),prop==='position'?p:focus,t)
      const k=trackKey(f,value,'linear')
      if(prop==='position'&&f>=first&&f<last)k.orbitArc=arc
      keep.push(k)
    }
    camera.tracks[prop]=keep.sort((a,b)=>a.frame-b.frame)
  }
  return camera
}
