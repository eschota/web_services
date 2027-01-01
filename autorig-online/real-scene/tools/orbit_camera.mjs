// Reuse the saved camera before take-off and after landing. During the hold
// evaluate an actual circle instead of chords between changing target keys.
import fs from 'node:fs'
import {sample} from '../src/project.js'
import {KICK_HOLD_START as first,KICK_HOLD_END as last,kickPosition} from '../src/kick.js'
const root='.work/orbit/'
const take=JSON.parse(fs.readFileSync(root+'live-take.json','utf8').replace(/^\ufeff/,''))
const {camera}=take
const clamp=x=>Math.max(0,Math.min(1,x))
const smooth=x=>{x=clamp(x);return x*x*(3-2*x)}
const mix=(a,b,k)=>a+(b-a)*k
const mix3=(a,b,k)=>a.map((v,i)=>mix(v,b[i],k))
const toBlender=([x,y,z])=>[x,9.62-z,y+.878]
const table=[]
for(let f=1;f<=450;f++){
 const u=clamp((f-first)/(last-first)),r=.12
 const q=(u<r?u*u/(2*r):u>1-r?1-r-(1-u)**2/(2*r):u-r/2)/(1-r)
 const angle=(64+360*q)*Math.PI/180
 const alpha=smooth((f-138)/(first-138))*(1-smooth((f-last)/(354-last)))
 const center=[0,-kickPosition(f).z+.22-.19,1.63]
 const radius=4.07
 const orbit=[radius*Math.sin(angle),center[1]-radius*Math.cos(angle),1.64+.095*Math.sin(2*Math.PI*q)]
 const eye=mix3(toBlender(sample(camera,'position',f)),orbit,alpha)
 const aim=mix3(toBlender(sample(camera,'target',f)),center,alpha)
 const lens=mix(sample(camera,'lens',f),32.8,alpha)
 table.push({frame:f,eye,aim,lens,angle:q*360})
}
fs.writeFileSync(root+'camera.json',JSON.stringify(table))
console.log('Orbit in degrees',table[first-1].angle,table[last-1].angle)

