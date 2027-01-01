import {lockKickCamera} from './lock-camera.js'
import {setStuntDirections} from './stunt-cues.js'
import {kickPosition} from './kick.js'
import {newCamera,clipSettings,trackKey} from './project.js'
import {MathUtils} from 'three'

const ease=(a,b,x)=>MathUtils.smoothstep(x,a,b)
export const stuntFrames=[1,150,186,222,246,278,330,450]
export function kickTake(doc,actor){
  let camera=doc.objects.find(o=>o.kind==='camera'&&o.kickSubject===actor.id)
  if(!camera){
    camera=newCamera('Orbit · 10,000 fps',[0,1.2,4],[0,1,0],31)
    camera.kickSubject=actor.id
    doc.objects.push(camera)
  }
  actor.clip={...clipSettings('kick'),loop:false}
  actor.tracks.clip=[trackKey(1,actor.clip,'step')]
  // The altar platform is 0.878 m above the nave. Keep both footfall and
  // landing on the same length of unobstructed carpet, clear of its stairs.
  const nave=doc.objects.some(o=>o.kind==='cathedral'&&o.visible)
  const floor=nave?-.878:0, origin=nave?9.4:4.6
  actor.transform.position=[0,floor,origin]
  actor.transform.rotation=[0,0,0]
  actor.tracks.transform=[]
  camera.follow=null
  camera.aperture=5.6
  camera.tracks={position:[],target:[],lens:[]}
  // Closely spaced linear chord keys keep orbital velocity consistent. The
  // camera eases into its orbit as motion ramps to 30/10000 and brakes on exit.
  const marks=[1,28,55,81,101,115,128,139,150,162,175,186]
  for(let f=190;f<315;f+=5)marks.push(f)
  marks.push(315,323,330,338,345,353,365,385,415,450)
  for(const f of marks){
    const pelvis=kickPosition(f)
    const air=ease(130,184,f)*(1-ease(316,365,f))
    const target=[0,floor+pelvis.y+.015+.11*air,origin+pelvis.z+.19*air]
    const u=MathUtils.clamp((f-177)/147,0,1)
    const ramp=0.1
    const arc=(u<ramp?u*u/(2*ramp):u>1-ramp?1-ramp-(1-u)**2/(2*ramp):u-ramp/2)/(1-ramp)
    const theta=MathUtils.degToRad(30+34*ease(1,175,f)+arc*360-36*ease(325,450,f))
    const radius=4.65-.58*air-.15*ease(365,450,f)
    const position=[radius*Math.sin(theta),floor+1.24+.4*air+.12*Math.sin(arc*2*Math.PI),target[2]+radius*Math.cos(theta)]
    const lens=31+1.8*air+3*ease(365,450,f)
    camera.tracks.position.push(trackKey(f,position,'linear'))
    camera.tracks.target.push(trackKey(f,target,'linear'))
    camera.tracks.lens.push(trackKey(f,lens,'linear'))
  }
  lockKickCamera(camera,actor)
  for(const key of ['target','position','lens'])camera[key]=structuredClone(camera.tracks[key][0].value)
  doc.frame=1
  doc.end=450
  doc.fps=30
  doc.activeCamera=camera.id
  doc.name='Sura · Flying kick'
  return camera
}

export function kickKeys(){
  const doc={aiKeys:stuntFrames.map(frame=>({frame,seed:367107}))}
  setStuntDirections(doc)
  return doc.aiKeys
}
