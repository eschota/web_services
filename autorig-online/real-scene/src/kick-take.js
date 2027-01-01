import {kickPosition} from './kick.js'
import {newCamera,clipSettings,trackKey} from './project.js'
import {MathUtils} from 'three'

const ease=(a,b,x)=>MathUtils.smoothstep(x,a,b)
export const stuntFrames=[1,150,246,330,450]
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
  for(const key of ['target','position','lens'])camera[key]=structuredClone(camera.tracks[key][0].value)
  doc.frame=1
  doc.end=450
  doc.fps=30
  doc.activeCamera=camera.id
  doc.name='Sura · Flying kick'
  return camera
}

export function kickKeys(){
  const identity='Photograph the same adult stunt performer Sura, a 27-year-old woman with black hair, in the exact same fully covered costume. Focused calm expression, lips closed. Gothic cathedral, stained glass and shafts of light. Realistic film photography, full figure. Match the pose, the floor and the entire camera view exactly.'
  const actions=[
    'She is running forward with a strong stride.',
    'She is taking off for a forward jumping kick, knee raised, arms in guard.',
    'Hold the airborne kick at full extension. The left leg strikes forward at chest height and the right leg folds behind. The performer is suspended above the ground.',
    'She begins to retract her kick while still suspended in the air.',
    'The stunt performer has landed, balanced in a fighting stance.'
  ]
  const video=[
    'Track the performer as she accelerates into a sprint and launches forward. The camera glides backwards and to the side, keeping her entire body in frame. A single uninterrupted cinematic take, no cuts.',
    'She jumps up and drives the left foot forward in a powerful flying kick, right leg bent. Action slows almost to a standstill as the camera orbits halfway around her, from side to back. Stone arches move in parallax. No cuts.',
    'Continue orbiting around the suspended kick. Her toes stay almost frozen in the air, hair trailing with inertia, the camera travels to the opposite side. Keep the cathedral moving behind her with parallax. No cut.',
    'Time returns to normal as she withdraws her left leg, lands firmly on the stone floor and takes a stable guarded stance. The camera glides to a halt. No cut.'
  ]
  return stuntFrames.map((frame,i)=>({frame,prompt:identity+' '+actions[i],videoPrompt:video[i]
    ?video[i]+' Same woman and costume, natural anatomy, no other people, no dialogue.':undefined,
    videoMode:'minimax',seed:367107}))
}

