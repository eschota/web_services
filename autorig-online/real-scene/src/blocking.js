import {frameContext} from './frame-context.js'
import { Vector3 } from 'three'
import { download, notify } from './ui.js'

const compact = n => Number(n.toFixed(6))
const xyz = v => v.toArray().map(compact)

export async function exportBlocking(stage, project){
  const frame = project.frame
  const camera = stage.camera
  const point = new Vector3()
  const projected = new Vector3()
  const frames = []
  const actors = project.objects.filter(x=>x.kind==='character'&&x.visible).map(item=>{
    const rig = stage.findRuntime(item.id).actor
    return {id:item.id,name:item.name,root:rig, joints:rig.bones.map(b=>b.name)}
  })
  const size = [stage.renderer.domElement.width,stage.renderer.domElement.height]
  try {
    for(let f=1;f<=project.end;f++){
      project.frame=f
      stage.evaluate()
      camera.updateMatrixWorld()
      const subjects = actors.map(({id,root})=>{
        const joints = root.bones.map(b=>{
          b.getWorldPosition(point)
          projected.copy(point).project(camera)
          return [...xyz(point),compact((projected.x+1)*.5),compact((1-projected.y)*.5)]
        })
        return {id,joints}
      })
      frames.push({frame:f,context:frameContext(project,f).view,seconds:compact((f-1)/project.fps),camera:{
        world:camera.matrixWorld.toArray().map(compact),
        projection:camera.projectionMatrix.toArray().map(compact),
        position:xyz(camera.position),focalLength:compact(camera.getFocalLength()),
        aperture:camera.userData.aperture,focusDistance:compact(camera.userData.focusDistance)
      },subjects})
      if(f%25===0){
        notify('Exporting camera and pose data · '+f+' / '+project.end,15000)
        await new Promise(resolve=>setTimeout(resolve,0))
      }
    }
    const payload={
      format:'RealScene.Blocking/1',name:project.name,rate:project.fps,size,
      coordinates:'Three.js Y up, metres. Column-major matrices. Joints use world X Y Z and projected U V, top left origin.',
      references:project.objects.filter(o=>o.context).map(o=>({id:o.id,name:o.name,context:o.context})),
      camera:project.activeCamera,actors:actors.map(({id,name,joints})=>({id,name,joints})),frames
    }
    download(new Blob([JSON.stringify(payload)],{type:'application/json'}),project.name+'.blocking.json')
    notify('Camera and joint data exported')
  }finally{
    project.frame=frame
    stage.evaluate()
    stage.invalidate()
  }
}
