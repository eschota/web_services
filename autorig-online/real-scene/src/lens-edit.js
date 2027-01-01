import {MathUtils} from 'three'
import {getKeys,putKey,sample} from './project.js'

export const focalLength=value=>MathUtils.clamp(Number(value),8,600)
export function lensEdit(camera,frame,value,{autoKey=false,prompted=false}={}){
  const mm=focalLength(value)
  if(!Number.isFinite(mm))throw Error('Enter a focal length from 8 to 600 mm.')
  const keys=getKeys(camera,'lens')
  const existing=keys.find(k=>k.frame===frame)
  if(existing||autoKey||prompted){
    // When Auto Key starts an animation away from its first frame, preserve
    // the original static value at the beginning of the shot.
    if(!keys.length&&frame>1&&autoKey)putKey(camera,'lens',1,camera.lens)
    putKey(camera,'lens',frame,mm)
    return {mm,mode:'key'}
  }
  if(!keys.length){
    camera.lens=mm
    return {mm,mode:'base'}
  }
  return {mm,mode:'preview'}
}
export function lensKey(camera,frame,value){
  const keys=getKeys(camera,'lens')
  const index=keys.findIndex(k=>k.frame===frame)
  if(index<0){
    putKey(camera,'lens',frame,focalLength(value))
    return 'added'
  }
  const previous=sample(camera,'lens',frame)
  keys.splice(index,1)
  if(!keys.length)camera.lens=previous
  return 'removed'
}

