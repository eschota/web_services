import {guideFrame,inputOptions} from './frame-inputs.js'

// The depth pass carries the stage geometry. The color pass supplies the
// visible cast, their sockets and live props, with no pixels of the static set.
export function foregroundIds(doc){
  return new Set(doc.objects.filter(o=>o.visible!==false&&!o.hidden&&(
    o.kind==='character'||(o.kind==='model'&&!o.static&&o.primitive!=='floor')
  )).map(o=>o.id))
}

export function replaceSet(rgba,mask,w,h){
  if(rgba.length!==mask.length||rgba.length!==w*h*4)throw Error('Inconsistent guide dimensions.')
  // A low-frequency backdrop carries only the overall direction and colour
  // of the light. Four corner samples are averages of thousands of pixels.
  const lights=Array.from({length:4},()=>[0,0,0,0])
  for(let y=0,p=0;y<h;y++)for(let x=0;x<w;x++,p+=4){
    if(mask[p]>8)continue
    const c=lights[(x>=w/2?1:0)+(y>=h/2?2:0)]
    for(let k=0;k<3;k++)c[k]+=rgba[p+k]
    c[3]++
  }
  for(const light of lights)for(let k=0;k<3;k++)
    light[k]=light[3]>32 ? Math.round(Math.min(185,Math.max(60,light[k]/light[3]*.83+24))):111
  for(let y=0,p=0;y<h;y++)for(let x=0;x<w;x++,p+=4){
    if(mask[p]===255)continue
    const u=x/Math.max(w-1,1),v=y/Math.max(h-1,1),a=mask[p]/255
    for(let k=0;k<3;k++){
      const top=lights[0][k]*(1-u)+lights[1][k]*u
      const bottom=lights[2][k]*(1-u)+lights[3][k]*u
      rgba[p+k]=rgba[p+k]*a+(top*(1-v)+bottom*v)*(1-a)
    }
    rgba[p+3]=255
  }
}

function copyOf(canvas){
  const out=document.createElement('canvas')
  out.width=canvas.width;out.height=canvas.height
  const ctx=out.getContext('2d',{willReadFrequently:true})
  ctx.drawImage(canvas,0,0)
  return {out,ctx}
}

export function captureGuides(stage,doc,frame,photo=true){
  const options=inputOptions(doc,frame)
  const canvas=stage.renderer.domElement
  const {width:w,height:h}=canvas
  if(photo&&!options.rgb){
    stage.setPass('depth')
    stage.draw()
    return {color:null,depth:copyOf(canvas).out}
  }
  stage.setPass('beauty')
  stage.draw()
  const rgb=copyOf(canvas)
  if(photo&&options.replaceBackground){
    const ids=foregroundIds(doc)
    const pixels=rgb.ctx.getImageData(0,0,w,h)
    stage.drawSubjectMask(ids)
    const mask=copyOf(canvas).ctx.getImageData(0,0,w,h)
    replaceSet(pixels.data,mask.data,w,h)
    rgb.ctx.putImageData(pixels,0,0)
  }
  let depth=null
  if(photo&&options.depth){
    stage.setPass('depth');stage.draw()
    depth=copyOf(canvas).out
  }
  return {color:guideFrame(rgb.out,photo?options.blur:0),depth}
}
