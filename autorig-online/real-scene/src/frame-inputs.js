// Match Nodes' ¼ preview. The input camera preserves 16:9. Qwen rounds
// the output height to a supported multiple of 32.
export const draftSize=Object.freeze({width:448,height:256,guideWidth:448,guideHeight:252,scale:.25})
const weight=(v,fallback)=>Number.isFinite(v)?Math.min(1,Math.max(0,v)):fallback
export const blurSteps=[0,2,4,8,12]

// Saved scene triples are in layout, photo, depth order. Only the outgoing
// Qwen ports put depth before the character sheet.
export function inputOptions(doc,frame) {
  const key=doc.aiKeys?.find(k=>k.frame===frame)
  const raw=key?.inputs??doc.aiInputDrafts?.[frame]??{}
  const rgb=raw.rgb===true
  const levels=key?.guideStrengths||doc.guideStrengths||[]
  const legacyDepth=!(key?.guideStrengths?key.inputVersion:doc.inputVersion)&&levels[2]===.5
  const depthStrength=weight(raw.depthStrength,legacyDepth ? .8 : weight(levels[2],.8))
  return {
    rgb,blur:blurSteps.includes(raw.blur)?raw.blur:0,
    scene:raw.scene!==false,depth:!rgb||raw.depth!==false,depthStrength,
    replaceBackground:raw.replaceBackground!==false,
    guideStrengths:[weight(levels[0],1),weight(levels[1],1),depthStrength],
    objects:raw.objects||{}
  }
}

// Only the guide sent to the model is softened. Extend edge pixels so the
// Gaussian kernel never introduces a dark transparent border at the frame.
export function guideFrame(canvas,blur) {
  if(!blurSteps.includes(blur)||!blur)return canvas
  const {width:w,height:h}=canvas
  blur*=w/1792
  const pad=Math.ceil(blur*4)
  const padded=document.createElement('canvas')
  padded.width=w+pad*2;padded.height=h+pad*2
  const ctx=padded.getContext('2d')
  for(const [x,width,dx,dw] of [[0,1,0,pad],[0,w,pad,w],[w-1,1,pad+w,pad]])
    for(const [y,height,dy,dh] of [[0,1,0,pad],[0,h,pad,h],[h-1,1,pad+h,pad]])
      ctx.drawImage(canvas,x,y,width,height,dx,dy,dw,dh)
  const result=document.createElement('canvas')
  result.width=w;result.height=h
  const target=result.getContext('2d')
  target.filter='blur('+blur+'px)'
  target.drawImage(padded,-pad,-pad)
  padded.width=0
  return result
}
